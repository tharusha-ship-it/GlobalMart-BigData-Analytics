"""Producer: send SIMULATED shopping events to Azure Event Hubs.

The products and satisfaction scores come from the Kaggle file. The event
type, page speed, event ID and time are generated. This is not a real
clickstream.

Test without Azure:  python phase2_streaming/producer.py --dry-run
Send to Azure:       python phase2_streaming/producer.py
Stop early:          press control + C
"""
import argparse
import asyncio
import csv
import json
import os
import random
import signal
from datetime import datetime, timedelta, timezone
from pathlib import Path

from azure.eventhub import EventData
from azure.eventhub.aio import EventHubProducerClient
from azure.eventhub.exceptions import EventHubError
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
RAW_CSV = ROOT / "data" / "raw" / "consumer_electronics_sales_data.csv"
REPLAY_LOG = ROOT / "evidence" / "phase2_replay_log.jsonl"
FAILED_FILE = ROOT / "tmp" / "failed_events.jsonl"

SEED = 20241159              # my student ID, so the choices are repeatable
MAX_FAILED_BATCHES = 3       # give up after this many failures in a row

# Chance of (view, cart, purchase). These are my rules, not real behaviour.
EVENT_TYPES = ["view", "cart", "purchase"]
WEIGHTS = {"0": [80, 20, 0],     # PurchaseIntent 0: never purchases
           "1": [50, 30, 20]}    # PurchaseIntent 1: sometimes purchases


def load_products():
    with open(RAW_CSV, newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def make_event(number, products, rng, replay_start, rate):
    """Build one event with the seven fields the brief asks for."""
    product = rng.choice(products)
    event_type = rng.choices(EVENT_TYPES, WEIGHTS[product["PurchaseIntent"]])[0]

    # Simulated page speed: usually fast, but 5% of pages are slow.
    if rng.random() < 0.05:
        latency_ms = rng.randint(1000, 3000)
    else:
        latency_ms = rng.randint(80, 600)

    # Event times are evenly spaced from the recorded replay start.
    event_time = replay_start + timedelta(seconds=number / rate)
    return {
        "event_id": f"sim-{replay_start:%Y%m%dT%H%M%S}-{number:06d}",
        "product_id": product["ProductID"],
        "category": product["ProductCategory"],
        "event_type": event_type,
        "metric_value": (int(product["CustomerSatisfaction"]) - 3) / 2,
        "latency_ms": latency_ms,
        "event_timestamp": event_time.isoformat(timespec="milliseconds")
                                     .replace("+00:00", "Z"),
    }


async def send_events(client, events):
    """Send one second of events as a single batch."""
    batch = await client.create_batch()
    for event in events:
        message = EventData(json.dumps(event))
        message.content_type = "application/json"
        # A label on the outside, so the body keeps exactly seven fields.
        message.properties = {"data_origin": "simulated", "seed": SEED}
        batch.add(message)
    await client.send_batch(batch)


def save_failed(events):
    """Keep events that could not be sent, so none are lost silently."""
    FAILED_FILE.parent.mkdir(exist_ok=True)
    with open(FAILED_FILE, "a", encoding="utf-8") as file:
        for event in events:
            file.write(json.dumps(event) + "\n")


async def run(client, products, args, replay_start, stop):
    """Every second, make `rate` events and send them."""
    rng = random.Random(SEED)
    loop = asyncio.get_running_loop()
    clock_start = loop.time()
    sent = failed = failures_in_a_row = 0

    for second in range(args.seconds):
        # Wait until this second has passed, or until asked to stop.
        wait = clock_start + second + 1 - loop.time()
        try:
            await asyncio.wait_for(stop.wait(), timeout=max(wait, 0))
        except asyncio.TimeoutError:
            pass
        if stop.is_set():
            print("Stop requested. Closing down cleanly...")
            break

        first = second * args.rate
        events = [make_event(n, products, rng, replay_start, args.rate)
                  for n in range(first, first + args.rate)]

        if client is None:                       # dry run: only print
            for event in events:
                print(json.dumps(event))
            sent += len(events)
            continue

        try:
            await send_events(client, events)    # the SDK retries 3 times
            sent += len(events)
            failures_in_a_row = 0
        except EventHubError as error:
            failed += len(events)
            failures_in_a_row += 1
            save_failed(events)
            print(f"Second {second + 1}: send FAILED "
                  f"({type(error).__name__}). Events saved to {FAILED_FILE.name}")
            if failures_in_a_row == MAX_FAILED_BATCHES:
                print("Too many failures in a row. Stopping.")
                break

        if (second + 1) % 10 == 0:
            print(f"{second + 1:>4} s | sent {sent} | failed {failed}")

    return sent, failed


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=int, default=10,
                        help="events per second, from 5 to 20")
    parser.add_argument("--seconds", type=int, default=180)
    parser.add_argument("--dry-run", action="store_true",
                        help="print the events and do not use Azure")
    args = parser.parse_args()
    if not 5 <= args.rate <= 20:
        parser.error("--rate must be from 5 to 20")
    if args.seconds < 1:
        parser.error("--seconds must be 1 or more")

    client = None
    if not args.dry_run:
        load_dotenv(ROOT / ".env")
        connection = os.getenv("EVENTHUB_CONNECTION_STRING")
        hub_name = os.getenv("EVENTHUB_NAME")
        if not connection or not hub_name:
            parser.error("add EVENTHUB_CONNECTION_STRING and EVENTHUB_NAME "
                         "to the .env file first")
        client = EventHubProducerClient.from_connection_string(
            connection, eventhub_name=hub_name, retry_total=3)

    # control + C (or a stop signal) sets this flag instead of crashing.
    stop = asyncio.Event()
    for name in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(name, stop.set)

    products = load_products()
    replay_start = datetime.now(timezone.utc).replace(microsecond=0)
    print("Replay start (UTC):", replay_start.isoformat())
    print(f"SIMULATED events | seed {SEED} | {args.rate} per second")

    try:
        sent, failed = await run(client, products, args, replay_start, stop)
    finally:
        if client is not None:
            await client.close()

    print(f"Finished. Sent: {sent}  Failed: {failed}")
    if client is not None:
        record = {"replay_start_utc": replay_start.isoformat(), "seed": SEED,
                  "rate_per_second": args.rate, "sent": sent,
                  "failed": failed, "data_origin": "simulated"}
        with open(REPLAY_LOG, "a", encoding="utf-8") as file:
            file.write(json.dumps(record) + "\n")
        print("Replay details saved to", REPLAY_LOG.relative_to(ROOT))


if __name__ == "__main__":
    asyncio.run(main())
