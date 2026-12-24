"""Measure what three kinds of read cost in Cosmos DB, in Request Units.

Run cosmos_load.py first, then: python phase3_serving/cosmos_benchmark.py
The costs are the ones Azure reports, not estimates.
"""
import json
import os
import sys
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
RESULT_FILE = ROOT / "evidence" / "phase3_cosmos_ru.json"
RUNS = 3


def measure(operation):
    """Run one read. Return its total cost, documents and request count."""
    charges = []

    def add_charge(headers, _):
        # A query can need several requests, so every charge is added up.
        charges.append(float(headers.get("x-ms-request-charge", 0)))

    documents = operation(add_charge)
    return round(sum(charges), 2), len(documents), len(charges)


def main():
    load_dotenv(ROOT / ".env")
    endpoint, key = os.getenv("COSMOS_ENDPOINT"), os.getenv("COSMOS_KEY")
    if not endpoint or not key:
        sys.exit("Add COSMOS_ENDPOINT and COSMOS_KEY to the .env file first.")

    from azure.cosmos import CosmosClient
    container = (CosmosClient(endpoint, credential=key)
                 .get_database_client("GlobalMart")
                 .get_container_client("Products"))

    # Use a real product from the container for tests (a) and (b).
    product_id = list(container.query_items(
        "SELECT TOP 1 VALUE c.id FROM c",
        enable_cross_partition_query=True))[0]

    def point_read(hook):
        return [container.read_item(item=product_id, partition_key=product_id,
                                    response_hook=hook)]

    def single_partition(hook):
        return list(container.query_items(
            "SELECT c.id, c.category, c.primary_metric FROM c "
            "WHERE c.product_id = @id",
            parameters=[{"name": "@id", "value": product_id}],
            partition_key=product_id, response_hook=hook))

    def cross_partition(hook):
        return list(container.query_items(
            "SELECT c.id, c.category, c.secondary_metric FROM c "
            "WHERE c.secondary_metric <= 2",
            enable_cross_partition_query=True, response_hook=hook))

    tests = [("(a) Point read by id and key", point_read),
             ("(b) Single-partition query", single_partition),
             ("(c) Cross-partition query", cross_partition)]

    results = []
    print(f"{'Test':<30}{'Run':>4}{'RU':>10}{'Documents':>11}{'Requests':>10}")
    for name, operation in tests:
        for run in range(1, RUNS + 1):
            cost, documents, requests = measure(operation)
            print(f"{name:<30}{run:>4}{cost:>10.2f}{documents:>11}"
                  f"{requests:>10}")
            results.append({"test": name, "run": run, "request_units": cost,
                            "documents": documents, "requests": requests})

    RESULT_FILE.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print("\nSaved to", RESULT_FILE.relative_to(ROOT))
    print("Test (c) also returns far more documents, so part of its extra "
          "cost comes from the size of the result.")


if __name__ == "__main__":
    main()
