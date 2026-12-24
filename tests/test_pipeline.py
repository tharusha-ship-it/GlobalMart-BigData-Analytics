"""Tests for the streaming events, the alert rule and the prepared data."""
import json
import random
from datetime import datetime, timezone

import pandas as pd
from cosmos_load import build_documents
from function_app import find_alerts, read_windows
from prepare_automl_data import FEATURES, RAW_CSV, TARGET, split
from producer import SEED, load_products, make_event

START = datetime(2026, 12, 27, tzinfo=timezone.utc)


def make_events():
    rng, products = random.Random(SEED), load_products()
    return [make_event(n, products, rng, START, 10) for n in range(200)]


def test_events_have_the_seven_fields_and_valid_values():
    for event in make_events():
        assert set(event) == {"event_id", "product_id", "category",
                              "event_type", "metric_value", "latency_ms",
                              "event_timestamp"}
        assert -1 <= event["metric_value"] <= 1
        assert event["event_type"] in ("view", "cart", "purchase")
        assert event["event_id"].startswith("sim-")


def test_same_seed_gives_the_same_events():
    assert make_events() == make_events()


def test_alert_only_when_average_is_below_zero():
    lines = [json.dumps({"category": "Laptops", "WindowEnd": str(n),
                         "AvgMetricValue": value})
             for n, value in enumerate([-0.1, 0, 0.1])]
    windows, bad_lines = read_windows("\n".join([*lines, "not json"]))
    assert bad_lines == 1
    assert [a["alert_id"] for a in find_alerts(windows)] == ["Laptops|0"]


def test_cosmos_documents():
    documents = build_documents()
    assert len(documents) == 1000
    assert len({d["id"] for d in documents}) == 1000
    assert set(documents[0]) == {"id", "product_id", "category",
                                 "primary_metric", "secondary_metric",
                                 "target_label"}


def test_split_keeps_every_row_once_and_the_same_share_of_buyers():
    data = pd.read_csv(RAW_CSV)
    train, test = split(data)
    assert (len(train), len(test)) == (7200, 1800)
    assert not set(train["ProductID"]) & set(test["ProductID"])
    assert abs(train[TARGET].mean() - test[TARGET].mean()) < 0.001
    assert TARGET not in FEATURES and "ProductID" not in FEATURES
