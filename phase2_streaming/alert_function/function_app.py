"""Azure Function: read each window file and log low-satisfaction alerts.

The 0 threshold is a COURSEWORK RULE. It is not a real GlobalMart policy.

Stream Analytics keeps adding lines to the same file, so this function can
read the same window more than once. Each alert has an alert_id
(category + window end), so repeated alerts can be counted once.
"""
import json
import logging

import azure.functions as func

ALERT_THRESHOLD = 0.0

app = func.FunctionApp()


def read_windows(text):
    """Turn line-separated JSON into a list, and count unusable lines."""
    windows, bad_lines = [], 0
    for line in text.splitlines():
        if not line.strip():
            continue
        try:
            window = json.loads(line)
            window["AvgMetricValue"] = float(window["AvgMetricValue"])
            window["category"], window["WindowEnd"]      # must both exist
            windows.append(window)
        except (ValueError, KeyError, TypeError):
            bad_lines += 1
    return windows, bad_lines


def find_alerts(windows):
    """Return one alert for each window with an average below 0."""
    return [
        {
            "event": "low_satisfaction_alert",
            "alert_id": f"{window['category']}|{window['WindowEnd']}",
            "category": window["category"],
            "window_end": window["WindowEnd"],
            "avg_metric_value": window["AvgMetricValue"],
            "event_volume": window.get("EventVolume"),
            "max_latency_ms": window.get("MaxLatencyMs"),
            "threshold": ALERT_THRESHOLD,
            "threshold_type": "coursework rule, not a real policy",
            "data_origin": "simulated",
        }
        for window in windows
        if window["AvgMetricValue"] < ALERT_THRESHOLD
    ]


# source="EventGrid" is needed because the storage account is ADLS Gen2.
@app.function_name(name="check_windows")
@app.blob_trigger(arg_name="blob", path="streaming-sink/{name}",
                  connection="SINK_STORAGE", source="EventGrid")
def check_windows(blob: func.InputStream):
    text = blob.read().decode("utf-8-sig")
    windows, bad_lines = read_windows(text)
    alerts = find_alerts(windows)

    # Each log line is JSON, so Application Insights can search its fields.
    for alert in alerts:
        logging.warning(json.dumps(alert))
    logging.info(json.dumps({
        "event": "window_file_processed",
        "file": blob.name,
        "windows": len(windows),
        "alerts": len(alerts),
        "bad_lines": bad_lines,
    }))
