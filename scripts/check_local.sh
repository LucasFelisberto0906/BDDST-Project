#!/usr/bin/env bash
# Read-only integration smoke test: compare Phoenix and REST in each region.
source "$(dirname "$0")/local_common.sh"
uv run --locked python - <<'PY'
from datetime import datetime, timedelta, timezone
import json
import time
import phoenixdb
import requests
import websocket

base = "http://127.0.0.1:8000"
failures = []
warnings = []


def check(condition, message):
    print(("PASS " if condition else "FAIL ") + message)
    if not condition:
        failures.append(message)


def warn(message):
    print("WARN " + message)
    warnings.append(message)


def api(path, **params):
    response = requests.get(base + path, params=params, timeout=30)
    response.raise_for_status()
    return response.json()


check(bool(api("/")), "REST API online")
response = requests.get("http://127.0.0.1:8050/", timeout=10)
check(response.ok, "Dashboard HTTP response")

conn = phoenixdb.connect("http://localhost:8765/", autocommit=True)
cur = conn.cursor()
try:
    for endpoint, table, column, minutes in [
        ("electricity", "ENERGINET_PRICES", "TIMEUTC", 15),
        ("production", "ENERGINET_PRODUCTION", "HOURUTC", 60),
        ("energy-weather", "ENERGY_WEATHER", "HOURUTC", 60),
    ]:
        for area in ("DK1", "DK2"):
            cur.execute(f"SELECT MAX({column}) FROM {table} WHERE PRICEAREA = ?", (area,))
            latest = cur.fetchone()[0]
            if latest is None:
                check(False, f"{endpoint} {area} has no data")
                continue
            end = latest + timedelta(minutes=minutes)
            start = end - timedelta(days=1)
            cur.execute(f"SELECT COUNT(*) FROM {table} WHERE PRICEAREA = ? AND {column} >= ? AND {column} < ?", (area, start, end))
            expected = cur.fetchone()[0]
            data = api("/" + endpoint, **{"from": start.isoformat(), "to": end.isoformat(), "area": area})
            check(expected > 0 and expected == data.get("count") == len(data.get("records", [])),
                  f"{endpoint} {area}: Phoenix={expected}, REST={data.get('count')}; latest={latest} UTC")
finally:
    cur.close()
    conn.close()

for endpoint in ("weather", "predictions"):
    data = api("/" + endpoint)
    for area in ("DK1", "DK2"):
        event = data.get(area)
        if not isinstance(event, dict):
            check(False, f"{endpoint} {area}: no event received")
            continue
        required = ("timestamp", "temperature", "wind_speed") if endpoint == "weather" else ("target_hour", "prediction", "issued_at", "model_version")
        valid = event.get("price_area") == area and all(event.get(k) is not None for k in required)
        check(valid, f"{endpoint} {area}: required fields present")
        if valid and endpoint == "weather":
            stamp = datetime.fromisoformat(event["timestamp"])
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            age = (datetime.now(timezone.utc)-stamp).total_seconds()/3600
            print(f"     timestamp={stamp.isoformat()}, observation age={age:.2f} h")
            if age > 3 or age < -0.1:
                warn(f"{area}: weather observation timestamp is outside the expected 3-hour freshness window")
        if valid and endpoint == "predictions":
            print(f"     source={event.get('source')}, target={event['target_hour']}, issued={event['issued_at']}")
            target = datetime.fromisoformat(event["target_hour"])
            if target.tzinfo is None:
                target = target.replace(tzinfo=timezone.utc)
            if event.get("source") != "live" or target < datetime.now(timezone.utc):
                warn(f"{area}: latest prediction is historical/replay or its target hour is in the past")

    ws = None
    try:
        started = time.perf_counter()
        ws = websocket.create_connection(f"ws://127.0.0.1:8000/ws/{endpoint}", timeout=10)
        message = json.loads(ws.recv())
        check(isinstance(message, dict) and bool(message),
              f"WebSocket {endpoint}: received JSON in {(time.perf_counter()-started)*1000:.2f} ms")
    except Exception as exc:
        check(False, f"WebSocket {endpoint}: {exc}")
    finally:
        if ws is not None:
            ws.close()

print(f"\nSmoke test: {len(failures)} failures, {len(warnings)} freshness warnings.")
raise SystemExit(bool(failures))
PY
