import argparse
import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import statistics
import subprocess
import threading
import time

import requests

ROOT = Path(__file__).resolve().parents[2]
BASE = "http://127.0.0.1:8000"
PARAMS = {
    "from": "2026-12-20T00:00:00",
    "to": "2026-12-21T00:00:00",
    "area": "DK1",
}
EXPECTED = 96


def historical_probe():
    started = time.perf_counter()
    status = None
    count = None
    error = ""
    try:
        response = requests.get(BASE + "/electricity", params=PARAMS, timeout=2)
        status = response.status_code
        if status == 200:
            count = response.json().get("count")
        if status != 200 or count != EXPECTED:
            error = "Unexpected HTTP status or record count"
    except (requests.RequestException, ValueError) as exc:
        error = str(exc)
    return {
        "http_status": status,
        "record_count": count,
        "success": status == 200 and count == EXPECTED,
        "latency_ms": round((time.perf_counter() - started) * 1000, 3),
        "error": error,
    }


def weather_snapshot():
    try:
        response = requests.get(BASE + "/weather", timeout=5)
        response.raise_for_status()
        return response.json()
    except (requests.RequestException, ValueError) as exc:
        return {"error": str(exc)}


def shell(command):
    """Reuse the tested local lifecycle helpers; never kill arbitrary PIDs."""
    subprocess.run(
        ["bash", "-c", "source scripts/local_common.sh; lock_lifecycle; " + command],
        cwd=ROOT, check=True,
    )


def save_csv(path, rows):
    with path.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=["weather", "rest"], default="weather")
    parser.add_argument("--hold-seconds", type=float, default=None)
    parser.add_argument("--probe-interval", type=float, default=1.0)
    args = parser.parse_args()
    hold = args.hold_seconds if args.hold_seconds is not None else (15.0 if args.scenario == "weather" else 0.0)
    if hold < 0 or args.probe_interval <= 0:
        parser.error("Hold duration must be nonnegative and probe interval positive.")

    scenario = args.scenario
    shell(f'managed_pid {scenario} >/dev/null || fail "Managed {scenario} is not running. Run scripts/start_local.sh first."')
    initial = historical_probe()
    if not initial["success"]:
        raise SystemExit(f"Baseline historical query failed: {initial}")

    run = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output = ROOT / "experiments" / "availability" / f"{scenario}_{run}"
    output.mkdir(parents=True, exist_ok=False)
    before_weather = weather_snapshot()
    rows = []
    phase = "baseline"
    done = threading.Event()
    started = time.perf_counter()

    def monitor():
        while not done.is_set():
            scheduled = time.perf_counter()
            current_phase = phase
            row = {
                "elapsed_seconds": round(scheduled - started, 3),
                "phase": current_phase,
            }
            row.update(historical_probe())
            rows.append(row)
            done.wait(max(0.0, args.probe_interval - (time.perf_counter() - scheduled)))

    if scenario == "weather":
        restart = ("start_service weather uv run --locked python -m "
                   "src.stream_layer.stream_job --dataset weather --mode process")
    else:
        restart = ("start_service rest uv run --locked python -m "
                   "src.serving_layer.rest_service.main; "
                   "wait_http rest http://127.0.0.1:8000/")

    worker = threading.Thread(target=monitor)
    worker.start()
    stopped = False
    failure = None
    try:
        print("Baseline probes (5 seconds)...", flush=True)
        time.sleep(5)
        phase = "stopping"
        print(f"Stopping managed {scenario}...", flush=True)
        shell(f"stop_service {scenario}")
        stopped = True
        phase = "interruption"
        if hold:
            print(f"Holding interruption for {hold:.1f} seconds...", flush=True)
            time.sleep(hold)

        phase = "restarting"
        restart_time = time.perf_counter()
        shell(restart)
        stopped = False
        lifecycle_restart_seconds = time.perf_counter() - restart_time
        phase = "post_restart"
        print("Post-restart probes (15 seconds)...", flush=True)
        time.sleep(15)
    except BaseException as exc:
        failure = exc
        lifecycle_restart_seconds = None
    finally:
        if stopped:
            try:
                shell(restart)
            except Exception as exc:
                print(f"WARNING: restart failed: {exc}")
        done.set()
        worker.join(timeout=5)

    after_weather = weather_snapshot()
    (output / "weather_snapshots.json").write_text(json.dumps({
        "before": before_weather, "after": after_weather,
        "note": "The REST cache may contain old values; this is not proof of fresh delivery."
    }, indent=2))
    if not rows:
        raise SystemExit("No requests measured.")

    save_csv(output / "availability_samples.csv", rows)
    # A sampled outage is measured from the first failed probe to the next
    # successful probe. Actual outage boundaries are only known to sample resolution.
    intervals = []
    outage_start = None
    for row in rows:
        if not row["success"] and outage_start is None:
            outage_start = row["elapsed_seconds"]
        elif row["success"] and outage_start is not None:
            intervals.append(row["elapsed_seconds"] - outage_start)
            outage_start = None

    summary = []
    for group in ("all", "baseline", "stopping", "interruption", "restarting", "post_restart"):
        subset = rows if group == "all" else [row for row in rows if row["phase"] == group]
        if not subset:
            continue
        successful = [row for row in subset if row["success"]]
        summary.append({
            "scenario": scenario,
            "phase": group,
            "requests": len(subset),
            "successful": len(successful),
            "success_rate_pct": round(100 * len(successful) / len(subset), 2),
            "mean_success_latency_ms": round(statistics.mean(row["latency_ms"] for row in successful), 2) if successful else None,
            "sampled_outage_seconds_total": round(sum(intervals), 3) if group == "all" else None,
            "outage_not_recovered_by_end": bool(outage_start is not None) if group == "all" else None,
            "lifecycle_restart_seconds": round(lifecycle_restart_seconds, 3) if group == "all" and lifecycle_restart_seconds is not None else None,
        })

    save_csv(output / "availability_results.csv", summary)
    for row in summary:
        print(row)
    print(f"Results: {output / 'availability_results.csv'}")
    print("Sample success rate describes only this controlled experiment, not a long-term SLA.")
    if scenario == "weather":
        print("Historical availability is independent of weather freshness; verify new observations separately.")
    if failure:
        raise failure
    if not any(row["success"] for row in rows if row["phase"] == "post_restart"):
        raise SystemExit("FAIL: historical service did not recover within the observation interval.")


if __name__ == "__main__":
    main()
