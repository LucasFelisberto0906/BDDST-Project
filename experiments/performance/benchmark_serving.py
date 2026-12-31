import csv
import time
import statistics
import requests

from datetime import datetime
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor


URL = "http://localhost:8000"

WORKLOAD = [
    (endpoint, area, expected)
    for endpoint, expected in [
        ("electricity", 672),
        ("production", 168),
        ("energy-weather", 168)
    ]
    for area in ["DK1", "DK2"]
]


def request(item):

    endpoint, area, expected = item
    start = time.perf_counter()

    try:
        response = requests.get(
            f"{URL}/{endpoint}",
            params={
                "from": "2026-12-14T00:00:00",
                "to": "2026-12-21T00:00:00",
                "area": area
            },
            timeout=30
        )

        success = (
            response.status_code == 200
            and response.json().get("count") == expected
        )

    except Exception:
        success = False

    latency = (time.perf_counter() - start) * 1000

    return success, latency


def main():

    # Warm-up
    for item in WORKLOAD:
        request(item)

    results = []

    for clients in [1, 4, 8]:

        start = time.perf_counter()

        with ThreadPoolExecutor(max_workers=clients) as executor:
            measurements = list(
                executor.map(request, WORKLOAD * 5)
            )

        duration = time.perf_counter() - start

        latencies = [
            latency
            for success, latency in measurements
            if success
        ]

        successful = len(latencies)

        result = {
            "concurrent_clients": clients,
            "requests": len(measurements),
            "successful": successful,
            "success_rate_pct": round(
                100 * successful / len(measurements), 2
            ),
            "mean_latency_ms": round(
                statistics.mean(latencies), 2
            ) if latencies else None,
            "p95_latency_ms": round(
                statistics.quantiles(
                    latencies,
                    n=100,
                    method="inclusive"
                )[94], 2
            ) if len(latencies) > 1 else None,
            "throughput_requests_s": round(
                successful / duration, 2
            )
        }

        results.append(result)
        print(result)

    timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")

    path = Path(
        f"experiments/performance/serving_results_{timestamp}.csv"
    )

    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", newline="") as file:

        writer = csv.DictWriter(
            file,
            fieldnames=results[0].keys()
        )

        writer.writeheader()
        writer.writerows(results)

    print(f"\nResults saved to {path}")


if __name__ == "__main__":
    main()