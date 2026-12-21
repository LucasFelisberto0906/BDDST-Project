import os
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import json
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


retry_strategy = Retry(
    total=5,
    backoff_factor=5,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET"],
    respect_retry_after_header=True
)

session = requests.Session()

session.mount(
    "https://",
    HTTPAdapter(max_retries=retry_strategy)
)


ENERGINET_URL = "https://api.energidataservice.dk/dataset"
DMI_URL = "https://opendataapi.dmi.dk/v2/metObs"

RAW_DIR = Path(
    os.getenv("RAW_DIR", "data/raw/historical")
)

START_DATE = os.getenv("START_DATE", "2026-08-01")
END_DATE = os.getenv("END_DATE", "2026-08-08")

if date.fromisoformat(START_DATE) >= date.fromisoformat(END_DATE):
    raise ValueError("START_DATE must be earlier than END_DATE.")


def save_json(data, filename):
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    path = RAW_DIR / filename

    with path.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=2, ensure_ascii=False)

    print(f"Saved: {path}")


def fetch_energinet(dataset, price_area):
    url = f"{ENERGINET_URL}/{dataset}"

    limit = 1000
    offset = 0
    all_records = []

    sort_field = (
        "TimeUTC" if dataset == "DayAheadPrices"
        else "HourUTC"
    )

    while True:
        params = {
            "start": START_DATE,
            "end": END_DATE,
            "filter": json.dumps({"PriceArea": [price_area]}),
            "sort": f"{sort_field} ASC",
            "limit": limit,
            "offset": offset
        }

        response = session.get(url, params=params, timeout=60)
        response.raise_for_status()

        data = response.json()
        records = data["records"]

        all_records.extend(records)

        print(
            f"{dataset} - {price_area}: "
            f"Fetched {len(records)} records "
            f"(total: {len(all_records)})"
        )

        if len(records) < limit:
            break

        offset += len(records)

    if not all_records:
        raise ValueError(
            f"No records retrieved for {dataset} - {price_area}"
        )

    save_json(
        {"records": all_records},
        f"{dataset}_{price_area}.json"
    )


def fetch_dmi(station_id, parameter_id):
    url = f"{DMI_URL}/collections/observation/items"

    danish_timezone = ZoneInfo("Europe/Copenhagen")

    start_utc = datetime.fromisoformat(START_DATE).replace(
        tzinfo=danish_timezone
    ).astimezone(timezone.utc)

    end_utc = datetime.fromisoformat(END_DATE).replace(
        tzinfo=danish_timezone
    ).astimezone(timezone.utc)

    # Weather observations represent the preceding hour.
    observation_start = start_utc + timedelta(hours=1)

    start_iso = observation_start.strftime("%Y-%m-%dT%H:%M:%SZ")
    end_iso = end_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

    params = {
        "datetime": f"{start_iso}/{end_iso}",
        "stationId": station_id,
        "parameterId": parameter_id,
        "limit": 1000
    }

    all_features = []
    visited_urls = set()

    while url:
        response = session.get(url, params=params, timeout=60)
        response.raise_for_status()

        if response.url in visited_urls:
            raise ValueError("Repeated DMI pagination URL detected.")

        visited_urls.add(response.url)

        data = response.json()
        features = data["features"]

        all_features.extend(features)

        print(
            f"DMI - {station_id} - {parameter_id}: "
            f"Fetched {len(features)} records "
            f"(total: {len(all_features)})"
        )

        url = next(
            (
                link["href"]
                for link in data.get("links", [])
                if link.get("rel") == "next"
            ),
            None
        )

        # The next URL already contains query parameters
        params = None

    if not all_features:
        raise ValueError(
            f"No DMI observations for {station_id} - {parameter_id}"
        )

    save_json(
        {
            "type": "FeatureCollection",
            "features": all_features
        },
        f"dmi_{station_id}_{parameter_id}.json"
    )


def main():
    for price_area in ["DK1", "DK2"]:
        fetch_energinet("DayAheadPrices", price_area)
        fetch_energinet("ProductionConsumptionSettlement", price_area)

    for station_id in ["06120", "06188"]:
        fetch_dmi(station_id, "wind_speed_past1h")
        fetch_dmi(station_id, "temp_mean_past1h")


if __name__ == "__main__":
    main()
