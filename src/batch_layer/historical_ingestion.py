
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

RAW_DIR = Path("data/raw/historical")

START_DATE = "2026-08-01"
END_DATE = "2026-08-08"


def save_json(data, filename):
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    path = RAW_DIR / filename

    with path.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=2, ensure_ascii=False)

    print(f"Saved: {path}")


def fetch_energinet(dataset, price_area):
    url = f"{ENERGINET_URL}/{dataset}"

    params = {
        "start": START_DATE,
        "end": END_DATE,
        "filter": json.dumps({"PriceArea": [price_area]}),
        "limit": 1000
    }

    response = session.get(url, params=params, timeout=60)
    response.raise_for_status()

    data = response.json()

    print(
        f"{dataset} - {price_area}: "
        f"{len(data['records'])} records"
    )

    save_json(data, f"{dataset}_{price_area}.json")


def fetch_dmi(station_id, parameter_id):
    url = f"{DMI_URL}/collections/observation/items"

    params = {
        "datetime": (
            f"{START_DATE}T00:00:00Z/"
            f"{END_DATE}T00:00:00Z"
        ),
        "stationId": station_id,
        "parameterId": parameter_id,
        "limit": 1000
    }

    response = session.get(url, params=params, timeout=60)
    response.raise_for_status()

    data = response.json()

    print(
        f"DMI - {station_id} - {parameter_id}: "
        f"{len(data['features'])} records"
    )

    save_json(data, f"dmi_{station_id}_{parameter_id}.json")


def main():
    for price_area in ["DK1", "DK2"]:
        fetch_energinet("DayAheadPrices", price_area)
        fetch_energinet("ProductionConsumptionSettlement", price_area)

    for station_id in ["06120", "06188"]:
        fetch_dmi(station_id, "wind_speed_past1h")
        fetch_dmi(station_id, "temp_mean_past1h")


if __name__ == "__main__":
    main()
