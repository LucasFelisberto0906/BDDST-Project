import os
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import json
from pathlib import Path

from src.input_layer.dmi import client as dmi
from src.input_layer.energinet import client as energy

RAW_DIR = Path(os.getenv("RAW_DIR", "data/raw/historical"))

TODAY = datetime.now(
    ZoneInfo("Europe/Copenhagen")
).date()

START_DATE = os.getenv(
    "START_DATE",
    (TODAY - timedelta(days=30)).isoformat()
)

END_DATE = os.getenv(
    "END_DATE",
    TODAY.isoformat()
)

if date.fromisoformat(START_DATE) >= date.fromisoformat(END_DATE):
    raise ValueError("START_DATE must be earlier than END_DATE.")



def save_json(data, filename):
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    path = RAW_DIR / filename

    with path.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=2, ensure_ascii=False)

    print(f"Saved: {path}")


def fetch_energinet(dataset, price_area):
    all_records = list(energy.iter_records(dataset, START_DATE, END_DATE, price_area))

    if not all_records:
        raise ValueError(
            f"No records retrieved for {dataset} - {price_area}"
        )

    save_json(
        {"records": all_records},
        f"{dataset}_{price_area}.json"
    )


def fetch_dmi(station_id, parameter_id):
    danish_timezone = ZoneInfo("Europe/Copenhagen")

    start_utc = (
        datetime.fromisoformat(START_DATE)
        .replace(tzinfo=danish_timezone)
        .astimezone(timezone.utc)
    )

    end_utc = (
        datetime.fromisoformat(END_DATE)
        .replace(tzinfo=danish_timezone)
        .astimezone(timezone.utc)
    )

    # Weather observations represent the preceding hour.
    observation_start = start_utc + timedelta(hours=1)

    start_iso = observation_start.strftime("%Y-%m-%dT%H:%M:%SZ")
    end_iso = end_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

    all_features = list(
        dmi.iter_observations(start_iso, end_iso, parameter_id, station_id)
    )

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
    for area in energy.CONFIG["areas"]:
        for name in ("prices", "settlement"):
            fetch_energinet(energy.CONFIG[name], area)

    for station in dmi.CONFIG["stations"].values():
        for parameter in dmi.CONFIG["parameters"]:
            fetch_dmi(station, parameter)


if __name__ == "__main__":
    main()
