import hashlib
import json

from datetime import datetime, timezone
from src.common.http_client import SETTINGS


ENERGY = SETTINGS["energinet"]
DMI = SETTINGS["dmi"]

TIME_FIELDS = {
    ENERGY["realtime"]: "Minutes5UTC",
    ENERGY["prices"]: "TimeUTC",
}

STATION_TO_AREA = {
    station_id: area
    for area, station_id in DMI["stations"].items()
}


def utc_timestamp(value):
    timestamp = datetime.fromisoformat(value)

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return timestamp.astimezone(timezone.utc).isoformat()


def build_event(
    source,
    dataset,
    area,
    timestamp,
    payload,
    station_id=None,
    parameter_id=None
):
    event_time = utc_timestamp(timestamp)

    record_key = "|".join([
        source,
        dataset,
        area,
        station_id or "",
        parameter_id or "",
        event_time,
    ])

    fingerprint = json.dumps(
        [1, record_key, payload],
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )

    return {
        "schema_version": 1,
        "event_id": hashlib.sha256(
            fingerprint.encode("utf-8")
        ).hexdigest(),
        "record_key": record_key,
        "source": source,
        "dataset": dataset,
        "price_area": area,
        "station_id": station_id,
        "parameter_id": parameter_id,
        "event_time": event_time,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        "payload": payload,
    }


def build_energinet_event(dataset, record):

    if dataset not in TIME_FIELDS:
        raise ValueError(f"Unsupported live dataset: {dataset}")

    area = record["PriceArea"]

    if area not in ENERGY["areas"]:
        raise ValueError(f"Unsupported price area: {area}")

    return build_event(
        source="energinet",
        dataset=dataset,
        area=area,
        timestamp=record[TIME_FIELDS[dataset]],
        payload=record,
    )


def build_weather_event(feature):

    properties = feature["properties"]
    station = properties["stationId"]
    parameter = properties["parameterId"]

    if station not in STATION_TO_AREA:
        raise ValueError(f"Unsupported station: {station}")

    if parameter not in DMI["parameters"]:
        raise ValueError(f"Unsupported parameter: {parameter}")

    return build_event(
        source="dmi",
        dataset="metObs.observation",
        area=STATION_TO_AREA[station],
        timestamp=properties["observed"],
        payload=feature,
        station_id=station,
        parameter_id=parameter,
    )