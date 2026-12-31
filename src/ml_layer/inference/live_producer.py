import argparse
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pandas as pd
from kafka import KafkaProducer

from src.input_layer.energinet.client import (
    CONFIG,
    iter_records,
)


TIMEZONE = ZoneInfo("Europe/Copenhagen")

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

ML_INPUT_TOPIC = os.getenv(
    "ML_INPUT_TOPIC",
    "ml-features"
)

POLL_INTERVAL = int(
    os.getenv("ML_POLL_INTERVAL", "300")
)

PRICE_AREAS = ["DK1", "DK2"]
HISTORY_DAYS = 15

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def fetch_price_history(area, target_day):

    start_day = target_day - timedelta(days=HISTORY_DAYS)

    records = list(
        iter_records(
            CONFIG["prices"],
            start_day.isoformat(),
            target_day.isoformat(),
            area,
        )
    )

    if not records:
        raise ValueError(f"No price history for {area}")

    df = pd.DataFrame(records)

    df["TimeUTC"] = pd.to_datetime(
        df["TimeUTC"],
        utc=True
    )

    df["DayAheadPriceDKK"] = pd.to_numeric(
        df["DayAheadPriceDKK"],
        errors="coerce"
    )

    df = (
        df.dropna(subset=["DayAheadPriceDKK"])
        .drop_duplicates(subset=["TimeUTC"])
        .set_index("TimeUTC")
        .sort_index()
    )

    hourly = df["DayAheadPriceDKK"].resample("h")

    prices = hourly.mean()
    prices = prices[hourly.count() == 4]

    cutoff = pd.Timestamp(
        target_day,
        tz=TIMEZONE
    ).tz_convert("UTC")

    prices = prices[prices.index < cutoff]

    if prices.empty:
        raise ValueError(
            f"No valid hourly price history for {area}"
        )

    return [
        {
            "hour_utc": timestamp.isoformat(),
            "price_dkk": float(price)
        }
        for timestamp, price in prices.items()
    ]


def build_request(area, target_day):

    history = fetch_price_history(
        area,
        target_day
    )

    return {
        "schema_version": 1,
        "request_id": (
            f"live-{area}-{target_day.isoformat()}"
        ),
        "price_area": area,
        "target_day": target_day.isoformat(),
        "issued_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "source": "live",
        "history": history
    }


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--once",
        action="store_true"
    )

    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value,
            allow_nan=False
        ).encode("utf-8"),
        acks="all"
    )

    published = set()

    try:

        while True:

            now = datetime.now(TIMEZONE)
            target_day = now.date() + timedelta(days=1)

            # Generate the forecast before the expected
            # day-ahead price publication window.
            if now.hour < 12:

                for area in PRICE_AREAS:

                    key = (area, target_day)

                    if key in published:
                        continue

                    try:

                        request = build_request(
                            area,
                            target_day
                        )

                        producer.send(
                            ML_INPUT_TOPIC,
                            key=area,
                            value=request
                        ).get(timeout=30)

                        published.add(key)

                        logger.info(
                            "Published forecast request: %s",
                            request["request_id"]
                        )

                    except Exception:
                        logger.exception(
                            "Forecast request failed for %s",
                            area
                        )

            else:
                logger.info(
                    "Outside forecast publication window"
                )

            if args.once:
                break

            time.sleep(POLL_INTERVAL)

    except KeyboardInterrupt:
        logger.info("Stopping live forecast producer")

    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()