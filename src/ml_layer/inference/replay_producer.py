import argparse
import os
import json

import pandas as pd

from kafka import KafkaProducer

from src.ml_layer.features import load_prices, TIMEZONE


BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092",
)

INPUT_TOPIC = os.getenv(
    "ML_INPUT_TOPIC",
    "ml-features",
)


def main(target_day, area):
    prices = load_prices(area)

    start = pd.Timestamp(target_day, tz=TIMEZONE)
    start_utc = start.tz_convert("UTC")

    # Include the longest price lag required by V4
    history_start = start_utc - pd.Timedelta(hours=336)

    history = prices[
        (prices.index >= history_start)
        & (prices.index < start_utc)
    ].dropna()

    if history.empty:
        raise ValueError("No historical prices available")

    previous_day = start - pd.DateOffset(days=1)

    # Simulated forecast issuance at 09:00 Danish local time
    issued_at = pd.Timestamp(
        f"{previous_day.date()} 09:00",
        tz=TIMEZONE,
    ).tz_convert("UTC")

    event = {
        "schema_version": 1,
        "request_id": f"replay-{area}-{target_day}",
        "price_area": area,
        "target_day": target_day,
        "issued_at": issued_at.isoformat(),
        "source": "historical-replay",
        "history": [
            {
                "hour_utc": timestamp.isoformat(),
                "price_dkk": float(price),
            }
            for timestamp, price in history.items()
        ],
    }

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        acks="all",
        value_serializer=lambda value: json.dumps(
            value,
            allow_nan=False,
        ).encode("utf-8"),
    )

    try:
        producer.send(
            INPUT_TOPIC,
            key=area.encode("utf-8"),
            value=event,
        ).get(timeout=30)

        print(
            f"Published forecast request for {area} "
            f"on {target_day}"
        )

        print(f"Historical price records: {len(history)}")

    finally:
        producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument("target_day")

    parser.add_argument(
        "--area",
        choices=["DK1", "DK2"],
        default="DK1",
    )

    args = parser.parse_args()
    main(args.target_day, args.area)
