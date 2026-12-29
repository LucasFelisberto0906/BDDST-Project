import argparse

from datetime import datetime, timedelta, timezone

from src.input_layer.dmi import client as dmi

from src.stream_layer.event_contract import (
    build_weather_event
)

from src.stream_layer.producers.kafka_publisher import (
    CONFIG,
    run_producer
)


def fetch_events():

    end = datetime.now(timezone.utc)

    start = end - timedelta(
        hours=CONFIG["polling"]["weather_lookback_hours"]
    )

    start_iso = start.strftime("%Y-%m-%dT%H:%M:%SZ")
    end_iso = end.strftime("%Y-%m-%dT%H:%M:%SZ")

    for station in dmi.CONFIG["stations"].values():

        for parameter in dmi.CONFIG["parameters"]:

            features = dmi.iter_observations(
                start=start_iso,
                end=end_iso,
                parameter_id=parameter,
                station_id=station
            )

            for feature in features:

                try:
                    yield build_weather_event(feature)

                except (KeyError, ValueError, TypeError) as error:
                    print(f"Invalid DMI feature: {error}")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--once",
        action="store_true"
    )

    parser.add_argument(
        "--dry-run",
        action="store_true"
    )

    args = parser.parse_args()

    run_producer(
        fetch_events=fetch_events,

        topic=CONFIG["topics"]["weather"],

        poll_seconds=CONFIG["polling"][
            "weather_seconds"
        ],

        once=args.once,
        dry_run=args.dry_run
    )


if __name__ == "__main__":
    main()