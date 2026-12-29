import argparse

from datetime import datetime
from zoneinfo import ZoneInfo

from src.input_layer.energinet import client as energy
from src.stream_layer.event_contract import build_energinet_event

from src.stream_layer.producers.kafka_publisher import CONFIG, run_producer


def fetch_events(dataset_type):
    dataset = energy.CONFIG[dataset_type]
    areas = energy.CONFIG["areas"]

    if dataset_type == "realtime":
        records = energy.iter_records(
            dataset=dataset,
            start="now",
            end="now",
            price_area=areas,
            start_offset=CONFIG["polling"]["realtime_lookback"]
        )
    else:
        records = energy.iter_records(
            dataset=dataset,
            start="StartOfDay",
            end="StartOfDay",
            price_area=areas,
            start_offset="-P1D",
            end_offset="P2D"
        )

    for record in records:
        try:
            yield build_energinet_event(dataset, record)

        except (KeyError, ValueError, TypeError) as error:
            print(f"Invalid Energinet record: {error}")


def price_publication_window():

    current_time = datetime.now(
        ZoneInfo(CONFIG["prices"]["timezone"])
    )

    return (CONFIG["prices"]["publication_start_hour"] <= current_time.hour < CONFIG["prices"]["publication_end_hour"])



def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--dataset",
        choices=["realtime", "prices"],
        default="realtime"
    )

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
        fetch_events=lambda: fetch_events(args.dataset),

        topic=CONFIG["topics"][args.dataset],

        poll_seconds=CONFIG["polling"][
            f"{args.dataset}_seconds"
        ],

        once=args.once,
        dry_run=args.dry_run,

        should_poll=(
            price_publication_window
            if args.dataset == "prices"
            else None
        )
    )


if __name__ == "__main__":
    main()