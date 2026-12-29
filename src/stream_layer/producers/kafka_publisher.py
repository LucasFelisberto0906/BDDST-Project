import json
import os
import time 
import tomllib

from collections import OrderedDict
from pathlib import Path

import requests


CONFIG_PATH = (
    Path(__file__).resolve().parents[3]
    / "config"
    / "kafka"
    / "streaming.toml"
)

with Path(
    os.getenv("STREAMING_CONFIG", CONFIG_PATH)
).open("rb") as file:
    CONFIG = tomllib.load(file)


class KafkaPublisher:
    def __init__(self, producer=None):
        if producer is None:
            from kafka import KafkaProducer

            producer = KafkaProducer(
                bootstrap_servers=os.environ[
                    "KAFKA_BOOTSTRAP_SERVERS"
                ].split(","),

                acks = "all",
                enable_idempotence=True,

                key_serializer=lambda key: key.encode("utf-8"),

                value_serializer=lambda value: json.dumps(
                    value,
                    ensure_ascii=False,
                    allow_nan=False
                ).encode("utf-8")
            )

        self.producer = producer
        self.seen = OrderedDict()
        self.max_cached_events = CONFIG["producer"]["max_cached_events"]

    def publish(self, topic, event):
        event_id = event["event_id"]

        if event_id in self.seen:
            self.seen.move_to_end(event_id)
            return False

        self.producer.send(
            topic,
            key= event["record_key"],
            value = event
        ).get(timeout = 30)

        self.seen[event_id] = True

        if len(self.seen) > self.max_cached_events:
            self.seen.popitem(last=False)

        return True

    def close(self):
        self.producer.close(timeout=30)

def run_producer(
    fetch_events,
    topic,
    poll_seconds,
    once=False,
    dry_run=False,
    should_poll=None    
): 
    if dry_run:
        events = list(fetch_events())

        print(f"Topic: {topic}")
        print(f"Retrieved events: {len(events)}")

        if not events:
            raise SystemExit("No events retrieved")

        print(json.dumps(events[0], indent=2))
        return

    publisher = KafkaPublisher()
    first_poll = True

    try:
        while True:
            if (once or first_poll or should_poll is None or should_poll()):
                try: 
                    published = sum(
                        publisher.publish(topic, event)
                        for event in fetch_events()
                    )

                    print(
                        f"{topic}: {published} new events published",
                        flush=True
                    )

                    first_poll = False

                except (requests.RequestException, ValueError) as error:
                    print(f"Ingestion error: {error}", flush=True)

                    if once:
                        raise

            if once:
                break

            time.sleep(poll_seconds)
    except KeyboardInterrupt:
        print("Stopping Producer")

    finally:
        publisher.close()