from collections import Counter
import csv
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import time
import tempfile
import tomllib
import uuid

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from src.stream_layer.event_contract import build_energinet_event

os.chdir(ROOT)
BROKER = "localhost:9092"
RUN = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
OUT = ROOT / "experiments" / "performance" / f"streaming_{RUN}"
OUT.mkdir(parents=True)
SIZES = (1000, 5000)
RECOVERY_SIZE = 1000
BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)

ENV = os.environ.copy()
ENV.update({
    "KAFKA_BOOTSTRAP_SERVERS": BROKER,
    "SPARK_LOCAL_IP": "127.0.0.1",
    "PYSPARK_PYTHON": str(ROOT / ".venv/bin/python"),
    "PYSPARK_SUBMIT_ARGS": "--master local[2] --driver-memory 1g --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 pyspark-shell",
    "PYTHONUNBUFFERED": "1",
})


def save_rows(path, rows):
    with path.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def create_topics(admin, topics):
    admin.create_topics([
        NewTopic(name=topic, num_partitions=2, replication_factor=1,
                 topic_configs={"retention.ms": "3600000"})
        for topic in topics
    ])


def isolated_config(raw_topic, output_topic, directory):
    path = directory / "streaming.toml"
    original = (ROOT / "config/kafka/streaming.toml").read_text()
    contents = original.replace('"electricity.prices.raw"', f'"{raw_topic}"')
    contents = contents.replace('"electricity.prices.processed"', f'"{output_topic}"')
    config = tomllib.loads(contents)
    assert config["topics"]["prices"] == raw_topic
    assert config["processed_topics"]["prices"] == output_topic
    assert config["consumer"]["starting_offsets"] == "earliest"
    path.write_text(contents)
    return path


def publish(producer, topic, start, size, sent):
    began = time.perf_counter()
    pending = []
    for i in range(start, start + size):
        area = ("DK1", "DK2")[i % 2]
        stamp = BASE + timedelta(minutes=15 * (i // 2))
        value = float(100 + (i % 200))
        event = build_energinet_event("DayAheadPrices", {
            "PriceArea": area,
            "TimeUTC": stamp.isoformat(),
            "DayAheadPriceEUR": value,
            "DayAheadPriceDKK": value * 7.45,
        })
        event_id = event["event_id"]
        assert event_id not in sent
        sent[event_id] = time.time_ns() / 1e6
        pending.append(producer.send(
            topic,
            key=event["record_key"].encode(),
            value=json.dumps(event, allow_nan=False).encode(),
        ))
    for future in pending:
        future.get(timeout=60)
    producer.flush(timeout=60)
    return time.perf_counter() - began


def spark_job(config_path, checkpoint, log):
    env = ENV | {"STREAM_CHECKPOINT_ROOT": str(checkpoint)}
    started = time.perf_counter()
    with log.open("w") as file:
        completed = subprocess.run(
            [sys.executable, "-m", "src.stream_layer.stream_job",
             "--dataset", "prices", "--mode", "process",
             "--config", str(config_path), "--once"],
            env=env, stdout=file, stderr=subprocess.STDOUT, cwd=ROOT,
        )
    duration = time.perf_counter() - started
    if completed.returncode:
        print(log.read_text(errors="replace")[-5000:])
        raise RuntimeError(f"Spark job failed ({completed.returncode}); see {log}")
    return duration


def read_output(topic):
    """Read a fixed snapshot of the isolated output topic."""
    consumer = KafkaConsumer(
        bootstrap_servers=BROKER, group_id=None, enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    try:
        partitions = [TopicPartition(topic, p) for p in (0, 1)]
        consumer.assign(partitions)
        consumer.seek_to_beginning(*partitions)
        ends = consumer.end_offsets(partitions)
        records = []
        deadline = time.monotonic() + 30
        while any(consumer.position(p) < ends[p] for p in partitions):
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Could not read all output records for {topic}")
            for partition, batch in consumer.poll(timeout_ms=1000).items():
                for msg in batch:
                    if msg.offset < ends[partition]:
                        records.append((json.loads(msg.value)["event_id"], msg.timestamp))
        return records
    finally:
        consumer.close()


def metrics(records, sent, previous_ids, duration, publish_duration, label, size):
    counts = Counter(event_id for event_id, _ in records)
    actual = set(counts)
    expected = set(sent)
    new_ids = expected - previous_ids
    times = [
        stamp - sent[event_id] for event_id, stamp in records
        if event_id in new_ids and stamp is not None
    ]
    if any(t < 0 for t in times):
        raise RuntimeError("Kafka output clock precedes producer clock; latency invalid")
    return {
        "scenario": label,
        "new_input_events": size,
        "expected_total_unique": len(expected),
        "actual_total_unique": len(actual & expected),
        "new_unique_outputs": len(actual & new_ids),
        "missing_unique": len(expected - actual),
        "unexpected_unique": len(actual - expected),
        "duplicate_output_records": sum(n - 1 for n in counts.values()),
        "publish_seconds": round(publish_duration, 3),
        "job_wall_seconds": round(duration, 3),
        "new_unique_events_per_second": round(len(actual & new_ids) / duration, 3),
        "mean_enqueue_to_output_ms": round(statistics.mean(times), 2) if times else None,
        "p95_enqueue_to_output_ms": round(statistics.quantiles(times, n=100, method="inclusive")[94], 2) if len(times) > 1 else None,
    }


def main():
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    producer = KafkaProducer(bootstrap_servers=BROKER, acks="all", linger_ms=5)
    topics_created = []
    rows = []
    scratch = tempfile.TemporaryDirectory(prefix="bddst-eval-checkpoints-")
    try:
        for size in SIZES:
            directory = OUT / f"n{size}"
            directory.mkdir()
            prefix = f"bddst.eval.{RUN.lower()}.n{size}"
            raw_topic, output_topic = prefix + ".raw", prefix + ".processed"
            create_topics(admin, [raw_topic, output_topic])
            topics_created.extend([raw_topic, output_topic])
            config = isolated_config(raw_topic, output_topic, directory)
            checkpoint = Path(scratch.name) / f"n{size}"
            sent = {}
            print(f"Publishing {size} synthetic price events...", flush=True)
            publication = publish(producer, raw_topic, 0, size, sent)
            print(f"Processing backlog; logs: {directory / 'run.log'}", flush=True)
            duration = spark_job(config, checkpoint, directory / "run.log")
            records = read_output(output_topic)
            row = metrics(records, sent, set(), duration, publication, f"backlog_{size}", size)
            rows.append(row)
            save_rows(OUT / "streaming_results.csv", rows)
            print(row, flush=True)

            if size == SIZES[-1]:
                # The first application exited successfully. Publish while the
                # processing application is offline, then restart its real
                # CLI with the SAME isolated checkpoint.
                previous_ids = set(sent)
                print(f"Publishing {RECOVERY_SIZE} events while processor is stopped...", flush=True)
                publication = publish(producer, raw_topic, size, RECOVERY_SIZE, sent)
                print("Restarting application using the original checkpoint...", flush=True)
                duration = spark_job(config, checkpoint, directory / "restart.log")
                records = read_output(output_topic)
                row = metrics(records, sent, previous_ids, duration, publication,
                              "checkpoint_restart", RECOVERY_SIZE)
                rows.append(row)
                save_rows(OUT / "streaming_results.csv", rows)
                print(row, flush=True)
        passed = all(
            r["missing_unique"] == r["unexpected_unique"] == r["duplicate_output_records"] == 0
            and r["new_input_events"] == r["new_unique_outputs"]
            for r in rows
        )
        print(f"Results: {OUT / 'streaming_results.csv'}")
        print("PASS: output reconciliation" if passed else "FAIL: inspect reconciliation results")
        return 0 if passed else 1
    finally:
        producer.close()
        if topics_created:
            try:
                # Delete only the uniquely named synthetic evaluation topics.
                admin.delete_topics(topics_created)
            except Exception as exc:
                print(f"WARNING: could not delete evaluation topics {topics_created}: {exc}")
        admin.close()
        scratch.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
