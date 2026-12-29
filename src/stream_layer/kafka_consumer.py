import argparse
import os
import tomllib
from pathlib import Path


def read_kafka_stream(
    spark,
    bootstrap_servers,
    topic,
    consumer_config
):
    return (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            bootstrap_servers
        )
        .option("subscribe", topic)
        .option(
            "startingOffsets",
            consumer_config["starting_offsets"]
        )
        .option(
            "maxOffsetsPerTrigger",
            consumer_config["max_offsets_per_trigger"]
        )
        .option(
            "failOnDataLoss",
            str(
                consumer_config["fail_on_data_loss"]
            ).lower()
        )
        .load()
        .selectExpr(
            "CAST(key AS STRING) AS kafka_key",
            "CAST(value AS STRING) AS raw_value",
            "topic AS kafka_topic",
            "partition AS kafka_partition",
            "offset AS kafka_offset",
            "timestamp AS kafka_timestamp"
        )
    )


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--dataset",
        choices=["realtime", "prices", "weather"],
        required=True
    )

    parser.add_argument(
        "--config",
        type=Path,
        default=Path("config/kafka/streaming.toml")
    )

    parser.add_argument(
        "--dry-run",
        action="store_true"
    )

    args = parser.parse_args()

    with args.config.open("rb") as file:
        config = tomllib.load(file)

    topic = config["topics"][args.dataset]
    consumer_config = config["consumer"]

    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS"
    )

    print(f"Dataset: {args.dataset}")
    print(f"Topic: {topic}")
    print(f"Consumer configuration: {consumer_config}")

    if args.dry_run:
        return

    if not bootstrap_servers:
        raise RuntimeError(
            "KAFKA_BOOTSTRAP_SERVERS is not configured"
        )

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName(f"KafkaConsumer-{args.dataset}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    try:
        stream = read_kafka_stream(
            spark,
            bootstrap_servers,
            topic,
            consumer_config
        )

        stream.printSchema()

        query = (
            stream.writeStream
            .format("console")
            .outputMode("append")
            .option("truncate", "false")
            .trigger(availableNow=True)
            .start()
        )

        query.awaitTermination()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()