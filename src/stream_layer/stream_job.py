import argparse
import os
import tomllib

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.stream_layer.kafka_consumer import read_kafka_stream
from src.stream_layer.processing.normalization import (
    parse_and_validate
)
from src.stream_layer.processing.transforms import (
    process_events,
    prepare_kafka_output
)
from src.stream_layer.processing.schemas import PROCESSED_SCHEMAS


def read_config(path):

    with open(path, "rb") as file:
        return tomllib.load(file)


def apply_trigger(writer, once, config):

    if once:
        return writer.trigger(availableNow=True)

    return writer.trigger(
        processingTime=config["processing"]["trigger_interval"]
    )


def start_processing(
    spark,
    dataset,
    config,
    ingestion_config,
    broker,
    checkpoint_root,
    once
):

    source = read_kafka_stream(
        spark,
        broker,
        config["topics"][dataset],
        config["consumer"]
    )

    normalized = parse_and_validate(
        source,
        dataset,
        ingestion_config
    )

    processed = process_events(
        normalized,
        dataset,
        config["processing"]
    )

    output = prepare_kafka_output(
        processed,
        dataset
    )

    output_mode = (
        "update" if dataset == "weather" else "append"
    )

    writer = (
        output.writeStream
        .format("kafka")
        .outputMode(output_mode)
        .option("kafka.bootstrap.servers", broker)
        .option("topic", config["processed_topics"][dataset])
        .option(
            "checkpointLocation",
            f"{checkpoint_root}/processing/{dataset}"
        )
    )

    return apply_trigger(writer, once, config).start()


def start_archive(
    spark,
    dataset,
    config,
    broker,
    checkpoint_root,
    archive_root,
    once
):

    source = read_kafka_stream(
        spark,
        broker,
        config["processed_topics"][dataset],
        config["consumer"]
    )

    archive = (
        source
        .withColumn(
            "message",
            F.from_json(
                "raw_value",
                PROCESSED_SCHEMAS[dataset]
            )
        )
        .select("*", "message.*")
        .drop("message")
        .withColumn(
            "timestamp",
            F.try_to_timestamp("timestamp")
        )
    )

    if "ingested_at" in archive.columns:

        archive = archive.withColumn(
            "ingested_at",
            F.try_to_timestamp("ingested_at")
        )

    writer = (
        archive.writeStream
        .format("parquet")
        .outputMode("append")
        .option("compression", "snappy")
        .option("path", f"{archive_root}/{dataset}")
        .option(
            "checkpointLocation",
            f"{checkpoint_root}/archive/{dataset}"
        )
    )

    return apply_trigger(writer, once, config).start()


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--dataset",
        choices=["realtime", "prices", "weather"],
        required=True
    )

    parser.add_argument(
        "--mode",
        choices=["process", "archive"],
        default="process"
    )

    parser.add_argument(
        "--config",
        default="config/kafka/streaming.toml"
    )

    parser.add_argument(
        "--ingestion-config",
        default="config/ingestion.toml"
    )

    parser.add_argument(
        "--once",
        action="store_true"
    )

    args = parser.parse_args()

    config = read_config(args.config)
    ingestion_config = read_config(args.ingestion_config)

    broker = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

    checkpoint_root = os.getenv(
        "STREAM_CHECKPOINT_ROOT",
        "data/checkpoints/streaming"
    ).rstrip("/")

    archive_root = os.getenv(
        "STREAM_ARCHIVE_ROOT",
        "data/processed/streaming"
    ).rstrip("/")

    spark = (
        SparkSession.builder
        .appName(f"BDDST-{args.mode}-{args.dataset}")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.shuffle.partitions",
            config["processing"]["shuffle_partitions"]
        )
        .getOrCreate()
    )

    try:

        if args.mode == "process":

            query = start_processing(
                spark,
                args.dataset,
                config,
                ingestion_config,
                broker,
                checkpoint_root,
                args.once
            )

        else:

            query = start_archive(
                spark,
                args.dataset,
                config,
                broker,
                checkpoint_root,
                archive_root,
                args.once
            )

        query.awaitTermination()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()