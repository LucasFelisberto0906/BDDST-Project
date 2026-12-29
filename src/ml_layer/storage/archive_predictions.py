import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)


BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092",
)

TOPIC = os.getenv(
    "ML_OUTPUT_TOPIC",
    "ml-predictions",
)

OUTPUT_PATH = os.getenv(
    "PREDICTION_HISTORY_PATH",
    "data/processed/prediction_history",
)

CHECKPOINT_PATH = os.getenv(
    "PREDICTION_CHECKPOINT_PATH",
    "data/checkpoints/predictions",
)


def main():
    spark = (
        SparkSession.builder
        .appName("PredictionHistoryArchive")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # Define Kafka prediction message schema
    schema = StructType([
        StructField("schema_version", IntegerType()),
        StructField("prediction_id", StringType()),
        StructField("request_id", StringType()),
        StructField("price_area", StringType()),
        StructField("issued_at", StringType()),
        StructField("target_hour", StringType()),
        StructField("target", StringType()),
        StructField("prediction", DoubleType()),
        StructField("unit", StringType()),
        StructField("model_version", StringType()),
        StructField("source", StringType()),
    ])

    # Read prediction events from Kafka
    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    # Deserialize JSON and preserve Kafka metadata
    predictions = kafka_stream.select(
        F.from_json(
            F.col("value").cast("string"),
            schema,
        ).alias("event"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    ).select(
        "event.*",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
    )

    # Convert timestamps and remove invalid records
    predictions = (
        predictions
        .withColumn(
            "issued_at",
            F.to_timestamp("issued_at"),
        )
        .withColumn(
            "target_hour",
            F.to_timestamp("target_hour"),
        )
        .filter(F.col("schema_version") == 1)
        .dropna(subset=[
            "prediction_id",
            "price_area",
            "target_hour",
            "prediction",
        ])
        .withColumn(
            "target_day",
            F.to_date(
                F.from_utc_timestamp(
                    "target_hour",
                    "Europe/Copenhagen",
                )
            ),
        )
    )

    # Persist predictions as partitioned Parquet
    query = (
        predictions.writeStream
        .format("parquet")
        .outputMode("append")
        .partitionBy("price_area", "target_day")
        .option("path", OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="5 seconds")
        .start()
    )

    print(f"Archiving predictions to {OUTPUT_PATH}")

    query.awaitTermination()


if __name__ == "__main__":
    main()
