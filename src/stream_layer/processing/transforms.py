from pyspark.sql import functions as F


def format_utc(column):
    return F.date_format(
        column,
        "yyyy-MM-dd'T'HH:mm:ssxxx"
    )


def process_weather(df, config):

    if df.isStreaming:
        df = df.withWatermark(
            "event_time",
            config["weather_watermark"]
        )

    observation = F.struct(
        F.coalesce(
            F.col("source_created_at"),
            F.col("ingested_at")
        ).alias("revision_time"),
        F.col("event_id").alias("event_id"),
        F.col("observation_value").alias("value")
    )

    grouped = (
        df.groupBy(
            "price_area",
            "station_id",
            F.window("event_time", "1 hour")
        )
        .agg(
            F.max(
                F.when(
                    F.col("parameter_id") == "temp_mean_past1h",
                    observation
                )
            ).alias("temperature_obs"),
            F.max(
                F.when(
                    F.col("parameter_id") == "wind_speed_past1h",
                    observation
                )
            ).alias("wind_obs"),
        )
    )

    return (
        grouped
        .filter(
            F.col("temperature_obs").isNotNull()
            & F.col("wind_obs").isNotNull()
        )
        .select(
            "price_area",
            "station_id",
            F.col("temperature_obs.value").alias("temperature"),
            F.col("wind_obs.value").alias("wind_speed"),
            format_utc(
                F.expr("window.start - INTERVAL 1 HOUR")
            ).alias("timestamp")
        )
    )


def process_events(normalized, dataset_type, config):

    valid = normalized.filter(
        F.col("validation_error").isNull()
    )

    if dataset_type == "weather":
        return process_weather(valid, config)

    if dataset_type not in ("prices", "realtime"):
        raise ValueError(f"Unknown dataset: {dataset_type}")

    if valid.isStreaming:

        time_column = (
            "ingested_at"
            if dataset_type == "prices"
            else "event_time"
        )

        valid = (
            valid.withWatermark(
                time_column,
                config[f"{dataset_type}_watermark"]
            )
            .dropDuplicatesWithinWatermark(["event_id"])
        )

    else:
        valid = valid.dropDuplicates(["event_id"])

    common_fields = [
        "schema_version",
        "event_id",
        "record_key",
        "price_area",
        format_utc("event_time").alias("timestamp"),
        format_utc("ingested_at").alias("ingested_at"),
    ]

    if dataset_type == "prices":

        return valid.select(
            *common_fields,
            "price_eur",
            "price_dkk"
        )

    return valid.select(
        *common_fields,
        "onshore_wind_mw",
        "offshore_wind_mw",
        "solar_mw",
        "production_lt100_mw",
        "production_ge100_mw"
    )


def prepare_kafka_output(df, dataset_type):

    if dataset_type == "weather":

        key = F.concat_ws(
            "|",
            F.col("price_area"),
            F.col("station_id"),
            F.col("timestamp")
        )

    else:
        key = F.col("record_key")

    return df.select(
        key.alias("key"),
        F.to_json(
            F.struct(*df.columns)
        ).alias("value")
    )