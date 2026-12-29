from pyspark.sql import functions as F

from src.stream_layer.processing.schemas import EVENT_SCHEMAS


def is_finite(column):

    return (
        column.isNotNull()
        & ~F.isnan(column)
        & (F.abs(column) != float("inf"))
    )


def parse_and_validate(stream, dataset_type, ingestion_config):

    schema = EVENT_SCHEMAS[dataset_type]

    df = (
        stream
        .withColumn(
            "_event",
            F.from_json(F.col("raw_value"), schema)
        )
        .select("*", "_event.*")
        .drop("_event")
        .withColumn(
            "event_time",
            F.try_to_timestamp("event_time")
        )
        .withColumn(
            "ingested_at",
            F.try_to_timestamp("ingested_at")
        )
    )

    areas = ingestion_config["energinet"]["areas"]

    checks = [
        (
            F.col("schema_version") == 1,
            "unsupported_schema_version"
        ),
        (
            F.length(F.trim("event_id")) > 0,
            "missing_event_id"
        ),
        (
            F.length(F.trim("record_key")) > 0,
            "missing_record_key"
        ),
        (
            F.col("record_key") == F.col("kafka_key"),
            "invalid_kafka_key"
        ),
        (
            F.col("price_area").isin(*areas),
            "invalid_price_area"
        ),
        (
            F.col("event_time").isNotNull(),
            "invalid_event_time"
        ),
        (
            F.col("ingested_at").isNotNull(),
            "invalid_ingestion_time"
        ),
    ]

    if dataset_type == "prices":

        df = (
            df
            .withColumn(
                "price_eur",
                F.col("payload.DayAheadPriceEUR")
            )
            .withColumn(
                "price_dkk",
                F.col("payload.DayAheadPriceDKK")
            )
        )

        checks.extend([
            (
                F.col("source") == "energinet",
                "invalid_source"
            ),
            (
                F.col("dataset")
                == ingestion_config["energinet"]["prices"],
                "invalid_dataset"
            ),
            (
                F.col("price_area")
                == F.col("payload.PriceArea"),
                "price_area_mismatch"
            ),
            (
                F.col("event_time")
                == F.try_to_timestamp("payload.TimeUTC"),
                "event_time_mismatch"
            ),
            (
                is_finite(F.col("price_eur")),
                "invalid_eur_price"
            ),
            (
                is_finite(F.col("price_dkk")),
                "invalid_dkk_price"
            ),
        ])

    elif dataset_type == "realtime":

        df = (
            df
            .withColumn(
                "onshore_wind_mw",
                F.col("payload.OnshoreWindPower")
            )
            .withColumn(
                "offshore_wind_mw",
                F.col("payload.OffshoreWindPower")
            )
            .withColumn(
                "solar_mw",
                F.col("payload.SolarPower")
            )
            .withColumn(
                "production_lt100_mw",
                F.col("payload.ProductionLt100MW")
            )
            .withColumn(
                "production_ge100_mw",
                F.col("payload.ProductionGe100MW")
            )
        )

        checks.extend([
            (
                F.col("source") == "energinet",
                "invalid_source"
            ),
            (
                F.col("dataset")
                == ingestion_config["energinet"]["realtime"],
                "invalid_dataset"
            ),
            (
                F.col("price_area")
                == F.col("payload.PriceArea"),
                "price_area_mismatch"
            ),
            (
                F.col("event_time")
                == F.try_to_timestamp("payload.Minutes5UTC"),
                "event_time_mismatch"
            ),
            (
                is_finite(F.col("onshore_wind_mw")),
                "invalid_onshore_wind"
            ),
            (
                is_finite(F.col("offshore_wind_mw")),
                "invalid_offshore_wind"
            ),
            (
                is_finite(F.col("solar_mw")),
                "invalid_solar"
            ),
        ])

    elif dataset_type == "weather":

        stations = ingestion_config["dmi"]["stations"]

        station_mapping = F.create_map(*[
            F.lit(item)
            for pair in stations.items()
            for item in pair
        ])

        df = (
            df
            .withColumn(
                "observation_value",
                F.col("payload.properties.value")
            )
            .withColumn(
                "source_created_at",
                F.try_to_timestamp(
                    "payload.properties.created"
                )
            )
        )

        checks.extend([
            (
                F.col("source") == "dmi",
                "invalid_source"
            ),
            (
                F.col("dataset") == "metObs.observation",
                "invalid_dataset"
            ),
            (
                F.col("station_id")
                == F.element_at(
                    station_mapping,
                    F.col("price_area")
                ),
                "invalid_station"
            ),
            (
                F.col("station_id")
                == F.col("payload.properties.stationId"),
                "station_mismatch"
            ),
            (
                F.col("parameter_id").isin(
                    *ingestion_config["dmi"]["parameters"]
                ),
                "invalid_parameter"
            ),
            (
                F.col("parameter_id")
                == F.col("payload.properties.parameterId"),
                "parameter_mismatch"
            ),
            (
                F.col("event_time")
                == F.try_to_timestamp(
                    "payload.properties.observed"
                ),
                "event_time_mismatch"
            ),
            (
                is_finite(F.col("observation_value")),
                "invalid_weather_value"
            ),
            (
                (F.col("parameter_id") != "wind_speed_past1h")
                | (F.col("observation_value") >= 0),
                "negative_wind_speed"
            ),
        ])

    error = F.lit(None).cast("string")

    for condition, message in reversed(checks):

        error = F.when(
            ~F.coalesce(condition, F.lit(False)),
            F.lit(message)
        ).otherwise(error)

    return df.withColumn("validation_error", error)