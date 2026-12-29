from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)


PRICE_SCHEMA = StructType([
    StructField("TimeUTC", StringType(), True),
    StructField("PriceArea", StringType(), True),
    StructField("DayAheadPriceEUR", DoubleType(), True),
    StructField("DayAheadPriceDKK", DoubleType(), True),
])


PRODUCTION_SCHEMA = StructType([
    StructField("Minutes5UTC", StringType(), True),
    StructField("PriceArea", StringType(), True),
    StructField("OnshoreWindPower", DoubleType(), True),
    StructField("OffshoreWindPower", DoubleType(), True),
    StructField("SolarPower", DoubleType(), True),
    StructField("ProductionLt100MW", DoubleType(), True),
    StructField("ProductionGe100MW", DoubleType(), True),
])


WEATHER_SCHEMA = StructType([
    StructField("id", StringType(), True),

    StructField("properties", StructType([
        StructField("stationId", StringType(), True),
        StructField("parameterId", StringType(), True),
        StructField("observed", StringType(), True),
        StructField("created", StringType(), True),
        StructField("value", DoubleType(), True),
    ]), True),
])


def build_event_schema(payload_schema):

    return StructType([
        StructField("schema_version", IntegerType(), True),
        StructField("event_id", StringType(), True),
        StructField("record_key", StringType(), True),
        StructField("source", StringType(), True),
        StructField("dataset", StringType(), True),
        StructField("price_area", StringType(), True),
        StructField("station_id", StringType(), True),
        StructField("parameter_id", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("ingested_at", StringType(), True),
        StructField("payload", payload_schema, True),
    ])


EVENT_SCHEMAS = {
    "prices": build_event_schema(PRICE_SCHEMA),
    "realtime": build_event_schema(PRODUCTION_SCHEMA),
    "weather": build_event_schema(WEATHER_SCHEMA),
}

PROCESSED_COMMON_FIELDS = [
    StructField("schema_version", IntegerType(), True),
    StructField("event_id", StringType(), True),
    StructField("record_key", StringType(), True),
    StructField("price_area", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("ingested_at", StringType(), True),
]


PROCESSED_SCHEMAS = {

    "prices": StructType(PROCESSED_COMMON_FIELDS + [
        StructField("price_eur", DoubleType(), True),
        StructField("price_dkk", DoubleType(), True),
    ]),

    "realtime": StructType(PROCESSED_COMMON_FIELDS + [
        StructField("onshore_wind_mw", DoubleType(), True),
        StructField("offshore_wind_mw", DoubleType(), True),
        StructField("solar_mw", DoubleType(), True),
        StructField("production_lt100_mw", DoubleType(), True),
        StructField("production_ge100_mw", DoubleType(), True),
    ]),

    "weather": StructType([
        StructField("price_area", StringType(), True),
        StructField("station_id", StringType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("wind_speed", DoubleType(), True),
        StructField("timestamp", StringType(), True),
    ]),
}