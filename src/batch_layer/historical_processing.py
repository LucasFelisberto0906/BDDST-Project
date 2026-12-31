from pyspark.sql import SparkSession
from pyspark.sql.functions import explode
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    DoubleType, ArrayType
)

spark = (
    SparkSession.builder
    .appName("HistoricalElectricityProcessing")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

RAW_PATH = (
    "hdfs://namenode:9000"
    "/data/danish-electricity-intelligence/raw/historical"
)

# Explicit input schemas -- NEW --
price_record_schema = StructType([
    StructField("TimeUTC", StringType(), True),
    StructField("PriceArea", StringType(), True),
    StructField("DayAheadPriceDKK", DoubleType(), True),
    StructField("DayAheadPriceEUR", DoubleType(), True),
])

prices_schema = StructType([
    StructField(
        "records",
        ArrayType(price_record_schema),
        True
    )
])

production_record_schema = StructType([
    StructField("HourUTC", StringType(), True),
    StructField("PriceArea", StringType(), True),
    StructField("GrossConsumptionMWh", DoubleType(), True),

    StructField("CentralPowerMWh", DoubleType(), True),
    StructField("LocalPowerMWh", DoubleType(), True),
    StructField("CommercialPowerMWh", DoubleType(), True),
    StructField("LocalPowerSelfConMWh", DoubleType(), True),
    StructField("HydroPowerMWh", DoubleType(), True),
    StructField("PowerToHeatMWh", DoubleType(), True),

    StructField("OffshoreWindLt100MW_MWh", DoubleType(), True),
    StructField("OffshoreWindGe100MW_MWh", DoubleType(), True),    StructField("OnshoreWindLt50kW_MWh", DoubleType(), True),
    StructField("OnshoreWindGe50kW_MWh", DoubleType(), True),

    StructField("SolarPowerLt10kW_MWh", DoubleType(), True),
    StructField("SolarPowerGe10Lt40kW_MWh", DoubleType(), True),
    StructField("SolarPowerGe40kW_MWh", DoubleType(), True),
    StructField("SolarPowerSelfConMWh", DoubleType(), True),
])

production_schema = StructType([
    StructField(
        "records",
        ArrayType(production_record_schema),
        True
    )
])

# DMI meteorological observations

weather_properties_schema = StructType([
    StructField("stationId", StringType(), True),
    StructField("parameterId", StringType(), True),
    StructField("observed", StringType(), True),
    StructField("created", StringType(), True),
    StructField("value", DoubleType(), True),
])

weather_feature_schema = StructType([
    StructField(
        "properties",
        weather_properties_schema,
        True
    )
])

weather_schema = StructType([
    StructField(
        "features",
        ArrayType(weather_feature_schema),
        True
    )
])


# -- MODIFIED --
# Read historical electricity prices
# prices = (
#     spark.read.option("multiLine", "true")
#     .json(f"{RAW_PATH}/DayAheadPrices_*.json")
#     .select(explode("records").alias("record"))
#     .select("record.*")
# )

prices = (
    spark.read
    .schema(prices_schema)
    .option("multiLine", "true")
    .option("mode", "FAILFAST")
    .json(f"{RAW_PATH}/DayAheadPrices_*.json")
    .select(explode("records").alias("record"))
    .select("record.*")
)

# Read electricity production and consumption
# production = (
#     spark.read.option("multiLine", "true")
#     .json(f"{RAW_PATH}/ProductionConsumptionSettlement_*.json")
#     .select(explode("records").alias("record"))
#     .select("record.*")
# )

production = (
    spark.read
    .schema(production_schema)
    .option("multiLine", "true")
    .option("mode", "FAILFAST")
    .json(
        f"{RAW_PATH}/ProductionConsumptionSettlement_*.json"
    )
    .select(explode("records").alias("record"))
    .select("record.*")
)

# # Read historical weather observations
# weather = (
#     spark.read.option("multiLine", "true")
#     .json(f"{RAW_PATH}/dmi_*.json")
#     .select(explode("features").alias("feature"))
#     .select("feature.properties.*")
# )

weather = (
    spark.read
    .schema(weather_schema)
    .option("multiLine", "true")
    .option("mode", "FAILFAST")
    .json(f"{RAW_PATH}/dmi_*.json")
    .select(explode("features").alias("feature"))
    .select("feature.properties.*")
)


# Inspect datasets
for name, df in [
    ("Electricity Prices", prices),
    ("Production and Consumption", production),
    ("Weather Observations", weather),
]:
    print(f"\n--- {name} ---")
    df.printSchema()
    print(f"Record count: {df.count()}")
    df.show(5, truncate=False)


print("\n--- Electricity Price Coverage ---")

prices.groupBy("PriceArea").agg(
    F.min("TimeUTC").alias("StartUTC"),
    F.max("TimeUTC").alias("EndUTC"),
    F.count("*").alias("Records")
).show(truncate=False)

print("\n--- Production and Consumption Coverage ---")

production.groupBy("PriceArea").agg(
    F.min("HourUTC").alias("StartUTC"),
    F.max("HourUTC").alias("EndUTC"),
    F.count("*").alias("Records")
).show(truncate=False)

print("\n--- Weather Coverage ---")

weather.groupBy("stationId", "parameterId").agg(
    F.min("observed").alias("StartUTC"),
    F.max("observed").alias("EndUTC"),
    F.count("*").alias("Records")
).show(truncate=False)

# Parse electricity price timestamps
prices_parsed = prices.withColumn(
    "TimestampUTC",
    F.try_to_timestamp("TimeUTC")
)

# Validate electricity price records
valid_price = F.coalesce(
    (
        F.col("PriceArea").isin("DK1", "DK2")
        & F.col("TimestampUTC").isNotNull()
        & F.minute("TimestampUTC").isin(0, 15, 30, 45)
        & (
            F.col("TimestampUTC")
            == F.date_trunc("minute", F.col("TimestampUTC"))
        )
        & F.col("DayAheadPriceDKK").isNotNull()
        & F.col("DayAheadPriceEUR").isNotNull()
        & (~F.isnan("DayAheadPriceDKK"))
        & (~F.isnan("DayAheadPriceEUR"))
        & (F.abs(F.col("DayAheadPriceDKK")) < float("inf"))
        & (F.abs(F.col("DayAheadPriceEUR")) < float("inf"))
    ),
    F.lit(False)
)

prices_clean = prices_parsed.filter(valid_price)
prices_invalid = prices_parsed.filter(~valid_price)

# The serving table retains the original 15-minute resolution.
serving_prices = prices_clean.select(
    "PriceArea",
    F.col("TimestampUTC").alias("TimeUTC"),
    "DayAheadPriceEUR",
    "DayAheadPriceDKK"
)

if serving_prices.groupBy("PriceArea", "TimeUTC").count().filter(
    F.col("count") > 1
).limit(1).count():
    raise ValueError("Duplicate 15-minute electricity price keys")

print("\n--- Electricity Price Quality ---")

prices_parsed.groupBy("PriceArea").agg(    F.count("*").alias("TotalRecords"),
    F.sum(F.when(valid_price, 1).otherwise(0)).alias("ValidRecords"),
    F.sum(F.when(~valid_price, 1).otherwise(0)).alias("InvalidRecords"),
    F.round(
        F.avg(valid_price.cast("double")) * 100, 2
    ).alias("ValidityPercentage")
).show(truncate=False)

# Aggregate 15-minute prices into hourly prices
hourly_prices = (
    prices_clean
    .withColumn(
        "HourUTC",
        F.date_trunc("hour", F.col("TimestampUTC"))
    )
    .groupBy("PriceArea", "HourUTC")
    .agg(
        F.avg("DayAheadPriceDKK").alias("AvgPriceDKK"),
        F.avg("DayAheadPriceEUR").alias("AvgPriceEUR"),
        F.count("*").alias("PriceRecordCount"),
        F.countDistinct("TimestampUTC").alias("DistinctIntervals")
    )
)

# Keep hours with four distinct price observations
hourly_prices = hourly_prices.filter(
    (F.col("PriceRecordCount") == 4) &
    (F.col("DistinctIntervals") == 4)
)

print("\n--- Aggregated Hourly Electricity Prices ---")

hourly_prices.orderBy("PriceArea", "HourUTC").show(
    10, truncate=False
)

print(f"Hourly price records: {hourly_prices.count()}")

# Parse production timestamps
production_parsed = production.withColumn(
    "HourUTC",
    F.try_to_timestamp("HourUTC")
)

# Required numerical attributes
production_fields = [
    "GrossConsumptionMWh",

    "OffshoreWindLt100MW_MWh",
    "OffshoreWindGe100MW_MWh",
    "OnshoreWindLt50kW_MWh",
    "OnshoreWindGe50kW_MWh",

    "SolarPowerLt10kW_MWh",
    "SolarPowerGe10Lt40kW_MWh",
    "SolarPowerGe40kW_MWh",
    "SolarPowerSelfConMWh",
]

# Validate geographical and temporal attributes
valid_production = (
    F.col("PriceArea").isin("DK1", "DK2")
    & F.col("HourUTC").isNotNull()
    & (
        F.col("HourUTC")
        == F.date_trunc("hour", F.col("HourUTC"))
    )
)

# Validate numerical attributes
for field in production_fields:
    valid_production = (
        valid_production
        & F.col(field).isNotNull()
        & (~F.isnan(field))
        & (F.abs(F.col(field)) < float("inf"))
    )

# These serving attributes may be missing in the source, but must be
# finite if supplied. Missing values remain NULL, not zero.
optional_production_fields = [
    "CentralPowerMWh",
    "LocalPowerMWh",
    "CommercialPowerMWh",
    "LocalPowerSelfConMWh",
    "HydroPowerMWh",
    "PowerToHeatMWh",
]
for field in optional_production_fields:
    valid_production = valid_production & (
        F.col(field).isNull()
        | ((~F.isnan(field)) & (F.abs(F.col(field)) < float("inf")))
    )

valid_production = F.coalesce(    valid_production,
    F.lit(False)
)

# Separate valid and invalid observations
production_valid = production_parsed.filter(
    valid_production
)

production_invalid = production_parsed.filter(
    ~valid_production
)

# Production and consumption quality metrics
print("\n--- Production and Consumption Quality ---")

production_parsed.groupBy("PriceArea").agg(
    F.count("*").alias("TotalRecords"),

    F.sum(
        F.when(valid_production, 1).otherwise(0)
    ).alias("ValidRecords"),

    F.sum(
        F.when(~valid_production, 1).otherwise(0)
    ).alias("InvalidRecords"),

    F.round(
        F.avg(valid_production.cast("double")) * 100,
        2
    ).alias("ValidityPercentage")

).show(truncate=False)

# Calculate production and consumption metrics
production_clean = (
    production_valid
    .withColumn(
        "WindProductionMWh",
        F.col("OffshoreWindGe100MW_MWh") +
        F.col("OffshoreWindLt100MW_MWh") +
        F.col("OnshoreWindGe50kW_MWh") +
        F.col("OnshoreWindLt50kW_MWh")
    )
    .withColumn(
        "SolarProductionMWh",
        F.col("SolarPowerGe10Lt40kW_MWh") +
        F.col("SolarPowerGe40kW_MWh") +
        F.col("SolarPowerLt10kW_MWh") +
        F.col("SolarPowerSelfConMWh")
    )
    .select(
        "PriceArea",
        "HourUTC",
        "GrossConsumptionMWh",
        "WindProductionMWh",
        "SolarProductionMWh"
    )
)

print("\n--- Transformed Production and Consumption ---")

production_clean.orderBy("PriceArea", "HourUTC").show(
    10, truncate=False
)

print(f"Production records: {production_clean.count()}")

# Parse and map weather observations
weather_parsed = (
    weather
    .withColumn(
        "PriceArea",
        F.when(F.col("stationId") == "06120", "DK1")
        .when(F.col("stationId") == "06188", "DK2")
    )
    .withColumn(
        "ObservedUTC",
        F.try_to_timestamp("observed")
    )
)

# Validate weather observations
valid_weather = F.coalesce(
    (
        F.col("PriceArea").isNotNull()
        & F.col("ObservedUTC").isNotNull()
        & (
            F.col("ObservedUTC")
            == F.date_trunc("hour", F.col("ObservedUTC"))
        )
        & F.col("parameterId").isin(
            "temp_mean_past1h",
            "wind_speed_past1h"
        )
        & F.col("value").isNotNull()
        & (~F.isnan("value"))
        & (F.abs(F.col("value")) < float("inf"))
        & (
            (F.col("parameterId") != "wind_speed_past1h")
            | (F.col("value") >= 0)
        )
    ),
    F.lit(False)
)

# Separate valid and invalid observations
weather_valid = weather_parsed.filter(valid_weather)
weather_invalid = weather_parsed.filter(~valid_weather)

# Align observations to the preceding hour
weather_clean = weather_valid.withColumn(
    "HourUTC",
    F.col("ObservedUTC") - F.expr("INTERVAL 1 HOUR")
)

# Weather quality metrics
print("\n--- Weather Quality ---")

weather_parsed.groupBy("stationId", "parameterId").agg(
    F.count("*").alias("TotalRecords"),

    F.sum(
        F.when(valid_weather, 1).otherwise(0)
    ).alias("ValidRecords"),

    F.sum(
        F.when(~valid_weather, 1).otherwise(0)
    ).alias("InvalidRecords"),

    F.round(
        F.avg(valid_weather.cast("double")) * 100,
        2
    ).alias("ValidityPercentage")

).show(truncate=False)

# Remove identical weather observations
weather_keys = [
    "PriceArea",
    "HourUTC",
    "parameterId"
]

weather_unique = (
    weather_clean
    .select(*weather_keys, "value")
    .dropDuplicates()
)

# Identify conflicting observations
weather_conflicts = (
    weather_unique
    .groupBy(*weather_keys)
    .count()
    .filter(F.col("count") > 1)
    .select(*weather_keys)
)

print(
    f"Conflicting weather keys: "
    f"{weather_conflicts.count()}"
)

# Exclude conflicting observations
weather_clean = weather_unique.join(
    weather_conflicts,
    weather_keys,
    "left_anti"
)

# Convert weather parameters from rows into columns
hourly_weather = (
    weather_clean
    .groupBy("PriceArea", "HourUTC")
    .pivot(
        "parameterId",
        ["temp_mean_past1h", "wind_speed_past1h"]
    )
    .agg(F.avg("value"))
    .withColumnRenamed(
        "temp_mean_past1h", "TemperatureC"
    )
    .withColumnRenamed(
        "wind_speed_past1h", "WindSpeedMS"
    )
    .dropna()
)

print("\n--- Transformed Hourly Weather ---")

hourly_weather.orderBy("PriceArea", "HourUTC").show(
    10, truncate=False
)

print(f"Hourly weather records: {hourly_weather.count()}")

# Define the composite join key
join_keys = ["PriceArea", "HourUTC"]

# Validate uniqueness before joining
for name, df in [
    ("Electricity prices", hourly_prices),
    ("Production", production_clean),
    ("Weather", hourly_weather)
]:
    duplicates = (
        df.groupBy(*join_keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(f"{name} duplicate keys: {duplicates}")

    if duplicates > 0:
        raise ValueError(f"Duplicate keys found in {name}")

# Evaluate coverage across the integrated sources
join_coverage = (
    hourly_prices
    .select(*join_keys)
    .join(
        production_clean.select(*join_keys)
        .withColumn("HasProduction", F.lit(True)),
        join_keys,
        "left"
    )
    .join(
        hourly_weather.select(*join_keys)
        .withColumn("HasWeather", F.lit(True)),
        join_keys,
        "left"
    )
)

print("\n--- Historical Join Coverage ---")

join_coverage.groupBy("PriceArea").agg(
    F.count("*").alias("ValidPriceHours"),

    F.sum(
        F.when(
            F.col("HasProduction").isNull(), 1
        ).otherwise(0)
    ).alias("MissingProductionHours"),

    F.sum(
        F.when(
            F.col("HasWeather").isNull(), 1
        ).otherwise(0)
    ).alias("MissingWeatherHours"),

    F.sum(
        F.when(
            F.col("HasProduction").isNotNull()
            & F.col("HasWeather").isNotNull(),
            1
        ).otherwise(0)
    ).alias("CompleteHours")

).show(truncate=False)

# Join electricity prices, production and weather
historical_dataset = (
    hourly_prices
    .join(production_clean, join_keys, "inner")
    .join(hourly_weather, join_keys, "inner")
    .drop("PriceRecordCount", "DistinctIntervals")
)

print("\n--- Integrated Historical Dataset ---")

historical_dataset.printSchema()

historical_dataset.orderBy(
    "PriceArea", "HourUTC"
).show(10, truncate=False)

print(f"Final record count: {historical_dataset.count()}")

# Validate coverage by electricity region
historical_dataset.groupBy("PriceArea").agg(
    F.count("*").alias("Records"),
    F.min("HourUTC").alias("StartUTC"),
    F.max("HourUTC").alias("EndUTC")
).show(truncate=False)


# Store each validated source independently as well as the integrated
# hourly dataset. Prices and production retain their own coverage.
PROCESSED_PATH = (
    "hdfs://namenode:9000"
    "/data/danish-electricity-intelligence/processed"
)

for name, frame in [
    ("prices", serving_prices),
    ("production", production_valid),
    ("weather", hourly_weather),
    ("historical", historical_dataset),
]:
    destination = f"{PROCESSED_PATH}/{name}"
    (
        frame.repartition("PriceArea")
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("PriceArea")
        .parquet(destination)
    )
    print(f"Stored {name}: {destination}")

print("\n--- All Historical Datasets Successfully Stored ---")

spark.stop()