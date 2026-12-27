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

    StructField("OffshoreWindLt100MW_MWh", DoubleType(), True),
    StructField("OffshoreWindGe100MW_MWh", DoubleType(), True),
    StructField("OnshoreWindLt50kW_MWh", DoubleType(), True),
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

# Convert electricity price timestamps
prices_clean = (
    prices
    .withColumn("TimestampUTC", F.to_timestamp("TimeUTC"))
    .filter(F.col("PriceArea").isin("DK1", "DK2"))
    .dropna(subset=[
        "TimestampUTC",
        "DayAheadPriceDKK",
        "DayAheadPriceEUR"
    ])
)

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

# Clean and transform production and consumption
production_clean = (
    production
    .withColumn("HourUTC", F.to_timestamp("HourUTC"))
    .filter(F.col("PriceArea").isin("DK1", "DK2"))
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
    .dropna()
)

print("\n--- Transformed Production and Consumption ---")

production_clean.orderBy("PriceArea", "HourUTC").show(
    10, truncate=False
)

print(f"Production records: {production_clean.count()}")

# Clean and align weather observations
weather_clean = (
    weather
    .withColumn(
        "PriceArea",
        F.when(F.col("stationId") == "06120", "DK1")
        .when(F.col("stationId") == "06188", "DK2")
    )
    .withColumn(
        "ObservedUTC",
        F.to_timestamp("observed")
    )
    .withColumn(
        "HourUTC",
        F.col("ObservedUTC") - F.expr("INTERVAL 1 HOUR")
    )
    .filter(
        F.col("parameterId").isin(
            "temp_mean_past1h",
            "wind_speed_past1h"
        )
    )
    .dropna(subset=[
        "PriceArea",
        "HourUTC",
        "parameterId",
        "value"
    ])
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


# Define the processed HDFS destination
PROCESSED_PATH = (
    "hdfs://namenode:9000"
    "/data/danish-electricity-intelligence/processed/historical"
)

# Store the integrated dataset as partitioned Parquet
(
    historical_dataset
    .repartition("PriceArea")
    .write
    .mode("overwrite")
    .option("compression", "snappy")
    .partitionBy("PriceArea")
    .parquet(PROCESSED_PATH)
)

print("\n--- Historical Dataset Successfully Stored ---")
print(f"Output location: {PROCESSED_PATH}")

spark.stop()