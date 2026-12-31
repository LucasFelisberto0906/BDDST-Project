from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("HistoricalDatasetValidation")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

PROCESSED_PATH = (
    "hdfs://namenode:9000"
    "/data/danish-electricity-intelligence/processed"
)

PRODUCTION_REQUIRED = [
    "GrossConsumptionMWh",
    "OffshoreWindLt100MW_MWh", "OffshoreWindGe100MW_MWh",
    "OnshoreWindLt50kW_MWh", "OnshoreWindGe50kW_MWh",
    "SolarPowerLt10kW_MWh", "SolarPowerGe10Lt40kW_MWh",
    "SolarPowerGe40kW_MWh", "SolarPowerSelfConMWh",
]

PRODUCTION_OPTIONAL = [
    "CentralPowerMWh",
    "LocalPowerMWh",
    "CommercialPowerMWh",
    "LocalPowerSelfConMWh",
    "HydroPowerMWh",
    "PowerToHeatMWh",
]

DATASETS = [
    ("prices", "TimeUTC", ["DayAheadPriceEUR", "DayAheadPriceDKK"], []),
    ("production", "HourUTC", PRODUCTION_REQUIRED, PRODUCTION_OPTIONAL),
    ("weather", "HourUTC", ["TemperatureC", "WindSpeedMS"], []),
    ("historical", "HourUTC", [
        "AvgPriceDKK", "AvgPriceEUR", "GrossConsumptionMWh",
        "WindProductionMWh", "SolarProductionMWh",
        "TemperatureC", "WindSpeedMS",
    ], []),
]

try:
    for name, time_col, required, optional in DATASETS:
        print(f"\n--- Validating persisted {name} ---")
        df = spark.read.parquet(f"{PROCESSED_PATH}/{name}")
        keys = ["PriceArea", time_col]
        expected = set(keys + required + optional)
        missing = expected - set(df.columns)
        if missing:
            raise ValueError(f"{name}: missing columns {sorted(missing)}")

        schema = dict(df.dtypes)
        if schema["PriceArea"] != "string" or schema[time_col] != "timestamp":
            raise ValueError(f"{name}: invalid key types")
        if any(schema[field] != "double" for field in required + optional):
            raise ValueError(f"{name}: invalid numeric field types")

        invalid = (
            F.col("PriceArea").isNull()
            | (~F.col("PriceArea").isin("DK1", "DK2"))
            | F.col(time_col).isNull()
            | (F.col(time_col) != F.date_trunc("minute", F.col(time_col)))
        )
        if name == "prices":
            invalid = invalid | (~F.minute(time_col).isin(0, 15, 30, 45))
        else:
            invalid = invalid | (
                F.col(time_col) != F.date_trunc("hour", F.col(time_col))
            )

        for field in required:
            invalid = invalid | F.col(field).isNull() | F.isnan(field) | (
                F.abs(F.col(field)) >= float("inf")
            )
        for field in optional:
            invalid = invalid | (
                F.col(field).isNotNull() & (
                    F.isnan(field) | (F.abs(F.col(field)) >= float("inf"))
                )
            )
        if "WindSpeedMS" in required:
            invalid = invalid | (F.col("WindSpeedMS") < 0)

        coverage = df.groupBy("PriceArea").agg(
            F.count("*").alias("Records"),
            F.min(time_col).alias("StartUTC"),
            F.max(time_col).alias("EndUTC"),
            F.sum(F.when(invalid, 1).otherwise(0)).alias("InvalidRecords"),
        ).collect()

        for row in coverage:
            print(row.asDict())
        if {row["PriceArea"] for row in coverage} != {"DK1", "DK2"}:
            raise ValueError(f"{name}: missing or unexpected regions")
        if any(row["InvalidRecords"] for row in coverage):
            raise ValueError(f"{name}: invalid records")

        duplicates = df.groupBy(*keys).count().filter(
            F.col("count") > 1
        ).count()
        print(f"Total records: {sum(row['Records'] for row in coverage)}")
        print(f"Duplicate keys: {duplicates}")
        if duplicates:
            raise ValueError(f"{name}: duplicate keys")

    print("\n--- All Data Quality Checks Passed ---")
finally:
    spark.stop()