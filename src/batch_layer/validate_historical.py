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
    "/data/danish-electricity-intelligence/processed/historical"
)

# Read the persisted Parquet dataset
df = spark.read.parquet(PROCESSED_PATH)

print("\n--- Stored Dataset Schema ---")
df.printSchema()

print("\n--- Stored Dataset Sample ---")
df.orderBy("PriceArea", "HourUTC").show(10, truncate=False)

# Validate record count
record_count = df.count()
print(f"Total records: {record_count}")

# Validate regional coverage
df.groupBy("PriceArea").agg(
    F.count("*").alias("Records"),
    F.min("HourUTC").alias("StartUTC"),
    F.max("HourUTC").alias("EndUTC")
).show(truncate=False)

# Validate duplicate keys
duplicates = (
    df.groupBy("PriceArea", "HourUTC")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print(f"Duplicate keys: {duplicates}")

# Validate missing values
null_records = df.count() - df.dropna().count()
print(f"Records containing null values: {null_records}")

spark.stop()