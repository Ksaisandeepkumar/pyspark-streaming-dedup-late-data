from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

BRONZE_PATH = "data/bronze"
SILVER_PATH = "data/silver"
GOLD_PATH = "data/gold"

spark = (
    SparkSession.builder
    .appName("ProjectSummary")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def read_parquet_safe(path, name):
    try:
        df = spark.read.parquet(path)
        print(f"\n{name} loaded successfully")
        return df
    except Exception as e:
        print(f"\n{name} not available yet: {e}")
        return None


bronze_df = read_parquet_safe(BRONZE_PATH, "Bronze")
silver_df = read_parquet_safe(SILVER_PATH, "Silver")
gold_df = read_parquet_safe(GOLD_PATH, "Gold")

if bronze_df is not None:
    print("\n===== BRONZE SUMMARY =====")
    print("Total Bronze Records:", bronze_df.count())

    print("\nDuplicate transaction_ids in Bronze:")
    bronze_df.groupBy("transaction_id") \
        .agg(count("*").alias("record_count")) \
        .filter(col("record_count") > 1) \
        .show(truncate=False)

    print("\nInvalid records in Bronze:")
    bronze_df.filter(
        col("transaction_id").isNull() |
        col("customer_id").isNull() |
        col("event_time").isNull() |
        (col("amount") <= 0)
    ).show(truncate=False)


if silver_df is not None:
    print("\n===== SILVER SUMMARY =====")
    print("Total Silver Records:", silver_df.count())
    print("Unique Transaction IDs:", silver_df.select("transaction_id").distinct().count())

    print("\nSilver sample records:")
    silver_df.show(20, truncate=False)


if gold_df is not None:
    print("\n===== GOLD SUMMARY =====")
    print("Total Gold Records:", gold_df.count())

    print("\nGold aggregation sample:")
    gold_df.show(20, truncate=False)