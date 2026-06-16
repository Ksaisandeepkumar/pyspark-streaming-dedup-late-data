from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType
)


BRONZE_PATH = "data/bronze"
SILVER_PATH = "data/silver"
CHECKPOINT_PATH = "data/checkpoint/silver"


bronze_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("amount", DoubleType(), True),
    StructField("merchant", StringType(), True),
    StructField("location", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("source_system", StringType(), True),
    StructField("ingestion_time", TimestampType(), True),
    StructField("bronze_loaded_at", TimestampType(), True)
])


def create_spark_session():
    return (
        SparkSession.builder
        .appName("SilverDedupLateDataHandling")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    bronze_stream_df = (
        spark.readStream
        .format("parquet")
        .schema(bronze_schema)
        .load(BRONZE_PATH)
    )

    valid_df = (
        bronze_stream_df
        .filter(col("transaction_id").isNotNull())
        .filter(col("customer_id").isNotNull())
        .filter(col("event_time").isNotNull())
        .filter(col("amount") > 0)
    )

    silver_df = (
        valid_df
        .withWatermark("event_time", "10 minutes")
        .dropDuplicates(["transaction_id"])
        .withColumn("silver_loaded_at", current_timestamp())
    )

    query = (
        silver_df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", SILVER_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("Silver deduplication stream started...")
    print(f"Reading from: {BRONZE_PATH}")
    print(f"Writing to: {SILVER_PATH}")
    print("Watermark: 10 minutes")
    print("Deduplication key: transaction_id")

    query.awaitTermination()


if __name__ == "__main__":
    main()