from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType
)


INPUT_PATH = "data/input"
BRONZE_PATH = "data/bronze"
CHECKPOINT_PATH = "data/checkpoint/bronze"


schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("amount", DoubleType(), True),
    StructField("merchant", StringType(), True),
    StructField("location", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("source_system", StringType(), True),
    StructField("ingestion_time", TimestampType(), True)
])


def create_spark_session():
    return (
        SparkSession.builder
        .appName("BronzeStreamingIngestion")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    bronze_df = (
        spark.readStream
        .schema(schema)
        .json(INPUT_PATH)
        .withColumn("bronze_loaded_at", current_timestamp())
    )

    query = (
        bronze_df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", BRONZE_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("Bronze streaming started...")
    print(f"Reading from: {INPUT_PATH}")
    print(f"Writing to: {BRONZE_PATH}")

    query.awaitTermination()


if __name__ == "__main__":
    main()