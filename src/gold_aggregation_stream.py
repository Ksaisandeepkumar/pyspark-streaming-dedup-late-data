from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, count, sum, avg


SILVER_PATH = "data/silver"
GOLD_PATH = "data/gold"
CHECKPOINT_PATH = "data/checkpoint/gold"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("GoldAggregationStream")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    silver_schema = spark.read.parquet(SILVER_PATH).schema

    silver_stream_df = (
        spark.readStream
        .format("parquet")
        .schema(silver_schema)
        .load(SILVER_PATH)
    )

    gold_df = (
        silver_stream_df
        .withWatermark("event_time", "10 minutes")
        .groupBy(
            window(col("event_time"), "10 minutes"),
            col("merchant")
        )
        .agg(
            count("*").alias("transaction_count"),
            sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount")
        )
    )

    query = (
        gold_df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", GOLD_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("Gold aggregation stream started...")
    print(f"Reading from: {SILVER_PATH}")
    print(f"Writing to: {GOLD_PATH}")
    print("Aggregation: 10-minute transaction metrics by merchant")

    query.awaitTermination()


if __name__ == "__main__":
    main()