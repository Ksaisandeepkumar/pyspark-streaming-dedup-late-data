import os
from pyspark.sql import SparkSession

SILVER_PATH = "data/silver"

spark = (
    SparkSession.builder
    .appName("ReadSilverData")
    .master("local[*]")
    .getOrCreate()
)

if not os.path.exists(SILVER_PATH) or not os.listdir(SILVER_PATH):
    print("Silver folder is empty. Run silver_dedup_stream.py first.")
else:
    df = spark.read.parquet(SILVER_PATH)

    df.show(50, truncate=False)
    df.printSchema()

    print("Total Silver Records:", df.count())
    print("Unique Transaction IDs:", df.select("transaction_id").distinct().count())