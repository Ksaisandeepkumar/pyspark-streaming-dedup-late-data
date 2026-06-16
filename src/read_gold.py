import os
from pyspark.sql import SparkSession

GOLD_PATH = "data/gold"

spark = (
    SparkSession.builder
    .appName("ReadGoldData")
    .master("local[*]")
    .getOrCreate()
)

if not os.path.exists(GOLD_PATH) or not os.listdir(GOLD_PATH):
    print("Gold folder is empty. Run gold_aggregation_stream.py first.")
else:
    df = spark.read.parquet(GOLD_PATH)

    df.show(50, truncate=False)
    df.printSchema()

    print("Total Gold Records:", df.count())