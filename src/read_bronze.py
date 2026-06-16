from pyspark.sql import SparkSession

BRONZE_PATH = "data/bronze"

spark = (
    SparkSession.builder
    .appName("ReadBronzeData")
    .master("local[*]")
    .getOrCreate()
)

df = spark.read.parquet(BRONZE_PATH)

df.show(20, truncate=False)
df.printSchema()

print("Total Bronze Records:", df.count())