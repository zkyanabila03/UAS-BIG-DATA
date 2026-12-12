
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Flight Dataset Verification") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

df = spark.read.option("header", True).csv(
    "hdfs://namenode:8020/data/raw/flights.csv"
)

print("Jumlah baris:", df.count())
print("Jumlah kolom:", len(df.columns))

df.select(
    "YEAR", "MONTH", "AIRLINE",
    "ORIGIN_AIRPORT", "DESTINATION_AIRPORT",
    "ARRIVAL_DELAY"
).show(5, truncate=False)

spark.stop()