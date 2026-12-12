
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Airline Performance Analysis") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Membaca data bersih
df = spark.read.parquet(
    "hdfs://namenode:8020/data/processed/flights_clean"
)

# Membaca referensi nama maskapai
airlines = spark.read.option("header", True).csv(
    "hdfs://namenode:8020/data/raw/airlines.csv"
).select(
    F.col("IATA_CODE").alias("AIRLINE"),
    F.col("AIRLINE").alias("AIRLINE_NAME")
)

# Penerbangan dengan data kedatangan valid
valid = (
    (F.col("CANCELLED") == 0) &
    (F.col("DIVERTED") == 0) &
    F.col("ARRIVAL_DELAY").isNotNull()
)

# Menghitung performa maskapai
result = df.groupBy("AIRLINE").agg(
    F.count("*").alias("TOTAL_FLIGHTS"),
    F.count(F.when(valid, 1))
        .alias("VALID_ARRIVALS"),
    F.count(F.when(
        valid & (F.col("ARRIVAL_DELAY") >= 15), 1
    )).alias("DELAYED_FLIGHTS"),
    F.round(
        F.avg(F.when(valid, F.col("ARRIVAL_DELAY"))), 2
    ).alias("AVG_DELAY_MINUTES")
)

result = result.withColumn(
    "ON_TIME_RATE",
    F.round(
        100.0 * (
            F.col("VALID_ARRIVALS") -
            F.col("DELAYED_FLIGHTS")
        ) / F.col("VALID_ARRIVALS"), 2
    )
)

result = result.join(
    F.broadcast(airlines), "AIRLINE", "left"
)

result.orderBy(
    F.desc("ON_TIME_RATE")
).show(14, truncate=False)

# Menyimpan hasil analisis
result.write.mode("errorifexists").parquet(
    "hdfs://namenode:8020/data/analytics/airline_performance"
)

spark.stop()
