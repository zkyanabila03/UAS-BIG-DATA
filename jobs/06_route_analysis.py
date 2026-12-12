
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Flight Route Analysis") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Membaca data penerbangan
df = spark.read.parquet(
    "hdfs://namenode:8020/data/processed/flights_clean"
)

# Membaca data referensi bandara
airports = spark.read.option("header", True).csv(
    "hdfs://namenode:8020/data/raw/airports.csv"
)

# Memilih penerbangan dengan kedatangan valid
valid = df.filter(
    (F.col("CANCELLED") == 0) &
    (F.col("DIVERTED") == 0) &
    F.col("ARRIVAL_DELAY").isNotNull()
)

# Menghitung keterlambatan berdasarkan rute
result = valid.groupBy(
    "ORIGIN_AIRPORT", "DESTINATION_AIRPORT"
).agg(
    F.count("*").alias("TOTAL_FLIGHTS"),
    F.sum(
        F.when(F.col("ARRIVAL_DELAY") >= 15, 1)
        .otherwise(0)
    ).alias("DELAYED_FLIGHTS"),
    F.round(F.avg("ARRIVAL_DELAY"), 2)
        .alias("AVG_DELAY_MINUTES")
)

# Referensi bandara asal
origin = airports.select(
    F.col("IATA_CODE").alias("ORIGIN_AIRPORT"),
    F.col("AIRPORT").alias("ORIGIN_NAME")
)

# Referensi bandara tujuan
destination = airports.select(
    F.col("IATA_CODE").alias("DESTINATION_AIRPORT"),
    F.col("AIRPORT").alias("DESTINATION_NAME")
)

# Join data penerbangan dengan data bandara
result = result.join(
    F.broadcast(origin), "ORIGIN_AIRPORT", "left"
).join(
    F.broadcast(destination),
    "DESTINATION_AIRPORT", "left"
)

# Menghitung persentase keterlambatan
result = result.withColumn(
    "DELAY_RATE",
    F.round(
        100.0 * F.col("DELAYED_FLIGHTS") /
        F.col("TOTAL_FLIGHTS"), 2
    )
)

matched = (
    F.col("ORIGIN_NAME").isNotNull() &
    F.col("DESTINATION_NAME").isNotNull()
)

# Validasi pencocokan kode bandara
result.agg(
    F.sum("TOTAL_FLIGHTS").alias("TOTAL_VALID_FLIGHTS"),
    F.sum(
        F.when(matched, F.col("TOTAL_FLIGHTS"))
        .otherwise(0)
    ).alias("MATCHED_FLIGHTS")
).show()

# Menampilkan 10 rute dengan keterlambatan tertinggi
print("\n=== TOP 10 RUTE KETERLAMBATAN ===")

result.filter(
    matched & (F.col("TOTAL_FLIGHTS") >= 1000)
).orderBy(
    F.desc("DELAY_RATE")
).show(10, truncate=False)

# Menyimpan seluruh hasil ke HDFS
result.write.mode("errorifexists").parquet(
    "hdfs://namenode:8020/data/analytics/route_delay"
)

spark.stop()
