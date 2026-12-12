
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Flight Delay Cause Analysis") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(
    "hdfs://namenode:8020/data/processed/flights_clean"
)

# Memilih penerbangan yang terlambat
delayed = df.filter(
    (F.col("CANCELLED") == 0) &
    (F.col("DIVERTED") == 0) &
    (F.col("ARRIVAL_DELAY") >= 15)
)

causes = {
    "AIR_SYSTEM_DELAY": "Air System",
    "SECURITY_DELAY": "Security",
    "AIRLINE_DELAY": "Airline",
    "LATE_AIRCRAFT_DELAY": "Late Aircraft",
    "WEATHER_DELAY": "Weather"
}

# Menghitung total menit dari setiap penyebab
summary = delayed.agg(*[
    F.sum(c).alias(c)
    for c in causes
]).first().asDict()

total_minutes = sum(
    value or 0 for value in summary.values()
)

rows = [
    (
        label,
        int(summary[column] or 0),
        round(
            100.0 * (summary[column] or 0) /
            total_minutes, 2
        )
    )
    for column, label in causes.items()
]

result = spark.createDataFrame(
    rows,
    ["DELAY_CAUSE", "TOTAL_DELAY_MINUTES", "PERCENTAGE"]
)

result.orderBy(
    F.desc("TOTAL_DELAY_MINUTES")
).show(truncate=False)

# Menyimpan hasil ke HDFS
result.write.mode("errorifexists").parquet(
    "hdfs://namenode:8020/data/analytics/delay_causes"
)

spark.stop()
