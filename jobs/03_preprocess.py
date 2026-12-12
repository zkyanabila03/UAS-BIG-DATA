
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Flight Data Preprocessing") \
    .config("spark.sql.shuffle.partitions", "32") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Membaca dataset
df = spark.read.option("header", True).csv(
    "hdfs://namenode:8020/data/raw/flights.csv"
)

before = df.count()

# Menghapus baris yang sepenuhnya identik
clean_df = df.dropDuplicates()

# Konversi tipe data numerik
numeric_columns = [
    "YEAR", "MONTH", "DAY", "DAY_OF_WEEK",
    "DEPARTURE_DELAY", "TAXI_OUT",
    "SCHEDULED_TIME", "ELAPSED_TIME",
    "AIR_TIME", "DISTANCE", "TAXI_IN",
    "ARRIVAL_DELAY", "DIVERTED", "CANCELLED",
    "AIR_SYSTEM_DELAY", "SECURITY_DELAY",
    "AIRLINE_DELAY", "LATE_AIRCRAFT_DELAY",
    "WEATHER_DELAY"
]

for column in numeric_columns:
    clean_df = clean_df.withColumn(
        column, F.col(column).cast("integer")
    )

# Membuat kolom tanggal penerbangan
clean_df = clean_df.withColumn(
    "FLIGHT_DATE",
    F.make_date("YEAR", "MONTH", "DAY")
)

# Menyimpan data bersih dalam format Parquet
output_path = "hdfs://namenode:8020/data/processed/flights_clean"

clean_df.write.mode("errorifexists") \
    .partitionBy("MONTH") \
    .parquet(output_path)

# Validasi hasil preprocessing
result = spark.read.parquet(output_path)
after = result.count()

print("\n=== HASIL PREPROCESSING ===")
print("Jumlah data awal:", before)
print("Jumlah data akhir:", after)
print("Duplikat dihapus:", before - after)
print("Jumlah kolom akhir:", len(result.columns))
print("Format output: Parquet")
print("Lokasi output:", output_path)

result.printSchema()

spark.stop()
