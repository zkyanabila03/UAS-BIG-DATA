from functools import reduce
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("Flight Data Quality")
    .config("spark.sql.ansi.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
df = spark.read.option("header", True).csv("hdfs://namenode:8020/data/raw/flights.csv")

def missing(c):
    return F.col(c).isNull() | (F.trim(F.col(c)) == "")

def count_if(condition):
    return F.count(F.when(condition, 1))

# Kolom numerik mengikuti konversi pada 03_preprocess.py.
numeric = [
    "YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "DEPARTURE_DELAY", "TAXI_OUT",
    "SCHEDULED_TIME", "ELAPSED_TIME", "AIR_TIME", "DISTANCE", "TAXI_IN",
    "ARRIVAL_DELAY", "DIVERTED", "CANCELLED", "AIR_SYSTEM_DELAY",
    "SECURITY_DELAY", "AIRLINE_DELAY", "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
]
n = {c: F.col(c).cast("int") for c in numeric}
nonnegative = [
    "TAXI_OUT", "TAXI_IN", "SCHEDULED_TIME", "ELAPSED_TIME", "AIR_TIME",
    "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY", "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
]

# Delay negatif sah: penerbangan lebih awal, bukan otomatis anomali.
checks = {
    "INVALID_NUMERIC": reduce(lambda a, b: a | b, [~missing(c) & n[c].isNull() for c in numeric]),
    "INVALID_DATE": F.make_date(n["YEAR"], n["MONTH"], n["DAY"]).isNull() | (n["YEAR"] != 2015),
    "INVALID_DAY_OF_WEEK": n["DAY_OF_WEEK"].isNull() | ~n["DAY_OF_WEEK"].between(1, 7),
    "INVALID_STATUS": n["CANCELLED"].isNull() | ~n["CANCELLED"].isin(0, 1)
    | n["DIVERTED"].isNull() | ~n["DIVERTED"].isin(0, 1),
    "INVALID_DISTANCE": n["DISTANCE"].isNull() | (n["DISTANCE"] <= 0),
    "NEGATIVE_DURATION_OR_CAUSE": reduce(lambda a, b: a | b, [n[c] < 0 for c in nonnegative]),
}

# Seluruh hitungan dirangkum dalam satu agregasi, tanpa mengubah dataset.
report = df.agg(
    F.count("*").alias("TOTAL"),
    *[count_if(missing(c)).alias(c) for c in df.columns],
    *[count_if(condition).alias(name) for name, condition in checks.items()],
).first().asDict()

print("\n=== HASIL PEMERIKSAAN MISSING VALUE ===")
print(f"Jumlah baris: {report['TOTAL']:,} | Jumlah kolom: {len(df.columns)}")
for c in df.columns:
    print(f"{c:25s} : {report[c]:,}")

print("\n=== PEMERIKSAAN DATA TIDAK WAJAR (JUMLAH BARIS) ===")
for name in checks:
    print(f"{name:30s} : {report[name]:,}")
passed = report["TOTAL"] > 0 and all(report[name] == 0 for name in checks)
print("PASS: aturan domain dan konversi valid." if passed else "PERHATIAN: tinjau hasil pemeriksaan.")
print("Duplikat ditangani pada 03_preprocess.py.")
spark.stop()