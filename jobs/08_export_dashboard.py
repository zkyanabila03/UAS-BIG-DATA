from pyspark.sql import SparkSession
from pathlib import Path
import csv

spark = SparkSession.builder.appName("Export Dashboard Data").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
base = "hdfs://namenode:8020/data/analytics"
output = Path("/tmp/flight-dashboard")
output.mkdir(exist_ok=True)

sources = {
    "airline_performance": "airline_performance",
    "monthly_delay": "monthly_delay_v2",
    "route_delay": "route_delay",
    "delay_causes": "delay_causes",
}

for name, parquet_folder in sources.items():
    df = spark.read.parquet(f"{base}/{parquet_folder}")
    with (output / f"{name}.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(df.columns)
        for row in df.toLocalIterator():
            writer.writerow(list(row))
    print(f"Berhasil export: {name}.csv")

spark.stop()
