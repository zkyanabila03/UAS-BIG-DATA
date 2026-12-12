"""Kafka -> Spark Structured Streaming -> Cassandra (replay historis)."""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StringType, IntegerType

spark = (
    SparkSession.builder.appName("Flight Delay Streaming")
    .config("spark.cassandra.connection.host", "cassandra")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.cassandra.output.concurrent.writes", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = (StructType()
    .add("event_id", StringType())
    .add("event_time", StringType())
    .add("airline", StringType())
    .add("origin_airport", StringType())
    .add("destination_airport", StringType())
    .add("arrival_delay", IntegerType())
    .add("delayed", IntegerType())
)

raw = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "flight-events")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", "20000")
    .load()
)

events = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
    .select("e.*")
    .withColumn("event_time", F.to_timestamp("event_time", "yyyy-MM-dd'T'HH:mm:ss"))
    .filter("event_id IS NOT NULL AND event_time IS NOT NULL AND airline IS NOT NULL AND arrival_delay IS NOT NULL")
)

# Replay mencakup hampir tujuh hari data; watermark 7 hari melindungi
# event historis dari pembuangan dini akibat perbedaan urutan partition.
summary = (events.withWatermark("event_time", "7 days")
    .groupBy(F.window("event_time", "1 minute"), "airline")
    .agg(
        F.count("*").alias("total_flights"),
        F.sum(F.when(F.col("arrival_delay") >= 15, 1).otherwise(0)).alias("delayed_flights"),
        F.round(F.avg("arrival_delay"), 2).alias("avg_delay_minutes"),
    )
    .select(
        "airline",
        F.to_date(F.col("window.start")).alias("flight_date"),
        F.col("window.start").alias("window_start"),
        "total_flights", "delayed_flights", "avg_delay_minutes",
        F.round(F.col("delayed_flights") * 100.0 / F.col("total_flights"), 2).alias("delay_rate"),
    )
)

def write_cassandra(batch_df, batch_id):
    # Primary key yang sama di-upsert, bukan ditambahkan sebagai duplikat.
    (batch_df.write.format("org.apache.spark.sql.cassandra")
        .mode("append")
        .options(keyspace="flight_uas", table="delay_per_minute")
        .save())
    print(f"BATCH {batch_id}: penyimpanan ke Cassandra selesai.", flush=True)

query = (summary.writeStream.outputMode("update")
    .foreachBatch(write_cassandra)
    .option("checkpointLocation", "hdfs://namenode:8020/data/streaming/checkpoint/flight_delay_v1")
    .trigger(processingTime="5 seconds")
    .start()
)

print("STREAMING READY: menunggu event dari topic flight-events.", flush=True)
query.awaitTermination()
