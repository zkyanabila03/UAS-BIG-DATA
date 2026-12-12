
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Monthly Flight Delay Analysis") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(
    "hdfs://namenode:8020/data/processed/flights_clean"
)

df.createOrReplaceTempView("flights")

result = spark.sql("""
    WITH classified AS (
        SELECT
            MONTH,
            ARRIVAL_DELAY,
            CANCELLED = 0 AND DIVERTED = 0
                AND ARRIVAL_DELAY IS NOT NULL AS IS_VALID
        FROM flights
    ),
    monthly AS (
        SELECT
            MONTH,
            COUNT(*) AS TOTAL_FLIGHTS,
            COUNT(CASE WHEN IS_VALID THEN 1 END) AS VALID_ARRIVALS,
            SUM(CASE WHEN IS_VALID AND ARRIVAL_DELAY >= 15
                THEN 1 ELSE 0 END) AS DELAYED_FLIGHTS,
            ROUND(AVG(CASE WHEN IS_VALID THEN ARRIVAL_DELAY END), 2)
                AS AVG_DELAY_MINUTES
        FROM classified
        GROUP BY MONTH
    )
    SELECT *,
        ROUND(100.0 * DELAYED_FLIGHTS /
            NULLIF(VALID_ARRIVALS, 0), 2) AS DELAY_RATE
    FROM monthly
    ORDER BY MONTH
""")

result.show(12, truncate=False)

result.write.mode("errorifexists").parquet(
    "hdfs://namenode:8020/data/analytics/monthly_delay_v2"
)

spark.stop()
