"""
============================================================
Lab C - Streaming Application streaming.py file
============================================================

You must complete all TODO sections to build a working
Spark Structured Streaming pipeline that:

1. Reads events from Kafka ("orders" topic)
2. Parses JSON messages into structured columns
3. Computes KPIs (orders per product_id)
4. Sends KPIs to Grafana Loki using foreachBatch()

Follow the instructions carefully.
"""


# ============================================================
# 0. IMPORTS
# ============================================================
# TODO:
#  - Import SparkSession from pyspark.sql
#  - Import required functions: from_json, col, count, current_timestamp
#  - Import required data types: StructType, StringType, DoubleType
#  - Import Python modules: requests, json, time
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count, current_timestamp, avg, sum as spark_sum
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
import requests
import json
import time

# Loki endpoint used in write_kpis_to_loki()
LOKI_URL = "http://loki:3100/loki/api/v1/push"


# ============================================================
# 1. CREATE SPARK SESSION
# ============================================================
# TODO:
#  - Build a SparkSession with app name "LabCStreaming"
#  - Call .getOrCreate()
#  - Set log level to "WARN" on the Spark context
spark = (
    SparkSession.builder
    .appName("LabCStreaming")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


# ============================================================
# 2. DEFINE THE KAFKA INPUT SCHEMA
# ============================================================
# TODO:
#  - Create a StructType schema with:
#       product_id: StringType
#       amount: DoubleType
#  - This schema will be used to parse Kafka JSON values
event_schema = StructType([
    StructField("product_id", StringType(), True),
    StructField("amount", DoubleType(), True),
])


# ============================================================
# 3. READ STREAM FROM KAFKA
# ============================================================
# TODO:
#  - Read a streaming DataFrame using format("kafka")
#  - Set bootstrap servers to "kafka:9092"
#  - Subscribe to the topic "orders"
#  - Call .load()
#  - Store the result in a variable (e.g., raw_kafka_df)
raw_kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9093")  # inside Docker, not localhost
    .option("subscribe", "orders")
    .option("startingOffsets", "latest")
    .load()
)


# ============================================================
# 4. PARSE JSON PAYLOAD
# ============================================================
# TODO:
#  - Cast Kafka "value" column to string
#  - Apply from_json() using the schema created above
#  - Extract parsed columns: product_id, amount
#  - Store final parsed DataFrame in a variable (e.g., json_df)
json_df = (
    raw_kafka_df
    .select(from_json(col("value").cast("string"), event_schema).alias("data"))
    .select(
        col("data.product_id").alias("product_id"),
        col("data.amount").alias("amount"),
    )
)


# ============================================================
# 5. KPI AGGREGATION (orders per product_id)
# ============================================================
# TODO:
#  - Group by product_id
#  - Compute count(*) and name it "order_count"
#  - Add a timestamp column called "ts" using current_timestamp()
#  - Store final KPI DataFrame in a variable (e.g., kpi_df)
kpi_df = (
    json_df
    .groupBy("product_id")
    .agg(
        count("*").alias("order_count"),
        avg("amount").alias("avg_amount"),
        spark_sum("amount").alias("total_amount")
    )
    .withColumn("ts", current_timestamp())
)


# ============================================================
# 6. DEFINE FUNCTION TO PUSH BATCH KPIS TO LOKI
# ============================================================
# TODO:
#  - Create a function write_kpis_to_loki(batch_df, batch_id)
#  - Inside the function:
#       a) If batch_df is empty, print a message and return
#       b) Collect rows of the batch
#       c) For each row:
#             * Generate timestamp in nanoseconds (int(time.time() * 1e9))
#             * Build a JSON string containing:
#                   product_id
#                   order_count
#                   ts
#       d) Create a payload dict matching Loki's required structure:
#             {
#               "streams": [
#                 {
#                   "stream": {"job": "kpi_stream"},
#                   "values": [ [timestamp_ns, log_line_json], ... ]
#                 }
#               ]
#             }
#       e) Send payload to Loki using requests.post()
#       f) Print a success or error message depending on response code
#
#  Do NOT hardcode : use the provided Loki URL:
#       LOKI_URL = "http://loki:3100/loki/api/v1/push"

def write_kpis_to_loki(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        print(f"Batch {batch_id}: empty batch, skip")
        return

    # Collect rows (micro-batch sized)
    rows = batch_df.select("product_id", "order_count", "avg_amount", "total_amount", "ts").collect()

    values = []
    now_ns = lambda: str(int(time.time() * 1e9))
    for r in rows:
        log_line = json.dumps({
            "product_id": r["product_id"],
            "order_count": int(r["order_count"]),
            "avg_amount": round(float(r["avg_amount"]), 2) if r["avg_amount"] else 0.0,
            "total_amount": round(float(r["total_amount"]), 2) if r["total_amount"] else 0.0,
            "ts": str(r["ts"])[:19].replace(" ", "T")
        })
        values.append([now_ns(), log_line])

    if not values:
        print(f"Batch {batch_id}: no KPI values")
        return

    payload = {
        "streams": [
            {
                "stream": {"job": "kpi_stream"},
                "values": values
            }
        ]
    }

    try:
        resp = requests.post(
            LOKI_URL,
            headers={"Content-Type": "application/json"},
            data=json.dumps(payload),
            timeout=10
        )
        if 200 <= resp.status_code < 300:
            print(f"Batch {batch_id}: pushed {len(values)} KPIs to Loki")
        else:
            print(f"Batch {batch_id}: Loki push failed {resp.status_code} {resp.text}")
    except Exception as e:
        print(f"Batch {batch_id}: error pushing to Loki: {e}")


# ============================================================
# 7. WRITE STREAM USING FOREACHBATCH
# ============================================================
# TODO:
#  - Attach the foreachBatch(write_kpis_to_loki) function
#  - Use outputMode("update")
#  - Define checkpointLocation: "data/checkpoints/kpis_loki"
#  - Call .start()
#  - Store the query in a variable (e.g., query)
query = (
    kpi_df.writeStream
    .outputMode("update")
    .foreachBatch(write_kpis_to_loki)
    # Use a mounted path for checkpoints; with your compose, /chk is mounted.
    .option("checkpointLocation", "/chk/kpis_loki")
    # If your teacher expects exactly "data/checkpoints/kpis_loki", change the path accordingly.
    .start()
)


# ============================================================
# 8. AWAIT TERMINATION
# ============================================================
print("Streaming started")
query.awaitTermination()