"""
PySpark Structured Streaming Demo — Kafka Consumer
Reads live F1 lap events from Kafka (f1-lap-events) on localhost:9092,
deserializes the JSON payload, applies transformations, and prints
the streaming micro-batches to console in real time.
"""
import sys
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)

EVENT_SCHEMA = StructType([
    StructField("race_id", IntegerType(), True),
    StructField("driver_id", StringType(), True),
    StructField("driver_code", StringType(), True),
    StructField("driver_name", StringType(), True),
    StructField("lap", IntegerType(), True),
    StructField("position", IntegerType(), True),
    StructField("lap_time", StringType(), True),
    StructField("milliseconds", IntegerType(), True),
    StructField("event_type", StringType(), True),
])

def main():
    print("=" * 70)
    print("🏎️ Starting PySpark Structured Streaming from Kafka...")
    print("   Kafka Broker: localhost:9092")
    print("   Kafka Topic : f1-lap-events")
    print("=" * 70)

    spark = (
        SparkSession.builder
        .appName("F1-PySpark-Kafka-Streaming-Demo")
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    # 1. Read Structured Stream from Kafka
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "f1-lap-events")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # 2. Deserialize JSON & Extract Telemetry Fields
    parsed_stream = (
        raw_stream
        .selectExpr("CAST(value AS STRING) as json_str", "timestamp as kafka_timestamp")
        .select(
            F.from_json(F.col("json_str"), EVENT_SCHEMA).alias("event"),
            F.col("kafka_timestamp")
        )
        .select(
            F.col("event.race_id").alias("race_id"),
            F.col("event.driver_code").alias("driver"),
            F.col("event.driver_name").alias("name"),
            F.col("event.lap").alias("lap"),
            F.col("event.position").alias("pos"),
            F.col("event.lap_time").alias("lap_time"),
            F.col("event.milliseconds").alias("ms"),
            F.round(F.col("event.milliseconds") / 1000.0, 3).alias("seconds"),
            F.col("kafka_timestamp")
        )
    )

    # 3. Output to Console Sink in Real Time
    query = (
        parsed_stream.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 15)
        .start()
    )

    print("\n✅ PySpark Structured Streaming active! Waiting for Kafka events...\n")
    query.awaitTermination(timeout=30)
    query.stop()
    spark.stop()
    print("\n🏁 Streaming demo completed successfully.")

if __name__ == "__main__":
    main()
