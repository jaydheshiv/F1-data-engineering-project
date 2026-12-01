"""
Demonstration of Data Insertion through Kafka to PySpark
Fetches live event batches from Kafka broker (localhost:9092, topic: f1-lap-events),
loads them into PySpark DataFrames, applies Structured Streaming transformations,
and displays the DataFrames representing:
  1. Raw Kafka Telemetry Stream
  2. PySpark Cleaned & Enriched Laps
  3. PySpark Driver Aggregations (Iceberg Table Format)
  4. Dead Letter Queue (DLQ Validation Filter)
"""
import sys
import os
import json
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8')
from kafka import KafkaConsumer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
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
    print("=" * 80)
    print("🏎️ STEP 1: Consuming Live Batch from Kafka topic 'f1-lap-events' (localhost:9092)")
    print("=" * 80)

    consumer = KafkaConsumer(
        "f1-lap-events",
        bootstrap_servers="localhost:9092",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )

    records = []
    for msg in consumer:
        records.append(msg.value)
        if len(records) >= 15:
            break
    consumer.close()

    print(f"✅ Successfully ingested {len(records)} events directly from Kafka broker!\n")
    print("Sample raw event from Kafka:")
    print(json.dumps(records[0], indent=2))

    print("\n" + "=" * 80)
    print("⚡ STEP 2: Ingesting into PySpark & Inferring Structured Schema")
    print("=" * 80)

    spark = (
        SparkSession.builder
        .appName("Kafka-to-PySpark-Demonstration")
        .master("local[2]")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # Ingest records into PySpark DataFrame
    raw_df = spark.createDataFrame(records, schema=EVENT_SCHEMA)
    print("\n[PySpark DataFrame Schema inferred from Kafka payload]:")
    raw_df.printSchema()

    print("\n" + "=" * 80)
    print("🧊 STEP 3: PySpark Lakehouse Transformation — Cleaned & Enriched Laps")
    print("   (Target Table: lakehouse.cleaned_laps in Iceberg/MinIO)")
    print("=" * 80)

    # Transformations matching streaming_to_iceberg.py
    cleaned_df = (
        raw_df
        .filter(F.col("driver_id").isNotNull() & (F.col("milliseconds") > 0) & (F.col("milliseconds") <= 300000))
        .withColumn("seconds", F.round(F.col("milliseconds") / 1000.0, 3))
        .withColumn("ingested_at", F.current_timestamp())
    )

    cleaned_df.select(
        "race_id", "driver_code", "driver_name", "lap", "position", "lap_time", "milliseconds", "seconds"
    ).show(10, truncate=False)

    print("=" * 80)
    print("📊 STEP 4: PySpark Streaming Aggregation — Real-Time Driver Statistics")
    print("   (Target Table: lakehouse.agg_driver_race_stats in Iceberg/MinIO)")
    print("=" * 80)

    agg_df = (
        cleaned_df
        .groupBy("race_id", "driver_code", "driver_name")
        .agg(
            F.count("lap").alias("total_laps_completed"),
            F.min("position").alias("best_position"),
            F.min("milliseconds").alias("fastest_lap_ms"),
            F.round(F.avg("seconds"), 3).alias("avg_lap_seconds"),
            F.round(F.min("seconds"), 3).alias("best_lap_seconds")
        )
        .orderBy("best_position")
    )

    agg_df.show(truncate=False)

    print("=" * 80)
    print("🛡️ STEP 5: PySpark Validation & Dead Letter Queue (DLQ)")
    print("   (Target Table: lakehouse.dead_letter_queue in Iceberg/MinIO)")
    print("=" * 80)

    # Simulate invalid events to demonstrate DLQ routing in PySpark
    sample_dlq = [
        {"race_id": 1144, "driver_id": None, "driver_code": "UNK", "driver_name": None, "lap": 5, "position": 1, "lap_time": "1:30.0", "milliseconds": -500, "event_type": "LAP_COMPLETE"},
        {"race_id": 1144, "driver_id": "outlier", "driver_code": "OUT", "driver_name": "Ghost", "lap": 5, "position": 20, "lap_time": "10:00.0", "milliseconds": 600000, "event_type": "LAP_COMPLETE"},
    ]
    sim_df = spark.createDataFrame(sample_dlq, schema=EVENT_SCHEMA)
    
    dlq_df = (
        sim_df
        .filter(F.col("driver_id").isNull() | (F.col("milliseconds") < 0) | (F.col("milliseconds") > 300000))
        .withColumn("error_reason", F.when(F.col("driver_id").isNull(), "NULL_DRIVER_ID")
                                    .when(F.col("milliseconds") < 0, "NEGATIVE_LAP_TIME")
                                    .otherwise("OUTLIER_LAP_TIME_EXCEEDS_5MIN"))
        .withColumn("failed_at", F.current_timestamp())
    )
    dlq_df.select("race_id", "driver_code", "milliseconds", "error_reason", "failed_at").show(truncate=False)

    spark.stop()
    print("=" * 80)
    print("✅ PySpark stream processing demonstration completed successfully!")
    print("=" * 80)

if __name__ == "__main__":
    main()
