import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, when, expr, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, BooleanType
)


# ── Kafka message schema ──────────────────────────────────────────────────────
schema = StructType([
    StructField("station",           StringType()),
    StructField("train_category",    StringType()),
    StructField("direction",         StringType()),
    StructField("planned_departure", StringType()),
    StructField("actual_departure",  StringType()),
    StructField("delay_seconds",     IntegerType()),
    StructField("status",            StringType()),
    StructField("cancelled",         BooleanType()),
    StructField("ingested_at",       StringType()),
])

# ── Spark Session ─────────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("NS-Structured-Streaming") \
    .master("local[2]") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "net.snowflake:spark-snowflake_2.12:2.14.0-spark_3.5,"
            "net.snowflake:snowflake-jdbc:3.13.30") \
    .config("spark.driver.memory", "2g") \
    .config("spark.executor.memory", "1g") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
conf = spark.sparkContext.getConf()


# ── Snowflake connection options ──────────────────────────────────────────────
SNOWFLAKE_OPTIONS = {
    "sfURL":      conf.get("spark.snowflake.account") + ".snowflakecomputing.com",
    "sfUser":     conf.get("spark.snowflake.user"),
    "sfPassword": conf.get("spark.snowflake.password"),
    "sfDatabase": "transport_analytics",
    "sfSchema":   "raw",
    "sfWarehouse": "COMPUTE_WH",
}

print("✅ Spark session created")

# ── Read from Kafka ───────────────────────────────────────────────────────────
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "ns-departures") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

print("✅ Kafka stream connected")

# ── Parse JSON messages ───────────────────────────────────────────────────────
parsed = raw_stream \
    .select(from_json(col("value").cast("string"), schema).alias("d")) \
    .select("d.*") \
    .withColumn("planned_departure", to_timestamp("planned_departure")) \
    .withColumn("actual_departure",  to_timestamp("actual_departure")) \
    .withColumn("ingested_at",       to_timestamp("ingested_at")) \
    .withColumn("delay_seconds",
        when(col("delay_seconds").isNull(), 0)
        .otherwise(col("delay_seconds"))
    )\
    .withColumn("load_timestamp", current_timestamp())

# ── Write each micro-batch to Snowflake ──────────────────────────────────────
def write_to_snowflake(batch_df, batch_id):
    count = batch_df.count()
    if count == 0:
        print(f"Batch {batch_id}: empty, skipping")
        return

    batch_df.write \
        .format("net.snowflake.spark.snowflake") \
        .options(**SNOWFLAKE_OPTIONS) \
        .option("dbtable", "ns_departures") \
        .mode("append") \
        .save()

    print(f"✅ Batch {batch_id}: wrote {count} rows to Snowflake")

# ── Start streaming query ─────────────────────────────────────────────────────
query = parsed.writeStream \
    .foreachBatch(write_to_snowflake) \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "/tmp/ns_checkpoint") \
    .start()

print("✅ Streaming query started — waiting for data...")
query.awaitTermination()