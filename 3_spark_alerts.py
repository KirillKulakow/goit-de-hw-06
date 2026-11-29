"""
Step 3. Spark Structured Streaming: reads sensor data from Kafka, computes
average temperature/humidity in sliding windows, matches them against the
rules from alerts_conditions.csv and writes alerts to the alerts topic.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    current_timestamp,
    from_json,
    struct,
    to_json,
    to_timestamp,
    window,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    DoubleType,
    StringType,
)
from configs import TOPIC_ALERTS, kafka_config, TOPIC_SENSORS

os.environ["PYSPARK_SUBMIT_ARGS"] = (
    "--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 pyspark-shell"
)

spark = SparkSession.builder.appName("SensorAlerts").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

json_schema = StructType(
    [
        StructField("timestamp", StringType(), True),
        StructField("sensor_id", IntegerType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("humidity", DoubleType(), True),
    ]
)

# 1. Read the sensor stream from Kafka
raw_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"][0])
    .option("subscribe", TOPIC_SENSORS)
    .option("startingOffsets", "earliest")
    .load()
)

# Kafka value (bytes) -> JSON -> columns; ISO string -> timestamp type
sensors_df = (
    raw_df.select(from_json(col("value").cast("string"), json_schema).alias("data"))
    .select("data.*")
    .withColumn("timestamp", to_timestamp("timestamp"))
)

# 2. Averages in a sliding window: 1 min long, 30 s step, 10 s watermark
avg_df = (
    sensors_df.withWatermark("timestamp", "10 seconds")
    .groupBy(window("timestamp", "1 minute", "30 seconds"))
    .agg(
        avg("temperature").alias("t_avg"),
        avg("humidity").alias("h_avg"),
    )
)

# 3. Alert rules (static DataFrame, read once)
conditions_df = spark.read.csv("alerts_conditions.csv", header=True, inferSchema=True)
joined_df = avg_df.crossJoin(conditions_df)

# 4. Cross join every window with every rule, keep the matching pairs.
# -999 means the rule does not check this metric
temp_ok = ((col("temperature_min") == -999) & (col("temperature_max") == -999)) | col(
    "t_avg"
).between(col("temperature_min"), col("temperature_max"))

hum_ok = ((col("humidity_min") == -999) & (col("humidity_max") == -999)) | col(
    "h_avg"
).between(col("humidity_min"), col("humidity_max"))

alerts_df = joined_df.filter(temp_ok & hum_ok)

# Console output for debugging (update: shows windows as they change)
displaying_query = (
    alerts_df.writeStream.outputMode("update")
    .format("console")
    .option("checkpointLocation", "/tmp/hw6/console")
    .option("truncate", False)
    .start()
)

# 5. Pack alerts into key/value for Kafka
kafka_df = alerts_df.select(
    col("code").cast("string").alias("key"),
    to_json(
        struct(
            col("window"),
            col("t_avg"),
            col("h_avg"),
            col("code"),
            col("message"),
            current_timestamp().alias("timestamp"),
        )
    ).alias("value"),
)

# append: each window is sent once, after the watermark closes it
query_write = (
    kafka_df.writeStream.format("kafka")
    .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"][0])
    .option("topic", TOPIC_ALERTS)
    .option("checkpointLocation", "/tmp/hw6/write_c")
    .outputMode("append")
    .start()
)

spark.streams.awaitAnyTermination()
