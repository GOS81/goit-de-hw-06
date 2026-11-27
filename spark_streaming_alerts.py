import os

os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += os.pathsep + r"C:\hadoop\bin"
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    DoubleType,
    StringType,
)
from configs import kafka_config, MY_NAME

spark_ver = pyspark.__version__
scala_ver = "2.13" if spark_ver.startswith("4.") else "2.12"
kafka_pkg = f"org.apache.spark:spark-sql-kafka-0-10_{scala_ver}:{spark_ver}"

spark = (
    SparkSession.builder.master("local[*]")
    .appName("IoTSensorAlertsStreaming")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.jars.packages", kafka_pkg)
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 1. Зчитування параметрів алертів із CSV
alerts_df = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv("alerts_conditions.csv")
)

# 2. Схема вхідних даних із Kafka
sensor_schema = StructType(
    [
        StructField("id", IntegerType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("humidity", DoubleType(), True),
        StructField("timestamp", StringType(), True),
    ]
)

input_topic = f"building_sensors_{MY_NAME}"
output_topic = f"alerts_{MY_NAME}"
bootstrap_servers = ",".join(kafka_config["bootstrap_servers"])

raw_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap_servers)
    .option("subscribe", input_topic)
    .option("startingOffsets", "latest")
    .load()
)

parsed_stream = (
    raw_stream.select(
        F.from_json(F.col("value").cast("string"), sensor_schema).alias("data")
    )
    .select(
        F.col("data.id").alias("id"),
        F.col("data.temperature").alias("temperature"),
        F.col("data.humidity").alias("humidity"),
        F.to_timestamp(F.col("data.timestamp"), "yyyy-MM-dd HH:mm:ss").alias(
            "timestamp"
        ),
    )
    .filter(F.col("timestamp").isNotNull())
)

# 3. Ковзне вікно (довжина 1 хв, крок 30 с, watermark 10 с) та середні значення
aggregated_stream = (
    parsed_stream.withWatermark("timestamp", "10 seconds")
    .groupBy(F.window(F.col("timestamp"), "1 minute", "30 seconds"))
    .agg(
        F.round(F.avg("temperature"), 2).alias("t_avg"),
        F.round(F.avg("humidity"), 2).alias("h_avg"),
    )
)

# 4. Cross join із критеріями та фільтрація алертів (ігноруючи -999)
triggered_alerts = (
    aggregated_stream.crossJoin(alerts_df)
    .filter(
        ((F.col("humidity_min") == -999) | (F.col("h_avg") >= F.col("humidity_min")))
        & ((F.col("humidity_max") == -999) | (F.col("h_avg") <= F.col("humidity_max")))
        & (
            (F.col("temperature_min") == -999)
            | (F.col("t_avg") >= F.col("temperature_min"))
        )
        & (
            (F.col("temperature_max") == -999)
            | (F.col("t_avg") <= F.col("temperature_max"))
        )
    )
    .select(
        F.to_json(
            F.struct(
                F.col("window"),
                F.col("t_avg"),
                F.col("h_avg"),
                F.col("code"),
                F.col("message"),
                F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss").alias(
                    "timestamp"
                ),
            )
        ).alias("value")
    )
)

# 5. Запис алертів у вихідний топік Kafka
query = (
    triggered_alerts.writeStream.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap_servers)
    .option("topic", output_topic)
    .option("checkpointLocation", "checkpoint_alerts")
    .outputMode("append")
    .start()
)

print(
    f"Spark Streaming запущено. Очікування закриття вікон та запис у '{output_topic}'..."
)
query.awaitTermination()
