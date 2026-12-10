from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

BROKERS = "kafka:9094"   
TOPIC = "telemetry"
OUTPUT_DIR = "/opt/spark-output"
CHECKPOINT_DIR = "/opt/spark-output/checkpoints/iot_stream"

schema = T.StructType([
    T.StructField("timestamp", T.StringType(), True),
    T.StructField("device_id", T.StringType(), True),
    T.StructField("temperature", T.DoubleType(), True),
    T.StructField("humidity", T.DoubleType(), True),
    T.StructField("voltage", T.DoubleType(), True),
])

def main():
    spark = (
        SparkSession.builder
        .appName("IoT Streaming: Kafka")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BROKERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed = (
        raw.select(F.col("value").cast("string").alias("json"))
           .select(F.from_json("json", schema).alias("r"))
           .select("r.*")
           .withColumn("timestamp", F.to_timestamp("timestamp"))
           .filter(F.col("temperature").between(-50, 100))
           .filter(F.col("humidity").between(0, 100))
    )

    agg = (
        parsed
        .withWatermark("timestamp", "2 minutes")
        .groupBy(
            F.window("timestamp", "1 minute", "20 seconds"),
            F.col("device_id")
        )
        .agg(
            F.count("*").alias("cnt"),
            F.avg("temperature").alias("avg_temp"),
            F.min("temperature").alias("min_temp"),
            F.max("temperature").alias("max_temp"),
            F.avg("humidity").alias("avg_humidity")
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "device_id", "cnt", "avg_temp", "min_temp", "max_temp", "avg_humidity"
        )
    )

    query1 = (
        agg.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", f"{OUTPUT_DIR}/stream_agg_parquet")
        .option("checkpointLocation", CHECKPOINT_DIR + "/parquet")
        .trigger(processingTime="10 seconds")
        .start()
    )

    query2 = (
        agg.orderBy(F.desc("cnt"))
        .writeStream
        .outputMode("complete")
        .format("console")
        .option("truncate", False)
        .option("numRows", 20)
        .option("checkpointLocation", CHECKPOINT_DIR + "/console")
        .trigger(processingTime="10 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()