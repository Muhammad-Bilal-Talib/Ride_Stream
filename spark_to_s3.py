import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ride-stream")
S3_RAW_PATH = "s3a://ridestream-bda-233/raw/"
CHECKPOINT_PATH = "/tmp/spark-checkpoint-ride"
AWS_REGION = os.getenv("AWS_REGION", "ap-southeast-2")

NYC_TLC_SCHEMA = StructType(
    [
        StructField("hvfhs_license_num", StringType(), True),
        StructField("dispatching_base_num", StringType(), True),
        StructField("originating_base_num", StringType(), True),
        StructField("request_datetime", TimestampType(), True),
        StructField("on_scene_datetime", TimestampType(), True),
        StructField("pickup_datetime", TimestampType(), True),
        StructField("dropoff_datetime", TimestampType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("DOLocationID", IntegerType(), True),
        StructField("trip_miles", DoubleType(), True),
        StructField("trip_time", LongType(), True),
        StructField("base_passenger_fare", DoubleType(), True),
        StructField("tolls", DoubleType(), True),
        StructField("bcf", DoubleType(), True),
        StructField("sales_tax", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
        StructField("airport_fee", DoubleType(), True),
        StructField("tips", DoubleType(), True),
        StructField("driver_pay", DoubleType(), True),
        StructField("shared_request_flag", StringType(), True),
        StructField("shared_match_flag", StringType(), True),
        StructField("access_a_ride_flag", StringType(), True),
        StructField("wav_request_flag", StringType(), True),
        StructField("wav_match_flag", StringType(), True),
    ]
)


def main() -> None:
    spark = (
        SparkSession.builder.appName("RideStreamKafkaToS3")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "org.apache.hadoop:hadoop-aws:3.3.4",
        )
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            f"s3.{AWS_REGION}.amazonaws.com",
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        kafka_stream = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .load()
        )

        parsed_stream = (
            kafka_stream.select(
                from_json(
                    col("value").cast("string"),
                    NYC_TLC_SCHEMA,
                    {"mode": "FAILFAST"},
                ).alias("ride")
            )
            .select("ride.*")
        )

        query = (
            parsed_stream.writeStream.format("parquet")
            .outputMode("append")
            .option("path", S3_RAW_PATH)
            .option("checkpointLocation", CHECKPOINT_PATH)
            .trigger(processingTime="20 seconds")
            .start()
        )

        print(
            f"Streaming topic '{KAFKA_TOPIC}' from {KAFKA_BOOTSTRAP_SERVERS} "
            f"to {S3_RAW_PATH} every 20 seconds."
        )
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
