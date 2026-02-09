from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import *

spark = (
    SparkSession.builder
    .appName("OrderCDC_RawEvents_To_S3")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_ts", StringType()),

    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("customer_city", StringType()),
    StructField("region", StringType()),
    StructField("merchant_id", StringType()),

    StructField("order_status", StringType()),
    StructField("order_amount", DoubleType()),
    StructField("event_version", IntegerType())
])

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "order-events")
    .option("startingOffsets", "latest")
    .load()
)

parsed_df = (
    kafka_df
    .selectExpr("CAST(value AS STRING) AS json_value")
    .select(from_json(col("json_value"), schema).alias("data"))
    .select("data.*")
)

(
    parsed_df
    .writeStream
    .format("parquet")
    .outputMode("append")
    .option("checkpointLocation", "s3a://smart-city-data-project-bucket/checkpoints/raw_events")
    .option("path", "s3a://smart-city-data-project-bucket/raw_events")
    .start()
    .awaitTermination()
)
