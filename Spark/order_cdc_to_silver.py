from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number, to_timestamp
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("OrderCDC_Raw_To_Silver")
    .config("spark.sql.files.ignoreMissingFiles", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

RAW_PATH = "s3a://smart-city-data-project-bucket/raw_events"
SILVER_PATH = "s3a://smart-city-data-project-bucket/silver"

raw_df = (
    spark.read
    .option("recursiveFileLookup", "true")
    .parquet(RAW_PATH)
)

clean_df = (
    raw_df
    .withColumn("event_ts", to_timestamp("event_ts"))
    .filter(col("order_id").isNotNull())
)

window_spec = (
    Window
    .partitionBy("order_id")
    .orderBy(col("event_ts").desc(), col("event_version").desc())
)

silver_df = (
    clean_df
    .withColumn("rn", row_number().over(window_spec))
    .filter(col("rn") == 1)
    .drop("rn")
)

silver_df.write.mode("overwrite").parquet(SILVER_PATH)

spark.stop()