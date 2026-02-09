USE DATABASE SMART_CITY_DB;
USE SCHEMA SILVER;

-- File format
CREATE OR REPLACE FILE FORMAT parquet_format
  TYPE = PARQUET;

-- External stage
CREATE OR REPLACE STAGE silver_orders_stage
  URL = 's3://smart-city-data-project-bucket/silver/'
  STORAGE_INTEGRATION = smartcity_s3_int
  FILE_FORMAT = parquet_format;

LIST @silver_orders_stage;

-- Silver table
CREATE OR REPLACE TABLE silver_orders (
  event_id STRING,
  event_type STRING,
  event_ts TIMESTAMP,

  order_id STRING,
  customer_id STRING,
  customer_city STRING,
  region STRING,
  merchant_id STRING,

  order_status STRING,
  order_amount NUMBER(10,2),
  event_version INTEGER
);

-- Snowpipe
CREATE OR REPLACE PIPE silver_orders_pipe
  AUTO_INGEST = TRUE
AS
COPY INTO silver_orders
FROM @silver_orders_stage
FILE_FORMAT = parquet_format
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
ON_ERROR = SKIP_FILE;

DESC PIPE silver_orders_pipe;
