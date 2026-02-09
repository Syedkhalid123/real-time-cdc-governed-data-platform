# Smart City Data Marketplace (Real-Time CDC Platform)

## Overview
This project implements a real-time Change Data Capture (CDC) pipeline using Kafka, Spark, S3, Snowflake, and dbt.
It also demonstrates enterprise data governance through Row Level Security (RLS), secure views, and credit usage monitoring.

## Architecture
Kafka → Spark → S3 (RAW) → Spark CDC → S3 (SILVER) → Snowpipe → Snowflake → dbt → Secure Data Marketplace

## Components

### Kafka
Simulates real-time order events (CREATE, UPDATE, CANCEL) with versioning.

### Spark
- Streaming ingestion to RAW S3
- CDC logic using window functions to produce latest state per order

### S3
- RAW: immutable event history
- SILVER: one row per order (latest state)

### Snowflake
- Snowpipe ingestion
- Silver & Gold schemas
- Fact & Dimension modeling
- Row Level Security
- Secure Views
- Credit usage monitoring

### dbt
- Data modeling (Fact & Dimensions)
- Tests & documentation
- Source freshness

## Key Features
- Exactly one row per order
- Event versioning & late event handling
- Enterprise-grade RLS
- Data Marketplace via Secure Views
- Cost attribution by region

## Tech Stack
Kafka, Spark, AWS S3, Snowflake, dbt, Python, SQL
