-- =============================================================================
-- Logical schema DDL for the e-commerce Medallion pipeline
-- Databricks SQL / Spark SQL compatible (Unity Catalog optional).
-- Physical creates are also performed by Python layer jobs (CREATE DATABASE /
-- saveAsTable). This file documents the intended schemas for review/setup.
-- =============================================================================

-- Optional Unity Catalog (Databricks):
-- CREATE CATALOG IF NOT EXISTS ecommerce;
-- USE CATALOG ecommerce;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- ---------------------------------------------------------------------------
-- Bronze (typed land; metadata columns added at ingest)
-- ---------------------------------------------------------------------------

-- bronze.customers
--   customer_id INT, customer_name STRING, email STRING, country STRING,
--   signup_date DATE, customer_segment STRING, lifetime_value DECIMAL(18,2),
--   ingestion_timestamp TIMESTAMP, source_file STRING, ingestion_run_id STRING,
--   _corrupt_record STRING

-- bronze.orders
--   order_id INT, customer_id INT, order_date DATE, product_id INT,
--   quantity INT, unit_price DECIMAL(18,2), total_amount DECIMAL(18,2),
--   order_status STRING, payment_date DATE,
--   ingestion_timestamp TIMESTAMP, source_file STRING, ingestion_run_id STRING,
--   _corrupt_record STRING

-- bronze.products
--   product_id INT, product_name STRING, category STRING,
--   price DECIMAL(18,2), cost DECIMAL(18,2), stock_quantity INT, reorder_level INT,
--   ingestion_timestamp TIMESTAMP, source_file STRING, ingestion_run_id STRING,
--   _corrupt_record STRING

-- bronze.ingestion_log
--   ingestion_run_id STRING, source_name STRING, source_file STRING,
--   row_count INT, ingestion_timestamp TIMESTAMP, status STRING,
--   error_message STRING, corrupt_record_count INT

-- ---------------------------------------------------------------------------
-- Silver (same business grain + quality columns; rows never deleted)
-- ---------------------------------------------------------------------------

-- Shared quality columns on silver.customers / orders / products:
--   dq_type_pass BOOLEAN, dq_completeness_pass BOOLEAN, dq_uniqueness_pass BOOLEAN,
--   dq_referential_pass BOOLEAN, dq_business_pass BOOLEAN,
--   failed_checks ARRAY<STRING>, failure_reasons ARRAY<STRING>,
--   quality_check_result STRING, dq_details STRING,
--   silver_run_id STRING, silver_processed_ts TIMESTAMP

-- silver.quality_metrics
--   check_name STRING, entity STRING, total_records BIGINT, passed_records BIGINT,
--   failed_records BIGINT, pass_percentage DECIMAL(5,2),
--   execution_timestamp TIMESTAMP, silver_run_id STRING

-- ---------------------------------------------------------------------------
-- Gold (business marts; PASS Silver + Completed orders for revenue)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS gold.sales_by_product (
    product_id INT,
    product_name STRING,
    category STRING,
    total_orders BIGINT,
    total_revenue DECIMAL(18, 2),
    avg_order_value DECIMAL(18, 2)
);

CREATE TABLE IF NOT EXISTS gold.revenue_by_customer (
    customer_id INT,
    customer_name STRING,
    customer_segment STRING,
    total_orders BIGINT,
    total_revenue DECIMAL(18, 2),
    avg_order_value DECIMAL(18, 2),
    lifetime_value_actual DECIMAL(18, 2)
);

CREATE TABLE IF NOT EXISTS gold.customer_segmentation (
    segment_type STRING,
    customer_count BIGINT,
    avg_revenue DECIMAL(18, 2),
    total_revenue DECIMAL(18, 2)
);

CREATE TABLE IF NOT EXISTS gold.sales_trends_daily (
    order_date DATE,
    total_orders BIGINT,
    total_revenue DECIMAL(18, 2),
    avg_order_value DECIMAL(18, 2)
);

CREATE TABLE IF NOT EXISTS gold.sales_trends_weekly (
    week_start DATE,
    total_orders BIGINT,
    total_revenue DECIMAL(18, 2),
    avg_order_value DECIMAL(18, 2)
);
