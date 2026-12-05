-- Reference Apache Iceberg DDL for the BigLake Iceberg REST Catalog.
-- The PySpark medallion jobs create these namespaces and tables automatically on
-- first run (idempotently with IF NOT EXISTS), so running this file manually is
-- optional. It documents the canonical schemas and Iceberg table properties.
--
-- Catalog:   `moukda-lakehouse-data` (BigLake Iceberg REST Catalog over gs://moukda-lakehouse-data)
-- Namespaces: lakehouse_bronze, lakehouse_silver, lakehouse_gold

-- 1. Namespaces ----------------------------------------------------------------
CREATE NAMESPACE IF NOT EXISTS `moukda-lakehouse-data`.lakehouse_bronze;
CREATE NAMESPACE IF NOT EXISTS `moukda-lakehouse-data`.lakehouse_silver;
CREATE NAMESPACE IF NOT EXISTS `moukda-lakehouse-data`.lakehouse_gold;

-- 2. Bronze --------------------------------------------------------------------
-- `moukda-lakehouse-data`.lakehouse_bronze.orders_raw is created by
-- spark/src/bronze_ingest.py from the inferred CSV schema, partitioned by
-- batch_date, with format-version=2 and write.spark.accept-any-schema=true so
-- new columns (such as day-2 discount_code) evolve automatically.

-- 3. Silver --------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `moukda-lakehouse-data`.lakehouse_silver.orders_cleansed (
  order_id        STRING NOT NULL COMMENT 'Primary key',
  customer_id     STRING NOT NULL,
  product_sku     STRING,
  quantity        INT,
  unit_price      DECIMAL(10,2),
  order_status    STRING COMMENT 'PENDING | PAID | SHIPPED | CANCELLED',
  order_timestamp TIMESTAMP COMMENT 'UTC',
  updated_at      TIMESTAMP COMMENT 'UTC; MERGE ordering column',
  discount_code   STRING COMMENT 'Added by the day-2 legacy schema change',
  _batch_date     DATE COMMENT 'ingest_date of the batch that last wrote this row'
)
USING iceberg
TBLPROPERTIES (
  'format-version' = '2',
  'write.merge.mode' = 'merge-on-read'
)
COMMENT 'One row per order, latest updated_at wins';

ALTER TABLE `moukda-lakehouse-data`.lakehouse_silver.orders_cleansed
  WRITE ORDERED BY order_id;

CREATE TABLE IF NOT EXISTS `moukda-lakehouse-data`.lakehouse_silver.orders_quarantine (
  order_id        STRING,
  customer_id     STRING,
  product_sku     STRING,
  quantity        STRING,
  unit_price      STRING,
  order_status    STRING,
  order_timestamp STRING,
  updated_at      STRING,
  discount_code   STRING,
  error_reason    STRING COMMENT '; -separated failed rules',
  _source_file    STRING,
  batch_date      DATE
)
USING iceberg
PARTITIONED BY (batch_date)
TBLPROPERTIES ('format-version' = '2')
COMMENT 'Rows that failed Silver data-quality rules; replaced per batch_date';

-- 4. Gold ----------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `moukda-lakehouse-data`.lakehouse_gold.daily_sales_summary (
  order_date        DATE,
  product_sku       STRING,
  gross_revenue     DECIMAL(18,2),
  net_revenue       DECIMAL(18,2) COMMENT 'Excludes CANCELLED orders',
  total_orders      BIGINT,
  cancellation_rate DECIMAL(5,4)
)
USING iceberg
PARTITIONED BY (order_date)
TBLPROPERTIES ('format-version' = '2')
COMMENT 'Daily sales summary per order_date and product_sku';

ALTER TABLE `moukda-lakehouse-data`.lakehouse_gold.daily_sales_summary
  WRITE ORDERED BY order_date, product_sku;

CREATE TABLE IF NOT EXISTS `moukda-lakehouse-data`.lakehouse_gold.customer_ltv (
  customer_id      STRING,
  first_order_date DATE,
  last_order_date  DATE,
  lifetime_orders  BIGINT,
  lifetime_spend   DECIMAL(18,2) COMMENT 'Excludes CANCELLED orders'
)
USING iceberg
TBLPROPERTIES ('format-version' = '2')
COMMENT 'Customer lifetime value metrics';

ALTER TABLE `moukda-lakehouse-data`.lakehouse_gold.customer_ltv
  WRITE ORDERED BY customer_id;
