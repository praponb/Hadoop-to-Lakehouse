-- Expose the Dataproc Serverless Apache Iceberg medallion tables to BigQuery
-- via Google Cloud's BigLake Iceberg REST Catalog.
--
-- Project:     moukda-lakehouse
-- Region:      asia-southeast1
-- Catalog:     moukda-lakehouse-data (backed by gs://moukda-lakehouse-data)
-- Connection:  moukda-lakehouse.asia-southeast1.biglake_gcs
-- Datasets:    lakehouse_bronze, lakehouse_silver, lakehouse_gold
--
-- Because Spark writes Iceberg tables directly into the BigLake Iceberg REST
-- Catalog (`https://biglake.googleapis.com/iceberg/v1/restcatalog`), BigQuery
-- reads the live catalog metadata at query time — no manual metadata JSON
-- refreshes are needed after Bronze, Silver, or Gold runs.
--
-- One-time GCP setup (shell):
--   gcloud services enable biglake.googleapis.com dataproc.googleapis.com \
--     bigquery.googleapis.com storage.googleapis.com --project=moukda-lakehouse
--
--   # Create the GCS-backed BigLake Iceberg catalog on the lakehouse bucket
--   gcloud alpha biglake iceberg catalogs create moukda-lakehouse-data \
--     --catalog-type=gcs-bucket --project=moukda-lakehouse
--
--   # Create/verify the BigQuery CLOUD_RESOURCE connection and grant bucket read access
--   bq mk --connection --location=asia-southeast1 --project_id=moukda-lakehouse \
--     --connection_type=CLOUD_RESOURCE biglake_gcs
--   bq show --connection moukda-lakehouse.asia-southeast1.biglake_gcs  # prints serviceAccountId
--   gcloud storage buckets add-iam-policy-binding gs://moukda-lakehouse-data \
--     --member=serviceAccount:<serviceAccountId> --role=roles/storage.objectViewer
--
-- Run after the first Spark medallion run creates the Iceberg tables:
--   bq query --use_legacy_sql=false --location=asia-southeast1 < bigquery/create_biglake_tables.sql

-- 1. BigQuery datasets (replacing Unity Catalog legacy_migration_cat.{bronze,silver,gold})
CREATE SCHEMA IF NOT EXISTS `moukda-lakehouse.lakehouse_bronze`
  OPTIONS (
    location = 'asia-southeast1',
    description = 'Bronze raw orders from Dataproc Serverless (BigLake Iceberg)'
  );

CREATE SCHEMA IF NOT EXISTS `moukda-lakehouse.lakehouse_silver`
  OPTIONS (
    location = 'asia-southeast1',
    description = 'Silver cleansed and quarantined orders (BigLake Iceberg)'
  );

CREATE SCHEMA IF NOT EXISTS `moukda-lakehouse.lakehouse_gold`
  OPTIONS (
    location = 'asia-southeast1',
    description = 'Gold business aggregates (BigLake Iceberg)'
  );

-- 2. Convenience views mapping 4-part BigLake Iceberg catalog tables into the
--    standard 3-part BigQuery datasets (so analysts can query
--    `moukda-lakehouse.lakehouse_gold.daily_sales_summary` directly).

CREATE OR REPLACE VIEW `moukda-lakehouse.lakehouse_bronze.orders_raw` AS
SELECT *
FROM `moukda-lakehouse`.`moukda-lakehouse-data`.lakehouse_bronze.orders_raw;

CREATE OR REPLACE VIEW `moukda-lakehouse.lakehouse_silver.orders_cleansed` AS
SELECT *
FROM `moukda-lakehouse`.`moukda-lakehouse-data`.lakehouse_silver.orders_cleansed;

CREATE OR REPLACE VIEW `moukda-lakehouse.lakehouse_silver.orders_quarantine` AS
SELECT *
FROM `moukda-lakehouse`.`moukda-lakehouse-data`.lakehouse_silver.orders_quarantine;

CREATE OR REPLACE VIEW `moukda-lakehouse.lakehouse_gold.daily_sales_summary` AS
SELECT *
FROM `moukda-lakehouse`.`moukda-lakehouse-data`.lakehouse_gold.daily_sales_summary;

CREATE OR REPLACE VIEW `moukda-lakehouse.lakehouse_gold.customer_ltv` AS
SELECT *
FROM `moukda-lakehouse`.`moukda-lakehouse-data`.lakehouse_gold.customer_ltv;

-- Smoke test:
-- SELECT order_date, SUM(net_revenue) AS net_revenue, SUM(total_orders) AS orders
-- FROM `moukda-lakehouse.lakehouse_gold.daily_sales_summary`
-- GROUP BY order_date ORDER BY order_date;
