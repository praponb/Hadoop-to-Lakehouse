# Hadoop-to-Lakehouse

End-to-end migration of partitioned legacy ERP data from **Hadoop HDFS** to a **GCP-native Apache Iceberg lakehouse**:

HDFS → Google Cloud Storage → Bronze / Silver / Gold Iceberg tables (**Dataproc Serverless** + **BigLake Iceberg REST Catalog**) → **BigQuery**, orchestrated by **Apache Airflow**.

HDFS and Airflow run locally in Docker to preserve GCP credits. GCS, Dataproc Serverless (Managed Service for Apache Spark), BigLake, and BigQuery are the real cloud services. The original specification and migration notes are in [`SPEC.md`](SPEC.md).

**Dashboard:** [lakehouse.praponb.com](https://lakehouse.praponb.com) shows the migration step by step, from the HDFS files to the Gold tables, with numbers from the latest snapshot.

## Project overview

### The scenario

A company keeps its ERP order history on an on-premises **Hadoop** cluster: every day a batch job dumps that day's orders into HDFS as CSV files, one folder per day. The dumps are messy (duplicates, missing or malformed customer IDs, mixed timestamp formats, late status changes, non-positive quantities, negative prices, and a new column that appears on day 2). The company wants that data in a cloud **lakehouse** where it is cleaned once, stored in an open table format (**Apache Iceberg**), and queried directly by both data engineers (Spark) and analysts (**BigQuery**), without switching the legacy system off on day one.

This project builds that migration path as a daily pipeline: each day's HDFS folder is copied to Google Cloud Storage, refined by **Dataproc Serverless** into Bronze → Silver → Gold Iceberg tables governed by the **BigLake Iceberg REST Catalog**, and exposed to **BigQuery** (`lakehouse_bronze`, `lakehouse_silver`, `lakehouse_gold`), with local **Airflow** running the steps in order and auditing row counts in BigQuery.

### How each technology is used

| Technology | Where it runs | What it does in this project |
|---|---|---|
| **Hadoop HDFS** 3.2.1 | Local Docker: one NameNode + one DataNode (`bde2020` images, replication 1) | Plays the legacy source system. Generated CSVs are loaded under `/legacy/erp/orders/ingest_date=YYYY-MM-DD/`. HDFS is read over its **WebHDFS** REST API on port 9870. |
| **Apache Airflow** 2.10 | Local Docker (`LocalExecutor` + Postgres; no Cloud Composer) | The orchestrator. One daily DAG waits for the day's HDFS folder, streams it to GCS, submits the three Dataproc Serverless PySpark batches, and audits row counts in BigQuery. |
| **Google Cloud Storage** | GCP project `moukda-lakehouse`, `asia-southeast1` | Two buckets. **Landing** (`gs://moukda-lakehouse-landing`) receives the raw CSVs copied from HDFS. **Lakehouse** (`gs://moukda-lakehouse-data`) holds all Apache Iceberg medallion tables and staged PySpark scripts. |
| **Dataproc Serverless** | GCP (`asia-southeast1`, runtime `2.3` / Spark 3.5) | Managed Service for Apache Spark. Executes `bronze_ingest.py`, `silver_transform.py`, and `gold_aggregations.py` as serverless batches with zero persistent cluster idle cost. |
| **Apache Iceberg + BigLake** | `gs://moukda-lakehouse-data` via `https://biglake.googleapis.com/iceberg/v1/restcatalog` | Open table format (Iceberg v2) with ACID `MERGE INTO`, automatic schema evolution, partition overwrites, and write sort ordering, registered in Google Cloud's BigLake Iceberg REST Catalog. |
| **BigQuery** | GCP project `moukda-lakehouse`, `asia-southeast1` | Analysts' SQL access and the Airflow audit engine. Datasets `lakehouse_bronze`, `lakehouse_silver`, and `lakehouse_gold` (with `CLOUD_RESOURCE` connection `biglake_gcs`) expose live Iceberg tables with zero data copy. |
| **GCP IAM** | Same project | Least-privilege service account `airflow-lakehouse` for HDFS→GCS transfer, Dataproc Serverless batch submission/execution, and BigQuery audit queries; `biglake_gcs` connection SA has read-only access on the lakehouse bucket. |

### One day's data, end to end

1. **Generate and load (Hadoop).** `generate_legacy_data.py` writes ~10,000 dirty order rows for a date; `load_to_hdfs.sh` copies them into the NameNode container and replaces that date's HDFS folder with `hdfs dfs -put`.
2. **Wait for the data (Airflow → Hadoop).** `verify_hdfs_partition` calls WebHDFS `LISTSTATUS` until `ingest_date={{ ds }}` exists.
3. **Copy to the cloud (Hadoop → GCS).** `distcp_hdfs_to_gcs` streams each file from WebHDFS straight into a GCS resumable upload in 8 MiB chunks without touching local disk, verifying the server-side MD5 and byte size.
4. **Bronze (Dataproc Serverless).** `bronze_ingest.py` reads the day's CSV partition with `header=true` and `inferSchema=true`, attaches `_ingest_timestamp`, `_source_file`, and `batch_date`, evolves the Iceberg table schema automatically if new columns appear (e.g. `discount_code`), and atomically overwrites `batch_date = {{ ds }}`.
5. **Silver (Dataproc Serverless).** `silver_transform.py` enforces types and 10 data-quality rules: invalid rows overwrite `lakehouse_silver.orders_quarantine` for that `batch_date` with semicolon-delimited reasons; valid rows are deduplicated to latest `updated_at` and upserted via Iceberg `MERGE INTO lakehouse_silver.orders_cleansed`.
6. **Gold (Dataproc Serverless).** `gold_aggregations.py` rebuilds `lakehouse_gold.daily_sales_summary` and `lakehouse_gold.customer_ltv` from Silver with `INSERT OVERWRITE`.
7. **Audit (Airflow → BigQuery).** `audit_row_counts` queries BigQuery to assert Bronze > 0, Bronze ≥ Silver + Quarantine, 0 duplicate `order_id`s in Silver, and non-empty Gold.
8. **Query (BigQuery).** Analysts query `lakehouse_bronze`, `lakehouse_silver`, and `lakehouse_gold` immediately with no copy or metadata refresh step.

Every step is idempotent for the same date, making daily reruns and backfills safe.

### GCP resources

| Resource | Purpose |
|---|---|
| GCP project `moukda-lakehouse` (`asia-southeast1`) | Holds GCS buckets, Dataproc Serverless batches, BigLake catalog, BigQuery, and IAM |
| `gs://moukda-lakehouse-landing` | Raw CSVs from HDFS under `erp/orders/ingest_date=…/` |
| `gs://moukda-lakehouse-data` | Apache Iceberg medallion tables (`lakehouse_bronze`, `lakehouse_silver`, `lakehouse_gold`) and staged PySpark scripts (`spark/src/`) |
| BigLake Iceberg catalog `moukda-lakehouse-data` | Serverless Iceberg REST Catalog over `gs://moukda-lakehouse-data` |
| BigQuery connection `biglake_gcs` + datasets `lakehouse_bronze`, `lakehouse_silver`, `lakehouse_gold` | Connection SA has `roles/storage.objectViewer` on `gs://moukda-lakehouse-data`; datasets expose all 5 Iceberg tables |
| Service account `airflow-lakehouse` | Airflow & Dataproc execution identity: `storage.objectAdmin` on landing/data buckets, `dataproc.editor` + `dataproc.worker`, `biglake.admin`, `bigquery.jobUser` + `bigquery.dataViewer` |

## Architecture

```mermaid
flowchart LR
    subgraph local["Local Docker"]
        gen["generate_legacy_data.py<br/>dirty CSVs"] --> hdfs[("HDFS<br/>/legacy/erp/orders/<br/>ingest_date=YYYY-MM-DD")]
        af["Airflow 2.10 DAG<br/>legacy_hadoop_to_gcp_lakehouse"]
    end
    subgraph gcp["Google Cloud (moukda-lakehouse · asia-southeast1)"]
        landing[("GCS landing<br/>gs://moukda-lakehouse-landing")]
        data[("GCS lakehouse (Iceberg)<br/>gs://moukda-lakehouse-data")]
        subgraph spark["Dataproc Serverless (Spark 3.5 + Iceberg)"]
            bronze["Bronze<br/>lakehouse_bronze.orders_raw"] --> silver["Silver<br/>orders_cleansed + orders_quarantine<br/>cleanse · dedupe · MERGE"] --> gold["Gold<br/>daily_sales_summary · customer_ltv"]
        end
        bq["BigQuery (BigLake)<br/>lakehouse_bronze · lakehouse_silver · lakehouse_gold"]
    end
    hdfs -- "WebHDFS stream + MD5 check<br/>(HdfsToGcsBridge)" --> landing
    landing --> bronze
    spark --> data
    data -- "BigLake Iceberg REST Catalog" --> bq
    af -. "1 sensor" .-> hdfs
    af -. "2 transfer" .-> landing
    af -. "3-5 DataprocCreateBatchOperator" .-> spark
    af -. "6 BigQueryHook audit" .-> bq
```

### The DAG

`legacy_hadoop_to_gcp_lakehouse`, scheduled `@daily` with `catchup=False`:

| # | Task | Operator | What it does |
|---|---|---|---|
| 1 | `verify_hdfs_partition` | `HttpSensor` | Polls WebHDFS `LISTSTATUS` for `ingest_date={{ ds }}` |
| 2 | `distcp_hdfs_to_gcs` | `PythonOperator` | Streams the partition to `gs://moukda-lakehouse-landing` and checks MD5/size against GCS |
| 3 | `run_dataproc_bronze` | `DataprocCreateBatchOperator` | Runs `spark/src/bronze_ingest.py` for `{{ ds }}` on Dataproc Serverless `2.3` |
| 4 | `run_dataproc_silver` | `DataprocCreateBatchOperator` | Runs `spark/src/silver_transform.py` for `{{ ds }}` |
| 5 | `run_dataproc_gold` | `DataprocCreateBatchOperator` | Runs `spark/src/gold_aggregations.py` |
| 6 | `audit_row_counts` | `PythonOperator` (`BigQueryHook`) | Checks Bronze > 0, Bronze ≥ Silver + Quarantine, 0 duplicate keys in Silver, and non-empty Gold |

### Medallion layers

| Layer | Iceberg Table(s) | Key behaviour |
|---|---|---|
| Bronze | `lakehouse_bronze.orders_raw` | CSV `header=true` + `inferSchema=true`; adds `_ingest_timestamp`, `_source_file`, `batch_date`; automatic Iceberg schema evolution; partitioned by `batch_date`; atomic partition overwrite per day |
| Silver | `lakehouse_silver.orders_cleansed`, `lakehouse_silver.orders_quarantine` | Multi-format `try_to_timestamp`, type enforcement, 10 data-quality rules with `error_reason`, latest-`updated_at` dedupe, Iceberg `MERGE INTO … WHEN MATCHED AND source.updated_at > target.updated_at`, quarantine partition overwrite per `batch_date` |
| Gold | `lakehouse_gold.daily_sales_summary`, `lakehouse_gold.customer_ltv` | Full rebuild with `INSERT OVERWRITE`; partitioned by `order_date` (`daily_sales_summary`) and write-ordered by `(order_date, product_sku)` / `(customer_id)` |

## Repository layout

| Path | Purpose |
|---|---|
| `docker-compose.yml`, `hadoop.env` | Single-node HDFS (bde2020 Hadoop 3.2.1) plus Airflow 2.10.2 (`LocalExecutor`, Postgres) |
| `Dockerfile.airflow`, `requirements.txt` | Airflow image with Google & HTTP providers, `hdfs`, `google-cloud-storage`, `google-cloud-bigquery`, `pyspark==3.5.3` |
| `Makefile` | Shortcuts for venv, tests, compile, Docker, seeding, GCS Spark upload, and BigQuery setup |
| `hadoop_seed/generate_legacy_data.py` | Generator for dirty legacy orders (stdlib only) |
| `hadoop_seed/load_to_hdfs.sh` | Loads generated partitions into HDFS, replacing each partition |
| `airflow/plugins/hdfs_to_gcs_transfer.py` | `HdfsToGcsBridge`: streams WebHDFS → GCS with MD5 verification |
| `airflow/dags/hadoop_to_lakehouse_dag.py` | The 6-task Airflow DAG (HDFS → GCS → Dataproc Serverless → BigQuery audit) |
| `spark/setup_iceberg.sql` | Reference Iceberg DDL for BigLake REST Catalog namespaces and tables |
| `spark/src/` | `common/spark_session.py`, `bronze_ingest.py`, `silver_transform.py`, `gold_aggregations.py` |
| `bigquery/create_biglake_tables.sql` | BigQuery datasets (`lakehouse_bronze`, `lakehouse_silver`, `lakehouse_gold`) and BigLake Iceberg views |
| `site/` | Static Cloudflare Worker dashboard (`lakehouse.praponb.com`): `public/index.html`, `public/data.json`, `snapshot.py` (BigQuery-backed), `wrangler.jsonc` |
| `tests/` | Local pytest suite: generator, HDFS→GCS bridge, Bronze, Silver, Gold, and DAG/audit integrity |
| `SPEC.md` · `spec.docx` | Specification and implementation/migration notes |
| `pending-item.md` · `trial-end-cleanup.md` · `project-urls.md` | Work log, teardown checklist, and URL reference |

## Getting started

### Prerequisites

- Docker Desktop (`bde2020` Hadoop images are amd64-only and run under emulation on Apple silicon).
- Python 3.11, [`uv`](https://github.com/astral-sh/uv), and Java 17 (for local PySpark 3.5 tests).
- `gcloud` and `bq` CLIs authenticated to project `moukda-lakehouse`.

### 1. Local: tests, HDFS and Airflow (free)

```bash
cp .env.example .env            # adjust values if needed
make venv                       # .venv with Python 3.11 (PySpark 3.5.3, Airflow 2.10.2, Google provider)
make test                       # local pytest suite (no cloud calls)
make compile config             # syntax + docker-compose validation
make up                         # HDFS on :9870, Airflow on :8080 (airflow / airflow)
make seed load-hdfs DATE=2026-10-14
make seed load-hdfs DATE=2026-10-15 EVOLVE=1   # day 2 adds discount_code
make hdfs-ls
```

### 2. GCP setup (once)

1. **Enable APIs & Private Google Access:**
   ```bash
   gcloud services enable biglake.googleapis.com dataproc.googleapis.com \
     bigquery.googleapis.com storage.googleapis.com --project=moukda-lakehouse
   gcloud compute networks subnets update default --region=asia-southeast1 \
     --enable-private-ip-google-access --project=moukda-lakehouse
   ```
2. **GCS buckets:** Create `gs://moukda-lakehouse-landing` and `gs://moukda-lakehouse-data` in `asia-southeast1` with uniform bucket-level access and public access prevention.
3. **BigLake Iceberg REST catalog:**
   ```bash
   gcloud alpha biglake iceberg catalogs create moukda-lakehouse-data \
     --catalog-type=gcs-bucket --project=moukda-lakehouse
   ```
4. **Service account `airflow-lakehouse`:** Create the SA, save its JSON key to `config/gcp-service-account.json` (git-ignored), and grant least-privilege roles:
   - `roles/storage.objectAdmin` on `gs://moukda-lakehouse-landing` and `gs://moukda-lakehouse-data`
   - `roles/dataproc.editor` and `roles/dataproc.worker` on project `moukda-lakehouse`
   - `roles/iam.serviceAccountUser` on itself (for Dataproc Serverless batch execution)
   - `roles/biglake.admin`, `roles/bigquery.jobUser`, and `roles/bigquery.dataViewer` on project `moukda-lakehouse`
5. **Upload PySpark scripts:**
   ```bash
   make spark-upload
   ```
6. **BigQuery connection:** Ensure `biglake_gcs` exists in `asia-southeast1` and grant its service account `roles/storage.objectViewer` on `gs://moukda-lakehouse-data`.

### 3. Run the pipeline

```bash
# Run one day end-to-end through Airflow (DAG stays paused)
docker compose exec airflow-scheduler airflow dags test legacy_hadoop_to_gcp_lakehouse 2026-10-14

# After the first run creates the Iceberg tables, register the BigQuery convenience views:
make bq-setup
```

## Configuration (`.env`)

| Key | Used by | Purpose |
|---|---|---|
| `GCP_PROJECT_ID` / `GCP_REGION` | DAG, Spark, Make | Project (`moukda-lakehouse`) and region (`asia-southeast1`) |
| `GCS_LANDING_BUCKET` / `GCS_LAKEHOUSE_BUCKET` | DAG, Spark, Make | Landing (`gs://moukda-lakehouse-landing`) and lakehouse (`gs://moukda-lakehouse-data`) buckets |
| `BIGLAKE_CATALOG` | DAG, Spark | BigLake Iceberg REST catalog name (`moukda-lakehouse-data`) |
| `BQ_BRONZE_DATASET` / `BQ_SILVER_DATASET` / `BQ_GOLD_DATASET` | DAG, Spark, BigQuery | Target datasets (`lakehouse_bronze`, `lakehouse_silver`, `lakehouse_gold`) |
| `BQ_CONNECTION` | BigQuery setup | `CLOUD_RESOURCE` connection (`biglake_gcs`) |
| `DATAPROC_RUNTIME_VERSION` / `DATAPROC_SUBNET` / `DATAPROC_SERVICE_ACCOUNT` | DAG | Dataproc Serverless runtime (`2.3`), PGA-enabled subnet (`default`), and execution SA |
| `GOOGLE_APPLICATION_CREDENTIALS` | Airflow containers | Mounted SA key path (`/opt/airflow/config/gcp-service-account.json`) |
| `HDFS_NAMENODE_HOST` / `HDFS_WEBHDFS_PORT` / `HDFS_SOURCE_PATH` | DAG, loader, compose | WebHDFS endpoint and source path |
| `AIRFLOW_UID` | compose | Container user |

## Make targets

| Target | Does |
|---|---|
| `venv` / `test` | Build the Python 3.11 venv / run pytest |
| `compile` | `py_compile` every Python module and `bash -n` the loader |
| `config` / `up` / `down` / `logs` | Docker Compose shortcuts |
| `seed` / `load-hdfs` / `hdfs-ls` | Generate a day (`DATE=`, `ROWS=`, `EVOLVE=1`), load it into HDFS, list HDFS |
| `spark-upload` | Sync `spark/src/` to `gs://moukda-lakehouse-data/spark/src/` |
| `bq-setup` | Execute `bigquery/create_biglake_tables.sql` |
| `clean` | Remove generated data and local Spark artefacts |

## Cost and cleanup

Nothing runs automatically while idle (Airflow DAG is paused; Dataproc Serverless bills only per batch execution with zero idle cluster cost; BigQuery charges only for bytes scanned). To tear down all resources, follow [`trial-end-cleanup.md`](trial-end-cleanup.md).
