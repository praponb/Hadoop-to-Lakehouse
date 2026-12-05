# Project URLs

Every URL the Hadoop-to-Lakehouse project uses and what each one is for. Checked on 2026-12-05 after the GCP-native teardown (see [`trial-end-cleanup.md`](trial-end-cleanup.md)).

## Public internet

| URL | What it's for | Status |
|---|---|---|
| https://lakehouse.praponb.com | The public dashboard walking through the migration step by step using a saved snapshot (`site/public/`), served by static Cloudflare Worker `lakehouse-dashboard` (free plan). | Up (showing the 2026-12-05 4-day GCP-native Dataproc Serverless / BigLake Iceberg snapshot). |
| https://airflow.praponb.com | Belongs to the separate `OpenClaw-Line` project (demo Airflow on home server via the `dashboard` Cloudflare tunnel), **not** this repo. | Live for `OpenClaw-Line`; do not tear down as part of `Hadoop-to-Lakehouse`. |
| https://github.com/praponb/Hadoop-to-Lakehouse | The public GitHub repo: code, spec, tests, work log, and cleanup file. | Up (`b_pbv_main` and `gcp-native-lakehouse` hold the GCP-native stack). |

## Google Cloud console (`moukda-lakehouse`, `asia-southeast1`)

| URL | What it's for | Status |
|---|---|---|
| https://console.cloud.google.com/dataproc/batches?project=moukda-lakehouse | Dataproc Serverless (Managed Service for Apache Spark) batch runs (`bronze`, `silver`, `gold`). | Historical batch metadata only ($0 cost). |
| https://console.cloud.google.com/bigquery?project=moukda-lakehouse | BigQuery Studio for `lakehouse_bronze`, `lakehouse_silver`, `lakehouse_gold`, and the `biglake_gcs` connection. | Removed on 2026-12-05. |
| https://console.cloud.google.com/storage/browser?project=moukda-lakehouse | GCS buckets `moukda-lakehouse-landing` and `moukda-lakehouse-data`. | Removed on 2026-12-05. |
| https://biglake.googleapis.com/iceberg/v1/restcatalog | Google Cloud BigLake Apache Iceberg REST Catalog endpoint (`moukda-lakehouse-data`). | Catalog removed on 2026-12-05. |

## Local only

These work only while the Docker stack is running (`make up` / `docker compose up -d`).

| URL | What it's for |
|---|---|
| http://localhost:8080 | Local Airflow 2.10 web UI (`airflow` / `airflow`). `/health` is the Docker health check. |
| http://localhost:9870 | HDFS NameNode web UI and WebHDFS API (`/webhdfs/v1/legacy/erp/orders`). |
| http://localhost:9864 | HDFS DataNode web UI (block storage). |
| http://namenode:9870 | NameNode WebHDFS address inside the Docker network, used by Airflow. |

## External dependencies

- `https://raw.githubusercontent.com/apache/airflow/constraints-…`: Airflow 2.10.2 pinned dependency constraints (`Dockerfile.airflow`, `Makefile`)
- `https://github.com/astral-sh/uv`: Python package installer for local `.venv`
- `https://fonts.googleapis.com` and `https://fonts.gstatic.com`: Dashboard page fonts
- `https://cdnjs.cloudflare.com/ajax/libs/d3/7.9.0/d3.min.js`: D3 charting library on `site/public/index.html`
