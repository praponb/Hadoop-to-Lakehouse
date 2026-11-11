# Project URLs

Every URL the Hadoop-to-Lakehouse project uses, what each one is for, and its status. Checked on 2026-11-11,
after the second teardown (see [`trial-end-cleanup.md`](trial-end-cleanup.md)).

## Public internet

| URL | What it's for | Status |
|---|---|---|
| https://lakehouse.praponb.com | The public dashboard. It walks through the migration step by step (legacy HDFS → GCS landing → Bronze → Silver → Gold) using a saved snapshot of the numbers. It's a static Cloudflare Worker (`lakehouse-dashboard`, free plan) that serves [`site/public/`](site/public/). | Up, showing the 2026-10-21 snapshot. It can't be refreshed, because the buckets are deleted. Section 7 of the cleanup file removes it. |
| https://airflow.praponb.com | Not set up anywhere in this repo. It redirects to a Cloudflare Access login (`praponb.cloudflareaccess.com`), so it's a protected address on the Cloudflare account. It probably publishes the local Airflow UI through a Cloudflare Tunnel, but that hasn't been confirmed. | The login page is up. The local stack is stopped, so anything behind it is probably down. |
| https://github.com/praponb/Hadoop-to-Lakehouse | The public GitHub repo: code, spec, work log and cleanup file. | Up; `main` and `b_pbv_main` hold the same content. |

## Cloud console

| URL | What it's for | Status |
|---|---|---|
| https://8259554454724321.1.gcp.databricks.com | The Databricks workspace (CLI profile `databricksgcp`), which held the Bronze/Silver/Gold job, the SQL warehouse `1525087559b13da2`, the Unity Catalog `legacy_migration_cat` and the AI/BI dashboard. | The workspace still exists, but this project's resources in it were removed on 2026-11-11. |

## Local only

These work only while the Docker stack is running (`docker compose up -d`).

| URL | What it's for |
|---|---|
| http://localhost:8080 | The Airflow web UI, where you trigger and watch the `hadoop_to_lakehouse` DAG. `/health` is the Docker health check. |
| http://localhost:9870 | The web UI of the HDFS NameNode, the "legacy Hadoop" source system. Its WebHDFS API (`/webhdfs/v1/legacy/erp/orders`) is how the seed data is read, and how `make` and [`site/snapshot.py`](site/snapshot.py) check HDFS. |
| http://localhost:9864 | The web UI of the HDFS DataNode, which shows block storage. |
| http://namenode:9870 | The same NameNode, as seen from inside the Docker network. The Airflow DAG uses this address to read HDFS before uploading to GCS. |

## External dependencies

These are libraries and files the project downloads, not addresses it runs:

- `https://raw.githubusercontent.com/apache/airflow/constraints-…`: Airflow's pinned dependency constraints, used in [`Dockerfile.airflow`](Dockerfile.airflow) and the [`Makefile`](Makefile)
- `https://github.com/astral-sh/uv`: the `uv` Python package installer, a prerequisite listed in the README
- `https://fonts.googleapis.com` and `https://fonts.gstatic.com`: the dashboard page's fonts
- `https://cdnjs.cloudflare.com/ajax/libs/d3/7.9.0/d3.min.js`: the d3 charting library on the dashboard page
