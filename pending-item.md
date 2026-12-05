# Pending items

Open work for the Hadoop-to-Lakehouse migration. It comes from comparing `spec.docx`, `SPEC.md` and the repo
on 2026-10-14, about 15:45 Bangkok time.

Every requirement of the spec is implemented and verified against the live services: §1 guardrails, the §4
data contracts and medallion rules, the §5 DAG, and §6 tasks 1.1–5.2. The items below are gaps in the
spec's folder-tree comments, deviations that SPEC.md doesn't document yet, untested paths and cleanup.
None of them blocks the pipeline.

Work on branch `b_pbv_main`. The repo is public, so scan for secrets before pushing.

---

## A. Built smaller than the spec's folder-tree comments suggest

All three are intentionally left out, as recorded in `SPEC.md` implementation notes 18–20.

- [x] **A1. Gold star schema.** The tree comment on `databricks/src/gold_aggregations.py` says
      "Star schema & Liquid Clustering -> Gold". Only the two aggregates that §4.2 defines exist
      (`daily_sales_summary` and `customer_ltv`). There are no dimension or fact tables such as
      `dim_customer`, `dim_product` or `fact_orders`.
- [x] **A2. JSON source data.** The tree comment on `hadoop_seed/generate_legacy_data.py` says
      "Generates dirty partitioned CSV/JSON data". Only CSV is generated, which matches the §4.1 path
      pattern `orders_part_*.csv`.
- [x] **A3. Widget parameter parser.** The tree comment on `databricks/src/common/spark_session.py` says
      "Spark config & widget parameter parser". Parameters are read with argparse only, with no `dbutils.widgets`.
      Widgets apply only to notebooks; the jobs are `spark_python_task` scripts.

## B. Deviations not yet documented in SPEC.md

Added to `SPEC.md` as implementation notes 12–16, plus an *As implemented* line under the prerequisites for B4.

- [x] **B4. No BigQuery Admin.** The spec's prerequisites ask for a service account with `Storage Object Admin`
      and `BigQuery Admin`. Implemented: `airflow-lakehouse` has only `roles/storage.objectAdmin` on the landing
      bucket. BigQuery reads Gold through the `biglake_gcs` connection, whose service account has
      `roles/storage.objectViewer` on the lakehouse bucket. Add an *As implemented* line under the prerequisites.
- [x] **B5. Databricks Runtime 15.4 LTS / 16.x.** Serverless doesn't allow choosing a runtime version.
      `environment_version: "2"` fixes only Python 3.11; Databricks manages the Spark runtime.
- [x] **B6. "2% null customer_ids" (Task 2.1).** The generator follows §4.1 instead ("null or malformed, ~2%"):
      1.5% null plus 0.5% malformed.
- [x] **B7. Folder layout.** The root is `Hadoop-to-Lakehouse/`, not `hadoop-to-databricks-gcp/`. Extra files not in
      the §2 tree: `hadoop.env`, `requirements.txt` (which Task 1.3 requires), `tests/conftest.py`,
      `tests/test_gold_aggregations.py`, `tests/test_hdfs_to_gcs_transfer.py`, `tests/test_dag_integrity.py`,
      `README.md`, `trial-end-cleanup.md` and this file.
- [x] **B8. Spec verification commands and timestamp parsing.** The `pytest …` commands need the venv:
      `make test` or `.venv/bin/pytest`. Timestamps are parsed with `try_to_timestamp`, not `to_timestamp`.
      The result is the same, but it returns NULL instead of failing when ANSI mode is on.

## C. Not yet tested end to end

- [x] **C1. A scheduled DAG run.** The full DAG was verified with `airflow dags test … 2026-10-14`, with the DAG
      paused. Running it through the scheduler means unpausing, which immediately creates a run for the
      latest interval. That needs an HDFS partition for that date, or the sensor waits an hour and fails.
      Done 2026-10-19: run `scheduled__2026-10-18T00:00:00+00:00` succeeded (15:39–16:00 Bangkok time;
      audit: Bronze 10,000, Silver 9,187, quarantine 344, 0 duplicate keys, 194 Gold daily rows). DAG paused again.
- [x] **C2. Bronze schema-change retry through Airflow.** When a new column appears, the bundle job's
      `max_retries` recovered (tested on day 2). The Airflow path relies on the DAG's `retries: 1`, triggering
      `bronze_ingest` again, which hasn't been exercised.
      Done 2026-10-19: run `manual__c2_2026-10-16` (16:13–16:40 Bangkok time) loaded 10-16 with a new
      `sales_channel` column. Bronze's first Databricks attempt failed with `UNKNOWN_FIELD_EXCEPTION`, and the
      job's own retry succeeded inside the same run, so every Airflow task passed on attempt 1. The DAG's
      `retries: 1` is only a fallback. Audit: Bronze 10,000, Silver 9,192, quarantine 348, 0 duplicate keys.
      SPEC.md note 8 and the Bronze docstring corrected. DAG paused again.

## D. Housekeeping

- [x] **D1. Commit and push** `README.md`, `trial-end-cleanup.md` and `pending-item.md` to `b_pbv_main`, if wanted.
      Done in commit `0a76445`, pushed to `origin/b_pbv_main`.
- [x] **D2. Unused `.env` keys.** No code reads `GCP_REGION`, `BQ_DATASET` or `BQ_CONNECTION`: the region, dataset
      and connection are written out in `bigquery/create_biglake_tables.sql` and `databricks/setup_uc.sql`. Either
      use them, for example a `make bq-setup` target that substitutes them, or drop them from `.env.example`.
      Dropped from `.env.example`, `.env` and the README table; SPEC.md note 17.

## E. Trial-end cleanup

- [x] **E1. Tear down** the cloud and local resources. Done 2026-10-20, 07:03–07:06 Bangkok time. The steps, commands and checks are in
      [`trial-end-cleanup.md`](trial-end-cleanup.md):
  1. BigQuery: dataset `lakehouse_gold` and connection `biglake_gcs`
  2. Databricks: bundle destroy, catalog `legacy_migration_cat`, external locations `landing_zone` and
     `lakehouse_zone`, storage credential `lakehouse_gcs_cred`
  3. GCS: buckets `moukda-lakehouse-landing` and `moukda-lakehouse-uc`
  4. Service account `airflow-lakehouse` (and its key `69733a77…`), plus the local key file
  5. The Databricks PAT `moukda-lakehouse` (expires 2026-10-28)
  6. Local: `docker compose down -v`, image, `.venv`, `seed_data/`
  7. Cloudflare: the `lakehouse.praponb.com` redirect rule and its `AAAA lakehouse` DNS record

## F. GCP-native lakehouse migration (`gcp-native-lakehouse` branch)

Replaced Databricks (Unity Catalog, Auto Loader, Delta Lake, Asset Bundles, SQL Warehouse) with Dataproc Serverless (`2.3` / Spark 3.5), BigLake Iceberg REST Catalog (`moukda-lakehouse-data`), and BigQuery (`lakehouse_bronze`, `lakehouse_silver`, `lakehouse_gold`), keeping local Docker HDFS + Airflow 2.10. See `SPEC.md` implementation note 21.

- [x] **F1. Provision GCP-native stack** in `moukda-lakehouse` (`asia-southeast1`): enabled `biglake.googleapis.com` and Private Google Access on `default` subnet; created `gs://moukda-lakehouse-landing` and `gs://moukda-lakehouse-data`, BigLake Iceberg catalog `moukda-lakehouse-data`, BigQuery connection `biglake_gcs` (`roles/storage.objectViewer` on `gs://moukda-lakehouse-data`), and least-privilege SA `airflow-lakehouse`. Uploaded `spark/src/` to GCS.
- [x] **F2. Live 4-day end-to-end verification (2026-12-05).** Seeded HDFS and ran `legacy_hadoop_to_gcp_lakehouse` via `airflow dags test` for 4 batch days (`2026-10-14` through `2026-10-17`, with `EVOLVE=1` from day 2 onward adding `discount_code`). Every task across all 4 days passed on attempt 1:
  - `2026-10-14`: Bronze 10,000, Silver 9,189, Quarantine 344, 0 duplicate keys, 78 Gold daily rows
  - `2026-10-15`: Bronze 10,000, Silver 9,181, Quarantine 345, 0 duplicate keys, 118 Gold daily rows (Iceberg schema evolved with `discount_code`)
  - `2026-10-16`: Bronze 10,000, Silver 9,192, Quarantine 348, 0 duplicate keys, 158 Gold daily rows
  - `2026-10-17`: Bronze 10,000, Silver 9,190, Quarantine 347, 0 duplicate keys, 198 Gold daily rows
  - Totals in BigQuery: 40,000 Bronze rows, 36,474 Silver orders, 1,384 quarantined rows, 198 Gold daily rows, 4,997 Gold customers.
- [x] **F3. BigQuery convenience views.** Executed `bigquery/create_biglake_tables.sql` to create datasets `lakehouse_bronze`, `lakehouse_silver`, `lakehouse_gold` and 5 BigLake Iceberg views; verified Gold `daily_sales_summary` query across all 5 order dates (`2026-10-13` through `2026-10-17`).
- [x] **F4. Refresh and redeploy public dashboard.** Fixed reserved-keyword alias (`AS `rows``) in `site/snapshot.py`, regenerated `site/public/data.json` from the 4-day GCP run, and deployed `lakehouse-dashboard` to `https://lakehouse.praponb.com`.
- [x] **F5. Local teardown of Docker stack** (`make down`) while keeping GCP resources up until teardown via [`trial-end-cleanup.md`](trial-end-cleanup.md).
