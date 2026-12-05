"""Daily legacy HDFS -> GCS -> Dataproc Serverless (Iceberg) -> BigQuery pipeline.

verify_hdfs_partition >> distcp_hdfs_to_gcs >> run_dataproc_bronze
    >> run_dataproc_silver >> run_dataproc_gold >> audit_row_counts

Every task is safe to re-run for the same ds: GCS objects are overwritten in
place, Bronze atomically overwrites only that batch_date partition in Iceberg,
Silver MERGEs by updated_at and overwrites that day's quarantine partition, and
Gold is rebuilt in full.

The three Spark steps submit Dataproc Serverless (Managed Service for Apache
Spark) PySpark batches via DataprocCreateBatchOperator, configured against
Google Cloud's BigLake Iceberg REST Catalog on GCS. The audit task queries the
resulting Iceberg tables through BigQuery.

Connections come from AIRFLOW_CONN_* environment variables (docker-compose.yml):
  http_hdfs             WebHDFS on the local Docker NameNode
  google_cloud_default  GCP project + service account key (airflow-lakehouse)
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.providers.http.sensors.http import HttpSensor

HDFS_SOURCE_PATH = os.environ.get("HDFS_SOURCE_PATH", "/legacy/erp/orders")
NAMENODE_URL = f"http://{os.environ.get('HDFS_NAMENODE_HOST', 'namenode')}:{os.environ.get('HDFS_WEBHDFS_PORT', '9870')}"

GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "moukda-lakehouse")
GCP_REGION = os.environ.get("GCP_REGION", "asia-southeast1")
LANDING_BUCKET = os.environ.get("GCS_LANDING_BUCKET", "gs://moukda-lakehouse-landing").rstrip("/")
LAKEHOUSE_BUCKET = os.environ.get("GCS_LAKEHOUSE_BUCKET", "gs://moukda-lakehouse-data").rstrip("/")
BIGLAKE_CATALOG = os.environ.get("BIGLAKE_CATALOG", "moukda-lakehouse-data")

BQ_BRONZE_DATASET = os.environ.get("BQ_BRONZE_DATASET", "lakehouse_bronze")
BQ_SILVER_DATASET = os.environ.get("BQ_SILVER_DATASET", "lakehouse_silver")
BQ_GOLD_DATASET = os.environ.get("BQ_GOLD_DATASET", "lakehouse_gold")

DATAPROC_RUNTIME_VERSION = os.environ.get("DATAPROC_RUNTIME_VERSION", "2.3")
DATAPROC_SUBNET = os.environ.get("DATAPROC_SUBNET", "default")
DATAPROC_SERVICE_ACCOUNT = os.environ.get(
    "DATAPROC_SERVICE_ACCOUNT", f"airflow-lakehouse@{GCP_PROJECT_ID}.iam.gserviceaccount.com"
)

BIGLAKE_ICEBERG_REST_URI = "https://biglake.googleapis.com/iceberg/v1/restcatalog"
PARTITION = "ingest_date={{ ds }}"


def _biglake_spark_properties() -> dict[str, str]:
    prefix = f"spark.sql.catalog.{BIGLAKE_CATALOG}"
    return {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": "rest",
        f"{prefix}.uri": BIGLAKE_ICEBERG_REST_URI,
        f"{prefix}.warehouse": LAKEHOUSE_BUCKET,
        f"{prefix}.header.x-goog-user-project": GCP_PROJECT_ID,
        f"{prefix}.rest.auth.type": "org.apache.iceberg.gcp.auth.GoogleAuthManager",
        f"{prefix}.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
    }


def _bq_table(dataset: str, table: str) -> str:
    """Fully qualified BigQuery identifier for a BigLake Iceberg table."""
    if BIGLAKE_CATALOG:
        return f"`{GCP_PROJECT_ID}`.`{BIGLAKE_CATALOG}`.{dataset}.{table}"
    return f"`{GCP_PROJECT_ID}`.{dataset}.{table}"


def transfer_partition(ds: str, **_) -> dict:
    from hdfs_to_gcs_transfer import HdfsToGcsBridge

    bridge = HdfsToGcsBridge(NAMENODE_URL, LANDING_BUCKET, gcp_project=GCP_PROJECT_ID)
    manifest = bridge.transfer_partition(f"{HDFS_SOURCE_PATH}/ingest_date={ds}", f"erp/orders/ingest_date={ds}")
    print(f"Transferred {manifest['files_transferred']} file(s), {manifest['total_bytes']} bytes")
    for uri, md5 in manifest["md5_hashes"].items():
        print(f"  {uri}  md5={md5}")
    return manifest  # pushed to XCom


def audit_row_counts(ds: str, **_) -> dict:
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

    if not GCP_PROJECT_ID:
        raise AirflowFailException("GCP_PROJECT_ID is not set; the audit needs a BigQuery project.")

    bronze_tbl = _bq_table(BQ_BRONZE_DATASET, "orders_raw")
    silver_tbl = _bq_table(BQ_SILVER_DATASET, "orders_cleansed")
    quarantine_tbl = _bq_table(BQ_SILVER_DATASET, "orders_quarantine")
    gold_daily_tbl = _bq_table(BQ_GOLD_DATASET, "daily_sales_summary")

    sql = f"""
        SELECT
          (SELECT COUNT(*) FROM {bronze_tbl}     WHERE batch_date  = DATE'{ds}') AS bronze,
          (SELECT COUNT(*) FROM {silver_tbl}     WHERE _batch_date = DATE'{ds}') AS silver,
          (SELECT COUNT(*) FROM {quarantine_tbl} WHERE batch_date  = DATE'{ds}') AS quarantine,
          (SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM {silver_tbl})         AS silver_dup_keys,
          (SELECT COUNT(*) FROM {gold_daily_tbl})                                AS gold_daily_rows
    """
    hook = BigQueryHook(gcp_conn_id="google_cloud_default", location=GCP_REGION, use_legacy_sql=False)
    client = hook.get_client(project_id=GCP_PROJECT_ID)
    row = next(iter(client.query(sql, location=GCP_REGION).result()))
    bronze, silver, quarantine, dup_keys, gold_rows = (
        row["bronze"],
        row["silver"],
        row["quarantine"],
        row["silver_dup_keys"],
        row["gold_daily_rows"],
    )
    counts = {
        "bronze": bronze,
        "silver": silver,
        "quarantine": quarantine,
        "silver_dup_keys": dup_keys,
        "gold_daily_rows": gold_rows,
    }
    print(f"Audit for {ds}: {counts}")

    failures = []
    if bronze == 0:
        failures.append("no Bronze rows for this batch")
    if bronze < silver + quarantine:
        failures.append(f"Bronze ({bronze}) < Silver ({silver}) + Quarantine ({quarantine})")
    if dup_keys:
        failures.append(f"{dup_keys} duplicate order_id(s) in Silver")
    if gold_rows == 0:
        failures.append("Gold daily_sales_summary is empty")
    if failures:
        raise AirflowFailException("Row-count audit failed: " + "; ".join(failures))
    return counts


def dataproc_spark_task(task_id: str, stage: str, script_name: str) -> DataprocCreateBatchOperator:
    """Submit one PySpark medallion script to Dataproc Serverless for {{ ds }}."""
    execution_config: dict[str, str] = {}
    if DATAPROC_SUBNET:
        execution_config["subnetwork_uri"] = DATAPROC_SUBNET
    if DATAPROC_SERVICE_ACCOUNT:
        execution_config["service_account"] = DATAPROC_SERVICE_ACCOUNT

    batch: dict = {
        "pyspark_batch": {
            "main_python_file_uri": f"{LAKEHOUSE_BUCKET}/spark/src/{script_name}",
            "python_file_uris": [f"{LAKEHOUSE_BUCKET}/spark/src/common/spark_session.py"],
            "args": [
                "--batch-date",
                "{{ ds }}",
                "--project-id",
                GCP_PROJECT_ID,
                "--catalog",
                BIGLAKE_CATALOG,
                "--landing-path",
                LANDING_BUCKET,
                "--lakehouse-path",
                LAKEHOUSE_BUCKET,
                "--bronze-namespace",
                BQ_BRONZE_DATASET,
                "--silver-namespace",
                BQ_SILVER_DATASET,
                "--gold-namespace",
                BQ_GOLD_DATASET,
            ],
        },
        "runtime_config": {
            "version": DATAPROC_RUNTIME_VERSION,
            "properties": _biglake_spark_properties(),
        },
    }
    if execution_config:
        batch["environment_config"] = {"execution_config": execution_config}

    # Include timestamp + try_number so re-runs or retries for the same ds never collide with an existing batch_id.
    batch_id = f"lakehouse-{stage}-{{{{ ds_nodash }}}}-{{{{ macros.datetime.utcnow().strftime('%H%M%S') }}}}-t{{{{ ti.try_number }}}}"

    return DataprocCreateBatchOperator(
        task_id=task_id,
        project_id=GCP_PROJECT_ID,
        region=GCP_REGION,
        batch_id=batch_id,
        batch=batch,
        gcp_conn_id="google_cloud_default",
    )


with DAG(
    dag_id="legacy_hadoop_to_gcp_lakehouse",
    description="Legacy HDFS ERP orders -> GCS -> Dataproc Serverless (Iceberg) -> BigQuery",
    schedule="@daily",
    start_date=datetime(2026, 10, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-platform", "retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["hadoop", "dataproc", "iceberg", "bigquery", "gcp", "migration"],
) as dag:
    verify_hdfs_partition = HttpSensor(
        task_id="verify_hdfs_partition",
        http_conn_id="http_hdfs",
        endpoint=f"webhdfs/v1{HDFS_SOURCE_PATH}/{PARTITION}",
        request_params={"op": "LISTSTATUS"},
        response_check=lambda response: len(response.json()["FileStatuses"]["FileStatus"]) > 0,
        poke_interval=60,
        timeout=60 * 60,
        mode="reschedule",
    )

    distcp_hdfs_to_gcs = PythonOperator(task_id="distcp_hdfs_to_gcs", python_callable=transfer_partition)

    run_dataproc_bronze = dataproc_spark_task("run_dataproc_bronze", "bronze", "bronze_ingest.py")
    run_dataproc_silver = dataproc_spark_task("run_dataproc_silver", "silver", "silver_transform.py")
    run_dataproc_gold = dataproc_spark_task("run_dataproc_gold", "gold", "gold_aggregations.py")

    audit = PythonOperator(task_id="audit_row_counts", python_callable=audit_row_counts)

    verify_hdfs_partition >> distcp_hdfs_to_gcs >> run_dataproc_bronze >> run_dataproc_silver >> run_dataproc_gold >> audit
