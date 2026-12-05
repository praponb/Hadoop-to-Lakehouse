"""The DAG imports cleanly, wires Dataproc Serverless batches, and audits via BigQuery."""
import os
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow_home_"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "false")
os.environ.setdefault("GCP_PROJECT_ID", "moukda-lakehouse")
os.environ.setdefault("GCP_REGION", "asia-southeast1")
os.environ.setdefault("GCS_LANDING_BUCKET", "gs://moukda-lakehouse-landing")
os.environ.setdefault("GCS_LAKEHOUSE_BUCKET", "gs://moukda-lakehouse-data")
os.environ.setdefault("BIGLAKE_CATALOG", "moukda-lakehouse-data")
pytest.importorskip("airflow")

from airflow.exceptions import AirflowFailException  # noqa: E402
from airflow.models import DagBag  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = ROOT / "airflow" / "dags"


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    assert bag.import_errors == {}
    return bag.dags["legacy_hadoop_to_gcp_lakehouse"]  # get_dag() would query the metadata DB


def test_schedule(dag):
    assert dag is not None
    assert dag.schedule_interval == "@daily"
    assert dag.catchup is False


def test_task_chain(dag):
    order = [
        "verify_hdfs_partition",
        "distcp_hdfs_to_gcs",
        "run_dataproc_bronze",
        "run_dataproc_silver",
        "run_dataproc_gold",
        "audit_row_counts",
    ]
    assert sorted(dag.task_ids) == sorted(order)
    for upstream, downstream in zip(order, order[1:]):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}


@pytest.mark.parametrize(
    "task_id, stage, script_name",
    [
        ("run_dataproc_bronze", "bronze", "bronze_ingest.py"),
        ("run_dataproc_silver", "silver", "silver_transform.py"),
        ("run_dataproc_gold", "gold", "gold_aggregations.py"),
    ],
)
def test_dataproc_tasks_submit_serverless_iceberg_batches(dag, task_id, stage, script_name):
    task = dag.get_task(task_id)
    assert type(task).__name__ == "DataprocCreateBatchOperator"
    assert task.project_id == "moukda-lakehouse"
    assert task.region == "asia-southeast1"
    assert task.gcp_conn_id == "google_cloud_default"
    assert f"lakehouse-{stage}-" in task.batch_id
    assert "ds_nodash" in task.batch_id
    assert "try_number" in task.batch_id

    pyspark_batch = task.batch["pyspark_batch"]
    assert pyspark_batch["main_python_file_uri"] == f"gs://moukda-lakehouse-data/spark/src/{script_name}"
    assert pyspark_batch["python_file_uris"] == ["gs://moukda-lakehouse-data/spark/src/common/spark_session.py"]
    assert "--batch-date" in pyspark_batch["args"]
    assert "{{ ds }}" in pyspark_batch["args"]
    assert (ROOT / "spark" / "src" / script_name).is_file()

    runtime = task.batch["runtime_config"]
    assert runtime["version"] == "2.3"
    props = runtime["properties"]
    assert props["spark.sql.extensions"] == "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    assert props["spark.sql.catalog.moukda-lakehouse-data.uri"] == "https://biglake.googleapis.com/iceberg/v1/restcatalog"
    assert props["spark.sql.catalog.moukda-lakehouse-data.warehouse"] == "gs://moukda-lakehouse-data"
    assert props["spark.sql.catalog.moukda-lakehouse-data.header.x-goog-user-project"] == "moukda-lakehouse"


def test_audit_row_counts_passes_with_valid_bigquery_counts(dag):
    audit_fn = dag.get_task("audit_row_counts").python_callable
    fake_row = {
        "bronze": 10000,
        "silver": 9189,
        "quarantine": 344,
        "silver_dup_keys": 0,
        "gold_daily_rows": 78,
    }
    mock_client = MagicMock()
    mock_client.query.return_value.result.return_value = [fake_row]

    with patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryHook") as mock_hook_cls:
        mock_hook_cls.return_value.get_client.return_value = mock_client
        counts = audit_fn(ds="2026-10-14")

    assert counts == fake_row
    executed_sql = mock_client.query.call_args.args[0]
    assert "lakehouse_bronze.orders_raw" in executed_sql
    assert "lakehouse_silver.orders_cleansed" in executed_sql
    assert "lakehouse_silver.orders_quarantine" in executed_sql
    assert "lakehouse_gold.daily_sales_summary" in executed_sql


@pytest.mark.parametrize(
    "bad_row, expected_msg",
    [
        ({"bronze": 0, "silver": 0, "quarantine": 0, "silver_dup_keys": 0, "gold_daily_rows": 10}, "no Bronze rows"),
        ({"bronze": 100, "silver": 90, "quarantine": 20, "silver_dup_keys": 0, "gold_daily_rows": 10}, "Bronze (100) < Silver (90) + Quarantine (20)"),
        ({"bronze": 100, "silver": 90, "quarantine": 5, "silver_dup_keys": 2, "gold_daily_rows": 10}, "2 duplicate order_id"),
        ({"bronze": 100, "silver": 90, "quarantine": 5, "silver_dup_keys": 0, "gold_daily_rows": 0}, "Gold daily_sales_summary is empty"),
    ],
)
def test_audit_row_counts_raises_on_failed_checks(dag, bad_row, expected_msg):
    audit_fn = dag.get_task("audit_row_counts").python_callable
    mock_client = MagicMock()
    mock_client.query.return_value.result.return_value = [bad_row]

    with patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryHook") as mock_hook_cls:
        mock_hook_cls.return_value.get_client.return_value = mock_client
        with pytest.raises(AirflowFailException, match=expected_msg.replace("(", r"\(").replace(")", r"\)").replace("+", r"\+")):
            audit_fn(ds="2026-10-14")
