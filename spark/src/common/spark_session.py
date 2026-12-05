"""Shared Spark session, BigLake Iceberg catalog configuration, and CLI parser.

Jobs run as Dataproc Serverless PySpark batches (submitted by Airflow's
DataprocCreateBatchOperator or `gcloud dataproc batches submit pyspark`), so
parameters arrive as CLI arguments. Environment variables are the fallback for
local runs.
"""
from __future__ import annotations

import argparse
import os
from datetime import date

from pyspark.sql import SparkSession

BIGLAKE_ICEBERG_REST_URI = "https://biglake.googleapis.com/iceberg/v1/restcatalog"


def biglake_iceberg_properties(project_id: str, catalog: str, warehouse: str | None = None) -> dict[str, str]:
    """Spark properties for connecting to Google Cloud's BigLake Iceberg REST Catalog."""
    warehouse_uri = (warehouse or f"gs://{catalog}").rstrip("/")
    prefix = f"spark.sql.catalog.{catalog}"
    return {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": "rest",
        f"{prefix}.uri": BIGLAKE_ICEBERG_REST_URI,
        f"{prefix}.warehouse": warehouse_uri,
        f"{prefix}.header.x-goog-user-project": project_id,
        f"{prefix}.rest.auth.type": "org.apache.iceberg.gcp.auth.GoogleAuthManager",
        f"{prefix}.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
    }


def table_ref(catalog: str, namespace: str, table: str) -> str:
    """Return a backtick-quoted Iceberg 3-part table identifier.

    Catalog names derived from GCS buckets contain hyphens (e.g.
    `moukda-lakehouse-data`), so Spark SQL and DataFrameWriterV2 require
    backticks around the catalog segment.
    """
    return f"`{catalog}`.{namespace}.{table}"


def ensure_namespace(spark: SparkSession, catalog: str, namespace: str) -> None:
    """Create the BigLake Iceberg namespace if it does not yet exist."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS `{catalog}`.{namespace}")


def get_spark(
    app_name: str = "hadoop_to_lakehouse",
    project_id: str | None = None,
    catalog: str | None = None,
    warehouse: str | None = None,
) -> SparkSession:
    """Return the active SparkSession or build one configured for BigLake Iceberg in UTC."""
    spark = SparkSession.getActiveSession()
    if spark is None:
        builder = SparkSession.builder.appName(app_name)
        if project_id and catalog:
            for key, value in biglake_iceberg_properties(project_id, catalog, warehouse).items():
                builder = builder.config(key, value)
        spark = builder.getOrCreate()

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    if catalog:
        # setCurrentCatalog must NOT include backticks around the catalog name.
        spark.catalog.setCurrentCatalog(catalog)
    return spark


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-date", type=date.fromisoformat, default=None, help="Airflow ds, YYYY-MM-DD")
    parser.add_argument("--project-id", default=os.environ.get("GCP_PROJECT_ID", "moukda-lakehouse"))
    parser.add_argument(
        "--catalog",
        default=os.environ.get("BIGLAKE_CATALOG", "moukda-lakehouse-data"),
        help="BigLake Iceberg REST catalog name (matches lakehouse GCS bucket name)",
    )
    parser.add_argument("--landing-path", default=os.environ.get("GCS_LANDING_BUCKET"), help="gs://landing bucket")
    parser.add_argument(
        "--lakehouse-path",
        default=os.environ.get("GCS_LAKEHOUSE_BUCKET"),
        help="gs://lakehouse bucket (BigLake Iceberg warehouse)",
    )
    parser.add_argument("--bronze-namespace", default=os.environ.get("BQ_BRONZE_DATASET", "lakehouse_bronze"))
    parser.add_argument("--silver-namespace", default=os.environ.get("BQ_SILVER_DATASET", "lakehouse_silver"))
    parser.add_argument("--gold-namespace", default=os.environ.get("BQ_GOLD_DATASET", "lakehouse_gold"))
    args, _ = parser.parse_known_args(argv)
    for name in ("landing_path", "lakehouse_path"):
        if getattr(args, name):
            setattr(args, name, getattr(args, name).rstrip("/"))
    return args


def require(args: argparse.Namespace, *names: str) -> None:
    missing = [f"--{n.replace('_', '-')}" for n in names if not getattr(args, n)]
    if missing:
        raise SystemExit(f"Missing required job parameter(s): {', '.join(missing)}")
