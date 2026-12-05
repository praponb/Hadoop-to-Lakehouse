"""Bronze ingestion, schema evolution, and BigLake Spark session helpers on local Spark."""
from datetime import date

import pytest
from pyspark.sql import SparkSession

from bronze_ingest import align_schema_for_write, enrich_bronze_df, read_landing_partition
from common.spark_session import BIGLAKE_ICEBERG_REST_URI, biglake_iceberg_properties, parse_args, table_ref
from generate_legacy_data import generate_rows, write_partition

DAY1 = date(2026, 10, 14)
DAY2 = date(2026, 10, 15)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("test_bronze")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_biglake_iceberg_properties():
    props = biglake_iceberg_properties("moukda-lakehouse", "moukda-lakehouse-data")
    assert props["spark.sql.extensions"] == "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    assert props["spark.sql.catalog.moukda-lakehouse-data"] == "org.apache.iceberg.spark.SparkCatalog"
    assert props["spark.sql.catalog.moukda-lakehouse-data.type"] == "rest"
    assert props["spark.sql.catalog.moukda-lakehouse-data.uri"] == BIGLAKE_ICEBERG_REST_URI
    assert props["spark.sql.catalog.moukda-lakehouse-data.warehouse"] == "gs://moukda-lakehouse-data"
    assert props["spark.sql.catalog.moukda-lakehouse-data.header.x-goog-user-project"] == "moukda-lakehouse"
    assert props["spark.sql.catalog.moukda-lakehouse-data.rest.auth.type"] == "org.apache.iceberg.gcp.auth.GoogleAuthManager"
    assert props["spark.sql.catalog.moukda-lakehouse-data.io-impl"] == "org.apache.iceberg.gcp.gcs.GCSFileIO"


def test_table_ref_quotes_hyphenated_catalog():
    assert table_ref("moukda-lakehouse-data", "lakehouse_bronze", "orders_raw") == (
        "`moukda-lakehouse-data`.lakehouse_bronze.orders_raw"
    )


def test_parse_args_strips_trailing_slashes():
    args = parse_args([
        "--batch-date", "2026-10-14",
        "--project-id", "moukda-lakehouse",
        "--catalog", "moukda-lakehouse-data",
        "--landing-path", "gs://moukda-lakehouse-landing/",
        "--lakehouse-path", "gs://moukda-lakehouse-data/",
    ])
    assert args.batch_date == DAY1
    assert args.landing_path == "gs://moukda-lakehouse-landing"
    assert args.lakehouse_path == "gs://moukda-lakehouse-data"
    assert args.bronze_namespace == "lakehouse_bronze"
    assert args.silver_namespace == "lakehouse_silver"
    assert args.gold_namespace == "lakehouse_gold"


def test_read_landing_partition_reads_csv_with_metadata(spark, tmp_path):
    landing_root = tmp_path / "landing"
    erp_dir = landing_root / "erp" / "orders"
    cols, rows = generate_rows(DAY1, 200, evolve_schema=False, seed=42)
    write_partition(erp_dir, DAY1, cols, rows, parts=2)

    df = read_landing_partition(spark, str(landing_root), DAY1)
    assert df.count() == 200
    for required in ("order_id", "customer_id", "quantity", "unit_price", "_ingest_timestamp", "_source_file", "batch_date"):
        assert required in df.columns
    sample = df.select("_source_file", "batch_date").first()
    assert sample.batch_date == DAY1
    assert "orders_part_" in sample._source_file


def test_align_schema_detects_day2_discount_code_evolution(spark):
    day1_df = enrich_bronze_df(
        spark.createDataFrame([("ORD-1", "C000001")], ["order_id", "customer_id"]),
        DAY1,
    )
    day2_df = enrich_bronze_df(
        spark.createDataFrame([("ORD-2", "C000002", "VIP15")], ["order_id", "customer_id", "discount_code"]),
        DAY2,
    )

    aligned, new_fields = align_schema_for_write(day2_df, day1_df.schema.fields)
    assert [f.name for f in new_fields] == ["discount_code"]
    assert aligned.columns == day1_df.columns + ["discount_code"]
    assert aligned.first().discount_code == "VIP15"


def test_align_schema_pads_missing_evolved_columns_on_backfill(spark):
    evolved_df = enrich_bronze_df(
        spark.createDataFrame([("ORD-2", "C000002", "VIP15")], ["order_id", "customer_id", "discount_code"]),
        DAY2,
    )
    backfill_day1 = enrich_bronze_df(
        spark.createDataFrame([("ORD-1", "C000001")], ["order_id", "customer_id"]),
        DAY1,
    )

    aligned, new_fields = align_schema_for_write(backfill_day1, evolved_df.schema.fields)
    assert new_fields == []
    assert aligned.columns == evolved_df.columns
    row = aligned.first()
    assert row.order_id == "ORD-1"
    assert row.discount_code is None
