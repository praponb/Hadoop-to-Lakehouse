"""Bronze: ingest one daily landing CSV partition into BigLake Iceberg `orders_raw`.

Replaces Databricks Auto Loader (`cloudFiles`) with open-source PySpark + Apache
Iceberg on Dataproc Serverless:
  * Reads `gs://<landing>/erp/orders/ingest_date=<batch-date>/` with `header=true`
    and `inferSchema=true`.
  * Enriches rows with `_ingest_timestamp`, `_source_file`, and `batch_date`.
  * Evolves the Iceberg schema automatically when new legacy columns appear
    (e.g. day 2's `discount_code`) and aligns older backfill batches with NULLs
    for any newer target columns.
  * Writes idempotently by atomically overwriting only `batch_date = <ds>` in the
    partitioned Iceberg table, so re-running a date never duplicates rows.
"""
from __future__ import annotations

import os
import sys
from datetime import date

try:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
except NameError:
    sys.path.insert(0, os.getcwd())

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructField

try:
    from common.spark_session import ensure_namespace, get_spark, parse_args, require, table_ref
except ImportError:  # Dataproc python_file_uris flattens single-file modules onto PYTHONPATH
    from spark_session import ensure_namespace, get_spark, parse_args, require, table_ref


def enrich_bronze_df(df: DataFrame, batch_date: date, source_file_col: Column | None = None) -> DataFrame:
    """Attach standard Bronze ingestion metadata columns to a raw CSV DataFrame."""
    src_col = source_file_col if source_file_col is not None else F.input_file_name()
    return (
        df.withColumn("_ingest_timestamp", F.current_timestamp())
        .withColumn("_source_file", src_col.cast("string"))
        .withColumn("batch_date", F.lit(batch_date).cast("date"))
    )


def read_landing_partition(spark: SparkSession, landing_path: str, batch_date: date) -> DataFrame:
    """Read one day's partitioned CSV files from the GCS landing bucket."""
    partition_path = f"{landing_path.rstrip('/')}/erp/orders/ingest_date={batch_date.isoformat()}/"
    raw = spark.read.option("header", "true").option("inferSchema", "true").csv(partition_path)
    return enrich_bronze_df(raw, batch_date)


def align_schema_for_write(
    incoming_df: DataFrame, existing_fields: list[StructField]
) -> tuple[DataFrame, list[StructField]]:
    """Compare incoming DataFrame schema against an existing Iceberg table schema.

    Returns `(aligned_df, new_fields)` where:
      * `new_fields` are columns present in `incoming_df` that must be added to
        the target Iceberg table (schema evolution, e.g. day 2 `discount_code`).
      * `aligned_df` adds NULL-typed placeholders for any columns already in the
        target table that are absent from an older backfill batch, and orders
        columns to match target + newly evolved columns.
    """
    existing_by_lower = {f.name.lower(): f for f in existing_fields}
    incoming_by_lower = {f.name.lower(): f for f in incoming_df.schema.fields}

    new_fields = [f for f in incoming_df.schema.fields if f.name.lower() not in existing_by_lower]

    aligned = incoming_df
    for field in existing_fields:
        if field.name.lower() not in incoming_by_lower:
            aligned = aligned.withColumn(field.name, F.lit(None).cast(field.dataType))

    ordered_names = [f.name for f in existing_fields] + [f.name for f in new_fields]
    # Preserve exact case of existing columns when projecting.
    incoming_case_map = {c.lower(): c for c in aligned.columns}
    select_exprs = [F.col(incoming_case_map[name.lower()]).alias(name) for name in ordered_names]
    return aligned.select(*select_exprs), new_fields


def write_bronze_partition(
    spark: SparkSession,
    df: DataFrame,
    catalog: str,
    namespace: str,
    table: str,
    batch_date: date,
) -> None:
    """Idempotently create or overwrite the `batch_date` partition in Iceberg Bronze."""
    ensure_namespace(spark, catalog, namespace)
    target_table = table_ref(catalog, namespace, table)

    if not spark.catalog.tableExists(target_table):
        print(f"Creating Bronze Iceberg table {target_table} with schema:")
        df.printSchema()
        (
            df.writeTo(target_table)
            .using("iceberg")
            .partitionedBy("batch_date")
            .tableProperty("format-version", "2")
            .tableProperty("write.spark.accept-any-schema", "true")
            .create()
        )
        return

    existing_schema = spark.table(target_table).schema
    aligned_df, new_fields = align_schema_for_write(df, existing_schema.fields)
    if new_fields:
        cols_ddl = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in new_fields)
        print(f"Evolving schema on {target_table}: ADD COLUMNS ({cols_ddl})")
        spark.sql(f"ALTER TABLE {target_table} ADD COLUMNS ({cols_ddl})")

    print(f"Writing Bronze partition batch_date={batch_date.isoformat()} to {target_table} with schema:")
    aligned_df.printSchema()
    (
        aligned_df.writeTo(target_table)
        .option("mergeSchema", "true")
        .overwrite(F.col("batch_date") == F.lit(batch_date).cast("date"))
    )


def main() -> None:
    args = parse_args()
    require(args, "batch_date", "project_id", "catalog", "landing_path", "lakehouse_path")
    spark = get_spark(
        app_name="bronze_ingest",
        project_id=args.project_id,
        catalog=args.catalog,
        warehouse=args.lakehouse_path,
    )

    df = read_landing_partition(spark, args.landing_path, args.batch_date)
    write_bronze_partition(spark, df, args.catalog, args.bronze_namespace, "orders_raw", args.batch_date)

    target_table = table_ref(args.catalog, args.bronze_namespace, "orders_raw")
    counts = spark.table(target_table).groupBy("batch_date").count().orderBy("batch_date").collect()
    print(f"{target_table} rows by batch_date: " + ", ".join(f"{r.batch_date}={r['count']}" for r in counts))


if __name__ == "__main__":
    main()
