"""Silver: cleanse, quarantine, deduplicate and MERGE one Bronze Iceberg batch.

The transformation functions only use pyspark.sql, so
tests/test_silver_transformations.py runs them on a local SparkSession without
requiring GCP or BigLake access. Only main() touches the BigLake Iceberg catalog.

Idempotency for a re-run of the same --batch-date:
  * orders_quarantine: that batch_date's partition is atomically overwritten,
    not blindly appended.
  * orders_cleansed: Iceberg MERGE INTO only updates when
    source.updated_at > target.updated_at, so replaying a batch changes nothing.
"""
from __future__ import annotations

import os
import sys

try:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
except NameError:
    sys.path.insert(0, os.getcwd())

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

TIMESTAMP_FORMATS = ("yyyy-MM-dd HH:mm:ss", "yyyy/MM/dd HH:mm:ss")
VALID_STATUSES = ("PENDING", "PAID", "SHIPPED", "CANCELLED")
STATUS_ALIASES = {"CANCELED": "CANCELLED"}
CUSTOMER_ID_PATTERN = r"^C\d{6}$"

SOURCE_COLUMNS = [
    "order_id",
    "customer_id",
    "product_sku",
    "quantity",
    "unit_price",
    "order_status",
    "order_timestamp",
    "updated_at",
    "discount_code",
]
SILVER_COLUMNS = [
    "order_id",
    "customer_id",
    "product_sku",
    "quantity",
    "unit_price",
    "order_status",
    "order_timestamp",
    "updated_at",
    "discount_code",
    "_batch_date",
]
QUARANTINE_COLUMNS = SOURCE_COLUMNS + ["error_reason", "_source_file", "batch_date"]


def _clean_str(c: Column) -> Column:
    """Trimmed string, with empty strings as NULL."""
    trimmed = F.trim(c.cast("string"))
    return F.when(trimmed == "", None).otherwise(trimmed)


def parse_timestamp(c: Column) -> Column:
    """Parse either legacy timestamp format. try_to_timestamp stays NULL-safe under ANSI mode."""
    s = _clean_str(c)
    return F.coalesce(*(F.try_to_timestamp(s, F.lit(fmt)) for fmt in TIMESTAMP_FORMATS))


def standardize_status(c: Column) -> Column:
    s = F.upper(_clean_str(c))
    for alias, canonical in STATUS_ALIASES.items():
        s = F.when(s == alias, canonical).otherwise(s)
    return F.when(s.isin(*VALID_STATUSES), s)


def with_source_columns(df: DataFrame) -> DataFrame:
    """Add any source column missing from this batch (discount_code before day 2) as NULL."""
    for name in SOURCE_COLUMNS:
        if name not in df.columns:
            df = df.withColumn(name, F.lit(None).cast("string"))
    for name, dtype in (("_source_file", "string"), ("batch_date", "date")):
        if name not in df.columns:
            df = df.withColumn(name, F.lit(None).cast(dtype))
    return df


def standardize(df: DataFrame) -> DataFrame:
    """Type enforcement and value standardisation. Raw values are kept as raw_<col> for quarantine."""
    df = with_source_columns(df)
    raw = [F.col(c).cast("string").alias(f"raw_{c}") for c in SOURCE_COLUMNS]
    return df.select(
        *raw,
        _clean_str(F.col("order_id")).alias("order_id"),
        _clean_str(F.col("customer_id")).alias("customer_id"),
        F.upper(_clean_str(F.col("product_sku"))).alias("product_sku"),
        F.expr("try_cast(trim(cast(quantity AS STRING)) AS INT)").alias("quantity"),
        F.expr("try_cast(trim(cast(unit_price AS STRING)) AS DECIMAL(10,2))").alias("unit_price"),
        standardize_status(F.col("order_status")).alias("order_status"),
        parse_timestamp(F.col("order_timestamp")).alias("order_timestamp"),
        parse_timestamp(F.col("updated_at")).alias("updated_at"),
        _clean_str(F.col("discount_code")).alias("discount_code"),
        F.col("_source_file").cast("string").alias("_source_file"),
        F.col("batch_date").cast("date").alias("batch_date"),
    )


def error_reason() -> Column:
    """'; '-joined list of failed data-quality rules, or NULL if the row is valid."""
    rules = [
        (F.col("order_id").isNull(), "missing_order_id"),
        (F.col("customer_id").isNull(), "missing_customer_id"),
        (F.col("customer_id").isNotNull() & ~F.col("customer_id").rlike(CUSTOMER_ID_PATTERN), "malformed_customer_id"),
        (F.col("quantity").isNull(), "invalid_quantity"),
        (F.col("quantity") <= 0, "non_positive_quantity"),
        (F.col("unit_price").isNull(), "invalid_unit_price"),
        (F.col("unit_price") < 0, "negative_unit_price"),
        (F.col("order_status").isNull(), "unknown_order_status"),
        (F.col("order_timestamp").isNull(), "unparseable_order_timestamp"),
        (F.col("updated_at").isNull(), "unparseable_updated_at"),
    ]
    reasons = F.concat_ws("; ", *(F.when(cond, F.lit(label)) for cond, label in rules))
    return F.when(reasons == "", None).otherwise(reasons)


def cleanse_and_split_df(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split a Bronze batch into (valid, quarantine). Valid rows are typed but not yet deduplicated."""
    checked = standardize(df).withColumn("error_reason", error_reason())
    valid = checked.where(F.col("error_reason").isNull()).select(
        *SILVER_COLUMNS[:-1], F.col("batch_date").alias("_batch_date")
    )
    quarantine = checked.where(F.col("error_reason").isNotNull()).select(
        *(F.col(f"raw_{c}").alias(c) for c in SOURCE_COLUMNS), "error_reason", "_source_file", "batch_date"
    )
    return valid, quarantine


def dedupe_latest(df: DataFrame) -> DataFrame:
    """Keep one row per order_id: the latest updated_at (ties broken deterministically)."""
    w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc(), F.col("order_status").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def ensure_silver_tables(spark: SparkSession, silver_table: str, quarantine_table: str) -> None:
    """Create the Silver Iceberg tables if they do not exist yet."""
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {silver_table} (
          order_id        STRING NOT NULL,
          customer_id     STRING NOT NULL,
          product_sku     STRING,
          quantity        INT,
          unit_price      DECIMAL(10,2),
          order_status    STRING,
          order_timestamp TIMESTAMP,
          updated_at      TIMESTAMP,
          discount_code   STRING,
          _batch_date     DATE
        )
        USING iceberg
        TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {quarantine_table} (
          order_id        STRING,
          customer_id     STRING,
          product_sku     STRING,
          quantity        STRING,
          unit_price      STRING,
          order_status    STRING,
          order_timestamp STRING,
          updated_at      STRING,
          discount_code   STRING,
          error_reason    STRING,
          _source_file    STRING,
          batch_date      DATE
        )
        USING iceberg
        PARTITIONED BY (batch_date)
        TBLPROPERTIES ('format-version' = '2')
        """
    )


def main() -> None:
    try:
        from common.spark_session import ensure_namespace, get_spark, parse_args, require, table_ref
    except ImportError:
        from spark_session import ensure_namespace, get_spark, parse_args, require, table_ref

    args = parse_args()
    require(args, "batch_date", "project_id", "catalog", "lakehouse_path")
    spark = get_spark(
        app_name="silver_transform",
        project_id=args.project_id,
        catalog=args.catalog,
        warehouse=args.lakehouse_path,
    )
    ds = args.batch_date.isoformat()
    bronze_table = table_ref(args.catalog, args.bronze_namespace, "orders_raw")
    silver_table = table_ref(args.catalog, args.silver_namespace, "orders_cleansed")
    quarantine_table = table_ref(args.catalog, args.silver_namespace, "orders_quarantine")

    ensure_namespace(spark, args.catalog, args.silver_namespace)
    ensure_silver_tables(spark, silver_table, quarantine_table)

    bronze = spark.table(bronze_table).where(F.col("batch_date") == F.lit(ds).cast("date"))
    bronze_count = bronze.count()
    if bronze_count == 0:
        raise RuntimeError(f"No rows in {bronze_table} for batch_date={ds}; did the Bronze task run?")

    valid, quarantine = cleanse_and_split_df(bronze)
    latest = dedupe_latest(valid)

    print("Silver cleansed batch schema:")
    latest.printSchema()
    print("Silver quarantine batch schema:")
    quarantine.printSchema()

    (
        quarantine.writeTo(quarantine_table)
        .overwrite(F.col("batch_date") == F.lit(ds).cast("date"))
    )

    latest.createOrReplaceTempView("_silver_staging")
    spark.sql(
        f"""
        MERGE INTO {silver_table} AS target
        USING _silver_staging AS source
        ON target.order_id = source.order_id
        WHEN MATCHED AND source.updated_at > target.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    quarantined = spark.table(quarantine_table).where(F.col("batch_date") == F.lit(ds).cast("date")).count()
    print(f"batch_date={ds}: bronze={bronze_count} valid_unique={latest.count()} quarantined={quarantined}")


if __name__ == "__main__":
    main()
