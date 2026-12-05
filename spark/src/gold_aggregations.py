"""Gold: rebuild daily_sales_summary and customer_ltv Iceberg tables from Silver.

Both tables are recomputed in full and written atomically with INSERT OVERWRITE
into the BigLake Iceberg tables (preserving partitioning and write sort order),
so every run—re-runs included—leaves exactly one row per key and is immediately
queryable from BigQuery.
"""
from __future__ import annotations

import os
import sys

try:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
except NameError:
    sys.path.insert(0, os.getcwd())

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

DAILY_SALES_COLUMNS = ["order_date", "product_sku", "gross_revenue", "net_revenue", "total_orders", "cancellation_rate"]
CUSTOMER_LTV_COLUMNS = ["customer_id", "first_order_date", "last_order_date", "lifetime_orders", "lifetime_spend"]


def _amount() -> Column:
    return (F.col("quantity") * F.col("unit_price")).cast("decimal(18,2)")


def _is_cancelled() -> Column:
    return F.col("order_status") == "CANCELLED"


def build_daily_sales_summary(silver: DataFrame) -> DataFrame:
    """Per order_date and SKU. net_revenue and the cancellation rate treat CANCELLED orders as lost."""
    return (
        silver.withColumn("order_date", F.to_date("order_timestamp"))
        .groupBy("order_date", "product_sku")
        .agg(
            F.sum(_amount()).cast("decimal(18,2)").alias("gross_revenue"),
            F.sum(F.when(~_is_cancelled(), _amount()).otherwise(F.lit(0))).cast("decimal(18,2)").alias("net_revenue"),
            F.count("*").alias("total_orders"),
            F.round(F.avg(F.when(_is_cancelled(), 1.0).otherwise(0.0)), 4).cast("decimal(5,4)").alias("cancellation_rate"),
        )
        .select(*DAILY_SALES_COLUMNS)
    )


def build_customer_ltv(silver: DataFrame) -> DataFrame:
    """Per customer. Cancelled orders count toward order dates and counts but not spend."""
    return (
        silver.withColumn("order_date", F.to_date("order_timestamp"))
        .groupBy("customer_id")
        .agg(
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
            F.count("*").alias("lifetime_orders"),
            F.sum(F.when(~_is_cancelled(), _amount()).otherwise(F.lit(0))).cast("decimal(18,2)").alias("lifetime_spend"),
        )
        .select(*CUSTOMER_LTV_COLUMNS)
    )


def ensure_gold_tables(spark: SparkSession, daily_sales_table: str, customer_ltv_table: str) -> None:
    """Create the Gold Iceberg tables with partitioning and sort order if they do not exist."""
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {daily_sales_table} (
          order_date        DATE,
          product_sku       STRING,
          gross_revenue     DECIMAL(18,2),
          net_revenue       DECIMAL(18,2),
          total_orders      BIGINT,
          cancellation_rate DECIMAL(5,4)
        )
        USING iceberg
        PARTITIONED BY (order_date)
        TBLPROPERTIES ('format-version' = '2')
        """
    )
    spark.sql(f"ALTER TABLE {daily_sales_table} WRITE ORDERED BY order_date, product_sku")

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {customer_ltv_table} (
          customer_id      STRING,
          first_order_date DATE,
          last_order_date  DATE,
          lifetime_orders  BIGINT,
          lifetime_spend   DECIMAL(18,2)
        )
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')
        """
    )
    spark.sql(f"ALTER TABLE {customer_ltv_table} WRITE ORDERED BY customer_id")


def overwrite_table(df: DataFrame, table: str, view: str) -> None:
    """INSERT OVERWRITE preserves the Iceberg table's partitioning, sort order, and properties."""
    df.createOrReplaceTempView(view)
    df.sparkSession.sql(f"INSERT OVERWRITE {table} SELECT * FROM {view}")


def main() -> None:
    try:
        from common.spark_session import ensure_namespace, get_spark, parse_args, require, table_ref
    except ImportError:
        from spark_session import ensure_namespace, get_spark, parse_args, require, table_ref

    args = parse_args()
    require(args, "project_id", "catalog", "lakehouse_path")
    spark = get_spark(
        app_name="gold_aggregations",
        project_id=args.project_id,
        catalog=args.catalog,
        warehouse=args.lakehouse_path,
    )

    silver = spark.table(table_ref(args.catalog, args.silver_namespace, "orders_cleansed"))
    daily_sales_table = table_ref(args.catalog, args.gold_namespace, "daily_sales_summary")
    customer_ltv_table = table_ref(args.catalog, args.gold_namespace, "customer_ltv")

    ensure_namespace(spark, args.catalog, args.gold_namespace)
    ensure_gold_tables(spark, daily_sales_table, customer_ltv_table)

    targets = {
        daily_sales_table: build_daily_sales_summary(silver),
        customer_ltv_table: build_customer_ltv(silver),
    }
    for table, df in targets.items():
        print(f"Writing Gold Iceberg table {table} with schema:")
        df.printSchema()
        overwrite_table(df, table, view=f"_{table.rsplit('.', 1)[1]}_staging")
        print(f"{table}: {spark.table(table).count()} rows")


if __name__ == "__main__":
    main()
