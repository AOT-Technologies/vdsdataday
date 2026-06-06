"""Gold layer logic: business aggregates built from silver only.

Gold must never read bronze or the landing path. Both aggregates are full
rebuilds — the 03_gold_aggregate notebook overwrites the tables each run.
DataFrame-in/DataFrame-out only.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _active_orders(orders: DataFrame) -> DataFrame:
    """Cancelled orders carry no revenue, so gold aggregates exclude them."""
    return orders.filter(F.coalesce(F.col("status"), F.lit("")) != "CANCELLED")


def daily_category_sales(orders: DataFrame) -> DataFrame:
    """Daily sales per product category from silver line items."""
    return (
        _active_orders(orders)
        .groupBy(F.to_date("order_ts").alias("order_date"), "category")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("quantity").alias("total_quantity"),
            F.round(F.sum("line_amount"), 2).alias("gross_revenue"),
        )
    )


def customer_summary(orders: DataFrame) -> DataFrame:
    """Per-customer lifetime summary from silver line items."""
    return (
        _active_orders(orders)
        .groupBy("customer_id", "customer_name", "customer_city")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_items"),
            F.round(F.sum("line_amount"), 2).alias("lifetime_spend"),
            F.min("order_ts").alias("first_order_ts"),
            F.max("order_ts").alias("last_order_ts"),
        )
    )
