"""Silver layer logic: flatten, validate/quarantine, and dedupe bronze orders.

DataFrame-in/DataFrame-out only — the MERGE into silver.orders and the
quarantine table rebuild happen in the 02_silver_transform notebook.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

#: Business keys that uniquely identify one silver row (one order line item).
MERGE_KEYS = ("order_id", "item_id")


def flatten_orders(df: DataFrame) -> DataFrame:
    """Flatten raw orders to line-item grain.

    - explodes items[] (one output row per order line)
    - hoists customer.* into top-level customer_* columns
    - casts types and derives line_amount
    - carries the bronze lineage columns through

    `channel` only exists in bronze after the schema-evolution demo file arrives,
    so it is selected when present and null otherwise.
    """
    channel = F.col("channel") if "channel" in df.columns else F.lit(None).cast("string")
    item = F.col("item")
    return df.withColumn("item", F.explode("items")).select(
        F.col("order_id").cast("string").alias("order_id"),
        F.col("order_ts").cast("timestamp").alias("order_ts"),
        F.col("status").cast("string").alias("status"),
        F.col("payment_method").cast("string").alias("payment_method"),
        F.col("currency").cast("string").alias("currency"),
        channel.alias("channel"),
        F.col("customer.customer_id").cast("string").alias("customer_id"),
        F.col("customer.name").cast("string").alias("customer_name"),
        F.col("customer.email").cast("string").alias("customer_email"),
        F.col("customer.city").cast("string").alias("customer_city"),
        item["item_id"].cast("string").alias("item_id"),
        item["sku"].cast("string").alias("sku"),
        item["product_name"].cast("string").alias("product_name"),
        item["category"].cast("string").alias("category"),
        item["quantity"].cast("int").alias("quantity"),
        item["unit_price"].cast("double").alias("unit_price"),
        (item["quantity"].cast("int") * item["unit_price"].cast("double")).alias("line_amount"),
        F.col("_ingested_at"),
        F.col("_source_file"),
        F.col("_rescued_data").cast("string").alias("_rescued_data"),
    )


def quarantine_reason() -> Column:
    """Reason(s) a flattened row is quarantined; empty string means the row is clean.

    Rows are quarantined when a business key is null or Auto Loader rescued data
    (e.g. a value that did not match the inferred schema, like "quantity": "two").
    """
    return F.concat_ws(
        "; ",
        F.when(F.col("order_id").isNull(), F.lit("null order_id")),
        F.when(F.col("item_id").isNull(), F.lit("null item_id")),
        F.when(F.col("_rescued_data").isNotNull(), F.lit("rescued data present")),
    )


def split_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split flattened orders into (clean, quarantined).

    Clean rows drop _rescued_data (always null there); quarantined rows keep it
    plus a quarantine_reason column for inspection.
    """
    tagged = df.withColumn("quarantine_reason", quarantine_reason())
    clean = tagged.filter(F.col("quarantine_reason") == "").drop("quarantine_reason", "_rescued_data")
    quarantined = tagged.filter(F.col("quarantine_reason") != "")
    return clean, quarantined


def dedupe_latest(df: DataFrame) -> DataFrame:
    """Latest-wins dedupe on the merge keys: when an order is re-sent (e.g. a status
    change), keep only the most recently ingested version of each line item."""
    window = Window.partitionBy(*MERGE_KEYS).orderBy(F.col("_ingested_at").desc(), F.col("order_ts").desc())
    return (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )
