"""Gold layer: business aggregates over silver invoices only.

Gold must never read bronze or the landing path — same rule as the orders
medallion. Materialized views are recomputed by the pipeline as silver changes.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("invoice_catalog")


@dp.materialized_view(
    name=f"{CATALOG}.gold.seller_invoice_summary",
    comment="Per-seller invoice counts and totals from silver invoices.",
)
def seller_invoice_summary():
    return (
        spark.read.table(f"{CATALOG}.silver.invoices")
        .groupBy("seller_name", "currency")
        .agg(
            F.count("*").alias("invoice_count"),
            F.round(F.sum("total_net"), 2).alias("total_net"),
            F.round(F.sum("total_vat"), 2).alias("total_vat"),
            F.round(F.sum("total_gross"), 2).alias("total_gross"),
            F.round(F.avg("total_gross"), 2).alias("avg_invoice_gross"),
            F.min("date_of_issue").alias("first_invoice_date"),
            F.max("date_of_issue").alias("latest_invoice_date"),
        )
    )


@dp.materialized_view(
    name=f"{CATALOG}.gold.monthly_invoice_totals",
    comment="Invoice counts and totals per issue month from silver invoices.",
)
def monthly_invoice_totals():
    return (
        spark.read.table(f"{CATALOG}.silver.invoices")
        .groupBy(
            F.date_format("date_of_issue", "yyyy-MM").alias("invoice_month"),
            "currency",
        )
        .agg(
            F.count("*").alias("invoice_count"),
            F.round(F.sum("total_net"), 2).alias("total_net"),
            F.round(F.sum("total_vat"), 2).alias("total_vat"),
            F.round(F.sum("total_gross"), 2).alias("total_gross"),
        )
    )
