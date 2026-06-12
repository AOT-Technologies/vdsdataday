"""Silver layer: OCR-parse the invoice images and extract typed invoice fields.

Two AI steps, each run exactly once per file (streaming tables, so already-processed
invoices are never re-sent to the model on later updates):

1. invoices_parsed — ai_parse_document (version 2.0) turns the JPG bytes into a
   VARIANT of layout elements; parsed_text concatenates the element contents.
2. invoices — ai_query with a structured-output JSON schema extracts the invoice
   header + line items from parsed_text into typed columns. failOnError=false keeps
   one bad image from failing the stream (the error lands in _extraction_error and
   the row is dropped by the invoice_number expectation).

invoice_items is a cheap materialized view (no AI call) exploding the items array
to line-item grain, mirroring the orders pipeline's silver.orders grain.
"""

import json

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("invoice_catalog")
ENDPOINT = spark.conf.get("invoice_extraction_endpoint")

# Spark-side schema for the model's JSON answer. Keep in sync with RESPONSE_FORMAT below.
EXTRACTED_DDL = (
    "invoice_number STRING, date_of_issue STRING, seller_name STRING, seller_tax_id STRING, "
    "client_name STRING, client_tax_id STRING, currency STRING, "
    "total_net DOUBLE, total_vat DOUBLE, total_gross DOUBLE, "
    "items ARRAY<STRUCT<description: STRING, quantity: DOUBLE, unit: STRING, net_price: DOUBLE, "
    "net_worth: DOUBLE, vat_percent: DOUBLE, gross_worth: DOUBLE>>"
)

# Structured-output schema enforced on the model (Foundation Model APIs subset:
# flat-ish, no $ref/anyOf, <=64 keys).
_ITEM_PROPERTIES = {
    "description": {"type": "string"},
    "quantity": {"type": "number"},
    "unit": {"type": "string"},
    "net_price": {"type": "number"},
    "net_worth": {"type": "number"},
    "vat_percent": {"type": "number"},
    "gross_worth": {"type": "number"},
}
_INVOICE_PROPERTIES = {
    "invoice_number": {"type": "string"},
    "date_of_issue": {"type": "string", "description": "ISO format YYYY-MM-DD"},
    "seller_name": {"type": "string"},
    "seller_tax_id": {"type": "string"},
    "client_name": {"type": "string"},
    "client_tax_id": {"type": "string"},
    "currency": {"type": "string", "description": "ISO 4217 code, e.g. USD"},
    "total_net": {"type": "number"},
    "total_vat": {"type": "number"},
    "total_gross": {"type": "number"},
    "items": {
        "type": "array",
        "items": {
            "type": "object",
            "properties": _ITEM_PROPERTIES,
            "required": list(_ITEM_PROPERTIES),
        },
    },
}
RESPONSE_FORMAT = json.dumps(
    {
        "type": "json_schema",
        "json_schema": {
            "name": "invoice_extraction",
            "schema": {
                "type": "object",
                "properties": _INVOICE_PROPERTIES,
                "required": list(_INVOICE_PROPERTIES),
            },
            "strict": True,
        },
    }
)

PROMPT = (
    "Extract the invoice header and all line items from the following invoice text. "
    "Dates must be formatted YYYY-MM-DD. Numbers must be plain decimals with a dot as the decimal "
    "separator and no thousands separators. "
    "Invoice text: "
)

# ai_parse_document v2.0 returns layout elements; flatten their contents into one text blob.
_ELEMENTS_DDL = "ARRAY<STRUCT<type: STRING, content: STRING>>"
PARSED_TEXT_EXPR = (
    "array_join("
    f"  transform(from_json(to_json(parsed:document:elements), '{_ELEMENTS_DDL}'), e -> e.content),"
    "  '\\n\\n')"
)


@dp.table(
    name=f"{CATALOG}.silver.invoices_parsed",
    comment="Invoice images parsed with ai_parse_document: layout VARIANT plus flattened text.",
)
def invoices_parsed():
    return (
        spark.readStream.table(f"{CATALOG}.bronze.invoices_raw")
        .withColumn("parsed", F.expr("ai_parse_document(content, map('version', '2.0'))"))
        .withColumn("parsed_text", F.expr(PARSED_TEXT_EXPR))
        .drop("content")  # the binary stays in bronze only
        .withColumn("_parsed_at", F.current_timestamp())
    )


@dp.table(
    name=f"{CATALOG}.silver.invoices",
    comment="One row per invoice: typed header fields + line-items array extracted via ai_query structured output.",
)
@dp.expect_or_drop("invoice_number_present", "invoice_number IS NOT NULL")
@dp.expect("issue_date_parsed", "date_of_issue IS NOT NULL")
@dp.expect("totals_reconcile", "abs(coalesce(total_net, 0) + coalesce(total_vat, 0) - coalesce(total_gross, 0)) < 0.05")
def invoices():
    extract = F.expr(
        f"""ai_query(
            '{ENDPOINT}',
            '{PROMPT}' || parsed_text,
            responseFormat => '{RESPONSE_FORMAT}',
            failOnError => false
        )"""
    )
    return (
        spark.readStream.table(f"{CATALOG}.silver.invoices_parsed")
        .withColumn("_response", extract)
        .withColumn("extracted", F.expr(f"from_json(_response.result, '{EXTRACTED_DDL}')"))
        .select(
            F.col("extracted.invoice_number").alias("invoice_number"),
            F.expr("try_to_date(extracted.date_of_issue)").alias("date_of_issue"),
            F.col("extracted.seller_name").alias("seller_name"),
            F.col("extracted.seller_tax_id").alias("seller_tax_id"),
            F.col("extracted.client_name").alias("client_name"),
            F.col("extracted.client_tax_id").alias("client_tax_id"),
            F.col("extracted.currency").alias("currency"),
            F.col("extracted.total_net").alias("total_net"),
            F.col("extracted.total_vat").alias("total_vat"),
            F.col("extracted.total_gross").alias("total_gross"),
            F.col("extracted.items").alias("items"),
            F.col("path").alias("_source_file"),
            F.col("_response.errorMessage").alias("_extraction_error"),
            F.current_timestamp().alias("_extracted_at"),
        )
    )


@dp.materialized_view(
    name=f"{CATALOG}.silver.invoice_items",
    comment="Invoice line items at line grain, exploded from silver.invoices (no AI call).",
)
def invoice_items():
    return (
        spark.read.table(f"{CATALOG}.silver.invoices")
        .select(
            "invoice_number",
            "date_of_issue",
            "seller_name",
            "currency",
            F.posexplode("items").alias("item_index", "item"),
        )
        .select(
            "invoice_number",
            "date_of_issue",
            "seller_name",
            "currency",
            (F.col("item_index") + 1).alias("line_number"),
            F.col("item.description").alias("description"),
            F.col("item.quantity").alias("quantity"),
            F.col("item.unit").alias("unit"),
            F.col("item.net_price").alias("net_price"),
            F.col("item.net_worth").alias("net_worth"),
            F.col("item.vat_percent").alias("vat_percent"),
            F.col("item.gross_worth").alias("gross_worth"),
        )
    )
