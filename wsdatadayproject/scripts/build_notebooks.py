"""Generate the medallion notebook entry points (src/notebooks/*.ipynb).

Cells are defined as plain strings below and serialized to notebook JSON, so the
notebooks stay reviewable in code form. To change a notebook, edit this script and
re-run it:

    python scripts/build_notebooks.py

Notebooks are thin entry points: widgets/job parameters in, reads/writes/MERGEs out.
All transform logic lives in src/wsdatadayproject/ (pure, unit-testable functions).
"""

import json
from pathlib import Path

NOTEBOOK_DIR = Path(__file__).resolve().parents[1] / "src" / "notebooks"


def md(source: str) -> dict:
    return {"cell_type": "markdown", "metadata": {}, "source": source.strip("\n").splitlines(keepends=True)}


def code(source: str) -> dict:
    return {
        "cell_type": "code",
        "execution_count": None,
        "metadata": {},
        "outputs": [],
        "source": source.strip("\n").splitlines(keepends=True),
    }


def notebook(cells: list[dict]) -> dict:
    return {
        "cells": cells,
        "metadata": {
            "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
            "language_info": {"name": "python"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


# ---------------------------------------------------------------------------
# 00_setup — create/update catalog, schemas, volume, and silver/gold tables
# ---------------------------------------------------------------------------

SETUP_CELLS = [
    md(
        """
# 00 — Setup: catalog, schemas, volume, and tables

Creates (idempotently) everything the medallion pipeline needs in Unity Catalog:

| Layer  | Schema                    | Contents |
|--------|---------------------------|----------|
| Bronze | `<catalog>.bronze`        | `orders_raw` (created by Auto Loader on first run), `checkpoints` volume |
| Silver | `<catalog>.silver`        | `orders`, `orders_quarantine` |
| Gold   | `<catalog>.gold`          | `daily_category_sales`, `customer_summary` |

Safe to re-run at any time — everything is `CREATE ... IF NOT EXISTS`.
"""
    ),
    md(
        """
## One-time environment prerequisites (manual, before first run)

The landing container must be reachable through a **UC External Location**:

1. **Access Connector** — in the Azure portal, create an *Access Connector for Azure Databricks*
   (or reuse the workspace's managed one) and grant its managed identity the
   **Storage Blob Data Contributor** role on storage account `storagevicdataday`.
2. **Storage Credential** — in Databricks: *Catalog → External Data → Credentials → Create credential*,
   pasting the Access Connector's resource ID.
3. **External Location** — *Catalog → External Data → External Locations → Create location* with URL
   `abfss://orders@storagevicdataday.dfs.core.windows.net/` using that credential.
   Grant `READ FILES` (and `WRITE FILES` if you upload through Databricks) to the users/groups running the demo.

Without the external location, both Auto Loader and the job's file-arrival trigger will fail with
`PERMISSION_DENIED` on the abfss path.
"""
    ),
    code(
        """
dbutils.widgets.text("catalog", "catalog_dataday")

catalog = dbutils.widgets.get("catalog")
assert catalog, "catalog widget/job parameter must be set"
print(f"Using catalog: {catalog}")
"""
    ),
    md(
        """
## Catalog and layer schemas

This workspace uses **Default Storage**, where catalogs can only be created in the UI
(*Catalog → Create catalog → Default Storage*) — `CREATE CATALOG` via SQL/API is rejected.
The cell below tries SQL first and falls back to a clear instruction if the catalog is missing.
"""
    ),
    code(
        """
try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT 'Medallion demo catalog for the dataday orders pipeline'")
except Exception as create_error:
    if spark.sql(f"SHOW CATALOGS LIKE '{catalog}'").count() == 0:
        raise RuntimeError(
            f"Catalog '{catalog}' does not exist and cannot be created via SQL in a Default Storage "
            f"workspace. Create it once in the UI (Catalog -> Create catalog -> name: {catalog} -> "
            "Default Storage), then re-run this notebook."
        ) from create_error
    print(f"Catalog {catalog} already exists; continuing.")

schema_comments = {
    "bronze": "Raw orders as landed by Auto Loader: append-only, with lineage columns",
    "silver": "Cleaned, deduplicated order line items plus quarantined bad records",
    "gold": "Business aggregates, rebuilt from silver only",
}
for schema, comment in schema_comments.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '{comment}'")
"""
    ),
    md(
        """
## Checkpoints volume

Auto Loader checkpoints and schema-tracking locations live in a UC Volume — never DBFS.
"""
    ),
    code(
        """
spark.sql(
    f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.checkpoints "
    "COMMENT 'Auto Loader checkpoint and schema locations for bronze streams'"
)
"""
    ),
    md(
        """
## Silver tables

`bronze.orders_raw` is intentionally **not** pre-created — Auto Loader creates it on first run and
owns its (evolving) schema. Silver tables are pre-created because `silver.orders` is a MERGE target.
"""
    ),
    code(
        """
spark.sql(
    f\"\"\"
    CREATE TABLE IF NOT EXISTS {catalog}.silver.orders (
        order_id        STRING    NOT NULL COMMENT 'Business key (with item_id)',
        order_ts        TIMESTAMP COMMENT 'When the order was placed',
        status          STRING    COMMENT 'CONFIRMED / PENDING / CANCELLED / ...',
        payment_method  STRING,
        currency        STRING,
        channel         STRING    COMMENT 'Sales channel; null before the source started sending it',
        customer_id     STRING,
        customer_name   STRING,
        customer_email  STRING,
        customer_city   STRING,
        item_id         STRING    NOT NULL COMMENT 'Business key (with order_id)',
        sku             STRING,
        product_name    STRING,
        category        STRING,
        quantity        INT,
        unit_price      DOUBLE,
        line_amount     DOUBLE    COMMENT 'quantity * unit_price',
        _ingested_at    TIMESTAMP COMMENT 'Bronze ingestion time of the winning version',
        _source_file    STRING    COMMENT 'Landing file the winning version came from'
    )
    COMMENT 'Order line items: flattened, typed, deduplicated (latest wins), MERGE-updated each run'
    \"\"\"
)
# silver.orders_quarantine is NOT pre-created: 02_silver_transform rebuilds it from bronze
# every run with overwriteSchema, so its schema follows bronze as it evolves.
"""
    ),
    md("## Gold tables"),
    code(
        """
spark.sql(
    f\"\"\"
    CREATE TABLE IF NOT EXISTS {catalog}.gold.daily_category_sales (
        order_date      DATE,
        category        STRING,
        order_count     BIGINT COMMENT 'Distinct orders that day touching this category',
        total_quantity  BIGINT,
        gross_revenue   DOUBLE
    )
    COMMENT 'Daily sales per product category; full rebuild from silver.orders each run (excludes CANCELLED)'
    \"\"\"
)

spark.sql(
    f\"\"\"
    CREATE TABLE IF NOT EXISTS {catalog}.gold.customer_summary (
        customer_id     STRING,
        customer_name   STRING,
        customer_city   STRING,
        total_orders    BIGINT,
        total_items     BIGINT,
        lifetime_spend  DOUBLE,
        first_order_ts  TIMESTAMP,
        last_order_ts   TIMESTAMP
    )
    COMMENT 'Per-customer lifetime summary; full rebuild from silver.orders each run (excludes CANCELLED)'
    \"\"\"
)
"""
    ),
    md("## Verify"),
    code(
        """
display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
for schema in ("bronze", "silver", "gold"):
    display(spark.sql(f"SHOW TABLES IN {catalog}.{schema}"))
"""
    ),
]


# ---------------------------------------------------------------------------
# 00_invoice_setup — preflight checks for the invoices Lakeflow pipeline
# ---------------------------------------------------------------------------

INVOICE_SETUP_CELLS = [
    md(
        """
# 00 — Invoices: preflight checks

The invoices **Lakeflow Declarative Pipeline** needs far less setup than the orders job:

| Artifact | Orders (job) | Invoices (declarative pipeline) |
|----------|--------------|---------------------------------|
| Schemas (bronze/silver/gold) | created by `00_setup` | **auto-created** by the pipeline on first update |
| Tables | pre-created (MERGE targets) | **declared in pipeline code** — the pipeline creates and owns them |
| Checkpoints volume | created by `00_setup` | **not needed** — streaming state is pipeline-managed |

> Do **not** pre-create the pipeline's tables here — declarative tables must be created and
> owned by the pipeline; a pre-existing table with the same name makes the update fail.

What still has to exist beforehand (and what this notebook verifies):

1. catalog `invoicecatalog` (UI-only on Default Storage)
2. a UC External Location covering the invoices Blob container
3. `ai_parse_document` available in this workspace/region
4. the `ai_query` foundation-model endpoint

Safe to re-run at any time.
"""
    ),
    md(
        """
## One-time environment prerequisites (manual, before first run)

Mirror of the orders setup, for the **invoices** container:

1. Reuse the existing **Access Connector** / **Storage Credential** for storage account `storagevicdataday`.
2. **External Location** — *Catalog → External Data → External Locations → Create location* with URL
   `abfss://invoices@storagevicdataday.dfs.core.windows.net/` using that credential.
   Grant `READ FILES` to the users/groups running the demo.
3. **Catalog** — *Catalog → Create catalog → name: `invoicecatalog` → Default Storage*
   (`CREATE CATALOG` via SQL/API is rejected in this workspace).
"""
    ),
    code(
        """
dbutils.widgets.text("catalog", "invoicecatalog")
dbutils.widgets.text("landing_path", "abfss://invoices@storagevicdataday.dfs.core.windows.net/")
dbutils.widgets.text("extraction_endpoint", "databricks-claude-sonnet-4-5")

catalog = dbutils.widgets.get("catalog")
landing_path = dbutils.widgets.get("landing_path")
extraction_endpoint = dbutils.widgets.get("extraction_endpoint")
assert catalog and landing_path and extraction_endpoint, "all widgets/job parameters must be set"
print(f"Catalog:  {catalog}\\nLanding:  {landing_path}\\nEndpoint: {extraction_endpoint}")
"""
    ),
    md("## 1. Catalog exists"),
    code(
        """
if spark.sql(f"SHOW CATALOGS LIKE '{catalog}'").count() == 0:
    raise RuntimeError(
        f"Catalog '{catalog}' does not exist and cannot be created via SQL in a Default Storage "
        f"workspace. Create it once in the UI (Catalog -> Create catalog -> name: {catalog} -> "
        "Default Storage), then re-run this notebook."
    )
print(f"Catalog {catalog} exists.")
"""
    ),
    md(
        """
## 2. Layer schemas (optional pre-create)

The pipeline auto-creates these on first update; creating them here just verifies the
`CREATE SCHEMA` privilege and makes the empty layers visible in Catalog Explorer for the demo.
"""
    ),
    code(
        """
schema_comments = {
    "bronze": "Raw invoice images (binary) as landed by Auto Loader",
    "silver": "Parsed (ai_parse_document) and extracted (ai_query) invoice data",
    "gold": "Invoice aggregates, built from silver only",
}
for schema, comment in schema_comments.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '{comment}'")
display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
"""
    ),
    md("## 3. External Location readable"),
    code(
        """
try:
    files = dbutils.fs.ls(landing_path)
except Exception as ls_error:
    raise RuntimeError(
        f"Cannot list {landing_path} — create/grant the UC External Location for the invoices "
        "container (see prerequisites above)."
    ) from ls_error

jpgs = [f for f in files if f.name.lower().endswith((".jpg", ".jpeg"))]
print(f"{len(files)} object(s) in landing path, {len(jpgs)} JPG invoice(s):")
for f in jpgs:
    print(f"  {f.name}  ({f.size} bytes)")
"""
    ),
    md("## 4. AI functions available"),
    code(
        """
try:
    spark.sql("DESCRIBE FUNCTION ai_parse_document")
    print("ai_parse_document is available.")
except Exception as fn_error:
    raise RuntimeError(
        "ai_parse_document is not available on this compute/region — check the regional "
        "availability table in the Databricks docs before running the pipeline."
    ) from fn_error

smoke = spark.sql(
    f"SELECT ai_query('{extraction_endpoint}', 'Reply with exactly: OK') AS answer"
).first()["answer"]
print(f"ai_query('{extraction_endpoint}') answered: {smoke}")
"""
    ),
    md(
        """
## Done

Deploy and run the pipeline (schemas' tables appear after the first update):

```sh
databricks bundle deploy -t dev
databricks bundle run -t dev invoices_lakeflow
```
"""
    ),
]


# ---------------------------------------------------------------------------
# 01_bronze_ingest — Auto Loader from the landing container into bronze
# ---------------------------------------------------------------------------

BRONZE_CELLS = [
    md(
        """
# 01 — Bronze: Auto Loader ingest

Streams new JSON order files from the Blob landing container into `bronze.orders_raw`
(append-only) with an `availableNow` trigger, adding lineage columns.

Schema evolution is `addNewColumns`: when a file introduces a new column (the
`channel` demo), this task **fails once** and succeeds on retry — the job task has
`max_retries` configured for exactly this.
"""
    ),
    code(
        """
import sys

sys.path.append("..")

from wsdatadayproject.bronze import add_ingestion_metadata
from wsdatadayproject.ingestion import checkpoint_path, cloudfiles_options, schema_location
"""
    ),
    code(
        """
dbutils.widgets.text("catalog", "catalog_dataday")
dbutils.widgets.text("landing_path", "")

catalog = dbutils.widgets.get("catalog")
landing_path = dbutils.widgets.get("landing_path")
assert catalog and landing_path, "catalog and landing_path widgets/job parameters must be set"

bronze_table = f"{catalog}.bronze.orders_raw"
checkpoint = checkpoint_path(catalog, "orders_raw")
print(f"Landing path: {landing_path}\\nTarget:       {bronze_table}\\nCheckpoint:   {checkpoint}")
"""
    ),
    code(
        """
raw = (
    spark.readStream.format("cloudFiles")
    .options(**cloudfiles_options(schema_location(catalog, "orders_raw")))
    .load(landing_path)
)

(
    add_ingestion_metadata(raw)
    .writeStream.option("checkpointLocation", checkpoint)
    .option("mergeSchema", "true")  # let the Delta table accept evolved columns on retry
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable(bronze_table)
    .awaitTermination()
)
"""
    ),
    code(
        """
print(f"bronze.orders_raw row count: {spark.table(bronze_table).count()}")
display(spark.table(bronze_table).orderBy("_ingested_at", ascending=False).limit(10))
"""
    ),
]


# ---------------------------------------------------------------------------
# 02_silver_transform — flatten, quarantine, dedupe, MERGE
# ---------------------------------------------------------------------------

SILVER_CELLS = [
    md(
        """
# 02 — Silver: flatten, quarantine, dedupe, MERGE

Batch-reads `bronze.orders_raw` and:

1. flattens to line-item grain (`items[]` exploded, `customer.*` hoisted) with type casts
2. splits off quarantine rows (null business keys or non-null `_rescued_data`) and
   **rebuilds** `silver.orders_quarantine` from bronze each run
3. latest-wins dedupe per `order_id + item_id`
4. idempotent `MERGE` into `silver.orders`
"""
    ),
    code(
        """
import sys

sys.path.append("..")

from wsdatadayproject.silver import dedupe_latest, flatten_orders, split_quarantine
"""
    ),
    code(
        """
dbutils.widgets.text("catalog", "catalog_dataday")

catalog = dbutils.widgets.get("catalog")
assert catalog, "catalog widget/job parameter must be set"

bronze_df = spark.table(f"{catalog}.bronze.orders_raw")
flat = flatten_orders(bronze_df)
clean, quarantined = split_quarantine(flat)
"""
    ),
    md("## Rebuild the quarantine table from bronze"),
    code(
        """
(
    quarantined.write.mode("overwrite")
    .option("overwriteSchema", "true")  # quarantine schema follows bronze as it evolves
    .saveAsTable(f"{catalog}.silver.orders_quarantine")
)
print(f"Quarantined rows: {spark.table(f'{catalog}.silver.orders_quarantine').count()}")
"""
    ),
    md("## Latest-wins dedupe + idempotent MERGE into silver.orders"),
    code(
        """
dedupe_latest(clean).createOrReplaceTempView("orders_updates")

result = spark.sql(
    f\"\"\"
    MERGE INTO {catalog}.silver.orders AS t
    USING orders_updates AS s
      ON t.order_id = s.order_id AND t.item_id = s.item_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    \"\"\"
)
display(result)
"""
    ),
    code(
        """
print(f"silver.orders row count: {spark.table(f'{catalog}.silver.orders').count()}")
display(spark.table(f"{catalog}.silver.orders").orderBy("order_id", "item_id").limit(20))
"""
    ),
]


# ---------------------------------------------------------------------------
# 03_gold_aggregate — full rebuild of gold aggregates from silver only
# ---------------------------------------------------------------------------

GOLD_CELLS = [
    md(
        """
# 03 — Gold: business aggregates

Full rebuild of `gold.daily_category_sales` and `gold.customer_summary` from
**silver only** (gold never reads bronze or the landing path). Cancelled orders
are excluded from both aggregates.
"""
    ),
    code(
        """
import sys

sys.path.append("..")

from wsdatadayproject.gold import customer_summary, daily_category_sales
"""
    ),
    code(
        """
dbutils.widgets.text("catalog", "catalog_dataday")

catalog = dbutils.widgets.get("catalog")
assert catalog, "catalog widget/job parameter must be set"

silver_orders = spark.table(f"{catalog}.silver.orders")
"""
    ),
    code(
        """
daily_category_sales(silver_orders).write.mode("overwrite").saveAsTable(f"{catalog}.gold.daily_category_sales")
customer_summary(silver_orders).write.mode("overwrite").saveAsTable(f"{catalog}.gold.customer_summary")
"""
    ),
    code(
        """
display(spark.table(f"{catalog}.gold.daily_category_sales").orderBy("order_date", "category"))
display(spark.table(f"{catalog}.gold.customer_summary").orderBy("lifetime_spend", ascending=False))
"""
    ),
]


NOTEBOOKS = {
    "00_setup.ipynb": SETUP_CELLS,
    "00_invoice_setup.ipynb": INVOICE_SETUP_CELLS,
    "01_bronze_ingest.ipynb": BRONZE_CELLS,
    "02_silver_transform.ipynb": SILVER_CELLS,
    "03_gold_aggregate.ipynb": GOLD_CELLS,
}


def main() -> None:
    NOTEBOOK_DIR.mkdir(parents=True, exist_ok=True)
    for name, cells in NOTEBOOKS.items():
        path = NOTEBOOK_DIR / name
        path.write_text(json.dumps(notebook(cells), indent=1) + "\n", encoding="utf-8")
        print(f"wrote {path}")


if __name__ == "__main__":
    main()
