# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

`dataday` is a Databricks data engineering demo project built on the **Medallion Architecture** (Bronze → Silver → Gold), used for a teaching session. It ingests JSON order files from Azure Blob Storage and is deployed with **Databricks Asset Bundles (DABs)**.

The actual bundle lives in `wsdatadayproject/` (created from the `default-python` bundle template). `rawfiles/` holds the sample JSON order files that get uploaded to the Blob landing container during the demo.

## Architecture

### Data flow

Azure Blob (`${var.landing_path}`, JSON arrays) → Auto Loader → `bronze.orders_raw` → `silver.orders` (+ `silver.orders_quarantine`) → `gold.daily_category_sales`, `gold.customer_summary` — all in catalog `catalog_dataday`.

- **Bronze** — Auto Loader (`cloudFiles`, `multiLine=true` because source files are pretty-printed JSON *arrays*, not JSON Lines), `availableNow` trigger, append-only, with `_ingested_at` / `_source_file` / `_rescued_data` lineage columns. Schema evolution mode `addNewColumns`: a new source column intentionally fails the stream once and succeeds on retry (the job task has `max_retries` for this).
- **Silver** — batch read of bronze: flatten (`items[]` exploded to line-item grain, `customer.*` hoisted), type casts, quarantine split (null business keys or non-null `_rescued_data`), latest-wins dedupe, then idempotent `MERGE` keyed on `order_id + item_id`. Quarantine table is rebuilt from bronze each run.
- **Gold** — full rebuild of aggregates from silver only. Gold must never read bronze or the landing path.

Each layer reads only the layer directly beneath it.

### Code organization (two-tier pattern)

- `src/wsdatadayproject/` — **pure logic**: `ingestion.py`, `bronze.py`, `silver.py`, `gold.py`. Functions are DataFrame-in/DataFrame-out (no reads/writes/side effects) so they're unit-testable.
- `src/notebooks/00_setup.ipynb` … `03_gold_aggregate.ipynb` — **thin notebook entry points** (Jupyter `.ipynb`) that read widgets/job parameters, `sys.path.append("..")` to import the package, and do the actual reads/writes/MERGEs. Keep all new transform logic in the package, not in notebooks.
- The `.ipynb` files are generated from `scripts/build_notebooks.py` (cells defined as plain strings, serialized to notebook JSON). To change a notebook, prefer editing that script and re-running `python scripts/build_notebooks.py` so the script and notebooks stay in sync.

### Orchestration

`resources/orders_medallion.job.yml` defines the `orders_medallion_etl` job: a **file-arrival trigger** on `${var.landing_path}` (the job "listens" to the Blob container) running bronze → silver → gold notebook tasks on serverless compute. In the `dev` target triggers deploy **paused** — for demos, run manually or unpause in the Jobs UI.

Bundle variables (`databricks.yml`): `catalog`, `schema`, `landing_path`. Never hardcode catalog/paths in notebooks or package code — they come in via widgets/job parameters.

### Demo hooks baked into rawfiles/

- `orders_2026-06-02.json` re-sends `ORD-1003` with status changed → bronze append vs. silver dedupe/MERGE demo.
- `orders_2026-06-03.json` adds a new `channel` field (schema evolution) plus a `"quantity": "two"` record and a null `order_id` (rescued-data → quarantine demo).

### One-time environment prerequisites

UC External Location covering the Blob landing container (Access Connector + Storage Credential — manual steps documented in `src/notebooks/00_setup.ipynb`), then run the `00_setup` notebook to create the bronze/silver/gold schemas and the `bronze.checkpoints` volume.

## Commands

All bundle commands run from `wsdatadayproject/`. The Databricks CLI is installed via winget but may not be on PATH in fresh shells; full path:
`C:\Users\Abin Antony\AppData\Local\Microsoft\WinGet\Packages\Databricks.DatabricksCLI_Microsoft.Winget.Source_8wekyb3d8bbwe\databricks.exe`

```sh
databricks bundle validate          # after any change to databricks.yml or resources/
databricks bundle deploy -t dev
databricks bundle run -t dev orders_medallion_etl
```

Targets: `dev` (default, `mode: development`, resources prefixed with username) and `prod`. Workspace: `https://adb-7405607368300387.7.azuredatabricks.net`.

### Testing

Tests use Databricks Connect (falls back to serverless compute) via `tests/conftest.py` — they need workspace auth, not a local Spark.

```sh
uv run pytest                                  # all tests
uv run pytest tests/orders_silver_test.py     # one file
uv run pytest tests/orders_silver_test.py::test_dedupe_latest_keeps_newest_version_of_resent_order
```

Lint: `uv run ruff check .` (line length 120, configured in `pyproject.toml`).

## Conventions

- Table naming: `catalog_dataday.<layer>.<entity>` — layer is the schema, not a table-name prefix.
- Checkpoints and Auto Loader schema locations go in the UC Volume (`/Volumes/<catalog>/bronze/checkpoints/...`), never DBFS.
- Sample/demo JSON files in `rawfiles/` are pretty-printed JSON arrays — any reader needs `multiLine=true`.
- The template's original sample resources were moved to `resources/_samples_disabled/` (outside the bundle's `resources/*.yml` glob) because the sample DLT pipeline requires the catalog to exist at deploy time. Sample source files (`taxis.py`, `sample_notebook.ipynb`, etc.) still exist; the medallion work should not depend on them.
- This workspace uses **Default Storage**: catalogs can only be created in the UI (`CREATE CATALOG` via SQL/API is rejected). `00_setup` detects a missing catalog and raises a clear instruction.
