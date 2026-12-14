# E-Commerce Data Engineering Pipeline (Olist)

A medallion-architecture (Bronze → Silver → Gold) pipeline on the
[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce),
built with **PySpark, Delta Lake, Databricks, PostgreSQL and Pytest**.

The goal is not big data (the dataset is ~100k orders). The goal is **correct, testable, re-runnable
pipeline engineering**: raw data is preserved, every bad row is quarantined with a reason, joins cannot
silently inflate revenue, and every business metric is tested against an independent calculation.

## Architecture

```mermaid
flowchart LR
    A[Olist CSVs<br/>9 files] -->|extract.py<br/>checksum + read as strings| B[(Bronze<br/>Delta, raw + lineage)]
    B -->|silver.py<br/>cast, dedupe, validate, join| C[(Silver<br/>clean + enriched)]
    C -->|rejected rows| Q[(Quarantine<br/>+ failed rule names)]
    C -->|gold.py<br/>aggregate| D[(Gold marts)]
    D -->|load_postgres.py| E[(PostgreSQL<br/>schema analytics)]
    E --> F[SQL analytics<br/>sql/analytics.sql]
    G[Databricks Workflow<br/>bronze → silver → gold] -.orchestrates.-> B
```

All logic is in the `olist_pipeline` Python package (unit-tested locally). The Databricks notebooks are
thin wrappers that import the package, so the same code runs on a laptop, in CI and on Databricks.

## Technology stack

Python 3.10+ · PySpark 3.5 · Delta Lake 3.2 · Databricks · PostgreSQL 16 · Pandas · SQLAlchemy ·
Pytest · Ruff · GitHub Actions · Docker Compose

## Layers

| Layer | Contents | Key decisions |
|---|---|---|
| **Bronze** | Source CSVs as-is, all columns `string`, plus `_ingested_at`, `_source_file`, `_source_checksum`, `_batch_id` | Never interpret the source. Full-refresh per table (idempotent). Append-only `_ingestion_log` records batch, file checksum and row count. |
| **Silver** | Typed, trimmed, de-duplicated tables; `orders_enriched` (1 row/order), `order_items_enriched` (1 row/item) | Rules return `(valid, quarantine)`. Payments and reviews are aggregated to order grain *before* joining to prevent fan-out. Grain asserted after every join. |
| **Gold** | `monthly_sales`, `top_products`, `category_sales`, `customer_patterns`, `seller_performance`, `kpi_summary` | Metric definitions are explicit (below). Grain uniqueness asserted before publishing. |

**Metric definitions**
- *Revenue* = sum of item `price` for orders with status `delivered` (freight reported separately).
- *Order* = distinct `order_id`. *AOV* = revenue / orders.
- *Repeat customer* = a `customer_unique_id` with more than one delivered order (`customer_id` is per order in Olist, so it cannot be used to identify people).

See [docs/data_model.md](docs/data_model.md) for table grains and relationships.

## Installation

```bash
git clone <your-repo-url> && cd olist-pipeline
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"            # requires Java 17+ for Spark
```

**Get the data** (either option):
```bash
# A) Real dataset (needs a Kaggle API token in ~/.kaggle/kaggle.json)
python -c "from pathlib import Path; from olist_pipeline.extract import download_olist; download_olist(Path('data/raw'))"
# B) Synthetic dataset with the same schema, for a quick dry run only
make sample
```

## Run

```bash
make test                          # 32 tests
python -m olist_pipeline.run --stage all          # bronze + silver + gold (Delta tables under data/)
make db-up && make load            # publish to PostgreSQL (schema "analytics")
psql postgresql://olist:olist@localhost:5432/olist -f sql/analytics.sql
```

## ETL workflow

1. **Extract**: `list_source_files` validates all 9 files exist; `file_checksum` fingerprints them; `read_raw_csv` reads everything as strings (multi-line review comments handled).
2. **Bronze**: write raw + lineage columns; append a row per table to `_ingestion_log`.
3. **Silver**: clean each table, quarantine failures, deduplicate deterministically, build the two enriched tables.
4. **Gold**: build marts, assert grains, write Delta.
5. **Load**: Gold + enriched Silver → PostgreSQL via SQLAlchemy.

### Databricks

1. Create a Git folder from this repo; upload the CSVs to a Unity Catalog Volume.
2. Run `notebooks/00_setup_and_config.py`, then `01_bronze` → `02_silver` → `03_gold`.
3. Or create a Workflow from `databricks/workflow_job.json` (replace `<your-user>`): three dependent notebook tasks with a paused daily schedule.

## Data quality and testing

- **Row-level** rules (e.g. `price_non_negative`, `status_valid`, `score_in_1_5`) route rows to `silver/_quarantine/<table>` with a `_failed_rules` column.
- **Dataset-level** assertions (`assert_unique`, `assert_not_null`, `assert_non_empty`) fail the run instead of publishing wrong numbers.
- **Tests**: per-function unit tests with hand-computed fixtures, plus an end-to-end test that reconciles Gold revenue, order count and AOV against an independent Pandas calculation on the raw CSVs, plus a test that executes every query in `sql/analytics.sql`.

## Sample SQL (full set of 10 in `sql/analytics.sql`)

```sql
-- Month-over-month revenue growth
SELECT purchase_month, revenue,
       ROUND((100.0 * (revenue - LAG(revenue) OVER (ORDER BY purchase_month))
              / NULLIF(LAG(revenue) OVER (ORDER BY purchase_month), 0))::numeric, 2) AS mom_growth_pct
FROM analytics.gold_monthly_sales ORDER BY purchase_month;

-- Top 3 products per category
WITH ranked AS (
  SELECT product_category, product_id, revenue,
         ROW_NUMBER() OVER (PARTITION BY product_category ORDER BY revenue DESC, product_id) AS rn
  FROM analytics.gold_top_products)
SELECT * FROM ranked WHERE rn <= 3;
```

Covers joins, CTEs, window functions (LAG, ROW_NUMBER, DENSE_RANK, NTILE, running totals and frames),
aggregations, subqueries and cohort retention.

## Screenshots

> Add after running on the real dataset: `docs/databricks_workflow.png`, `docs/gold_monthly_sales.png`, `docs/postgres_query.png`.

## Business insights

> **Fill this in from the real dataset.** Run `sql/analytics.sql`, then write 4-5 findings, each with a number
> and a so-what (e.g. revenue concentration by state, repeat-customer share, late-delivery impact on review score).
> Numbers from the synthetic generator are random and must never appear here.

## Known limitations

- Full-refresh loads only; no incremental/CDC (a sensible next step: `MERGE` into Silver by key).
- Delta is the default format; the local test suite uses Parquet so it runs without downloading Delta jars.
- Revenue is item-price based; payment-value reconciliation (`orders_enriched.total_payment_value`) is available but not a Gold metric.
