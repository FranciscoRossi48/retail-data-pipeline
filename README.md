# Retail Data Pipeline

Batch ETL pipeline built with **PySpark** that ingests retail data (products, customers, orders)
and loads a dimensional model following the **Bronze → Silver → Gold** (medallion) pattern.
The Gold layer is a Kimball star schema, queried with Spark SQL to answer four business questions.

| Layer | Content | Tables |
|---|---|---|
| **Bronze** | Raw CSV data, every column as string, plus audit columns (`_source_file`, `_ingested_at`) | `customers`, `products`, `orders` |
| **Silver** | Typed and cleaned data, same shape as the source (trimmed, deduplicated, invalid values handled) | `customers`, `products`, `orders` |
| **Gold** | Star schema: one row per invoice line, conformed dimensions and a daily price snapshot | `dim_customer`, `dim_product`, `dim_date`, `fact_sales`, `fact_product_price_snapshot` |

All layers are stored as Parquet under `data/lake/`.

## Documentation

| Document | Content |
|---|---|
| [`docs/data_analysis.md`](docs/data_analysis.md) | Profiling of the source files: findings, issues and how each one is handled |
| [`docs/data_model.md`](docs/data_model.md) | Gold model (Mermaid diagram), grain, keys, design decisions and data quality checks |
| [`docs/analytics_results.md`](docs/analytics_results.md) | Results of the four analytic queries and their interpretation |
| [`docs/production.md`](docs/production.md) | How it would run in production: incremental loads, Iceberg, Airflow, monitoring, CI/CD |

## Prerequisites

- Python 3.9+
- Java 17 (required by Spark; e.g. [Eclipse Temurin](https://adoptium.net/temurin/releases/?version=17))

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

The source files are versioned in `data/landing/`, so no download is needed.

## How to run

All commands are run from the repository root, with the virtual environment active.

### 1. Pipeline

```bash
python -m pipeline.run                              # price snapshot dated today
python -m pipeline.run --snapshot-date 2026-12-07   # snapshot for a given day (re-run / backfill)
```

Runs Bronze → Silver → Gold → data quality checks, printing row counts and timings per step
(about 20 seconds on a laptop). It exits with code `0` on success and `1` if any step fails,
including a data quality check of severity ERROR, so an orchestrator can detect the failure.

Every run is idempotent: layers are overwritten, and the price snapshot overwrites only the
partition of its own date. Each layer can also be run on its own, in order:

```bash
python -m pipeline.bronze
python -m pipeline.silver
python -m pipeline.gold
python -m pipeline.quality
```

### 2. Analytic queries

```bash
python -m pipeline.analytics
```

Registers the Gold tables as Spark SQL views and runs every query in `queries/`, printing the results.
Requires the pipeline to have run first.

| Query | Question |
|---|---|
| [`01_top10_countries_by_customers.sql`](queries/01_top10_countries_by_customers.sql) | Top 10 countries with the most customers |
| [`02_revenue_by_country.sql`](queries/02_revenue_by_country.sql) | Revenue distribution by country |
| [`03_unit_price_vs_sales_volume.sql`](queries/03_unit_price_vs_sales_volume.sql) | Relationship between unit price and sales volume |
| [`04_top3_price_drop_last_month.sql`](queries/04_top3_price_drop_last_month.sql) | Top 3 products with the largest price drop in the last month |

### 3. Tests

```bash
pytest
```

Unit tests for each layer, the data quality checks and the analytic queries. They build small
DataFrames in memory with the edge cases found in the analysis, so they do not need the pipeline
to have run.

### 4. Data analysis scripts

```bash
python analysis/01_profile_customers.py
```

Ad-hoc profiling scripts used to explore the source files (`01` to `04`). Their findings are
recorded in [`docs/data_analysis.md`](docs/data_analysis.md).

### Data location

By default the data lives in `data/` inside the repository. Set `RETAIL_DATA_DIR` to read and
write somewhere else (expects a `landing/` folder inside it):

```bash
RETAIL_DATA_DIR=/path/to/data python -m pipeline.run
```

## Repository structure

```
data/landing/   Source CSV files, as received
data/lake/      Bronze / Silver / Gold layers (generated, not versioned)
analysis/       Ad-hoc data analysis scripts
pipeline/       ETL code: one module per layer, data quality, runner and analytics
queries/        Analytic queries in Spark SQL
tests/          Unit tests (pytest)
docs/           Documentation
```

## Use of AI tools

The exercise allows AI tools if their use is indicated. I used **Claude (Anthropic)** as an
assistant throughout the exercise, and every file where it was used says so:

- **Code** (`pipeline/`, `tests/`, `analysis/`, `queries/`): a comment at the top of each file,
  `AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.`
- **Documentation** (`docs/`, this README): a note at the end of each document.

How it was used: to draft code and documentation, and to discuss design alternatives.
The decisions are mine, and I reviewed, ran and validated every piece: each figure in the
documentation comes from running the analysis scripts or the pipeline on the real data,
and every rule is covered by the unit tests.

---

*AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.*
