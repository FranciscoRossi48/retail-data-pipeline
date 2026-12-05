# Retail Data Pipeline

Batch ETL pipeline built with **PySpark** that ingests retail data (products, customers, orders)
and loads a dimensional model following the **Bronze → Silver → Gold** (medallion) pattern.

## Prerequisites

- Python 3.9+
- Java 17 (required by Spark; e.g. [Eclipse Temurin](https://adoptium.net/temurin/releases/?version=17))

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## How to run

_To be completed._

## Repository structure

```
data/landing/   Source CSV files, as received
data/lake/      Bronze / Silver / Gold layers (generated, not versioned)
analysis/       Ad-hoc data analysis scripts
pipeline/       ETL code
queries/        Analytic queries
tests/          Unit tests
docs/           Documentation (data analysis, data model, data quality, production)
```

## Use of AI tools

_To be completed._
