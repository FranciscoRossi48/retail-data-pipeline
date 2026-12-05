# Production and Deployment

How this pipeline would run in production, and what would change from the version in this repository.
The local version reloads every layer in full; that is fine for one year of data (~540k order lines,
~20 seconds), but in production the sources arrive continuously: **orders every hour, products and
customers every day**.

## 1. What stays the same

The design was chosen so that the move to production changes the *wiring*, not the logic:

- **Pure transformations.** Every rule is a function DataFrame → DataFrame (`clean_orders`, `build_fact_sales`...),
  separated from reading and writing. The same functions run on a laptop or on a cluster, and the unit tests stay valid.
- **No hard-coded master.** `get_spark()` does not set `master`, so the same code runs locally or with
  `spark-submit --master yarn` (or Kubernetes) on a cluster.
- **Idempotent steps.** Each run overwrites what it produces (the price snapshot only its own date partition),
  so a failed or repeated run can simply be re-run. This is what makes retries and backfills safe.
- **Fail fast with exit codes.** A failed step or an ERROR data quality check ends the process with code `1`,
  which any scheduler understands.

## 2. Target architecture

```mermaid
flowchart LR
    SRC[Source files<br/>orders hourly<br/>products, customers daily] --> LND[Landing<br/>object storage / HDFS]
    LND --> B[Bronze<br/>Iceberg, append]
    B --> S[Silver<br/>Iceberg, merge]
    S --> G[Gold<br/>Iceberg star schema]
    G --> Q{Quality<br/>checks}
    Q -- pass --> P[Published to consumers<br/>Spark SQL / Impala / BI]
    Q -- fail --> A[Alert, data not published]
    AF[Airflow] -. schedules .-> B & S & G & Q
```

| Component | Local version | Production |
|---|---|---|
| Storage format | Parquet files | **Apache Iceberg** tables |
| Compute | Spark `local[*]` | Spark on YARN / Kubernetes, `spark-submit` |
| Scheduling | `python -m pipeline.run` by hand | **Airflow** DAGs |
| Paths | `data/` or `RETAIL_DATA_DIR` | Catalog tables per environment (`dev`, `test`, `prod`) |
| Output | `print()` | Structured logging + a run metrics table |

**Why Iceberg and not plain Parquet:** plain Parquet has no transactions. With hourly loads, a reader
could see a half-written table, and `MERGE` (update or insert) is not possible. Iceberg adds ACID
commits, `MERGE INTO`, partition overwrite, schema evolution, time travel (read the table as it was
before a bad load) and branches for write-audit-publish (section 6). It is open and supported by Spark,
Impala, Hive and Trino. Delta Lake would be an equivalent choice on Databricks.

## 3. From full reload to incremental loads

Each run processes only the new data, identified by the **logical date of the run** that Airflow passes in
(`{{ ds }}` for daily runs, `{{ data_interval_start }}` for hourly ones), never by `today()`.
This is the same idea as `--snapshot-date` today.

| Table | Local version | Production |
|---|---|---|
| Bronze | Overwrite | **Append** the new file, partitioned by ingestion date. Bronze is never modified: it is the raw history, so Silver and Gold can always be rebuilt from it |
| Silver `orders` | Overwrite | Process the new file only, then **overwrite the affected `invoice_date` partitions** |
| Silver `customers`, `products` | Overwrite | Daily: `MERGE` by natural key |
| `dim_customer`, `dim_product` | Overwrite | Daily: `MERGE` by natural key (SCD type 1, see section 5) |
| `dim_date` | Generated from the data | Generated once for a fixed range (e.g. 2010–2035) |
| `fact_sales` | Overwrite | **Overwrite the `invoice_date` partitions** touched by the new orders |
| `fact_product_price_snapshot` | Partition of the day | Same, already incremental: one partition per day |

**Why overwrite partitions instead of appending to the fact table:** an append is not idempotent: if the
same hourly file is loaded twice, every line is duplicated. Rebuilding the whole partition of each
affected day from Silver gives the same result however many times it runs, and the deduplication rule
(#4 in the data analysis) keeps working because duplicated lines share the same invoice date and
therefore fall in the same partition.

**Partitioning:** `fact_sales` by invoice date (day or month, depending on volume). Queries filtered by
date read only the needed partitions (*partition pruning*), as query 4 already does with `snapshot_date`.

## 4. Orchestration with Airflow

Two DAGs, one per source frequency:

- **`retail_daily`** (e.g. 02:00): products and customers → Bronze → Silver → dimensions → price snapshot
  of the day → quality checks.
- **`retail_hourly`**: orders → Bronze → Silver → `fact_sales` partitions → quality checks.

```python
# Sketch of the hourly DAG: each task calls spark-submit on one step, with the run's logical date.
with DAG("retail_hourly", schedule="@hourly", start_date=datetime(2026, 12, 1), catchup=True,
         default_args={"retries": 2, "retry_delay": timedelta(minutes=5)}):
    bronze  = SparkSubmitOperator(task_id="bronze_orders", application="pipeline/bronze.py",
                                  application_args=["--source", "orders", "--hour", "{{ data_interval_start }}"])
    silver  = SparkSubmitOperator(task_id="silver_orders", ...)
    fact    = SparkSubmitOperator(task_id="gold_fact_sales", ...)
    quality = SparkSubmitOperator(task_id="quality_checks", ...)
    bronze >> silver >> fact >> quality
```

- **Retries** are safe because every step is idempotent.
- **Backfill**: re-running a past interval (`airflow dags backfill`, or clearing the task) rebuilds exactly
  that interval, thanks to the logical date and the partition overwrite.
- **Sensors** wait for the source file to land before starting; if it does not arrive in time, that is
  a freshness alert (section 7).

## 5. Late-arriving data and dimension changes

- **Late-arriving products and customers.** Orders arrive hourly but their dimensions daily, so an order
  can reference a product or customer that is not loaded yet. The fact line is **kept** (left join), with
  its natural key, and reported by the WARN checks. Because the fact uses natural keys, no key needs to be
  re-mapped later: once the dimension row arrives, the join works. The daily DAG then rebuilds the
  `fact_sales` partitions that have lines without price, so their revenue is filled in.
- **Price at the time of the sale.** Today `fact_sales` uses the product's current price, because the
  source has no price history. Once `fact_product_price_snapshot` has accumulated days, revenue should use the
  price valid on the invoice date (join on `stock_code` and date), so a price change does not rewrite the
  revenue of past sales.
- **Customer country changes (SCD).** `dim_customer` is type 1 (one current country). If the business
  needs revenue by the country the customer had *at the time of the sale*, it would move to **SCD type 2**:
  a row per version with `valid_from` / `valid_to`, and a surrogate key in the fact table.

## 6. Data quality in production: write-audit-publish

Here the checks run after the data is written. In production they should run **before consumers can see it**:

1. **Write** the new data to an Iceberg branch (or a staging table), not to the published table.
2. **Audit**: run the checks on that branch. An ERROR stops the run, and consumers keep reading the last good data.
3. **Publish**: fast-forward the main branch, an atomic metadata operation.

The checks that need run history (volume, freshness, distribution) are described in
[`data_model.md`](data_model.md#6-data-quality-checks).

## 7. Monitoring and operations

- **Run metrics table**: per run and table, rows read, written and rejected, WARN counts and duration.
  It feeds the volume checks and a dashboard, and makes it easy to see when something started to drift.
- **Alerts**: Airflow notifies on failed tasks (non-zero exit code) and on missed SLAs (a source file that did
  not arrive). WARN results are reported daily, not paged.
- **Logging**: replace `print()` with the `logging` module (structured, with run date and step), so logs
  can be searched centrally. The Spark History Server keeps the execution details of each job.
- **Small files**: hourly loads write many small files, which slow down reads. A scheduled Iceberg
  maintenance job compacts them (`rewrite_data_files`) and expires old snapshots.
- **Recovery**: since Bronze keeps every raw file, any Silver or Gold partition can be rebuilt by
  re-running the pipeline for that interval. Iceberg time travel allows reading the previous version of a table.

## 8. Scaling

The data is small today, but the code already uses the patterns that scale:

- **Joins with dimensions are broadcast joins.** The dimensions are small (thousands of rows), so Spark
  sends them to every executor instead of shuffling the large fact table. Spark does it automatically below
  10 MB (`explain()` on `build_fact_sales` shows a `BroadcastHashJoin`); a `F.broadcast()` hint would keep it
  if a dimension grew past that limit.
- **Adaptive Query Execution** (enabled by default in Spark 3.5) adjusts the number of shuffle partitions
  and handles skewed joins at runtime. Skew matters here: the United Kingdom has 90% of the customers.
- **Incremental processing** (section 3) keeps the cost of each run proportional to the new data, not to
  the whole history. The windows in Silver (`partitionBy("invoice_no")`) only see the invoices of the batch.
- **No `collect()` or Python UDFs** in the pipeline: all the work stays inside the Spark engine.
- **Cluster sizing**: dynamic allocation of executors, so hourly runs use few resources and backfills scale up.

## 9. Environments and CI/CD

- **Environments**: `dev`, `test` and `prod` run the same code with different configuration (catalog,
  paths, cluster size), passed by environment variables, as `RETAIL_DATA_DIR` does today. No code changes
  between environments, and no credentials in the code: they come from a secret manager.
- **Continuous integration** (e.g. GitHub Actions) on every pull request: linting (`ruff`) and `pytest`
  with Java 17. A pull request is merged only if the tests pass and someone reviews it.
- **Delivery**: on merge to `main`, build the package (a wheel with `pipeline/`) and deploy it with the
  DAGs to `test`, where the pipeline runs on a copy of production data. A tagged release is promoted to `prod`.
- **Schema changes**: Iceberg supports adding columns without rewriting data; breaking changes go through
  a new table version and a migration, deployed like any other code change.

## 10. Code changes needed

| Area | Change |
|---|---|
| Configuration | Table names, catalog and Spark settings from per-environment config instead of local paths |
| Entry points | Each layer accepts the interval to process (`--date`, `--hour`) as `run.py` does with `--snapshot-date` |
| Writes | Iceberg `MERGE INTO` / partition overwrite instead of `mode("overwrite")` on Parquet |
| Quality | Write-audit-publish, and results stored in the metrics table |
| Logging | `logging` instead of `print()` |
| Packaging | Build as a wheel; add `ruff` and a CI workflow |

---

*AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.*
