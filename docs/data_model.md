# Data Model

Target model of the Gold layer, and the decisions and assumptions behind it.
The issues referenced as *#n* are listed in [`data_analysis.md`](data_analysis.md#6-issues-and-open-questions).

## 1. Approach

Kimball dimensional modelling (star schema), designed in four steps:

1. **Business process:** sales.
2. **Grain:** one row per invoice line (one product in one invoice), cancellations included as negative lines.
   This is the atomic grain of the source: any other level (invoice, day, country, month) can be aggregated from it,
   while an aggregated grain could never be broken down again.
3. **Dimensions:** customer, product, date.
4. **Facts:** quantity, unit price, revenue.

A second fact table, a **periodic snapshot of product prices**, stores the price history needed for the price-drop
analysis (see [section 4](#4-price-rule-1-2-3)).

## 2. Diagram

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_SALES : "customer_id"
    DIM_PRODUCT  ||--o{ FACT_SALES : "stock_code"
    DIM_DATE     ||--o{ FACT_SALES : "date_key"
    DIM_PRODUCT  ||--o{ FACT_PRODUCT_PRICE_SNAPSHOT : "stock_code"

    FACT_SALES {
        string    invoice_no      "degenerate dimension"
        string    stock_code      FK
        int       customer_id     FK "-1 = Unknown"
        int       date_key        FK "yyyyMMdd"
        timestamp invoice_ts
        int       quantity        "negative for cancellations"
        decimal   unit_price      "decimal(12,2)"
        decimal   revenue         "quantity x unit_price"
        boolean   is_cancellation
    }
    DIM_CUSTOMER {
        int     customer_id PK
        string  country
        boolean has_multiple_countries
    }
    DIM_PRODUCT {
        string  stock_code PK "upper-cased"
        string  description
        decimal unit_price "decimal(12,2)"
        boolean is_product "false for postage, fees, vouchers..."
    }
    DIM_DATE {
        int    date_key PK "yyyyMMdd"
        date   date
        int    year
        int    month
        string year_month "yyyy-MM"
        int    day_of_week "ISO: 1 = Monday"
    }
    FACT_PRODUCT_PRICE_SNAPSHOT {
        string  stock_code    FK
        date    snapshot_date "date of the daily load"
        decimal unit_price    "decimal(12,2)"
    }
```

## 3. Tables

| Table | Grain | Rows (approx.) | Load |
|---|---|---|---|
| `fact_sales` | One invoice line | 535,141 | Hourly, append new orders |
| `fact_product_price_snapshot` | One product per daily load | ~4k per day | Daily, append |
| `dim_customer` | One customer (+ Unknown member) | 4,373 | Daily, overwrite |
| `dim_product` | One product | 3,958 | Daily, overwrite |
| `dim_date` | One calendar day | 374 | Generated from the order date range |

**Design choices**

- **Star, not snowflake.** Country is an attribute of `dim_customer` rather than a separate dimension: one join less
  for every query, at the negligible cost of repeating a short string.
- **Natural keys instead of surrogate keys.** Surrogate keys mainly serve to version history (SCD type 2).
  The sources carry no effective dates, so there is no history to keep in the dimensions; the business keys are
  stable, readable and enough. If dimension changes had to be tracked, the dimensions would move to SCD2 with
  surrogate keys.
- **Unknown customer member** (`customer_id = -1`, `country = 'Unknown'`) instead of a null foreign key, so that an
  inner join with `dim_customer` cannot silently drop the 25% of sales without customer.
- **`dim_date`** although the fact holds the timestamp: it is standard, makes month/year analysis trivial and is tiny.
- **`invoice_no` as degenerate dimension:** an identifier with no attributes of its own, kept in the fact.
- **Money as `decimal(12,2)`**, never floating point, to avoid binary rounding errors.

## 4. Price rule (#1, #2, #3)

### One price per product (used for revenue)

`orders` has no price and `products` has several undated rows per code. Each product row is ranked by how
trustworthy its description is, and the best row per code is kept:

| Tier | Condition | Codes whose best row is in this tier (codes upper-cased) |
|---|---|---|
| 1 | Upper-case description containing at least one letter | 3,796 (95.9%) |
| 2 | Any other non-empty description | 52 (1.3%) |
| 3 | Null description (`description` set to `Unknown`) | 110 (2.8%) |

- Ties within a tier are broken by the **highest price**. The choice is arbitrary but deterministic, and description and
  price always come from the same source row.
- Every code gets exactly one price, so every sale gets a revenue.
- Rejected alternatives: average of all rows (mixes in adjustment rows and produces a price that never existed);
  first row in the file (Spark does not guarantee read order); min/max over all rows (includes adjustment rows).
- **Limitation:** the current price is applied to past sales; without effective dates there is no alternative.

`is_product` is `false` for an explicit list of service codes: `POST`, `DOT`, `C2`, `M`, `D`, `B`, `S`,
`BANK CHARGES`, `AMAZONFEE`, `CRUK` and the `gift_0001_*` vouchers. A pattern such as "does not start with five digits"
would wrongly flag real products (`DCGS0070 CAMOUFLAGE DOG COLLAR`, `PADS`). Non-products stay in the model (they are
part of total revenue) and are excluded from product analytics. New non-standard codes are caught by a data quality
rule.

### Price history (used for the price-drop analysis)

The price history cannot be derived from the current data. Since `products` is delivered **daily**, every load appends
the prices of the day to `fact_product_price_snapshot` with the load date. This is a Kimball *periodic snapshot*: an
append-only table, much simpler than an SCD2 merge, and small (~1.5M rows per year).

"Last month" is defined as the **last 30 days up to the most recent snapshot**, so the analysis works as soon as two
snapshots exist. **With the single file provided there is only one snapshot and the query returns no rows**; its logic
is verified by a unit test with two synthetic snapshots.

## 5. Cleansing rules and assumptions

The Bronze layer keeps the data exactly as received, so every rule below is applied in Silver and can be changed and
re-run without data loss.

| # | Rule | Rationale / impact |
|---|---|---|
| 4 | Exact duplicate order lines are removed | Identical down to the minute: most likely load errors. 5,429 lines (1%) |
| 5 | Cancellations (`C`) stay in `fact_sales` with negative quantity and `is_cancellation = true` | Revenue is **net** of cancellations; excluding them would overstate it |
| 5 | Negative lines without `C` (1,336) and `A` invoices (3) are excluded from `fact_sales` | Inventory and bad-debt adjustments, not sales. Kept in Silver with a `line_type` |
| 6 | Order lines without customer are assigned to the Unknown member | Visible as `Unknown` in country analyses |
| 7 | Customers with two countries keep one row: first country alphabetically, `has_multiple_countries = true` | One row per customer is required, otherwise joins duplicate revenue. 8 customers, 926 lines (0.17%) |
| 7 | Customer rows with null ID are dropped | Cannot be linked to any order (9 rows) |
| 8 | Unparseable dates are recovered from the other lines of the same invoice | An invoice is a single event. Rows that cannot be recovered are excluded and reported |
| 9 | `StockCode` is trimmed and upper-cased in both orders and products; all text columns are trimmed | Without it, 105 order codes have no matching product |
| 10 | December 2011 is partial | No analysis depends on it; documented only |
| 11 | Country values are kept as received (`EIRE`, `RSA`, `Unspecified`, `European Community`) | Normalisation is not required and does not change the rankings; possible improvement: ISO-3166 mapping |

## 6. Data quality checks

Implemented in [`pipeline/quality.py`](../pipeline/quality.py) and run after the Gold layer as the last pipeline step.
Each check returns the offending rows, so a failure can be inspected directly.

- **ERROR**: the model itself is wrong; the run fails (non-zero exit code), so the scheduler raises an alert.
- **WARN**: the data needs attention but the model is still usable; the run continues and the rows are reported.

| Severity | Check | Why |
|---|---|---|
| ERROR | Duplicated key in `dim_customer`, `dim_product`, `dim_date` | A duplicated dimension row multiplies revenue in every join |
| ERROR | `fact_sales.date_key` missing in `dim_date` | `dim_date` is generated from the same data: a gap means a bug |
| WARN | `fact_sales.stock_code` missing in `dim_product` | Late-arriving product (orders arrive hourly, products daily): the line is kept with no price until the next product load |
| WARN | `fact_sales.customer_id` missing in `dim_customer` | Late-arriving customer |
| WARN | Order lines with an unrecoverable date | Excluded from `fact_sales` (#8) |
| WARN | Values that cannot be cast (`Quantity`, `CustomerID`, `UnitPrice`) | `cast()` returns null instead of failing: without this check the value would be lost silently |
| WARN | Non-standard `StockCode` not yet classified | May be a new service code that should be added to the `is_product = false` list |

Current result: all checks pass.

**Proposed for production** (they need the history of previous runs, so they are not implemented here):

- **Volume**: rows loaded per hour within a band around the same hour of previous weeks (detects missing or duplicated files).
- **Freshness**: alert if no new `orders` file has arrived within the expected interval.
- **Distribution**: share of sales without customer, share of cancellations and price range compared with history.
- **Write-audit-publish**: run the ERROR checks *before* the new data becomes visible to consumers (e.g. on an
  Iceberg branch that is published only when the checks pass), instead of after writing as done here.

---

*AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.*
