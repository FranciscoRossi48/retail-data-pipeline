# Data Analysis

Profiling of the three source files before designing the model and the ETL.
All checks are reproducible with the scripts in [`analysis/`](../analysis):

| Script | Scope |
|---|---|
| `01_profile_customers.py` | customers.csv |
| `02_profile_products.py` | products.csv |
| `03_profile_orders.py` | orders.csv |
| `04_cross_table_checks.py` | Relationships between the three files |

All files were read with every column as string, so that type conversion could not hide problems.

## 1. Source overview

| Source | Rows | Columns | Ingestion |
|---|---|---|---|
| customers | 4,389 | CustomerID, Country | Daily |
| products | 5,635 | StockCode, Description, UnitPrice | Daily |
| orders | 541,909 | InvoiceNo, StockCode, Quantity, InvoiceDate, CustomerID | Hourly |

- All files are UTF-8 with a BOM (`﻿`). Spark 3.5 strips it from the header; other tools may not.
- The data matches the public *UCI Online Retail* dataset (UK online retailer, Dec-2010 to Dec-2011) split into three tables.
  `orders` lost the `UnitPrice` and `Country` columns of the original; they now live in `products` and `customers`.

## 2. Customers

| Check | Result |
|---|---|
| Distinct CustomerID | 4,373 (incl. null) |
| Null CustomerID | **9 rows**, each with a different country; they cannot be linked to any order |
| CustomerID with more than one country | **8 customers**, exactly 2 countries each (e.g. 12370: Austria / Cyprus) |
| Exact duplicate rows | 0 |
| CustomerID format | Always 5 digits |
| Countries | 38; United Kingdom = 90% of customers |
| Non-country values | `Unspecified` (5), `European Community` (1); `EIRE` = Ireland, `RSA` = South Africa |

## 3. Products

| Check | Result |
|---|---|
| Distinct StockCode | 3,965 for 5,635 rows: **1,315 codes have 2 to 8 rows** |
| StockCode case | 7 codes appear in two letter cases (`72803B` / `72803b`): **3,958 distinct codes once upper-cased**; the lower-case variant carries the catalogue description |
| Codes with more than one distinct price | 1,314 |
| Null Description | 960 |
| Lower/mixed-case Description | 577 (`check`, `damaged`, `found`, `wrongly coded 23343`, `ebay`, `?` ...) |
| Description with leading/trailing spaces | 758 |
| UnitPrice | Always numeric, range **0 to 5**, 10 rows equal to 0 |
| Non-product codes | `POST`, `DOT`, `C2` (postage/carriage), `M` (manual), `D` (discount), `B` (bad debt), `S` (samples), `BANK CHARGES`, `AMAZONFEE`, `CRUK` (commission), `PADS`, `DCGS*`, `gift_0001_*` (vouchers) |

**Prices look synthetic.** In buckets of 0.5 the distribution is flat between 0 and 5 (~550 rows per bucket),
which real retail prices never are, and the same product appears with unrelated prices
(e.g. `REGENCY CAKESTAND 3 TIER` at 0.81 and 3.57). Revenue figures are therefore not realistic in absolute terms;
the focus is on computing them correctly.

**One product, several rows, no date.** A code typically has one row with a proper upper-case description
plus *inventory adjustment* rows (null description or manual notes such as `damaged`, `found`, `check`):

| "Proper" rows (non-null, upper-case description) per code | Codes |
|---|---|
| 0 | 169 |
| 1 | 3,521 |
| more than 1 | 275 (name variants such as `WRAP, CAROUSEL` / `WRAP CAROUSEL`, or `?`) |

The upper-case rule is a useful heuristic but not exact: `?` passes it, and a few real products contain lower-case
letters (`ESSENTIAL BALM 3.5g TIN IN ENVELOPE`).
Since the file has **no effective date**, it is not possible to tell which price was valid when.

## 4. Orders

| Check | Result |
|---|---|
| Null CustomerID | **135,080 lines (24.9%)** |
| Exact duplicate rows | **5,429** |
| InvoiceNo | 6 digits; **9,288 lines prefixed `C`** (cancellations); 3 lines prefixed `A` (bad-debt adjustments, StockCode `B`) |
| Quantity | Always an integer; min -80,995, max 80,995, median 3 |
| Cancellations | All `C` lines have negative quantity |
| Negative quantity without `C` | 1,336 lines, **all without customer**: inventory adjustments, not sales |
| InvoiceDate | Format `M/d/yyyy H:mm`, from 2010-12-01 08:26 to **2011-12-09 12:50** (December 2011 is partial) |
| Unparseable dates | **2**: `15/5/2011 14:48` and `1/11/2011 12:90` |
| Invoices with more than one date | 45 (lines registered in consecutive minutes) |
| Invoices with more than one customer | 0 |
| StockCode case | 4,070 distinct codes, 3,958 once upper-cased (`85123a` vs `85123A`) |

- The two invalid dates belong to invoices whose other lines carry a valid date
  (`540239`: 39 lines at `1/5/2011 14:48`; `540798`: 76 lines at `1/11/2011 12:11`), so they can be recovered.
- Large purchases are cancelled shortly after (e.g. invoice `581483`, 80,995 units, cancelled by `C581484` 12 minutes later).
  Ignoring cancellations would inflate revenue.
- Volume grows strongly in Q4 2011 (November: 84,711 lines, about twice the monthly average): seasonality.

## 5. Relationships between sources

| Check | Result |
|---|---|
| Order StockCodes missing in products (as is) | 105 |
| Order StockCodes missing in products (both sides upper-cased) | **0** |
| Order CustomerIDs missing in customers | 0 |
| Products never ordered / customers who never ordered | 0 / 0 |
| Customers with two countries | All 8 have orders (2 to 18 invoices each) |

Referential integrity is complete once StockCode is normalized to upper case, and both master files appear to be
derived from the orders. Because `orders` has no country, the country of each purchase of the 8 two-country customers
cannot be determined, and the 133,358 regular sale lines without customer cannot be assigned to any country.

## 6. Issues and open questions

| # | Issue | Impact |
|---|---|---|
| 1 | Several undated prices per product | Revenue and "price drop in the last month" need a pricing rule |
| 2 | Adjustment rows in products (null / manual descriptions) | Must not be treated as products |
| 3 | Non-product StockCodes (postage, fees, discounts, vouchers) | Distort product analytics |
| 4 | 5,429 exact duplicate order lines | Could be load errors or genuine repeated lines (no line number to tell) |
| 5 | Cancellations and negative adjustments | Treatment in revenue and sales volume |
| 6 | 24.9% of order lines without customer | Cannot be assigned to a country |
| 7 | 8 customers with two countries | Country of each purchase unknown |
| 8 | 2 unparseable dates | Recoverable from the same invoice |
| 9 | StockCode case differences | Joins fail unless normalized |
| 10 | December 2011 is partial | Definition of "last month" |
| 11 | `Unspecified` / `European Community` are not countries | Country rankings |

The decisions taken for each issue, and the assumptions behind them, are documented in
[`data_model.md`](data_model.md).

---

*AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.*
