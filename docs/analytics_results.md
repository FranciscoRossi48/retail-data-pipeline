# Analytics Results

Results of the four analytic queries in [`queries/`](../queries), run with `python -m pipeline.analytics`
on the Gold layer. Every query is a single Spark SQL `SELECT` over the star schema described in
[`data_model.md`](data_model.md).

## 1. Top 10 countries with the most customers

[`01_top10_countries_by_customers.sql`](../queries/01_top10_countries_by_customers.sql)

| Country | Customers |
|---|---|
| United Kingdom | 3,950 |
| Germany | 95 |
| France | 87 |
| Spain | 29 |
| Belgium | 24 |
| Portugal | 19 |
| Switzerland | 19 |
| Italy | 15 |
| Finland | 12 |
| Austria | 11 |

- Counted from `dim_customer` (one row per customer); the Unknown member is excluded.
- The 8 customers registered in two countries count once, in their resolved country (rule #7). Counting them in
  both countries gives the same ten countries, with small changes (Spain 31, Belgium 25, Switzerland 21).
- No tie at position 10 (Norway, 11th, has 10 customers).

## 2. Revenue distribution by country

[`02_revenue_by_country.sql`](../queries/02_revenue_by_country.sql) — top 12 of 38 rows (37 countries + Unknown).

| Country | Net revenue | Share | Customers | Invoices |
|---|---|---|---|---|
| United Kingdom | 10,178,319.55 | 74.09% | 3,950 | 19,857 |
| Unknown (no customer) | 1,220,759.75 | 8.89% | – | 2,371 |
| Netherlands | 523,808.96 | 3.81% | 9 | 101 |
| EIRE | 343,065.25 | 2.50% | 3 | 319 |
| Germany | 309,103.15 | 2.25% | 95 | 603 |
| France | 281,654.35 | 2.05% | 87 | 458 |
| Australia | 220,522.50 | 1.61% | 9 | 72 |
| Sweden | 99,787.83 | 0.73% | 8 | 46 |
| Switzerland | 72,319.70 | 0.53% | 19 | 61 |
| Japan | 72,178.72 | 0.53% | 8 | 28 |
| Spain | 68,300.24 | 0.50% | 29 | 100 |
| Belgium | 59,446.12 | 0.43% | 24 | 119 |

- **Total net revenue: 13,738,689.06** (sales minus cancellations), equal to `SUM(revenue)` of `fact_sales`.
- Revenue is highly concentrated: the UK alone is 74%, and the top 10 countries (excluding Unknown) 88.6%.
- A few countries have very few but large customers (Netherlands: 9 customers, 3.8% of revenue; EIRE: 3 customers),
  typical of wholesale buyers.
- 8.9% of revenue has no customer and therefore no country. It is shown as its own row rather than dropped, so that
  the shares add up to the total.
- **Caveat:** revenue uses one current price per product (see the price rule in `data_model.md`), so the amounts
  depend on that assumption.

## 3. Average unit price vs. sales volume

[`03_unit_price_vs_sales_volume.sql`](../queries/03_unit_price_vs_sales_volume.sql) — 3,943 products (services excluded,
products never sold included with 0 units).

| Price band | Products | Avg unit price | Units sold | Avg units per product |
|---|---|---|---|---|
| 0.00 – 0.49 | 382 | 0.24 | 548,940 | 1,437 |
| 0.50 – 0.99 | 380 | 0.74 | 494,344 | 1,301 |
| 1.00 – 1.49 | 355 | 1.25 | 452,508 | 1,275 |
| 1.50 – 1.99 | 383 | 1.74 | 473,078 | 1,235 |
| 2.00 – 2.49 | 387 | 2.25 | 611,452 | 1,580 |
| 2.50 – 2.99 | 406 | 2.74 | 592,571 | 1,460 |
| 3.00 – 3.49 | 385 | 3.24 | 433,782 | 1,127 |
| 3.50 – 3.99 | 421 | 3.74 | 592,884 | 1,408 |
| 4.00 – 4.49 | 452 | 4.24 | 638,023 | 1,412 |
| 4.50 – 5.00 | 392 | 4.76 | 521,980 | 1,332 |

- **Pearson correlation between unit price and units sold: 0.002, i.e. no relationship.** Volume per product is
  flat across all price levels.
- This is consistent with the finding that the product prices look **synthetic** (uniformly distributed between 0
  and 5 and unrelated to the product; see `data_analysis.md`). With real prices a negative relationship (cheaper
  items sell more units) would be expected.
- Each product has one price in the model, so the "average unit price" of a band is the mean of its products' prices.

## 4. Top 3 products with the largest unit price drop in the last month

[`04_top3_price_drop_last_month.sql`](../queries/04_top3_price_drop_last_month.sql)

- **Current result: no rows.** The price history (`fact_product_price_snapshot`) starts with the first load, and the
  single products file provided produces a single snapshot. A price drop needs at least two.
- "Last month" is defined as the 30 days up to the most recent snapshot; the drop is the price at the first snapshot
  in that window minus the price at the most recent one. Only real products, only actual drops.
- The logic is verified by unit tests on synthetic snapshots ([`tests/test_queries.py`](../tests/test_queries.py)):
  correct ranking, snapshots older than 30 days ignored, price rises and services excluded, and no rows with a single
  snapshot. Once the daily load has run for a month, the query returns the answer without changes.
- Alternative definitions considered: percentage drop instead of absolute (favours cheap items), or peak-to-latest
  within the month. Both are small changes to the last two steps of the query.

---

*AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.*
