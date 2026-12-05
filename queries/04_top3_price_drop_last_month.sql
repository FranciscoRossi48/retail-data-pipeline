-- Top 3 products with the largest unit price drop in the last month.
-- AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.
--
-- Source: fact_product_price_snapshot (one price per product per daily load).
-- "Last month" = the 30 days up to the most recent snapshot.
-- Drop = price at the first snapshot of that window - price at the most recent snapshot.
-- Needs at least two snapshots in the window: with a single load it returns no rows.
WITH latest AS (
    SELECT MAX(snapshot_date) AS snapshot_date
    FROM fact_product_price_snapshot
),
window_start AS (
    SELECT MIN(s.snapshot_date) AS snapshot_date
    FROM fact_product_price_snapshot AS s
    CROSS JOIN latest AS l
    WHERE s.snapshot_date >= DATE_SUB(l.snapshot_date, 30)
      AND s.snapshot_date < l.snapshot_date
),
prices AS (
    -- One row per product with both prices side by side.
    SELECT
        s.stock_code,
        MAX(CASE WHEN s.snapshot_date = w.snapshot_date THEN s.unit_price END) AS price_before,
        MAX(CASE WHEN s.snapshot_date = l.snapshot_date THEN s.unit_price END) AS price_now
    FROM fact_product_price_snapshot AS s
    CROSS JOIN latest AS l
    CROSS JOIN window_start AS w
    -- Filtering on the partition column: Spark reads only these two daily partitions.
    WHERE s.snapshot_date IN (w.snapshot_date, l.snapshot_date)
    GROUP BY s.stock_code
)
SELECT
    p.stock_code,
    d.description,
    p.price_before,
    p.price_now,
    p.price_before - p.price_now AS price_drop
FROM prices AS p
JOIN dim_product AS d ON d.stock_code = p.stock_code
WHERE d.is_product
  AND p.price_now < p.price_before  -- a drop, not a rise; products missing on either date drop out
ORDER BY price_drop DESC, p.stock_code
LIMIT 3
