-- Relationship between the average unit price of products and their sales volume.
-- AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.
--
-- Sales volume = net units sold per product (sales minus cancellations).
-- Products are grouped in price bands of 0.50 to compare volume across price levels, and the
-- Pearson correlation between price and volume over all products summarises the relationship.
-- Only real products (is_product): postage, fees and vouchers are not merchandise.
-- Products never sold are included with volume 0 (LEFT JOIN), otherwise they would be ignored.
WITH product_volume AS (
    SELECT
        p.stock_code,
        p.unit_price,
        COALESCE(SUM(f.quantity), 0) AS units_sold
    FROM dim_product AS p
    LEFT JOIN fact_sales AS f ON f.stock_code = p.stock_code
    WHERE p.is_product
    GROUP BY p.stock_code, p.unit_price
),
banded AS (
    SELECT
        *,
        -- Band start: 0.00, 0.50, ... 4.50. Prices of exactly 5.00 go into the last band.
        CAST(LEAST(FLOOR(unit_price * 2) / 2, 4.5) AS DECIMAL(3, 2)) AS price_band
    FROM product_volume
)
SELECT
    price_band,
    COUNT(*) AS products,
    ROUND(AVG(unit_price), 2) AS avg_unit_price,
    SUM(units_sold) AS units_sold,
    CAST(ROUND(AVG(units_sold)) AS BIGINT) AS avg_units_per_product,
    (SELECT ROUND(CORR(unit_price, units_sold), 3) FROM product_volume) AS price_volume_correlation
FROM banded
GROUP BY price_band
ORDER BY price_band
