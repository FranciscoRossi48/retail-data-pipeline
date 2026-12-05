-- Top 10 countries with the most customers.
-- AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.
--
-- dim_customer has one row per customer, so COUNT(*) counts customers.
-- The Unknown member (-1) is not a real customer and is excluded.
-- Customers registered in two countries are counted once, in their resolved country (rule #7).
SELECT
    country,
    COUNT(*) AS customers
FROM dim_customer
WHERE customer_id <> -1
GROUP BY country
ORDER BY customers DESC, country  -- country as tie-breaker: stable order
LIMIT 10
