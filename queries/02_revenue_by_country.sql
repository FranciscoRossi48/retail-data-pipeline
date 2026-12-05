-- Revenue distribution by country: net revenue per customer country and its share of the total.
-- AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.
--
-- Net revenue: cancellations carry negative revenue, so SUM() already subtracts them.
-- Sales without customer appear under country 'Unknown' (rule #6) so that the total is complete.
-- An inner join is safe: every customer_id of the fact exists in dim_customer (quality check).
SELECT
    c.country,
    SUM(f.revenue) AS net_revenue,
    -- SUM(SUM(...)) OVER (): the grand total, computed over all the grouped rows.
    ROUND(100 * SUM(f.revenue) / SUM(SUM(f.revenue)) OVER (), 2) AS revenue_share_pct,
    COUNT(DISTINCT NULLIF(f.customer_id, -1)) AS customers,  -- the Unknown member is not a customer
    COUNT(DISTINCT f.invoice_no) AS invoices
FROM fact_sales AS f
JOIN dim_customer AS c ON f.customer_id = c.customer_id
GROUP BY c.country
ORDER BY net_revenue DESC
