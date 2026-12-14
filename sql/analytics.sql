-- =====================================================================================
-- Olist SQL analytics (PostgreSQL). Tables live in schema "analytics":
--   order_items_enriched, orders_enriched                  (Silver)
--   gold_monthly_sales, gold_top_products, gold_category_sales,
--   gold_customer_patterns, gold_seller_performance, gold_kpi_summary   (Gold)
-- Revenue = SUM(price) of DELIVERED orders. Each query is separated by a "-- Q<n>:" marker.
-- =====================================================================================

-- Q1: Revenue and share of total by customer state (aggregation + window over the whole set)
SELECT customer_state,
       COUNT(DISTINCT order_id)                                         AS orders,
       ROUND(SUM(price)::numeric, 2)                                    AS revenue,
       ROUND((100 * SUM(price) / SUM(SUM(price)) OVER ())::numeric, 2)  AS revenue_share_pct
FROM analytics.order_items_enriched
WHERE order_status = 'delivered'
GROUP BY customer_state
ORDER BY revenue DESC;

-- Q2: Month-over-month revenue growth (LAG window function)
SELECT purchase_month,
       revenue,
       LAG(revenue) OVER (ORDER BY purchase_month) AS prev_month_revenue,
       ROUND((100.0 * (revenue - LAG(revenue) OVER (ORDER BY purchase_month))
              / NULLIF(LAG(revenue) OVER (ORDER BY purchase_month), 0))::numeric, 2) AS mom_growth_pct
FROM analytics.gold_monthly_sales
ORDER BY purchase_month;

-- Q3: Cumulative revenue and 3-month moving average (window frames)
SELECT purchase_month,
       revenue,
       SUM(revenue) OVER (ORDER BY purchase_month)                                   AS cumulative_revenue,
       ROUND(AVG(revenue) OVER (ORDER BY purchase_month
                                ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)::numeric, 2) AS moving_avg_3m
FROM analytics.gold_monthly_sales
ORDER BY purchase_month;

-- Q4: Top 3 products per category (CTE + ROW_NUMBER partitioned window)
WITH ranked AS (
    SELECT product_category,
           product_id,
           revenue,
           ROW_NUMBER() OVER (PARTITION BY product_category ORDER BY revenue DESC, product_id) AS rn
    FROM analytics.gold_top_products
)
SELECT product_category, product_id, revenue, rn AS rank_in_category
FROM ranked
WHERE rn <= 3
ORDER BY product_category, rn;

-- Q5: Best seller in each state, joined to realised order volume (join + DENSE_RANK + CTEs)
WITH seller_orders AS (
    SELECT seller_id, COUNT(DISTINCT order_id) AS delivered_orders
    FROM analytics.order_items_enriched
    WHERE order_status = 'delivered'
    GROUP BY seller_id
),
ranked AS (
    SELECT s.seller_state, s.seller_id, s.revenue, o.delivered_orders,
           DENSE_RANK() OVER (PARTITION BY s.seller_state ORDER BY s.revenue DESC) AS state_rank
    FROM analytics.gold_seller_performance s
    JOIN seller_orders o USING (seller_id)
)
SELECT seller_state, seller_id, revenue, delivered_orders
FROM ranked
WHERE state_rank = 1
ORDER BY revenue DESC;

-- Q6: Repeat vs one-time customers: size and revenue contribution (CTE + aggregation)
WITH seg AS (
    SELECT CASE WHEN is_repeat_customer THEN 'repeat' ELSE 'one_time' END AS segment,
           total_spent
    FROM analytics.gold_customer_patterns
)
SELECT segment,
       COUNT(*)                                                         AS customers,
       ROUND(SUM(total_spent)::numeric, 2)                              AS revenue,
       ROUND((100 * SUM(total_spent) / SUM(SUM(total_spent)) OVER ())::numeric, 2) AS revenue_share_pct,
       ROUND(AVG(total_spent)::numeric, 2)                              AS avg_spend_per_customer
FROM seg
GROUP BY segment;

-- Q7: Customers who spent more than the average customer (subquery)
SELECT customer_unique_id, customer_state, total_orders, total_spent
FROM analytics.gold_customer_patterns
WHERE total_spent > (SELECT AVG(total_spent) FROM analytics.gold_customer_patterns)
ORDER BY total_spent DESC
LIMIT 20;

-- Q8: Does late delivery hurt review scores? (CASE + aggregation on delivered orders)
SELECT CASE WHEN is_late THEN 'late' ELSE 'on_time' END AS delivery,
       COUNT(*)                                           AS orders,
       ROUND(AVG(avg_review_score)::numeric, 2)           AS avg_review_score
FROM analytics.orders_enriched
WHERE order_status = 'delivered' AND avg_review_score IS NOT NULL AND is_late IS NOT NULL
GROUP BY 1
ORDER BY 1;

-- Q9: Cohort retention: orders per cohort by months since first purchase (multi-CTE + joins)
WITH delivered AS (
    SELECT customer_unique_id, order_id, purchase_month
    FROM analytics.order_items_enriched
    WHERE order_status = 'delivered'
    GROUP BY customer_unique_id, order_id, purchase_month
),
cohort AS (
    SELECT customer_unique_id, MIN(purchase_month) AS cohort_month
    FROM delivered
    GROUP BY customer_unique_id
)
SELECT c.cohort_month,
       (EXTRACT(YEAR FROM d.purchase_month) - EXTRACT(YEAR FROM c.cohort_month)) * 12
         + (EXTRACT(MONTH FROM d.purchase_month) - EXTRACT(MONTH FROM c.cohort_month)) AS months_since_first,
       COUNT(DISTINCT d.customer_unique_id) AS active_customers
FROM delivered d
JOIN cohort c USING (customer_unique_id)
GROUP BY 1, 2
ORDER BY 1, 2;

-- Q10: Revenue concentration: share of revenue from the top 10% of sellers (NTILE)
WITH decile AS (
    SELECT seller_id, revenue, NTILE(10) OVER (ORDER BY revenue DESC) AS bucket
    FROM analytics.gold_seller_performance
)
SELECT ROUND((100 * SUM(revenue) FILTER (WHERE bucket = 1) / SUM(revenue))::numeric, 2)
       AS top_10pct_sellers_revenue_share
FROM decile;
