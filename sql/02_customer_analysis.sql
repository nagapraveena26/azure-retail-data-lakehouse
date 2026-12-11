
-- Azure Retail Data Lakehouse
-- 02: Customer Analytics

-- Query 1: Total orders and spending per customer
SELECT
    customer_unique_id,
    COUNT(DISTINCT order_id) AS total_orders,
    ROUND(SUM(payment_total_value), 2) AS total_spending,
    ROUND(AVG(payment_total_value), 2) AS average_order_value
FROM fact_order
GROUP BY customer_unique_id
ORDER BY total_spending DESC;


-- Query 2: Top 10 customers by spending
SELECT
    customer_unique_id,
    COUNT(DISTINCT order_id) AS total_orders,
    ROUND(SUM(payment_total_value), 2) AS total_spending
FROM fact_order
GROUP BY customer_unique_id
ORDER BY total_spending DESC
LIMIT 10;


-- Query 3: Repeat customers
SELECT
    COUNT(*) AS repeat_customer_count
FROM (
    SELECT
        customer_unique_id
    FROM fact_order
    GROUP BY customer_unique_id
    HAVING COUNT(DISTINCT order_id) > 1
) AS repeat_customers;


-- Query 4: Customer segmentation by number of orders
SELECT
    CASE
        WHEN total_orders = 1 THEN 'One-time Customer'
        WHEN total_orders BETWEEN 2 AND 3 THEN 'Occasional Customer'
        ELSE 'Frequent Customer'
    END AS customer_segment,
    COUNT(*) AS customer_count
FROM (
    SELECT
        customer_unique_id,
        COUNT(DISTINCT order_id) AS total_orders
    FROM fact_order
    GROUP BY customer_unique_id
) AS customer_summary
GROUP BY
    CASE
        WHEN total_orders = 1 THEN 'One-time Customer'
        WHEN total_orders BETWEEN 2 AND 3 THEN 'Occasional Customer'
        ELSE 'Frequent Customer'
    END
ORDER BY customer_count DESC;
