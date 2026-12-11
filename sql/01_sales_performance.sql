
-- Azure Retail Data Lakehouse
-- 01: Sales Performance Analysis

-- Query 1: Total sales, orders and customers
SELECT
    COUNT(DISTINCT order_id) AS total_orders,
    COUNT(DISTINCT customer_unique_id) AS total_customers,
    ROUND(SUM(payment_total_value), 2) AS total_sales,
    ROUND(AVG(payment_total_value), 2) AS average_order_value
FROM fact_order;


-- Query 2: Monthly sales performance
SELECT
    YEAR(order_purchase_date) AS sales_year,
    MONTH(order_purchase_date) AS sales_month,
    COUNT(DISTINCT order_id) AS total_orders,
    ROUND(SUM(payment_total_value), 2) AS monthly_sales
FROM fact_order
GROUP BY
    YEAR(order_purchase_date),
    MONTH(order_purchase_date)
ORDER BY
    sales_year,
    sales_month;


-- Query 3: Sales by customer state
SELECT
    customer_state,
    COUNT(DISTINCT order_id) AS total_orders,
    ROUND(SUM(payment_total_value), 2) AS total_sales
FROM fact_order
GROUP BY customer_state
ORDER BY total_sales DESC;


-- Query 4: Top 10 states by sales
SELECT
    customer_state,
    ROUND(SUM(payment_total_value), 2) AS total_sales
FROM fact_order
GROUP BY customer_state
ORDER BY total_sales DESC
LIMIT 10;
