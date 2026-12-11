
-- Azure Retail Data Lakehouse
-- 03: Product Performance Analysis

-- Query 1: Revenue and quantity by product category
SELECT
    p.product_category_name,
    COUNT(DISTINCT oi.order_id) AS total_orders,
    COUNT(oi.order_item_id) AS total_items_sold,
    ROUND(SUM(oi.price), 2) AS total_revenue,
    ROUND(AVG(oi.price), 2) AS average_item_price
FROM order_items oi
LEFT JOIN products p
    ON oi.product_id = p.product_id
GROUP BY p.product_category_name
ORDER BY total_revenue DESC;

-- Query 2: Top 10 products by revenue
SELECT
    oi.product_id,
    p.product_category_name,
    COUNT(oi.order_item_id) AS items_sold,
    ROUND(SUM(oi.price), 2) AS total_revenue
FROM order_items oi
LEFT JOIN products p
    ON oi.product_id = p.product_id
GROUP BY
    oi.product_id,
    p.product_category_name
ORDER BY total_revenue DESC
LIMIT 10;

-- Query 3: Top 10 product categories by quantity sold
SELECT
    p.product_category_name,
    COUNT(oi.order_item_id) AS total_items_sold
FROM order_items oi
LEFT JOIN products p
    ON oi.product_id = p.product_id
GROUP BY p.product_category_name
ORDER BY total_items_sold DESC
LIMIT 10;

-- Query 4: Average freight cost by product category
SELECT
    p.product_category_name,
    ROUND(AVG(oi.freight_value), 2) AS average_freight_value,
    ROUND(SUM(oi.freight_value), 2) AS total_freight_value
FROM order_items oi
LEFT JOIN products p
    ON oi.product_id = p.product_id
GROUP BY p.product_category_name
ORDER BY total_freight_value DESC;
