-- Gold: Sales by Product
-- Business rules: PASS Silver only, Completed orders only, COUNT DISTINCT order_id.
-- AOV = total_revenue / total_orders. One row per product_id (products with >=1 qualifying order).
-- Parents/orders are deduped by key so a duplicate PASS parent cannot inflate SUM().
-- Target table: {{GOLD_SALES_BY_PRODUCT}} (written by create_gold_tables.py)

WITH qualifying_orders AS (
    SELECT
        order_id,
        product_id,
        total_amount
    FROM (
        SELECT
            o.order_id,
            o.product_id,
            o.total_amount,
            ROW_NUMBER() OVER (
                PARTITION BY o.order_id
                ORDER BY o.product_id ASC NULLS LAST, o.total_amount DESC NULLS LAST
            ) AS rn
        FROM {{SILVER_ORDERS}} o
        WHERE o.quality_check_result = 'PASS'
          AND o.order_status = 'Completed'
    ) ranked
    WHERE rn = 1
),
pass_products AS (
    SELECT
        product_id,
        product_name,
        category
    FROM (
        SELECT
            p.product_id,
            p.product_name,
            p.category,
            ROW_NUMBER() OVER (
                PARTITION BY p.product_id
                ORDER BY p.product_name ASC NULLS LAST, p.category ASC NULLS LAST
            ) AS rn
        FROM {{SILVER_PRODUCTS}} p
        WHERE p.quality_check_result = 'PASS'
    ) ranked
    WHERE rn = 1
)
SELECT
    p.product_id,
    p.product_name,
    p.category,
    COUNT(DISTINCT q.order_id) AS total_orders,
    CAST(SUM(q.total_amount) AS DECIMAL(18, 2)) AS total_revenue,
    CAST(SUM(q.total_amount) / COUNT(DISTINCT q.order_id) AS DECIMAL(18, 2)) AS avg_order_value
FROM qualifying_orders q
INNER JOIN pass_products p
    ON q.product_id = p.product_id
GROUP BY
    p.product_id,
    p.product_name,
    p.category
;
