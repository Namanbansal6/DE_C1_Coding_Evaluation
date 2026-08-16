-- Gold: Revenue by Customer
-- Business rules: PASS Silver only, Completed orders only, omit customers with 0 qualifying orders.
-- lifetime_value_actual = SUM(total_amount) of qualifying orders (= total_revenue).
-- Deduped PASS parents / orders prevent join fan-out if duplicate keys ever slip through.
-- Target table: {{GOLD_REVENUE_BY_CUSTOMER}} (written by create_gold_tables.py)

WITH qualifying_orders AS (
    SELECT
        order_id,
        customer_id,
        total_amount
    FROM (
        SELECT
            o.order_id,
            o.customer_id,
            o.total_amount,
            ROW_NUMBER() OVER (
                PARTITION BY o.order_id
                ORDER BY o.customer_id ASC NULLS LAST, o.total_amount DESC NULLS LAST
            ) AS rn
        FROM {{SILVER_ORDERS}} o
        WHERE o.quality_check_result = 'PASS'
          AND o.order_status = 'Completed'
    ) ranked
    WHERE rn = 1
),
pass_customers AS (
    SELECT
        customer_id,
        customer_name,
        customer_segment
    FROM (
        SELECT
            c.customer_id,
            c.customer_name,
            c.customer_segment,
            ROW_NUMBER() OVER (
                PARTITION BY c.customer_id
                ORDER BY c.customer_name ASC NULLS LAST, c.customer_segment ASC NULLS LAST
            ) AS rn
        FROM {{SILVER_CUSTOMERS}} c
        WHERE c.quality_check_result = 'PASS'
    ) ranked
    WHERE rn = 1
)
SELECT
    c.customer_id,
    c.customer_name,
    c.customer_segment,
    COUNT(DISTINCT q.order_id) AS total_orders,
    CAST(SUM(q.total_amount) AS DECIMAL(18, 2)) AS total_revenue,
    CAST(SUM(q.total_amount) / COUNT(DISTINCT q.order_id) AS DECIMAL(18, 2)) AS avg_order_value,
    CAST(SUM(q.total_amount) AS DECIMAL(18, 2)) AS lifetime_value_actual
FROM qualifying_orders q
INNER JOIN pass_customers c
    ON q.customer_id = c.customer_id
GROUP BY
    c.customer_id,
    c.customer_name,
    c.customer_segment
;
