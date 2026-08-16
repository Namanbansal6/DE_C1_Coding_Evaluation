-- Gold: Customer Segmentation
-- Priority: Inactive → High-Value (PERCENT_RANK >= {{HV_THRESHOLD}} among active) → Repeat → One-Time.
-- Includes all PASS customers (left join) so Inactive is represented.
-- Deduped PASS customers / orders prevent fan-out on duplicate keys.
-- Target table: {{GOLD_CUSTOMER_SEGMENTATION}} (written by create_gold_tables.py)

WITH pass_customers AS (
    SELECT
        customer_id
    FROM (
        SELECT
            c.customer_id,
            ROW_NUMBER() OVER (
                PARTITION BY c.customer_id
                ORDER BY c.customer_id ASC
            ) AS rn
        FROM {{SILVER_CUSTOMERS}} c
        WHERE c.quality_check_result = 'PASS'
    ) ranked
    WHERE rn = 1
),
qualifying_orders AS (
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
customer_facts AS (
    SELECT
        pc.customer_id,
        COALESCE(COUNT(DISTINCT q.order_id), 0) AS total_orders,
        CAST(COALESCE(SUM(q.total_amount), 0) AS DECIMAL(18, 2)) AS total_revenue
    FROM pass_customers pc
    LEFT JOIN qualifying_orders q
        ON pc.customer_id = q.customer_id
    GROUP BY pc.customer_id
),
ranked_active AS (
    SELECT
        customer_id,
        total_orders,
        total_revenue,
        PERCENT_RANK() OVER (ORDER BY total_revenue ASC) AS revenue_pct_rank
    FROM customer_facts
    WHERE total_orders >= 1
),
labeled AS (
    SELECT
        f.customer_id,
        f.total_orders,
        f.total_revenue,
        CASE
            WHEN f.total_orders = 0 THEN 'Inactive'
            WHEN r.revenue_pct_rank >= {{HV_THRESHOLD}} THEN 'High-Value'
            WHEN f.total_orders >= 2 THEN 'Repeat'
            WHEN f.total_orders = 1 THEN 'One-Time'
            ELSE 'Inactive'
        END AS segment_type
    FROM customer_facts f
    LEFT JOIN ranked_active r
        ON f.customer_id = r.customer_id
)
SELECT
    segment_type,
    COUNT(*) AS customer_count,
    CAST(AVG(total_revenue) AS DECIMAL(18, 2)) AS avg_revenue,
    CAST(SUM(total_revenue) AS DECIMAL(18, 2)) AS total_revenue
FROM labeled
GROUP BY segment_type
;
