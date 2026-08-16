-- Gold: Daily and weekly sales trends
-- Same qualifying-order filter as other Gold marts (PASS + Completed).
-- One row per order_id before aggregation (defense against duplicate PASS orders).
-- Targets: {{GOLD_TRENDS_DAILY}} then {{GOLD_TRENDS_WEEKLY}} (written by create_gold_tables.py)

-- @target: GOLD_TRENDS_DAILY
WITH qualifying_orders AS (
    SELECT
        order_id,
        order_date,
        total_amount
    FROM (
        SELECT
            o.order_id,
            o.order_date,
            o.total_amount,
            ROW_NUMBER() OVER (
                PARTITION BY o.order_id
                ORDER BY o.order_date ASC NULLS LAST, o.total_amount DESC NULLS LAST
            ) AS rn
        FROM {{SILVER_ORDERS}} o
        WHERE o.quality_check_result = 'PASS'
          AND o.order_status = 'Completed'
    ) ranked
    WHERE rn = 1
)
SELECT
    order_date,
    COUNT(DISTINCT order_id) AS total_orders,
    CAST(SUM(total_amount) AS DECIMAL(18, 2)) AS total_revenue,
    CAST(SUM(total_amount) / COUNT(DISTINCT order_id) AS DECIMAL(18, 2)) AS avg_order_value
FROM qualifying_orders
GROUP BY order_date
;

-- @target: GOLD_TRENDS_WEEKLY
-- week_start uses Spark/Databricks date_trunc('WEEK', ...) (Monday-based week start).
WITH qualifying_orders AS (
    SELECT
        order_id,
        week_start,
        total_amount
    FROM (
        SELECT
            o.order_id,
            CAST(date_trunc('WEEK', o.order_date) AS DATE) AS week_start,
            o.total_amount,
            ROW_NUMBER() OVER (
                PARTITION BY o.order_id
                ORDER BY o.order_date ASC NULLS LAST, o.total_amount DESC NULLS LAST
            ) AS rn
        FROM {{SILVER_ORDERS}} o
        WHERE o.quality_check_result = 'PASS'
          AND o.order_status = 'Completed'
    ) ranked
    WHERE rn = 1
)
SELECT
    week_start,
    COUNT(DISTINCT order_id) AS total_orders,
    CAST(SUM(total_amount) AS DECIMAL(18, 2)) AS total_revenue,
    CAST(SUM(total_amount) / COUNT(DISTINCT order_id) AS DECIMAL(18, 2)) AS avg_order_value
FROM qualifying_orders
GROUP BY week_start
;
