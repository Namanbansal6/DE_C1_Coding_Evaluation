-- =============================================================================
-- Databricks SQL dashboard queries (Gold layer only)
-- Catalog/schema: use gold.* locally, or <catalog>.gold.* on Unity Catalog.
-- Optional parameters use Databricks SQL named parameters (:param).
-- Set widget defaults to 'All' (string filters) so "no filter" works.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Q1: Top 10 products by revenue
-- Purpose: Rank products for a bar chart of revenue leaders.
-- Source: gold.sales_by_product
-- Viz: Horizontal bar (product_name vs total_revenue)
-- Filters: :category ('All' = no filter)
-- -----------------------------------------------------------------------------
-- PARAMETER: category (STRING) default 'All'
SELECT
    product_id,
    product_name,
    category,
    total_orders,
    total_revenue,
    avg_order_value
FROM gold.sales_by_product
WHERE
    (:category = 'All' OR category = :category)
    AND product_id IS NOT NULL
    AND product_name IS NOT NULL
    AND total_revenue IS NOT NULL
ORDER BY
    total_revenue DESC,
    product_id ASC
LIMIT 10
;


-- -----------------------------------------------------------------------------
-- Q2: Customer revenue distribution
-- Purpose: Bucket customer lifetime revenue for a histogram / distribution chart.
-- Source: gold.revenue_by_customer
-- Viz: Histogram or bar chart (revenue_bucket vs customer_count)
-- Filters: :customer_segment ('All' | Premium | Standard | Basic)
--          :min_total_orders (INT, default 1 — mart already has >=1 orders)
-- Note: Buckets are derived only from existing Gold columns (total_revenue).
-- -----------------------------------------------------------------------------
-- PARAMETER: customer_segment (STRING) default 'All'
-- PARAMETER: min_total_orders (INT) default 1
WITH filtered AS (
    SELECT
        customer_id,
        customer_name,
        customer_segment,
        total_orders,
        total_revenue,
        avg_order_value,
        lifetime_value_actual
    FROM gold.revenue_by_customer
    WHERE
        customer_id IS NOT NULL
        AND total_revenue IS NOT NULL
        AND (:customer_segment = 'All' OR customer_segment = :customer_segment)
        AND total_orders >= :min_total_orders
),
bucketed AS (
    SELECT
        customer_id,
        total_revenue,
        CASE
            WHEN total_revenue < 100 THEN '00. Under 100'
            WHEN total_revenue < 500 THEN '01. 100 – 499'
            WHEN total_revenue < 1000 THEN '02. 500 – 999'
            WHEN total_revenue < 2500 THEN '03. 1,000 – 2,499'
            WHEN total_revenue < 5000 THEN '04. 2,500 – 4,999'
            WHEN total_revenue < 10000 THEN '05. 5,000 – 9,999'
            ELSE '06. 10,000+'
        END AS revenue_bucket
    FROM filtered
)
SELECT
    revenue_bucket,
    COUNT(*) AS customer_count,
    CAST(SUM(total_revenue) AS DECIMAL(18, 2)) AS bucket_total_revenue,
    CAST(AVG(total_revenue) AS DECIMAL(18, 2)) AS bucket_avg_revenue,
    CAST(MIN(total_revenue) AS DECIMAL(18, 2)) AS bucket_min_revenue,
    CAST(MAX(total_revenue) AS DECIMAL(18, 2)) AS bucket_max_revenue
FROM bucketed
GROUP BY revenue_bucket
ORDER BY revenue_bucket ASC
;


-- -----------------------------------------------------------------------------
-- Q2b (optional detail grain): raw customer revenue for dashboard histogram widget
-- Use when the BI tool buckets client-side instead of SQL buckets.
-- Same filters as Q2. One row per customer (Gold grain) — no duplicate keys.
-- -----------------------------------------------------------------------------
-- PARAMETER: customer_segment (STRING) default 'All'
-- PARAMETER: min_total_orders (INT) default 1
SELECT
    customer_id,
    customer_name,
    customer_segment,
    total_orders,
    total_revenue,
    avg_order_value,
    lifetime_value_actual
FROM gold.revenue_by_customer
WHERE
    customer_id IS NOT NULL
    AND total_revenue IS NOT NULL
    AND (:customer_segment = 'All' OR customer_segment = :customer_segment)
    AND total_orders >= :min_total_orders
ORDER BY
    total_revenue DESC,
    customer_id ASC
;


-- -----------------------------------------------------------------------------
-- Q3: Customer segmentation mix
-- Purpose: Share of customers (and revenue) by behavioral segment for pie/donut.
-- Source: gold.customer_segmentation
-- Viz: Pie or donut (segment_type vs customer_count); optional dual measure total_revenue
-- Filters: :segment_type ('All' | High-Value | Repeat | One-Time | Inactive)
-- -----------------------------------------------------------------------------
-- PARAMETER: segment_type (STRING) default 'All'
SELECT
    segment_type,
    customer_count,
    avg_revenue,
    total_revenue,
    CAST(
        100.0 * customer_count / NULLIF(SUM(customer_count) OVER (), 0)
        AS DECIMAL(8, 2)
    ) AS pct_of_customers,
    CAST(
        100.0 * total_revenue / NULLIF(SUM(total_revenue) OVER (), 0)
        AS DECIMAL(8, 2)
    ) AS pct_of_revenue
FROM gold.customer_segmentation
WHERE
    segment_type IS NOT NULL
    AND (:segment_type = 'All' OR segment_type = :segment_type)
ORDER BY
    CASE segment_type
        WHEN 'High-Value' THEN 1
        WHEN 'Repeat' THEN 2
        WHEN 'One-Time' THEN 3
        WHEN 'Inactive' THEN 4
        ELSE 9
    END
;


-- -----------------------------------------------------------------------------
-- Q4 (optional): Daily revenue trend — useful date-axis filter companion
-- Source: gold.sales_trends_daily
-- Viz: Line chart (order_date vs total_revenue)
-- Filters: :start_date, :end_date (DATE)
-- -----------------------------------------------------------------------------
-- PARAMETER: start_date (DATE)
-- PARAMETER: end_date (DATE)
SELECT
    order_date,
    total_orders,
    total_revenue,
    avg_order_value
FROM gold.sales_trends_daily
WHERE
    order_date IS NOT NULL
    AND order_date BETWEEN :start_date AND :end_date
ORDER BY order_date ASC
;
