-- =====================================================
-- 1️⃣ SALES SUMMARY (GOLD)
-- =====================================================

CREATE TABLE IF NOT EXISTS `gold_data.sales_summary` (
  order_date DATE,
  total_orders INT64,
  total_revenue FLOAT64,
  total_customers INT64,
  last_updated TIMESTAMP
);

MERGE `gold_data.sales_summary` T
USING (
  SELECT
    DATE(event_timestamp) AS order_date,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(IFNULL(total_amount, 0)) AS total_revenue,
    COUNT(DISTINCT customer_id) AS total_customers,
    CURRENT_TIMESTAMP() AS last_updated
  FROM `silver_data.orders`
  WHERE total_amount IS NOT NULL
  GROUP BY order_date
) S
ON T.order_date = S.order_date

WHEN MATCHED THEN
UPDATE SET
  total_orders = S.total_orders,
  total_revenue = S.total_revenue,
  total_customers = S.total_customers,
  last_updated = S.last_updated

WHEN NOT MATCHED THEN
INSERT (
  order_date,
  total_orders,
  total_revenue,
  total_customers,
  last_updated
)
VALUES (
  S.order_date,
  S.total_orders,
  S.total_revenue,
  S.total_customers,
  S.last_updated
);



-- =====================================================
-- 2️⃣ TOP PRODUCTS (GOLD)
-- =====================================================

CREATE TABLE IF NOT EXISTS `gold_data.top_products` (
  product_name STRING,
  total_sold INT64,
  total_revenue FLOAT64,
  last_updated TIMESTAMP
);

MERGE `gold_data.top_products` T
USING (
  SELECT
    product_name,
    COUNT(*) AS total_sold,
    SUM(IFNULL(price, 0)) AS total_revenue,
    CURRENT_TIMESTAMP() AS last_updated
  FROM `silver_data.order_items`
  WHERE product_name IS NOT NULL
  GROUP BY product_name
) S
ON T.product_name = S.product_name

WHEN MATCHED THEN
UPDATE SET
  total_sold = S.total_sold,
  total_revenue = S.total_revenue,
  last_updated = S.last_updated

WHEN NOT MATCHED THEN
INSERT (
  product_name,
  total_sold,
  total_revenue,
  last_updated
)
VALUES (
  S.product_name,
  S.total_sold,
  S.total_revenue,
  S.last_updated
);



-- =====================================================
-- 3️⃣ CONVERSION FUNNEL (GOLD)
-- =====================================================

CREATE TABLE IF NOT EXISTS `gold_data.conversion_funnel` (
  id STRING,
  add_to_cart INT64,
  view_cart INT64,
  order_placed INT64,
  order_confirmed INT64,
  last_updated TIMESTAMP
);

MERGE `gold_data.conversion_funnel` T
USING (
  SELECT
    'global' AS id,
    COUNTIF(event_type = 'add_to_cart') AS add_to_cart,
    COUNTIF(event_type = 'view_cart') AS view_cart,
    COUNTIF(event_type = 'order_placed') AS order_placed,
    COUNTIF(event_type = 'order_confirmed') AS order_confirmed,
    CURRENT_TIMESTAMP() AS last_updated
  FROM `silver_data.events`
) S
ON T.id = S.id

WHEN MATCHED THEN
UPDATE SET
  add_to_cart = S.add_to_cart,
  view_cart = S.view_cart,
  order_placed = S.order_placed,
  order_confirmed = S.order_confirmed,
  last_updated = S.last_updated

WHEN NOT MATCHED THEN
INSERT (
  id,
  add_to_cart,
  view_cart,
  order_placed,
  order_confirmed,
  last_updated
)
VALUES (
  S.id,
  S.add_to_cart,
  S.view_cart,
  S.order_placed,
  S.order_confirmed,
  S.last_updated
);



-- =====================================================
-- 4️⃣ CONVERSION RATE (GOLD)
-- =====================================================

CREATE TABLE IF NOT EXISTS `gold_data.conversion_rate` (
  id STRING,
  conversion_rate FLOAT64,
  last_updated TIMESTAMP
);

MERGE `gold_data.conversion_rate` T
USING (
  SELECT
    'global' AS id,
    SAFE_DIVIDE(
      COUNTIF(event_type = 'order_confirmed'),
      NULLIF(COUNTIF(event_type = 'add_to_cart'), 0)
    ) AS conversion_rate,
    CURRENT_TIMESTAMP() AS last_updated
  FROM `silver_data.events`
) S
ON T.id = S.id

WHEN MATCHED THEN
UPDATE SET
  conversion_rate = S.conversion_rate,
  last_updated = S.last_updated

WHEN NOT MATCHED THEN
INSERT (
  id,
  conversion_rate,
  last_updated
)
VALUES (
  S.id,
  S.conversion_rate,
  S.last_updated
);