-- =====================================================
-- 1️⃣ CUSTOMERS TABLE (SILVER)
-- =====================================================

CREATE TABLE IF NOT EXISTS `silver_data.customers` (
  customer_id STRING,
  customer_name STRING,
  city STRING
);

MERGE `silver_data.customers` T
USING (
  SELECT DISTINCT
    customer.customer_id AS customer_id,
    customer.name AS customer_name,
    customer.city AS city
  FROM `food_delivery_dataset.bronze_table`
  WHERE customer.customer_id IS NOT NULL
) S
ON T.customer_id = S.customer_id
WHEN NOT MATCHED THEN
INSERT (customer_id, customer_name, city)
VALUES (S.customer_id, S.customer_name, S.city);



-- =====================================================
-- 2️⃣ PRODUCTS TABLE (SILVER)
-- =====================================================

CREATE TABLE IF NOT EXISTS `silver_data.products` (
  product_name STRING,
  price FLOAT64
);

MERGE `silver_data.products` T
USING (
  SELECT DISTINCT
    product.name AS product_name,
    SAFE_CAST(product.price AS FLOAT64) AS price
  FROM `food_delivery_dataset.bronze_table`
  WHERE product.name IS NOT NULL
) S
ON T.product_name = S.product_name
WHEN NOT MATCHED THEN
INSERT (product_name, price)
VALUES (S.product_name, S.price);



-- =====================================================
-- 3️⃣ ORDERS TABLE (SILVER)
-- =====================================================

CREATE TABLE IF NOT EXISTS `silver_data.orders` (
  order_id STRING,
  customer_id STRING,
  total_amount FLOAT64,
  event_timestamp TIMESTAMP
);

MERGE `silver_data.orders` T
USING (
  SELECT DISTINCT
    `order`.order_id AS order_id,
    customer.customer_id AS customer_id,
    SAFE_CAST(`order`.total AS FLOAT64) AS total_amount,
    TIMESTAMP(`timestamp`) AS event_timestamp
  FROM `food_delivery_dataset.bronze_table`
  WHERE `order`.order_id IS NOT NULL
) S
ON T.order_id = S.order_id
WHEN NOT MATCHED THEN
INSERT (order_id, customer_id, total_amount, event_timestamp)
VALUES (S.order_id, S.customer_id, S.total_amount, S.event_timestamp);



-- =====================================================
-- 4️⃣ ORDER ITEMS TABLE (SILVER)
-- =====================================================

CREATE TABLE IF NOT EXISTS `silver_data.order_items` (
  order_id STRING,
  product_name STRING,
  price FLOAT64,
  event_timestamp TIMESTAMP
);

MERGE `silver_data.order_items` T
USING (
  SELECT DISTINCT
    `order`.order_id AS order_id,
    product.name AS product_name,
    SAFE_CAST(product.price AS FLOAT64) AS price,
    TIMESTAMP(`timestamp`) AS event_timestamp
  FROM `food_delivery_dataset.bronze_table`
  WHERE event_type = 'add_to_cart'
    AND product.name IS NOT NULL
) S
ON T.order_id = S.order_id
   AND T.product_name = S.product_name
   AND T.event_timestamp = S.event_timestamp
WHEN NOT MATCHED THEN
INSERT (order_id, product_name, price, event_timestamp)
VALUES (S.order_id, S.product_name, S.price, S.event_timestamp);



-- =====================================================
-- 5️⃣ EVENTS TABLE (SILVER)
-- =====================================================

CREATE TABLE IF NOT EXISTS `silver_data.events` (
  event_type STRING,
  page STRING,
  device_type STRING,
  language STRING,
  screen_resolution STRING,
  event_timestamp TIMESTAMP,
  customer_id STRING,
  order_id STRING
);

MERGE `silver_data.events` T
USING (
  SELECT DISTINCT
    event_type,
    page,
    device_type,
    language,
    screen_resolution,
    TIMESTAMP(`timestamp`) AS event_timestamp,
    customer.customer_id AS customer_id,
    `order`.order_id AS order_id
  FROM `food_delivery_dataset.bronze_table`
) S
ON T.event_timestamp = S.event_timestamp
   AND T.customer_id = S.customer_id
   AND T.event_type = S.event_type
WHEN NOT MATCHED THEN
INSERT (
  event_type,
  page,
  device_type,
  language,
  screen_resolution,
  event_timestamp,
  customer_id,
  order_id
)
VALUES (
  S.event_type,
  S.page,
  S.device_type,
  S.language,
  S.screen_resolution,
  S.event_timestamp,
  S.customer_id,
  S.order_id
);