-- ========== 1. ODS 层：MySQL CDC 源表 ==========
CREATE TABLE IF NOT EXISTS ods_orders_stream (
  order_id BIGINT,
  user_id STRING,
  product_id STRING,
  amount DECIMAL(10,2),
  status STRING,
  create_time TIMESTAMP(3),
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = 'mysql',
  'port' = '3306',
  'username' = 'root',
  'password' = '123456',
  'database-name' = 'ods',
  'table-name' = 'orders',
  'scan.incremental.snapshot.enabled' = 'true'
);

CREATE TABLE IF NOT EXISTS ods_products_stream (
  product_id STRING,
  product_name STRING,
  category STRING,
  price DECIMAL(10,2),
  update_time TIMESTAMP(3),
  PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = 'mysql',
  'port' = '3306',
  'username' = 'root',
  'password' = '123456',
  'database-name' = 'ods',
  'table-name' = 'products',
  'scan.incremental.snapshot.enabled' = 'true'
);

-- ========== 2. DWD 层：Kafka 明细宽表（sink） ==========
CREATE TABLE IF NOT EXISTS dwd_order_detail_stream (
  order_id BIGINT,
  user_id STRING,
  product_id STRING,
  product_name STRING,
  category STRING,
  amount DECIMAL(10,2),
  status STRING,
  create_time TIMESTAMP(3),
  product_price DECIMAL(10,2),
  etl_time TIMESTAMP(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'dwd_order_detail_stream',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

-- ========== 3. DWS 层：ClickHouse 聚合表（sink） ==========
CREATE TABLE IF NOT EXISTS dws_sales_realtime (
  category STRING,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  total_amount DECIMAL(10,2),
  order_count BIGINT,
  update_time TIMESTAMP(3)
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:clickhouse://clickhouse:8123/default',
  'table-name' = 'dws_sales_realtime',
  'username' = 'default',
  'password' = ''
);

-- ========== 4. 流式 DWD：订单 join 商品，写 Kafka ==========
INSERT INTO dwd_order_detail_stream
SELECT
  o.order_id,
  o.user_id,
  o.product_id,
  p.product_name,
  p.category,
  o.amount,
  o.status,
  o.create_time,
  p.price AS product_price,
  CURRENT_TIMESTAMP AS etl_time
FROM ods_orders_stream o
JOIN ods_products_stream p ON o.product_id = p.product_id
WHERE o.status <> 'CANCELLED'
  AND o.amount > 0;

-- ========== 5. 流式 DWS：按 10 分钟窗口聚合，写 ClickHouse ==========
INSERT INTO dws_sales_realtime
SELECT
  category,
  TUMBLE_START(create_time, INTERVAL '10' MINUTE) AS window_start,
  TUMBLE_END(create_time, INTERVAL '10' MINUTE) AS window_end,
  SUM(amount) AS total_amount,
  COUNT(DISTINCT order_id) AS order_count,
  CURRENT_TIMESTAMP AS update_time
FROM dwd_order_detail_stream
GROUP BY category, TUMBLE(create_time, INTERVAL '10' MINUTE);
