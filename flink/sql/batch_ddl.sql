-- ========= 离线批处理 DDL：ODS 用 JDBC 读 MySQL，DWS 写 ClickHouse =========
-- 与流式共用同一份 MySQL 数据，聚合逻辑与 stream 一致（1 分钟 TUMBLE），便于对数

SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '2';

-- ========= ODS：MySQL（JDBC 批读） =========
DROP TABLE IF EXISTS ods_orders_batch;
CREATE TABLE ods_orders_batch (
  order_id BIGINT,
  user_id STRING,
  product_id STRING,
  amount DECIMAL(10,2),
  status STRING,
  create_time TIMESTAMP(3),
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://mysql:3306/ods',
  'table-name' = 'orders',
  'username' = 'root',
  'password' = '123456',
  'scan.partition.column' = 'order_id',
  'scan.partition.num' = '4',
  'scan.partition.lower-bound' = '0',
  'scan.partition.upper-bound' = '999999'
);

DROP TABLE IF EXISTS ods_products_batch;
CREATE TABLE ods_products_batch (
  product_id STRING,
  product_name STRING,
  category STRING,
  price DECIMAL(10,2),
  update_time TIMESTAMP(3),
  PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://mysql:3306/ods',
  'table-name' = 'products',
  'username' = 'root',
  'password' = '123456'
);

-- ========= DWS 批结果表：ClickHouse（与实时表同构） =========
-- 与流表一致用 TIMESTAMP(3)，便于流批对数（时间可能 1970）
DROP TABLE IF EXISTS dws_sales_batch;
CREATE TABLE dws_sales_batch (
  category STRING,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  total_amount DECIMAL(10,2),
  order_count BIGINT,
  update_time TIMESTAMP(3)
) WITH (
  'connector' = 'clickhouse',
  'url' = 'clickhouse://clickhouse:8123',
  'database-name' = 'default',
  'table-name' = 'dws_sales_batch',
  'username' = 'default',
  'password' = ''
);
