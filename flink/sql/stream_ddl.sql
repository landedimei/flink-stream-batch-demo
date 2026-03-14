-- ========= 全局配置 =========
SET 'execution.runtime-mode' = 'streaming';
-- 流 2 并行 + 批 2 并行共用 4 个 slot；若只跑流可改为 4
SET 'parallelism.default' = '2';
SET 'execution.checkpointing.interval' = '60s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';

-- ========= ODS 源表（MySQL CDC） =========

DROP TABLE IF EXISTS ods_orders_stream;
CREATE TABLE ods_orders_stream (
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
  'password' = '123456',         -- 按你实际 MySQL 密码改
  'database-name' = 'ods',
  'table-name' = 'orders',
  'scan.incremental.snapshot.enabled' = 'true'
);

DROP TABLE IF EXISTS ods_products_stream;
CREATE TABLE ods_products_stream (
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

-- ========= DWD 明细宽表（Kafka，upsert-kafka） =========

DROP TABLE IF EXISTS dwd_order_detail_stream;
CREATE TABLE dwd_order_detail_stream (
  order_id BIGINT,
  user_id STRING,
  product_id STRING,
  product_name STRING,
  category STRING,
  amount DECIMAL(10,2),
  status STRING,
  create_time TIMESTAMP(3),
  product_price DECIMAL(10,2),
  etl_time TIMESTAMP(3),
  PRIMARY KEY (order_id) NOT ENFORCED,
  WATERMARK FOR create_time AS create_time - INTERVAL '1' SECOND
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'dwd_order_detail_stream',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'key.json.ignore-parse-errors' = 'true',
  'value.format' = 'json',
  'value.json.fail-on-missing-field' = 'false'
);

-- ========= DWS 聚合表（ClickHouse 专用 connector） =========
-- 注意：url 必须为 clickhouse://host:port，不能写 jdbc:clickhouse://...

-- 流表用 TIMESTAMP(3) 写 ClickHouse DateTime64(3)，保证有数据写入；部分 connector 会显示 1970，可后续升级 connector
DROP TABLE IF EXISTS dws_sales_realtime;
CREATE TABLE dws_sales_realtime (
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
  'table-name' = 'dws_sales_realtime',
  'username' = 'default',
  'password' = ''
);


-- ========= DWS 结果打印表（仅用于调试，看 TaskManager 日志） =========
DROP TABLE IF EXISTS dws_sales_print;
CREATE TABLE dws_sales_print (
  category STRING,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  total_amount DECIMAL(10,2),
  order_count BIGINT,
  update_time TIMESTAMP(3)
) WITH (
  'connector' = 'print'
);
