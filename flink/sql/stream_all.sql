-- ========= 一键执行：先建表，再提交多路写入流作业 =========
-- 使用方式（compose 已挂载 flink/sql 到容器 /opt/flink/sql）：
--   docker exec -it demo-flink-jobmanager ./bin/sql-client.sh -f /opt/flink/sql/stream_all.sql
-- 或交互式：先执行建表部分，再复制 BEGIN STATEMENT SET ... END; 整块执行

SET 'execution.runtime-mode' = 'streaming';
-- 流 2 + 批 2 共用 4 slot；仅跑流时可改为 4
SET 'parallelism.default' = '2';
-- 开启 checkpoint，每 60 秒一次，便于故障恢复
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
  'password' = '123456',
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
-- 流表用 TIMESTAMP(3) 写 DateTime64(3)，确保有数据；时间可能显示 1970（connector 已知 bug）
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

-- ========= 多路写入（一个作业，共享 source，需足够 Task Slots） =========
BEGIN STATEMENT SET;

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
FROM ods_orders_stream AS o
JOIN ods_products_stream AS p ON o.product_id = p.product_id
WHERE o.status <> 'CANCELLED'
  AND o.amount > 0;

INSERT INTO dws_sales_realtime
SELECT
  category,
  TUMBLE_START(create_time, INTERVAL '1' MINUTE) AS window_start,
  TUMBLE_END(create_time, INTERVAL '1' MINUTE) AS window_end,
  SUM(amount) AS total_amount,
  COUNT(DISTINCT order_id) AS order_count,
  CURRENT_TIMESTAMP AS update_time
FROM dwd_order_detail_stream
GROUP BY category, TUMBLE(create_time, INTERVAL '1' MINUTE);

INSERT INTO dws_sales_print
SELECT
  category,
  TUMBLE_START(create_time, INTERVAL '1' MINUTE) AS window_start,
  TUMBLE_END(create_time, INTERVAL '1' MINUTE) AS window_end,
  SUM(amount) AS total_amount,
  COUNT(DISTINCT order_id) AS order_count,
  CURRENT_TIMESTAMP AS update_time
FROM dwd_order_detail_stream
GROUP BY category, TUMBLE(create_time, INTERVAL '1' MINUTE);

END;
