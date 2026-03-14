-- ========= 离线批处理：同一会话内先建表再跑批，避免 "Object 'ods_orders_batch' not found" =========
-- 使用方式：改下面时间范围后，一条命令执行
--   docker exec -it demo-flink-jobmanager ./bin/sql-client.sh -f /opt/flink/sql/batch_all.sql
-- 执行前：ClickHouse 中已建表 default.dws_sales_batch（./scripts/init-clickhouse-batch.sh），跑批前建议清空（./scripts/truncate-clickhouse-batch.sh）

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

-- ========= DWS 批结果表：ClickHouse =========
-- 与流表一致用 TIMESTAMP(3)，流批对数时窗口能对上（时间可能 1970）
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

-- ========= 批 DWS：同时间范围内与流式口径一致 =========
-- 批模式不支持 COUNT(DISTINCT)，用 COUNT(order_id)；订单表无重复 order_id，与流式 COUNT(DISTINCT) 结果一致
-- 时间范围请按实际造数/流式覆盖区间修改（如当天 00:00～次日 00:00）
INSERT INTO dws_sales_batch
SELECT
  p.category,
  TUMBLE_START(o.create_time, INTERVAL '1' MINUTE) AS window_start,
  TUMBLE_END(o.create_time, INTERVAL '1' MINUTE) AS window_end,
  SUM(o.amount) AS total_amount,
  COUNT(o.order_id) AS order_count,
  CURRENT_TIMESTAMP AS update_time
FROM ods_orders_batch o
JOIN ods_products_batch p ON o.product_id = p.product_id
WHERE o.status <> 'CANCELLED'
  AND o.amount > 0
  AND o.create_time >= TIMESTAMP '2026-03-14 00:00:00'
  AND o.create_time <  TIMESTAMP '2026-03-15 00:00:00'
GROUP BY p.category, TUMBLE(o.create_time, INTERVAL '1' MINUTE);
