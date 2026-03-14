SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';
SET 'execution.checkpointing.interval' = '60s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
-- 一个脚本里：多路写入，一次提交
BEGIN STATEMENT SET;
-- ========= Job 1: ODS → DWD（写 Kafka） =========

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

-- 注意：这条 INSERT 是流式作业，执行后 SQL Client 会一直跑，不会返回到提示符。
-- 如果你希望把 DWS 的 INSERT 也一起写在脚本里，可以再加一条（会并行启动第二个作业）：

-- ========= Job 2: DWD → DWS（写 ClickHouse） =========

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

-- 调试用：同一聚合结果同时打到日志（Flink Web UI -> TaskManager -> Log 里可见）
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













