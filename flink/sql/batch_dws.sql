-- ========= 离线批处理：MySQL ODS → 按 1 分钟窗口聚合 → ClickHouse dws_sales_batch =========
-- 执行前：1）先执行 batch_ddl.sql  2）改下面时间范围为要对数的日期  3）在 ClickHouse 中建好 dws_sales_batch 表

SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '2';

-- 时间范围：与流式覆盖的区间一致，便于对数（按天跑可写为当天或昨天）
-- 示例：2026-03-14 全天（请按实际跑批日期修改）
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
