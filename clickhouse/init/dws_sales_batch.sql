-- ========== 离线批处理 DWS 表（与 dws_sales_realtime 同构，用于流批对数） ==========
-- 执行：docker exec -i demo-clickhouse clickhouse-client < clickhouse/init/dws_sales_batch.sql

-- 与 dws_sales_realtime 一致用 DateTime64(3)，便于流批 JOIN 对数（时间可能显示 1970）
CREATE TABLE IF NOT EXISTS default.dws_sales_batch (
  category String,
  window_start DateTime64(3),
  window_end DateTime64(3),
  total_amount Decimal(10, 2),
  order_count UInt64,
  update_time DateTime64(3)
) ENGINE = MergeTree()
ORDER BY (category, window_start, window_end);
