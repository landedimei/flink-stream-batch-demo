-- ========== DWS 层实时聚合表（Flink 写入前必须在 ClickHouse 中先执行本脚本） ==========
-- 执行方式：docker exec -it demo-clickhouse clickhouse-client < /path/to/this/file
-- 或在 clickhouse-client 内复制粘贴执行

-- 流表用 DateTime64(3)；Flink 写 TIMESTAMP(3) 时部分 connector 版本有 writeInt64 截断会显示 1970，但数据能写入
-- 若需正确时间可改用 String 列 + Flink DATE_FORMAT，并确保建表后执行 recreate 脚本、重启流作业
CREATE TABLE IF NOT EXISTS default.dws_sales_realtime (
  category String,
  window_start DateTime64(3),
  window_end DateTime64(3),
  total_amount Decimal(10, 2),
  order_count UInt64,
  update_time DateTime64(3)
) ENGINE = ReplacingMergeTree(update_time)
ORDER BY (category, window_start, window_end);
