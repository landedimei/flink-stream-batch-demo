#!/usr/bin/env bash
# 在 ClickHouse 中创建 DWS 表（启动 Flink 流作业前必须执行一次）
set -e
SCRIPT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
echo ">>> 在 ClickHouse 中执行建表: default.dws_sales_realtime"
docker exec -i demo-clickhouse clickhouse-client < "$SCRIPT_DIR/clickhouse/init/dws_sales_realtime.sql"
echo ">>> 建表完成"
