#!/usr/bin/env bash
# 在 ClickHouse 中创建批 DWS 表 dws_sales_batch（跑批前执行一次）
set -e
SCRIPT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
echo ">>> 在 ClickHouse 中执行建表: default.dws_sales_batch"
docker exec -i demo-clickhouse clickhouse-client < "$SCRIPT_DIR/clickhouse/init/dws_sales_batch.sql"
echo ">>> 建表完成"
