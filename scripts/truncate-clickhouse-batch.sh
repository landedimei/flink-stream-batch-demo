#!/usr/bin/env bash
# 清空批 DWS 表，避免同一时间范围重复跑批导致重复数据、对不上数
set -e
echo ">>> 清空 default.dws_sales_batch"
docker exec -i demo-clickhouse clickhouse-client -q "TRUNCATE TABLE default.dws_sales_batch"
echo ">>> 完成"
