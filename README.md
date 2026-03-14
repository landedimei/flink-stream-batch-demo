# Flink 流批一体 Demo

基于 Flink 1.17：**MySQL(CDC) → Kafka(DWD) → ClickHouse(DWS)** 实时链路，以及 **MySQL(JDBC) → Flink Batch → ClickHouse** 批表，流批同口径可对数。

---

## 1. 快速开始

| 步骤 | 命令 |
|------|------|
| 1. 构建 Flink 镜像（项目根目录） | `./scripts/build-flink.sh` |
| 2. 启动所有服务 | `cd docker && docker-compose up -d` |
| 3. 等 1～2 分钟，建 ClickHouse 表 | `./scripts/init-clickhouse.sh`（流表）、批表见下 |
| 4. 跑流作业 | `docker exec -it demo-flink-jobmanager ./bin/sql-client.sh -f /opt/flink/sql/stream_all.sql` |
| 5. （可选）造数 | `python scripts/mysql_produce_orders.py`（需 `pip install pymysql`） |

- **批表**：先 `./scripts/init-clickhouse-batch.sh`；改 `flink/sql/batch_all.sql` 末尾时间范围后执行  
  `docker exec -it demo-flink-jobmanager ./bin/sql-client.sh -f /opt/flink/sql/batch_all.sql`  
  跑批前清空批表：`./scripts/truncate-clickhouse-batch.sh`。
- **流批对数**：`python scripts/reconcile_stream_batch.py --start "2026-03-14 00:00:00" --end "2026-03-15 00:00:00"`（时间与跑批一致）。

---

## 2. 架构与目录

- **实时**：MySQL CDC → Flink Join → Kafka(DWD) → Flink 读 Kafka → TUMBLE 1 分钟 → ClickHouse `dws_sales_realtime`。
- **离线**：MySQL JDBC → Flink Batch Join + TUMBLE → ClickHouse `dws_sales_batch`。

```
flink-stream-batch-demo/
├── docker/           # docker-compose、Flink Dockerfile
├── flink/sql/        # stream_all.sql, stream_ddl.sql, stream_jobs.sql, batch_all.sql 等
├── mysql/conf/       # my.cnf（binlog、时区）
├── mysql/init/       # 01-schema.sql, 02-data.sql
├── clickhouse/init/  # dws_sales_realtime.sql, dws_sales_batch.sql
└── scripts/          # build-flink.sh, init-clickhouse.sh, init-clickhouse-batch.sh, truncate-clickhouse-batch.sh, mysql_produce_orders.py, reconcile_stream_batch.py
```

---

## 3. 查看 Kafka 与 ClickHouse

- **Kafka DWD**：`docker exec -it demo-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic dwd_order_detail_stream --from-beginning`
- **ClickHouse 流表**：`docker exec -it demo-clickhouse clickhouse-client -q "SELECT * FROM default.dws_sales_realtime FINAL ORDER BY window_start DESC LIMIT 10"`
- **ClickHouse 批表**：`docker exec -it demo-clickhouse clickhouse-client -q "SELECT * FROM default.dws_sales_batch ORDER BY window_start DESC LIMIT 10"`
- **Flink Web UI**：http://localhost:8081

---

## 4. 已知问题（流表可能无数据）

流表 `dws_sales_realtime` 有可能长期没有数据：

1. **MySQL 时区**：MySQL 为 UTC+8 时，Flink CDC 必须配置 `'server-time-zone' = 'Asia/Shanghai'`，否则启动报 ValidationException。若不想在 Flink 里配，可把 MySQL 改为 UTC：`mysql/conf/my.cnf` 里 `default-time-zone = '+00:00'` 并重启 MySQL。
2. **Watermark 不推进**：DWS 从 Kafka 读、按 `create_time` 做 1 分钟 TUMBLE；若 Flink 解析 Kafka 时间用错时区，watermark 不推进，窗口不关闭，Sink 收不到结果。可在流 SQL 开头加 `SET 'table.local-time-zone' = 'Asia/Shanghai';`（且 MySQL 为东八区时）试一下。

若暂时不排查，**只跑批表**（`batch_all.sql` → `dws_sales_batch`）也可验证聚合与对数逻辑。

---

## 5. 脚本说明

| 脚本 | 说明 |
|------|------|
| `build-flink.sh` | 在项目根目录构建 Flink 镜像，避免 COPY 找不到 `flink/lib` |
| `init-clickhouse.sh` | 执行 `clickhouse/init/dws_sales_realtime.sql` |
| `init-clickhouse-batch.sh` | 执行 `clickhouse/init/dws_sales_batch.sql` |
| `truncate-clickhouse-batch.sh` | 清空批表，避免重复跑批重复插入 |
| `mysql_produce_orders.py` | 向 MySQL 持续插入订单，用于验证实时链路 |
| `reconcile_stream_batch.py` | 流表与批表对同一时间范围对数 |
| `clean-zk-kafka-restart.sh` | Kafka 报 `node already exists` 时清理 ZK 后重启 |

---

## 6. 依赖

- Docker、docker-compose
- Python 3 + `pymysql`（仅造数与对数脚本需要）
