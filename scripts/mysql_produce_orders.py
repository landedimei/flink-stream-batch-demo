#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
持续向 MySQL ods.orders 表插入订单数据，用于验证 Flink 整条链路（MySQL → Kafka → ClickHouse）。
运行前确保：MySQL 已启动，ods.products 中已有 P001～P005；Flink 流作业已提交。
使用方式（在项目根目录）：
  pip install pymysql  # 若未安装
  python scripts/mysql_produce_orders.py
  # 或指定间隔（秒）：python scripts/mysql_produce_orders.py --interval 3
"""
import argparse
import random
import time

try:
    import pymysql
except ImportError:
    print("请先安装 pymysql: pip install pymysql")
    raise SystemExit(1)

# 与 02-data.sql 中商品一致，保证 JOIN 能命中
PRODUCTS = [
    ("P001", 99.50, "数码"),
    ("P002", 199.00, "数码"),
    ("P003", 88.00, "服饰"),
    ("P004", 158.00, "服饰"),
    ("P005", 25.00, "食品"),
]
USERS = [f"U{i:03d}" for i in range(1, 21)]
STATUSES = ["PAID", "PAID", "PAID", "PENDING"]  # 多数 PAID，少量 PENDING；CANCELLED 不入 DWD


def get_conn(host: str, port: int, user: str, password: str, db: str):
    return pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=db,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
    )


def insert_one(cursor, product_id: str, amount: float, status: str):
    user = random.choice(USERS)
    cursor.execute(
        "INSERT INTO orders (user_id, product_id, amount, status, create_time) VALUES (%s, %s, %s, %s, NOW(3))",
        (user, product_id, amount, status),
    )


def main():
    parser = argparse.ArgumentParser(description="持续向 MySQL ods.orders 插入订单")
    parser.add_argument("--host", default="127.0.0.1", help="MySQL host（容器外用 127.0.0.1）")
    parser.add_argument("--port", type=int, default=3306, help="MySQL port")
    parser.add_argument("--user", default="root", help="MySQL user")
    parser.add_argument("--password", default="123456", help="MySQL password")
    parser.add_argument("--database", default="ods", help="数据库名")
    parser.add_argument("--interval", type=float, default=2.0, help="每条订单间隔秒数（可小数）")
    parser.add_argument("--count", type=int, default=0, help="最多插入条数，0 表示无限")
    args = parser.parse_args()

    n = 0
    print(f"连接 MySQL {args.host}:{args.port}，每 {args.interval} 秒插入 1 条订单（Ctrl+C 停止）")
    while True:
        try:
            conn = get_conn(args.host, args.port, args.user, args.password, args.database)
            with conn.cursor() as cur:
                product_id, amount, _ = random.choice(PRODUCTS)
                status = random.choice(STATUSES)
                insert_one(cur, product_id, amount, status)
                conn.commit()
            n += 1
            print(f"  [{n}] 插入 order: product={product_id}, amount={amount}, status={status}")
            conn.close()
        except Exception as e:
            print(f"  插入失败: {e}")
        if args.count > 0 and n >= args.count:
            print(f" 已达 {args.count} 条，退出")
            break
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
