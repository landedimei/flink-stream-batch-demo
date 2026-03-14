#!/usr/bin/env bash
# Kafka 报错 "node already exists" 时的备用方案：清理 Zookeeper 数据后重启
# 使用方式：在项目根目录执行 ./scripts/clean-zk-kafka-restart.sh

set -e
cd "$(dirname "$0")/.."
COMPOSE_DIR="${COMPOSE_DIR:-./docker}"

echo ">>> 停止服务..."
(cd "$COMPOSE_DIR" && docker-compose down 2>/dev/null || true)

echo ">>> 清理 Zookeeper 数据（残留的 broker 注册会导致 Kafka 启动失败）..."
rm -rf "$COMPOSE_DIR/data/zookeeper"/*
# 若仍失败可再清理 Kafka 数据：rm -rf $COMPOSE_DIR/data/kafka/*

echo ">>> 重新启动..."
(cd "$COMPOSE_DIR" && docker-compose up -d)

echo ">>> 完成。若 Kafka 仍失败，请查看: docker logs demo-kafka"
