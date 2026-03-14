#!/usr/bin/env bash
# 在项目根目录构建 Flink 镜像，否则 COPY flink/lib 会找不到路径
set -e
cd "$(dirname "$0")/.."
echo ">>> 在项目根目录构建 Flink 镜像: $(pwd)"
docker build -f docker/Dockerfile.flink -t flink-demo:1.17 .
echo ">>> 构建完成，镜像: flink-demo:1.17"
