-- ========== 与 flink_batch.md 一致：MySQL 业务库与表结构 ==========
-- 文档：ODS 层源表，库名 ods，供 Flink CDC 使用

-- 库：ods（与 Flink 中 database-name = 'ods' 一致）
CREATE DATABASE IF NOT EXISTS ods DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE ods;

-- 订单表（全量+增量变更，流模式 CDC 源表）
-- 与文档 4.(1) mysql.ods.orders 一致
CREATE TABLE IF NOT EXISTS orders (
  order_id   BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  user_id    VARCHAR(64)  NOT NULL,
  product_id VARCHAR(64)  NOT NULL,
  amount     DECIMAL(10,2) NOT NULL,
  status     VARCHAR(20)  NOT NULL COMMENT 'PENDING/PAID/CANCELLED',
  create_time DATETIME(3) NOT NULL COMMENT '订单创建时间'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 商品表（维度表，全量同步）
-- 与文档 4.(1) mysql.ods.products 一致
CREATE TABLE IF NOT EXISTS products (
  product_id   VARCHAR(64)  NOT NULL PRIMARY KEY,
  product_name VARCHAR(255) NOT NULL,
  category     VARCHAR(100) NOT NULL COMMENT '商品分类',
  price        DECIMAL(10,2) NOT NULL,
  update_time  DATETIME(3)  NOT NULL COMMENT '更新时间'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ========== Hive Metastore 用库（与 demo 无关，仅 Hive 元数据） ==========
CREATE DATABASE IF NOT EXISTS hive_metastore DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
