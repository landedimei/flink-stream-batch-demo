-- ========== 测试数据：用于启动 Flink 流作业后验证整条链路 ==========
-- 先插入商品（维度表），再插入订单；Flink CDC 会同步到 Kafka → ClickHouse

USE ods;

-- 商品（product_id 需与订单中的 product_id 对应，便于 JOIN 出 DWD）
INSERT INTO products (product_id, product_name, category, price, update_time) VALUES
('P001', '商品A', '数码', 99.50, NOW(3)),
('P002', '商品B', '数码', 199.00, NOW(3)),
('P003', '商品C', '服饰', 88.00, NOW(3)),
('P004', '商品D', '服饰', 158.00, NOW(3)),
('P005', '商品E', '食品', 25.00, NOW(3));

-- 订单（status 非 CANCELLED、amount > 0 的会进入 DWD）
INSERT INTO orders (user_id, product_id, amount, status, create_time) VALUES
('U001', 'P001', 99.50,  'PAID', NOW(3)),
('U002', 'P002', 199.00, 'PAID', NOW(3)),
('U003', 'P001', 99.50,  'PAID', NOW(3)),
('U004', 'P003', 88.00,  'PAID', NOW(3)),
('U005', 'P005', 25.00,  'PENDING', NOW(3)),
('U006', 'P002', 199.00, 'CANCELLED', NOW(3));
