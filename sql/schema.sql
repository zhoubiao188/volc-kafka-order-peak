-- 火山引擎秒杀下单：Kafka 削峰实战库表
-- 说明：库存按 bucket 分 10 桶，避免所有请求抢同一行（见文章「库存分桶」一节）
DROP DATABASE IF EXISTS volc_seckill;
CREATE DATABASE volc_seckill DEFAULT CHARSET utf8mb4;
USE volc_seckill;

CREATE TABLE t_seckill_stock (
  sku_id BIGINT       NOT NULL,
  bucket TINYINT      NOT NULL,
  total  INT          NOT NULL,
  sold   INT          NOT NULL DEFAULT 0,
  PRIMARY KEY (sku_id, bucket)
) ENGINE=InnoDB;

CREATE TABLE t_order (
  id         BIGINT AUTO_INCREMENT PRIMARY KEY,
  order_no   VARCHAR(40) NOT NULL,
  user_id    BIGINT      NOT NULL,
  sku_id     BIGINT      NOT NULL,
  amount     DECIMAL(10,2) NOT NULL,
  status     VARCHAR(16) NOT NULL,
  created_at DATETIME(3) NOT NULL,
  UNIQUE KEY uk_order_no (order_no)
) ENGINE=InnoDB;

CREATE TABLE t_order_item (
  id       BIGINT AUTO_INCREMENT PRIMARY KEY,
  order_no VARCHAR(40) NOT NULL,
  sku_id   BIGINT      NOT NULL,
  qty      INT         NOT NULL,
  UNIQUE KEY uk_order_no (order_no)
) ENGINE=InnoDB;

-- 券发放流水。生产上这里是一次「券系统 RPC」，用一张【没有唯一键】的表等价表示：
-- 重放/重复消费会真的多发一张券，这是幂等必须解决的问题。
CREATE TABLE t_coupon_log (
  id       BIGINT AUTO_INCREMENT PRIMARY KEY,
  order_no VARCHAR(40) NOT NULL,
  user_id  BIGINT      NOT NULL,
  amount   DECIMAL(10,2) NOT NULL,
  KEY idx_order_no (order_no)
) ENGINE=InnoDB;
