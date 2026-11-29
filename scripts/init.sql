CREATE DATABASE IF NOT EXISTS flash_sale
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

USE flash_sale;

CREATE TABLE IF NOT EXISTS orders (
  id          VARCHAR(36)  NOT NULL PRIMARY KEY COMMENT '订单 ID',
  activity_id VARCHAR(64)  NOT NULL COMMENT '活动 ID',
  user_id     VARCHAR(64)  NOT NULL COMMENT '用户 ID',
  quantity    INT          NOT NULL COMMENT '购买数量',
  status      TINYINT      NOT NULL DEFAULT 1 COMMENT '1=已创建',
  created_at  DATETIME     NOT NULL COMMENT '创建时间',
  UNIQUE KEY uk_activity_user (activity_id, user_id),
  KEY idx_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='秒杀订单表';
