USE flash_sale;

CREATE TABLE IF NOT EXISTS game_draws (
  draw_id        VARCHAR(64)  NOT NULL COMMENT '开箱批次ID',
  prize_seq      INT          NOT NULL COMMENT '批次内第几次开箱（1..count）',
  pool_id        VARCHAR(64)  NOT NULL COMMENT '奖池ID',
  user_id        VARCHAR(64)  NOT NULL COMMENT '玩家ID',
  prize_id       VARCHAR(64)  NOT NULL COMMENT '奖品ID',
  rarity         VARCHAR(16)  NOT NULL COMMENT '稀有度',
  pity_triggered TINYINT      NOT NULL DEFAULT 0 COMMENT '是否触发保底',
  seed           BIGINT       NOT NULL DEFAULT 0 COMMENT '随机种子（可重放审计）',
  created_at     DATETIME     NOT NULL COMMENT '开箱时间',
  -- 幂等键必须包含序号：连开时可能开出多个相同奖品，仅用 (draw_id, prize_id)
  -- 会把它们错误合并，导致记录丢失和统计少计。
  UNIQUE KEY uk_draw_seq (draw_id, prize_seq),
  KEY idx_user_pool (user_id, pool_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='游戏开箱记录表';

CREATE TABLE IF NOT EXISTS game_stats (
  pool_id    VARCHAR(64) NOT NULL,
  prize_id   VARCHAR(64) NOT NULL,
  rarity     VARCHAR(16) NOT NULL,
  total      BIGINT      NOT NULL DEFAULT 0 COMMENT '开出次数',
  pity_count BIGINT      NOT NULL DEFAULT 0 COMMENT '保底触发次数',
  PRIMARY KEY (pool_id, prize_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='游戏奖品统计表';
