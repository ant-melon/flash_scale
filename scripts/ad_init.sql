USE flash_sale;

CREATE TABLE IF NOT EXISTS ad_events (
  event_id   VARCHAR(64)  NOT NULL PRIMARY KEY COMMENT '事件 ID（幂等键）',
  ad_id      VARCHAR(64)  NOT NULL COMMENT '广告 ID',
  slot_id    VARCHAR(64)  NOT NULL COMMENT '广告位',
  user_id    VARCHAR(64)  NOT NULL COMMENT '用户 ID',
  event_type VARCHAR(16)  NOT NULL COMMENT 'impression / click',
  created_at DATETIME     NOT NULL COMMENT '事件时间',
  KEY idx_ad_time (ad_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='广告事件明细';

CREATE TABLE IF NOT EXISTS ad_stats (
  ad_id       VARCHAR(64) NOT NULL COMMENT '广告 ID',
  stat_date   DATE        NOT NULL COMMENT '统计日期',
  impressions BIGINT      NOT NULL DEFAULT 0 COMMENT '曝光数',
  clicks      BIGINT      NOT NULL DEFAULT 0 COMMENT '点击数',
  PRIMARY KEY (ad_id, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='广告日统计';
