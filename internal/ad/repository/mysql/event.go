// Package admysql 负责广告曝光/点击事件的幂等落库与统计聚合。
// 表与秒杀的 orders 完全独立，使用 ad_ 前缀。
package admysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

// Event 是一条广告事件（曝光或点击）。
type Event struct {
	EventID   string
	AdID      string
	SlotID    string
	UserID    string
	EventType string // impression / click
	CreatedAt time.Time
}

// Repo 封装数据库连接池。
type Repo struct{ db *sql.DB }

// New 建立连接池并检查连通性。
func New(dsn string) (*Repo, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(30 * time.Minute)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	return &Repo{db: db}, nil
}

// SaveEvent 幂等写入事件：event_id 唯一键冲突视为成功（重投不重复计数）。
func (r *Repo) SaveEvent(ctx context.Context, e Event) error {
	_, err := r.db.ExecContext(ctx,
		`INSERT INTO ad_events (event_id, ad_id, slot_id, user_id, event_type, created_at)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		e.EventID, e.AdID, e.SlotID, e.UserID, e.EventType, e.CreatedAt)
	if err != nil {
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
			return nil // 重复消费，幂等成功
		}
		return fmt.Errorf("insert ad event %s: %w", e.EventID, err)
	}
	// 事件首次写入成功后再更新聚合统计，保证计数不重复。
	if _, err := r.db.ExecContext(ctx,
		`INSERT INTO ad_stats (ad_id, stat_date, impressions, clicks)
		 VALUES (?, CURDATE(), ?, ?)
		 ON DUPLICATE KEY UPDATE
		   impressions = impressions + VALUES(impressions),
		   clicks = clicks + VALUES(clicks)`,
		e.AdID, boolToInt(e.EventType == "impression"), boolToInt(e.EventType == "click")); err != nil {
		return fmt.Errorf("upsert ad stats: %w", err)
	}
	return nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Close 关闭连接池。
func (r *Repo) Close() error { return r.db.Close() }
