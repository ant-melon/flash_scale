// Package gamemysql 负责抽奖记录持久化与统计。
package gamemysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

// DrawRecord 是一条开箱结果记录。
type DrawRecord struct {
	DrawID        string
	PrizeSeq      int // 批次内序号，1..count；与 DrawID 共同构成幂等键
	PoolID        string
	UserID        string
	PrizeID       string
	Rarity        string
	PityTriggered bool
	Seed          int64
	CreatedAt     time.Time
}

// Repo 封装连接池。
type Repo struct {
	db *sql.DB
}

// New 建立连接池并 ping 检查。
func New(dsn string) (*Repo, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(16)
	db.SetConnMaxLifetime(30 * time.Minute)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	return &Repo{db: db}, nil
}

// CreateDraw 插入抽奖记录；唯一键冲突视为成功，保证重投幂等。
// 返回 inserted 表示是否为新插入——调用方只在 inserted=true 时累加统计，
// 否则重投会导致 game_stats 重复计数。
func (r *Repo) CreateDraw(ctx context.Context, d DrawRecord) (inserted bool, err error) {
	_, err = r.db.ExecContext(ctx,
		`INSERT INTO game_draws
		 (draw_id, prize_seq, pool_id, user_id, prize_id, rarity, pity_triggered, seed, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		d.DrawID, d.PrizeSeq, d.PoolID, d.UserID, d.PrizeID, d.Rarity, d.PityTriggered, d.Seed, d.CreatedAt)
	if err != nil {
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
			return false, nil // 重投：已存在，不重复计数
		}
		return false, fmt.Errorf("insert draw %s: %w", d.DrawID, err)
	}
	return true, nil
}

// UpsertStats 累加奖品统计。用 ON DUPLICATE KEY 保证幂等重投时只加一次由调用方控制。
// 注意：这里不做去重，重投会重复累加；幂等由 game_draws 的唯一键先过滤——
// 只有 CreateDraw 真正插入新行（非 1062）时才应调用本方法。
func (r *Repo) UpsertStats(ctx context.Context, d DrawRecord) error {
	_, err := r.db.ExecContext(ctx,
		`INSERT INTO game_stats (pool_id, prize_id, rarity, total, pity_count)
		 VALUES (?, ?, ?, 1, ?)
		 ON DUPLICATE KEY UPDATE
		   total = total + 1,
		   pity_count = pity_count + VALUES(pity_count)`,
		d.PoolID, d.PrizeID, d.Rarity, boolToInt(d.PityTriggered))
	if err != nil {
		return fmt.Errorf("upsert stats: %w", err)
	}
	return nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// ListByUser 查询某玩家的开箱记录。
func (r *Repo) ListByUser(ctx context.Context, poolID, userID string, limit int) ([]DrawRecord, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT draw_id, prize_seq, pool_id, user_id, prize_id, rarity, pity_triggered, seed, created_at
		 FROM game_draws WHERE pool_id = ? AND user_id = ? ORDER BY created_at DESC LIMIT ?`,
		poolID, userID, limit)
	if err != nil {
		return nil, fmt.Errorf("list draws: %w", err)
	}
	defer rows.Close()

	var out []DrawRecord
	for rows.Next() {
		var d DrawRecord
		if err := rows.Scan(&d.DrawID, &d.PrizeSeq, &d.PoolID, &d.UserID, &d.PrizeID, &d.Rarity,
			&d.PityTriggered, &d.Seed, &d.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan draw: %w", err)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// Close 关闭连接池。
func (r *Repo) Close() error { return r.db.Close() }
