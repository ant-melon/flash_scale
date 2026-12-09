// Package mysqlrepo 负责订单持久化。
package mysqlrepo

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

// Order 是一条待落库订单。
type Order struct {
	ID         string
	ActivityID string
	UserID     string
	Quantity   int
	Status     int
	CreatedAt  time.Time
}

// Repo 封装数据库连接池。
type Repo struct {
	db *sql.DB
}

// New 建立连接池并检查连通性。
func New(dsn string) (*Repo, error) {
	db, err := sql.Open("mysql", dsn) // 创建连接池，这一步不会真正连接
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	db.SetMaxOpenConns(32)                  // 最多同时打开32个连接
	db.SetMaxIdleConns(16)                  // 最多空闲16个连接
	db.SetConnMaxLifetime(30 * time.Minute) // 连接最长可重用30分钟
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	return &Repo{db: db}, nil
}

// CreateOrder 插入订单；唯一键冲突视为已成功，保证消息重复消费时幂等。
func (r *Repo) CreateOrder(ctx context.Context, o Order) error {
	// ？占位符会被参数依次替换，防止SQL注入
	_, err := r.db.ExecContext(ctx,
		`INSERT INTO orders (id, activity_id, user_id, quantity, status, created_at)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		o.ID, o.ActivityID, o.UserID, o.Quantity, o.Status, o.CreatedAt)
	if err != nil {
		var mysqlErr *mysql.MySQLError
		// 1062 错误码表示唯一键冲突，视为插入成功。
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
			return nil
		}
		return fmt.Errorf("insert order %s: %w", o.ID, err)
	}
	return nil
}

// GetOrder 按订单 ID 查询；未找到返回 nil, nil。
func (r *Repo) GetOrder(ctx context.Context, orderID string) (*Order, error) {
	var o Order
	err := r.db.QueryRowContext(ctx,
		`SELECT id, activity_id, user_id, quantity, status, created_at FROM orders WHERE id = ?`,
		orderID).Scan(&o.ID, &o.ActivityID, &o.UserID, &o.Quantity, &o.Status, &o.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) { // 未找到
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get order %s: %w", orderID, err)
	}
	return &o, nil
}

// Close 关闭连接池。
func (r *Repo) Close() error {
	return r.db.Close()
}
