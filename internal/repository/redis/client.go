// Package redisrepo 提供秒杀库存的原子扣减与查询。
package redisrepo

import (
	"context"
	"embed"
	"fmt"

	"github.com/redis/go-redis/v9"
)

//go:embed seckill.lua
var luaFiles embed.FS

// Repo 封装 Redis 客户端与预加载的 Lua 脚本。
type Repo struct {
	client *redis.Client
	script *redis.Script
}

// New 建立 Redis 连接并做连通性检查。
func New(addr, password string) (*Repo, error) {
	src, err := luaFiles.ReadFile("seckill.lua")
	if err != nil {
		return nil, fmt.Errorf("read seckill.lua: %w", err)
	}
	client := redis.NewClient(&redis.Options{Addr: addr, Password: password})
	if err := client.Ping(context.Background()).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return &Repo{client: client, script: redis.NewScript(string(src))}, nil
}

// SecKill 原子扣减库存，返回剩余库存或业务错误码（-1/-2）。
func (r *Repo) SecKill(ctx context.Context, activityID, userID string, num int) (int64, error) {
	res, err := r.script.Run(ctx, r.client,
		[]string{stockKey(activityID), userKey(activityID)},
		userID, num).Int64()
	if err != nil {
		return 0, fmt.Errorf("run seckill script: %w", err)
	}
	return res, nil
}

// GetStock 查询剩余库存。
func (r *Repo) GetStock(ctx context.Context, activityID string) (int64, error) {
	v, err := r.client.Get(ctx, stockKey(activityID)).Int64()
	if err != nil {
		return 0, fmt.Errorf("get stock: %w", err)
	}
	return v, nil
}

// InitStock 初始化活动库存。
func (r *Repo) InitStock(ctx context.Context, activityID string, stock int) error {
	if err := r.client.Set(ctx, stockKey(activityID), stock, 0).Err(); err != nil {
		return fmt.Errorf("init stock: %w", err)
	}
	return nil
}

// Close 关闭 Redis 客户端。
func (r *Repo) Close() error {
	return r.client.Close()
}

func stockKey(id string) string { return "seckill:stock:" + id }
func userKey(id string) string  { return "seckill:users:" + id }
