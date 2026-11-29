// Package mediaredis 提供媒体侧体验频控的 Redis 实现。
// 所有 key 使用 media: 前缀，与广告平台侧 ad:、秒杀侧 seckill: 完全隔离。
package mediaredis

import (
	"context"
	"embed"
	"fmt"

	"github.com/redis/go-redis/v9"
)

//go:embed frequency.lua
var scripts embed.FS

type Repo struct {
	client    *redis.Client
	frequency *redis.Script
}

func New(addr, password string) (*Repo, error) {
	src, err := scripts.ReadFile("frequency.lua")
	if err != nil {
		return nil, fmt.Errorf("read frequency.lua: %w", err)
	}
	client := redis.NewClient(&redis.Options{Addr: addr, Password: password})
	if err := client.Ping(context.Background()).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return &Repo{client: client, frequency: redis.NewScript(string(src))}, nil
}

// AllowFrequency 原子体验频控：窗口内未超限则计数 +1，首次设置 TTL。
func (r *Repo) AllowFrequency(ctx context.Context, uid, slot string, windowSec, limit int) (bool, error) {
	v, err := r.frequency.Run(ctx, r.client, []string{freqKey(uid, slot)}, windowSec, limit).Int()
	if err != nil {
		return false, fmt.Errorf("run frequency script: %w", err)
	}
	return v == 1, nil
}

func (r *Repo) Close() error { return r.client.Close() }

func freqKey(uid, slot string) string { return "media:freq:" + uid + ":" + slot }
