// Package adredis 提供广告候选召回、频控与预算扣减的 Redis 实现。
// 所有 key 使用 ad: 前缀，与秒杀系统的 seckill: 完全隔离。
package adredis

import (
	"context"
	"embed"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
)

//go:embed frequency.lua budget.lua
var scripts embed.FS

// Repo 封装广告 Redis 操作与预加载脚本。
type Repo struct {
	client    *redis.Client
	frequency *redis.Script
	budget    *redis.Script
}

// New 建立连接并做连通性检查。
func New(addr, password string) (*Repo, error) {
	freqSrc, err := scripts.ReadFile("frequency.lua")
	if err != nil {
		return nil, fmt.Errorf("read frequency.lua: %w", err)
	}
	budgetSrc, err := scripts.ReadFile("budget.lua")
	if err != nil {
		return nil, fmt.Errorf("read budget.lua: %w", err)
	}
	client := redis.NewClient(&redis.Options{Addr: addr, Password: password})
	if err := client.Ping(context.Background()).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return &Repo{
		client:    client,
		frequency: redis.NewScript(string(freqSrc)),
		budget:    redis.NewScript(string(budgetSrc)),
	}, nil
}

// Candidate 是一个候选广告。
type Candidate struct {
	ID         string
	Title      string
	LandingURL string
	Bid        int64 // 出价（分）
	CTR        int64 // 预估点击率（万分比）
}

// Recall 从候选池召回广告：slot 下的 ID 列表 + 每个广告的元数据 Hash。
func (r *Repo) Recall(ctx context.Context, slot string, count int) ([]Candidate, error) {
	ids, err := r.client.LRange(ctx, candidatesKey(slot), 0, int64(count)-1).Result()
	if err != nil {
		return nil, fmt.Errorf("lrange candidates: %w", err)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	pipe := r.client.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, 0, len(ids))
	for _, id := range ids {
		cmds = append(cmds, pipe.HGetAll(ctx, metaKey(id)))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("pipeline meta: %w", err)
	}
	out := make([]Candidate, 0, len(ids))
	for i, cmd := range cmds {
		m := cmd.Val()
		if len(m) == 0 {
			continue
		}
		var c Candidate
		c.ID = ids[i]
		c.Title = m["title"]
		c.LandingURL = m["landing_url"]
		c.Bid, _ = strconv.ParseInt(m["bid"], 10, 64)
		c.CTR, _ = strconv.ParseInt(m["ctr"], 10, 64)
		out = append(out, c)
	}
	return out, nil
}

// AllowFrequency 原子频控：窗口内曝光未超限则 INCR 并首次设置 TTL。
func (r *Repo) AllowFrequency(ctx context.Context, uid, slot string, windowSec, limit int) (bool, error) {
	key := freqKey(uid, slot)
	v, err := r.frequency.Run(ctx, r.client, []string{key}, windowSec, limit).Int()
	if err != nil {
		return false, fmt.Errorf("run frequency script: %w", err)
	}
	return v == 1, nil
}

// ChargeBudget 原子扣减广告预算，返回扣减后余额；预算不足返回 -1。
func (r *Repo) ChargeBudget(ctx context.Context, adID string, cost int64) (int64, error) {
	v, err := r.budget.Run(ctx, r.client, []string{budgetKey(adID)}, cost).Int64()
	if err != nil {
		return 0, fmt.Errorf("run budget script: %w", err)
	}
	return v, nil
}

// Seed 初始化演示候选池（学习用，重复调用幂等）。
func (r *Repo) Seed(ctx context.Context, slot string, candidates []Candidate) error {
	if len(candidates) == 0 {
		return nil
	}
	pipe := r.client.Pipeline()
	ids := make([]any, 0, len(candidates))
	for _, c := range candidates {
		ids = append(ids, c.ID)
		pipe.HSet(ctx, metaKey(c.ID), map[string]any{
			"title":       c.Title,
			"landing_url": c.LandingURL,
			"bid":         c.Bid,
			"ctr":         c.CTR,
		})
		pipe.Set(ctx, budgetKey(c.ID), 100000, 0) // 默认 1000 元预算
	}
	pipe.Del(ctx, candidatesKey(slot))
	pipe.RPush(ctx, candidatesKey(slot), ids...)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("seed candidates: %w", err)
	}
	return nil
}

// Close 关闭连接。
func (r *Repo) Close() error { return r.client.Close() }

func candidatesKey(slot string) string { return "ad:candidates:" + slot }
func metaKey(id string) string         { return "ad:meta:" + id }
func freqKey(uid, slot string) string  { return "ad:freq:" + uid + ":" + slot }
func budgetKey(id string) string       { return "ad:budget:" + id }
