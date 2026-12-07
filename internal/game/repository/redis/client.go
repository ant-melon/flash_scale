// Package gameredis 提供游戏抽奖的原子判定与库存管理。
package gameredis

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/binary"
	"fmt"

	"github.com/redis/go-redis/v9"

	"flash-sale/game"
)

//go:embed draw.lua
var luaFiles embed.FS

// Repo 封装 Redis 客户端与预加载脚本。
type Repo struct {
	client *redis.Client
	script *redis.Script
}

// DrawOutcome 是一次开箱的结果。
type DrawOutcome struct {
	PrizeID       string
	Rarity        string
	PityTriggered bool
}

// DrawResult 是一次 Draw 调用的汇总。
type DrawResult struct {
	Outcomes  []DrawOutcome
	PityCount int64
	Seed      int64 // 随机种子，落库供审计重放
}

// New 建立连接并加载脚本。
func New(addr, password string) (*Repo, error) {
	src, err := luaFiles.ReadFile("draw.lua")
	if err != nil {
		return nil, fmt.Errorf("read draw.lua: %w", err)
	}
	client := redis.NewClient(&redis.Options{Addr: addr, Password: password})
	if err := client.Ping(context.Background()).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return &Repo{client: client, script: redis.NewScript(string(src))}, nil
}

// InitPool 把奖池库存写入 Redis（幂等：仅首次设置）。
func (r *Repo) InitPool(ctx context.Context, pool game.Pool) error {
	key := stockKey(pool.ID)
	pipe := r.client.Pipeline()
	for _, p := range pool.Prizes {
		if p.Stock >= 0 {
			pipe.HSetNX(ctx, key, p.ID, p.Stock)
		}
	}
	_, err := pipe.Exec(ctx)
	return err
}

// Draw 执行一次原子开箱：概率判定 + 保底 + 扣库存。
func (r *Repo) Draw(ctx context.Context, pool game.Pool, userID string, count int) (*DrawResult, error) {
	seed, err := newSeed()
	if err != nil {
		return nil, err
	}

	args := []any{count, pool.Threshold, len(pool.Prizes), seed}
	for _, p := range pool.Prizes {
		args = append(args, p.ID, p.Rarity, p.Weight, p.Stock)
	}

	vals, err := r.script.Run(ctx, r.client,
		[]string{pityKey(pool.ID, userID), stockKey(pool.ID)}, args...).Slice()
	if err != nil {
		return nil, fmt.Errorf("run draw script: %w", err)
	}
	if len(vals) == 0 {
		return nil, fmt.Errorf("empty script result")
	}

	code, _ := vals[0].(int64)
	switch code {
	case -2:
		return nil, fmt.Errorf("invalid draw params")
	case -1:
		return nil, fmt.Errorf("pool %q sold out", pool.ID)
	}

	var pity int64
	if len(vals) > 1 {
		pity, _ = vals[1].(int64)
	}
	result := &DrawResult{PityCount: pity, Seed: seed}
	for i := 2; i+2 < len(vals); i += 3 {
		pid, _ := vals[i].(string)
		rarity, _ := vals[i+1].(string)
		flag, _ := vals[i+2].(int64)
		result.Outcomes = append(result.Outcomes, DrawOutcome{
			PrizeID:       pid,
			Rarity:        rarity,
			PityTriggered: flag == 1,
		})
	}
	return result, nil
}

// GetPity 读取当前保底计数。
func (r *Repo) GetPity(ctx context.Context, poolID, userID string) (int64, error) {
	v, err := r.client.Get(ctx, pityKey(poolID, userID)).Int64()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("get pity: %w", err)
	}
	return v, nil
}

// Close 关闭客户端。
func (r *Repo) Close() error { return r.client.Close() }

// newSeed 用 crypto/rand 生成非负随机种子，保证抽奖不可预测、可重放。
func newSeed() (int64, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, fmt.Errorf("crypto rand: %w", err)
	}
	return int64(binary.BigEndian.Uint64(b[:]) % 2147483647), nil
}

func pityKey(poolID, userID string) string { return "game:pity:" + poolID + ":" + userID }
func stockKey(poolID string) string        { return "game:stock:" + poolID }
