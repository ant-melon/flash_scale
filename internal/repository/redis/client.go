// Package redisrepo 提供秒杀库存的原子扣减与查询。
package redisrepo

import (
	"context"
	"embed"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// go编译器指令，把同目录下的seckill.lua文件打包嵌入进二进制程序中。
// 部署docker镜像时，不需要单独携带lua文件
// 程序运行时直接从内存读取，不用读磁盘
// embed.FS 是虚拟文件系统，可以ReadFile读取里面的资源
// seckill.lua必须和这个go源码放在同一个目录，否则编译报错
//
//go:embed seckill.lua rollback.lua
var luaFiles embed.FS

// Repo 封装 Redis 客户端与预加载的 Lua 脚本。
type Repo struct {
	client         *redis.Client
	script         *redis.Script // 扣库存脚本
	rollbackScript *redis.Script // 补偿回滚脚本
}

// New 建立 Redis 连接并做连通性检查。
func New(addr, password string) (*Repo, error) {
	src, err := luaFiles.ReadFile("seckill.lua") // 从编译进来的内容里读出脚本
	if err != nil {
		return nil, fmt.Errorf("read seckill.lua: %w", err)
	}
	// 创建客户端，这一步并不会真正建立连接，连接是在第一次使用时才建立的。所以下面要主动Ping一次
	client := redis.NewClient(&redis.Options{Addr: addr, Password: password})
	// context.Background() 返回一个空的 Context。它永远不会被取消，没有值，也没有截止日期。它通常用于主函数、初始化和测试代码，并作为传入请求的顶级上下文。
	// 用它来创建最顶层的context
	if err := client.Ping(context.Background()).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	rollbackSrc, err := luaFiles.ReadFile("rollback.lua")
	if err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("read rollback.lua: %w", err)
	}
	// redis.Script特性：第一层Run的时候，会自动把脚本上传到Redis，拿到sha；后续同脚本执行直接传sha，节省带宽
	return &Repo{
		client:         client,
		script:         redis.NewScript(string(src)),
		rollbackScript: redis.NewScript(string(rollbackSrc)),
	}, nil
}

// SecKill()和GetStock()实现了Service层的type StockStore interface 接口
// SecKill 原子扣减库存，返回剩余库存或业务错误码（-1/-2）。
func (r *Repo) SecKill(ctx context.Context, activityID, userID string, num int) (int64, error) {
	// KEYS[1] = seckill:stock:{actId} 库存 key
	// KEYS[2] = seckill:users:{actId} 用户限购集合 key
	// ARGV[1] = userID 用户ID
	// ARGV[2] = num 购买数量
	res, err := r.script.Run(ctx, r.client,
		[]string{stockKey(activityID), userKey(activityID)},
		userID, num).Int64()
	if err != nil {
		return 0, fmt.Errorf("run seckill script: %w", err)
	}
	return res, nil
}

// Rollback 撤销一次成功扣减：归还库存并移除已购标记。
// 仅用于订单消息发送失败后的补偿。脚本内部用 SISMEMBER 做闸门，
// 用户不在集合中时返回 0，不改动库存，因此可以安全地重复调用（幂等）。
func (r *Repo) Rollback(ctx context.Context, activityID, userID string, num int) error {
	_, err := r.rollbackScript.Run(ctx, r.client,
		[]string{stockKey(activityID), userKey(activityID)},
		userID, num).Int64()
	if err != nil {
		return fmt.Errorf("rollback stock: %w", err)
	}
	return nil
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
// 只在库存键不存在时写入：服务重启不会覆盖已经卖出过的库存。
func (r *Repo) InitStock(ctx context.Context, activityID string, stock int) error {
	// SetNX = SET if Not eXists，键已存在时不做任何事，返回 false
	ok, err := r.client.SetNX(ctx, stockKey(activityID), stock, 0).Result()
	if err != nil {
		return fmt.Errorf("init stock: %w", err)
	}
	_ = ok // true 表示写入成功，false 表示库存已存在、已跳过
	return nil
}

// Close 关闭 Redis 客户端。
func (r *Repo) Close() error {
	return r.client.Close()
}

// 活动剩余库存（string，存数字）
func stockKey(id string) string { return "seckill:stock:" + id }

// 集合set，存放已经抢购过的userId，用来做单用户限购
func userKey(id string) string { return "seckill:users:" + id }
