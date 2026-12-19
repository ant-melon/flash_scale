// Package service 实现秒杀业务逻辑。
package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"

	"flash-sale/internal/pkg/retry"
)

// MaxQuantity 是单个请求允许购买的最大数量
const MaxQuantity = 3

const (
	sendAttempts = 3
	sendBackoff  = 100 * time.Millisecond
)

var (
	// ErrSoldOut 表示库存不足。
	ErrSoldOut = errors.New("sold out")
	// ErrDuplicated 表示用户已抢购过该活动。
	ErrDuplicated = errors.New("already purchased")
	// ErrTooMany 表示单个请求的购买数量超过上限
	ErrTooMany = errors.New("too many items in one request")
)

// 面向接口编程。依赖倒置原则。
// StockStore 抽象库存存储，便于单元测试。
// StockStore：库存操作抽象，底层实现是Redis（Lua脚本原子扣库存+幂等判断）；单元测试可以写mock实现，不用启动真实Redis
type StockStore interface {
	SecKill(ctx context.Context, activityID, userID string, num int) (int64, error)
	GetStock(ctx context.Context, activityID string) (int64, error)
	Rollback(ctx context.Context, activityID, userID string, num int) error
}

// Producer 抽象消息发送，便于单元测试。
// 消息发送抽象，底层实现是Kafka；单元测试可以写mock实现，不用启动真实Kafka
type Producer interface {
	Send(ctx context.Context, topic string, key, value []byte) error
}

// SeckillService 编排库存扣减与异步下单。
type SeckillService struct {
	store    StockStore // 库存实现（Redis）
	producer Producer   // 消息生产者（Kafka）
	topic    string     // 下单消息发到哪个Kafka主题
	// 作用：同一个key在同一时间段内并发多次调用，只执行一次底层函数，所有
	// 并发调用共享同一个返回结果，防止缓存击穿
	sf singleflight.Group // 合并并发请求，防缓存击穿
}

// NewSeckillService 创建秒杀服务。
// 构造函数，外部注入依赖，而不是内部new，方便mock和切换实现
func NewSeckillService(store StockStore, producer Producer, topic string) *SeckillService {
	return &SeckillService{store: store, producer: producer, topic: topic}
}

// SecKill 原子扣库存后发送订单消息，返回订单 ID。
func (s *SeckillService) SecKill(ctx context.Context, activityID, userID string, num int) (string, error) {
	if num <= 0 {
		return "", fmt.Errorf("invalid quantity")
	}
	// 上限检查必须放在调用Redis之前：不合法的请求不应该占用一次脚本执行
	if num > MaxQuantity {
		return "", ErrTooMany
	}
	// 调用store.SecKill(Redis Lua脚本)原子做两件事
	// 1、判断该用户是否已经抢购（幂等）2、判断库存是否充足，充足则扣减库存
	remaining, err := s.store.SecKill(ctx, activityID, userID, num)
	if err != nil {
		return "", fmt.Errorf("deduct stock: %w", err)
	}
	switch remaining {
	case -1:
		return "", ErrSoldOut
	case -2:
		return "", ErrDuplicated
	}

	orderID := uuid.NewString()
	payload := fmt.Sprintf(`{"order_id":%q,"activity_id":%q,"user_id":%q,"quantity":%d}`,
		orderID, activityID, userID, num)

	// 先重试发送。瞬时抖动（连接闪断、leader 切换）重试即可恢复，
	// 不必动用回滚；只有重试耗尽才认为消息确实发不出去。
	err = retry.Do(ctx, sendAttempts, sendBackoff, func(c context.Context) error {
		return s.producer.Send(c, s.topic, []byte(orderID), []byte(payload))
	})
	if err == nil {
		return orderID, nil
	}

	// 补偿回滚：归还库存、移除已购标记。
	// 注意 ctx 此时可能已取消（客户端断开或超时），不能再用它做回滚，
	// 否则回滚也会被取消，库存就真的丢了。用独立 context 保证补偿执行。
	rbCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if rbErr := s.store.Rollback(rbCtx, activityID, userID, num); rbErr != nil {
		return "", fmt.Errorf("send order message: %w; rollback failed: %v", err, rbErr)
	}
	return "", fmt.Errorf("send order message: %w (stock rolled back)", err)
}

// GetStock 用 singleflight 合并同一活动的并发库存查询。
func (s *SeckillService) GetStock(ctx context.Context, activityID string) (int64, error) {
	// Do的第一个参数是合并的依据，相同依据的并发调用只会有一个真正执行，其余的等它的结果
	v, err, _ := s.sf.Do("stock:"+activityID, func() (any, error) {
		return s.store.GetStock(ctx, activityID)
	})
	if err != nil {
		return 0, fmt.Errorf("get stock: %w", err)
	}
	// Do返回的结果v是any类型
	stock, ok := v.(int64)
	if !ok {
		return 0, fmt.Errorf("unexpected stock type %T", v)
	}
	return stock, nil
}
