// Package service 实现秒杀业务逻辑。
package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"
)

var (
	// ErrSoldOut 表示库存不足。
	ErrSoldOut = errors.New("sold out")
	// ErrDuplicated 表示用户已抢购过该活动。
	ErrDuplicated = errors.New("already purchased")
)

// StockStore 抽象库存存储，便于单元测试。
type StockStore interface {
	SecKill(ctx context.Context, activityID, userID string, num int) (int64, error)
	GetStock(ctx context.Context, activityID string) (int64, error)
}

// Producer 抽象消息发送，便于单元测试。
type Producer interface {
	Send(ctx context.Context, topic string, key, value []byte) error
}

// SeckillService 编排库存扣减与异步下单。
type SeckillService struct {
	store    StockStore
	producer Producer
	topic    string
	sf       singleflight.Group
}

// NewSeckillService 创建秒杀服务。
func NewSeckillService(store StockStore, producer Producer, topic string) *SeckillService {
	return &SeckillService{store: store, producer: producer, topic: topic}
}

// SecKill 原子扣库存后发送订单消息，返回订单 ID。
func (s *SeckillService) SecKill(ctx context.Context, activityID, userID string, num int) (string, error) {
	if num <= 0 {
		return "", fmt.Errorf("invalid quantity")
	}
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
	if err := s.producer.Send(ctx, s.topic, []byte(orderID), []byte(payload)); err != nil {
		return "", fmt.Errorf("send order message: %w", err)
	}
	return orderID, nil
}

// GetStock 用 singleflight 合并同一活动的并发库存查询，防止缓存击穿。
func (s *SeckillService) GetStock(ctx context.Context, activityID string) (int64, error) {
	v, err, _ := s.sf.Do("stock:"+activityID, func() (any, error) {
		return s.store.GetStock(ctx, activityID)
	})
	if err != nil {
		return 0, fmt.Errorf("get stock: %w", err)
	}
	stock, ok := v.(int64)
	if !ok {
		return 0, fmt.Errorf("unexpected stock type %T", v)
	}
	return stock, nil
}
