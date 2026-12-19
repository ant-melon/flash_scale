// Command adworker 消费广告事件（曝光/点击）并幂等落库、聚合统计。
// 与秒杀 order worker 完全独立：独立 topic、独立 consumer group、独立表。
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"go.uber.org/zap"

	adconfig "flash-sale/internal/ad/config"
	admysql "flash-sale/internal/ad/repository/mysql"
	"flash-sale/internal/pkg/retry"
)

const (
	writeAttempts = 3
	writeBackoff  = 100 * time.Millisecond
)

type adEvent struct {
	EventID   string `json:"event_id"`
	AdID      string `json:"ad_id"`
	SlotID    string `json:"slot_id"`
	UserID    string `json:"user_id"`
	EventType string `json:"event_type"`
	CreatedAt string `json:"created_at"`
}

type groupHandler struct {
	repo   *admysql.Repo
	logger *zap.Logger
}

func (h *groupHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (h *groupHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim 同步顺序处理：只有幂等写入成功才标记 offset。
// 不用 worker pool 的原因见 cmd/order/main.go：并发落库会让失败消息被后续
// 成功的 MarkMessage 越过，造成永久丢失。并发由多分区提供。
func (h *groupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case <-sess.Context().Done():
			return nil
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			if err := h.process(sess, msg); err != nil {
				return fmt.Errorf("consume ad event: %w", err)
			}
		}
	}
}

func (h *groupHandler) process(sess sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) error {
	var e adEvent
	if err := json.Unmarshal(msg.Value, &e); err != nil {
		h.logger.Warn("invalid ad event, skip", zap.Error(err))
		sess.MarkMessage(msg, "")
		return nil
	}
	createdAt, err := time.Parse(time.RFC3339, e.CreatedAt)
	if err != nil {
		createdAt = time.Now()
	}
	err = retry.Do(sess.Context(), writeAttempts, writeBackoff, func(ctx context.Context) error {
		return h.repo.SaveEvent(ctx, admysql.Event{
			EventID: e.EventID, AdID: e.AdID, SlotID: e.SlotID,
			UserID: e.UserID, EventType: e.EventType, CreatedAt: createdAt,
		})
	})
	if err != nil {
		if sess.Context().Err() != nil {
			return nil
		}
		h.logger.Error("save ad event failed after retries",
			zap.String("event_id", e.EventID), zap.Int("attempts", writeAttempts), zap.Error(err))
		return err
	}
	sess.MarkMessage(msg, "")
	return nil
}

func main() {
	cfg := adconfig.Load()
	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer func() { _ = logger.Sync() }()

	repo, err := admysql.New(cfg.MySQLDSN)
	if err != nil {
		logger.Fatal("connect mysql", zap.Error(err))
	}
	defer func() { _ = repo.Close() }()

	consumerCfg := sarama.NewConfig()
	consumerCfg.Version = sarama.V2_1_0_0
	consumerCfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	consumerCfg.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	client, err := sarama.NewConsumerGroup(cfg.KafkaBrokers, cfg.ConsumerGroup, consumerCfg)
	if err != nil {
		logger.Fatal("new consumer group", zap.Error(err))
	}
	defer func() { _ = client.Close() }()

	h := &groupHandler{repo: repo, logger: logger}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			if err := client.Consume(ctx, []string{cfg.KafkaTopic}, h); err != nil {
				logger.Error("consume ad events failed", zap.Error(err))
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received, waiting for consume loop")
	wg.Wait()
	logger.Info("adworker stopped")
}
