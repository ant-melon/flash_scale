// Command gameworker 消费开箱事件并幂等落库。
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

	"flash-sale/internal/game/config"
	"flash-sale/internal/game/repository/mysql"
	"flash-sale/internal/pkg/retry"
)

const (
	writeAttempts = 3
	writeBackoff  = 100 * time.Millisecond
)

type drawEvent struct {
	DrawID        string `json:"draw_id"`
	PrizeSeq      int    `json:"prize_seq"`
	PoolID        string `json:"pool_id"`
	UserID        string `json:"user_id"`
	PrizeID       string `json:"prize_id"`
	Rarity        string `json:"rarity"`
	PityTriggered bool   `json:"pity_triggered"`
	Seed          int64  `json:"seed"`
	CreatedAt     string `json:"created_at"`
}

type groupHandler struct {
	repo   *gamemysql.Repo
	logger *zap.Logger
}

func (h *groupHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (h *groupHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim 同步顺序处理：落库与统计都成功才标记 offset。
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
				return fmt.Errorf("consume draw event: %w", err)
			}
		}
	}
}

func (h *groupHandler) process(sess sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) error {
	var e drawEvent
	if err := json.Unmarshal(msg.Value, &e); err != nil {
		h.logger.Warn("invalid draw event, skip", zap.Error(err))
		sess.MarkMessage(msg, "")
		return nil
	}
	created := time.Now()
	if t, err := time.Parse(time.RFC3339, e.CreatedAt); err == nil {
		created = t
	}
	rec := gamemysql.DrawRecord{
		DrawID: e.DrawID, PrizeSeq: e.PrizeSeq, PoolID: e.PoolID, UserID: e.UserID,
		PrizeID: e.PrizeID, Rarity: e.Rarity,
		PityTriggered: e.PityTriggered, Seed: e.Seed, CreatedAt: created,
	}

	err := retry.Do(sess.Context(), writeAttempts, writeBackoff, func(ctx context.Context) error {
		inserted, err := h.repo.CreateDraw(ctx, rec)
		if err != nil {
			return err
		}
		// 只有真正插入的新记录才累加统计，重投不重复计数。
		// 注意：CreateDraw 与 UpsertStats 跨表非原子，若后者失败，重投时
		// CreateDraw 返回 inserted=false 会跳过统计 —— 这是已知限制，需事务解决。
		if inserted {
			return h.repo.UpsertStats(ctx, rec)
		}
		return nil
	})
	if err != nil {
		if sess.Context().Err() != nil {
			return nil
		}
		h.logger.Error("save draw failed after retries",
			zap.String("draw_id", e.DrawID), zap.Int("attempts", writeAttempts), zap.Error(err))
		return err
	}
	sess.MarkMessage(msg, "")
	return nil
}

func main() {
	cfg := config.Load()
	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer func() { _ = logger.Sync() }()

	repo, err := gamemysql.New(cfg.MySQLDSN)
	if err != nil {
		logger.Fatal("connect mysql", zap.Error(err))
	}
	defer func() { _ = repo.Close() }()

	client, err := sarama.NewConsumerGroup(cfg.KafkaBrokers, cfg.ConsumerGroup, consumerConfig())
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
			if err := client.Consume(ctx, []string{cfg.DrawTopic}, h); err != nil {
				logger.Error("consume failed", zap.Error(err))
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received, waiting for consume loop")
	wg.Wait()
	logger.Info("gameworker stopped")
}

func consumerConfig() *sarama.Config {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_1_0_0
	cfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	cfg.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	return cfg
}
