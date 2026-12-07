// Command gameworker 消费开箱事件并幂等落库。
package main

import (
	"context"
	"encoding/json"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"go.uber.org/zap"

	"flash-sale/internal/game/config"
	"flash-sale/internal/game/repository/mysql"
	"flash-sale/internal/pkg/workerpool"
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
	pool   *workerpool.Pool
	logger *zap.Logger
}

func (h *groupHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (h *groupHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim 提交给 Worker Pool；只有落库成功才 MarkMessage。
func (h *groupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case <-sess.Context().Done():
			return nil
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			m := msg
			if err := h.pool.Submit(sess.Context(), func(ctx context.Context) {
				var e drawEvent
				if err := json.Unmarshal(m.Value, &e); err != nil {
					h.logger.Warn("invalid draw event", zap.Error(err))
					sess.MarkMessage(m, "")
					return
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
				inserted, err := h.repo.CreateDraw(ctx, rec)
				if err != nil {
					h.logger.Error("create draw failed", zap.String("draw_id", e.DrawID), zap.Error(err))
					return
				}
				// 只有真正插入的新记录才累加统计，重投不重复计数
				if inserted {
					if err := h.repo.UpsertStats(ctx, rec); err != nil {
						h.logger.Error("upsert stats failed", zap.String("draw_id", e.DrawID), zap.Error(err))
						return // 不标记 offset，整条消息重投
					}
				}
				sess.MarkMessage(m, "")
			}); err != nil {
				return err
			}
		}
	}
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

	pool := workerpool.New(context.Background(), cfg.WorkerNum, cfg.WorkerQueueSize)
	defer pool.Close()

	client, err := sarama.NewConsumerGroup(cfg.KafkaBrokers, cfg.ConsumerGroup, consumerConfig())
	if err != nil {
		logger.Fatal("new consumer group", zap.Error(err))
	}
	defer func() { _ = client.Close() }()

	h := &groupHandler{repo: repo, pool: pool, logger: logger}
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
	logger.Info("shutdown signal received, waiting for in-flight jobs")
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
