// Command order 消费订单消息并落库。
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

	"flash-sale/internal/config"
	"flash-sale/internal/pkg/workerpool"
	mysqlrepo "flash-sale/internal/repository/mysql"
)

type orderMessage struct {
	OrderID    string `json:"order_id"`
	ActivityID string `json:"activity_id"`
	UserID     string `json:"user_id"`
	Quantity   int    `json:"quantity"`
}

type groupHandler struct {
	repo   *mysqlrepo.Repo
	pool   *workerpool.Pool
	logger *zap.Logger
}

func (h *groupHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (h *groupHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim 把消息提交到 Worker Pool；只有落库成功才标记 offset。
// 失败时不标记，依赖消费者重投 + 数据库唯一键实现幂等。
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
				var o orderMessage
				if err := json.Unmarshal(m.Value, &o); err != nil {
					h.logger.Warn("invalid order message", zap.Error(err))
					sess.MarkMessage(m, "")
					return
				}
				err := h.repo.CreateOrder(ctx, mysqlrepo.Order{
					ID:         o.OrderID,
					ActivityID: o.ActivityID,
					UserID:     o.UserID,
					Quantity:   o.Quantity,
					Status:     1,
					CreatedAt:  time.Now(),
				})
				if err != nil {
					h.logger.Error("create order failed",
						zap.String("order_id", o.OrderID), zap.Error(err))
					return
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

	repo, err := mysqlrepo.New(cfg.MySQLDSN)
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
			if err := client.Consume(ctx, []string{cfg.KafkaTopic}, h); err != nil {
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
	logger.Info("order worker stopped")
}

func consumerConfig() *sarama.Config {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_1_0_0
	cfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	cfg.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	return cfg
}
