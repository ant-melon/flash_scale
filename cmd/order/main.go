// Command order 消费订单消息并落库。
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

	"flash-sale/internal/config"
	"flash-sale/internal/pkg/retry"
	mysqlrepo "flash-sale/internal/repository/mysql"
)

const (
	writeAttempts = 3
	writeBackoff  = 100 * time.Millisecond
)

type orderMessage struct {
	OrderID    string `json:"order_id"`
	ActivityID string `json:"activity_id"`
	UserID     string `json:"user_id"`
	Quantity   int    `json:"quantity"`
}

type groupHandler struct {
	repo   *mysqlrepo.Repo
	logger *zap.Logger
}

// samara的ConsumerGroupHandler接口，需要实现Setup、Cleanup、ConsumeClaim三个方法。
// Setup：消费者组rebalance之后，开始消费前调用；这里不需要特殊逻辑，空实现
func (h *groupHandler) Setup(_ sarama.ConsumerGroupSession) error { return nil }

// Cleanup：rebalance结束、分区被回收时调用；这里不需要特殊逻辑，空实现
func (h *groupHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// rebalance：（重平衡）消费者组新增/下线实例、分区变更，Kafka重新分配分区给给个消费者

// ConsumeClaim 同步顺序处理每条消息：只有当前消息落库成功才标记 offset。
//
// 为什么不用 worker pool：
// 旧实现把消息丢进协程池并发落库，失败的那条不标记，但后面的消息成功时会
// MarkMessage 更大的 offset，sarama 只向前提交，失败消息就被永久跳过了。
// Kafka 的并发来自「多分区 —— 每个分区一个 ConsumeClaim」，单分区内本就该顺序处理，
// 才能保证 offset 与处理进度严格对齐。
//
// 落库失败先重试；重试耗尽则退出本轮 ConsumeClaim 并返回错误，
// sarama 触发 rebalance，从上次提交的 offset 重放 —— 此时失败消息之前的都已标记，
// 失败消息及之后未标记，重放安全（配合数据库唯一键幂等）。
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
				return fmt.Errorf("consume order message: %w", err)
			}
		}
	}
}

// process 处理单条消息，成功才 MarkMessage。
func (h *groupHandler) process(sess sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) error {
	var o orderMessage
	if err := json.Unmarshal(msg.Value, &o); err != nil {
		// 脏消息无法修复，跳过并标记，避免无限重试卡死整个分区
		h.logger.Warn("invalid order message, skip", zap.Error(err))
		sess.MarkMessage(msg, "")
		return nil
	}

	err := retry.Do(sess.Context(), writeAttempts, writeBackoff, func(ctx context.Context) error {
		// 重复投递时 CreateOrder 命中唯一键，repo 层当作幂等成功
		return h.repo.CreateOrder(ctx, mysqlrepo.Order{
			ID:         o.OrderID,
			ActivityID: o.ActivityID,
			UserID:     o.UserID,
			Quantity:   o.Quantity,
			Status:     1,
			CreatedAt:  time.Now(),
		})
	})
	if err != nil {
		// 会话取消属于正常关闭，不再向上报错误
		if sess.Context().Err() != nil {
			return nil
		}
		h.logger.Error("create order failed after retries",
			zap.String("order_id", o.OrderID), zap.Int("attempts", writeAttempts), zap.Error(err))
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

	repo, err := mysqlrepo.New(cfg.MySQLDSN)
	if err != nil {
		logger.Fatal("connect mysql", zap.Error(err))
	}
	defer func() { _ = repo.Close() }()

	// 创建sarama消费者组客户端，同一个消费组内的多个实例，分摊topic的分区
	client, err := sarama.NewConsumerGroup(cfg.KafkaBrokers, cfg.ConsumerGroup, consumerConfig())
	if err != nil {
		logger.Fatal("new consumer group", zap.Error(err))
	}
	defer func() { _ = client.Close() }()

	h := &groupHandler{repo: repo, logger: logger}
	// 监听退出信号`SIGINT（Ctrl+C）`、`SIGTERM（k8s pod优雅删除）`，收到信号 ctx 取消。
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			// client.Consume 会一直阻塞，直到收到退出信号
			// 它内部会循环拉取分区、调用ConsumeClaim
			// 发生rebalance、消费报错，Consume就返回；for循环自动重新调用Consume，自动重连消费（容错）
			if err := client.Consume(ctx, []string{cfg.KafkaTopic}, h); err != nil {
				logger.Error("consume failed", zap.Error(err))
			}
			// 当外部ctx（signal ctx）取消，退出循环
			if ctx.Err() != nil {
				return
			}
		}
	}()

	// 收到退出信号
	// client.Consume 感知ctx取消，退出消费循环，不再拉新消息
	<-ctx.Done()
	logger.Info("shutdown signal received, waiting for consume loop")
	// 同步处理：ConsumeClaim 感知 ctx 取消后会自然退出，wg 等待消费循环结束
	wg.Wait()
	logger.Info("order worker stopped")
}

func consumerConfig() *sarama.Config {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_1_0_0 // 和Kafka服务器通信使用的协议版本
	// 新消费者组第一次启动，只消费启动之后新产生的消息，不会从头消费历史积压消息
	// OffsetNewest: 只消费启动之后新产生的消息
	cfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	// 轮询分配策略，分区均匀分给组内消费者（对比range策略）
	cfg.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	return cfg
}
