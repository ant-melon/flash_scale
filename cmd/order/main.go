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

// samara的ConsumerGroupHandler接口，需要实现Setup、Cleanup、ConsumeClaim三个方法。
// Setup：消费者组rebalance之后，开始消费前调用；这里不需要特殊逻辑，空实现
func (h *groupHandler) Setup(_ sarama.ConsumerGroupSession) error { return nil }

// Cleanup：rebalance结束、分区被回收时调用；这里不需要特殊逻辑，空实现
func (h *groupHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// rebalance：（重平衡）消费者组新增/下线实例、分区变更，Kafka重新分配分区给给个消费者

// ConsumeClaim 把消息提交到 Worker Pool；只有落库成功才标记 offset。
// 失败时不标记，依赖消费者重投 + 数据库唯一键实现幂等。
func (h *groupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		// sess.Context().Done() 分区被回收（rebalance）的时候，这个ctx会取消，此时退出循环，停止消费当前分区
		// 会话的上下文被取消时退出，触发取消的情况有两种：Kafka重新分配分区，或者程序收到退出信号
		case <-sess.Context().Done():
			return nil
		// claim.Messages() 当前分配给这个消费者的分区消除channel，源源不断收到Kafka消息
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			// 拷贝指针，m和msg指向的是同一条消息
			m := msg
			// 把消费任务丢进协程池，而不是直接go func()，避免goroutine泄露
			// 好处：控制最大并发数，防止消息爆发瞬间无限创建goroutine，打满mysql连接
			// 如果队列满了，Submit会返回error，ConsumeClaim返回error，消费者组会触发rebalance
			if err := h.pool.Submit(sess.Context(), func(ctx context.Context) {
				var o orderMessage
				// 反序列化失败，属于脏消息，无法修复
				if err := json.Unmarshal(m.Value, &o); err != nil {
					h.logger.Warn("invalid order message", zap.Error(err))
					// 直接MarkMessage提交offset，跳过坏消息，否则这条消息会无限重试阻塞消费
					sess.MarkMessage(m, "")
					return
				}
				// 当消息重复投递（Kafka至少一次投递），再次CreateOrder会保唯一键冲突，repo层需要捕获这个冲突，视为幂等成功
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
				// 告诉sarama，这条消息已经处理完成，后续消费者组会在合适时机提交offset到Kafka
				// MarkMessage只是标记待提交，不是立刻提交offset；sarama消费者组会按配置定时批量提交offset，不是同步提交
				sess.MarkMessage(m, "")
			}); err != nil { // 协程池满了或者会话已结束，提交会失败，这时整个方法返回错误，客户端会重新开始一轮消费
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

	// 创建sarama消费者组客户端，同一个消费组内的多个实例，分摊topic的分区
	client, err := sarama.NewConsumerGroup(cfg.KafkaBrokers, cfg.ConsumerGroup, consumerConfig())
	if err != nil {
		logger.Fatal("new consumer group", zap.Error(err))
	}
	defer func() { _ = client.Close() }()

	h := &groupHandler{repo: repo, pool: pool, logger: logger}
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
	logger.Info("shutdown signal received, waiting for in-flight jobs")
	// 等待所有消息处理完成
	// pool.Close()会等待正在执行的订单落库任务全部跑完，才退出程序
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
