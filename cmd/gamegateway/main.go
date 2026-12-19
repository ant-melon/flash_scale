// Command gamegateway 提供游戏抽奖入口：限流 + zrpc 调 gameengine + 异步发奖事件。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/zeromicro/go-zero/core/discov"
	"github.com/zeromicro/go-zero/core/trace"
	"github.com/zeromicro/go-zero/zrpc"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"flash-sale/game"
	gameconfig "flash-sale/internal/game/config"
	"flash-sale/internal/pkg/limiter"
	"flash-sale/internal/pkg/observability"
	"flash-sale/internal/pkg/response"
	"flash-sale/internal/pkg/retry"
)

const (
	eventQueueSize    = 1024
	eventSendTimeout  = 2 * time.Second
	eventSendAttempts = 3
	eventSendBackoff  = 100 * time.Millisecond
)

type drawPayload struct {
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

// drawEvent 待发送的发奖消息。key 用 draw_id，保证同一批次落同一分区。
type drawEvent struct {
	key   []byte
	value []byte
}

type eventProducer interface {
	Send(ctx context.Context, topic string, key, value []byte) error
}

type gameGateway struct {
	client     game.GameEngineClient
	producer   eventProducer
	topic      string
	logger     *zap.Logger
	budget     time.Duration
	events     chan drawEvent // 有界事件队列，解耦响应与 Kafka
	workerCtx  context.Context
	workerDone sync.WaitGroup
}

func main() {
	cfg := gameconfig.Load()
	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer func() { _ = logger.Sync() }()
	if endpoint := os.Getenv("OTLP_ENDPOINT"); endpoint != "" {
		trace.StartAgent(trace.Config{Name: "gamegateway", Endpoint: endpoint, Sampler: 1.0, Batcher: "otlpgrpc"})
		defer trace.StopAgent()
	}

	client := zrpc.MustNewClient(newRPCClientConf())
	gameClient := game.NewGameEngineClient(client.Conn())

	producerCfg := sarama.NewConfig()
	producerCfg.Producer.Return.Successes = true
	producerCfg.Producer.RequiredAcks = sarama.WaitForAll
	producerCfg.Producer.Partitioner = sarama.NewHashPartitioner
	// SendMessage 本身不接收 context，靠 sarama 的 Producer.Timeout 兜底，
	// 避免 Kafka 异常时单例发送永久阻塞 worker。
	producerCfg.Producer.Timeout = eventSendTimeout
	producer, err := sarama.NewSyncProducer(cfg.KafkaBrokers, producerCfg)
	if err != nil {
		logger.Fatal("connect kafka", zap.Error(err))
	}
	defer func() { _ = producer.Close() }()
	kafkaProducer := &saramaAdapter{p: producer}

	workerCtx, workerCancel := context.WithCancel(context.Background())
	gw := &gameGateway{
		client: gameClient, producer: kafkaProducer, topic: cfg.DrawTopic,
		logger: logger, budget: 80 * time.Millisecond,
		events: make(chan drawEvent, eventQueueSize), workerCtx: workerCtx,
	}
	gw.workerDone.Add(1)
	go gw.runEventWorker()

	lim := limiter.NewIPLimiter(rate.Limit(cfg.RateLimit), cfg.Burst, time.Minute)
	defer lim.Close()

	mux := http.NewServeMux()
	mux.Handle("GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}))
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.Handle("POST /api/game/draw", lim.Middleware(observability.Metrics(http.HandlerFunc(gw.draw))))
	mux.Handle("GET /api/game/pity", lim.Middleware(http.HandlerFunc(gw.pity)))

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		logger.Info("gamegateway started", zap.String("addr", cfg.Addr))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case err := <-errCh:
		logger.Fatal("server failed", zap.Error(err))
	case <-sigCh:
		logger.Info("shutdown signal received")
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("graceful shutdown failed", zap.Error(err))
	}

	// 先停 HTTP（不再有新事件入队），再关闭队列让 worker 把已入队的事件发完。
	close(gw.events)
	drained := make(chan struct{})
	go func() { gw.workerDone.Wait(); close(drained) }()
	select {
	case <-drained:
		logger.Info("draw events drained")
	case <-time.After(cfg.ShutdownTimeout):
		// 超过关闭预算仍排不空，强制取消重试，避免优雅关闭无限期卡住。
		workerCancel()
		<-drained
		logger.Warn("draw events drain timeout, forced stop")
	}
	logger.Info("gamegateway stopped")
}

// runEventWorker 单协程消费事件队列，串行发送。
// 用单 worker 的好处：与 Kafka 分区内有序、便于控制发送速率；
// 吞吐量由批量抽奖的事件数决定，发送失败不会阻塞 HTTP 响应。
func (g *gameGateway) runEventWorker() {
	defer g.workerDone.Done()
	for ev := range g.events {
		g.emitWithRetry(ev)
	}
}

// emitWithRetry 带超时 + 有限重试地发送单条事件。
// 每次尝试都用独立的带超时 context；saramaAdapter 在发送前检查 ctx，
// Producer.Timeout 限制单次 SendMessage 的最长阻塞时间。
func (g *gameGateway) emitWithRetry(ev drawEvent) {
	err := retry.Do(g.workerCtx, eventSendAttempts, eventSendBackoff, func(ctx context.Context) error {
		sendCtx, cancel := context.WithTimeout(ctx, eventSendTimeout)
		defer cancel()
		return g.producer.Send(sendCtx, g.topic, ev.key, ev.value)
	})
	if err != nil {
		// 重试耗尽仍失败：打印完整 payload，便于补偿任务或人工重放。
		// 彻底解决需「事务发件箱 outbox」落库后异步投递，这里保留学习级简化。
		g.logger.Error("emit draw event failed after retries",
			zap.String("draw_id", string(ev.key)),
			zap.String("payload", string(ev.value)),
			zap.Error(err))
	}
}

type drawRequest struct {
	PoolID string `json:"pool_id"`
	UserID string `json:"user_id"`
	Count  int32  `json:"count"`
}

func (g *gameGateway) draw(w http.ResponseWriter, r *http.Request) {
	var req drawRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		response.Fail(w, http.StatusBadRequest, 400, "invalid json")
		return
	}
	if req.PoolID == "" || req.UserID == "" {
		response.Fail(w, http.StatusBadRequest, 400, "pool_id and user_id required")
		return
	}
	if req.Count < 1 || req.Count > 10 {
		response.Fail(w, http.StatusBadRequest, 400, "count must be 1..10")
		return
	}

	// 时延预算贯穿整个 gRPC 调用，deadline 随 metadata 传到 gameengine
	ctx, cancel := context.WithTimeout(r.Context(), g.budget)
	defer cancel()

	resp, err := g.client.Draw(ctx, &game.DrawReq{
		PoolId: req.PoolID, UserId: req.UserID, Count: req.Count,
	})
	if err != nil {
		g.handleDrawError(w, r, err)
		return
	}

	// 抽奖结果已由 engine 落进 Redis，这里只负责把发奖事件入队，
	// 由后台 worker 异步投递 Kafka，不阻塞响应。
	now := time.Now().UTC().Format(time.RFC3339)
	for i, res := range resp.GetResults() {
		payload := drawPayload{
			DrawID: resp.GetDrawId(), PrizeSeq: i + 1,
			PoolID: req.PoolID, UserID: req.UserID,
			PrizeID: res.GetPrize().GetPrizeId(), Rarity: res.GetPrize().GetRarity(),
			PityTriggered: res.GetPityTriggered(), Seed: resp.GetSeed(), CreatedAt: now,
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			g.logger.Error("marshal draw event failed", zap.String("draw_id", resp.GetDrawId()), zap.Error(err))
			continue
		}
		select {
		case g.events <- drawEvent{key: []byte(resp.GetDrawId()), value: raw}:
		default:
			// 队列满：打印完整 payload，避免静默丢失（可据此人工/补偿重放）。
			g.logger.Error("draw event queue full, event dropped",
				zap.String("draw_id", resp.GetDrawId()), zap.String("payload", string(raw)))
		}
	}

	response.OK(w, map[string]any{
		"draw_id":    resp.GetDrawId(),
		"results":    resp.GetResults(),
		"pity_count": resp.GetPityCount(),
	})
}

func (g *gameGateway) handleDrawError(w http.ResponseWriter, r *http.Request, err error) {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.NotFound:
		response.Fail(w, http.StatusBadRequest, 400, err.Error())
	case codes.ResourceExhausted:
		response.Fail(w, http.StatusOK, -1, "pool sold out")
	case codes.DeadlineExceeded:
		g.logger.Warn("draw timeout", zap.Error(err))
		response.Fail(w, http.StatusGatewayTimeout, 504, "draw timeout")
	default:
		g.logger.Error("draw failed", zap.Error(err))
		response.Fail(w, http.StatusInternalServerError, 500, "internal error")
	}
}

func (g *gameGateway) pity(w http.ResponseWriter, r *http.Request) {
	poolID := r.URL.Query().Get("pool_id")
	userID := r.URL.Query().Get("user_id")
	if poolID == "" || userID == "" {
		response.Fail(w, http.StatusBadRequest, 400, "pool_id and user_id required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), g.budget)
	defer cancel()
	resp, err := g.client.GetPity(ctx, &game.GetPityReq{PoolId: poolID, UserId: userID})
	if err != nil {
		response.Fail(w, http.StatusInternalServerError, 500, "get pity failed")
		return
	}
	response.OK(w, map[string]any{
		"pool_id": poolID, "user_id": userID,
		"pity_count": resp.GetPityCount(), "threshold": resp.GetThreshold(),
	})
}

// newRPCClientConf 三模式服务发现：dns 默认 / etcd 学习 / static 兜底。
func newRPCClientConf() zrpc.RpcClientConf {
	conf := zrpc.RpcClientConf{Timeout: 2000}
	switch env("GAME_ENGINE_DISCOVERY", "dns") {
	case "etcd":
		conf.Etcd = discov.EtcdConf{
			Hosts: etcdHosts(),
			Key:   env("GAME_ENGINE_ETCD_KEY", "game.rpc"),
		}
	case "static":
		conf.Endpoints = []string{env("GAME_ENGINE_ENDPOINT", "127.0.0.1:9200")}
	default:
		conf.Target = env("GAME_ENGINE_TARGET", "dns:///gameengine:9200")
	}
	return conf
}

func etcdHosts() []string {
	raw := env("ETCD_HOSTS", "127.0.0.1:2379")
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, h := range parts {
		if h = strings.TrimSpace(h); h != "" {
			out = append(out, h)
		}
	}
	return out
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// saramaAdapter 让 *sarama.SyncProducer 满足 eventProducer 窄接口。
type saramaAdapter struct{ p sarama.SyncProducer }

func (a *saramaAdapter) Send(ctx context.Context, topic string, key, value []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, _, err := a.p.SendMessage(&sarama.ProducerMessage{
		Topic: topic, Key: sarama.ByteEncoder(key), Value: sarama.ByteEncoder(value),
	})
	return err
}
