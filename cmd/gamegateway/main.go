// Command gamegateway 提供游戏抽奖入口：限流 + zrpc 调 gameengine + 发奖事件。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"strings"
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

type eventProducer interface {
	Send(ctx context.Context, topic string, key, value []byte) error
}

type gameGateway struct {
	client   game.GameEngineClient
	producer eventProducer
	topic    string
	logger   *zap.Logger
	budget   time.Duration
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
	producer, err := sarama.NewSyncProducer(cfg.KafkaBrokers, producerCfg)
	if err != nil {
		logger.Fatal("connect kafka", zap.Error(err))
	}
	defer func() { _ = producer.Close() }()
	kafkaProducer := &saramaAdapter{p: producer}

	gw := &gameGateway{
		client: gameClient, producer: kafkaProducer, topic: cfg.DrawTopic,
		logger: logger, budget: 80 * time.Millisecond,
	}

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
	logger.Info("gamegateway stopped")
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

	// 逐个结果异步发奖事件（Kafka）。落库由 gameworker 完成。
	now := time.Now().UTC().Format(time.RFC3339)
	for i, res := range resp.GetResults() {
		payload := drawPayload{
			DrawID: resp.GetDrawId(), PrizeSeq: i + 1,
			PoolID: req.PoolID, UserID: req.UserID,
			PrizeID: res.GetPrize().GetPrizeId(), Rarity: res.GetPrize().GetRarity(),
			PityTriggered: res.GetPityTriggered(), Seed: resp.GetSeed(), CreatedAt: now,
		}
		raw, _ := json.Marshal(payload)
		// 用 draw_id 作 key，保证同一批次落同一分区；失败不阻塞响应（异步语义）
		if err := g.producer.Send(context.Background(), g.topic, []byte(resp.GetDrawId()), raw); err != nil {
			g.logger.Warn("emit draw event failed", zap.String("draw_id", resp.GetDrawId()), zap.Error(err))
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
