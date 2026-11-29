// Command adgateway 提供广告请求入口：时延预算 + 降级兜底 + 事件上报。
// 与秒杀 gateway 完全独立：独立端口 8100、独立配置前缀 AD_、独立 gRPC 下游。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/zeromicro/go-zero/core/discov"
	"github.com/zeromicro/go-zero/core/trace"
	"github.com/zeromicro/go-zero/zrpc"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"flash-sale/ad"
	adconfig "flash-sale/internal/ad/config"
	"flash-sale/internal/pkg/limiter"
	"flash-sale/internal/pkg/observability"
	"flash-sale/internal/pkg/response"
)

// fallbackAd 是下游超时/不可用时返回的兜底广告，保证请求永不空手而归。
var fallbackAd = ad.Ad{
	AdId:       "fallback",
	Title:      "兜底广告",
	LandingUrl: "https://example.com/fallback",
	Ecpm:       0,
}

type adGateway struct {
	client   ad.AdEngineClient
	producer sarama.SyncProducer
	topic    string
	budget   time.Duration
	logger   *zap.Logger
}

func main() {
	cfg := adconfig.Load()
	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer func() { _ = logger.Sync() }()

	if endpoint := os.Getenv("OTLP_ENDPOINT"); endpoint != "" {
		trace.StartAgent(trace.Config{Name: "adgateway", Endpoint: endpoint, Sampler: 1.0, Batcher: "otlpgrpc"})
		defer trace.StopAgent()
	}

	client := zrpc.MustNewClient(newRPCClientConf())
	adClient := ad.NewAdEngineClient(client.Conn())

	producerCfg := sarama.NewConfig()
	producerCfg.Producer.Return.Successes = true
	producerCfg.Producer.RequiredAcks = sarama.WaitForAll
	producerCfg.Producer.Partitioner = sarama.NewHashPartitioner
	producer, err := sarama.NewSyncProducer(cfg.KafkaBrokers, producerCfg)
	if err != nil {
		logger.Fatal("connect kafka", zap.Error(err))
	}
	defer func() { _ = producer.Close() }()

	gw := &adGateway{client: adClient, producer: producer, topic: cfg.KafkaTopic, budget: cfg.DeadlineBudget, logger: logger}
	lim := limiter.NewIPLimiter(rate.Limit(2000), 4000, time.Minute)
	defer lim.Close()

	mux := http.NewServeMux()
	mux.Handle("GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}))
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.Handle("GET /api/ad", lim.Middleware(observability.Metrics(http.HandlerFunc(gw.decide))))
	mux.Handle("POST /api/ad/event", lim.Middleware(observability.Metrics(http.HandlerFunc(gw.reportEvent))))

	srv := &http.Server{
		Addr:              cfg.GatewayAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		logger.Info("adgateway started", zap.String("addr", cfg.GatewayAddr), zap.Duration("budget", cfg.DeadlineBudget))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case err := <-errCh:
		logger.Fatal("adgateway failed", zap.Error(err))
	case <-sigCh:
		logger.Info("shutdown signal received")
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("graceful shutdown failed", zap.Error(err))
	}
	logger.Info("adgateway stopped")
}

// decide 在时延预算内请求决策服务；任何超时/错误/空结果都降级到兜底广告。
func (g *adGateway) decide(w http.ResponseWriter, r *http.Request) {
	slot := r.URL.Query().Get("slot")
	uid := r.URL.Query().Get("uid")
	if slot == "" || uid == "" {
		response.Fail(w, http.StatusBadRequest, 400, "missing slot or uid")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), g.budget)
	defer cancel()

	resp, err := g.client.Decide(ctx, &ad.DecideReq{SlotId: slot, UserId: uid, Count: 1})
	if err == nil && len(resp.GetAds()) > 0 {
		response.OK(w, map[string]any{
			"ads":       resp.GetAds(),
			"trace_id":  resp.GetTraceId(),
			"fallback":  false,
			"budget_ms": g.budget.Milliseconds(),
		})
		return
	}
	// 降级：区分超时与其他错误，但都返回兜底广告，保证 SLA。
	code := "no_candidate"
	if err != nil {
		switch status.Code(err) {
		case codes.DeadlineExceeded:
			code = "timeout"
		default:
			code = "decision_error"
		}
		g.logger.Warn("ad decision degraded", zap.String("code", code), zap.Error(err))
	}
	response.OK(w, map[string]any{
		"ads":       []*ad.Ad{&fallbackAd},
		"trace_id":  uuid.NewString(),
		"fallback":  true,
		"reason":    code,
		"budget_ms": g.budget.Milliseconds(),
	})
}

// reportEvent 接收曝光/点击事件，异步写 Kafka；event_id 由服务端生成保证幂等。
func (g *adGateway) reportEvent(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AdID      string `json:"ad_id"`
		SlotID    string `json:"slot_id"`
		UserID    string `json:"user_id"`
		EventType string `json:"event_type"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		response.Fail(w, http.StatusBadRequest, 400, "invalid json")
		return
	}
	if req.EventType != "impression" && req.EventType != "click" {
		response.Fail(w, http.StatusBadRequest, 400, "invalid event_type")
		return
	}
	eventID := uuid.NewString()
	payload := fmt.Sprintf(`{"event_id":%q,"ad_id":%q,"slot_id":%q,"user_id":%q,"event_type":%q,"created_at":%q}`,
		eventID, req.AdID, req.SlotID, req.UserID, req.EventType, time.Now().UTC().Format(time.RFC3339))
	_, _, err := g.producer.SendMessage(&sarama.ProducerMessage{
		Topic: g.topic,
		Key:   sarama.StringEncoder(eventID),
		Value: sarama.StringEncoder(payload),
	})
	if err != nil {
		g.logger.Error("send ad event failed", zap.Error(err))
		response.Fail(w, http.StatusInternalServerError, 500, "internal error")
		return
	}
	response.OK(w, map[string]any{"event_id": eventID, "status": "queued"})
}

// newRPCClientConf 与秒杀 gateway 同构：dns/etcd/static 三模式。
func newRPCClientConf() zrpc.RpcClientConf {
	conf := zrpc.RpcClientConf{Timeout: 500}
	mode := env("AD_DISCOVERY", "dns")
	switch mode {
	case "etcd":
		conf.Etcd = discov.EtcdConf{Hosts: etcdHosts(), Key: "ad.rpc"}
	case "static":
		conf.Endpoints = []string{env("AD_ENGINE_ENDPOINT", "127.0.0.1:9100")}
	default:
		conf.Target = env("AD_ENGINE_TARGET", "dns:///adengine:9100")
	}
	return conf
}

func etcdHosts() []string {
	raw := env("ETCD_HOSTS", "127.0.0.1:2379")
	parts := strings.Split(raw, ",")
	hosts := make([]string, 0, len(parts))
	for _, h := range parts {
		if h = strings.TrimSpace(h); h != "" {
			hosts = append(hosts, h)
		}
	}
	return hosts
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
