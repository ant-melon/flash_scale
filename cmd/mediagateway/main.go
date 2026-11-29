// Command mediagateway 是媒体侧（壁纸 App）的广告入口。
// 它通过 AdPlatform 契约以 gRPC 调用广告平台侧的 adengine，带体验频控、
// 时延预算与兜底降级；事件回传走同一契约的 ReportEvent。
// 与平台侧 adgateway(:8100) 完全独立：独立端口 8200、独立 MEDIA_ 配置、独立 media:* key。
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

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/zeromicro/go-zero/core/discov"
	"github.com/zeromicro/go-zero/core/trace"
	"github.com/zeromicro/go-zero/zrpc"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"flash-sale/adplatform"
	mediaconfig "flash-sale/internal/media/config"
	mediaredis "flash-sale/internal/media/repository/redis"
	"flash-sale/internal/pkg/limiter"
	"flash-sale/internal/pkg/observability"
	"flash-sale/internal/pkg/response"
)

// platformClient 是生成的 AdPlatformClient 的最小子集，便于单测注入 fake。
type platformClient interface {
	GetAd(ctx context.Context, in *adplatform.GetAdReq, opts ...grpc.CallOption) (*adplatform.GetAdResp, error)
	ReportEvent(ctx context.Context, in *adplatform.ReportEventReq, opts ...grpc.CallOption) (*adplatform.ReportEventResp, error)
}

// freqLimiter 是媒体侧体验频控的最小接口。
type freqLimiter interface {
	AllowFrequency(ctx context.Context, uid, slot string, windowSec, limit int) (bool, error)
}

// fallbackCreative 是下游超时/错误/空结果时的自有兜底素材，保证展示位永不空白。
var fallbackCreative = adplatform.Creative{
	AdId: "fallback", Title: "兜底广告", LandingUrl: "https://example.com/fallback", Platform: "media",
}

type mediaGateway struct {
	client platformClient
	freq   freqLimiter
	cfg    mediaconfig.Config
	logger *zap.Logger
}

func main() {
	cfg := mediaconfig.Load()
	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer func() { _ = logger.Sync() }()

	if endpoint := os.Getenv("OTLP_ENDPOINT"); endpoint != "" {
		trace.StartAgent(trace.Config{Name: "mediagateway", Endpoint: endpoint, Sampler: 1.0, Batcher: "otlpgrpc"})
		defer trace.StopAgent()
	}

	client := zrpc.MustNewClient(newAdPlatformClientConf())
	platform := adplatform.NewAdPlatformClient(client.Conn())

	freqRepo, err := mediaredis.New(cfg.RedisAddr, cfg.RedisPassword)
	if err != nil {
		logger.Fatal("connect redis", zap.Error(err))
	}
	defer func() { _ = freqRepo.Close() }()

	gw := &mediaGateway{client: platform, freq: freqRepo, cfg: cfg, logger: logger}
	lim := limiter.NewIPLimiter(rate.Limit(2000), 4000, time.Minute)
	defer lim.Close()

	mux := http.NewServeMux()
	mux.Handle("GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}))
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.Handle("GET /api/media/ad", lim.Middleware(observability.Metrics(http.HandlerFunc(gw.decide))))
	mux.Handle("POST /api/media/event", lim.Middleware(observability.Metrics(http.HandlerFunc(gw.reportEvent))))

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
		logger.Info("mediagateway started", zap.String("addr", cfg.GatewayAddr), zap.Duration("budget", cfg.DeadlineBudget))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case err := <-errCh:
		logger.Fatal("mediagateway failed", zap.Error(err))
	case <-sigCh:
		logger.Info("shutdown signal received")
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("graceful shutdown failed", zap.Error(err))
	}
	logger.Info("mediagateway stopped")
}

// decide 是媒体取广告主链路：体验频控 → 80ms 预算内 RPC → 成功返回 / 失败兜底。
func (g *mediaGateway) decide(w http.ResponseWriter, r *http.Request) {
	slot := r.URL.Query().Get("slot")
	uid := r.URL.Query().Get("uid")
	if slot == "" || uid == "" {
		response.Fail(w, http.StatusBadRequest, 400, "missing slot or uid")
		return
	}

	// 体验频控在媒体侧做：与平台侧 ad:freq 是两套独立计数。
	// Redis 异常时 fail-open，避免存储故障导致整个展示位空白。
	allowed, err := g.freq.AllowFrequency(r.Context(), uid, slot, g.cfg.FreqWindowSec, g.cfg.FreqLimit)
	if err != nil {
		g.logger.Warn("media frequency check failed, fail-open", zap.Error(err))
	} else if !allowed {
		g.writeFallback(w, "freq_limit")
		return
	}

	// 时延预算从入口贯穿到 RPC；deadline 随 gRPC metadata 传到 adengine，
	// DecideLogic 内已有的 ctx.Err() 检查会自动中断。
	ctx, cancel := context.WithTimeout(r.Context(), g.cfg.DeadlineBudget)
	defer cancel()
	resp, err := g.client.GetAd(ctx, &adplatform.GetAdReq{
		Slot:      &adplatform.Slot{SlotId: slot, UserId: uid, Count: 1},
		MediaId:   g.cfg.MediaID,
		TimeoutMs: int32(g.cfg.DeadlineBudget.Milliseconds()),
	})
	if err == nil && len(resp.GetCreatives()) > 0 {
		response.OK(w, map[string]any{
			"ads":       resp.GetCreatives(),
			"trace_id":  resp.GetTraceId(),
			"platform":  resp.GetPlatform(),
			"fallback":  false,
			"budget_ms": g.cfg.DeadlineBudget.Milliseconds(),
		})
		return
	}

	reason := "no_candidate"
	if err != nil {
		switch status.Code(err) {
		case codes.DeadlineExceeded:
			reason = "timeout"
		default:
			reason = "decision_error"
		}
		g.logger.Warn("media ad decision degraded", zap.String("reason", reason), zap.Error(err))
	}
	g.writeFallback(w, reason)
}

// writeFallback 统一返回兜底广告，HTTP 始终 200，保证展示位可用性。
func (g *mediaGateway) writeFallback(w http.ResponseWriter, reason string) {
	// 注意：protobuf 消息含内部锁，不能按值拷贝，每次构造新实例。
	ad := &adplatform.Creative{
		AdId:       fallbackCreative.GetAdId(),
		Title:      g.cfg.FallbackTitle,
		LandingUrl: fallbackCreative.GetLandingUrl(),
		Platform:   fallbackCreative.GetPlatform(),
	}
	response.OK(w, map[string]any{
		"ads":       []*adplatform.Creative{ad},
		"trace_id":  uuid.NewString(),
		"platform":  "media",
		"fallback":  true,
		"reason":    reason,
		"budget_ms": g.cfg.DeadlineBudget.Milliseconds(),
	})
}

// reportEvent 接收 App 的曝光/点击事件，通过 AdPlatform.ReportEvent 回传平台。
// event_id 由服务端生成并随响应返回：网络重试时 App 必须复用它，才能保证幂等。
func (g *mediaGateway) reportEvent(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AdID      string `json:"ad_id"`
		SlotID    string `json:"slot_id"`
		UserID    string `json:"user_id"`
		EventType string `json:"event_type"`
		CreatedAt string `json:"created_at"`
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
	ctx, cancel := context.WithTimeout(r.Context(), g.cfg.DeadlineBudget)
	defer cancel()
	_, err := g.client.ReportEvent(ctx, &adplatform.ReportEventReq{
		EventId:   eventID,
		AdId:      req.AdID,
		SlotId:    req.SlotID,
		UserId:    req.UserID,
		EventType: req.EventType,
		CreatedAt: req.CreatedAt,
		MediaId:   g.cfg.MediaID,
	})
	if err != nil {
		g.logger.Error("report event failed", zap.String("event_id", eventID), zap.Error(err))
		response.Fail(w, http.StatusInternalServerError, 500, "internal error")
		return
	}
	response.OK(w, map[string]any{"event_id": eventID, "status": "queued"})
}

// newAdPlatformClientConf 与 adgateway / gateway 同构：dns/etcd/static 三模式。
func newAdPlatformClientConf() zrpc.RpcClientConf {
	conf := zrpc.RpcClientConf{Timeout: 500}
	switch env("MEDIA_DISCOVERY", "dns") {
	case "etcd":
		conf.Etcd = discov.EtcdConf{Hosts: splitEnv("ETCD_HOSTS", "127.0.0.1:2379"), Key: "adplatform.rpc"}
	case "static":
		conf.Endpoints = []string{env("MEDIA_ENGINE_ENDPOINT", "127.0.0.1:9100")}
	default:
		conf.Target = env("MEDIA_ENGINE_TARGET", "dns:///adengine:9100")
	}
	return conf
}

func splitEnv(key, fallback string) []string {
	raw := env(key, fallback)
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
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// 编译期确认生成的 client 满足本地窄接口。
var _ platformClient = (adplatform.AdPlatformClient)(nil)
