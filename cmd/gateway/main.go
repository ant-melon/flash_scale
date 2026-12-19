// Command gateway 提供统一入口：IP 限流 + 反向代理。
package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/zeromicro/go-zero/core/discov"
	"github.com/zeromicro/go-zero/core/trace"
	"github.com/zeromicro/go-zero/zrpc"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"flash-sale/internal/config"
	"flash-sale/internal/pkg/limiter"
	"flash-sale/internal/pkg/response"
	"flash-sale/order"
)

func main() {
	cfg := config.Load()
	// 网关链路追踪
	if endpoint := os.Getenv("OTLP_ENDPOINT"); endpoint != "" {
		trace.StartAgent(trace.Config{
			Name:     "gateway",
			Endpoint: endpoint,
			Sampler:  1.0,        // 采样率，0.0-1.0，1.0表示全量采样
			Batcher:  "otlpgrpc", // otlpgrpc传输：protobuf+gRPC，默认端口4317；otlphttp传输：端口4318，zipkin端口9411
		})
		defer trace.StopAgent()
	}

	target := env("SECKILL_TARGET", "http://127.0.0.1:8080") // 秒杀服务地址
	upstream, err := url.Parse(target)
	if err != nil {
		panic(err)
	}

	logger, err := zap.NewProduction() // 生产模式配置；NewDevelopment()开发模式
	if err != nil {
		panic(err)
	}
	defer func() { _ = logger.Sync() }() // 把日志缓冲区里还没刷到磁盘的日志强制刷到磁盘

	// 服务发现三种模式（同一份代码，环境变量切换）：
	//   dns    —— 默认。K8s Headless Service / Docker Compose 内置 DNS，P2C 负载均衡。
	//   etcd   —— 本地学习租约注册与 Watch 发现。
	//   static —— CI/单测直连单个实例，零依赖。
	rpcConf := newRPCClientConf()
	// 这里有两个行为
	// - 启动时会等待服务可达。最多等3秒，一个orderquery都连不上，网关直接退出。在Compose里，orderquery晚启动时，网关会先失败再自动启动，直到对方就绪
	// - 每次调用都有2秒上限。网关这边2秒超时，orderquery服务端默认也是2秒。网关的计时开始得更早，通常先超时，于是返回504
	rpcClient := zrpc.MustNewClient(rpcConf)
	orderClient := order.NewOrderQueryClient(rpcClient.Conn())
	// 代理转发请求时，会在X-Forwarded-For头的末尾添加客户端IP，用于链路追踪
	proxy := httputil.NewSingleHostReverseProxy(upstream)                          // 反向代理到8080                          // 反向代理到8080
	lim := limiter.NewIPLimiter(rate.Limit(cfg.RateLimit), cfg.Burst, time.Minute) // 限流器
	defer lim.Close()

	mux := http.NewServeMux()
	// 健康检查，用于K8s的存活探针，livenessProbe/readinessProbe用这个接口
	mux.Handle("GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}))
	// mux路由匹配顺序：精确匹配 > 前缀匹配，/api/order优先匹配，不会被/兜底覆盖
	mux.Handle("GET /api/order", lim.Middleware(orderHandler(logger, orderClient)))
	mux.Handle("/", lim.Middleware(proxy)) // 所有流量先过限流再转发

	addr := env("GATEWAY_ADDR", ":8000")
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second, // 安全配置，请求头读取超时
	}

	errCh := make(chan error, 1)
	go func() { // ListenAndServe是阻塞调用，所以需要用goroutine
		logger.Info("gateway started", zap.String("addr", addr), zap.String("upstream", target))
		// 阻塞调用，启动http服务
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	// 监听操作系统的终止信号，实现服务优雅退出，是Go后端服务、网关、Daemon程序的标准写法
	sigCh := make(chan os.Signal, 1)
	//`syscall.SIGINT`：`Ctrl + C` 触发；`syscall.SIGTERM`：`kill pid`、`docker stop`、k8s 删除 Pod 默认发送的信号（温柔终止信号）
	// `SIGKILL`（`kill -9`）无法捕获，程序直接被杀，走不到优雅关闭逻辑。
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM) // 订阅操作系统信号
	select {                                              // select阻塞，等待任意一个case执行
	case err := <-errCh:
		logger.Fatal("gateway failed", zap.Error(err))
	case <-sigCh:
		logger.Info("shutdown signal received")
	}

	// 收到SIGINT / SIGTERM信号之后，开始关闭服务
	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	// Shutdown会等待现有连接处理完成；如果超过ShutdownTimeout，ctx超时，Shutdown返回context.DeadlineExceeded，强制退出。
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("graceful shutdown failed", zap.Error(err))
	}
	logger.Info("gateway stopped")
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// newRPCClientConf 按 ORDER_QUERY_DISCOVERY 选择服务发现模式。
// 默认 dns：Headless Service 的 A 记录返回全部 Pod IP，go-zrpc 用 P2C+EWMA 选实例。
func newRPCClientConf() zrpc.RpcClientConf {
	conf := zrpc.RpcClientConf{Timeout: 2000}
	switch env("ORDER_QUERY_DISCOVERY", "dns") {
	case "etcd":
		conf.Etcd = discov.EtcdConf{
			Hosts: etcdHosts(),
			Key:   env("ORDER_QUERY_ETCD_KEY", "order.rpc"),
		}
	case "static":
		conf.Endpoints = []string{env("ORDER_QUERY_ENDPOINT", "127.0.0.1:9000")}
	default:
		// dns:/// 让 gRPC 解析器查 A 记录；Compose 用服务名，K8s 用 FQDN。
		conf.Target = env("ORDER_QUERY_TARGET", "dns:///orderquery:9000")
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

// orderHandler 把 gRPC 的 GetOrder 映射为 HTTP 响应。
// ctx 来自 r.Context()，超时由客户端 RpcClientConf.Timeout 控制。
// 构造handlrer的工厂函数
func orderHandler(logger *zap.Logger, client order.OrderQueryClient) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { // 闭包函数，注册到 http.ServerMux（路由上的handler）
		orderID := r.URL.Query().Get("order_id")
		if orderID == "" {
			response.Fail(w, http.StatusBadRequest, 400, "missing order_id")
			return
		}
		resp, err := client.GetOrder(r.Context(), &order.GetOrderReq{OrderId: orderID})
		if err != nil {
			switch status.Code(err) {
			case codes.NotFound:
				response.Fail(w, http.StatusOK, -3, "order not found")
			case codes.DeadlineExceeded:
				logger.Warn("order query timeout", zap.String("order_id", orderID))
				response.Fail(w, http.StatusGatewayTimeout, 504, "query timeout")
			default:
				logger.Error("order query failed", zap.String("order_id", orderID), zap.Error(err))
				response.Fail(w, http.StatusInternalServerError, 500, "internal error")
			}
			return
		}
		response.OK(w, map[string]any{
			"order_id":    resp.GetOrderId(),
			"activity_id": resp.GetActivityId(),
			"user_id":     resp.GetUserId(),
			"quantity":    resp.GetQuantity(),
			"status":      resp.GetStatus(),
			"created_at":  resp.GetCreatedAt(),
		})
	}
}
