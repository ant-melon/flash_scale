package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"flash-sale/ad"
	"flash-sale/adengine/internal/config"
	"flash-sale/adengine/internal/server"
	"flash-sale/adengine/internal/svc"
	"flash-sale/adplatform"

	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/core/trace"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var configFile = flag.String("f", "etc/ad.yaml", "the config file")

func main() {
	flag.Parse()

	var c config.Config
	conf.MustLoad(*configFile, &c)
	// 环境变量覆盖，让同一份 YAML 适配本地与容器。
	if v := os.Getenv("AD_REDIS_ADDR"); v != "" {
		c.RedisAddr = v
	}
	if v := os.Getenv("AD_REDIS_PASSWORD"); v != "" {
		c.RedisPassword = v
	}
	if v := os.Getenv("AD_FREQ_LIMIT"); v != "" {
		var n int
		if _, err := fmt.Sscanf(v, "%d", &n); err == nil && n > 0 {
			c.FreqLimit = n
		}
	}
	if v := os.Getenv("AD_FREQ_WINDOW_SEC"); v != "" {
		var n int
		if _, err := fmt.Sscanf(v, "%d", &n); err == nil && n > 0 {
			c.FreqWindowSec = n
		}
	}
	// AdPlatform.ReportEvent 需要 Kafka；容器内用环境变量覆盖为 kafka:9092。
	if v := os.Getenv("AD_KAFKA_BROKERS"); v != "" {
		brokers := make([]string, 0)
		for _, b := range strings.Split(v, ",") {
			if b = strings.TrimSpace(b); b != "" {
				brokers = append(brokers, b)
			}
		}
		c.KafkaBrokers = brokers
	}
	if v := os.Getenv("AD_KAFKA_TOPIC"); v != "" {
		c.KafkaTopic = v
	}
	if endpoint := os.Getenv("OTLP_ENDPOINT"); endpoint != "" {
		trace.StartAgent(trace.Config{Name: "adengine", Endpoint: endpoint, Sampler: 1.0, Batcher: "otlpgrpc"})
		defer trace.StopAgent()
	}
	ctx := svc.NewServiceContext(c)
	defer ctx.Close()

	s := zrpc.MustNewServer(c.RpcServerConf, func(grpcServer *grpc.Server) {
		ad.RegisterAdEngineServer(grpcServer, server.NewAdEngineServer(ctx))
		// 同一个 grpc.Server 注册第二套 service：平台内部 Decide + 对媒体侧 AdPlatform 契约。
		adplatform.RegisterAdPlatformServer(grpcServer, server.NewAdPlatformServer(ctx))

		if c.Mode == service.DevMode || c.Mode == service.TestMode {
			reflection.Register(grpcServer)
		}
	})
	defer s.Stop()

	fmt.Printf("Starting rpc server at %s...\n", c.ListenOn)
	s.Start()
}
