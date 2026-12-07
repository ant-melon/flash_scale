package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"flash-sale/game"
	"flash-sale/gameengine/internal/config"
	"flash-sale/gameengine/internal/server"
	"flash-sale/gameengine/internal/svc"

	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/core/trace"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var configFile = flag.String("f", "etc/game.yaml", "the config file")

func main() {
	flag.Parse()

	var c config.Config
	conf.MustLoad(*configFile, &c)
	// 环境变量覆盖，容器里连 redis:6379 而非 127.0.0.1
	if v := os.Getenv("REDIS_ADDR"); v != "" {
		c.RedisAddr = v
	}
	if v := os.Getenv("REDIS_PASSWORD"); v != "" {
		c.RedisPassword = v
	}
	if endpoint := os.Getenv("OTLP_ENDPOINT"); endpoint != "" {
		trace.StartAgent(trace.Config{Name: "gameengine", Endpoint: endpoint, Sampler: 1.0, Batcher: "otlpgrpc"})
		defer trace.StopAgent()
	}
	ctx := svc.NewServiceContext(c)

	// 启动时把内置奖池库存 seed 到 Redis（HSETNX 幂等，不覆盖运营调整）
	for _, poolID := range []string{"newbie-carnival"} {
		pool, err := game.GetPool(poolID)
		if err != nil {
			panic(err)
		}
		if err := ctx.GameRepo.InitPool(context.Background(), pool); err != nil {
			panic(fmt.Sprintf("seed pool %s: %v", poolID, err))
		}
	}

	s := zrpc.MustNewServer(c.RpcServerConf, func(grpcServer *grpc.Server) {
		game.RegisterGameEngineServer(grpcServer, server.NewGameEngineServer(ctx))

		if c.Mode == service.DevMode || c.Mode == service.TestMode {
			reflection.Register(grpcServer)
		}
	})
	defer s.Stop()

	fmt.Printf("Starting rpc server at %s...\n", c.ListenOn)
	s.Start()
}
