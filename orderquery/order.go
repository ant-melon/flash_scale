package main

import (
	"flag"
	"fmt"
	"os"

	"flash-sale/order"
	"flash-sale/orderquery/internal/config"
	"flash-sale/orderquery/internal/server"
	"flash-sale/orderquery/internal/svc"

	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/core/trace"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var configFile = flag.String("f", "etc/order.yaml", "the config file")

func main() {
	flag.Parse()

	var c config.Config
	conf.MustLoad(*configFile, &c)
	// 环境变量优先，让同一份 YAML 同时适配本地（127.0.0.1）与容器（mysql:3306）。
	if dsn := os.Getenv("MYSQL_DSN"); dsn != "" {
		c.MySQLDSN = dsn
	}
	if c.Telemetry.Endpoint != "" {
		trace.StartAgent(c.Telemetry)
		defer trace.StopAgent()
	}
	ctx := svc.NewServiceContext(c)

	s := zrpc.MustNewServer(c.RpcServerConf, func(grpcServer *grpc.Server) {
		order.RegisterOrderQueryServer(grpcServer, server.NewOrderQueryServer(ctx))

		if c.Mode == service.DevMode || c.Mode == service.TestMode {
			reflection.Register(grpcServer)
		}
	})
	defer s.Stop()

	fmt.Printf("Starting rpc server at %s...\n", c.ListenOn)
	s.Start()
}
