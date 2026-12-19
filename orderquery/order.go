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

// -f用来指定配置文件，默认是ect/order.yaml
var configFile = flag.String("f", "etc/order.yaml", "the config file")

func main() {
	flag.Parse()

	var c config.Config
	conf.MustLoad(*configFile, &c) // 缺少必填项时程序直接退出，带默认值的项会自动补上
	// 环境变量优先，让同一份 YAML 同时适配本地（127.0.0.1）与容器（mysql:3306）。
	if dsn := os.Getenv("MYSQL_DSN"); dsn != "" {
		c.MySQLDSN = dsn
	}
	if c.Telemetry.Endpoint != "" {
		// 配置了链路追踪地址才启动，目前的配置文件没有这一项，所以不会执行
		trace.StartAgent(c.Telemetry)
		defer trace.StopAgent()
	}
	// 创建依赖，这里是连接Mysql
	ctx := svc.NewServiceContext(c)

	s := zrpc.MustNewServer(c.RpcServerConf, func(grpcServer *grpc.Server) {
		// 注册订单查询服务
		order.RegisterOrderQueryServer(grpcServer, server.NewOrderQueryServer(ctx))

		if c.Mode == service.DevMode || c.Mode == service.TestMode {
			// 注册反射服务，方便调试。允许命令后工具不读proto文件就能查看服务有哪些方法
			reflection.Register(grpcServer)
		}
	})
	defer s.Stop()

	// TODO：启动提示用的是Printf，项目其他地方用的是日志库，风格不统一
	fmt.Printf("Starting rpc server at %s...\n", c.ListenOn)
	s.Start()
}
