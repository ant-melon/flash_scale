package config

import "github.com/zeromicro/go-zero/zrpc"

type Config struct {
	zrpc.RpcServerConf
	RedisAddr     string `json:"RedisAddr"`
	RedisPassword string `json:"RedisPassword,optional"`
}
