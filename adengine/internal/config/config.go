package config

import "github.com/zeromicro/go-zero/zrpc"

type Config struct {
	zrpc.RpcServerConf
	RedisAddr     string `json:"RedisAddr"`
	RedisPassword string `json:"RedisPassword,optional"`
	FreqWindowSec int    `json:"FreqWindowSec"`
	FreqLimit     int    `json:"FreqLimit"`
	// AdPlatform.ReportEvent 用：事件写入 Kafka，交给现有 adworker 落库。
	KafkaBrokers []string `json:"KafkaBrokers"`
	KafkaTopic   string   `json:"KafkaTopic"`
}
