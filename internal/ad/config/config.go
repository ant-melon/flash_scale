// Package adconfig 从环境变量加载广告系统配置。
// 所有变量以 AD_ 前缀，与秒杀系统配置完全隔离。
package adconfig

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config 是广告系统各服务共用的运行时配置。
type Config struct {
	GatewayAddr     string // adgateway HTTP 监听地址
	EngineTarget    string // adengine gRPC 目标（DNS/etcd/static 由 goctl 配置决定）
	RedisAddr       string
	RedisPassword   string
	MySQLDSN        string
	KafkaBrokers    []string
	KafkaTopic      string
	ConsumerGroup   string
	DeadlineBudget  time.Duration // 整条决策链路的时延预算
	FreqWindowSec   int
	FreqLimit       int
	WorkerNum       int
	WorkerQueueSize int
	ShutdownTimeout time.Duration
}

// Load 读取环境变量，缺省值面向本地开发。
func Load() Config {
	return Config{
		GatewayAddr:     env("AD_GATEWAY_ADDR", ":8100"),
		EngineTarget:    env("AD_ENGINE_TARGET", "dns:///adengine:9100"),
		RedisAddr:       env("AD_REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:   os.Getenv("AD_REDIS_PASSWORD"),
		MySQLDSN:        env("AD_MYSQL_DSN", "root:root@tcp(127.0.0.1:3306)/flash_sale?charset=utf8mb4&parseTime=true&loc=Local"),
		KafkaBrokers:    split(env("AD_KAFKA_BROKERS", "127.0.0.1:9092")),
		KafkaTopic:      env("AD_KAFKA_TOPIC", "ad.events"),
		ConsumerGroup:   env("AD_KAFKA_GROUP", "ad-worker"),
		DeadlineBudget:  time.Duration(envInt("AD_DEADLINE_MS", 80)) * time.Millisecond,
		FreqWindowSec:   envInt("AD_FREQ_WINDOW_SEC", 3600),
		FreqLimit:       envInt("AD_FREQ_LIMIT", 3),
		WorkerNum:       envInt("AD_WORKER_NUM", 8),
		WorkerQueueSize: envInt("AD_WORKER_QUEUE_SIZE", 80),
		ShutdownTimeout: time.Duration(envInt("AD_SHUTDOWN_TIMEOUT_SEC", 10)) * time.Second,
	}
}

func env(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func split(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
