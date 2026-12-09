// Package config 从环境变量加载服务配置，便于容器化部署。
package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config 是所有服务共用的运行时配置。
type Config struct {
	Addr            string
	RedisAddr       string
	RedisPassword   string
	MySQLDSN        string
	KafkaBrokers    []string
	KafkaTopic      string
	ConsumerGroup   string
	RateLimit       int
	Burst           int
	WorkerNum       int
	WorkerQueueSize int
	ShutdownTimeout time.Duration
	ActivityID      string // 启动时要初始话库存的活动ID
	InitStock       int    // 初始库存，0表示不初始化
}

// Load 从环境变量读取配置，缺失项使用本地开发默认值。
func Load() Config {
	return Config{
		Addr:            env("ADDR", ":8080"),
		RedisAddr:       env("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:   os.Getenv("REDIS_PASSWORD"),
		MySQLDSN:        env("MYSQL_DSN", "root:root@tcp(127.0.0.1:3306)/flash_sale?charset=utf8mb4&parseTime=true&loc=Local"),
		KafkaBrokers:    split(env("KAFKA_BROKERS", "127.0.0.1:9092")),
		KafkaTopic:      env("KAFKA_TOPIC", "seckill.orders"),
		ConsumerGroup:   env("KAFKA_GROUP", "order-worker"),
		RateLimit:       envInt("RATE_LIMIT", 1000),
		Burst:           envInt("BURST", 2000),
		WorkerNum:       envInt("WORKER_NUM", 16),         // 最大工作协程
		WorkerQueueSize: envInt("WORKER_QUEUE_SIZE", 160), // 等待队列长度
		ShutdownTimeout: time.Duration(envInt("SHUTDOWN_TIMEOUT_SEC", 10)) * time.Second,
		ActivityID:      env("ACTIVITY_ID", "sku-1"),
		InitStock:       envInt("INIT_STOCK", 0),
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
