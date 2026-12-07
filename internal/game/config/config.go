// Package config 加载游戏域配置。所有环境变量前缀 GAME_，与其它系统隔离。
package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config 游戏域运行时配置。
type Config struct {
	Addr            string
	RedisAddr       string
	RedisPassword   string
	MySQLDSN        string
	KafkaBrokers    []string
	DrawTopic       string
	ConsumerGroup   string
	RateLimit       int
	Burst           int
	WorkerNum       int
	WorkerQueueSize int
	PityThreshold   int
	ShutdownTimeout time.Duration
}

// Load 从环境变量读取，缺失用本地默认值。
func Load() Config {
	return Config{
		Addr:            env("GAME_ADDR", ":8300"),
		RedisAddr:       env("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:   os.Getenv("REDIS_PASSWORD"),
		MySQLDSN:        env("MYSQL_DSN", "root:root@tcp(127.0.0.1:3306)/flash_sale?charset=utf8mb4&parseTime=true&loc=Local"),
		KafkaBrokers:    split(env("KAFKA_BROKERS", "127.0.0.1:9092")),
		DrawTopic:       env("GAME_DRAW_TOPIC", "game.draw"),
		ConsumerGroup:   env("GAME_CONSUMER_GROUP", "game-worker"),
		RateLimit:       envInt("RATE_LIMIT", 1000),
		Burst:           envInt("BURST", 2000),
		WorkerNum:       envInt("WORKER_NUM", 16),
		WorkerQueueSize: envInt("WORKER_QUEUE_SIZE", 160),
		PityThreshold:   envInt("GAME_PITY_THRESHOLD", 10),
		ShutdownTimeout: time.Duration(envInt("SHUTDOWN_TIMEOUT_SEC", 10)) * time.Second,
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
