// Package mediaconfig 从环境变量加载媒体侧配置。
// 所有变量以 MEDIA_ 前缀，与广告平台侧 AD_、秒杀侧完全隔离。
package mediaconfig

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	GatewayAddr     string
	EngineTarget    string // dns 模式目标
	EngineEndpoint  string // static 模式直连地址
	DiscoveryMode   string // dns / etcd / static
	EtcdHosts       []string
	RedisAddr       string
	RedisPassword   string
	FreqWindowSec   int
	FreqLimit       int
	DeadlineBudget  time.Duration
	FallbackTitle   string
	MediaID         string
	ShutdownTimeout time.Duration
}

func Load() Config {
	return Config{
		GatewayAddr:     env("MEDIA_GATEWAY_ADDR", ":8200"),
		EngineTarget:    env("MEDIA_ENGINE_TARGET", "dns:///adengine:9100"),
		EngineEndpoint:  env("MEDIA_ENGINE_ENDPOINT", "127.0.0.1:9100"),
		DiscoveryMode:   env("MEDIA_DISCOVERY", "dns"),
		EtcdHosts:       split(env("ETCD_HOSTS", "127.0.0.1:2379")),
		RedisAddr:       env("MEDIA_REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:   os.Getenv("MEDIA_REDIS_PASSWORD"),
		FreqWindowSec:   envInt("MEDIA_FREQ_WINDOW_SEC", 3600),
		FreqLimit:       envInt("MEDIA_FREQ_LIMIT", 5),
		DeadlineBudget:  time.Duration(envInt("MEDIA_BUDGET_MS", 80)) * time.Millisecond,
		FallbackTitle:   env("MEDIA_FALLBACK_TITLE", "兜底广告"),
		MediaID:         env("MEDIA_ID", "wallpaper"),
		ShutdownTimeout: time.Duration(envInt("MEDIA_SHUTDOWN_TIMEOUT_SEC", 10)) * time.Second,
	}
}

func env(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	n, err := strconv.Atoi(os.Getenv(key))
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
