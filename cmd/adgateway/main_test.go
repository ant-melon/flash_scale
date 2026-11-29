package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"flash-sale/internal/ad/config"
)

// TestFallbackAdAlwaysAvailable 验证兜底广告非空，保证超时降级路径返回可用广告。
func TestFallbackAdAlwaysAvailable(t *testing.T) {
	if fallbackAd.GetAdId() == "" || fallbackAd.GetTitle() == "" || fallbackAd.GetLandingUrl() == "" {
		t.Fatal("fallback ad must have id, title and landing url")
	}
}

// TestDecideMissingParams 验证参数缺失直接返回 400，不触发下游调用。
func TestDecideMissingParams(t *testing.T) {
	gw := &adGateway{budget: 80 * time.Millisecond}
	req := httptest.NewRequest(http.MethodGet, "/api/ad", nil)
	w := httptest.NewRecorder()
	gw.decide(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

// TestLoadConfigDefaults 验证独立配置前缀下的默认值。
func TestLoadConfigDefaults(t *testing.T) {
	cfg := adconfig.Load()
	if cfg.GatewayAddr != ":8100" {
		t.Fatalf("gateway addr = %s, want :8100", cfg.GatewayAddr)
	}
	if cfg.KafkaTopic != "ad.events" {
		t.Fatalf("kafka topic = %s, want ad.events", cfg.KafkaTopic)
	}
	if cfg.DeadlineBudget <= 0 {
		t.Fatal("deadline budget must be positive")
	}
}
