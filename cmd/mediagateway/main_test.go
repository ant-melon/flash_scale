package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"flash-sale/adplatform"
	mediaconfig "flash-sale/internal/media/config"
)

type fakePlatformClient struct {
	getAdResp    *adplatform.GetAdResp
	getAdErr     error
	reportResp   *adplatform.ReportEventResp
	reportErr    error
	getAdCalled  int
	reportCalled int
	lastReport   *adplatform.ReportEventReq
}

func (f *fakePlatformClient) GetAd(context.Context, *adplatform.GetAdReq, ...grpc.CallOption) (*adplatform.GetAdResp, error) {
	f.getAdCalled++
	return f.getAdResp, f.getAdErr
}

func (f *fakePlatformClient) ReportEvent(_ context.Context, in *adplatform.ReportEventReq, _ ...grpc.CallOption) (*adplatform.ReportEventResp, error) {
	f.reportCalled++
	f.lastReport = in
	return f.reportResp, f.reportErr
}

type fakeFreq struct {
	allowed bool
	err     error
	called  int
}

func (f *fakeFreq) AllowFrequency(context.Context, string, string, int, int) (bool, error) {
	f.called++
	return f.allowed, f.err
}

func testGateway(client platformClient, freq freqLimiter) *mediaGateway {
	return &mediaGateway{
		client: client,
		freq:   freq,
		cfg: mediaconfig.Config{
			FreqWindowSec: 3600, FreqLimit: 5,
			DeadlineBudget: 80 * time.Millisecond,
			FallbackTitle:  "兜底广告", MediaID: "wallpaper",
		},
		logger: zap.NewNop(),
	}
}

func decodeData(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body struct {
		Data map[string]any `json:"data"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return body.Data
}

func TestDecide_Success(t *testing.T) {
	client := &fakePlatformClient{getAdResp: &adplatform.GetAdResp{
		Creatives: []*adplatform.Creative{{AdId: "ad-1", Platform: "self"}},
		TraceId:   "trace-1", Platform: "self",
	}}
	gw := testGateway(client, &fakeFreq{allowed: true})
	rec := httptest.NewRecorder()
	gw.decide(rec, httptest.NewRequest(http.MethodGet, "/api/media/ad?slot=feed&uid=u1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	data := decodeData(t, rec)
	if data["fallback"] != false || data["platform"] != "self" {
		t.Fatalf("unexpected response: %+v", data)
	}
	ads, ok := data["ads"].([]any)
	if !ok || len(ads) != 1 {
		t.Fatalf("ads = %v", data["ads"])
	}
}

func TestDecide_FallbackOnTimeout(t *testing.T) {
	client := &fakePlatformClient{getAdErr: status.Error(codes.DeadlineExceeded, "deadline")}
	gw := testGateway(client, &fakeFreq{allowed: true})
	rec := httptest.NewRecorder()
	gw.decide(rec, httptest.NewRequest(http.MethodGet, "/api/media/ad?slot=feed&uid=u1", nil))
	data := decodeData(t, rec)
	if rec.Code != http.StatusOK || data["fallback"] != true || data["reason"] != "timeout" {
		t.Fatalf("status=%d data=%+v", rec.Code, data)
	}
}

func TestDecide_FallbackOnFreqLimit(t *testing.T) {
	client := &fakePlatformClient{getAdResp: &adplatform.GetAdResp{}}
	freq := &fakeFreq{allowed: false}
	gw := testGateway(client, freq)
	rec := httptest.NewRecorder()
	gw.decide(rec, httptest.NewRequest(http.MethodGet, "/api/media/ad?slot=feed&uid=u1", nil))
	data := decodeData(t, rec)
	if data["fallback"] != true || data["reason"] != "freq_limit" {
		t.Fatalf("data=%+v", data)
	}
	if client.getAdCalled != 0 || freq.called != 1 {
		t.Fatalf("freq limit must short-circuit RPC: rpc=%d freq=%d", client.getAdCalled, freq.called)
	}
}

func TestDecide_FallbackOnDecisionError(t *testing.T) {
	client := &fakePlatformClient{getAdErr: status.Error(codes.Internal, "boom")}
	gw := testGateway(client, &fakeFreq{allowed: true})
	rec := httptest.NewRecorder()
	gw.decide(rec, httptest.NewRequest(http.MethodGet, "/api/media/ad?slot=feed&uid=u1", nil))
	data := decodeData(t, rec)
	if data["reason"] != "decision_error" {
		t.Fatalf("data=%+v", data)
	}
}

func TestReportEvent_GeneratesEventID(t *testing.T) {
	client := &fakePlatformClient{reportResp: &adplatform.ReportEventResp{Accepted: true}}
	gw := testGateway(client, &fakeFreq{allowed: true})
	body := `{"ad_id":"ad-1","slot_id":"feed","user_id":"u1","event_type":"click"}`
	rec := httptest.NewRecorder()
	gw.reportEvent(rec, httptest.NewRequest(http.MethodPost, "/api/media/event", strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	data := decodeData(t, rec)
	eventID, _ := data["event_id"].(string)
	if _, err := uuid.Parse(eventID); err != nil {
		t.Fatalf("invalid event_id %q: %v", eventID, err)
	}
	if client.lastReport == nil || client.lastReport.GetEventId() != eventID {
		t.Fatalf("RPC event_id mismatch: %+v", client.lastReport)
	}
	if data["status"] != "queued" {
		t.Fatalf("data=%+v", data)
	}
}

func TestReportEvent_RPCFailureReturns500(t *testing.T) {
	client := &fakePlatformClient{reportErr: status.Error(codes.Internal, "boom")}
	gw := testGateway(client, &fakeFreq{allowed: true})
	body := bytes.NewBufferString(`{"ad_id":"ad-1","slot_id":"feed","user_id":"u1","event_type":"click"}`)
	rec := httptest.NewRecorder()
	gw.reportEvent(rec, httptest.NewRequest(http.MethodPost, "/api/media/event", body))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
}

func TestReportEvent_InvalidEventType(t *testing.T) {
	gw := testGateway(&fakePlatformClient{}, &fakeFreq{})
	body := strings.NewReader(`{"ad_id":"ad-1","slot_id":"feed","user_id":"u1","event_type":"like"}`)
	rec := httptest.NewRecorder()
	gw.reportEvent(rec, httptest.NewRequest(http.MethodPost, "/api/media/event", body))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}
