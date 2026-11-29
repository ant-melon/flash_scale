package server

import (
	"context"
	"encoding/json"
	"testing"

	"flash-sale/ad"
	"flash-sale/adengine/internal/config"
	"flash-sale/adengine/internal/svc"
	"flash-sale/adplatform"

	"github.com/IBM/sarama"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeProducer struct {
	msgs []*sarama.ProducerMessage
	err  error
}

func (f *fakeProducer) SendMessage(msg *sarama.ProducerMessage) (int32, int64, error) {
	f.msgs = append(f.msgs, msg)
	return 0, int64(len(f.msgs)), f.err
}

func (f *fakeProducer) Close() error { return nil }

// protobuf 消息含内部锁，不能按值拷贝；用构造函数每次返回新指针。
func newReportEventReqForTest() *adplatform.ReportEventReq {
	return &adplatform.ReportEventReq{
		EventId: "evt-1", AdId: "ad-1", SlotId: "feed", UserId: "u1",
		EventType: "click", CreatedAt: "2026-01-01T00:00:00Z", MediaId: "wallpaper",
	}
}

func TestMapCreatives(t *testing.T) {
	got := mapCreatives([]*ad.Ad{{
		AdId: "ad-1", Title: "测试广告", LandingUrl: "https://example.com", Ecpm: 123,
	}})
	if len(got) != 1 {
		t.Fatalf("got %d creatives, want 1", len(got))
	}
	c := got[0]
	if c.GetAdId() != "ad-1" || c.GetTitle() != "测试广告" || c.GetLandingUrl() != "https://example.com" || c.GetEcpm() != 123 {
		t.Fatalf("field mapping wrong: %+v", c)
	}
	if c.GetPlatform() != platformSelf {
		t.Fatalf("platform = %q, want %q", c.GetPlatform(), platformSelf)
	}
	if c.GetImageUrl() != "" {
		t.Fatalf("image_url should be empty for now, got %q", c.GetImageUrl())
	}
}

func TestBuildEventPayload(t *testing.T) {
	payload := buildEventPayload("evt-1", newReportEventReqForTest())
	var m map[string]string
	if err := json.Unmarshal([]byte(payload), &m); err != nil {
		t.Fatalf("invalid payload json: %v", err)
	}
	for k, want := range map[string]string{
		"event_id": "evt-1", "ad_id": "ad-1", "slot_id": "feed",
		"user_id": "u1", "event_type": "click", "created_at": "2026-01-01T00:00:00Z",
	} {
		if m[k] != want {
			t.Errorf("%s = %q, want %q", k, m[k], want)
		}
	}
}

func TestReportEvent_UsesGivenEventID(t *testing.T) {
	producer := &fakeProducer{}
	s := NewAdPlatformServer(&svc.ServiceContext{
		Config:   config.Config{KafkaTopic: "ad.events"},
		Producer: producer,
	})
	resp, err := s.ReportEvent(context.Background(), newReportEventReqForTest())
	if err != nil || !resp.GetAccepted() {
		t.Fatalf("ReportEvent failed: resp=%v err=%v", resp, err)
	}
	if len(producer.msgs) != 1 {
		t.Fatalf("got %d messages, want 1", len(producer.msgs))
	}
	msg := producer.msgs[0]
	if msg.Topic != "ad.events" {
		t.Errorf("topic = %q, want ad.events", msg.Topic)
	}
	key, _ := msg.Key.Encode()
	if string(key) != "evt-1" {
		t.Errorf("kafka key = %q, want evt-1 (idempotency key must not be replaced)", string(key))
	}
}

func TestReportEvent_GeneratesEventIDWhenEmpty(t *testing.T) {
	producer := &fakeProducer{}
	s := NewAdPlatformServer(&svc.ServiceContext{
		Config:   config.Config{KafkaTopic: "ad.events"},
		Producer: producer,
	})
	req := newReportEventReqForTest()
	req.EventId = ""
	if _, err := s.ReportEvent(context.Background(), req); err != nil {
		t.Fatalf("ReportEvent failed: %v", err)
	}
	key, _ := producer.msgs[0].Key.Encode()
	if len(key) == 0 {
		t.Fatal("generated event_id must not be empty")
	}
}

func TestReportEvent_InvalidArgs(t *testing.T) {
	s := NewAdPlatformServer(&svc.ServiceContext{Producer: &fakeProducer{}})
	_, err := s.ReportEvent(context.Background(), &adplatform.ReportEventReq{EventType: "click"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("got code %v, want InvalidArgument", status.Code(err))
	}
}

func TestGetAd_InvalidArgs(t *testing.T) {
	s := NewAdPlatformServer(&svc.ServiceContext{})
	_, err := s.GetAd(context.Background(), &adplatform.GetAdReq{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("got code %v, want InvalidArgument", status.Code(err))
	}
}
