package server

import (
	"context"
	"fmt"
	"time"

	"flash-sale/ad"
	"flash-sale/adengine/internal/logic"
	"flash-sale/adengine/internal/svc"
	"flash-sale/adplatform"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// platformSelf 是本自研平台的来源标识，媒体侧据此对账与比价。
const platformSelf = "self"

// AdPlatformServer 把平台内部能力包装成媒体侧契约。
// 它是手写的适配层：GetAd 直接复用 DecideLogic，不复制任何决策逻辑。
type AdPlatformServer struct {
	adplatform.UnimplementedAdPlatformServer
	svcCtx *svc.ServiceContext
}

func NewAdPlatformServer(svcCtx *svc.ServiceContext) *AdPlatformServer {
	return &AdPlatformServer{svcCtx: svcCtx}
}

// GetAd 复用现有 Decide 流水线（召回 → eCPM 粗排 → 频控 → 预算）。
// 真正的时延预算由 gRPC context 的 deadline 携带，DecideLogic 逐步检查 ctx.Err()。
func (s *AdPlatformServer) GetAd(ctx context.Context, in *adplatform.GetAdReq) (*adplatform.GetAdResp, error) {
	slot := in.GetSlot()
	if slot.GetSlotId() == "" || slot.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "slot_id and user_id required")
	}
	resp, err := logic.NewDecideLogic(ctx, s.svcCtx).Decide(&ad.DecideReq{
		SlotId: slot.GetSlotId(),
		UserId: slot.GetUserId(),
		Count:  slot.GetCount(),
	})
	if err != nil {
		// DecideLogic 返回的已是 gRPC status 错误，直接透传保留错误码。
		return nil, err
	}
	return &adplatform.GetAdResp{
		Creatives: mapCreatives(resp.GetAds()),
		TraceId:   resp.GetTraceId(),
		Platform:  platformSelf,
	}, nil
}

// ReportEvent 接收媒体侧回传的曝光/点击事件，写入 ad.events。
// 消息格式与 adgateway.reportEvent 完全一致，adworker 无需改动即可消费。
func (s *AdPlatformServer) ReportEvent(ctx context.Context, in *adplatform.ReportEventReq) (*adplatform.ReportEventResp, error) {
	if in.GetAdId() == "" || in.GetSlotId() == "" || in.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "ad_id, slot_id and user_id required")
	}
	if in.GetEventType() != "impression" && in.GetEventType() != "click" {
		return nil, status.Error(codes.InvalidArgument, "invalid event_type")
	}
	if err := ctx.Err(); err != nil {
		return nil, status.Error(codes.DeadlineExceeded, err.Error())
	}

	eventID := in.GetEventId()
	if eventID == "" {
		eventID = uuid.NewString()
	}
	payload := buildEventPayload(eventID, in)
	_, _, err := s.svcCtx.Producer.SendMessage(&sarama.ProducerMessage{
		Topic: s.svcCtx.Config.KafkaTopic,
		Key:   sarama.StringEncoder(eventID), // 幂等键做 Kafka key，保证同一事件落同一分区
		Value: sarama.StringEncoder(payload),
	})
	if err != nil {
		return nil, status.Error(codes.Internal, "send event failed")
	}
	return &adplatform.ReportEventResp{Accepted: true}, nil
}

// mapCreatives 是纯函数，便于单测验证字段映射。
// image_url 当前自研平台没有素材字段，留空由媒体侧兜底 URL 处理。
func mapCreatives(ads []*ad.Ad) []*adplatform.Creative {
	out := make([]*adplatform.Creative, 0, len(ads))
	for _, a := range ads {
		out = append(out, &adplatform.Creative{
			AdId:       a.GetAdId(),
			Title:      a.GetTitle(),
			LandingUrl: a.GetLandingUrl(),
			Ecpm:       a.GetEcpm(),
			Platform:   platformSelf,
		})
	}
	return out
}

// buildEventPayload 与 cmd/adgateway/main.go:reportEvent 的 JSON 字段保持一致。
func buildEventPayload(eventID string, in *adplatform.ReportEventReq) string {
	createdAt := in.GetCreatedAt()
	if createdAt == "" {
		createdAt = time.Now().UTC().Format(time.RFC3339)
	}
	return fmt.Sprintf(`{"event_id":%q,"ad_id":%q,"slot_id":%q,"user_id":%q,"event_type":%q,"created_at":%q}`,
		eventID, in.GetAdId(), in.GetSlotId(), in.GetUserId(), in.GetEventType(), createdAt)
}
