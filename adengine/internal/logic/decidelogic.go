package logic

import (
	"context"
	"sort"

	"flash-sale/ad"
	"flash-sale/adengine/internal/svc"

	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type DecideLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewDecideLogic(ctx context.Context, svcCtx *svc.ServiceContext) *DecideLogic {
	return &DecideLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

// Decide 执行广告决策流水线：召回 → 粗排(eCPM) → 频控 → 预算扣减。
// 每一步都检查 ctx，来自 gateway 的时延预算会在任一步超时时中断并返回 DeadlineExceeded。
func (l *DecideLogic) Decide(in *ad.DecideReq) (*ad.DecideResp, error) {
	if in.GetSlotId() == "" || in.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "slot_id and user_id required")
	}
	want := int(in.GetCount())
	if want <= 0 {
		want = 1
	}
	traceID := uuid.NewString()

	// 阶段 1：召回。ctx 中断时立即返回，不再做后续计算。
	if err := l.ctx.Err(); err != nil {
		return nil, status.Error(codes.DeadlineExceeded, err.Error())
	}
	candidates, err := l.svcCtx.AdRepo.Recall(l.ctx, in.GetSlotId(), want*4)
	if err != nil {
		l.Errorf("recall: %v", err)
		return nil, status.Error(codes.Internal, "recall failed")
	}

	// 阶段 2：粗排，按 eCPM = bid * ctr / 10000 降序。
	if err := l.ctx.Err(); err != nil {
		return nil, status.Error(codes.DeadlineExceeded, err.Error())
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].Bid*candidates[i].CTR > candidates[j].Bid*candidates[j].CTR
	})

	// 阶段 3：频控 + 预算扣减，逐个筛出可投放广告。
	cfg := l.svcCtx.Config
	selected := make([]*ad.Ad, 0, want)
	for _, c := range candidates {
		if err := l.ctx.Err(); err != nil {
			return nil, status.Error(codes.DeadlineExceeded, err.Error())
		}
		ok, err := l.svcCtx.AdRepo.AllowFrequency(l.ctx, in.GetUserId(), in.GetSlotId(), cfg.FreqWindowSec, cfg.FreqLimit)
		if err != nil {
			l.Errorf("frequency check: %v", err)
			continue
		}
		if !ok {
			continue
		}
		remain, err := l.svcCtx.AdRepo.ChargeBudget(l.ctx, c.ID, c.Bid)
		if err != nil {
			l.Errorf("charge budget: %v", err)
			continue
		}
		if remain < 0 {
			continue
		}
		ecpm := c.Bid * c.CTR / 10000
		selected = append(selected, &ad.Ad{
			AdId:       c.ID,
			Title:      c.Title,
			LandingUrl: c.LandingURL,
			Ecpm:       ecpm,
		})
		if len(selected) >= want {
			break
		}
	}

	// 频控/预算把候选筛空不是错误：返回空 ads，由 gateway 决定兜底。
	return &ad.DecideResp{Ads: selected, TraceId: traceID}, nil
}
