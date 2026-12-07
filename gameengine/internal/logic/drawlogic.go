package logic

import (
	"context"
	"fmt"

	"flash-sale/game"
	"flash-sale/gameengine/internal/svc"

	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type DrawLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewDrawLogic(ctx context.Context, svcCtx *svc.ServiceContext) *DrawLogic {
	return &DrawLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *DrawLogic) Draw(in *game.DrawReq) (*game.DrawResp, error) {
	if in.GetPoolId() == "" || in.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "pool_id and user_id required")
	}
	count := int(in.GetCount())
	if count < 1 || count > 10 {
		return nil, status.Error(codes.InvalidArgument, "count must be 1..10")
	}
	pool, err := game.GetPool(in.GetPoolId())
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}

	if err := l.ctx.Err(); err != nil {
		return nil, status.Error(codes.Canceled, "draw canceled")
	}
	res, err := l.svcCtx.GameRepo.Draw(l.ctx, pool, in.GetUserId(), count)
	if err != nil {
		l.Errorf("draw failed pool=%s user=%s: %v", in.GetPoolId(), in.GetUserId(), err)
		return nil, status.Error(codes.ResourceExhausted, fmt.Sprintf("draw failed: %v", err))
	}

	resp := &game.DrawResp{
		DrawId:    newDrawID(res.Seed, in.GetPoolId(), in.GetUserId()),
		Seed:      res.Seed,
		PityCount: res.PityCount,
	}
	// 奖品名称从配置回填，客户端只拿 ID 也能展示
	names := make(map[string]string, len(pool.Prizes))
	for _, p := range pool.Prizes {
		names[p.ID] = p.Name
	}
	for _, o := range res.Outcomes {
		resp.Results = append(resp.Results, &game.DrawResult{
			Prize: &game.Prize{
				PrizeId: o.PrizeID,
				Name:    names[o.PrizeID],
				Rarity:  o.Rarity,
			},
			PityTriggered: o.PityTriggered,
		})
	}
	return resp, nil
}
