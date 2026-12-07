package logic

import (
	"context"

	"flash-sale/game"
	"flash-sale/gameengine/internal/svc"

	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type GetPityLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewGetPityLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetPityLogic {
	return &GetPityLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *GetPityLogic) GetPity(in *game.GetPityReq) (*game.GetPityResp, error) {
	if in.GetPoolId() == "" || in.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "pool_id and user_id required")
	}
	pool, err := game.GetPool(in.GetPoolId())
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	count, err := l.svcCtx.GameRepo.GetPity(l.ctx, in.GetPoolId(), in.GetUserId())
	if err != nil {
		l.Errorf("get pity failed: %v", err)
		return nil, status.Error(codes.Internal, "get pity failed")
	}
	return &game.GetPityResp{PityCount: count, Threshold: pool.Threshold}, nil
}
