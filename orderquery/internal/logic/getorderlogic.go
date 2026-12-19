package logic

import (
	"context"
	"errors"
	"time"

	"flash-sale/order"
	"flash-sale/orderquery/internal/svc"

	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type GetOrderLogic struct { // 一个RPC方法对应一个Logic结构体
	ctx         context.Context
	svcCtx      *svc.ServiceContext
	logx.Logger // 潜入日志类型，可以直接写l.Errorf
}

func NewGetOrderLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetOrderLogic {
	return &GetOrderLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx), // 带上下文的日志器，同一次请求的日志会带上相同的追踪标识
	}
}

func (l *GetOrderLogic) GetOrder(in *order.GetOrderReq) (*order.GetOrderResp, error) {
	if in.GetOrderId() == "" {
		return nil, errors.New("empty order_id")
	}
	o, err := l.svcCtx.OrderRepo.GetOrder(l.ctx, in.GetOrderId())
	if err != nil {
		l.Errorf("get order %s: %v", in.GetOrderId(), err)
		return nil, status.Error(codes.Internal, "query order failed")
	}
	if o == nil {
		return nil, status.Error(codes.NotFound, "order not found")
	}
	return &order.GetOrderResp{
		OrderId:    o.ID,
		ActivityId: o.ActivityID,
		UserId:     o.UserID,
		Quantity:   int32(o.Quantity),
		Status:     int32(o.Status),
		CreatedAt:  o.CreatedAt.Format(time.RFC3339),
	}, nil
}
