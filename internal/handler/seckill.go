// Package handler 提供秒杀相关的 HTTP Handler。
package handler

import (
	"encoding/json"
	"errors"
	"net/http"

	"flash-sale/internal/pkg/response"
	"flash-sale/internal/service"
)

type seckillRequest struct {
	ActivityID string `json:"activity_id"`
	UserID     string `json:"user_id"`
	Quantity   int    `json:"quantity"`
}

// SecKill 处理抢购请求。
func SecKill(svc *service.SeckillService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req seckillRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			response.Fail(w, http.StatusBadRequest, 400, "invalid json")
			return
		}
		if req.ActivityID == "" || req.UserID == "" || req.Quantity <= 0 {
			response.Fail(w, http.StatusBadRequest, 400, "invalid params")
			return
		}

		orderID, err := svc.SecKill(r.Context(), req.ActivityID, req.UserID, req.Quantity)
		switch {
		case errors.Is(err, service.ErrSoldOut):
			response.Fail(w, http.StatusOK, -1, "sold out")
			return
		case errors.Is(err, service.ErrDuplicated):
			response.Fail(w, http.StatusOK, -2, "already purchased")
			return
		case err != nil:
			response.Fail(w, http.StatusInternalServerError, 500, "internal error")
			return
		}
		response.OK(w, map[string]any{"order_id": orderID, "status": "queued"})
	}
}

// Stock 查询活动剩余库存。
func Stock(svc *service.SeckillService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		activityID := r.URL.Query().Get("activity_id")
		if activityID == "" {
			response.Fail(w, http.StatusBadRequest, 400, "missing activity_id")
			return
		}
		stock, err := svc.GetStock(r.Context(), activityID)
		if err != nil {
			response.Fail(w, http.StatusInternalServerError, 500, "internal error")
			return
		}
		response.OK(w, map[string]any{"activity_id": activityID, "stock": stock})
	}
}
