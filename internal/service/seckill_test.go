package service

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type fakeStore struct { // 假的库存存储
	secKill  func(ctx context.Context, activityID, userID string, num int) (int64, error)
	getStock func(ctx context.Context, activityID string) (int64, error)
	rollback func(ctx context.Context, activityID, userID string, num int) error
}

func (f *fakeStore) SecKill(ctx context.Context, activityID, userID string, num int) (int64, error) {
	return f.secKill(ctx, activityID, userID, num)
}

func (f *fakeStore) GetStock(ctx context.Context, activityID string) (int64, error) {
	return f.getStock(ctx, activityID)
}

func (f *fakeStore) Rollback(ctx context.Context, activityID, userID string, num int) error {
	if f.rollback == nil {
		return nil
	}
	return f.rollback(ctx, activityID, userID, num)
}

type fakeProducer struct { // 假的消息发送
	err      error
	messages []string
}

func (f *fakeProducer) Send(_ context.Context, _ string, _, value []byte) error {
	if f.err != nil {
		return f.err
	}
	f.messages = append(f.messages, string(value))
	return nil
}

func TestSeckillService_SecKill(t *testing.T) {
	var storeCalls atomic.Int64 // 记录假库存被调用了几次
	var rollbackCalls atomic.Int64
	tests := []struct {
		name            string
		quantity        int
		stockResult     int64
		storeErr        error
		producerErr     error
		wantErr         error
		wantErrSubstr   string
		wantOrder       bool
		wantNoStoreCall bool // 为 true 时，期望不发生库存调用
		wantRollback    bool // 消息发送失败时应触发补偿回滚
	}{
		{name: "success", quantity: 1, stockResult: 99, wantOrder: true},
		{name: "sold out", quantity: 1, stockResult: -1, wantErr: ErrSoldOut},
		{name: "duplicated", quantity: 1, stockResult: -2, wantErr: ErrDuplicated},
		{name: "invalid quantity", quantity: 0, wantErrSubstr: "invalid quantity", wantNoStoreCall: true},
		{name: "too many", quantity: MaxQuantity + 1, wantErr: ErrTooMany, wantNoStoreCall: true},
		{name: "store failure", quantity: 1, storeErr: errors.New("redis down"), wantErrSubstr: "deduct stock"},
		{name: "producer failure", quantity: 1, stockResult: 98, producerErr: errors.New("kafka down"), wantErrSubstr: "send order message", wantRollback: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			storeCalls.Store(0)
			rollbackCalls.Store(0)
			store := &fakeStore{
				secKill: func(context.Context, string, string, int) (int64, error) {
					storeCalls.Add(1)
					return tt.stockResult, tt.storeErr
				},
				rollback: func(context.Context, string, string, int) error {
					rollbackCalls.Add(1)
					return nil
				},
			}
			producer := &fakeProducer{err: tt.producerErr}
			svc := NewSeckillService(store, producer, "test.topic")

			orderID, err := svc.SecKill(context.Background(), "sku-1", "u-1", tt.quantity)

			switch {
			case tt.wantErr != nil:
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("err = %v, want %v", err, tt.wantErr)
				}
			case tt.wantErrSubstr != "":
				if err == nil || !strings.Contains(err.Error(), tt.wantErrSubstr) {
					t.Fatalf("err = %v, want substring %q", err, tt.wantErrSubstr)
				}
			default:
				if err != nil {
					t.Fatalf("unexpected err: %v", err)
				}
			}
			if tt.wantNoStoreCall && storeCalls.Load() != 0 {
				t.Fatalf("store called %d times, want 0", storeCalls.Load())
			}
			if tt.wantRollback && rollbackCalls.Load() != 1 {
				t.Fatalf("rollback called %d times, want 1", rollbackCalls.Load())
			}
			if !tt.wantRollback && rollbackCalls.Load() != 0 {
				t.Fatalf("rollback called %d times, want 0", rollbackCalls.Load())
			}

			if tt.wantOrder {
				if orderID == "" {
					t.Fatal("expected order id")
				}
				if len(producer.messages) != 1 {
					t.Fatalf("messages = %d, want 1", len(producer.messages))
				}
				if !strings.Contains(producer.messages[0], orderID) {
					t.Fatalf("message %q does not contain order id %q", producer.messages[0], orderID)
				}
			} else if len(producer.messages) != 0 {
				t.Fatalf("messages = %d, want 0", len(producer.messages))
			}
		})
	}
}

func TestSeckillService_GetStock_Singleflight(t *testing.T) {
	var callCount atomic.Int64
	store := &fakeStore{
		getStock: func(context.Context, string) (int64, error) {
			callCount.Add(1)
			// 让调用有可观测的重叠窗口，确保 singleflight 真正合并并发请求。
			time.Sleep(10 * time.Millisecond)
			return 100, nil
		},
	}
	svc := NewSeckillService(store, &fakeProducer{}, "test.topic")

	const n = 20
	start := make(chan struct{}) // 起跑信号
	done := make(chan int64, n)
	for i := 0; i < n; i++ {
		go func() {
			<-start
			v, _ := svc.GetStock(context.Background(), "sku-1")
			done <- v
		}()
	}
	close(start)
	for i := 0; i < n; i++ {
		if v := <-done; v != 100 {
			t.Fatalf("stock = %d, want 100", v)
		}
	}
	if got := callCount.Load(); got != 1 {
		t.Fatalf("store called %d times, want 1 (singleflight)", got)
	}
}
