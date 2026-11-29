package service

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type fakeStore struct {
	secKill  func(ctx context.Context, activityID, userID string, num int) (int64, error)
	getStock func(ctx context.Context, activityID string) (int64, error)
}

func (f *fakeStore) SecKill(ctx context.Context, activityID, userID string, num int) (int64, error) {
	return f.secKill(ctx, activityID, userID, num)
}

func (f *fakeStore) GetStock(ctx context.Context, activityID string) (int64, error) {
	return f.getStock(ctx, activityID)
}

type fakeProducer struct {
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
	tests := []struct {
		name          string
		quantity      int
		stockResult   int64
		storeErr      error
		producerErr   error
		wantErr       error
		wantErrSubstr string
		wantOrder     bool
	}{
		{name: "success", quantity: 1, stockResult: 99, wantOrder: true},
		{name: "sold out", quantity: 1, stockResult: -1, wantErr: ErrSoldOut},
		{name: "duplicated", quantity: 1, stockResult: -2, wantErr: ErrDuplicated},
		{name: "invalid quantity", quantity: 0, wantErrSubstr: "invalid quantity"},
		{name: "store failure", quantity: 1, storeErr: errors.New("redis down"), wantErrSubstr: "deduct stock"},
		{name: "producer failure", quantity: 1, stockResult: 98, producerErr: errors.New("kafka down"), wantErrSubstr: "send order message"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &fakeStore{
				secKill: func(context.Context, string, string, int) (int64, error) {
					return tt.stockResult, tt.storeErr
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
	start := make(chan struct{})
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
