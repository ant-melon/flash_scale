package workerpool

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestPool_ExecutesAllSubmittedJobs(t *testing.T) {
	p := New(context.Background(), 4, 64)
	var count atomic.Int64
	for i := 0; i < 100; i++ {
		if err := p.Submit(context.Background(), func(context.Context) {
			count.Add(1)
		}); err != nil {
			t.Fatalf("submit: %v", err)
		}
	}
	p.Close()
	if got := count.Load(); got != 100 {
		t.Fatalf("executed %d jobs, want 100", got)
	}
}

func TestPool_SubmitRespectsCanceledContext(t *testing.T) {
	p := New(context.Background(), 1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// 上下文取消时，Submit应该返回context.Canceled。errors.Is用于检查错误类型，这是Go的标准做法
	if err := p.Submit(ctx, func(context.Context) {}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	p.Close()
}

func TestPool_CloseStopsWorkersOnParentCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := New(ctx, 2, 2)
	cancel()
	done := make(chan struct{})
	// 检测卡死的常用写法：把操作放进协程，外面最多等待1秒，超时就判定失败
	go func() {
		p.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close blocked after parent cancel")
	}
}
