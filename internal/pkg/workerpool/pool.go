// Package workerpool 提供带 context 取消能力的固定大小 Worker Pool。
package workerpool

import (
	"context"
	"sync"
)

// Job 是提交给 Worker Pool 的任务。
type Job func(ctx context.Context)

// Pool 由固定数量 worker 消费一个有界任务队列。
type Pool struct {
	jobs   chan Job
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
	once   sync.Once
}

// New 创建并启动 size 个 worker；父 ctx 取消时 worker 会退出。
func New(parent context.Context, size, queueSize int) *Pool {
	if size <= 0 {
		size = 1
	}
	if queueSize <= 0 {
		queueSize = size
	}
	ctx, cancel := context.WithCancel(parent)
	p := &Pool{
		jobs:   make(chan Job, queueSize),
		ctx:    ctx,
		cancel: cancel,
	}
	for i := 0; i < size; i++ {
		p.wg.Add(1)
		go p.worker()
	}
	return p
}

func (p *Pool) worker() {
	defer p.wg.Done()
	for {
		select {
		case <-p.ctx.Done():
			return
		case job, ok := <-p.jobs:
			if !ok {
				return
			}
			job(p.ctx)
		}
	}
}

// Submit 在队列有空位时提交任务；ctx 取消或池已停止时返回错误。
func (p *Pool) Submit(ctx context.Context, job Job) error {
	// 先做非阻塞检查，避免 select 在多路就绪时随机选中发送分支，
	// 导致调用方已取消的任务仍被提交。
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	select {
	case <-p.ctx.Done():
		return p.ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	case p.jobs <- job:
		return nil
	}
}

// Close 优雅停止：关闭任务队列，等待已提交任务执行完毕。
// 若父 ctx 已取消，未开始的任务会被丢弃，这是"取消即丢弃"语义。
func (p *Pool) Close() {
	p.once.Do(func() {
		close(p.jobs)
	})
	p.wg.Wait()
	p.cancel()
}
