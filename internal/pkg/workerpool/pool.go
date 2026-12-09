// Package workerpool 提供带 context 取消能力的固定大小 Worker Pool。
package workerpool

import (
	"context"
	"sync"
)

// Job 是提交给 Worker Pool 的任务。
// 入参ctx，任务内部可以用这个ctx做超时、取消等操作。
type Job func(ctx context.Context)

// Pool 由固定数量 worker 消费一个有界任务队列。
type Pool struct {
	jobs   chan Job           // 任务队列，缓冲通道，存放待执行任务
	wg     sync.WaitGroup     // 等待所有worker退出。先 Add(1) 计数，每个 worker 退出时 Done() 减一，Wait() 在计数归零前一直阻塞。
	ctx    context.Context    // 池自己的上下文，用来通知所有worker退出
	cancel context.CancelFunc // 池自己的上下文取消函数，用来通知所有worker退出
	once   sync.Once          // 保证jobs channel只closed一次（重复close会panic）
}

// New 创建并启动 size 个 worker；父 ctx 取消时 worker 会退出。
func New(parent context.Context, size, queueSize int) *Pool {
	if size <= 0 {
		size = 1
	}
	if queueSize <= 0 {
		queueSize = size
	}
	// 基于父ctx创建池内部的可取消ctx
	// 父ctx 取消时，整个worker池也会跟着退出
	ctx, cancel := context.WithCancel(parent)
	p := &Pool{
		jobs:   make(chan Job, queueSize),
		ctx:    ctx,
		cancel: cancel,
	}
	// worker在New的时候全部启动好了，不是提交任务才创建goroutine，这就是协程池的核心
	// goreoutine复用，避免频繁创建销毁带来的开销
	for i := 0; i < size; i++ {
		p.wg.Add(1)   // Add(1) 必须写在 go 的前面，否则 worker 可能先执行了 Done()，计数变成负数而崩溃。
		go p.worker() // 带接收者的方法值，启动的协程知道自己属于哪个池
	}
	return p
}

func (p *Pool) worker() {
	// worker退出时，减少wg计数
	defer p.wg.Done()
	for {
		// select会随机选择一个case执行，如果多个case都满足，随机选择一个。
		// 如果池已被取消，而队列里还有任务，workder有可能直接退出而丢下任务
		select {
		// 父ctx取消时，worker退出
		// 池子被主动取消（父ctx取消），worker直接退出
		case <-p.ctx.Done():
			return
		case job, ok := <-p.jobs: // 从队列中获取任务
			if !ok { // 队列被关闭，说明池子被关闭了，worker退出
				return
			}
			// 拿到job，直接执行job，把池的ctx传给任务函数，如果池被关闭/取消，所有正在执行的任务能立刻感知并退出
			job(p.ctx)
		}
	}
}

// Submit 在队列有空位时提交任务；ctx 取消或池已停止时返回错误。
func (p *Pool) Submit(ctx context.Context, job Job) error {
	// 先做非阻塞检查，避免 select 在多路就绪时随机选中发送分支，（select的规则，多个case同时就绪时	，select会随机选择一个执行，而不是按照代码书写的顺序）
	// 导致调用方已取消的任务仍被提交。
	// 先判断调用方自己的ctx是不是已经取消了
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	select {
	case <-p.ctx.Done(): // worker池已经关闭/取消，返回池的错误
		return p.ctx.Err()
	case <-ctx.Done(): // 提交任务的调用方ctx取消
		return ctx.Err()
	// 队列满的时候，这个分支会阻塞，直播到有worker取走任务、腾出缓冲位置。
	// 这是一种压力保护：生产太快时，生产者会被迫慢下来
	// 在Kafka消费场景：队列打满，Submit阻塞，最终ConsumeClaim返回error，触发consumer rebalance
	// TODO：关闭后再提交任务可能导致程序崩溃。池关闭后通道已被关闭，此时往里发送会崩溃。目前的调用顺序下基本不会触发，但没有保证。
	case p.jobs <- job: // 队列还有空位，成功塞入任务，返回nil
		return nil
	}
}

// Close 优雅停止：关闭任务队列，等待已提交任务执行完毕。
// 若父 ctx 已取消，未开始的任务会被丢弃，这是"取消即丢弃"语义。
func (p *Pool) Close() {
	p.once.Do(func() {
		close(p.jobs) // 只执行一次。避免panic：close of closed channel
	})
	p.wg.Wait() // 阻塞等待所有worker协程退出
	p.cancel()  // 取消池内部ctx
}
