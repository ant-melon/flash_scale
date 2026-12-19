// Package retry 提供带 context 取消能力的同步重试。
//
// 仅用于「失败即重试、成功即返回」的短操作（数据库写入、消息发送）。
// 退避采用线性递增，避免指数退避在有限次数下等待过久。
package retry

import (
	"context"
	"time"
)

// Do 最多执行 attempts 次 fn（含首次）。任一次成功即返回 nil；
// 全部失败返回最后一次错误；ctx 取消时立即返回 ctx.Err() 且不再重试。
//
// 第 i 次失败后的等待时间为 backoff*(i+1)，即 backoff、2*backoff、3*backoff...
// attempts < 1 时按 1 次处理。
func Do(ctx context.Context, attempts int, backoff time.Duration, fn func(context.Context) error) error {
	if attempts < 1 {
		attempts = 1
	}
	var lastErr error
	for i := 0; i < attempts; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		lastErr = fn(ctx)
		if lastErr == nil {
			return nil
		}
		if i == attempts-1 {
			break
		}
		timer := time.NewTimer(backoff * time.Duration(i+1))
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
	return lastErr
}
