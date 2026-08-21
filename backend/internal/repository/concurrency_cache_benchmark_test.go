package repository

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// BenchmarkAccountConcurrency 内存实现的槽位计数基准。
// 原基准用于对比 Redis SCAN 与有序集合两种远程实现；进程内化后只保留计数热路径本身。
func BenchmarkAccountConcurrency(b *testing.B) {
	for _, size := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("slots=%d", size), func(b *testing.B) {
			cache := NewConcurrencyCache(NewMemoryStore(), 15, 900)
			ctx := context.Background()
			accountID := time.Now().UnixNano()

			for i := 0; i < size; i++ {
				ok, err := cache.AcquireAccountSlot(ctx, accountID, size+1, fmt.Sprintf("req_%d", i))
				if err != nil || !ok {
					b.Fatalf("初始化槽位失败: ok=%v err=%v", ok, err)
				}
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := cache.GetAccountConcurrency(ctx, accountID); err != nil {
					b.Fatalf("获取并发数量失败: %v", err)
				}
			}
		})
	}
}
