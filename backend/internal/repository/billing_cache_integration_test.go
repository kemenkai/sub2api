package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 注：原文件基于真实 Redis（IntegrationRedisSuite）编写，缓存实现切换为进程内
// 内存后改为直接实例化 NewBillingCache(NewMemoryStore()) 测语义。
// 两类原有用例不再适用并已移除：
//   - TTL 内省（rdb.TTL/AssertTTLWithin）：内存底座不提供 TTL 读取接口
//   - cancelled context 报错传播：进程内实现不感知 ctx（与其他内存缓存一致）

func TestBillingCacheUserBalance(t *testing.T) {
	t.Run("missing_key_returns_miss_error", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		_, err := cache.GetUserBalance(context.Background(), 1)
		require.ErrorIs(t, err, errBillingCacheMiss, "expected miss error for missing balance key")
	})

	t.Run("deduct_on_nonexistent_is_noop", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		ctx := context.Background()

		require.NoError(t, cache.DeductUserBalance(ctx, 1, 1), "DeductUserBalance should not error")

		_, err := cache.GetUserBalance(ctx, 1)
		require.ErrorIs(t, err, errBillingCacheMiss, "expected missing key after deduct on non-existent")
	})

	t.Run("set_and_get", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		ctx := context.Background()

		require.NoError(t, cache.SetUserBalance(ctx, 2, 10.5), "SetUserBalance")

		got, err := cache.GetUserBalance(ctx, 2)
		require.NoError(t, err, "GetUserBalance")
		require.Equal(t, 10.5, got, "balance mismatch")
	})

	t.Run("deduct_reduces_balance", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		ctx := context.Background()

		require.NoError(t, cache.SetUserBalance(ctx, 3, 10.5), "SetUserBalance")
		require.NoError(t, cache.DeductUserBalance(ctx, 3, 2.25), "DeductUserBalance")

		got, err := cache.GetUserBalance(ctx, 3)
		require.NoError(t, err, "GetUserBalance after deduct")
		require.Equal(t, 8.25, got, "deduct mismatch")
	})

	t.Run("invalidate_removes_key", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		ctx := context.Background()

		require.NoError(t, cache.SetUserBalance(ctx, 100, 50.0), "SetUserBalance")

		got, err := cache.GetUserBalance(ctx, 100)
		require.NoError(t, err)
		require.Equal(t, 50.0, got)

		require.NoError(t, cache.InvalidateUserBalance(ctx, 100), "InvalidateUserBalance")

		_, err = cache.GetUserBalance(ctx, 100)
		require.ErrorIs(t, err, errBillingCacheMiss, "expected miss after invalidate")
	})
}

// TestBillingCacheDeductUserBalanceConcurrent 扣费原子性：并发扣费总额必须精确。
func TestBillingCacheDeductUserBalanceConcurrent(t *testing.T) {
	cache := NewBillingCache(NewMemoryStore())
	ctx := context.Background()

	require.NoError(t, cache.SetUserBalance(ctx, 7, 1000.0))

	const goroutines = 50
	done := make(chan struct{}, goroutines)
	for range goroutines {
		go func() {
			defer func() { done <- struct{}{} }()
			require.NoError(t, cache.DeductUserBalance(ctx, 7, 1.0))
		}()
	}
	for range goroutines {
		<-done
	}

	got, err := cache.GetUserBalance(ctx, 7)
	require.NoError(t, err)
	require.Equal(t, 950.0, got, "concurrent deductions must not lose updates")
}

func TestBillingCacheSubscriptionCache(t *testing.T) {
	t.Run("missing_key_returns_miss_error", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		_, err := cache.GetSubscriptionCache(context.Background(), 10, 20)
		require.ErrorIs(t, err, errBillingCacheMiss, "expected miss error for missing subscription key")
	})

	t.Run("update_usage_on_nonexistent_is_noop", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		ctx := context.Background()

		require.NoError(t, cache.UpdateSubscriptionUsage(ctx, 11, 21, 1.0), "UpdateSubscriptionUsage should not error")

		_, err := cache.GetSubscriptionCache(ctx, 11, 21)
		require.ErrorIs(t, err, errBillingCacheMiss, "expected missing subscription key after UpdateSubscriptionUsage on non-existent")
	})

	t.Run("set_and_get", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		ctx := context.Background()

		data := &service.SubscriptionCacheData{
			Status:       "active",
			ExpiresAt:    time.Now().Add(1 * time.Hour),
			DailyUsage:   1.0,
			WeeklyUsage:  2.0,
			MonthlyUsage: 3.0,
			Version:      7,
		}
		require.NoError(t, cache.SetSubscriptionCache(ctx, 12, 22, data), "SetSubscriptionCache")

		gotSub, err := cache.GetSubscriptionCache(ctx, 12, 22)
		require.NoError(t, err, "GetSubscriptionCache")
		require.Equal(t, "active", gotSub.Status)
		require.Equal(t, int64(7), gotSub.Version)
		require.Equal(t, 1.0, gotSub.DailyUsage)
	})

	t.Run("update_usage_increments_all_fields", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		ctx := context.Background()

		data := &service.SubscriptionCacheData{
			Status:       "active",
			ExpiresAt:    time.Now().Add(1 * time.Hour),
			DailyUsage:   1.0,
			WeeklyUsage:  2.0,
			MonthlyUsage: 3.0,
			Version:      1,
		}
		require.NoError(t, cache.SetSubscriptionCache(ctx, 13, 23, data), "SetSubscriptionCache")

		require.NoError(t, cache.UpdateSubscriptionUsage(ctx, 13, 23, 0.5), "UpdateSubscriptionUsage")

		gotSub, err := cache.GetSubscriptionCache(ctx, 13, 23)
		require.NoError(t, err, "GetSubscriptionCache after update")
		require.Equal(t, 1.5, gotSub.DailyUsage)
		require.Equal(t, 2.5, gotSub.WeeklyUsage)
		require.Equal(t, 3.5, gotSub.MonthlyUsage)
	})

	t.Run("invalidate_removes_key", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		ctx := context.Background()

		data := &service.SubscriptionCacheData{
			Status:       "active",
			ExpiresAt:    time.Now().Add(1 * time.Hour),
			DailyUsage:   1.0,
			WeeklyUsage:  2.0,
			MonthlyUsage: 3.0,
			Version:      1,
		}
		require.NoError(t, cache.SetSubscriptionCache(ctx, 101, 10, data), "SetSubscriptionCache")

		_, err := cache.GetSubscriptionCache(ctx, 101, 10)
		require.NoError(t, err, "expected subscription key to exist")

		require.NoError(t, cache.InvalidateSubscriptionCache(ctx, 101, 10), "InvalidateSubscriptionCache")

		_, err = cache.GetSubscriptionCache(ctx, 101, 10)
		require.ErrorIs(t, err, errBillingCacheMiss, "expected miss after invalidate")
	})

	t.Run("missing_status_returns_parsing_error", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		// 直接写入缺 status 字段的 hash（同包内可直接操作内部存储）
		raw, ok := cache.(*billingCache)
		require.True(t, ok)
		raw.hashes.setFields(billingSubKey(102, 11), map[string]string{
			"expires_at":    "1800000000",
			"daily_usage":   "1",
			"weekly_usage":  "2",
			"monthly_usage": "3",
			"version":       "1",
		}, time.Minute)

		_, err := cache.GetSubscriptionCache(context.Background(), 102, 11)
		require.Error(t, err, "expected error for missing status field")
		require.NotErrorIs(t, err, errBillingCacheMiss, "expected parsing error, not a miss")
		require.Equal(t, "invalid cache: missing status", err.Error())
	})
}

func TestBillingCacheAPIKeyRateLimit(t *testing.T) {
	ctx := context.Background()

	t.Run("missing_key_returns_miss_error", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		_, err := cache.GetAPIKeyRateLimit(ctx, 1)
		require.ErrorIs(t, err, errBillingCacheMiss)
	})

	t.Run("update_on_nonexistent_is_noop", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		require.NoError(t, cache.UpdateAPIKeyRateLimitUsage(ctx, 2, 1.0))
		_, err := cache.GetAPIKeyRateLimit(ctx, 2)
		require.ErrorIs(t, err, errBillingCacheMiss)
	})

	t.Run("set_update_get", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		now := time.Now().Unix()
		require.NoError(t, cache.SetAPIKeyRateLimit(ctx, 3, &service.APIKeyRateLimitCacheData{
			Usage5h: 1, Usage1d: 2, Usage7d: 3,
			Window5h: now, Window1d: now, Window7d: now,
		}))
		require.NoError(t, cache.UpdateAPIKeyRateLimitUsage(ctx, 3, 0.5))
		got, err := cache.GetAPIKeyRateLimit(ctx, 3)
		require.NoError(t, err)
		require.Equal(t, 1.5, got.Usage5h)
		require.Equal(t, 2.5, got.Usage1d)
		require.Equal(t, 3.5, got.Usage7d)
	})

	t.Run("expired_window_resets_usage", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		// 5h 窗口起点在 6 小时前 → 该维度用量重置为本次 cost 并重开窗口；
		// 1d/7d 窗口仍有效 → 累加。
		stale := time.Now().Add(-6 * time.Hour).Unix()
		fresh := time.Now().Unix()
		require.NoError(t, cache.SetAPIKeyRateLimit(ctx, 4, &service.APIKeyRateLimitCacheData{
			Usage5h: 100, Usage1d: 200, Usage7d: 300,
			Window5h: stale, Window1d: fresh, Window7d: fresh,
		}))
		require.NoError(t, cache.UpdateAPIKeyRateLimitUsage(ctx, 4, 0.5))
		got, err := cache.GetAPIKeyRateLimit(ctx, 4)
		require.NoError(t, err)
		require.Equal(t, 0.5, got.Usage5h, "expired window should reset usage to cost")
		require.Greater(t, got.Window5h, stale, "expired window should restart at now")
		require.Equal(t, 200.5, got.Usage1d)
		require.Equal(t, 300.5, got.Usage7d)
	})

	t.Run("invalidate_removes_key", func(t *testing.T) {
		cache := NewBillingCache(NewMemoryStore())
		require.NoError(t, cache.SetAPIKeyRateLimit(ctx, 5, &service.APIKeyRateLimitCacheData{Usage5h: 1}))
		require.NoError(t, cache.InvalidateAPIKeyRateLimit(ctx, 5))
		_, err := cache.GetAPIKeyRateLimit(ctx, 5)
		require.ErrorIs(t, err, errBillingCacheMiss)
	})
}

func TestBillingCacheSubscriptionInvalidationPubSub(t *testing.T) {
	// 进程内广播 API 不在 service.BillingCache 接口上，直接使用具体类型。
	cache := NewBillingCache(NewMemoryStore()).(*billingCache)
	ctx := context.Background()

	received := make(chan string, 1)
	require.NoError(t, cache.SubscribeSubscriptionCacheInvalidation(ctx, func(cacheKey string) {
		received <- cacheKey
	}))
	require.NoError(t, cache.PublishSubscriptionCacheInvalidation(ctx, "sub:1:2"))

	select {
	case got := <-received:
		require.Equal(t, "sub:1:2", got)
	case <-time.After(2 * time.Second):
		t.Fatal("expected in-process invalidation handler to be called")
	}

	// ctx 取消后 handler 注销，不再收到广播
	cancelCtx, cancel := context.WithCancel(ctx)
	require.NoError(t, cache.SubscribeSubscriptionCacheInvalidation(cancelCtx, func(cacheKey string) {
		received <- "unexpected:" + cacheKey
	}))
	cancel()
	require.Eventually(t, func() bool {
		cache.subMu.RLock()
		defer cache.subMu.RUnlock()
		return len(cache.subHandlers) == 1
	}, 2*time.Second, 10*time.Millisecond)
}
