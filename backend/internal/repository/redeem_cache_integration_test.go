package repository

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// 注：原文件基于真实 Redis（IntegrationRedisSuite，integration tag）编写，
// 缓存实现切换为进程内内存后改为直测语义，不再依赖 Redis 容器。
// 原 TTL 内省断言（rdb.TTL/AssertTTLWithin）改为直接读取内存底座的过期时间。

func TestRedeemCacheGetAttemptCountMissing(t *testing.T) {
	cache := NewRedeemCache(NewMemoryStore())

	count, err := cache.GetRedeemAttemptCount(context.Background(), 99999)
	require.NoError(t, err, "expected nil error for missing rate-limit key")
	require.Equal(t, 0, count, "expected zero count for missing key")
}

func TestRedeemCacheIncrementAndGetAttemptCount(t *testing.T) {
	cache := NewRedeemCache(NewMemoryStore())
	ctx := context.Background()
	userID := int64(1)

	require.NoError(t, cache.IncrementRedeemAttemptCount(ctx, userID), "IncrementRedeemAttemptCount")
	count, err := cache.GetRedeemAttemptCount(ctx, userID)
	require.NoError(t, err, "GetRedeemAttemptCount")
	require.Equal(t, 1, count, "count mismatch")
}

func TestRedeemCacheMultipleIncrements(t *testing.T) {
	cache := NewRedeemCache(NewMemoryStore())
	ctx := context.Background()
	userID := int64(2)

	require.NoError(t, cache.IncrementRedeemAttemptCount(ctx, userID))
	require.NoError(t, cache.IncrementRedeemAttemptCount(ctx, userID))
	require.NoError(t, cache.IncrementRedeemAttemptCount(ctx, userID))

	count, err := cache.GetRedeemAttemptCount(ctx, userID)
	require.NoError(t, err)
	require.Equal(t, 3, count, "count after 3 increments")
}

// 固定窗口：窗口内再次递增不得刷新过期时间（对应上游 Lua 脚本 current == 1 时才 PEXPIRE）。
func TestRedeemCacheIncrementDoesNotRefreshFixedWindow(t *testing.T) {
	store := NewMemoryStore()
	cache := NewRedeemCache(store)
	ctx := context.Background()
	userID := int64(3)
	key := redeemRateLimitKey(userID)

	require.NoError(t, cache.IncrementRedeemAttemptCount(ctx, userID))
	shortTTL := 5 * time.Minute
	store.Set(key, "1", shortTTL)
	require.NoError(t, cache.IncrementRedeemAttemptCount(ctx, userID))

	count, err := cache.GetRedeemAttemptCount(ctx, userID)
	require.NoError(t, err)
	require.Equal(t, 2, count)
	_, exp, ok := store.c.GetWithExpiration(key)
	require.True(t, ok)
	require.WithinDuration(t, time.Now().Add(shortTTL), exp, time.Second)
}

// 缺失 TTL 的计数器在递增时补设完整窗口（对应上游 PTTL == -1 时 PEXPIRE）。
func TestRedeemCacheIncrementRepairsMissingTTL(t *testing.T) {
	store := NewMemoryStore()
	cache := NewRedeemCache(store)
	ctx := context.Background()
	userID := int64(4)
	key := redeemRateLimitKey(userID)

	store.Set(key, "5", 0)
	require.NoError(t, cache.IncrementRedeemAttemptCount(ctx, userID))

	count, err := cache.GetRedeemAttemptCount(ctx, userID)
	require.NoError(t, err)
	require.Equal(t, 6, count)
	_, exp, ok := store.c.GetWithExpiration(key)
	require.True(t, ok)
	require.WithinDuration(t, time.Now().Add(redeemRateLimitWindow), exp, time.Second)
}

func TestRedeemCacheAcquireAndReleaseLock(t *testing.T) {
	cache := NewRedeemCache(NewMemoryStore())
	ctx := context.Background()

	ok, err := cache.AcquireRedeemLock(ctx, "CODE", 10*time.Second)
	require.NoError(t, err, "AcquireRedeemLock")
	require.True(t, ok)

	// Second acquire should fail
	ok, err = cache.AcquireRedeemLock(ctx, "CODE", 10*time.Second)
	require.NoError(t, err, "AcquireRedeemLock 2")
	require.False(t, ok, "expected lock to be held")

	// Release
	require.NoError(t, cache.ReleaseRedeemLock(ctx, "CODE"), "ReleaseRedeemLock")

	// Now acquire should succeed
	ok, err = cache.AcquireRedeemLock(ctx, "CODE", 10*time.Second)
	require.NoError(t, err, "AcquireRedeemLock after release")
	require.True(t, ok)
}

func TestRedeemCacheReleaseLockIdempotent(t *testing.T) {
	cache := NewRedeemCache(NewMemoryStore())
	ctx := context.Background()

	// Release a lock that doesn't exist should not error
	require.NoError(t, cache.ReleaseRedeemLock(ctx, "NONEXISTENT"))

	// Acquire, release, release again
	ok, err := cache.AcquireRedeemLock(ctx, "IDEMPOTENT", 10*time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, cache.ReleaseRedeemLock(ctx, "IDEMPOTENT"))
	require.NoError(t, cache.ReleaseRedeemLock(ctx, "IDEMPOTENT"), "second release should be idempotent")
}
