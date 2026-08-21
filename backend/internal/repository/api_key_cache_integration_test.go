package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 原为 Redis 集成测试（IntegrationRedisSuite）；单进程内存实现后改为纯单元语义测试。

func TestAPIKeyCacheCreateAttemptCount(t *testing.T) {
	t.Run("missing_key_returns_zero_nil", func(t *testing.T) {
		cache := NewAPIKeyCache(NewMemoryStore())

		count, err := cache.GetCreateAttemptCount(context.Background(), 1)

		require.NoError(t, err, "expected nil error for missing key")
		require.Equal(t, 0, count, "expected zero count for missing key")
	})

	t.Run("increment_increases_count_and_sets_ttl", func(t *testing.T) {
		cache := NewAPIKeyCache(NewMemoryStore()).(*apiKeyCache)
		ctx := context.Background()
		userID := int64(1)

		require.NoError(t, cache.IncrementCreateAttemptCount(ctx, userID), "IncrementCreateAttemptCount")
		require.NoError(t, cache.IncrementCreateAttemptCount(ctx, userID), "IncrementCreateAttemptCount 2")

		count, err := cache.GetCreateAttemptCount(ctx, userID)
		require.NoError(t, err, "GetCreateAttemptCount")
		require.Equal(t, 2, count, "count mismatch")

		_, expiresAt, found := cache.store.c.GetWithExpiration(apiKeyRateLimitKey(userID))
		require.True(t, found, "expected rate limit key to exist")
		ttl := time.Until(expiresAt)
		require.Greater(t, ttl, apiKeyRateLimitDuration-time.Minute, "expected TTL close to 24h")
		require.LessOrEqual(t, ttl, apiKeyRateLimitDuration)
	})

	t.Run("delete_removes_key", func(t *testing.T) {
		cache := NewAPIKeyCache(NewMemoryStore())
		ctx := context.Background()
		userID := int64(1)

		require.NoError(t, cache.IncrementCreateAttemptCount(ctx, userID))
		require.NoError(t, cache.DeleteCreateAttemptCount(ctx, userID), "DeleteCreateAttemptCount")

		count, err := cache.GetCreateAttemptCount(ctx, userID)
		require.NoError(t, err, "expected nil error after delete")
		require.Equal(t, 0, count, "expected zero count after delete")
	})
}

func TestAPIKeyCacheDailyUsage(t *testing.T) {
	t.Run("increment_increases_count", func(t *testing.T) {
		cache := NewAPIKeyCache(NewMemoryStore()).(*apiKeyCache)
		ctx := context.Background()
		dailyKey := "daily:sk-test"

		require.NoError(t, cache.IncrementDailyUsage(ctx, dailyKey), "IncrementDailyUsage")
		require.NoError(t, cache.IncrementDailyUsage(ctx, dailyKey), "IncrementDailyUsage 2")

		require.Equal(t, int64(2), cache.store.GetInt(dailyKey), "expected daily usage=2")
	})

	t.Run("set_expiry_sets_ttl", func(t *testing.T) {
		cache := NewAPIKeyCache(NewMemoryStore()).(*apiKeyCache)
		ctx := context.Background()
		dailyKey := "daily:sk-test-expiry"

		require.NoError(t, cache.IncrementDailyUsage(ctx, dailyKey))
		require.NoError(t, cache.SetDailyUsageExpiry(ctx, dailyKey, 1*time.Hour), "SetDailyUsageExpiry")

		_, expiresAt, found := cache.store.c.GetWithExpiration(dailyKey)
		require.True(t, found, "expected daily key to exist")
		require.False(t, expiresAt.IsZero(), "expected ttl to be set")
		require.Greater(t, time.Until(expiresAt), time.Duration(0), "expected ttl > 0")
	})
}

func TestAPIKeyCacheAuthCache(t *testing.T) {
	cache := NewAPIKeyCache(NewMemoryStore())
	ctx := context.Background()

	_, err := cache.GetAuthCache(ctx, "missing")
	require.Error(t, err, "expected miss error for absent key")

	entry := &service.APIKeyAuthCacheEntry{Snapshot: &service.APIKeyAuthSnapshot{APIKeyID: 42}}
	require.NoError(t, cache.SetAuthCache(ctx, "k1", entry, time.Minute))

	got, err := cache.GetAuthCache(ctx, "k1")
	require.NoError(t, err)
	require.NotNil(t, got.Snapshot)
	require.Equal(t, int64(42), got.Snapshot.APIKeyID)

	require.NoError(t, cache.DeleteAuthCache(ctx, "k1"))
	_, err = cache.GetAuthCache(ctx, "k1")
	require.Error(t, err, "expected miss error after delete")
}
