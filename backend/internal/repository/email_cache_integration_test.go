package repository

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 注：原文件基于真实 Redis（IntegrationRedisSuite，integration tag）编写，
// 缓存实现切换为进程内内存后改为直测语义，不再依赖 Redis 容器。
// 原 TTL 内省用例（rdb.TTL/AssertTTLWithin）因内存底座不提供 TTL 读取接口而移除。

func TestEmailCacheGetVerificationCodeMissing(t *testing.T) {
	cache := NewEmailCache(NewMemoryStore())

	_, err := cache.GetVerificationCode(context.Background(), "nonexistent@example.com")
	require.ErrorIs(t, err, errEmailCacheMiss, "expected miss error for missing verification code")
}

func TestEmailCacheSetAndGetVerificationCode(t *testing.T) {
	cache := NewEmailCache(NewMemoryStore())
	ctx := context.Background()

	email := "a@example.com"
	data := &service.VerificationCodeData{Code: "123456", Attempts: 1, CreatedAt: time.Now()}

	require.NoError(t, cache.SetVerificationCode(ctx, email, data, 2*time.Minute), "SetVerificationCode")

	got, err := cache.GetVerificationCode(ctx, email)
	require.NoError(t, err, "GetVerificationCode")
	require.Equal(t, "123456", got.Code)
	require.Equal(t, 1, got.Attempts)
}

func TestEmailCacheDeleteVerificationCode(t *testing.T) {
	cache := NewEmailCache(NewMemoryStore())
	ctx := context.Background()

	email := "delete@example.com"
	data := &service.VerificationCodeData{Code: "999999", Attempts: 0, CreatedAt: time.Now()}

	require.NoError(t, cache.SetVerificationCode(ctx, email, data, 2*time.Minute), "SetVerificationCode")

	// Verify it exists
	_, err := cache.GetVerificationCode(ctx, email)
	require.NoError(t, err, "GetVerificationCode before delete")

	// Delete
	require.NoError(t, cache.DeleteVerificationCode(ctx, email), "DeleteVerificationCode")

	// Verify it's gone
	_, err = cache.GetVerificationCode(ctx, email)
	require.ErrorIs(t, err, errEmailCacheMiss, "expected miss error after delete")
}

func TestEmailCacheDeleteVerificationCodeNonExistent(t *testing.T) {
	cache := NewEmailCache(NewMemoryStore())

	// Deleting a non-existent key should not error
	require.NoError(t, cache.DeleteVerificationCode(context.Background(), "nonexistent@example.com"), "DeleteVerificationCode non-existent")
}

func TestEmailCacheGetVerificationCodeJSONCorruption(t *testing.T) {
	store := NewMemoryStore()
	cache := NewEmailCache(store)
	ctx := context.Background()

	store.Set(verifyCodeKey("corrupted@example.com"), "not-json", time.Minute)

	_, err := cache.GetVerificationCode(ctx, "corrupted@example.com")
	require.Error(t, err, "expected error for corrupted JSON")
	require.False(t, errors.Is(err, errEmailCacheMiss), "expected decoding error, not a miss")
}
