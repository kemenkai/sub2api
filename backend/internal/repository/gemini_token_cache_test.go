//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGeminiTokenCache_AccessTokenRoundTrip(t *testing.T) {
	cache := NewGeminiTokenCache(NewMemoryStore())
	ctx := context.Background()

	// 未命中：返回错误（对应原 redis.Nil 语义，调用方按 err != nil 处理）
	_, err := cache.GetAccessToken(ctx, "missing")
	require.Error(t, err)

	require.NoError(t, cache.SetAccessToken(ctx, "k1", "token-1", time.Minute))
	tok, err := cache.GetAccessToken(ctx, "k1")
	require.NoError(t, err)
	require.Equal(t, "token-1", tok)

	require.NoError(t, cache.DeleteAccessToken(ctx, "k1"))
	_, err = cache.GetAccessToken(ctx, "k1")
	require.Error(t, err)

	// 删除不存在的 key 应静默成功（与 Redis DEL 语义一致）
	require.NoError(t, cache.DeleteAccessToken(ctx, "never-existed"))
}

func TestGeminiTokenCache_RefreshLock(t *testing.T) {
	cache := NewGeminiTokenCache(NewMemoryStore())
	ctx := context.Background()

	ok, err := cache.AcquireRefreshLock(ctx, "k1", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)

	// 锁已持有：再次获取失败（SETNX 语义）
	ok, err = cache.AcquireRefreshLock(ctx, "k1", time.Minute)
	require.NoError(t, err)
	require.False(t, ok)

	require.NoError(t, cache.ReleaseRefreshLock(ctx, "k1"))

	// 释放后可重新获取
	ok, err = cache.AcquireRefreshLock(ctx, "k1", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
}
