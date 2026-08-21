package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestGatewayCacheReasoningContent(t *testing.T) {
	cache := NewGatewayCache(NewMemoryStore())
	ctx := context.Background()

	// 未命中返回哨兵错误，区别于真实读取失败。
	_, err := cache.GetReasoningContent(ctx, "item_missing")
	require.ErrorIs(t, err, service.ErrReasoningContentNotFound)

	// 写入后可读回。
	require.NoError(t, cache.SetReasoningContent(ctx, "item_abc", "think hard", time.Minute))
	got, err := cache.GetReasoningContent(ctx, "item_abc")
	require.NoError(t, err)
	require.Equal(t, "think hard", got)

	// ttl<=0 时兜底为默认 7 天（内容可读即可，内存底座不提供 TTL 内省）。
	require.NoError(t, cache.SetReasoningContent(ctx, "item_ttl", "x", 0))
	got, err = cache.GetReasoningContent(ctx, "item_ttl")
	require.NoError(t, err)
	require.Equal(t, "x", got)

	// 空 itemID / 空 content 是 no-op（无可缓存内容不算错误）。
	require.NoError(t, cache.SetReasoningContent(ctx, "", "x", time.Minute))
	require.NoError(t, cache.SetReasoningContent(ctx, "item_empty", "", time.Minute))
	_, err = cache.GetReasoningContent(ctx, "item_empty")
	require.ErrorIs(t, err, service.ErrReasoningContentNotFound)
}
