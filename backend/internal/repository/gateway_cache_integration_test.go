package repository

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 注：原文件基于真实 Redis（IntegrationRedisSuite）编写，缓存实现切换为进程内
// 内存后改为直接实例化 NewGatewayCache(NewMemoryStore()) 测语义；
// TTL 内省用例（rdb.TTL/AssertTTLWithin）因内存底座不提供 TTL 读取接口而移除。

func TestGatewayCacheGetSessionAccountIDMissing(t *testing.T) {
	cache := NewGatewayCache(NewMemoryStore())
	_, err := cache.GetSessionAccountID(context.Background(), 1, "nonexistent")
	require.True(t, errors.Is(err, service.ErrStickySessionNotFound), "expected ErrStickySessionNotFound for missing session")
}

func TestGatewayCacheSetAndGetSessionAccountID(t *testing.T) {
	cache := NewGatewayCache(NewMemoryStore())
	ctx := context.Background()
	sessionID := "s1"
	accountID := int64(99)
	groupID := int64(1)

	require.NoError(t, cache.SetSessionAccountID(ctx, groupID, sessionID, accountID, time.Minute), "SetSessionAccountID")

	sid, err := cache.GetSessionAccountID(ctx, groupID, sessionID)
	require.NoError(t, err, "GetSessionAccountID")
	require.Equal(t, accountID, sid, "session id mismatch")
}

func TestGatewayCacheSessionAccountIDGroupIsolation(t *testing.T) {
	cache := NewGatewayCache(NewMemoryStore())
	ctx := context.Background()

	require.NoError(t, cache.SetSessionAccountID(ctx, 1, "s", 100, time.Minute))
	require.NoError(t, cache.SetSessionAccountID(ctx, 2, "s", 200, time.Minute))

	sid, err := cache.GetSessionAccountID(ctx, 1, "s")
	require.NoError(t, err)
	require.Equal(t, int64(100), sid)
	sid, err = cache.GetSessionAccountID(ctx, 2, "s")
	require.NoError(t, err)
	require.Equal(t, int64(200), sid)
}

func TestGatewayCacheRefreshSessionTTL(t *testing.T) {
	cache := NewGatewayCache(NewMemoryStore())
	ctx := context.Background()

	require.NoError(t, cache.SetSessionAccountID(ctx, 1, "s3", 101, time.Minute), "SetSessionAccountID")
	require.NoError(t, cache.RefreshSessionTTL(ctx, 1, "s3", 3*time.Minute), "RefreshSessionTTL")

	// 刷新后绑定关系仍可读
	sid, err := cache.GetSessionAccountID(ctx, 1, "s3")
	require.NoError(t, err)
	require.Equal(t, int64(101), sid)
}

func TestGatewayCacheRefreshSessionTTLMissingKey(t *testing.T) {
	cache := NewGatewayCache(NewMemoryStore())
	// RefreshSessionTTL on a missing key should not error (no-op)
	err := cache.RefreshSessionTTL(context.Background(), 1, "missing-session", time.Minute)
	require.NoError(t, err, "RefreshSessionTTL on missing key should not error")
}

func TestGatewayCacheDeleteSessionAccountID(t *testing.T) {
	cache := NewGatewayCache(NewMemoryStore())
	ctx := context.Background()

	require.NoError(t, cache.SetSessionAccountID(ctx, 1, "openai:s4", 102, time.Minute), "SetSessionAccountID")
	require.NoError(t, cache.DeleteSessionAccountID(ctx, 1, "openai:s4"), "DeleteSessionAccountID")

	_, err := cache.GetSessionAccountID(ctx, 1, "openai:s4")
	require.True(t, errors.Is(err, service.ErrStickySessionNotFound), "expected ErrStickySessionNotFound after delete")
}

func TestGatewayCacheGetSessionAccountIDCorruptedValue(t *testing.T) {
	cache := NewGatewayCache(NewMemoryStore())
	ctx := context.Background()

	// 同包内直接写入非整数值
	raw, ok := cache.(*gatewayCache)
	require.True(t, ok)
	raw.store.Set(buildSessionKey(1, "corrupted"), "not-a-number", time.Minute)

	_, err := cache.GetSessionAccountID(ctx, 1, "corrupted")
	require.Error(t, err, "expected error for corrupted value")
	require.False(t, errors.Is(err, service.ErrStickySessionNotFound), "expected parsing error, not a miss")
}

func TestGatewayCacheGrokVideoBilling(t *testing.T) {
	cache := NewGatewayCache(NewMemoryStore())
	ctx := context.Background()

	// pending payload：写读往返
	require.NoError(t, cache.SetGrokVideoPendingBilling(ctx, "req-1", []byte(`{"model":"grok-video"}`), time.Minute))
	payload, err := cache.GetGrokVideoPendingBilling(ctx, "req-1")
	require.NoError(t, err)
	require.JSONEq(t, `{"model":"grok-video"}`, string(payload))

	// miss → nil, nil
	payload, err = cache.GetGrokVideoPendingBilling(ctx, "req-missing")
	require.NoError(t, err)
	require.Nil(t, payload)

	// 非法输入报错
	require.Error(t, cache.SetGrokVideoPendingBilling(ctx, "", []byte("x"), time.Minute))
	require.Error(t, cache.SetGrokVideoPendingBilling(ctx, "k", nil, time.Minute))

	// billed claim：一次性消费（SETNX）
	claimed, err := cache.ClaimGrokVideoBilled(ctx, "req-1", time.Minute)
	require.NoError(t, err)
	require.True(t, claimed)
	claimed, err = cache.ClaimGrokVideoBilled(ctx, "req-1", time.Minute)
	require.NoError(t, err)
	require.False(t, claimed, "second claim must lose")

	// release 后可重新 claim（失败计费重试路径）
	require.NoError(t, cache.ReleaseGrokVideoBilled(ctx, "req-1"))
	claimed, err = cache.ClaimGrokVideoBilled(ctx, "req-1", time.Minute)
	require.NoError(t, err)
	require.True(t, claimed)
}

func TestGatewayCacheCyberSessionBlock(t *testing.T) {
	cache, ok := NewGatewayCache(NewMemoryStore()).(service.CyberSessionBlockStore)
	require.True(t, ok)
	ctx := context.Background()

	matched, err := cache.FindCyberSessionBlocked(ctx, []string{"sess-1"})
	require.NoError(t, err)
	require.Equal(t, "", matched)

	require.NoError(t, cache.SetCyberSessionBlocked(ctx, "", []string{"sess-1"}, time.Minute))
	matched, err = cache.FindCyberSessionBlocked(ctx, []string{"sess-1"})
	require.NoError(t, err)
	require.Equal(t, "sess-1", matched)
}
