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

func TestIdentityCacheGetFingerprintMissing(t *testing.T) {
	cache := NewIdentityCache(NewMemoryStore())

	_, err := cache.GetFingerprint(context.Background(), 1)
	require.ErrorIs(t, err, errIdentityCacheMiss, "expected miss error for missing fingerprint")
}

func TestIdentityCacheSetAndGetFingerprint(t *testing.T) {
	cache := NewIdentityCache(NewMemoryStore())
	ctx := context.Background()

	fp := &service.Fingerprint{ClientID: "c1", UserAgent: "ua"}
	require.NoError(t, cache.SetFingerprint(ctx, 1, fp), "SetFingerprint")
	gotFP, err := cache.GetFingerprint(ctx, 1)
	require.NoError(t, err, "GetFingerprint")
	require.Equal(t, "c1", gotFP.ClientID)
	require.Equal(t, "ua", gotFP.UserAgent)
}

func TestIdentityCacheGetFingerprintJSONCorruption(t *testing.T) {
	store := NewMemoryStore()
	cache := NewIdentityCache(store)
	ctx := context.Background()

	store.Set(fingerprintKey(999), "invalid-json-data", time.Minute)

	_, err := cache.GetFingerprint(ctx, 999)
	require.Error(t, err, "expected error for corrupted JSON")
	require.False(t, errors.Is(err, errIdentityCacheMiss), "expected decoding error, not a miss")
}

func TestIdentityCacheSetFingerprintNil(t *testing.T) {
	cache := NewIdentityCache(NewMemoryStore())

	err := cache.SetFingerprint(context.Background(), 100, nil)
	require.NoError(t, err, "SetFingerprint(nil) should succeed")
}
