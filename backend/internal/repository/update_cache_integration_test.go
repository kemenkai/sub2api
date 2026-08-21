package repository

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// 注：原文件基于真实 Redis（IntegrationRedisSuite，integration tag）编写，
// 缓存实现切换为进程内内存后改为直测语义，不再依赖 Redis 容器。
// 原 TTL 内省用例（rdb.TTL/AssertTTLWithin）因内存底座不提供 TTL 读取接口而移除。

func TestUpdateCacheGetUpdateInfoMissing(t *testing.T) {
	cache := NewUpdateCache(NewMemoryStore())

	_, err := cache.GetUpdateInfo(context.Background())
	require.ErrorIs(t, err, errUpdateCacheMiss, "expected miss error for missing update info")
}

func TestUpdateCacheSetAndGetUpdateInfo(t *testing.T) {
	cache := NewUpdateCache(NewMemoryStore())
	ctx := context.Background()

	require.NoError(t, cache.SetUpdateInfo(ctx, "v1.2.3", 5*time.Minute), "SetUpdateInfo")

	info, err := cache.GetUpdateInfo(ctx)
	require.NoError(t, err, "GetUpdateInfo")
	require.Equal(t, "v1.2.3", info, "update info mismatch")
}

func TestUpdateCacheSetUpdateInfoOverwrite(t *testing.T) {
	cache := NewUpdateCache(NewMemoryStore())
	ctx := context.Background()

	require.NoError(t, cache.SetUpdateInfo(ctx, "v1.0.0", 5*time.Minute))
	require.NoError(t, cache.SetUpdateInfo(ctx, "v2.0.0", 5*time.Minute))

	info, err := cache.GetUpdateInfo(ctx)
	require.NoError(t, err)
	require.Equal(t, "v2.0.0", info, "expected overwritten value")
}

func TestUpdateCacheSetUpdateInfoZeroTTL(t *testing.T) {
	// TTL<=0 表示不过期，写入后仍可读取。
	cache := NewUpdateCache(NewMemoryStore())
	ctx := context.Background()

	require.NoError(t, cache.SetUpdateInfo(ctx, "v0.0.0", 0))

	info, err := cache.GetUpdateInfo(ctx)
	require.NoError(t, err)
	require.Equal(t, "v0.0.0", info)
}
