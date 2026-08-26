package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 注：原文件基于 miniredis + 命令 hook 编写，缓存实现切换为进程内内存后改为
// 直接实例化 NewGatewayCache(NewMemoryStore()) 测语义；验证 Redis 命令分批
// 边界（128 键）与 MGET 批次的用例在进程内实现中无对应物而移除。

func TestGatewayCacheCyberBlockWritesScopeAndExactKeysTogether(t *testing.T) {
	store, ok := NewGatewayCache(NewMemoryStore()).(service.CyberSessionBlockStore)
	require.True(t, ok)

	ctx := context.Background()
	require.NoError(t, store.SetCyberSessionBlocked(ctx, "scope-1", []string{"block-1", "block-2"}, time.Minute))
	active, err := store.IsCyberSessionScopeActive(ctx, "scope-1")
	require.NoError(t, err)
	require.True(t, active)
	matched, err := store.FindCyberSessionBlocked(ctx, []string{"missing", "block-1", "block-2"})
	require.NoError(t, err)
	require.Equal(t, "block-1", matched)
}

func TestGatewayCacheCyberBlockLookupPreservesEarliestMatch(t *testing.T) {
	store, ok := NewGatewayCache(NewMemoryStore()).(service.CyberSessionBlockStore)
	require.True(t, ok)

	ctx := context.Background()
	require.NoError(t, store.SetCyberSessionBlocked(ctx, "", []string{"block-a", "block-b"}, time.Minute))
	// 未命中任何 key 时返回空串
	matched, err := store.FindCyberSessionBlocked(ctx, []string{"missing-1", "missing-2"})
	require.NoError(t, err)
	require.Equal(t, "", matched)
	// 多个候选命中时按调用方顺序返回最早匹配
	matched, err = store.FindCyberSessionBlocked(ctx, []string{"block-b", "block-a"})
	require.NoError(t, err)
	require.Equal(t, "block-b", matched)
	// 未激活的 scope 视为不活跃
	active, err := store.IsCyberSessionScopeActive(ctx, "scope-unknown")
	require.NoError(t, err)
	require.False(t, active)
}
