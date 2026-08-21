//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newSessionLimitTestCache(t *testing.T, defaultIdleTimeoutMinutes int) *sessionLimitCache {
	t.Helper()
	return NewSessionLimitCache(NewMemoryStore(), defaultIdleTimeoutMinutes).(*sessionLimitCache)
}

func TestSessionLimitCache_RegisterUpToMaxThenDeny(t *testing.T) {
	cache := newSessionLimitTestCache(t, 5)
	ctx := context.Background()

	allowed, err := cache.RegisterSession(ctx, 1, "s1", 2, time.Minute)
	require.NoError(t, err)
	require.True(t, allowed)
	allowed, err = cache.RegisterSession(ctx, 1, "s2", 2, time.Minute)
	require.NoError(t, err)
	require.True(t, allowed)

	// 达到上限：新会话被拒绝
	allowed, err = cache.RegisterSession(ctx, 1, "s3", 2, time.Minute)
	require.NoError(t, err)
	require.False(t, allowed)

	// 已存在会话刷新仍允许
	allowed, err = cache.RegisterSession(ctx, 1, "s1", 2, time.Minute)
	require.NoError(t, err)
	require.True(t, allowed)

	// 无效参数默认允许
	allowed, err = cache.RegisterSession(ctx, 1, "", 2, time.Minute)
	require.NoError(t, err)
	require.True(t, allowed)
	allowed, err = cache.RegisterSession(ctx, 1, "s9", 0, time.Minute)
	require.NoError(t, err)
	require.True(t, allowed)
}

func TestSessionLimitCache_IdleExpiryFreesSlot(t *testing.T) {
	cache := newSessionLimitTestCache(t, 5)
	ctx := context.Background()

	// 实现按秒粒度记录活跃时间（与原 Redis ZSET score 语义一致），空闲超时最小取 1s。
	allowed, err := cache.RegisterSession(ctx, 2, "s1", 1, time.Second)
	require.NoError(t, err)
	require.True(t, allowed)

	time.Sleep(1200 * time.Millisecond)

	// 旧会话空闲过期后，新会话可注册
	allowed, err = cache.RegisterSession(ctx, 2, "s2", 1, time.Second)
	require.NoError(t, err)
	require.True(t, allowed)

	count, err := cache.GetActiveSessionCount(ctx, 2)
	require.NoError(t, err)
	require.Equal(t, 1, count)
}

func TestSessionLimitCache_IsSessionActiveAndRefresh(t *testing.T) {
	cache := newSessionLimitTestCache(t, 5)
	ctx := context.Background()

	active, err := cache.IsSessionActive(ctx, 3, "ghost")
	require.NoError(t, err)
	require.False(t, active)

	_, err = cache.RegisterSession(ctx, 3, "s1", 2, time.Minute)
	require.NoError(t, err)
	active, err = cache.IsSessionActive(ctx, 3, "s1")
	require.NoError(t, err)
	require.True(t, active)

	// RefreshSession 只刷新已存在会话，不创建新会话
	require.NoError(t, cache.RefreshSession(ctx, 3, "ghost", time.Minute))
	active, err = cache.IsSessionActive(ctx, 3, "ghost")
	require.NoError(t, err)
	require.False(t, active)

	require.NoError(t, cache.RefreshSession(ctx, 3, "s1", time.Minute))
	require.Equal(t, time.Now().Unix(), cache.sessions[3]["s1"])
}

func TestSessionLimitCache_GetActiveSessionCountBatch(t *testing.T) {
	cache := newSessionLimitTestCache(t, 5)
	ctx := context.Background()

	_, err := cache.RegisterSession(ctx, 4, "s1", 5, time.Minute)
	require.NoError(t, err)
	_, err = cache.RegisterSession(ctx, 4, "s2", 5, time.Minute)
	require.NoError(t, err)
	_, err = cache.RegisterSession(ctx, 5, "s1", 5, time.Minute)
	require.NoError(t, err)

	results, err := cache.GetActiveSessionCountBatch(ctx, []int64{4, 5, 6}, nil)
	require.NoError(t, err)
	require.Equal(t, 2, results[4])
	require.Equal(t, 1, results[5])
	require.Equal(t, 0, results[6])

	// 按账号自定义 idleTimeout：账号 4 用极短超时后会话全部过期
	results, err = cache.GetActiveSessionCountBatch(ctx, []int64{4, 5}, map[int64]time.Duration{4: time.Millisecond})
	require.NoError(t, err)
	time.Sleep(2 * time.Millisecond)
	results, err = cache.GetActiveSessionCountBatch(ctx, []int64{4, 5}, map[int64]time.Duration{4: time.Millisecond})
	require.NoError(t, err)
	require.Equal(t, 0, results[4])
	require.Equal(t, 1, results[5])
}

func TestSessionLimitCache_WindowCostRoundTrip(t *testing.T) {
	cache := newSessionLimitTestCache(t, 5)
	ctx := context.Background()

	_, hit, err := cache.GetWindowCost(ctx, 7)
	require.NoError(t, err)
	require.False(t, hit)

	require.NoError(t, cache.SetWindowCost(ctx, 7, 12.5))
	cost, hit, err := cache.GetWindowCost(ctx, 7)
	require.NoError(t, err)
	require.True(t, hit)
	require.Equal(t, 12.5, cost)

	batch, err := cache.GetWindowCostBatch(ctx, []int64{7, 8})
	require.NoError(t, err)
	require.Equal(t, 12.5, batch[7])
	_, ok := batch[8]
	require.False(t, ok, "未命中的账号不在 map 中")
}
