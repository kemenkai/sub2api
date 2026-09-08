package repository

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// 注：原文件基于真实 Redis（IntegrationRedisSuite，integration tag）编写，
// 缓存实现切换为进程内内存后改为直测语义，不再依赖 Redis 容器。

// TestUnregisterSession_FreesSlotForNewSession 复现并验证修复场景：
// max_sessions=1 的账号上，会话 A 注册后若请求转发失败，会话槽会被 A 占住
// 整个空闲超时窗口（默认 5 分钟），导致窗口内新会话 B 全部被拒。
// UnregisterSession 必须立即释放槽位，让 B 无需等待空闲超时即可注册。
func TestUnregisterSession_FreesSlotForNewSession(t *testing.T) {
	cache := NewSessionLimitCache(NewMemoryStore(), 5)
	ctx := context.Background()
	const accountID = int64(101)
	maxSessions := 1
	idleTimeout := 5 * time.Minute

	// 会话 A 注册成功（请求开始转发）
	allowed, err := cache.RegisterSession(ctx, accountID, "session-A", maxSessions, idleTimeout)
	require.NoError(t, err, "RegisterSession A")
	require.True(t, allowed, "首个会话应被允许")

	// 转发失败后的新会话 B 在空闲超时窗口内被拒（修复前的行为）
	allowed, err = cache.RegisterSession(ctx, accountID, "session-B", maxSessions, idleTimeout)
	require.NoError(t, err, "RegisterSession B before release")
	require.False(t, allowed, "槽位被 A 占用时新会话应被拒绝")

	// 请求最终失败：立即释放 A 的会话注册（不等待空闲超时）
	require.NoError(t, cache.UnregisterSession(ctx, accountID, "session-A"), "UnregisterSession A")

	// A 释放后 B 立即可注册，无需等待空闲超时
	allowed, err = cache.RegisterSession(ctx, accountID, "session-B", maxSessions, idleTimeout)
	require.NoError(t, err, "RegisterSession B after release")
	require.True(t, allowed, "释放后新会话应立即可注册")

	count, err := cache.GetActiveSessionCount(ctx, accountID)
	require.NoError(t, err, "GetActiveSessionCount")
	require.Equal(t, 1, count, "释放后活跃会话数应为 1（仅 B）")
}

// TestUnregisterSession_IdempotentAndMissing 验证释放操作幂等：
// 重复释放与释放不存在的会话均不应报错。
func TestUnregisterSession_IdempotentAndMissing(t *testing.T) {
	cache := NewSessionLimitCache(NewMemoryStore(), 5)
	ctx := context.Background()
	const accountID = int64(102)

	require.NoError(t, cache.UnregisterSession(ctx, accountID, "missing"), "释放不存在的会话")
	require.NoError(t, cache.UnregisterSession(ctx, accountID, "missing"), "重复释放")
	require.NoError(t, cache.UnregisterSession(ctx, accountID, ""), "空 sessionUUID 应为 no-op")
}

// TestUnregisterSession_OnlyTargetsSpecifiedSession 验证释放只影响目标会话，
// 不影响同账号上的其他活跃会话。
func TestUnregisterSession_OnlyTargetsSpecifiedSession(t *testing.T) {
	cache := NewSessionLimitCache(NewMemoryStore(), 5)
	ctx := context.Background()
	const accountID = int64(103)
	maxSessions := 2
	idleTimeout := 5 * time.Minute

	for _, sid := range []string{"session-A", "session-B"} {
		allowed, err := cache.RegisterSession(ctx, accountID, sid, maxSessions, idleTimeout)
		require.NoError(t, err, "RegisterSession "+sid)
		require.True(t, allowed)
	}

	require.NoError(t, cache.UnregisterSession(ctx, accountID, "session-A"), "UnregisterSession A")

	activeA, err := cache.IsSessionActive(ctx, accountID, "session-A")
	require.NoError(t, err)
	require.False(t, activeA, "被释放的会话不应再活跃")
	activeB, err := cache.IsSessionActive(ctx, accountID, "session-B")
	require.NoError(t, err)
	require.True(t, activeB, "其他会话不受影响")

	count, err := cache.GetActiveSessionCount(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 1, count)
}
