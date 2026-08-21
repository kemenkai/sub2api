//go:build unit

package repository

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 注：原文件通过 cache.rdb 直接读取 Redis 侧写键验证行为；进程内化后改为
// 读取 schedulerAccountEntry 内部状态（同包测试），语义断言保持不变。

func TestSchedulerCacheUpdateLastUsedUsesSideKeyWithoutRewritingPayloads(t *testing.T) {
	ctx := context.Background()
	cache := newSchedulerCacheUnit(t)
	bucket := service.SchedulerBucket{
		GroupID:  9,
		Platform: service.PlatformGrok,
		Mode:     service.SchedulerModeSingle,
	}
	initial := time.Now().UTC().Truncate(time.Millisecond).Add(-time.Hour)
	account := service.Account{
		ID:          9201,
		Name:        "grok-large-oauth",
		Platform:    service.PlatformGrok,
		Type:        service.AccountTypeOAuth,
		Status:      service.StatusActive,
		Schedulable: true,
		LastUsedAt:  &initial,
		Credentials: map[string]any{
			"access_token":  strings.Repeat("a", 4096),
			"refresh_token": strings.Repeat("r", 4096),
		},
		Extra: map[string]any{"large": strings.Repeat("x", 4096)},
	}
	token, err := cache.CaptureBucketWriteToken(ctx, bucket)
	require.NoError(t, err)
	require.NoError(t, cache.SetSnapshot(ctx, bucket, token, []service.Account{account}))

	fullBefore := append([]byte(nil), cache.accounts[account.ID].full...)
	metaBefore := append([]byte(nil), cache.accounts[account.ID].meta...)

	latest := initial.Add(37 * time.Second)
	require.NoError(t, cache.UpdateLastUsed(ctx, map[int64]time.Time{account.ID: latest}))

	require.Equal(t, fullBefore, cache.accounts[account.ID].full)
	require.Equal(t, metaBefore, cache.accounts[account.ID].meta)
	require.True(t, cache.accounts[account.ID].hasLastUsed)
	require.Equal(t, latest.UnixMilli(), cache.accounts[account.ID].lastUsedMillis)

	cached, err := cache.GetAccount(ctx, account.ID)
	require.NoError(t, err)
	require.NotNil(t, cached)
	require.NotNil(t, cached.LastUsedAt)
	require.Equal(t, latest, *cached.LastUsedAt)

	snapshot, hit, err := cache.GetSnapshot(ctx, bucket)
	require.NoError(t, err)
	require.True(t, hit)
	require.Len(t, snapshot, 1)
	require.NotNil(t, snapshot[0].LastUsedAt)
	require.Equal(t, latest, *snapshot[0].LastUsedAt)
}

func TestSchedulerCacheLastUsedSideKeyIsMonotonicAndRequiresAccount(t *testing.T) {
	ctx := context.Background()
	cache := newSchedulerCacheUnit(t)
	account := service.Account{ID: 9202, Platform: service.PlatformGrok, Type: service.AccountTypeOAuth}
	require.NoError(t, cache.SetAccount(ctx, &account))

	newer := time.Now().UTC().Truncate(time.Millisecond)
	older := newer.Add(-time.Minute)
	require.NoError(t, cache.UpdateLastUsed(ctx, map[int64]time.Time{account.ID: newer}))
	require.NoError(t, cache.UpdateLastUsed(ctx, map[int64]time.Time{account.ID: older}))

	require.Equal(t, newer.UnixMilli(), cache.accounts[account.ID].lastUsedMillis)
	cached, err := cache.GetAccount(ctx, account.ID)
	require.NoError(t, err)
	require.NotNil(t, cached)
	require.Equal(t, newer, *cached.LastUsedAt)

	// 账号缓存不存在时 last_used 不写入（对应原 Lua 的 EXISTS 守卫）
	const missingID int64 = 9299
	require.NoError(t, cache.UpdateLastUsed(ctx, map[int64]time.Time{missingID: newer}))
	require.NotContains(t, cache.accounts, missingID)

	require.NoError(t, cache.DeleteAccount(ctx, account.ID))
	require.NotContains(t, cache.accounts, account.ID)
}

func TestSchedulerCacheLastUsedSideKeyFallsBackToNewerEmbeddedValue(t *testing.T) {
	ctx := context.Background()
	cache := newSchedulerCacheUnit(t)
	embedded := time.Now().UTC().Truncate(time.Millisecond)
	account := service.Account{
		ID:         9203,
		Platform:   service.PlatformGrok,
		Type:       service.AccountTypeOAuth,
		LastUsedAt: &embedded,
	}
	require.NoError(t, cache.SetAccount(ctx, &account))

	// 手动写入更旧的侧写值：读取时应回落到内嵌的较新值
	cache.accounts[account.ID].lastUsedMillis = embedded.Add(-time.Hour).UnixMilli()
	cache.accounts[account.ID].hasLastUsed = true
	cached, err := cache.GetAccount(ctx, account.ID)
	require.NoError(t, err)
	require.NotNil(t, cached)
	require.Equal(t, embedded, *cached.LastUsedAt)
}

func TestSchedulerCacheLastUsedSideKeySurvivesStaleAccountAndSnapshotWrites(t *testing.T) {
	ctx := context.Background()
	cache := newSchedulerCacheUnit(t)
	bucket := service.SchedulerBucket{
		GroupID:  10,
		Platform: service.PlatformGrok,
		Mode:     service.SchedulerModeSingle,
	}
	embedded := time.Now().UTC().Truncate(time.Millisecond).Add(-time.Minute)
	latest := embedded.Add(30 * time.Second)
	account := service.Account{
		ID:          9204,
		Platform:    service.PlatformGrok,
		Type:        service.AccountTypeOAuth,
		Schedulable: true,
		LastUsedAt:  &embedded,
	}
	require.NoError(t, cache.SetAccount(ctx, &account))
	require.NoError(t, cache.UpdateLastUsed(ctx, map[int64]time.Time{account.ID: latest}))

	require.NoError(t, cache.SetAccount(ctx, &account))
	token, err := cache.CaptureBucketWriteToken(ctx, bucket)
	require.NoError(t, err)
	require.NoError(t, cache.SetSnapshot(ctx, bucket, token, []service.Account{account}))

	require.Equal(t, latest.UnixMilli(), cache.accounts[account.ID].lastUsedMillis)
	cached, err := cache.GetAccount(ctx, account.ID)
	require.NoError(t, err)
	require.NotNil(t, cached)
	require.Equal(t, latest, *cached.LastUsedAt)
	snapshot, hit, err := cache.GetSnapshot(ctx, bucket)
	require.NoError(t, err)
	require.True(t, hit)
	require.Len(t, snapshot, 1)
	require.Equal(t, latest, *snapshot[0].LastUsedAt)
}

func TestSchedulerCacheUpdateLastUsedLargeBatch(t *testing.T) {
	ctx := context.Background()
	cache := newSchedulerCacheUnit(t)
	// 原用例验证 256/批 的 pipeline 分块；进程内实现无分块需求，保留大批量等价语义验证。
	const total = 300
	accounts := make([]service.Account, 0, total)
	updates := make(map[int64]time.Time, total)
	base := time.Now().UTC().Truncate(time.Millisecond)
	for i := 0; i < total; i++ {
		id := int64(9300 + i)
		accounts = append(accounts, service.Account{ID: id, Platform: service.PlatformGrok})
		updates[id] = base.Add(time.Duration(i) * time.Millisecond)
	}

	written, err := cache.writeAccountIDs(ctx, accounts)
	require.NoError(t, err)
	require.Len(t, written, total)
	require.NoError(t, cache.UpdateLastUsed(ctx, updates))

	for id, usedAt := range updates {
		entry := cache.accounts[id]
		require.NotNil(t, entry)
		require.True(t, entry.hasLastUsed)
		require.Equal(t, usedAt.UnixMilli(), entry.lastUsedMillis, "account %d", id)
	}

	// GetAccount 读取应应用侧写时间
	cached, err := cache.GetAccount(ctx, 9300)
	require.NoError(t, err)
	require.NotNil(t, cached.LastUsedAt)
	require.Equal(t, updates[9300].UnixMilli(), cached.LastUsedAt.UnixMilli())
}
