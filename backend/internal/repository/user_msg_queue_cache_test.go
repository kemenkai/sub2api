//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newUserMsgQueueTestCache(t *testing.T) *userMsgQueueCache {
	t.Helper()
	return NewUserMsgQueueCache(NewMemoryStore()).(*userMsgQueueCache)
}

func TestUserMsgQueueCache_AcquireContendRelease(t *testing.T) {
	cache := newUserMsgQueueTestCache(t)
	ctx := context.Background()
	accountID := int64(701)

	acquired, err := cache.AcquireLock(ctx, accountID, "req-701", 10_000)
	require.NoError(t, err)
	require.True(t, acquired)

	// 他人争锁失败
	acquired, err = cache.AcquireLock(ctx, accountID, "contender", 10_000)
	require.NoError(t, err)
	require.False(t, acquired)

	// 非持有者不得释放
	released, err := cache.ReleaseLock(ctx, accountID, "contender")
	require.NoError(t, err)
	require.False(t, released)

	// 持有者释放后可重新获取
	released, err = cache.ReleaseLock(ctx, accountID, "req-701")
	require.NoError(t, err)
	require.True(t, released)

	acquired, err = cache.AcquireLock(ctx, accountID, "contender", 10_000)
	require.NoError(t, err)
	require.True(t, acquired)
}

func TestUserMsgQueueCache_ReentrantAcquireRenews(t *testing.T) {
	cache := newUserMsgQueueTestCache(t)
	ctx := context.Background()
	accountID := int64(702)

	acquired, err := cache.AcquireLock(ctx, accountID, "req-702", 10_000)
	require.NoError(t, err)
	require.True(t, acquired)
	firstExpiry := cache.locks[accountID].expireAt

	time.Sleep(5 * time.Millisecond)

	// 同一 requestID 重入：成功并续期
	acquired, err = cache.AcquireLock(ctx, accountID, "req-702", 10_000)
	require.NoError(t, err)
	require.True(t, acquired)
	require.True(t, cache.locks[accountID].expireAt.After(firstExpiry), "reentrant acquire should renew the TTL")
}

func TestUserMsgQueueCache_LockExpiryAllowsReacquire(t *testing.T) {
	cache := newUserMsgQueueTestCache(t)
	ctx := context.Background()
	accountID := int64(703)

	acquired, err := cache.AcquireLock(ctx, accountID, "req-703", 50)
	require.NoError(t, err)
	require.True(t, acquired)

	time.Sleep(100 * time.Millisecond)

	acquired, err = cache.AcquireLock(ctx, accountID, "other", 10_000)
	require.NoError(t, err)
	require.True(t, acquired, "expired lock should be re-acquirable by another owner")
}

func TestUserMsgQueueCache_ReleaseRecordsLastCompleted(t *testing.T) {
	cache := newUserMsgQueueTestCache(t)
	ctx := context.Background()
	accountID := int64(704)

	before, err := cache.GetCurrentTimeMs(ctx)
	require.NoError(t, err)

	acquired, err := cache.AcquireLock(ctx, accountID, "req-704", 10_000)
	require.NoError(t, err)
	require.True(t, acquired)
	released, err := cache.ReleaseLock(ctx, accountID, "req-704")
	require.NoError(t, err)
	require.True(t, released)

	lastMs, err := cache.GetLastCompletedMs(ctx, accountID)
	require.NoError(t, err)
	require.GreaterOrEqual(t, lastMs, before)

	// 未释放过的账号没有完成时间
	lastMs, err = cache.GetLastCompletedMs(ctx, 999)
	require.NoError(t, err)
	require.Zero(t, lastMs)
}

func TestUserMsgQueueCache_ReconcileSweepsExpiredLocks(t *testing.T) {
	cache := newUserMsgQueueTestCache(t)
	ctx := context.Background()

	acquired, err := cache.AcquireLock(ctx, 705, "req-705", 50)
	require.NoError(t, err)
	require.True(t, acquired)
	acquired, err = cache.AcquireLock(ctx, 706, "req-706", 10_000)
	require.NoError(t, err)
	require.True(t, acquired)

	time.Sleep(100 * time.Millisecond)

	cleaned, err := cache.ReconcileExpiredLockCandidates(ctx, 1000)
	require.NoError(t, err)
	require.Zero(t, cleaned, "进程内实现不存在异常锁，cleaned 恒为 0")

	cache.mu.Lock()
	defer cache.mu.Unlock()
	_, expiredGone := cache.locks[705]
	_, liveKept := cache.locks[706]
	require.False(t, expiredGone, "过期槽位应被清扫")
	require.True(t, liveKept, "存活锁不受影响")
}
