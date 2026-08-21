package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 注：原文件基于真实 Redis（IntegrationRedisSuite）编写，缓存实现切换为进程内
// 内存后改为直接实例化内存实现测语义。
//   - TTL 内省（rdb.TTL）改为注入 nowFn 测试时钟验证过期语义
//   - 活跃索引（active index）相关用例已移除：该索引是为避免 Redis SCAN 的性能优化，
//     进程内实现直接遍历 map，索引不复存在
//   - legacy wait sweep marker 用例已移除：内存状态随进程消亡，不存在跨生命周期的遗留键

// 测试用 TTL 配置（15 分钟，与默认值一致）
const testSlotTTLMinutes = 15

var testSlotTTL = time.Duration(testSlotTTLMinutes) * time.Minute

func newTestConcurrencyCache(t *testing.T) *concurrencyCache {
	t.Helper()
	return newMemoryConcurrencyCache(t, testSlotTTLMinutes, int(testSlotTTL.Seconds()))
}

func TestConcurrencyOpenAIWSIngressLeaseHardLimitRefreshAndRelease(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()
	apiKeyID := int64(9011)
	firstLeaseID := "ingress-first"
	secondLeaseID := "ingress-second"

	ok, err := cache.AcquireOpenAIWSIngressLease(ctx, apiKeyID, 1, firstLeaseID)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = cache.AcquireOpenAIWSIngressLease(ctx, apiKeyID, 1, secondLeaseID)
	require.NoError(t, err)
	require.False(t, ok, "a second live session must not exceed the API key limit")

	ok, err = cache.RefreshOpenAIWSIngressLease(ctx, apiKeyID, firstLeaseID)
	require.NoError(t, err)
	require.True(t, ok, "the current owner must be able to refresh its lease")

	require.NoError(t, cache.ReleaseOpenAIWSIngressLease(ctx, apiKeyID, firstLeaseID))
	ok, err = cache.AcquireOpenAIWSIngressLease(ctx, apiKeyID, 1, secondLeaseID)
	require.NoError(t, err)
	require.True(t, ok, "released capacity must become available immediately")
}

func TestConcurrencyOpenAIWSIngressLeaseReapsCrashedLease(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()
	apiKeyID := int64(9012)

	fakeNow := time.Now().Unix()
	cache.nowFn = func() int64 { return fakeNow }

	// 预置一个已过期（崩溃）的租约和一个仍活跃的租约
	cache.slots[openAIWSIngressLeaseKey(apiKeyID)] = map[string]int64{
		"crashed-instance":    fakeNow - openAIWSIngressLeaseTTLSeconds - 1,
		"live-other-instance": fakeNow,
	}

	ok, err := cache.AcquireOpenAIWSIngressLease(ctx, apiKeyID, 2, "new-instance")
	require.NoError(t, err)
	require.True(t, ok, "the crashed member should be reaped before enforcing the limit")

	members := cache.slots[openAIWSIngressLeaseKey(apiKeyID)]
	require.NotContains(t, members, "crashed-instance")
	require.Contains(t, members, "live-other-instance", "a live lease owned by another owner must be preserved")
	require.Len(t, members, 2)

	// 刷新不重建已丢失的租约
	fakeNow += openAIWSIngressLeaseTTLSeconds + 1
	ok, err = cache.RefreshOpenAIWSIngressLease(ctx, apiKeyID, "new-instance")
	require.NoError(t, err)
	require.False(t, ok, "expired lease must not be recreated by refresh")
}

func TestConcurrencyLiveLeaseCountsTowardRegularAccountAndUserLimits(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	var liveCache service.LiveConcurrencyCache = cache
	ctx := context.Background()

	accountID := int64(9101)
	userID := int64(9102)
	apiKeyID := int64(9103)
	acquired, err := liveCache.AcquireLiveLease(ctx, accountID, 1, userID, 1, apiKeyID, "live-integration", false)
	require.NoError(t, err)
	require.True(t, acquired)

	regularAccount, err := cache.AcquireAccountSlot(ctx, accountID, 1, "regular-account")
	require.NoError(t, err)
	require.False(t, regularAccount)
	regularUser, err := cache.AcquireUserSlot(ctx, userID, 1, "regular-user")
	require.NoError(t, err)
	require.False(t, regularUser)

	refreshed, err := liveCache.RefreshLiveLease(ctx, accountID, userID, apiKeyID, "live-integration")
	require.NoError(t, err)
	require.True(t, refreshed)
	require.NoError(t, liveCache.ReleaseLiveLease(ctx, accountID, userID, apiKeyID, "live-integration"))
	regularAccount, err = cache.AcquireAccountSlot(ctx, accountID, 1, "regular-account")
	require.NoError(t, err)
	require.True(t, regularAccount)
}

func TestConcurrencyAccountSlotAcquireAndRelease(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()
	accountID := int64(10)
	reqID1, reqID2, reqID3 := "req1", "req2", "req3"

	ok, err := cache.AcquireAccountSlot(ctx, accountID, 2, reqID1)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = cache.AcquireAccountSlot(ctx, accountID, 2, reqID2)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = cache.AcquireAccountSlot(ctx, accountID, 2, reqID3)
	require.NoError(t, err)
	require.False(t, ok, "expected third acquire to fail")

	cur, err := cache.GetAccountConcurrency(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 2, cur, "concurrency mismatch")

	require.NoError(t, cache.ReleaseAccountSlot(ctx, accountID, reqID1))

	cur, err = cache.GetAccountConcurrency(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 1, cur, "expected 1 after release")
}

func TestConcurrencyAccountSlotDuplicateReqID(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()
	accountID := int64(12)

	ok, err := cache.AcquireAccountSlot(ctx, accountID, 2, "dup-req")
	require.NoError(t, err)
	require.True(t, ok)

	// Acquiring with same reqID should be idempotent
	ok, err = cache.AcquireAccountSlot(ctx, accountID, 2, "dup-req")
	require.NoError(t, err)
	require.True(t, ok)

	cur, err := cache.GetAccountConcurrency(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 1, cur, "expected concurrency=1 (idempotent)")
}

func TestConcurrencyAccountSlotReleaseIdempotent(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()
	accountID := int64(13)

	ok, err := cache.AcquireAccountSlot(ctx, accountID, 1, "release-test")
	require.NoError(t, err)
	require.True(t, ok)

	require.NoError(t, cache.ReleaseAccountSlot(ctx, accountID, "release-test"))
	// Releasing again should not error
	require.NoError(t, cache.ReleaseAccountSlot(ctx, accountID, "release-test"))
	// Releasing non-existent should not error
	require.NoError(t, cache.ReleaseAccountSlot(ctx, accountID, "non-existent"))

	cur, err := cache.GetAccountConcurrency(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 0, cur)
}

func TestConcurrencyAccountSlotMaxZero(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ok, err := cache.AcquireAccountSlot(context.Background(), 14, 0, "max-zero-test")
	require.NoError(t, err)
	require.False(t, ok, "expected acquire to fail with max=0")
}

func TestConcurrencyAccountSlotExpiry(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()
	accountID := int64(15)

	fakeNow := time.Now().Unix()
	cache.nowFn = func() int64 { return fakeNow }

	ok, err := cache.AcquireAccountSlot(ctx, accountID, 1, "req-expiring")
	require.NoError(t, err)
	require.True(t, ok)

	// 槽位 TTL 之后过期成员被裁剪，可以重新占槽
	fakeNow += int64(testSlotTTL.Seconds()) + 1
	cur, err := cache.GetAccountConcurrency(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 0, cur, "expired slot must not be counted")

	ok, err = cache.AcquireAccountSlot(ctx, accountID, 1, "req-after-expiry")
	require.NoError(t, err)
	require.True(t, ok)
}

func TestConcurrencyUserSlotAcquireAndRelease(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()
	userID := int64(42)

	ok, err := cache.AcquireUserSlot(ctx, userID, 1, "req1")
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = cache.AcquireUserSlot(ctx, userID, 1, "req2")
	require.NoError(t, err)
	require.False(t, ok, "expected second acquire to fail at max=1")

	cur, err := cache.GetUserConcurrency(ctx, userID)
	require.NoError(t, err)
	require.Equal(t, 1, cur)

	require.NoError(t, cache.ReleaseUserSlot(ctx, userID, "req1"))
	// Releasing a non-existent slot should not error
	require.NoError(t, cache.ReleaseUserSlot(ctx, userID, "non-existent"))

	cur, err = cache.GetUserConcurrency(ctx, userID)
	require.NoError(t, err)
	require.Equal(t, 0, cur, "expected concurrency=0 after release")
}

func TestConcurrencyAPIKeySlotTrackReleaseAndBatchCount(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	var apiKeyCache service.APIKeyConcurrencyCache = cache
	ctx := context.Background()
	apiKeyID := int64(300)
	emptyAPIKeyID := int64(301)

	require.NoError(t, apiKeyCache.TrackAPIKeySlot(ctx, apiKeyID, "req1"))
	require.NoError(t, apiKeyCache.TrackAPIKeySlot(ctx, apiKeyID, "req2"))

	counts, err := apiKeyCache.GetAPIKeyConcurrencyBatch(ctx, []int64{apiKeyID, emptyAPIKeyID})
	require.NoError(t, err)
	require.Equal(t, map[int64]int{apiKeyID: 2, emptyAPIKeyID: 0}, counts)

	require.NoError(t, apiKeyCache.ReleaseAPIKeySlot(ctx, apiKeyID, "req1"))
	counts, err = apiKeyCache.GetAPIKeyConcurrencyBatch(ctx, []int64{apiKeyID})
	require.NoError(t, err)
	require.Equal(t, 1, counts[apiKeyID])

	require.NoError(t, apiKeyCache.ReleaseAPIKeySlot(ctx, apiKeyID, "req2"))
	counts, err = apiKeyCache.GetAPIKeyConcurrencyBatch(ctx, []int64{apiKeyID})
	require.NoError(t, err)
	require.Equal(t, 0, counts[apiKeyID])
}

func TestConcurrencyWaitQueueIncrementAndDecrement(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()
	userID := int64(20)

	ok, err := cache.IncrementWaitCount(ctx, userID, 2)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = cache.IncrementWaitCount(ctx, userID, 2)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = cache.IncrementWaitCount(ctx, userID, 2)
	require.NoError(t, err)
	require.False(t, ok, "expected wait increment over max to fail")

	require.NoError(t, cache.DecrementWaitCount(ctx, userID))

	wc := cache.waits[waitQueueKey(userID)]
	require.NotNil(t, wc)
	require.Equal(t, int64(1), wc.count, "expected wait count 1")
}

func TestConcurrencyWaitQueueDecrementNoNegative(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()
	userID := int64(300)

	// Decrement on non-existent key - should not error and should not create negative value
	require.NoError(t, cache.DecrementWaitCount(ctx, userID))
	require.Zero(t, cache.waitCountLocked(waitQueueKey(userID)))

	// Set count to 1, then decrement twice
	ok, err := cache.IncrementWaitCount(ctx, userID, 5)
	require.NoError(t, err)
	require.True(t, ok)

	require.NoError(t, cache.DecrementWaitCount(ctx, userID))
	// Decrement again on 0 - should not go negative
	require.NoError(t, cache.DecrementWaitCount(ctx, userID))
	require.Zero(t, cache.waitCountLocked(waitQueueKey(userID)), "expected non-negative wait count")
}

func TestConcurrencyAccountWaitQueueIncrementAndDecrement(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()
	accountID := int64(30)

	ok, err := cache.IncrementAccountWaitCount(ctx, accountID, 2)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = cache.IncrementAccountWaitCount(ctx, accountID, 2)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = cache.IncrementAccountWaitCount(ctx, accountID, 2)
	require.NoError(t, err)
	require.False(t, ok, "expected account wait increment over max to fail")

	waiting, err := cache.GetAccountWaitingCount(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 2, waiting)

	require.NoError(t, cache.DecrementAccountWaitCount(ctx, accountID))

	waiting, err = cache.GetAccountWaitingCount(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 1, waiting)
}

func TestConcurrencyAccountWaitingCountMissing(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	waiting, err := cache.GetAccountWaitingCount(context.Background(), 999)
	require.NoError(t, err)
	require.Equal(t, 0, waiting)
}

func TestConcurrencyGetAccountConcurrencyMissing(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	cur, err := cache.GetAccountConcurrency(context.Background(), 999)
	require.NoError(t, err)
	require.Equal(t, 0, cur)
}

func TestConcurrencyGetUserConcurrencyMissing(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	cur, err := cache.GetUserConcurrency(context.Background(), 999)
	require.NoError(t, err)
	require.Equal(t, 0, cur)
}

func TestConcurrencyGetAccountsLoadBatch(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()

	account1 := int64(100)
	account2 := int64(101)
	account3 := int64(102)

	// Account 1: 2/3 slots used, 1 waiting
	ok, err := cache.AcquireAccountSlot(ctx, account1, 3, "req1")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = cache.AcquireAccountSlot(ctx, account1, 3, "req2")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = cache.IncrementAccountWaitCount(ctx, account1, 5)
	require.NoError(t, err)
	require.True(t, ok)

	// Account 2: 1/2 slots used, 0 waiting
	ok, err = cache.AcquireAccountSlot(ctx, account2, 2, "req3")
	require.NoError(t, err)
	require.True(t, ok)

	// Account 3: 0/1 slots used, 0 waiting (idle)

	accounts := []service.AccountWithConcurrency{
		{ID: account1, MaxConcurrency: 3},
		{ID: account2, MaxConcurrency: 2},
		{ID: account3, MaxConcurrency: 1},
	}

	loadMap, err := cache.GetAccountsLoadBatch(ctx, accounts)
	require.NoError(t, err)
	require.Len(t, loadMap, 3)

	// account1: (2 + 1) / 3 = 100%
	load1 := loadMap[account1]
	require.NotNil(t, load1)
	require.Equal(t, account1, load1.AccountID)
	require.Equal(t, 2, load1.CurrentConcurrency)
	require.Equal(t, 1, load1.WaitingCount)
	require.Equal(t, 100, load1.LoadRate)

	// account2: (1 + 0) / 2 = 50%
	load2 := loadMap[account2]
	require.NotNil(t, load2)
	require.Equal(t, 1, load2.CurrentConcurrency)
	require.Equal(t, 0, load2.WaitingCount)
	require.Equal(t, 50, load2.LoadRate)

	// account3: 0%
	load3 := loadMap[account3]
	require.NotNil(t, load3)
	require.Equal(t, 0, load3.CurrentConcurrency)
	require.Equal(t, 0, load3.WaitingCount)
	require.Equal(t, 0, load3.LoadRate)
}

func TestConcurrencyGetAccountsLoadBatchEmpty(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	loadMap, err := cache.GetAccountsLoadBatch(context.Background(), []service.AccountWithConcurrency{})
	require.NoError(t, err)
	require.Empty(t, loadMap)
}

func TestConcurrencyGetUsersLoadBatch(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()

	user1 := int64(110)
	user2 := int64(111)

	ok, err := cache.AcquireUserSlot(ctx, user1, 2, "req1")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = cache.IncrementWaitCount(ctx, user1, 5)
	require.NoError(t, err)
	require.True(t, ok)

	loadMap, err := cache.GetUsersLoadBatch(ctx, []service.UserWithConcurrency{
		{ID: user1, MaxConcurrency: 2},
		{ID: user2, MaxConcurrency: 4},
	})
	require.NoError(t, err)
	require.Len(t, loadMap, 2)

	// user1: (1 + 1) / 2 = 100%
	require.Equal(t, 1, loadMap[user1].CurrentConcurrency)
	require.Equal(t, 1, loadMap[user1].WaitingCount)
	require.Equal(t, 100, loadMap[user1].LoadRate)
	// user2: idle
	require.Equal(t, 0, loadMap[user2].CurrentConcurrency)
	require.Equal(t, 0, loadMap[user2].WaitingCount)
	require.Equal(t, 0, loadMap[user2].LoadRate)
}

func TestConcurrencyCleanupExpiredAccountSlots(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()
	accountID := int64(200)

	fakeNow := time.Now().Unix()
	cache.nowFn = func() int64 { return fakeNow }

	for _, reqID := range []string{"req1", "req2", "req3"} {
		ok, err := cache.AcquireAccountSlot(ctx, accountID, 5, reqID)
		require.NoError(t, err)
		require.True(t, ok)
	}

	cur, err := cache.GetAccountConcurrency(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 3, cur)

	// 手动把 req1/req2 的时间戳改为已过期（模拟槽位超时）
	expiredTime := fakeNow - int64(testSlotTTL.Seconds()) - 10
	cache.slots[accountSlotKey(accountID)]["req1"] = expiredTime
	cache.slots[accountSlotKey(accountID)]["req2"] = expiredTime

	require.NoError(t, cache.CleanupExpiredAccountSlots(ctx, accountID))

	cur, err = cache.GetAccountConcurrency(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 1, cur)

	require.Equal(t, map[string]int64{"req3": fakeNow}, cache.slots[accountSlotKey(accountID)])
}

func TestConcurrencyCleanupExpiredAccountSlotsNoExpired(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()
	accountID := int64(201)

	ok, err := cache.AcquireAccountSlot(ctx, accountID, 5, "req1")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = cache.AcquireAccountSlot(ctx, accountID, 5, "req2")
	require.NoError(t, err)
	require.True(t, ok)

	require.NoError(t, cache.CleanupExpiredAccountSlots(ctx, accountID))

	cur, err := cache.GetAccountConcurrency(ctx, accountID)
	require.NoError(t, err)
	require.Equal(t, 2, cur)
}

func TestConcurrencyCleanupExpiredAccountSlotKeys(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()

	fakeNow := time.Now().Unix()
	cache.nowFn = func() int64 { return fakeNow }

	// 账号 301：有过期 + 新鲜成员；账号 302：只有过期成员；用户 303：只有过期成员
	ok, err := cache.AcquireAccountSlot(ctx, 301, 5, "fresh")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = cache.AcquireAccountSlot(ctx, 302, 5, "expired-only")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = cache.AcquireUserSlot(ctx, 303, 5, "user-expired")
	require.NoError(t, err)
	require.True(t, ok)

	expiredTime := fakeNow - int64(testSlotTTL.Seconds()) - 10
	cache.slots[accountSlotKey(301)]["expired"] = expiredTime
	cache.slots[accountSlotKey(302)]["expired-only"] = expiredTime
	cache.slots[userSlotKey(303)]["user-expired"] = expiredTime

	require.NoError(t, cache.CleanupExpiredAccountSlotKeys(ctx))

	require.Equal(t, map[string]int64{"fresh": fakeNow}, cache.slots[accountSlotKey(301)])
	require.NotContains(t, cache.slots, accountSlotKey(302), "empty slot set should be deleted")
	require.NotContains(t, cache.slots, userSlotKey(303))
}

func TestConcurrencyCleanupStaleProcessSlots(t *testing.T) {
	cache := newTestConcurrencyCache(t)
	ctx := context.Background()

	// 预置：当前进程（keep- 前缀）与旧进程槽位混存；另有 API Key 槽位与等待计数。
	for account, members := range map[int64][]string{
		901: {"oldproc-1", "keep-1"},
	} {
		for _, m := range members {
			ok, err := cache.AcquireAccountSlot(ctx, account, 10, m)
			require.NoError(t, err)
			require.True(t, ok)
		}
	}
	ok, err := cache.AcquireUserSlot(ctx, 902, 10, "oldproc-2")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = cache.AcquireUserSlot(ctx, 902, 10, "keep-2")
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, cache.TrackAPIKeySlot(ctx, 903, "oldproc-3"))
	require.NoError(t, cache.TrackAPIKeySlot(ctx, 903, "keep-3"))
	ok, err = cache.IncrementWaitCount(ctx, 902, 10)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = cache.IncrementAccountWaitCount(ctx, 901, 10)
	require.NoError(t, err)
	require.True(t, ok)

	require.NoError(t, cache.CleanupStaleProcessSlots(ctx, "keep-"))

	// 旧进程槽位被清除，当前进程槽位保留
	require.Len(t, cache.slots[accountSlotKey(901)], 1)
	require.Contains(t, cache.slots[accountSlotKey(901)], "keep-1")
	require.Len(t, cache.slots[userSlotKey(902)], 1)
	require.Contains(t, cache.slots[userSlotKey(902)], "keep-2")

	// API Key 槽位（stats-only）不在启动清理范围内
	require.Contains(t, cache.slots[apiKeySlotKey(903)], "keep-3")
	require.Contains(t, cache.slots[apiKeySlotKey(903)], "oldproc-3")

	// 等待计数全部清空（属于已死进程）
	waiting, err := cache.GetAccountWaitingCount(ctx, 901)
	require.NoError(t, err)
	require.Equal(t, 0, waiting)
	require.Empty(t, cache.waits)

	// 空前缀是 no-op
	require.NoError(t, cache.CleanupStaleProcessSlots(ctx, ""))
}
