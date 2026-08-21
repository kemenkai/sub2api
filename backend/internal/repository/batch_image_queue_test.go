//go:build unit

package repository

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func newBatchImageQueueTest(t *testing.T) *batchImageQueue {
	t.Helper()
	return newBatchImageQueueWithOptions(NewMemoryStore(), batchImageQueueOptions{
		InflightTTL: time.Hour,
		LockTTL:     time.Minute,
	})
}

func TestBatchImageQueue_DuplicateEnqueueReturnsAlreadyQueued(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)
	batchID := "imgbatch_duplicate"

	require.NoError(t, queue.Enqueue(ctx, batchID))
	err := queue.Enqueue(ctx, batchID)
	require.Error(t, err)
	require.True(t, errors.Is(err, service.ErrBatchImageAlreadyQueued))
}

func TestBatchImageQueue_RequeueAfterMovesJobFromActiveToDelayed(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)
	batchID := "imgbatch_requeue_after"
	queue.active[batchID] = time.Now().UnixMilli()

	require.NoError(t, queue.RequeueAfter(ctx, batchID, time.Minute))
	_, inActive := queue.active[batchID]
	require.False(t, inActive)
	due, inDelayed := queue.delayed[batchID]
	require.True(t, inDelayed)
	require.Greater(t, due, time.Now().UnixMilli())
}

func TestBatchImageQueue_MoveDueDelayedToReadyMovesDueJobs(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)
	dueBatchID := "imgbatch_due"
	futureBatchID := "imgbatch_future"
	now := time.Now()
	queue.delayed[dueBatchID] = now.Add(-time.Second).UnixMilli()
	queue.delayed[futureBatchID] = now.Add(time.Hour).UnixMilli()

	moved, err := queue.MoveDueDelayedToReady(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, 1, moved)
	_, dueStillDelayed := queue.delayed[dueBatchID]
	require.False(t, dueStillDelayed)
	_, futureStillDelayed := queue.delayed[futureBatchID]
	require.True(t, futureStillDelayed)

	reserved, err := queue.Reserve(ctx, time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, dueBatchID, reserved.BatchID)
}

func TestBatchImageQueue_RecoverStaleActiveMovesStaleJobsToReady(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)
	staleBatchID := "imgbatch_stale"
	recentBatchID := "imgbatch_recent"
	now := time.Now()
	queue.active[staleBatchID] = now.Add(-time.Hour).UnixMilli()
	queue.active[recentBatchID] = now.UnixMilli()

	moved, err := queue.RecoverStaleActive(ctx, 10*time.Minute, 10)
	require.NoError(t, err)
	require.Equal(t, 1, moved)
	_, staleStillActive := queue.active[staleBatchID]
	require.False(t, staleStillActive)
	_, recentStillActive := queue.active[recentBatchID]
	require.True(t, recentStillActive)

	reserved, err := queue.Reserve(ctx, time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, staleBatchID, reserved.BatchID)
}

func TestBatchImageQueue_JobLockReleaseOnlyDeletesMatchingToken(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)
	batchID := "imgbatch_lock"

	lock, ok, err := queue.TryAcquireJobLock(ctx, batchID, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)

	// 模拟他人接管锁：token 不匹配的 Release 不得误删。
	queue.locks[queue.lockKey(batchID)] = &batchImageJobLockEntry{token: "other-token", expireAt: time.Now().Add(time.Minute)}
	require.NoError(t, lock.Release(ctx))
	cur, exists := queue.locks[queue.lockKey(batchID)]
	require.True(t, exists)
	require.Equal(t, "other-token", cur.token)

	delete(queue.locks, queue.lockKey(batchID))
	lock, ok, err = queue.TryAcquireJobLock(ctx, batchID, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, lock.Release(ctx))
	_, exists = queue.locks[queue.lockKey(batchID)]
	require.False(t, exists)
}

func TestBatchImageQueue_ReserveAtomicallyMovesJobToActive(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)
	batchID := "imgbatch_reserve"
	require.NoError(t, queue.Enqueue(ctx, batchID))

	reserved, err := queue.Reserve(ctx, time.Second)
	require.NoError(t, err)
	require.Equal(t, batchID, reserved.BatchID)

	// 弹出与写入 active 必须原子完成：ready 已空，active 中有该 job。
	require.Empty(t, queue.ready)
	score, ok := queue.active[batchID]
	require.True(t, ok)
	require.Positive(t, score)
}

func TestBatchImageQueue_ReserveFIFOOrder(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)
	require.NoError(t, queue.Enqueue(ctx, "imgbatch_fifo_a"))
	require.NoError(t, queue.Enqueue(ctx, "imgbatch_fifo_b"))

	first, err := queue.Reserve(ctx, time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, "imgbatch_fifo_a", first.BatchID)
	second, err := queue.Reserve(ctx, time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, "imgbatch_fifo_b", second.BatchID)
}

func TestBatchImageQueue_ReserveReturnsEmptyAfterTimeout(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)

	start := time.Now()
	_, err := queue.Reserve(ctx, 50*time.Millisecond)
	require.ErrorIs(t, err, service.ErrBatchImageQueueEmpty)
	require.Less(t, time.Since(start), 5*time.Second)
}

func TestBatchImageQueue_ReserveDropsInvalidPayload(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)
	queue.ready = append(queue.ready, "not-a-batch-id")

	_, err := queue.Reserve(ctx, 10*time.Millisecond)
	require.ErrorIs(t, err, service.ErrInvalidBatchImageQueuePayload)
	// 非法 payload 不得残留在 active，否则 stale 恢复会无限重投。
	_, inActive := queue.active["not-a-batch-id"]
	require.False(t, inActive)
}

func TestBatchImageQueue_HeartbeatOnlyRefreshesExistingActiveMember(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)
	batchID := "imgbatch_heartbeat"

	// 不在 active 中：心跳不得创建幽灵成员。
	require.NoError(t, queue.Heartbeat(ctx, batchID))
	_, inActive := queue.active[batchID]
	require.False(t, inActive)

	queue.active[batchID] = 1
	require.NoError(t, queue.Heartbeat(ctx, batchID))
	require.Greater(t, queue.active[batchID], int64(1))
}

func TestBatchImageQueue_AckReleasesInflightDeduplication(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)
	batchID := "imgbatch_ack"

	require.NoError(t, queue.Enqueue(ctx, batchID))
	_, err := queue.Reserve(ctx, time.Millisecond)
	require.NoError(t, err)
	require.NoError(t, queue.Ack(ctx, batchID))

	// inflight 去重键已删除：同 batchID 可重新入队
	require.NoError(t, queue.Enqueue(ctx, batchID))
}

func TestBatchImageQueue_JobLockRefreshExtendsTTLOnlyForHolder(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)
	batchID := "imgbatch_lock_refresh"

	lock, ok, err := queue.TryAcquireJobLock(ctx, batchID, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	refresher, isRefresher := lock.(service.BatchImageJobLockRefresher)
	require.True(t, isRefresher)

	require.NoError(t, refresher.Refresh(ctx, 10*time.Minute))
	expireAt := queue.locks[queue.lockKey(batchID)].expireAt
	require.Greater(t, time.Until(expireAt), 5*time.Minute)

	// token 不匹配时不得续期他人持有的锁。
	queue.locks[queue.lockKey(batchID)] = &batchImageJobLockEntry{token: "other-token", expireAt: time.Now().Add(time.Minute)}
	require.NoError(t, refresher.Refresh(ctx, 10*time.Minute))
	expireAt = queue.locks[queue.lockKey(batchID)].expireAt
	require.LessOrEqual(t, time.Until(expireAt), time.Minute)
}

func TestBatchImageQueue_JobLockNotAcquiredWhileHeld(t *testing.T) {
	ctx := context.Background()
	queue := newBatchImageQueueTest(t)
	batchID := "imgbatch_lock_held"

	_, ok, err := queue.TryAcquireJobLock(ctx, batchID, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)

	_, ok, err = queue.TryAcquireJobLock(ctx, batchID, time.Minute)
	require.NoError(t, err)
	require.False(t, ok, "held lock must block a second acquisition")
}
