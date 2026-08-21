package service

import (
	"context"
	"database/sql"
	"hash/fnv"
	"sync"
)

func hashAdvisoryLockID(key string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return int64(h.Sum64())
}

// SQLite-only 本地部署为单进程，原 PG advisory lock 用进程内互斥锁替代：
// 相同 lockID 的锁全局唯一，TryLock 语义对应 pg_try_advisory_lock。
// db 参数保留仅为兼容既有调用签名。
var advisoryLockRegistry sync.Map // map[int64]*sync.Mutex

func advisoryLockMutex(lockID int64) *sync.Mutex {
	mu, _ := advisoryLockRegistry.LoadOrStore(lockID, &sync.Mutex{})
	return mu.(*sync.Mutex)
}

func tryAcquireDBAdvisoryLock(ctx context.Context, db *sql.DB, lockID int64) (func(), bool) {
	release, acquired, _ := tryAcquireDBAdvisoryLockWithError(ctx, db, lockID)
	return release, acquired
}

// tryAcquireProcessAdvisoryLock 与 tryAcquireDBAdvisoryLock 等价但不需要 db 句柄，
// 供没有 *sql.DB 字段的后台任务（如 alert evaluator / scheduled report）使用。
func tryAcquireProcessAdvisoryLock(lockID int64) (func(), bool) {
	mu := advisoryLockMutex(lockID)
	if !mu.TryLock() {
		return nil, false
	}
	var once sync.Once
	release := func() {
		once.Do(mu.Unlock)
	}
	return release, true
}

func tryAcquireDBAdvisoryLockWithError(ctx context.Context, db *sql.DB, lockID int64) (func(), bool, error) {
	if db == nil {
		return nil, false, nil
	}
	mu := advisoryLockMutex(lockID)
	if !mu.TryLock() {
		return nil, false, nil
	}
	var once sync.Once
	release := func() {
		once.Do(mu.Unlock)
	}
	return release, true, nil
}
