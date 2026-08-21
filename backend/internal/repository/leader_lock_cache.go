package repository

import (
	"context"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const leaderLockKeyPrefix = "leader:lock:"

// leaderLockCache 进程内 leader 锁实现（替代原 Redis SET NX + 比价删除 Lua）。
//
// 单进程语义：mu 把「读 owner + 条件删除」与 SetNX 串行化，
// 与原 Redis compare-and-delete 脚本语义等价——锁过期被他人重新获取后，
// 旧持有者的迟到释放不会误删新持有者的锁。
type leaderLockCache struct {
	store *memoryStore
	mu    sync.Mutex
}

// NewLeaderLockCache returns an in-process implementation of
// service.LeaderLockCache used by periodic background jobs to elect a single
// runner within this process.
func NewLeaderLockCache(store *memoryStore) service.LeaderLockCache {
	return &leaderLockCache{store: store}
}

func (c *leaderLockCache) TryAcquireLeaderLock(_ context.Context, key, owner string, ttl time.Duration) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.store.SetNX(leaderLockKeyPrefix+key, owner, ttl), nil
}

func (c *leaderLockCache) ReleaseLeaderLock(_ context.Context, key, owner string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := leaderLockKeyPrefix + key
	if cur, found := c.store.Get(k); found && cur == owner {
		c.store.Delete(k)
	}
	return nil
}
