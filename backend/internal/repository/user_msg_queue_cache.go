package repository

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// 进程内实现说明（SQLite-only 单机单进程部署）：
// 原 Redis 方案用 STRING 锁 + ZSET 锁索引 + 后台 reconcile 清理异常锁，
// 是为了多实例共享与崩溃恢复。单进程下：
//   - 锁退化为进程内 map（accountID -> owner + 过期时间），互斥锁保证原子性；
//   - 过期在访问时惰性判定，不存在「无 TTL 的异常锁」，因此锁索引与
//     ReconcileExpiredLockCandidates 退化为定期清扫过期槽位（cleaned 恒为 0）；
//   - 「上次完成时间」仍写入 memoryStore（60s TTL），与原 EX 60 语义一致；
//   - 时间源从 Redis TIME 换为本地时钟（单进程内天然一致）。
const (
	umqKeyPrefix  = "umq:"
	umqLastSuffix = ":last" // STRING (毫秒时间戳), 60s TTL

	// umqLastCompletedTTL 完成时间标记的保留时长（与原 Redis EX 60 一致）。
	umqLastCompletedTTL = 60 * time.Second
)

// umqLockEntry 账号级串行锁的进程内状态。
type umqLockEntry struct {
	owner    string
	expireAt time.Time
}

type userMsgQueueCache struct {
	store *memoryStore
	mu    sync.Mutex
	locks map[int64]*umqLockEntry
}

// NewUserMsgQueueCache 创建用户消息队列缓存
func NewUserMsgQueueCache(store *memoryStore) service.UserMsgQueueCache {
	return &userMsgQueueCache{
		store: store,
		locks: make(map[int64]*umqLockEntry),
	}
}

func umqLastKey(accountID int64) string {
	return umqKeyPrefix + "{" + strconv.FormatInt(accountID, 10) + "}" + umqLastSuffix
}

// AcquireLock 尝试获取账号级串行锁。
// 语义与原 Lua 脚本一致：
//   - 锁被他人持有且未过期：返回 false；
//   - 锁由同一 requestID 持有（重入）：续期并返回 true；
//   - 锁不存在或已过期：获取成功并按 lockTtlMs 设置过期时间。
func (c *userMsgQueueCache) AcquireLock(_ context.Context, accountID int64, requestID string, lockTtlMs int) (bool, error) {
	ttl := time.Duration(lockTtlMs) * time.Millisecond
	now := time.Now()

	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.locks[accountID]; ok && now.Before(cur.expireAt) {
		if cur.owner == requestID {
			cur.expireAt = now.Add(ttl)
			return true, nil
		}
		return false, nil
	}
	c.locks[accountID] = &umqLockEntry{owner: requestID, expireAt: now.Add(ttl)}
	return true, nil
}

// ReleaseLock 释放锁并记录完成时间。
// 仅当锁仍由 requestID 持有（且未过期）时才释放，语义同原 compare-and-delete 脚本。
func (c *userMsgQueueCache) ReleaseLock(_ context.Context, accountID int64, requestID string) (bool, error) {
	now := time.Now()

	c.mu.Lock()
	if cur, ok := c.locks[accountID]; !ok || !now.Before(cur.expireAt) || cur.owner != requestID {
		c.mu.Unlock()
		return false, nil
	}
	delete(c.locks, accountID)
	c.mu.Unlock()

	c.store.Set(umqLastKey(accountID), strconv.FormatInt(now.UnixMilli(), 10), umqLastCompletedTTL)
	return true, nil
}

// GetLastCompletedMs 获取上次完成时间（毫秒时间戳）
func (c *userMsgQueueCache) GetLastCompletedMs(_ context.Context, accountID int64) (int64, error) {
	return c.store.GetInt(umqLastKey(accountID)), nil
}

// GetCurrentTimeMs 获取当前时间（毫秒）。单进程下本地时钟即唯一时间源。
func (c *userMsgQueueCache) GetCurrentTimeMs(_ context.Context) (int64, error) {
	return time.Now().UnixMilli(), nil
}

// ReconcileExpiredLockCandidates 清扫已自然过期的锁槽位（内存 hygiene）。
// 进程内锁不存在「无 TTL 异常锁」或索引滞后问题（原 reconcile 的两类目标），
// 因此 cleaned 恒为 0；返回 0, nil 保持接口语义。
func (c *userMsgQueueCache) ReconcileExpiredLockCandidates(_ context.Context, _ int) (int, error) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	for accountID, lock := range c.locks {
		if !now.Before(lock.expireAt) {
			delete(c.locks, accountID)
		}
	}
	return 0, nil
}
