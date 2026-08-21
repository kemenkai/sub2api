package repository

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const timeoutCounterPrefix = "timeout_count:account:"

// timeoutCounterCache 超时计数器缓存（进程内实现）。
//
// 单进程语义说明：原 Lua 脚本（INCR，首次创建时 EXPIRE）与
// memoryStore.IncrWithTTL 语义完全一致（固定窗口计数）。
type timeoutCounterCache struct {
	store *memoryStore

	// expireAt 记录每个计数器 key 的过期时间，用于 GetTimeoutCountTTL。
	// memoryStore 不提供 TTL 查询，进程内自行跟踪（进程重启后丢失，可接受：
	// 计数窗口本身很短，且该接口当前无调用方）。
	mu       sync.Mutex
	expireAt map[string]time.Time
}

// NewTimeoutCounterCache 创建超时计数器缓存实例
func NewTimeoutCounterCache(store *memoryStore) service.TimeoutCounterCache {
	return &timeoutCounterCache{store: store, expireAt: make(map[string]time.Time)}
}

// IncrementTimeoutCount 增加账户的超时计数，返回当前计数值
// windowMinutes 是计数窗口时间（分钟），超过此时间计数器会自动重置
func (c *timeoutCounterCache) IncrementTimeoutCount(ctx context.Context, accountID int64, windowMinutes int) (int64, error) {
	key := fmt.Sprintf("%s%d", timeoutCounterPrefix, accountID)

	ttlSeconds := windowMinutes * 60
	if ttlSeconds < 60 {
		ttlSeconds = 60 // 最小1分钟
	}
	ttl := time.Duration(ttlSeconds) * time.Second

	count := c.store.IncrWithTTL(key, ttl)
	if count == 1 {
		// 新建计数器：记录过期时间
		c.mu.Lock()
		c.expireAt[key] = time.Now().Add(ttl)
		c.mu.Unlock()
	}

	return count, nil
}

// GetTimeoutCount 获取账户当前的超时计数
func (c *timeoutCounterCache) GetTimeoutCount(ctx context.Context, accountID int64) (int64, error) {
	key := fmt.Sprintf("%s%d", timeoutCounterPrefix, accountID)
	return c.store.GetInt(key), nil
}

// ResetTimeoutCount 重置账户的超时计数
func (c *timeoutCounterCache) ResetTimeoutCount(ctx context.Context, accountID int64) error {
	key := fmt.Sprintf("%s%d", timeoutCounterPrefix, accountID)
	c.store.Delete(key)
	c.mu.Lock()
	delete(c.expireAt, key)
	c.mu.Unlock()
	return nil
}

// GetTimeoutCountTTL 获取计数器剩余过期时间
func (c *timeoutCounterCache) GetTimeoutCountTTL(ctx context.Context, accountID int64) (time.Duration, error) {
	key := fmt.Sprintf("%s%d", timeoutCounterPrefix, accountID)
	c.mu.Lock()
	expireAt, ok := c.expireAt[key]
	c.mu.Unlock()
	if !ok {
		return 0, nil
	}
	remaining := time.Until(expireAt)
	if remaining < 0 {
		return 0, nil
	}
	return remaining, nil
}
