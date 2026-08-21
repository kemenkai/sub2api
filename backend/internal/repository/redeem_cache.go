package repository

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	redeemRateLimitKeyPrefix = "redeem:ratelimit:"
	redeemLockKeyPrefix      = "redeem:lock:"
	redeemRateLimitDuration  = 24 * time.Hour
)

// redeemRateLimitKey generates the cache key for redeem attempt rate limiting.
func redeemRateLimitKey(userID int64) string {
	return fmt.Sprintf("%s%d", redeemRateLimitKeyPrefix, userID)
}

// redeemLockKey generates the cache key for redeem code locking.
func redeemLockKey(code string) string {
	return redeemLockKeyPrefix + code
}

type redeemCache struct {
	store *memoryStore
	mu    sync.Mutex // 序列化限流计数器的读-改-写
}

func NewRedeemCache(store *memoryStore) service.RedeemCache {
	return &redeemCache{store: store}
}

func (c *redeemCache) GetRedeemAttemptCount(ctx context.Context, userID int64) (int, error) {
	key := redeemRateLimitKey(userID)
	return int(c.store.GetInt(key)), nil
}

func (c *redeemCache) IncrementRedeemAttemptCount(ctx context.Context, userID int64) error {
	key := redeemRateLimitKey(userID)
	// 对应原 Pipeline(INCR + EXPIRE)：每次都刷新 TTL
	c.mu.Lock()
	defer c.mu.Unlock()
	count := c.store.GetInt(key) + 1
	c.store.Set(key, itoa64(count), redeemRateLimitDuration)
	return nil
}

func (c *redeemCache) AcquireRedeemLock(ctx context.Context, code string, ttl time.Duration) (bool, error) {
	key := redeemLockKey(code)
	return c.store.SetNX(key, "1", ttl), nil
}

func (c *redeemCache) ReleaseRedeemLock(ctx context.Context, code string) error {
	key := redeemLockKey(code)
	c.store.Delete(key)
	return nil
}
