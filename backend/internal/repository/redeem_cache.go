package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	redeemRateLimitKeyPrefix = "redeem:ratelimit:v2:"
	redeemLockKeyPrefix      = "redeem:lock:"
	redeemRateLimitWindow    = 10 * time.Minute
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
}

func NewRedeemCache(store *memoryStore) service.RedeemCache {
	return &redeemCache{store: store}
}

func (c *redeemCache) GetRedeemAttemptCount(ctx context.Context, userID int64) (int, error) {
	key := redeemRateLimitKey(userID)
	return int(c.store.GetInt(key)), nil
}

// IncrementRedeemAttemptCount 固定窗口计数：仅在计数器新建（或缺失 TTL）时设置窗口，
// 后续递增不再刷新过期时间（对应上游 INCR + 条件 PEXPIRE 的 Lua 脚本语义）。
func (c *redeemCache) IncrementRedeemAttemptCount(ctx context.Context, userID int64) error {
	key := redeemRateLimitKey(userID)
	c.store.IncrWithTTL(key, redeemRateLimitWindow)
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
