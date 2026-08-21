package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	apiKeyRateLimitKeyPrefix = "apikey:ratelimit:"
	apiKeyRateLimitDuration  = 24 * time.Hour
	apiKeyAuthCachePrefix    = "apikey:auth:"
)

// errAuthCacheMiss 对应原 redis.Nil：GetAuthCache 未命中时返回，
// 调用方（api_key_auth_cache_impl.go）把任何 error 都当作 miss 处理。
var errAuthCacheMiss = errors.New("api key auth cache miss")

// apiKeyRateLimitKey generates the cache key for API key creation rate limiting.
func apiKeyRateLimitKey(userID int64) string {
	return fmt.Sprintf("%s%d", apiKeyRateLimitKeyPrefix, userID)
}

func apiKeyAuthCacheKey(key string) string {
	return fmt.Sprintf("%s%s", apiKeyAuthCachePrefix, key)
}

// authCacheInvalidationBroker 是进程内 pub/sub，替代原 Redis channel
// authCacheInvalidateChannel。单进程部署下发布方与订阅方在同一个进程内，
// 语义保持 best-effort：订阅方积压（channel 满）时直接丢弃消息。
type authCacheInvalidationBroker struct {
	mu   sync.RWMutex
	subs map[int]chan string
	next int
}

func newAuthCacheInvalidationBroker() *authCacheInvalidationBroker {
	return &authCacheInvalidationBroker{subs: make(map[int]chan string)}
}

func (b *authCacheInvalidationBroker) publish(cacheKey string) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, ch := range b.subs {
		select {
		case ch <- cacheKey:
		default:
		}
	}
}

func (b *authCacheInvalidationBroker) subscribe() (int, chan string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.next++
	ch := make(chan string, 64)
	b.subs[b.next] = ch
	return b.next, ch
}

func (b *authCacheInvalidationBroker) unsubscribe(id int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.subs, id)
}

type apiKeyCache struct {
	store  *memoryStore
	broker *authCacheInvalidationBroker
}

func NewAPIKeyCache(store *memoryStore) service.APIKeyCache {
	return &apiKeyCache{store: store, broker: newAuthCacheInvalidationBroker()}
}

func (c *apiKeyCache) GetCreateAttemptCount(ctx context.Context, userID int64) (int, error) {
	return int(c.store.GetInt(apiKeyRateLimitKey(userID))), nil
}

func (c *apiKeyCache) IncrementCreateAttemptCount(ctx context.Context, userID int64) error {
	key := apiKeyRateLimitKey(userID)
	n := c.store.IncrWithTTL(key, apiKeyRateLimitDuration)
	// 原实现是 INCR+EXPIRE pipeline：每次递增都会把 TTL 重置为 24h（滑动窗口）。
	// 底座 IncrWithTTL 只在 key 创建时设置 TTL，这里用返回值重写一次以刷新 TTL。
	// 单进程下并发递增之间存在极小的覆盖窗口，对按用户限流计数无实际影响。
	c.store.Set(key, itoa64(n), apiKeyRateLimitDuration)
	return nil
}

func (c *apiKeyCache) DeleteCreateAttemptCount(ctx context.Context, userID int64) error {
	c.store.Delete(apiKeyRateLimitKey(userID))
	return nil
}

func (c *apiKeyCache) IncrementDailyUsage(ctx context.Context, apiKey string) error {
	// ttl=0：新建 key 不设置过期时间，与原 INCR 语义一致（过期由 SetDailyUsageExpiry 负责）。
	c.store.IncrWithTTL(apiKey, 0)
	return nil
}

func (c *apiKeyCache) SetDailyUsageExpiry(ctx context.Context, apiKey string, ttl time.Duration) error {
	// 对应 Redis EXPIRE：key 不存在时静默 no-op；存在时保留值、刷新 TTL。
	if val, ok := c.store.Get(apiKey); ok {
		c.store.Set(apiKey, val, ttl)
	}
	return nil
}

func (c *apiKeyCache) GetAuthCache(ctx context.Context, key string) (*service.APIKeyAuthCacheEntry, error) {
	val, ok := c.store.Get(apiKeyAuthCacheKey(key))
	if !ok {
		return nil, errAuthCacheMiss
	}
	var entry service.APIKeyAuthCacheEntry
	if err := json.Unmarshal([]byte(val), &entry); err != nil {
		return nil, err
	}
	return &entry, nil
}

func (c *apiKeyCache) SetAuthCache(ctx context.Context, key string, entry *service.APIKeyAuthCacheEntry, ttl time.Duration) error {
	if entry == nil {
		return nil
	}
	payload, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	c.store.Set(apiKeyAuthCacheKey(key), string(payload), ttl)
	return nil
}

func (c *apiKeyCache) DeleteAuthCache(ctx context.Context, key string) error {
	c.store.Delete(apiKeyAuthCacheKey(key))
	return nil
}

// PublishAuthCacheInvalidation publishes a cache invalidation message to all subscribers
// in this process (single-process deployment replaces the original Redis channel).
func (c *apiKeyCache) PublishAuthCacheInvalidation(ctx context.Context, cacheKey string) error {
	c.broker.publish(cacheKey)
	return nil
}

// SubscribeAuthCacheInvalidation subscribes to in-process cache invalidation messages.
// 与原 Redis 实现一致：订阅就绪后通过 NotifyAuthCacheSubscriptionReady 上报，
// 之后阻塞处理消息直到 ctx 取消，返回 ctx.Err()。
func (c *apiKeyCache) SubscribeAuthCacheInvalidation(ctx context.Context, handler func(cacheKey string)) error {
	id, ch := c.broker.subscribe()
	defer c.broker.unsubscribe(id)
	service.NotifyAuthCacheSubscriptionReady(ctx)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg := <-ch:
			handler(msg)
		}
	}
}
