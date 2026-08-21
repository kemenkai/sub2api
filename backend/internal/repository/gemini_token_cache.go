package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	oauthTokenKeyPrefix       = "oauth:token:"
	oauthRefreshLockKeyPrefix = "oauth:refresh_lock:"
)

// errGeminiTokenCacheMiss 缓存未命中（对应原 redis.Nil 语义，调用方按 err != nil 处理）。
var errGeminiTokenCacheMiss = errors.New("gemini token cache miss")

type geminiTokenCache struct {
	store *memoryStore
}

func NewGeminiTokenCache(store *memoryStore) service.GeminiTokenCache {
	return &geminiTokenCache{store: store}
}

func (c *geminiTokenCache) GetAccessToken(ctx context.Context, cacheKey string) (string, error) {
	key := fmt.Sprintf("%s%s", oauthTokenKeyPrefix, cacheKey)
	val, found := c.store.Get(key)
	if !found {
		return "", errGeminiTokenCacheMiss
	}
	return val, nil
}

func (c *geminiTokenCache) SetAccessToken(ctx context.Context, cacheKey string, token string, ttl time.Duration) error {
	key := fmt.Sprintf("%s%s", oauthTokenKeyPrefix, cacheKey)
	c.store.Set(key, token, ttl)
	return nil
}

func (c *geminiTokenCache) DeleteAccessToken(ctx context.Context, cacheKey string) error {
	key := fmt.Sprintf("%s%s", oauthTokenKeyPrefix, cacheKey)
	c.store.Delete(key)
	return nil
}

func (c *geminiTokenCache) AcquireRefreshLock(ctx context.Context, cacheKey string, ttl time.Duration) (bool, error) {
	key := fmt.Sprintf("%s%s", oauthRefreshLockKeyPrefix, cacheKey)
	return c.store.SetNX(key, "1", ttl), nil
}

func (c *geminiTokenCache) ReleaseRefreshLock(ctx context.Context, cacheKey string) error {
	key := fmt.Sprintf("%s%s", oauthRefreshLockKeyPrefix, cacheKey)
	c.store.Delete(key)
	return nil
}
