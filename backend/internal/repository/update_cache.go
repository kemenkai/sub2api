package repository

import (
	"context"
	"errors"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const updateCacheKey = "update:latest"

// errUpdateCacheMiss 缓存未命中（对应原 redis.Nil 语义，调用方按 err != nil 处理）。
var errUpdateCacheMiss = errors.New("update cache miss")

type updateCache struct {
	store *memoryStore
}

func NewUpdateCache(store *memoryStore) service.UpdateCache {
	return &updateCache{store: store}
}

func (c *updateCache) GetUpdateInfo(ctx context.Context) (string, error) {
	val, found := c.store.Get(updateCacheKey)
	if !found {
		return "", errUpdateCacheMiss
	}
	return val, nil
}

func (c *updateCache) SetUpdateInfo(ctx context.Context, data string, ttl time.Duration) error {
	c.store.Set(updateCacheKey, data, ttl)
	return nil
}
