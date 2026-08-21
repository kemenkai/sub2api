package repository

import (
	"context"
	"strings"
	"sync"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// contentModerationHashCache 已标记内容哈希集合（进程内实现）。
//
// 单进程语义说明：原 Redis Set（SAdd/SIsMember/SRem/SCard/DEL）退化为
// 进程内 map + 读写锁。memoryStore 不提供集合枚举能力（Clear/Count 需要遍历），
// 因此成员关系直接保存在实例内；构造函数仍接收 memoryStore 以保持签名一致。
type contentModerationHashCache struct {
	store *memoryStore // 保留以保持构造函数签名一致；集合本体在实例内

	mu     sync.RWMutex
	hashes map[string]struct{}
}

func NewContentModerationHashCache(store *memoryStore) service.ContentModerationHashCache {
	return &contentModerationHashCache{store: store, hashes: make(map[string]struct{})}
}

func (c *contentModerationHashCache) RecordFlaggedInputHash(ctx context.Context, inputHash string) error {
	inputHash = strings.TrimSpace(inputHash)
	if c == nil || inputHash == "" {
		return nil
	}
	c.mu.Lock()
	c.hashes[inputHash] = struct{}{}
	c.mu.Unlock()
	return nil
}

func (c *contentModerationHashCache) HasFlaggedInputHash(ctx context.Context, inputHash string) (bool, error) {
	inputHash = strings.TrimSpace(inputHash)
	if c == nil || inputHash == "" {
		return false, nil
	}
	c.mu.RLock()
	_, ok := c.hashes[inputHash]
	c.mu.RUnlock()
	return ok, nil
}

func (c *contentModerationHashCache) DeleteFlaggedInputHash(ctx context.Context, inputHash string) (bool, error) {
	inputHash = strings.TrimSpace(inputHash)
	if c == nil || inputHash == "" {
		return false, nil
	}
	c.mu.Lock()
	_, ok := c.hashes[inputHash]
	if ok {
		delete(c.hashes, inputHash)
	}
	c.mu.Unlock()
	return ok, nil
}

func (c *contentModerationHashCache) ClearFlaggedInputHashes(ctx context.Context) (int64, error) {
	if c == nil {
		return 0, nil
	}
	c.mu.Lock()
	n := int64(len(c.hashes))
	c.hashes = make(map[string]struct{})
	c.mu.Unlock()
	return n, nil
}

func (c *contentModerationHashCache) CountFlaggedInputHashes(ctx context.Context) (int64, error) {
	if c == nil {
		return 0, nil
	}
	c.mu.RLock()
	n := int64(len(c.hashes))
	c.mu.RUnlock()
	return n, nil
}
