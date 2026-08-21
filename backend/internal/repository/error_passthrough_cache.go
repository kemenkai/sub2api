package repository

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/model"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	errorPassthroughCacheKey = "error_passthrough_rules"
	errorPassthroughCacheTTL = 24 * time.Hour
)

// errorPassthroughCache 错误透传规则缓存（进程内实现）。
//
// 单机单进程语义说明：
//   - 原 Redis pub/sub 跨实例广播退化为进程内订阅列表：NotifyUpdate 直接调用
//     本进程内所有 SubscribeUpdates 注册的 handler，单进程下与广播语义等价。
type errorPassthroughCache struct {
	store      *memoryStore
	localCache []*model.ErrorPassthroughRule
	localMu    sync.RWMutex

	subsMu sync.Mutex
	nextID int64
	subs   map[int64]func()
}

// NewErrorPassthroughCache 创建错误透传规则缓存
func NewErrorPassthroughCache(store *memoryStore) service.ErrorPassthroughCache {
	return &errorPassthroughCache{
		store: store,
		subs:  make(map[int64]func()),
	}
}

// Get 从缓存获取规则列表
func (c *errorPassthroughCache) Get(ctx context.Context) ([]*model.ErrorPassthroughRule, bool) {
	// 先检查本地缓存
	c.localMu.RLock()
	if c.localCache != nil {
		rules := c.localCache
		c.localMu.RUnlock()
		return rules, true
	}
	c.localMu.RUnlock()

	// 从进程内存储获取
	data, found := c.store.Get(errorPassthroughCacheKey)
	if !found {
		return nil, false
	}

	var rules []*model.ErrorPassthroughRule
	if err := json.Unmarshal([]byte(data), &rules); err != nil {
		log.Printf("[ErrorPassthroughCache] Failed to unmarshal rules: %v", err)
		return nil, false
	}

	// 更新本地缓存
	c.localMu.Lock()
	c.localCache = rules
	c.localMu.Unlock()

	return rules, true
}

// Set 设置缓存
func (c *errorPassthroughCache) Set(ctx context.Context, rules []*model.ErrorPassthroughRule) error {
	data, err := json.Marshal(rules)
	if err != nil {
		return err
	}

	c.store.Set(errorPassthroughCacheKey, string(data), errorPassthroughCacheTTL)

	// 更新本地缓存
	c.localMu.Lock()
	c.localCache = rules
	c.localMu.Unlock()

	return nil
}

// Invalidate 使缓存失效
func (c *errorPassthroughCache) Invalidate(ctx context.Context) error {
	// 清除本地缓存
	c.localMu.Lock()
	c.localCache = nil
	c.localMu.Unlock()

	// 清除进程内存储缓存
	c.store.Delete(errorPassthroughCacheKey)
	return nil
}

// NotifyUpdate 通知所有订阅者刷新缓存（单进程：直接调用已注册的 handler）
func (c *errorPassthroughCache) NotifyUpdate(ctx context.Context) error {
	c.subsMu.Lock()
	subs := make([]func(), 0, len(c.subs))
	for _, handler := range c.subs {
		subs = append(subs, handler)
	}
	c.subsMu.Unlock()

	for _, handler := range subs {
		handler()
	}
	return nil
}

// SubscribeUpdates 订阅缓存更新通知（ctx 取消后自动退订）
func (c *errorPassthroughCache) SubscribeUpdates(ctx context.Context, handler func()) {
	c.subsMu.Lock()
	c.nextID++
	id := c.nextID
	c.subs[id] = func() {
		// 清除本地缓存，下次访问时会从进程内存储或数据库重新加载
		c.localMu.Lock()
		c.localCache = nil
		c.localMu.Unlock()

		// 调用处理函数
		handler()
	}
	c.subsMu.Unlock()

	go func() {
		<-ctx.Done()
		c.subsMu.Lock()
		delete(c.subs, id)
		c.subsMu.Unlock()
	}()
}
