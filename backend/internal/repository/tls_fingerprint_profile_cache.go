package repository

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/model"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	tlsFPProfileCacheKey = "tls_fingerprint_profiles"
	tlsFPProfileCacheTTL = 24 * time.Hour
)

// tlsFingerprintProfileCache TLS 指纹模板缓存（进程内实现）。
//
// 单机单进程语义说明：
//   - 原 Redis pub/sub 跨实例广播退化为进程内订阅列表：NotifyUpdate 直接调用
//     本进程内所有 SubscribeUpdates 注册的 handler，单进程下与广播语义等价。
type tlsFingerprintProfileCache struct {
	store      *memoryStore
	localCache []*model.TLSFingerprintProfile
	localMu    sync.RWMutex

	subsMu sync.Mutex
	nextID int64
	subs   map[int64]func()
}

// NewTLSFingerprintProfileCache 创建 TLS 指纹模板缓存
func NewTLSFingerprintProfileCache(store *memoryStore) service.TLSFingerprintProfileCache {
	return &tlsFingerprintProfileCache{
		store: store,
		subs:  make(map[int64]func()),
	}
}

// Get 从缓存获取模板列表
func (c *tlsFingerprintProfileCache) Get(ctx context.Context) ([]*model.TLSFingerprintProfile, bool) {
	c.localMu.RLock()
	if c.localCache != nil {
		profiles := c.localCache
		c.localMu.RUnlock()
		return profiles, true
	}
	c.localMu.RUnlock()

	data, found := c.store.Get(tlsFPProfileCacheKey)
	if !found {
		return nil, false
	}

	var profiles []*model.TLSFingerprintProfile
	if err := json.Unmarshal([]byte(data), &profiles); err != nil {
		slog.Warn("tls_fp_profile_cache_unmarshal_failed", "error", err)
		return nil, false
	}

	c.localMu.Lock()
	c.localCache = profiles
	c.localMu.Unlock()

	return profiles, true
}

// Set 设置缓存
func (c *tlsFingerprintProfileCache) Set(ctx context.Context, profiles []*model.TLSFingerprintProfile) error {
	data, err := json.Marshal(profiles)
	if err != nil {
		return err
	}

	c.store.Set(tlsFPProfileCacheKey, string(data), tlsFPProfileCacheTTL)

	c.localMu.Lock()
	c.localCache = profiles
	c.localMu.Unlock()

	return nil
}

// Invalidate 使缓存失效
func (c *tlsFingerprintProfileCache) Invalidate(ctx context.Context) error {
	c.localMu.Lock()
	c.localCache = nil
	c.localMu.Unlock()

	c.store.Delete(tlsFPProfileCacheKey)
	return nil
}

// NotifyUpdate 通知所有订阅者刷新缓存（单进程：直接调用已注册的 handler）
func (c *tlsFingerprintProfileCache) NotifyUpdate(ctx context.Context) error {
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
func (c *tlsFingerprintProfileCache) SubscribeUpdates(ctx context.Context, handler func()) {
	c.subsMu.Lock()
	c.nextID++
	id := c.nextID
	c.subs[id] = func() {
		c.localMu.Lock()
		c.localCache = nil
		c.localMu.Unlock()

		handler()
	}
	c.subsMu.Unlock()

	go func() {
		<-ctx.Done()
		slog.Debug("tls_fp_profile_cache_subscriber_stopped", "reason", "context_done")
		c.subsMu.Lock()
		delete(c.subs, id)
		c.subsMu.Unlock()
	}()
}
