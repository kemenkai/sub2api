package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const tempUnschedPrefix = "temp_unsched:account:"

// tempUnschedCache 临时不可调度状态缓存（进程内实现）。
//
// 单进程语义说明：原 Lua 脚本（GET → 比较 until_unix → 仅延长地 SET）的原子性
// 由实例级互斥锁保证，单进程下与脚本语义等价。
type tempUnschedCache struct {
	store *memoryStore
	mu    sync.Mutex
	// openAI API key 健康熔断的失败滚动窗口：accountID → 窗口内失败时间戳（ms，升序）。
	// 替代上游 Redis ZSET + Lua 实现；条目在下一次记录时按窗口裁剪，
	// 达到阈值后整窗清空（与上游 DEL 语义一致）。
	apiKeyHealthFailures map[int64][]int64
}

func NewTempUnschedCache(store *memoryStore) service.TempUnschedCache {
	return &tempUnschedCache{store: store, apiKeyHealthFailures: make(map[int64][]int64)}
}

// SetTempUnsched 设置临时不可调度状态（只延长不缩短）
func (c *tempUnschedCache) SetTempUnsched(ctx context.Context, accountID int64, state *service.TempUnschedState) error {
	key := fmt.Sprintf("%s%d", tempUnschedPrefix, accountID)

	stateJSON, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}

	ttl := time.Until(time.Unix(state.UntilUnix, 0))
	if ttl <= 0 {
		return nil // 已过期，不设置
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// 仅当新的 until_unix 晚于现有值时才覆盖（只延长不缩短）
	if existing, found := c.store.Get(key); found {
		var existingState service.TempUnschedState
		if err := json.Unmarshal([]byte(existing), &existingState); err == nil {
			if state.UntilUnix <= existingState.UntilUnix {
				return nil
			}
		}
	}

	c.store.Set(key, string(stateJSON), ttl)
	return nil
}

// GetTempUnsched 获取临时不可调度状态
func (c *tempUnschedCache) GetTempUnsched(ctx context.Context, accountID int64) (*service.TempUnschedState, error) {
	key := fmt.Sprintf("%s%d", tempUnschedPrefix, accountID)

	val, found := c.store.Get(key)
	if !found {
		return nil, nil
	}

	var state service.TempUnschedState
	if err := json.Unmarshal([]byte(val), &state); err != nil {
		return nil, fmt.Errorf("unmarshal state: %w", err)
	}

	return &state, nil
}

// DeleteTempUnsched 删除临时不可调度状态
func (c *tempUnschedCache) DeleteTempUnsched(ctx context.Context, accountID int64) error {
	key := fmt.Sprintf("%s%d", tempUnschedPrefix, accountID)
	c.store.Delete(key)
	return nil
}

// RecordOpenAIAPIKeyHealthFailure 记录一次 OpenAI API key 失败，返回滚动窗口内
// 的失败次数与是否达到熔断阈值。达到阈值时清空该账号的窗口（对应上游脚本的
// DEL + tripped=1）。进程内滚动窗口替代上游 ZSET（ZREMRANGEBYSCORE/ZADD/ZCARD）。
func (c *tempUnschedCache) RecordOpenAIAPIKeyHealthFailure(ctx context.Context, accountID int64, windowMinutes, threshold int) (int64, bool, error) {
	if windowMinutes < 1 {
		windowMinutes = 1
	}
	if threshold < 1 {
		threshold = 1
	}
	nowMs := time.Now().UnixMilli()
	windowStartMs := nowMs - int64(windowMinutes)*60*1000

	c.mu.Lock()
	defer c.mu.Unlock()

	entries := c.apiKeyHealthFailures[accountID]
	kept := entries[:0]
	for _, ts := range entries {
		if ts > windowStartMs {
			kept = append(kept, ts)
		}
	}
	kept = append(kept, nowMs)
	count := int64(len(kept))
	if count >= int64(threshold) {
		delete(c.apiKeyHealthFailures, accountID)
		return count, true, nil
	}
	c.apiKeyHealthFailures[accountID] = kept
	return count, false, nil
}
