package repository

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// 会话限制缓存常量定义
//
// 进程内实现说明（SQLite-only 单机单进程部署）：
// 原 Redis 方案用 Sorted Set（member=sessionUUID, score=最后活跃 Unix 秒）
// 配合 ZREMRANGEBYSCORE 惰性清理过期会话。单进程下退化为
// map[accountID]map[sessionUUID]lastActiveUnix，互斥锁保证原子性，
// 过期判定与上限检查语义与原 Lua 脚本完全一致（score <= now-idleTimeout 视为过期）。
// 窗口费用缓存仍走 memoryStore（30s TTL）。
const (
	// 窗口费用缓存键前缀
	// 格式: window_cost:account:{accountID}
	windowCostKeyPrefix = "window_cost:account:"

	// 窗口费用缓存 TTL（30秒）
	windowCostCacheTTL = 30 * time.Second
)

type sessionLimitCache struct {
	store              *memoryStore // 窗口费用缓存底座
	mu                 sync.Mutex
	sessions           map[int64]map[string]int64 // accountID -> sessionUUID -> 最后活跃 Unix 秒
	defaultIdleTimeout time.Duration              // 默认空闲超时（用于 GetActiveSessionCount）
}

// NewSessionLimitCache 创建会话限制缓存
// defaultIdleTimeoutMinutes: 默认空闲超时时间（分钟），用于无参数查询
func NewSessionLimitCache(store *memoryStore, defaultIdleTimeoutMinutes int) service.SessionLimitCache {
	if defaultIdleTimeoutMinutes <= 0 {
		defaultIdleTimeoutMinutes = 5 // 默认 5 分钟
	}

	return &sessionLimitCache{
		store:              store,
		sessions:           make(map[int64]map[string]int64),
		defaultIdleTimeout: time.Duration(defaultIdleTimeoutMinutes) * time.Minute,
	}
}

// windowCostKey 生成窗口费用缓存的键
func windowCostKey(accountID int64) string {
	return fmt.Sprintf("%s%d", windowCostKeyPrefix, accountID)
}

// resolveIdleTimeoutSeconds 解析空闲超时秒数；非法值回退默认超时。
func (c *sessionLimitCache) resolveIdleTimeoutSeconds(idleTimeout time.Duration) int64 {
	idleTimeoutSeconds := int64(idleTimeout.Seconds())
	if idleTimeoutSeconds <= 0 {
		idleTimeoutSeconds = int64(c.defaultIdleTimeout.Seconds())
	}
	return idleTimeoutSeconds
}

// pruneExpiredLocked 惰性清理某账号的过期会话（score <= expireBefore 视为过期，
// 与原 ZREMRANGEBYSCORE key -inf expireBefore 一致）。调用方须持有 c.mu。
func pruneExpiredLocked(sessions map[string]int64, expireBefore int64) {
	for uuid, lastActive := range sessions {
		if lastActive <= expireBefore {
			delete(sessions, uuid)
		}
	}
}

// RegisterSession 注册会话活动
func (c *sessionLimitCache) RegisterSession(_ context.Context, accountID int64, sessionUUID string, maxSessions int, idleTimeout time.Duration) (bool, error) {
	if sessionUUID == "" || maxSessions <= 0 {
		return true, nil // 无效参数，默认允许
	}

	idleTimeoutSeconds := c.resolveIdleTimeoutSeconds(idleTimeout)
	now := time.Now().Unix()
	expireBefore := now - idleTimeoutSeconds

	c.mu.Lock()
	defer c.mu.Unlock()

	sessions := c.sessions[accountID]
	if sessions == nil {
		sessions = make(map[string]int64)
		c.sessions[accountID] = sessions
	}
	pruneExpiredLocked(sessions, expireBefore)

	if _, exists := sessions[sessionUUID]; exists {
		// 会话已存在，刷新时间戳
		sessions[sessionUUID] = now
		return true, nil
	}

	if len(sessions) < maxSessions {
		sessions[sessionUUID] = now
		return true, nil
	}

	// 达到上限，拒绝新会话
	return false, nil
}

// UnregisterSession 立即移除会话注册（不等待空闲超时）
// 请求最终失败时调用：上游从未服务该会话，继续占槽会卡住 max_sessions 受限的账号
func (c *sessionLimitCache) UnregisterSession(_ context.Context, accountID int64, sessionUUID string) error {
	if sessionUUID == "" {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if sessions, ok := c.sessions[accountID]; ok {
		delete(sessions, sessionUUID)
	}
	return nil
}

// RefreshSession 刷新会话时间戳
func (c *sessionLimitCache) RefreshSession(_ context.Context, accountID int64, sessionUUID string, _ time.Duration) error {
	if sessionUUID == "" {
		return nil
	}

	now := time.Now().Unix()

	c.mu.Lock()
	defer c.mu.Unlock()
	if sessions, ok := c.sessions[accountID]; ok {
		if _, exists := sessions[sessionUUID]; exists {
			sessions[sessionUUID] = now
		}
	}
	return nil
}

// GetActiveSessionCount 获取活跃会话数
func (c *sessionLimitCache) GetActiveSessionCount(_ context.Context, accountID int64) (int, error) {
	expireBefore := time.Now().Unix() - int64(c.defaultIdleTimeout.Seconds())

	c.mu.Lock()
	defer c.mu.Unlock()
	sessions := c.sessions[accountID]
	pruneExpiredLocked(sessions, expireBefore)
	return len(sessions), nil
}

// GetActiveSessionCountBatch 批量获取多个账号的活跃会话数
func (c *sessionLimitCache) GetActiveSessionCountBatch(_ context.Context, accountIDs []int64, idleTimeouts map[int64]time.Duration) (map[int64]int, error) {
	if len(accountIDs) == 0 {
		return make(map[int64]int), nil
	}

	results := make(map[int64]int, len(accountIDs))
	now := time.Now().Unix()

	c.mu.Lock()
	defer c.mu.Unlock()
	for _, accountID := range accountIDs {
		// 使用各账号自己的 idleTimeout，如果没有则用默认值
		idleTimeout := c.defaultIdleTimeout
		if idleTimeouts != nil {
			if t, ok := idleTimeouts[accountID]; ok && t > 0 {
				idleTimeout = t
			}
		}
		expireBefore := now - int64(idleTimeout.Seconds())
		sessions := c.sessions[accountID]
		pruneExpiredLocked(sessions, expireBefore)
		results[accountID] = len(sessions)
	}

	return results, nil
}

// IsSessionActive 检查会话是否活跃
func (c *sessionLimitCache) IsSessionActive(_ context.Context, accountID int64, sessionUUID string) (bool, error) {
	if sessionUUID == "" {
		return false, nil
	}

	expireBefore := time.Now().Unix() - int64(c.defaultIdleTimeout.Seconds())

	c.mu.Lock()
	defer c.mu.Unlock()
	lastActive, exists := c.sessions[accountID][sessionUUID]
	if !exists {
		return false, nil
	}
	// 与原 isSessionActiveScript 一致：score <= expireBefore 视为过期
	return lastActive > expireBefore, nil
}

// ========== 5h窗口费用缓存实现 ==========

// GetWindowCost 获取缓存的窗口费用
func (c *sessionLimitCache) GetWindowCost(_ context.Context, accountID int64) (float64, bool, error) {
	val, found := c.store.Get(windowCostKey(accountID))
	if !found {
		return 0, false, nil // 缓存未命中
	}
	cost, err := strconv.ParseFloat(val, 64)
	if err != nil {
		return 0, false, err
	}
	return cost, true, nil
}

// SetWindowCost 设置窗口费用缓存
func (c *sessionLimitCache) SetWindowCost(_ context.Context, accountID int64, cost float64) error {
	c.store.Set(windowCostKey(accountID), strconv.FormatFloat(cost, 'f', -1, 64), windowCostCacheTTL)
	return nil
}

// GetWindowCostBatch 批量获取窗口费用缓存
func (c *sessionLimitCache) GetWindowCostBatch(_ context.Context, accountIDs []int64) (map[int64]float64, error) {
	if len(accountIDs) == 0 {
		return make(map[int64]float64), nil
	}

	results := make(map[int64]float64, len(accountIDs))
	for _, accountID := range accountIDs {
		val, found := c.store.Get(windowCostKey(accountID))
		if !found {
			continue // 缓存未命中
		}
		if cost, err := strconv.ParseFloat(val, 64); err == nil {
			results[accountID] = cost
		}
	}

	return results, nil
}
