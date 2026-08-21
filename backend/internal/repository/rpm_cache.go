package repository

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// RPM 计数器缓存常量定义
//
// 设计说明（单机单进程版本）：
// 使用进程内 memoryStore 简单计数器跟踪每个账号每分钟的请求数：
// - Key: rpm:{accountID}:{minuteTimestamp}
// - Value: 当前分钟内的请求计数
// - TTL: 120 秒（覆盖当前分钟 + 一定冗余）
//
// 与原 Redis 实现的语义差异：
//   - 原实现通过 rdb.Time() 取 Redis 服务端时间避免多实例时钟偏差；
//     单进程下直接使用 time.Now()，不存在时钟不一致问题。
//   - 原 TxPipeline(INCR + EXPIRE) 每次刷新 TTL；IncrWithTTL 仅在创建时设置 TTL。
//     由于 key 内嵌分钟时间戳，读取只查当前分钟，TTL 刷新差异不可观测。
const (
	// RPM 计数器键前缀
	// 格式: rpm:{accountID}:{minuteTimestamp}
	rpmKeyPrefix = "rpm:"

	// RPM 计数器 TTL（120 秒，覆盖当前分钟窗口 + 冗余）
	rpmKeyTTL = 120 * time.Second
)

// RPMCacheImpl RPM 计数器缓存进程内实现
type RPMCacheImpl struct {
	store *memoryStore
}

// NewRPMCache 创建 RPM 计数器缓存
func NewRPMCache(store *memoryStore) service.RPMCache {
	return &RPMCacheImpl{store: store}
}

// currentMinuteKey 获取当前分钟的完整缓存 key
func (c *RPMCacheImpl) currentMinuteKey(ctx context.Context, accountID int64) (string, error) {
	minuteTS := time.Now().Unix() / 60
	return fmt.Sprintf("%s%d:%d", rpmKeyPrefix, accountID, minuteTS), nil
}

// currentMinuteSuffix 获取当前分钟时间戳后缀（供批量操作使用）
func (c *RPMCacheImpl) currentMinuteSuffix(ctx context.Context) string {
	return strconv.FormatInt(time.Now().Unix()/60, 10)
}

// IncrementRPM 原子递增并返回当前分钟的计数
func (c *RPMCacheImpl) IncrementRPM(ctx context.Context, accountID int64) (int, error) {
	key, err := c.currentMinuteKey(ctx, accountID)
	if err != nil {
		return 0, fmt.Errorf("rpm increment: %w", err)
	}

	return int(c.store.IncrWithTTL(key, rpmKeyTTL)), nil
}

// GetRPM 获取当前分钟的 RPM 计数
func (c *RPMCacheImpl) GetRPM(ctx context.Context, accountID int64) (int, error) {
	key, err := c.currentMinuteKey(ctx, accountID)
	if err != nil {
		return 0, fmt.Errorf("rpm get: %w", err)
	}

	return int(c.store.GetInt(key)), nil
}

// GetRPMBatch 批量获取多个账号的 RPM 计数
func (c *RPMCacheImpl) GetRPMBatch(ctx context.Context, accountIDs []int64) (map[int64]int, error) {
	if len(accountIDs) == 0 {
		return map[int64]int{}, nil
	}

	minuteSuffix := c.currentMinuteSuffix(ctx)

	result := make(map[int64]int, len(accountIDs))
	for _, id := range accountIDs {
		key := fmt.Sprintf("%s%d:%s", rpmKeyPrefix, id, minuteSuffix)
		result[id] = int(c.store.GetInt(key))
	}
	return result, nil
}
