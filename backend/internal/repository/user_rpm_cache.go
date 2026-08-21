package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// 用户/分组级 RPM 计数器进程内实现。
//
// 设计说明：
//   - key 形式：rpm:ug:{uid}:{gid}:{minute}、rpm:u:{uid}:{minute}
//   - 时间来源：time.Now()（原 rdb.Time() 是为多实例时钟对齐，单进程无需）。
//   - 原子操作：memoryStore.IncrWithTTL（创建时设置 TTL），替代原
//     TxPipeline(INCR+EXPIRE)；key 内嵌分钟时间戳，TTL 刷新差异不可观测。
//   - TTL：120s，覆盖当前分钟窗口 + 少量冗余。
//   - 返回值语义：超限判断由调用方（billing_cache_service.checkRPM）与 RPMLimit 比较完成。
const (
	userGroupRPMKeyPrefix = "rpm:ug:"
	userRPMKeyPrefix      = "rpm:u:"

	userRPMKeyTTL = 120 * time.Second
)

type userRPMCacheImpl struct {
	store *memoryStore
}

// NewUserRPMCache 创建用户/分组级 RPM 计数器。
func NewUserRPMCache(store *memoryStore) service.UserRPMCache {
	return &userRPMCacheImpl{store: store}
}

// minuteTS 获取当前分钟时间戳。
func (c *userRPMCacheImpl) minuteTS(ctx context.Context) int64 {
	return time.Now().Unix() / 60
}

// IncrementUserGroupRPM 递增 (user, group) 分钟计数。
func (c *userRPMCacheImpl) IncrementUserGroupRPM(ctx context.Context, userID, groupID int64) (int, error) {
	key := fmt.Sprintf("%s%d:%d:%d", userGroupRPMKeyPrefix, userID, groupID, c.minuteTS(ctx))
	return int(c.store.IncrWithTTL(key, userRPMKeyTTL)), nil
}

// IncrementUserRPM 递增用户分钟计数。
func (c *userRPMCacheImpl) IncrementUserRPM(ctx context.Context, userID int64) (int, error) {
	key := fmt.Sprintf("%s%d:%d", userRPMKeyPrefix, userID, c.minuteTS(ctx))
	return int(c.store.IncrWithTTL(key, userRPMKeyTTL)), nil
}

// GetUserGroupRPM 获取 (user, group) 当前分钟已用 RPM（只读）。
func (c *userRPMCacheImpl) GetUserGroupRPM(ctx context.Context, userID, groupID int64) (int, error) {
	key := fmt.Sprintf("%s%d:%d:%d", userGroupRPMKeyPrefix, userID, groupID, c.minuteTS(ctx))
	return int(c.store.GetInt(key)), nil
}

// GetUserRPM 获取用户当前分钟已用 RPM（只读）。
func (c *userRPMCacheImpl) GetUserRPM(ctx context.Context, userID int64) (int, error) {
	key := fmt.Sprintf("%s%d:%d", userRPMKeyPrefix, userID, c.minuteTS(ctx))
	return int(c.store.GetInt(key)), nil
}
