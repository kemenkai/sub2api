package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	internal500CounterPrefix     = "internal500_count:account:"
	internal500CounterTTLSeconds = 86400 // 24 小时兜底
)

// internal500CounterCache（进程内实现）：原 Lua 脚本（INCR，首次创建时 EXPIRE）
// 与 memoryStore.IncrWithTTL 语义完全一致。
type internal500CounterCache struct {
	store *memoryStore
}

// NewInternal500CounterCache 创建 INTERNAL 500 连续失败计数器缓存实例
func NewInternal500CounterCache(store *memoryStore) service.Internal500CounterCache {
	return &internal500CounterCache{store: store}
}

// IncrementInternal500Count 原子递增计数并返回当前值
func (c *internal500CounterCache) IncrementInternal500Count(ctx context.Context, accountID int64) (int64, error) {
	key := fmt.Sprintf("%s%d", internal500CounterPrefix, accountID)
	return c.store.IncrWithTTL(key, internal500CounterTTLSeconds*time.Second), nil
}

// ResetInternal500Count 清零计数器（成功响应时调用）
func (c *internal500CounterCache) ResetInternal500Count(ctx context.Context, accountID int64) error {
	key := fmt.Sprintf("%s%d", internal500CounterPrefix, accountID)
	c.store.Delete(key)
	return nil
}
