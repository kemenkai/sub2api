package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const openAI403CounterPrefix = "openai_403_count:account:"

// openAI403CounterCache（进程内实现）：原 Lua 脚本（INCR，首次创建时 EXPIRE）
// 与 memoryStore.IncrWithTTL 语义完全一致。
type openAI403CounterCache struct {
	store *memoryStore
}

func NewOpenAI403CounterCache(store *memoryStore) service.OpenAI403CounterCache {
	return &openAI403CounterCache{store: store}
}

func (c *openAI403CounterCache) IncrementOpenAI403Count(ctx context.Context, accountID int64, windowMinutes int) (int64, error) {
	key := fmt.Sprintf("%s%d", openAI403CounterPrefix, accountID)

	ttlSeconds := windowMinutes * 60
	if ttlSeconds < 60 {
		ttlSeconds = 60
	}

	return c.store.IncrWithTTL(key, time.Duration(ttlSeconds)*time.Second), nil
}

func (c *openAI403CounterCache) ResetOpenAI403Count(ctx context.Context, accountID int64) error {
	key := fmt.Sprintf("%s%d", openAI403CounterPrefix, accountID)
	c.store.Delete(key)
	return nil
}
