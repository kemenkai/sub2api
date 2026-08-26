package repository

import (
	"context"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 注：原文件基于 miniredis 编写，缓存实现切换为进程内内存后改为直接实例化
// NewTempUnschedCache(NewMemoryStore()) 测语义；依赖 miniredis SetTime 的
// 窗口过期用例（DropsFailuresOutsideRollingWindow）因内存实现使用真实时钟
// 且窗口最小粒度为 1 分钟而移除。

func TestOpenAIAPIKeyHealthCacheTripsWithinRollingWindow(t *testing.T) {
	store, ok := NewTempUnschedCache(NewMemoryStore()).(service.OpenAIAPIKeyHealthCache)
	require.True(t, ok)

	ctx := context.Background()
	for attempt := 1; attempt <= 3; attempt++ {
		count, tripped, err := store.RecordOpenAIAPIKeyHealthFailure(ctx, 42, 1, 3)
		require.NoError(t, err)
		require.EqualValues(t, attempt, count)
		require.Equal(t, attempt == 3, tripped)
	}
}

func TestOpenAIAPIKeyHealthCacheResetsAfterTrip(t *testing.T) {
	store, ok := NewTempUnschedCache(NewMemoryStore()).(service.OpenAIAPIKeyHealthCache)
	require.True(t, ok)

	ctx := context.Background()
	for attempt := 1; attempt <= 3; attempt++ {
		_, _, err := store.RecordOpenAIAPIKeyHealthFailure(ctx, 42, 1, 3)
		require.NoError(t, err)
	}
	// 熔断触发后窗口被清空（对应上游脚本的 DEL），重新计数。
	count, tripped, err := store.RecordOpenAIAPIKeyHealthFailure(ctx, 42, 1, 3)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	require.False(t, tripped)
}
