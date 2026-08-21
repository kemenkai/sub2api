package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 注：原文件基于 miniredis 编写，切换为进程内内存底座后直测语义。
// 原 TTL 内省断言（mr.TTL）因内存底座不提供 TTL 读取接口而移除。

func TestImageTaskStoreRoundTrip(t *testing.T) {
	store := NewImageTaskStore(NewMemoryStore())
	task := &service.ImageTaskRecord{
		ID:        "imgtask_123",
		UserID:    7,
		APIKeyID:  9,
		Status:    service.ImageTaskStatusProcessing,
		CreatedAt: 100,
		ExpiresAt: 200,
	}

	require.NoError(t, store.Save(context.Background(), task, 24*time.Hour))
	got, err := store.Get(context.Background(), task.ID)
	require.NoError(t, err)
	require.Equal(t, task, got)
}

func TestImageTaskStoreMissing(t *testing.T) {
	store := NewImageTaskStore(NewMemoryStore())

	_, err := store.Get(context.Background(), "imgtask_missing")
	require.ErrorIs(t, err, service.ErrImageTaskNotFound)
}
