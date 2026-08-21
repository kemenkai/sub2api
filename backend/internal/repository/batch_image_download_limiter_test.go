//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func newBatchImageDownloadLimiterForTest(maxActive int, ttl time.Duration) *batchImageDownloadLimiter {
	return &batchImageDownloadLimiter{
		active:       make(map[string]*batchImageDownloadActive),
		activePrefix: defaultBatchImageDownloadActivePrefix,
		maxActive:    maxActive,
		ttl:          ttl,
	}
}

func TestBatchImageDownloadLimiter_AcquireDenyRelease(t *testing.T) {
	ctx := context.Background()
	limiter := newBatchImageDownloadLimiterForTest(1, time.Minute)

	permit, err := limiter.Acquire(ctx, "11", "zip")
	require.NoError(t, err)
	require.NotNil(t, permit)

	_, err = limiter.Acquire(ctx, "11", "zip")
	require.ErrorIs(t, err, service.ErrBatchImageDownloadLimited)

	// 其他用户不受影响
	other, err := limiter.Acquire(ctx, "22", "zip")
	require.NoError(t, err)
	require.NotNil(t, other)

	// Release 幂等：重复释放不报错、计数不泄漏
	require.NoError(t, permit.Release(ctx))
	require.NoError(t, permit.Release(ctx))
	_, exists := limiter.active[limiter.activeKey("11")]
	require.False(t, exists)

	permit, err = limiter.Acquire(ctx, "11", "zip")
	require.NoError(t, err)
	require.NotNil(t, permit)
}

func TestBatchImageDownloadLimiter_ExpireResetsCount(t *testing.T) {
	ctx := context.Background()
	limiter := newBatchImageDownloadLimiterForTest(1, 50*time.Millisecond)

	_, err := limiter.Acquire(ctx, "11", "zip")
	require.NoError(t, err)

	// Release 遗漏时 TTL 兜底：过期后计数自动重置，可重新获取
	time.Sleep(100 * time.Millisecond)
	permit, err := limiter.Acquire(ctx, "11", "zip")
	require.NoError(t, err)
	require.NotNil(t, permit)
}
