package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestGatewayCacheLiveCallIdentityAndController(t *testing.T) {
	// 单进程下同一实例即共享全部状态（原测试用两个实例共享同一 Redis 验证跨实例可见性，
	// 该多实例语义在进程内实现中退化）。
	cache, ok := NewGatewayCache(NewMemoryStore()).(service.LiveCallStore)
	require.True(t, ok)
	record := &service.LiveCallRecord{
		CallID:                "call_secret",
		CallHash:              HashLiveCallID("call_secret"),
		AccountID:             11,
		APIKeyID:              22,
		UserID:                33,
		GroupID:               44,
		LeaseID:               "lease",
		Model:                 "gpt-live-test",
		AttestationCiphertext: "encrypted-attestation",
		CreatedAt:             time.Now(),
		ExpiresAt:             time.Now().Add(time.Hour),
		Controller:            service.LiveControllerPending,
	}
	require.NoError(t, cache.SaveLiveCall(context.Background(), record, time.Hour))

	loaded, err := cache.GetLiveCall(context.Background(), record.CallHash)
	require.NoError(t, err)
	require.Equal(t, record.CallID, loaded.CallID)
	require.Equal(t, record.AccountID, loaded.AccountID)
	require.Equal(t, record.AttestationCiphertext, loaded.AttestationCiphertext)

	claimed, err := cache.ClaimLiveController(context.Background(), record.CallHash, service.LiveControllerObserver, "observer-1")
	require.NoError(t, err)
	require.True(t, claimed)
	claimed, err = cache.ClaimLiveController(context.Background(), record.CallHash, service.LiveControllerProxy, "proxy-1")
	require.NoError(t, err)
	require.True(t, claimed)
	controller, err := cache.GetLiveController(context.Background(), record.CallHash)
	require.NoError(t, err)
	require.Equal(t, service.LiveControllerProxy, controller)

	released, err := cache.ReleaseLiveController(context.Background(), record.CallHash, "proxy-1")
	require.NoError(t, err)
	require.True(t, released)
	closed, err := cache.MarkLiveCallClosed(context.Background(), record.CallHash, time.Hour)
	require.NoError(t, err)
	require.True(t, closed)
	closed, err = cache.MarkLiveCallClosed(context.Background(), record.CallHash, time.Hour)
	require.NoError(t, err)
	require.False(t, closed)
}

func TestGatewayCacheLiveCallControllerStateMachine(t *testing.T) {
	cache, ok := NewGatewayCache(NewMemoryStore()).(service.LiveCallStore)
	require.True(t, ok)
	ctx := context.Background()

	// 未保存的 call：claim/get 均失败
	claimed, err := cache.ClaimLiveController(ctx, "missing", service.LiveControllerObserver, "o")
	require.NoError(t, err)
	require.False(t, claimed)
	_, err = cache.GetLiveController(ctx, "missing")
	require.ErrorIs(t, err, service.ErrLiveCallNotFound)
	closed, err := cache.MarkLiveCallClosed(ctx, "missing", time.Minute)
	require.NoError(t, err)
	require.False(t, closed)

	record := &service.LiveCallRecord{
		CallID:     "call_sm",
		CallHash:   HashLiveCallID("call_sm"),
		AccountID:  1,
		APIKeyID:   2,
		UserID:     3,
		CreatedAt:  time.Now(),
		ExpiresAt:  time.Now().Add(time.Hour),
		Controller: service.LiveControllerPending,
	}
	require.NoError(t, cache.SaveLiveCall(ctx, record, time.Hour))

	// observer 只能从 pending 转换；第二个 observer 失败
	claimed, err = cache.ClaimLiveController(ctx, record.CallHash, service.LiveControllerObserver, "observer-1")
	require.NoError(t, err)
	require.True(t, claimed)
	claimed, err = cache.ClaimLiveController(ctx, record.CallHash, service.LiveControllerObserver, "observer-2")
	require.NoError(t, err)
	require.False(t, claimed)

	// proxy 可以从 observer 升级
	claimed, err = cache.ClaimLiveController(ctx, record.CallHash, service.LiveControllerProxy, "proxy-1")
	require.NoError(t, err)
	require.True(t, claimed)

	// 其他 owner 不能重复声明 proxy；同 owner 幂等
	claimed, err = cache.ClaimLiveController(ctx, record.CallHash, service.LiveControllerProxy, "proxy-2")
	require.NoError(t, err)
	require.False(t, claimed)
	claimed, err = cache.ClaimLiveController(ctx, record.CallHash, service.LiveControllerProxy, "proxy-1")
	require.NoError(t, err)
	require.True(t, claimed)

	// owner 不匹配不能释放
	released, err := cache.ReleaseLiveController(ctx, record.CallHash, "proxy-2")
	require.NoError(t, err)
	require.False(t, released)
	released, err = cache.ReleaseLiveController(ctx, record.CallHash, "proxy-1")
	require.NoError(t, err)
	require.True(t, released)

	controller, err := cache.GetLiveController(ctx, record.CallHash)
	require.NoError(t, err)
	require.Equal(t, service.LiveControllerPending, controller)

	// closed 之后任何 claim 都失败
	closed, err = cache.MarkLiveCallClosed(ctx, record.CallHash, time.Hour)
	require.NoError(t, err)
	require.True(t, closed)
	claimed, err = cache.ClaimLiveController(ctx, record.CallHash, service.LiveControllerObserver, "observer-3")
	require.NoError(t, err)
	require.False(t, claimed)
	controller, err = cache.GetLiveController(ctx, record.CallHash)
	require.NoError(t, err)
	require.Equal(t, service.LiveControllerClosed, controller)
}
