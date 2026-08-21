//go:build unit

package xai

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// 单进程部署：SessionStore 只保留进程内实现（原 Redis fallback 路径），
// 这里钉死其核心语义：写入/读取、TTL 过期、一次性消费。
func TestSessionStoreInProcessSemantics(t *testing.T) {
	store := NewRedisSessionStore()
	defer store.Stop()
	session := func(state string, createdAt time.Time) *OAuthSession {
		return &OAuthSession{State: state, CreatedAt: createdAt}
	}

	store.Set("s1", session("state-1", time.Now()))
	got, ok := store.Get("s1")
	require.True(t, ok)
	require.Equal(t, "state-1", got.State)

	// 过期会话不可读
	store.Set("expired", session("state-old", time.Now().Add(-2*SessionTTL)))
	_, ok = store.Get("expired")
	require.False(t, ok, "expired session must not be returned")

	// 一次性消费
	require.True(t, store.TryConsumeSession("s1"))
	require.False(t, store.TryConsumeSession("s1"))
	require.False(t, store.TryConsumeSession("missing"))

	// 删除后不可读
	store.Set("s2", session("state-2", time.Now()))
	store.Delete("s2")
	_, ok = store.Get("s2")
	require.False(t, ok)
}
