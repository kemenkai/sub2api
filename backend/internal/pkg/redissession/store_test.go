//go:build unit

package redissession

import (
	"context"
	"testing"
	"time"

	gocache "github.com/patrickmn/go-cache"
	"github.com/stretchr/testify/require"
)

func TestStoreRoundTripAndSingleUse(t *testing.T) {
	store := New(gocache.New(gocache.NoExpiration, time.Minute), "oauth:test", time.Minute)
	ctx := context.Background()

	require.NoError(t, store.Set(ctx, "sid", map[string]string{"state": "state"}))
	var got map[string]string
	ok, err := store.Get(ctx, "sid", &got)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "state", got["state"])

	ok, err = store.TryConsume(ctx, "sid")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = store.TryConsume(ctx, "sid")
	require.NoError(t, err)
	require.False(t, ok)

	require.NoError(t, store.Delete(ctx, "sid"))
	ok, err = store.Get(ctx, "sid", &got)
	require.NoError(t, err)
	require.False(t, ok)
}

// 会话数据过期后 TryConsume 不得成功，且不得残留 used 标记阻塞同 id 的后续会话。
func TestStoreTryConsumeRequiresExistingSession(t *testing.T) {
	c := gocache.New(gocache.NoExpiration, time.Minute)
	store := New(c, "oauth:test", time.Minute)
	ctx := context.Background()

	ok, err := store.TryConsume(ctx, "missing")
	require.NoError(t, err)
	require.False(t, ok)

	// used 标记已被回滚：同 id 写入新会话后仍可正常一次性消费。
	require.NoError(t, store.Set(ctx, "missing", map[string]string{"state": "s2"}))
	ok, err = store.TryConsume(ctx, "missing")
	require.NoError(t, err)
	require.True(t, ok)
}

// 会话 TTL 到期后数据与一次性消费均失效。
func TestStoreSessionExpiry(t *testing.T) {
	store := New(gocache.New(gocache.NoExpiration, time.Minute), "oauth:test", 50*time.Millisecond)
	ctx := context.Background()

	require.NoError(t, store.Set(ctx, "sid", map[string]string{"state": "state"}))
	time.Sleep(100 * time.Millisecond)

	var got map[string]string
	ok, err := store.Get(ctx, "sid", &got)
	require.NoError(t, err)
	require.False(t, ok)

	ok, err = store.TryConsume(ctx, "sid")
	require.NoError(t, err)
	require.False(t, ok)
}
