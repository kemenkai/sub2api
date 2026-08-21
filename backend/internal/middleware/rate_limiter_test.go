package middleware

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	ippkg "github.com/Wei-Shaw/sub2api/internal/pkg/ip"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestRateLimiterSuccessAndLimit(t *testing.T) {
	gin.SetMode(gin.TestMode)

	limiter := NewRateLimiter(NewRateLimitStore())

	router := gin.New()
	router.Use(limiter.Limit("test", 1, time.Second))
	router.GET("/test", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	req.RemoteAddr = "127.0.0.1:1234"
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusOK, recorder.Code)

	req = httptest.NewRequest(http.MethodGet, "/test", nil)
	req.RemoteAddr = "127.0.0.1:1234"
	recorder = httptest.NewRecorder()
	router.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusTooManyRequests, recorder.Code)
}

func TestRateLimiterFailureModesBothEnforceLimit(t *testing.T) {
	gin.SetMode(gin.TestMode)

	// 内存实现无存储故障，fail-open / fail-close 均正常执行限流判定。
	for _, mode := range []RateLimitFailureMode{RateLimitFailOpen, RateLimitFailClose} {
		limiter := NewRateLimiter(NewRateLimitStore())
		router := gin.New()
		router.Use(limiter.LimitWithOptions("mode", 1, time.Second, RateLimitOptions{FailureMode: mode}))
		router.GET("/test", func(c *gin.Context) {
			c.JSON(http.StatusOK, gin.H{"ok": true})
		})

		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		req.RemoteAddr = "127.0.0.1:1234"
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, req)
		require.Equal(t, http.StatusOK, recorder.Code)

		req = httptest.NewRequest(http.MethodGet, "/test", nil)
		req.RemoteAddr = "127.0.0.1:1234"
		recorder = httptest.NewRecorder()
		router.ServeHTTP(recorder, req)
		require.Equal(t, http.StatusTooManyRequests, recorder.Code)
	}
}

func TestRateLimiterDifferentIPsIndependent(t *testing.T) {
	gin.SetMode(gin.TestMode)

	limiter := NewRateLimiter(NewRateLimitStore())

	router := gin.New()
	router.Use(limiter.Limit("api", 1, time.Second))
	router.GET("/test", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	// 第一个 IP 的请求应通过
	req1 := httptest.NewRequest(http.MethodGet, "/test", nil)
	req1.RemoteAddr = "10.0.0.1:1234"
	rec1 := httptest.NewRecorder()
	router.ServeHTTP(rec1, req1)
	require.Equal(t, http.StatusOK, rec1.Code, "第一个 IP 的第一次请求应通过")

	// 第二个 IP 的请求应独立通过（不受第一个 IP 的计数影响）
	req2 := httptest.NewRequest(http.MethodGet, "/test", nil)
	req2.RemoteAddr = "10.0.0.2:5678"
	rec2 := httptest.NewRecorder()
	router.ServeHTTP(rec2, req2)
	require.Equal(t, http.StatusOK, rec2.Code, "第二个 IP 的第一次请求应独立通过")

	// 第一个 IP 的第二次请求应被限流
	req3 := httptest.NewRequest(http.MethodGet, "/test", nil)
	req3.RemoteAddr = "10.0.0.1:1234"
	rec3 := httptest.NewRecorder()
	router.ServeHTTP(rec3, req3)
	require.Equal(t, http.StatusTooManyRequests, rec3.Code, "第一个 IP 的第二次请求应被限流")
}

func TestRateLimiterAllow(t *testing.T) {
	limiter := NewRateLimiter(NewRateLimitStore())

	res, err := limiter.Allow(context.Background(), "panel:global:user:42", 1, time.Minute)
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, int64(1), res.Count)
	require.Zero(t, res.RetryAfter)

	res, err = limiter.Allow(context.Background(), "panel:global:user:42", 1, time.Minute)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.Equal(t, int64(2), res.Count)
	// RetryAfter 为窗口剩余时间：大于 0 且不超过完整窗口
	require.Greater(t, res.RetryAfter, time.Duration(0))
	require.LessOrEqual(t, res.RetryAfter, time.Minute)
}

func TestRateLimiterHonorsForwardedIPSnapshot(t *testing.T) {
	gin.SetMode(gin.TestMode)

	limiter := NewRateLimiter(NewRateLimitStore())

	router := gin.New()
	// 模拟 SessionBindingContext：开启转发 IP 兼容模式快照
	router.Use(func(c *gin.Context) {
		ippkg.SetForwardedIPSettings(c, true, nil)
		c.Next()
	})
	router.Use(limiter.Limit("fwd", 1, time.Second))
	router.GET("/test", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	send := func(xff string) int {
		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		// 所有请求都来自同一个反代地址
		req.RemoteAddr = "127.0.0.1:5678"
		req.Header.Set("X-Forwarded-For", xff)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec.Code
	}

	// 反代后两个不同的真实客户端应各自独立计数，不因共享代理地址被合并限流
	require.Equal(t, http.StatusOK, send("198.51.100.1"))
	require.Equal(t, http.StatusOK, send("198.51.100.2"))
	// 同一真实客户端第二次请求应被限流
	require.Equal(t, http.StatusTooManyRequests, send("198.51.100.1"))
}

// TestRateLimiterWindowTTLNotRefreshed 固定窗口语义：窗口 TTL 只在首次计数时设置，
// 窗口内的后续请求不续期。
func TestRateLimiterWindowTTLNotRefreshed(t *testing.T) {
	store := NewRateLimitStore()
	limiter := NewRateLimiter(store)

	_, err := limiter.Allow(context.Background(), "ttl-test", 10, 200*time.Millisecond)
	require.NoError(t, err)

	windows := store.windows
	expireAtBefore := windows[limiter.prefix+"ttl-test"].expireAt

	time.Sleep(50 * time.Millisecond)

	_, err = limiter.Allow(context.Background(), "ttl-test", 10, 200*time.Millisecond)
	require.NoError(t, err)
	require.True(t, windows[limiter.prefix+"ttl-test"].expireAt.Equal(expireAtBefore),
		"窗口内再次计数不得续期")
}

// TestRateLimiterWindowResetAfterExpiry 窗口过期后计数重置，限流解除。
func TestRateLimiterWindowResetAfterExpiry(t *testing.T) {
	limiter := NewRateLimiter(NewRateLimitStore())

	res, err := limiter.Allow(context.Background(), "expire-test", 1, 100*time.Millisecond)
	require.NoError(t, err)
	require.True(t, res.Allowed)

	res, err = limiter.Allow(context.Background(), "expire-test", 1, 100*time.Millisecond)
	require.NoError(t, err)
	require.False(t, res.Allowed)

	time.Sleep(150 * time.Millisecond)

	res, err = limiter.Allow(context.Background(), "expire-test", 1, 100*time.Millisecond)
	require.NoError(t, err)
	require.True(t, res.Allowed, "窗口过期后应重新放行")
	require.Equal(t, int64(1), res.Count)
}
