package middleware

import (
	"context"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	ippkg "github.com/Wei-Shaw/sub2api/internal/pkg/ip"

	"github.com/gin-gonic/gin"
)

// RateLimitFailureMode 限流故障策略。
// 单进程内存实现下底层存储不会故障，该配置仅为保持 API 兼容而保留。
type RateLimitFailureMode int

const (
	RateLimitFailOpen RateLimitFailureMode = iota
	RateLimitFailClose
)

// RateLimitOptions 限流可选配置
type RateLimitOptions struct {
	FailureMode RateLimitFailureMode
}

// rateLimitWindow 单个限流 key 的固定窗口状态。
type rateLimitWindow struct {
	count    int64
	expireAt time.Time
}

// RateLimitStore 进程内固定窗口计数底座（替代原 Redis 实现）。
//
// 单进程语义：所有计数操作在互斥锁下原子完成，与原 Redis INCR+PEXPIRE
// Lua 脚本语义等价；窗口 TTL 只在创建时设置，窗口内不续期。
type RateLimitStore struct {
	mu      sync.Mutex
	windows map[string]*rateLimitWindow
}

// NewRateLimitStore 创建进程内限流计数底座。
func NewRateLimitStore() *RateLimitStore {
	return &RateLimitStore{windows: make(map[string]*rateLimitWindow)}
}

// incr 原子递增 key 的窗口计数，返回新计数与窗口剩余时间。
// key 不存在或窗口已过期时重置为 1 并开启新窗口。
func (s *RateLimitStore) incr(key string, window time.Duration) (int64, time.Duration) {
	if window < time.Millisecond {
		window = time.Millisecond
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.windows[key]
	if !ok || !now.Before(w.expireAt) {
		w = &rateLimitWindow{expireAt: now.Add(window)}
		s.windows[key] = w
	}
	w.count++
	remaining := time.Until(w.expireAt)
	if remaining < 0 {
		remaining = 0
	}
	return w.count, remaining
}

// RateLimiter 进程内速率限制器
type RateLimiter struct {
	store  *RateLimitStore
	prefix string
}

// NewRateLimiter 创建速率限制器实例
func NewRateLimiter(store *RateLimitStore) *RateLimiter {
	if store == nil {
		store = NewRateLimitStore()
	}
	return &RateLimiter{
		store:  store,
		prefix: "rate_limit:",
	}
}

// AllowResult 单次固定窗口限流判定结果。
type AllowResult struct {
	// Allowed 是否放行
	Allowed bool
	// Count 当前窗口内累计请求数（含本次）
	Count int64
	// RetryAfter 超限时距窗口重置的剩余时间
	RetryAfter time.Duration
}

// Allow 对给定 key（不含 "rate_limit:" 前缀）执行一次固定窗口计数判定。
// 供需要自定义限流维度（如按用户 ID）的调用方使用。
// 内存实现不会产生存储错误，error 返回值恒为 nil，仅为保持接口兼容。
func (r *RateLimiter) Allow(_ context.Context, key string, limit int, window time.Duration) (AllowResult, error) {
	rateLimitKey := r.prefix + key

	count, remaining := r.store.incr(rateLimitKey, window)

	result := AllowResult{Allowed: count <= int64(limit), Count: count}
	if !result.Allowed {
		result.RetryAfter = remaining
	}
	return result, nil
}

// clientIPForRateLimit 返回 IP 维度限流使用的客户端地址。
// 与审计日志/会话绑定/API Key IP ACL 共用同一套安全客户端 IP 解析
// （SessionBindingContext 快照：兼容开关开启时信任反代转发头，关闭时走
// server.trusted_proxies 可信链）。避免默认反代部署下 Gin ClientIP 恒等于
// 代理地址、所有用户坍缩进同一个限流桶造成整体误拦截。
func clientIPForRateLimit(c *gin.Context) string {
	if resolved := ippkg.GetSecurityClientIP(c, false); resolved != "" {
		return resolved
	}
	return c.ClientIP()
}

// Limit 返回速率限制中间件
// key: 限制类型标识
// limit: 时间窗口内最大请求数
// window: 时间窗口
func (r *RateLimiter) Limit(key string, limit int, window time.Duration) gin.HandlerFunc {
	return r.LimitWithOptions(key, limit, window, RateLimitOptions{})
}

// LimitWithOptions 返回速率限制中间件（带可选配置）
func (r *RateLimiter) LimitWithOptions(key string, limit int, window time.Duration, opts RateLimitOptions) gin.HandlerFunc {
	failureMode := opts.FailureMode
	if failureMode != RateLimitFailClose {
		failureMode = RateLimitFailOpen
	}

	return func(c *gin.Context) {
		result, err := r.Allow(c.Request.Context(), key+":"+clientIPForRateLimit(c), limit, window)
		if err != nil {
			log.Printf("[RateLimit] store error: key=%s mode=%s err=%v", r.prefix+key, failureModeLabel(failureMode), err)
			if failureMode == RateLimitFailClose {
				abortRateLimit(c, window)
				return
			}
			// 存储错误时放行，避免影响正常服务
			c.Next()
			return
		}

		// 超过限制
		if !result.Allowed {
			abortRateLimit(c, result.RetryAfter)
			return
		}

		c.Next()
	}
}

func abortRateLimit(c *gin.Context, retryAfter time.Duration) {
	if retryAfter > 0 {
		seconds := int64(retryAfter / time.Second)
		if retryAfter%time.Second > 0 {
			seconds++
		}
		c.Header("Retry-After", strconv.FormatInt(seconds, 10))
	}
	c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
		"error":   "rate limit exceeded",
		"message": "Too many requests, please try again later",
	})
}

func failureModeLabel(mode RateLimitFailureMode) string {
	if mode == RateLimitFailClose {
		return "fail-close"
	}
	return "fail-open"
}
