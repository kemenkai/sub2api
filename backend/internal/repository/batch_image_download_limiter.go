package repository

import (
	"context"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	defaultBatchImageDownloadActivePrefix = "batch_image:download:active:"
	defaultBatchImageDownloadActiveTTL    = 10 * time.Minute
	defaultBatchImageDownloadConcurrency  = 2
)

// batchImageDownloadActive 单用户的活跃下载计数（带 TTL 兜底：
// 进程内 Release 遗漏时计数不会永久泄漏，超过 TTL 后自动重置）。
type batchImageDownloadActive struct {
	count    int
	expireAt time.Time
}

// batchImageDownloadLimiter 进程内下载并发限制器（替代原 Redis INCR/EXPIRE Lua）。
// 所有计数操作在互斥锁下原子完成，语义与原脚本一致：
// Acquire 时 current >= max 拒绝，否则递增并重置 TTL；Release 递减，减到 0 删除。
type batchImageDownloadLimiter struct {
	mu           sync.Mutex
	active       map[string]*batchImageDownloadActive
	activePrefix string
	maxActive    int
	ttl          time.Duration
}

func NewBatchImageDownloadLimiter(_ *memoryStore, cfg *config.Config) service.BatchImageDownloadLimiter {
	maxActive := defaultBatchImageDownloadConcurrency
	ttl := defaultBatchImageDownloadActiveTTL
	if cfg != nil {
		if cfg.BatchImage.MaxDownloadConcurrencyPerUser > 0 {
			maxActive = cfg.BatchImage.MaxDownloadConcurrencyPerUser
		}
		if cfg.BatchImage.MaxDownloadDurationSeconds > 0 {
			ttl = time.Duration(cfg.BatchImage.MaxDownloadDurationSeconds) * time.Second
		}
	}
	return &batchImageDownloadLimiter{
		active:       make(map[string]*batchImageDownloadActive),
		activePrefix: defaultBatchImageDownloadActivePrefix,
		maxActive:    maxActive,
		ttl:          ttl,
	}
}

func (l *batchImageDownloadLimiter) Acquire(_ context.Context, userID string, _ string) (service.BatchImageDownloadPermit, error) {
	if l == nil {
		return nil, service.ErrBatchImageDownloadLimited
	}
	key := l.activeKey(userID)
	now := time.Now()

	l.mu.Lock()
	defer l.mu.Unlock()
	cur := l.active[key]
	if cur != nil && !now.Before(cur.expireAt) {
		// 计数已过期，重置窗口（等价原脚本中 key 自然过期后 GET 返回 nil）
		cur = nil
	}
	if cur == nil {
		cur = &batchImageDownloadActive{}
		l.active[key] = cur
	}
	if cur.count >= l.maxActive {
		return nil, service.ErrBatchImageDownloadLimited
	}
	cur.count++
	cur.expireAt = now.Add(l.ttl)

	return &batchImageDownloadPermit{limiter: l, key: key}, nil
}

func (l *batchImageDownloadLimiter) activeKey(userID string) string {
	return l.activePrefix + userID
}

type batchImageDownloadPermit struct {
	limiter *batchImageDownloadLimiter
	key     string
	once    sync.Once
}

func (p *batchImageDownloadPermit) Release(_ context.Context) error {
	if p == nil || p.limiter == nil || p.key == "" {
		return nil
	}
	p.once.Do(func() {
		p.limiter.mu.Lock()
		defer p.limiter.mu.Unlock()
		cur := p.limiter.active[p.key]
		if cur == nil || cur.count <= 1 {
			delete(p.limiter.active, p.key)
			return
		}
		cur.count--
	})
	return nil
}

var _ service.BatchImageDownloadLimiter = (*batchImageDownloadLimiter)(nil)
var _ service.BatchImageDownloadPermit = (*batchImageDownloadPermit)(nil)
