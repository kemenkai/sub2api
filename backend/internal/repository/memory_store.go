package repository

import (
	"sync"
	"time"

	gocache "github.com/patrickmn/go-cache"
)

// memoryStore 是进程内缓存底座，用于替代原 Redis 实现。
//
// 设计说明（SQLite-only 本地单机单进程部署）：
//   - 底层使用 go-cache 做带 TTL 的 KV 存储，每分钟自动清理过期项。
//   - 所有复合操作（INCR+TTL、SETNX 等）在全局互斥锁下完成，
//     单进程场景下与原 Redis 原子语义等价。
//   - 不追求容量淘汰与高性能分片——本地部署数据量小，简单可靠优先。
type memoryStore struct {
	mu sync.Mutex
	c  *gocache.Cache
}

// NewMemoryStore 创建进程内缓存底座单例。
func NewMemoryStore() *memoryStore {
	return &memoryStore{
		c: gocache.New(gocache.NoExpiration, time.Minute),
	}
}

// Get 读取 key；未存在或已过期时 found=false。
func (s *memoryStore) Get(key string) (val string, found bool) {
	v, ok := s.c.Get(key)
	if !ok {
		return "", false
	}
	str, ok := v.(string)
	if !ok {
		return "", false
	}
	return str, true
}

// Set 写入 key；ttl<=0 表示不过期。
func (s *memoryStore) Set(key, val string, ttl time.Duration) {
	if ttl <= 0 {
		ttl = gocache.NoExpiration
	}
	s.c.Set(key, val, ttl)
}

// Delete 删除 key（不存在时静默成功，与 Redis DEL 语义一致）。
func (s *memoryStore) Delete(key string) {
	s.c.Delete(key)
}

// SetNX 仅当 key 不存在（或已过期）时写入，返回是否写入成功（对应 Redis SET NX EX）。
func (s *memoryStore) SetNX(key, val string, ttl time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.c.Get(key); ok {
		return false
	}
	s.Set(key, val, ttl)
	return true
}

// IncrWithTTL 原子递增计数器并返回新值；仅当 key 为新创建或缺失过期时间时设置 TTL
// （对应 Redis INCR + 条件 PEXPIRE 的固定窗口计数语义：窗口内递增不刷新过期时间）。
func (s *memoryStore) IncrWithTTL(key string, ttl time.Duration) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	if v, ok := s.c.Get(key); ok {
		if str, ok := v.(string); ok {
			// 计数器值始终以十进制字符串存储
			var parsed int64
			for _, ch := range str {
				if ch < '0' || ch > '9' {
					parsed = 0
					break
				}
				parsed = parsed*10 + int64(ch-'0')
			}
			n = parsed
		}
	}
	n++
	if _, exists := s.c.Get(key); exists {
		// 已存在：保留原 TTL，仅更新值
		_, exp, _ := s.c.GetWithExpiration(key)
		if exp.IsZero() {
			// 已存在但缺失 TTL：补设窗口，避免计数器永久驻留（对应 PTTL == -1 时 PEXPIRE）
			s.c.Set(key, itoa64(n), ttl)
		} else {
			s.c.Set(key, itoa64(n), time.Until(exp))
		}
	} else {
		s.c.Set(key, itoa64(n), ttl)
	}
	return n
}

// GetInt 读取整数计数器；不存在返回 0。
func (s *memoryStore) GetInt(key string) int64 {
	v, ok := s.Get(key)
	if !ok {
		return 0
	}
	var n int64
	for _, ch := range v {
		if ch < '0' || ch > '9' {
			return 0
		}
		n = n*10 + int64(ch-'0')
	}
	return n
}

func itoa64(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
