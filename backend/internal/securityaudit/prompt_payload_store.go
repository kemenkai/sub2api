package securityaudit

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	gocache "github.com/patrickmn/go-cache"
)

// ErrPayloadNotFound 对应原 redis.Nil：payload 不存在（或已过期）时由 Get 返回。
var ErrPayloadNotFound = errors.New("prompt audit payload not found")

type PayloadStore interface {
	Set(ctx context.Context, jobID int64, scanText string, ttl time.Duration) error
	Get(ctx context.Context, jobID int64) (string, error)
	Delete(ctx context.Context, jobID int64) error
	Ping(ctx context.Context) error
}

// RedisPayloadStore 保留原有类型/构造函数名以兼容调用方；
// 单进程部署下底层为进程内带 TTL 的 KV（go-cache），不再依赖 Redis。
type RedisPayloadStore struct {
	store *gocache.Cache
}

func NewRedisPayloadStore() *RedisPayloadStore {
	return &RedisPayloadStore{store: gocache.New(gocache.NoExpiration, time.Minute)}
}

func (s *RedisPayloadStore) Set(ctx context.Context, jobID int64, scanText string, ttl time.Duration) error {
	if s == nil || s.store == nil {
		return fmt.Errorf("prompt audit payload store unavailable")
	}
	if jobID <= 0 || scanText == "" {
		return fmt.Errorf("prompt audit payload input invalid")
	}
	if ttl <= 0 || ttl > DefaultPayloadTTL {
		ttl = DefaultPayloadTTL
	}
	s.store.Set(payloadKey(jobID), scanText, ttl)
	return nil
}

func (s *RedisPayloadStore) Get(ctx context.Context, jobID int64) (string, error) {
	if s == nil || s.store == nil {
		return "", fmt.Errorf("prompt audit payload store unavailable")
	}
	v, ok := s.store.Get(payloadKey(jobID))
	if !ok {
		return "", ErrPayloadNotFound
	}
	str, ok := v.(string)
	if !ok {
		return "", ErrPayloadNotFound
	}
	return str, nil
}

func (s *RedisPayloadStore) Delete(ctx context.Context, jobID int64) error {
	if s == nil || s.store == nil {
		return fmt.Errorf("prompt audit payload store unavailable")
	}
	s.store.Delete(payloadKey(jobID))
	return nil
}

// Ping 进程内存储始终可用，保留方法以满足 PayloadStore 接口语义。
func (s *RedisPayloadStore) Ping(ctx context.Context) error {
	if s == nil || s.store == nil {
		return fmt.Errorf("prompt audit payload store unavailable")
	}
	return nil
}

func payloadKey(jobID int64) string {
	return PayloadKeyPrefix + strconv.FormatInt(jobID, 10)
}
