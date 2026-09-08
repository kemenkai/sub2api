package testutil

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// NewGatewayCache 返回进程内内存实现的 gateway cache，供需要真实缓存语义的
// handler 测试使用（替代上游基于 miniredis 的 NewRedisGatewayCache）。
func NewGatewayCache(t *testing.T) service.GatewayCache {
	t.Helper()
	return repository.NewGatewayCache(repository.NewMemoryStore())
}
