package repository

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const proxyLatencyKeyPrefix = "proxy:latency:"

func proxyLatencyKey(proxyID int64) string {
	return fmt.Sprintf("%s%d", proxyLatencyKeyPrefix, proxyID)
}

type proxyLatencyCache struct {
	store *memoryStore
}

func NewProxyLatencyCache(store *memoryStore) service.ProxyLatencyCache {
	return &proxyLatencyCache{store: store}
}

func (c *proxyLatencyCache) GetProxyLatencies(ctx context.Context, proxyIDs []int64) (map[int64]*service.ProxyLatencyInfo, error) {
	results := make(map[int64]*service.ProxyLatencyInfo)
	if len(proxyIDs) == 0 {
		return results, nil
	}

	for _, id := range proxyIDs {
		val, found := c.store.Get(proxyLatencyKey(id))
		if !found {
			continue
		}
		var info service.ProxyLatencyInfo
		if err := json.Unmarshal([]byte(val), &info); err != nil {
			continue
		}
		results[id] = &info
	}

	return results, nil
}

func (c *proxyLatencyCache) SetProxyLatency(ctx context.Context, proxyID int64, info *service.ProxyLatencyInfo) error {
	if info == nil {
		return nil
	}
	payload, err := json.Marshal(info)
	if err != nil {
		return err
	}
	c.store.Set(proxyLatencyKey(proxyID), string(payload), 0)
	return nil
}
