package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	refreshTokenKeyPrefix   = "refresh_token:"
	userRefreshTokensPrefix = "user_refresh_tokens:"
	tokenFamilyPrefix       = "token_family:"
)

// refreshTokenKey generates the cache key for a refresh token.
func refreshTokenKey(tokenHash string) string {
	return refreshTokenKeyPrefix + tokenHash
}

// userRefreshTokensKey generates the cache key for user's token set.
func userRefreshTokensKey(userID int64) string {
	return fmt.Sprintf("%s%d", userRefreshTokensPrefix, userID)
}

// tokenFamilyKey generates the cache key for token family set.
func tokenFamilyKey(familyID string) string {
	return tokenFamilyPrefix + familyID
}

// refreshTokenCache（进程内实现）。
//
// 单进程语义说明：
//   - 原 Redis Set（SAdd/SMembers/SIsMember）以 JSON 数组字符串形式存入 memoryStore，
//     利用底座的 TTL 机制维持集合过期语义；每次 Add 重写并刷新 TTL，
//     与原 SAdd + EXPIRE（每次重置过期时间）语义一致。
//   - 原 Pipeline 多 DEL 与集合读-改-写的原子性由实例级互斥锁保证。
type refreshTokenCache struct {
	store *memoryStore
	mu    sync.Mutex // 序列化集合的读-改-写与批量删除
}

// NewRefreshTokenCache creates a new RefreshTokenCache implementation.
func NewRefreshTokenCache(store *memoryStore) service.RefreshTokenCache {
	return &refreshTokenCache{store: store}
}

func (c *refreshTokenCache) StoreRefreshToken(ctx context.Context, tokenHash string, data *service.RefreshTokenData, ttl time.Duration) error {
	key := refreshTokenKey(tokenHash)
	val, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("marshal refresh token data: %w", err)
	}
	c.store.Set(key, string(val), ttl)
	return nil
}

func (c *refreshTokenCache) GetRefreshToken(ctx context.Context, tokenHash string) (*service.RefreshTokenData, error) {
	key := refreshTokenKey(tokenHash)
	val, found := c.store.Get(key)
	if !found {
		return nil, service.ErrRefreshTokenNotFound
	}
	var data service.RefreshTokenData
	if err := json.Unmarshal([]byte(val), &data); err != nil {
		return nil, fmt.Errorf("unmarshal refresh token data: %w", err)
	}
	return &data, nil
}

func (c *refreshTokenCache) DeleteRefreshToken(ctx context.Context, tokenHash string) error {
	key := refreshTokenKey(tokenHash)
	c.store.Delete(key)
	return nil
}

func (c *refreshTokenCache) DeleteUserRefreshTokens(ctx context.Context, userID int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	tokenHashes := c.getSetLocked(userRefreshTokensKey(userID))
	for _, hash := range tokenHashes {
		c.store.Delete(refreshTokenKey(hash))
	}
	c.store.Delete(userRefreshTokensKey(userID))
	return nil
}

func (c *refreshTokenCache) DeleteTokenFamily(ctx context.Context, familyID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	tokenHashes := c.getSetLocked(tokenFamilyKey(familyID))
	for _, hash := range tokenHashes {
		c.store.Delete(refreshTokenKey(hash))
	}
	c.store.Delete(tokenFamilyKey(familyID))
	return nil
}

func (c *refreshTokenCache) AddToUserTokenSet(ctx context.Context, userID int64, tokenHash string, ttl time.Duration) error {
	c.addToSet(userRefreshTokensKey(userID), tokenHash, ttl)
	return nil
}

func (c *refreshTokenCache) AddToFamilyTokenSet(ctx context.Context, familyID string, tokenHash string, ttl time.Duration) error {
	c.addToSet(tokenFamilyKey(familyID), tokenHash, ttl)
	return nil
}

func (c *refreshTokenCache) GetUserTokenHashes(ctx context.Context, userID int64) ([]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getSetLocked(userRefreshTokensKey(userID)), nil
}

func (c *refreshTokenCache) GetFamilyTokenHashes(ctx context.Context, familyID string) ([]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getSetLocked(tokenFamilyKey(familyID)), nil
}

func (c *refreshTokenCache) IsTokenInFamily(ctx context.Context, familyID string, tokenHash string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, hash := range c.getSetLocked(tokenFamilyKey(familyID)) {
		if hash == tokenHash {
			return true, nil
		}
	}
	return false, nil
}

// addToSet 向集合中添加成员（去重）并刷新 TTL。
func (c *refreshTokenCache) addToSet(key, member string, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	members := c.getSetLocked(key)
	for _, m := range members {
		if m == member {
			// 已存在：仅刷新 TTL（对应原 SAdd + EXPIRE）
			c.writeSetLocked(key, members, ttl)
			return
		}
	}
	members = append(members, member)
	c.writeSetLocked(key, members, ttl)
}

// getSetLocked 读取集合（JSON 数组）；不存在或反序列化失败时返回空集合。
// 调用方必须持有 c.mu。
func (c *refreshTokenCache) getSetLocked(key string) []string {
	val, found := c.store.Get(key)
	if !found {
		return nil
	}
	var members []string
	if err := json.Unmarshal([]byte(val), &members); err != nil {
		return nil
	}
	return members
}

// writeSetLocked 将集合写回并设置 TTL。调用方必须持有 c.mu。
func (c *refreshTokenCache) writeSetLocked(key string, members []string, ttl time.Duration) {
	val, err := json.Marshal(members)
	if err != nil {
		return
	}
	c.store.Set(key, string(val), ttl)
}
