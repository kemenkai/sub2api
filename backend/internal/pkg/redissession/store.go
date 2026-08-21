// Package redissession provides an in-process OAuth session backend.
//
// 历史说明：包名保留 redissession 以兼容既有调用方；底层存储已从 Redis
// 切换为进程内 go-cache（单进程本地部署无跨实例共享需求）。
package redissession

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	gocache "github.com/patrickmn/go-cache"
)

var ErrNotConfigured = errors.New("session store not configured")

// Store persists JSON sessions and single-use markers under one namespace.
type Store struct {
	c      *gocache.Cache
	prefix string
	ttl    time.Duration
}

func New(c *gocache.Cache, prefix string, ttl time.Duration) *Store {
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		prefix = "oauth:session"
	}
	if !strings.HasSuffix(prefix, ":") {
		prefix += ":"
	}
	return &Store{c: c, prefix: prefix, ttl: ttl}
}

func (s *Store) dataKey(id string) string { return s.prefix + strings.TrimSpace(id) }
func (s *Store) usedKey(id string) string { return s.prefix + "used:" + strings.TrimSpace(id) }

func (s *Store) Set(_ context.Context, id string, value any) error {
	if s == nil || s.c == nil {
		return ErrNotConfigured
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return errors.New("session id is required")
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	s.c.Set(s.dataKey(id), string(raw), s.ttl)
	return nil
}

func (s *Store) Get(_ context.Context, id string, dest any) (bool, error) {
	if s == nil || s.c == nil {
		return false, ErrNotConfigured
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return false, nil
	}
	v, ok := s.c.Get(s.dataKey(id))
	if !ok {
		return false, nil
	}
	raw, ok := v.(string)
	if !ok {
		return false, nil
	}
	if err := json.Unmarshal([]byte(raw), dest); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) Delete(_ context.Context, id string) error {
	if s == nil || s.c == nil {
		return ErrNotConfigured
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	s.c.Delete(s.dataKey(id))
	s.c.Delete(s.usedKey(id))
	return nil
}

// TryConsume returns true only for the first claim while the session exists.
func (s *Store) TryConsume(_ context.Context, id string) (bool, error) {
	if s == nil || s.c == nil {
		return false, ErrNotConfigured
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return false, nil
	}
	ttl := s.ttl
	if _, exp, found := s.c.GetWithExpiration(s.dataKey(id)); found && !exp.IsZero() {
		if remaining := time.Until(exp); remaining > 0 {
			ttl = remaining
		}
	}
	// go-cache Add 即原子 SETNX：key 已存在（未过期）时返回错误。
	if err := s.c.Add(s.usedKey(id), "1", ttl); err != nil {
		return false, nil
	}
	if _, exists := s.c.Get(s.dataKey(id)); !exists {
		s.c.Delete(s.usedKey(id))
		return false, nil
	}
	return true, nil
}
