package repository

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const passkeySessionPrefix = "passkey:session:"

// passkeySessionStore（进程内实现）。
//
// 单进程语义说明：Consume 对应原 GETDEL（原子取出并删除，一次性消费），
// 由实例级互斥锁保护 Get+Delete 组合，单进程下与 GETDEL 语义等价。
type passkeySessionStore struct {
	store *memoryStore
	mu    sync.Mutex
}

func NewPasskeySessionStore(store *memoryStore) service.PasskeySessionStore {
	return &passkeySessionStore{store: store}
}

func (s *passkeySessionStore) Store(
	ctx context.Context,
	session *service.PasskeySession,
	ttl time.Duration,
) (string, error) {
	if session == nil || ttl <= 0 {
		return "", fmt.Errorf("invalid passkey session")
	}
	random := make([]byte, 32)
	if _, err := rand.Read(random); err != nil {
		return "", fmt.Errorf("generate passkey session token: %w", err)
	}
	token := base64.RawURLEncoding.EncodeToString(random)
	payload, err := json.Marshal(session)
	if err != nil {
		return "", fmt.Errorf("encode passkey session: %w", err)
	}
	s.store.Set(passkeySessionPrefix+token, string(payload), ttl)
	return token, nil
}

func (s *passkeySessionStore) Consume(
	ctx context.Context,
	token string,
) (*service.PasskeySession, error) {
	token = strings.TrimSpace(token)
	if token == "" || len(token) > 128 {
		return nil, service.ErrPasskeySession
	}

	// GETDEL 语义：原子取出并删除，保证一次性消费
	s.mu.Lock()
	payload, found := s.store.Get(passkeySessionPrefix + token)
	if found {
		s.store.Delete(passkeySessionPrefix + token)
	}
	s.mu.Unlock()

	if !found {
		return nil, service.ErrPasskeySession
	}
	var session service.PasskeySession
	if err := json.Unmarshal([]byte(payload), &session); err != nil {
		return nil, service.ErrPasskeySession
	}
	return &session, nil
}
