package repository

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const stickySessionPrefix = "sticky_session:"
const openAIResponsesSessionWindowPrefix = "openai_responses_session_window:"
const liveCallPrefix = "live:call:"

type gatewayCache struct {
	store *memoryStore
	// live-call 记录的 HASH 数据（进程内，替代原 Redis HASH）
	hashes *ttlHashStore
	// mu 串行化 session-window 的 CAS 复合操作（替代原 Lua 脚本原子性）
	mu sync.Mutex
}

func NewGatewayCache(store *memoryStore) service.GatewayCache {
	return &gatewayCache{store: store, hashes: newTTLHashStore()}
}

// buildSessionKey 构建 session key，包含 groupID 实现分组隔离
// 格式: sticky_session:{groupID}:{sessionHash}
func buildSessionKey(groupID int64, sessionHash string) string {
	return fmt.Sprintf("%s%d:%s", stickySessionPrefix, groupID, sessionHash)
}

func buildOpenAIResponsesSessionWindowKey(groupID int64, sessionHash string) string {
	return fmt.Sprintf("%s%d:%s", openAIResponsesSessionWindowPrefix, groupID, sessionHash)
}

func (c *gatewayCache) GetSessionAccountID(ctx context.Context, groupID int64, sessionHash string) (int64, error) {
	key := buildSessionKey(groupID, sessionHash)
	val, found := c.store.Get(key)
	if !found {
		return 0, service.ErrStickySessionNotFound
	}
	return strconv.ParseInt(val, 10, 64)
}

func (c *gatewayCache) SetSessionAccountID(ctx context.Context, groupID int64, sessionHash string, accountID int64, ttl time.Duration) error {
	key := buildSessionKey(groupID, sessionHash)
	c.store.Set(key, strconv.FormatInt(accountID, 10), ttl)
	return nil
}

func (c *gatewayCache) RefreshSessionTTL(ctx context.Context, groupID int64, sessionHash string, ttl time.Duration) error {
	key := buildSessionKey(groupID, sessionHash)
	// 对应原 EXPIRE：key 不存在时为 no-op（不报错）。
	// 单进程下 Get+Set 与 EXPIRE 等价（无并发写竞态的实际场景）。
	val, found := c.store.Get(key)
	if !found {
		return nil
	}
	c.store.Set(key, val, ttl)
	return nil
}

// DeleteSessionAccountID 删除粘性会话与账号的绑定关系。
// 当检测到绑定的账号不可用（如状态错误、禁用、不可调度等）时调用，
// 以便下次请求能够重新选择可用账号。
//
// DeleteSessionAccountID removes the sticky session binding for the given session.
// Called when the bound account becomes unavailable (e.g., error status, disabled,
// or unschedulable), allowing subsequent requests to select a new available account.
func (c *gatewayCache) DeleteSessionAccountID(ctx context.Context, groupID int64, sessionHash string) error {
	key := buildSessionKey(groupID, sessionHash)
	c.store.Delete(key)
	return nil
}

// ClaimOpenAIResponsesSessionWindow 对应原 claimOpenAIResponsesSessionWindowScript：
// 原子地读取旧值并写入新 owner（GET + SET PX），返回旧 owner（无旧值时 nil）。
// 单进程下用实例互斥锁保证与 Lua 脚本等价的原子性。
func (c *gatewayCache) ClaimOpenAIResponsesSessionWindow(ctx context.Context, groupID int64, sessionHash string, owner []byte, ttl time.Duration) ([]byte, error) {
	if c == nil || c.store == nil {
		return nil, errors.New("gateway cache unavailable")
	}
	if len(owner) == 0 || strings.TrimSpace(sessionHash) == "" || ttl <= 0 {
		return nil, errors.New("invalid OpenAI Responses session-window claim")
	}
	key := buildOpenAIResponsesSessionWindowKey(groupID, sessionHash)
	c.mu.Lock()
	defer c.mu.Unlock()
	previous, found := c.store.Get(key)
	c.store.Set(key, string(owner), ttl)
	if !found {
		return nil, nil
	}
	return []byte(previous), nil
}

// CompareAndRefreshOpenAIResponsesSessionWindow 对应原 compareAndRefresh 脚本：
// 仅当当前值与 expected 相等时刷新 TTL（PEXPIRE），返回是否成功。
func (c *gatewayCache) CompareAndRefreshOpenAIResponsesSessionWindow(ctx context.Context, groupID int64, sessionHash string, expected []byte, ttl time.Duration) (bool, error) {
	if c == nil || c.store == nil {
		return false, errors.New("gateway cache unavailable")
	}
	if len(expected) == 0 || strings.TrimSpace(sessionHash) == "" || ttl <= 0 {
		return false, errors.New("invalid OpenAI Responses session-window refresh")
	}
	key := buildOpenAIResponsesSessionWindowKey(groupID, sessionHash)
	c.mu.Lock()
	defer c.mu.Unlock()
	current, found := c.store.Get(key)
	if !found || current != string(expected) {
		return false, nil
	}
	c.store.Set(key, current, ttl)
	return true, nil
}

// CompareAndDeleteOpenAIResponsesSessionWindow 对应原 compareAndDelete 脚本：
// 仅当当前值与 expected 相等时删除，返回是否成功。
func (c *gatewayCache) CompareAndDeleteOpenAIResponsesSessionWindow(ctx context.Context, groupID int64, sessionHash string, expected []byte) (bool, error) {
	if c == nil || c.store == nil {
		return false, errors.New("gateway cache unavailable")
	}
	if len(expected) == 0 || strings.TrimSpace(sessionHash) == "" {
		return false, errors.New("invalid OpenAI Responses session-window delete")
	}
	key := buildOpenAIResponsesSessionWindowKey(groupID, sessionHash)
	c.mu.Lock()
	defer c.mu.Unlock()
	current, found := c.store.Get(key)
	if !found || current != string(expected) {
		return false, nil
	}
	c.store.Delete(key)
	return true, nil
}

var _ service.OpenAIWSSessionPreemptionCache = (*gatewayCache)(nil)

const (
	grokVideoPendingBillingPrefix = "grok_video_pending:"
	grokVideoBilledPrefix         = "grok_video_billed:"
)

func (c *gatewayCache) SetGrokVideoPendingBilling(ctx context.Context, key string, payload []byte, ttl time.Duration) error {
	if c == nil || c.store == nil {
		return errors.New("gateway cache unavailable")
	}
	key = strings.TrimSpace(key)
	if key == "" || len(payload) == 0 {
		return errors.New("invalid grok video pending billing payload")
	}
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	c.store.Set(grokVideoPendingBillingPrefix+key, string(payload), ttl)
	return nil
}

func (c *gatewayCache) GetGrokVideoPendingBilling(ctx context.Context, key string) ([]byte, error) {
	if c == nil || c.store == nil {
		return nil, errors.New("gateway cache unavailable")
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return nil, errors.New("invalid grok video pending billing key")
	}
	val, found := c.store.Get(grokVideoPendingBillingPrefix + key)
	if !found {
		return nil, nil
	}
	return []byte(val), nil
}

func (c *gatewayCache) ClaimGrokVideoBilled(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if c == nil || c.store == nil {
		return false, errors.New("gateway cache unavailable")
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return false, errors.New("invalid grok video billed key")
	}
	if ttl <= 0 {
		ttl = 48 * time.Hour
	}
	// 一次性消费声明：对应原 SET NX EX 语义
	return c.store.SetNX(grokVideoBilledPrefix+key, "1", ttl), nil
}

func (c *gatewayCache) ReleaseGrokVideoBilled(ctx context.Context, key string) error {
	if c == nil || c.store == nil {
		return errors.New("gateway cache unavailable")
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return errors.New("invalid grok video billed key")
	}
	c.store.Delete(grokVideoBilledPrefix + key)
	return nil
}

// Compile-time assertion: gatewayCache must implement CyberSessionBlockStore.
var _ service.CyberSessionBlockStore = (*gatewayCache)(nil)
var _ service.LiveCallStore = (*gatewayCache)(nil)

const reasoningContentPrefix = "reasoning_content:"

// reasoningContentDefaultTTL 是 reasoning 缓存的默认过期时间。Codex 会话可能
// 跨多天恢复，取 7 天；调用方传入非正 TTL 时兜底。
const reasoningContentDefaultTTL = 7 * 24 * time.Hour

// SetReasoningContent 按 reasoning item id 缓存 reasoning 全文。
// itemID 或 content 为空时直接返回 nil（无可缓存内容，属正常情况而非错误）。
func (c *gatewayCache) SetReasoningContent(ctx context.Context, itemID string, content string, ttl time.Duration) error {
	if c == nil || c.store == nil {
		return errors.New("gateway cache unavailable")
	}
	itemID = strings.TrimSpace(itemID)
	if itemID == "" || content == "" {
		return nil
	}
	if ttl <= 0 {
		ttl = reasoningContentDefaultTTL
	}
	c.store.Set(reasoningContentPrefix+itemID, content, ttl)
	return nil
}

// GetReasoningContent 返回缓存的 reasoning 全文；未命中返回
// service.ErrReasoningContentNotFound。
func (c *gatewayCache) GetReasoningContent(ctx context.Context, itemID string) (string, error) {
	if c == nil || c.store == nil {
		return "", errors.New("gateway cache unavailable")
	}
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return "", service.ErrReasoningContentNotFound
	}
	val, found := c.store.Get(reasoningContentPrefix + itemID)
	if !found {
		return "", service.ErrReasoningContentNotFound
	}
	return val, nil
}

const (
	cyberSessionBlockPrefix = "cyber_session_block:"
	cyberSessionScopePrefix = "cyber_session_scope:"
)

// SetCyberSessionBlocked 写入精确屏蔽键（值为存在标记 "1"，TTL 自动过期），
// 全部写完后才激活粗粒度 scope 标记。进程内实现无需上游的分批 pipeline。
func (c *gatewayCache) SetCyberSessionBlocked(ctx context.Context, scopeKey string, keys []string, ttl time.Duration) error {
	if len(keys) == 0 {
		return nil
	}
	for _, key := range keys {
		if key != "" {
			c.store.Set(cyberSessionBlockPrefix+key, "1", ttl)
		}
	}
	if scopeKey != "" {
		c.store.Set(cyberSessionScopePrefix+scopeKey, "1", ttl)
	}
	return nil
}

// IsCyberSessionScopeActive 查询粗粒度 scope 标记是否处于激活状态。
func (c *gatewayCache) IsCyberSessionScopeActive(ctx context.Context, scopeKey string) (bool, error) {
	_, found := c.store.Get(cyberSessionScopePrefix + scopeKey)
	return found, nil
}

// FindCyberSessionBlocked 按调用方顺序逐键检查，返回第一个被屏蔽的 key
// （保持上游 MGET 批次的最早匹配语义）。
func (c *gatewayCache) FindCyberSessionBlocked(ctx context.Context, keys []string) (string, error) {
	for _, key := range keys {
		if _, found := c.store.Get(cyberSessionBlockPrefix + key); found {
			return key, nil
		}
	}
	return "", nil
}

// ============================================
// live-call controller（3 个 Lua 脚本的单进程化）
// ============================================

func liveCallKey(callHash string) string {
	return liveCallPrefix + callHash
}

func HashLiveCallID(callID string) string {
	sum := sha256.Sum256([]byte(callID))
	return hex.EncodeToString(sum[:])
}

func (c *gatewayCache) SaveLiveCall(ctx context.Context, record *service.LiveCallRecord, ttl time.Duration) error {
	if record == nil || record.CallHash == "" || record.CallID == "" {
		return fmt.Errorf("invalid live call record")
	}
	values := map[string]string{
		"call_id":          record.CallID,
		"account_id":       strconv.FormatInt(record.AccountID, 10),
		"api_key_id":       strconv.FormatInt(record.APIKeyID, 10),
		"user_id":          strconv.FormatInt(record.UserID, 10),
		"group_id":         strconv.FormatInt(record.GroupID, 10),
		"subscription_id":  strconv.FormatInt(record.SubscriptionID, 10),
		"lease_id":         record.LeaseID,
		"model":            record.Model,
		"created_at":       strconv.FormatInt(record.CreatedAt.UnixMilli(), 10),
		"expires_at":       strconv.FormatInt(record.ExpiresAt.UnixMilli(), 10),
		"controller":       record.Controller,
		"controller_owner": record.ControllerOwner,
		"user_agent":       record.UserAgent,
		"ip_address":       record.IPAddress,
		"inbound_endpoint": record.InboundEndpoint,
		"attestation":      record.AttestationCiphertext,
	}
	key := liveCallKey(record.CallHash)
	c.hashes.setFields(key, values, ttl)
	return nil
}

func (c *gatewayCache) GetLiveCall(ctx context.Context, callHash string) (*service.LiveCallRecord, error) {
	values, found := c.hashes.getAll(liveCallKey(callHash))
	if !found {
		return nil, service.ErrLiveCallNotFound
	}
	parseInt := func(field string) int64 {
		value, _ := strconv.ParseInt(values[field], 10, 64)
		return value
	}
	createdAt := time.UnixMilli(parseInt("created_at"))
	expiresAt := time.UnixMilli(parseInt("expires_at"))
	return &service.LiveCallRecord{
		CallID:                values["call_id"],
		CallHash:              callHash,
		AccountID:             parseInt("account_id"),
		APIKeyID:              parseInt("api_key_id"),
		UserID:                parseInt("user_id"),
		GroupID:               parseInt("group_id"),
		SubscriptionID:        parseInt("subscription_id"),
		LeaseID:               values["lease_id"],
		Model:                 values["model"],
		CreatedAt:             createdAt,
		ExpiresAt:             expiresAt,
		Controller:            values["controller"],
		ControllerOwner:       values["controller_owner"],
		UserAgent:             values["user_agent"],
		IPAddress:             values["ip_address"],
		InboundEndpoint:       values["inbound_endpoint"],
		AttestationCiphertext: values["attestation"],
	}, nil
}

// ClaimLiveController 对应原 claimLiveControllerScript：
//   - controller 字段缺失或已 closed → false
//   - 目标 observer 仅允许从 pending 转换
//   - 目标 proxy 允许从 pending/observer 转换，或同 owner 重复声明
//   - 其他目标（未来扩展）不限制来源状态（与原 Lua 一致）
func (c *gatewayCache) ClaimLiveController(ctx context.Context, callHash, controller, owner string) (bool, error) {
	claimed := c.hashes.mutate(liveCallKey(callHash), 0, func(fields map[string]string) bool {
		current, ok := fields["controller"]
		if !ok || current == service.LiveControllerClosed {
			return false
		}
		if controller == service.LiveControllerObserver && current != service.LiveControllerPending {
			return false
		}
		if controller == service.LiveControllerProxy &&
			current != service.LiveControllerPending && current != service.LiveControllerObserver &&
			(current != service.LiveControllerProxy || fields["controller_owner"] != owner) {
			return false
		}
		fields["controller"] = controller
		fields["controller_owner"] = owner
		return true
	})
	return claimed, nil
}

func (c *gatewayCache) GetLiveController(ctx context.Context, callHash string) (string, error) {
	value, found := c.hashes.getField(liveCallKey(callHash), "controller")
	if !found {
		return "", service.ErrLiveCallNotFound
	}
	return value, nil
}

// ReleaseLiveController 对应原 releaseLiveControllerScript：
// 仅当当前为 proxy 且 owner 匹配时回到 pending。
func (c *gatewayCache) ReleaseLiveController(ctx context.Context, callHash, owner string) (bool, error) {
	released := c.hashes.mutate(liveCallKey(callHash), 0, func(fields map[string]string) bool {
		if fields["controller"] != service.LiveControllerProxy || fields["controller_owner"] != owner {
			return false
		}
		fields["controller"] = service.LiveControllerPending
		fields["controller_owner"] = ""
		return true
	})
	return released, nil
}

// MarkLiveCallClosed 对应原 markLiveCallClosedScript：
// 记录不存在或已 closed → false；否则标记 closed 并刷新 TTL（宽限期内保留记录供查询）。
func (c *gatewayCache) MarkLiveCallClosed(ctx context.Context, callHash string, ttl time.Duration) (bool, error) {
	closed := c.hashes.mutate(liveCallKey(callHash), ttl, func(fields map[string]string) bool {
		if fields["controller"] == service.LiveControllerClosed {
			return false
		}
		fields["controller"] = service.LiveControllerClosed
		fields["controller_owner"] = ""
		return true
	})
	return closed, nil
}
