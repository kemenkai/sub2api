package repository

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	billingBalanceKeyPrefix   = "billing:balance:"
	billingSubKeyPrefix       = "billing:sub:"
	billingRateLimitKeyPrefix = "apikey:rate:"
	billingCacheTTL           = 5 * time.Minute
	billingCacheJitter        = 30 * time.Second
	rateLimitCacheTTL         = 7 * 24 * time.Hour // 7 days matches the longest window

	// Rate limit window durations — must match service.RateLimitWindow* constants.
	rateLimitWindow5h = 5 * time.Hour
	rateLimitWindow1d = 24 * time.Hour
	rateLimitWindow7d = 7 * 24 * time.Hour
)

// errBillingCacheMiss 缓存未命中（对应原 redis.Nil 语义，调用方按 err != nil 处理）。
var errBillingCacheMiss = errors.New("billing cache miss")

// jitteredTTL 返回带随机抖动的 TTL，防止缓存雪崩
func jitteredTTL() time.Duration {
	// 只做“减法抖动”，确保实际 TTL 不会超过 billingCacheTTL（避免上界预期被打破）。
	if billingCacheJitter <= 0 {
		return billingCacheTTL
	}
	jitter := time.Duration(rand.IntN(int(billingCacheJitter)))
	return billingCacheTTL - jitter
}

// billingBalanceKey generates the cache key for user balance cache.
func billingBalanceKey(userID int64) string {
	return fmt.Sprintf("%s%d", billingBalanceKeyPrefix, userID)
}

// billingSubKey generates the cache key for subscription cache.
func billingSubKey(userID, groupID int64) string {
	return fmt.Sprintf("%s%d:%d", billingSubKeyPrefix, userID, groupID)
}

const (
	subFieldStatus       = "status"
	subFieldExpiresAt    = "expires_at"
	subFieldDailyUsage   = "daily_usage"
	subFieldWeeklyUsage  = "weekly_usage"
	subFieldMonthlyUsage = "monthly_usage"
	subFieldVersion      = "version"
)

// billingRateLimitKey generates the cache key for API key rate limit cache.
func billingRateLimitKey(keyID int64) string {
	return fmt.Sprintf("%s%d", billingRateLimitKeyPrefix, keyID)
}

const (
	rateLimitFieldUsage5h  = "usage_5h"
	rateLimitFieldUsage1d  = "usage_1d"
	rateLimitFieldUsage7d  = "usage_7d"
	rateLimitFieldWindow5h = "window_5h"
	rateLimitFieldWindow1d = "window_1d"
	rateLimitFieldWindow7d = "window_7d"
)

// ============================================
// 进程内 HASH / SET 存储（替代原 Redis HASH/SET + EXPIRE）
// ============================================

// ttlHashEntry 模拟一个 Redis HASH：字段表 + key 级 TTL（惰性过期）。
type ttlHashEntry struct {
	fields    map[string]string
	expiresAt time.Time // 零值表示不过期
}

// ttlHashStore 是进程内 HASH 存储。
// 所有复合操作在全局互斥锁下完成，单进程内与原 Redis 单命令/Lua 原子语义等价。
type ttlHashStore struct {
	mu      sync.Mutex
	entries map[string]*ttlHashEntry
}

func newTTLHashStore() *ttlHashStore {
	return &ttlHashStore{entries: make(map[string]*ttlHashEntry)}
}

// getLocked 返回未过期 entry；过期则惰性删除并返回 nil。调用方须持有锁。
func (s *ttlHashStore) getLocked(key string) *ttlHashEntry {
	e, ok := s.entries[key]
	if !ok {
		return nil
	}
	if !e.expiresAt.IsZero() && time.Now().After(e.expiresAt) {
		delete(s.entries, key)
		return nil
	}
	return e
}

// getAll 对应 HGETALL：返回字段表副本；key 不存在（含已过期）时 found=false。
func (s *ttlHashStore) getAll(key string) (map[string]string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.getLocked(key)
	if e == nil || len(e.fields) == 0 {
		return nil, false
	}
	out := make(map[string]string, len(e.fields))
	for k, v := range e.fields {
		out[k] = v
	}
	return out, true
}

// getField 对应 HGET。
func (s *ttlHashStore) getField(key, field string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.getLocked(key)
	if e == nil {
		return "", false
	}
	v, ok := e.fields[field]
	return v, ok
}

// setFields 对应 HSET + EXPIRE：合并写入字段（hash 不存在则创建），并刷新 TTL。
// ttl<=0 表示不过期。
func (s *ttlHashStore) setFields(key string, fields map[string]string, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.getLocked(key)
	if e == nil {
		e = &ttlHashEntry{fields: make(map[string]string, len(fields))}
		s.entries[key] = e
	}
	for k, v := range fields {
		e.fields[k] = v
	}
	if ttl > 0 {
		e.expiresAt = time.Now().Add(ttl)
	} else {
		e.expiresAt = time.Time{}
	}
}

// mutate 在锁内对未过期 entry 执行 fn；entry 不存在时 fn 不执行。
// fn 返回 true 表示已修改：此时若 ttl>0 则刷新 TTL（对应 Lua 末尾的 EXPIRE）。
// 返回值为“entry 存在且 fn 已应用”，等价于原 Lua 脚本的 return 1。
func (s *ttlHashStore) mutate(key string, ttl time.Duration, fn func(fields map[string]string) bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.getLocked(key)
	if e == nil {
		return false
	}
	if !fn(e.fields) {
		return false
	}
	if ttl > 0 {
		e.expiresAt = time.Now().Add(ttl)
	}
	return true
}

// delete 对应 DEL。
func (s *ttlHashStore) delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.entries, key)
}

// ttlSetEntry 模拟一个 Redis SET：成员表 + key 级 TTL（惰性过期）。
type ttlSetEntry struct {
	members   map[string]struct{}
	expiresAt time.Time
}

// ttlSetStore 是进程内 SET 存储（当前仅用于 user×platform quota 脏集合）。
type ttlSetStore struct {
	mu   sync.Mutex
	sets map[string]*ttlSetEntry
}

func newTTLSetStore() *ttlSetStore {
	return &ttlSetStore{sets: make(map[string]*ttlSetEntry)}
}

// getLocked 返回未过期 set；过期则惰性删除并返回 nil。调用方须持有锁。
func (s *ttlSetStore) getLocked(key string) *ttlSetEntry {
	e, ok := s.sets[key]
	if !ok {
		return nil
	}
	if !e.expiresAt.IsZero() && time.Now().After(e.expiresAt) {
		delete(s.sets, key)
		return nil
	}
	return e
}

// add 对应 SADD + EXPIRE（每次写入刷新兜底 TTL）。
func (s *ttlSetStore) add(key string, ttl time.Duration, members ...string) {
	if len(members) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.getLocked(key)
	if e == nil {
		e = &ttlSetEntry{members: make(map[string]struct{}, len(members))}
		s.sets[key] = e
	}
	for _, m := range members {
		e.members[m] = struct{}{}
	}
	if ttl > 0 {
		e.expiresAt = time.Now().Add(ttl)
	}
}

// popN 对应 SPOP n：随机弹出最多 n 个成员（Go map 遍历顺序即随机）。
func (s *ttlSetStore) popN(key string, n int) []string {
	if n <= 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.getLocked(key)
	if e == nil {
		return nil
	}
	out := make([]string, 0, n)
	for m := range e.members {
		if len(out) >= n {
			break
		}
		out = append(out, m)
		delete(e.members, m)
	}
	if len(e.members) == 0 {
		delete(s.sets, key)
	}
	return out
}

// ============================================
// billingCache
// ============================================

// billingBalanceLockStripes 扣费 per-key 互斥锁的分条数（有界，避免锁对象无限增长）。
const billingBalanceLockStripes = 64

type billingCache struct {
	store *memoryStore

	// 订阅/APIKey 限流/user×platform quota 的 HASH 数据
	hashes *ttlHashStore
	// user×platform quota 脏集合
	dirtySets *ttlSetStore

	// 扣费原子性：按 key 分条互斥（对应原 deductBalanceScript 的 Lua 原子语义）
	balanceLocks [billingBalanceLockStripes]sync.Mutex

	// 订阅缓存失效广播：单进程退化为进程内订阅者列表
	subMu       sync.RWMutex
	subHandlers map[int64]func(string)
	nextSubID   int64
}

func NewBillingCache(store *memoryStore) service.BillingCache {
	return &billingCache{
		store:       store,
		hashes:      newTTLHashStore(),
		dirtySets:   newTTLSetStore(),
		subHandlers: make(map[int64]func(string)),
	}
}

// lockBalanceKey 按 key 分条加锁，返回解锁函数。
func (c *billingCache) lockBalanceKey(key string) func() {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	m := &c.balanceLocks[int(h.Sum32())%billingBalanceLockStripes]
	m.Lock()
	return m.Unlock
}

func (c *billingCache) GetUserBalance(ctx context.Context, userID int64) (float64, error) {
	key := billingBalanceKey(userID)
	val, found := c.store.Get(key)
	if !found {
		return 0, errBillingCacheMiss
	}
	return strconv.ParseFloat(val, 64)
}

func (c *billingCache) SetUserBalance(ctx context.Context, userID int64, balance float64) error {
	key := billingBalanceKey(userID)
	c.store.Set(key, strconv.FormatFloat(balance, 'f', -1, 64), jitteredTTL())
	return nil
}

func (c *billingCache) DeductUserBalance(ctx context.Context, userID int64, amount float64) error {
	key := billingBalanceKey(userID)
	unlock := c.lockBalanceKey(key)
	defer unlock()

	val, found := c.store.Get(key)
	if !found {
		// 对应原 Lua 脚本 return 0：key 不存在时静默跳过
		return nil
	}
	current, err := strconv.ParseFloat(val, 64)
	if err != nil {
		log.Printf("Warning: deduct balance cache failed for user %d: %v", userID, err)
		return err
	}
	c.store.Set(key, strconv.FormatFloat(current-amount, 'f', -1, 64), jitteredTTL())
	return nil
}

func (c *billingCache) InvalidateUserBalance(ctx context.Context, userID int64) error {
	c.store.Delete(billingBalanceKey(userID))
	return nil
}

func (c *billingCache) GetSubscriptionCache(ctx context.Context, userID, groupID int64) (*service.SubscriptionCacheData, error) {
	key := billingSubKey(userID, groupID)
	result, found := c.hashes.getAll(key)
	if !found {
		return nil, errBillingCacheMiss
	}
	return c.parseSubscriptionCache(result)
}

func (c *billingCache) parseSubscriptionCache(data map[string]string) (*service.SubscriptionCacheData, error) {
	result := &service.SubscriptionCacheData{}

	result.Status = data[subFieldStatus]
	if result.Status == "" {
		return nil, errors.New("invalid cache: missing status")
	}

	if expiresStr, ok := data[subFieldExpiresAt]; ok {
		expiresAt, err := strconv.ParseInt(expiresStr, 10, 64)
		if err == nil {
			result.ExpiresAt = time.Unix(expiresAt, 0)
		}
	}

	if dailyStr, ok := data[subFieldDailyUsage]; ok {
		result.DailyUsage, _ = strconv.ParseFloat(dailyStr, 64)
	}

	if weeklyStr, ok := data[subFieldWeeklyUsage]; ok {
		result.WeeklyUsage, _ = strconv.ParseFloat(weeklyStr, 64)
	}

	if monthlyStr, ok := data[subFieldMonthlyUsage]; ok {
		result.MonthlyUsage, _ = strconv.ParseFloat(monthlyStr, 64)
	}

	if versionStr, ok := data[subFieldVersion]; ok {
		result.Version, _ = strconv.ParseInt(versionStr, 10, 64)
	}

	return result, nil
}

func (c *billingCache) SetSubscriptionCache(ctx context.Context, userID, groupID int64, data *service.SubscriptionCacheData) error {
	if data == nil {
		return nil
	}

	key := billingSubKey(userID, groupID)

	fields := map[string]string{
		subFieldStatus:       data.Status,
		subFieldExpiresAt:    strconv.FormatInt(data.ExpiresAt.Unix(), 10),
		subFieldDailyUsage:   strconv.FormatFloat(data.DailyUsage, 'f', -1, 64),
		subFieldWeeklyUsage:  strconv.FormatFloat(data.WeeklyUsage, 'f', -1, 64),
		subFieldMonthlyUsage: strconv.FormatFloat(data.MonthlyUsage, 'f', -1, 64),
		subFieldVersion:      strconv.FormatInt(data.Version, 10),
	}

	c.hashes.setFields(key, fields, jitteredTTL())
	return nil
}

func (c *billingCache) UpdateSubscriptionUsage(ctx context.Context, userID, groupID int64, cost float64) error {
	key := billingSubKey(userID, groupID)
	// 对应原 updateSubUsageScript：key 不存在时静默跳过；存在则三个维度用量同时累加并刷新 TTL。
	c.hashes.mutate(key, jitteredTTL(), func(fields map[string]string) bool {
		for _, field := range []string{subFieldDailyUsage, subFieldWeeklyUsage, subFieldMonthlyUsage} {
			cur, _ := strconv.ParseFloat(fields[field], 64)
			fields[field] = strconv.FormatFloat(cur+cost, 'f', -1, 64)
		}
		return true
	})
	return nil
}

func (c *billingCache) InvalidateSubscriptionCache(ctx context.Context, userID, groupID int64) error {
	c.hashes.delete(billingSubKey(userID, groupID))
	return nil
}

// PublishSubscriptionCacheInvalidation 单进程退化为进程内广播：
// 异步调用所有已注册 handler（保持原 Redis pub/sub fire-and-forget 语义）。
func (c *billingCache) PublishSubscriptionCacheInvalidation(ctx context.Context, cacheKey string) error {
	c.subMu.RLock()
	handlers := make([]func(string), 0, len(c.subHandlers))
	for _, h := range c.subHandlers {
		handlers = append(handlers, h)
	}
	c.subMu.RUnlock()
	for _, h := range handlers {
		handler := h
		go handler(cacheKey)
	}
	return nil
}

// SubscribeSubscriptionCacheInvalidation 注册进程内失效通知 handler；
// ctx 取消后自动注销（对应原 pubsub 连接随 ctx 关闭）。
func (c *billingCache) SubscribeSubscriptionCacheInvalidation(ctx context.Context, handler func(cacheKey string)) error {
	c.subMu.Lock()
	c.nextSubID++
	id := c.nextSubID
	c.subHandlers[id] = handler
	c.subMu.Unlock()

	go func() {
		<-ctx.Done()
		c.subMu.Lock()
		delete(c.subHandlers, id)
		c.subMu.Unlock()
	}()

	return nil
}

func (c *billingCache) GetAPIKeyRateLimit(ctx context.Context, keyID int64) (*service.APIKeyRateLimitCacheData, error) {
	key := billingRateLimitKey(keyID)
	result, found := c.hashes.getAll(key)
	if !found {
		return nil, errBillingCacheMiss
	}
	data := &service.APIKeyRateLimitCacheData{}
	if v, ok := result[rateLimitFieldUsage5h]; ok {
		data.Usage5h, _ = strconv.ParseFloat(v, 64)
	}
	if v, ok := result[rateLimitFieldUsage1d]; ok {
		data.Usage1d, _ = strconv.ParseFloat(v, 64)
	}
	if v, ok := result[rateLimitFieldUsage7d]; ok {
		data.Usage7d, _ = strconv.ParseFloat(v, 64)
	}
	if v, ok := result[rateLimitFieldWindow5h]; ok {
		data.Window5h, _ = strconv.ParseInt(v, 10, 64)
	}
	if v, ok := result[rateLimitFieldWindow1d]; ok {
		data.Window1d, _ = strconv.ParseInt(v, 10, 64)
	}
	if v, ok := result[rateLimitFieldWindow7d]; ok {
		data.Window7d, _ = strconv.ParseInt(v, 10, 64)
	}
	return data, nil
}

func (c *billingCache) SetAPIKeyRateLimit(ctx context.Context, keyID int64, data *service.APIKeyRateLimitCacheData) error {
	if data == nil {
		return nil
	}
	key := billingRateLimitKey(keyID)
	fields := map[string]string{
		rateLimitFieldUsage5h:  strconv.FormatFloat(data.Usage5h, 'f', -1, 64),
		rateLimitFieldUsage1d:  strconv.FormatFloat(data.Usage1d, 'f', -1, 64),
		rateLimitFieldUsage7d:  strconv.FormatFloat(data.Usage7d, 'f', -1, 64),
		rateLimitFieldWindow5h: strconv.FormatInt(data.Window5h, 10),
		rateLimitFieldWindow1d: strconv.FormatInt(data.Window1d, 10),
		rateLimitFieldWindow7d: strconv.FormatInt(data.Window7d, 10),
	}
	c.hashes.setFields(key, fields, rateLimitCacheTTL)
	return nil
}

func (c *billingCache) UpdateAPIKeyRateLimitUsage(ctx context.Context, keyID int64, cost float64) error {
	key := billingRateLimitKey(keyID)
	now := time.Now().Unix()
	// 对应原 updateRateLimitUsageScript：key 不存在时静默跳过；
	// 窗口已过期（或从未开始）时该维度用量重置为 cost 并重开窗口，否则累加。
	c.hashes.mutate(key, rateLimitCacheTTL, func(fields map[string]string) bool {
		updateWindow := func(usageField, windowField string, windowDuration time.Duration) {
			w, _ := strconv.ParseInt(fields[windowField], 10, 64)
			if w == 0 || now-w >= int64(windowDuration.Seconds()) {
				fields[usageField] = strconv.FormatFloat(cost, 'f', -1, 64)
				fields[windowField] = strconv.FormatInt(now, 10)
			} else {
				cur, _ := strconv.ParseFloat(fields[usageField], 64)
				fields[usageField] = strconv.FormatFloat(cur+cost, 'f', -1, 64)
			}
		}
		updateWindow(rateLimitFieldUsage5h, rateLimitFieldWindow5h, rateLimitWindow5h)
		updateWindow(rateLimitFieldUsage1d, rateLimitFieldWindow1d, rateLimitWindow1d)
		updateWindow(rateLimitFieldUsage7d, rateLimitFieldWindow7d, rateLimitWindow7d)
		return true
	})
	return nil
}

func (c *billingCache) InvalidateAPIKeyRateLimit(ctx context.Context, keyID int64) error {
	c.hashes.delete(billingRateLimitKey(keyID))
	return nil
}

// ============================================
// user × platform quota 缓存
// ============================================

// userPlatformQuotaCacheKey 构造缓存 key
func userPlatformQuotaCacheKey(userID int64, platform string) string {
	return fmt.Sprintf("billing:user_platform_quota:%d:%s", userID, platform)
}

// parseUserPlatformQuotaHash 将 HASH 字段表反序列化为
// *service.UserPlatformQuotaCacheEntry。空表（key 不存在）返回 nil。
// GetUserPlatformQuotaCache 和 BatchGetUserPlatformQuotaCache 共用此函数，确保解析逻辑一致。
func parseUserPlatformQuotaHash(m map[string]string) *service.UserPlatformQuotaCacheEntry {
	if len(m) == 0 {
		return nil
	}
	parseFloat := func(s string) float64 {
		if s == "" {
			return 0
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			log.Printf("billing_cache: corrupt quota usage field %q (using 0): %v", s, err)
			return 0
		}
		return f
	}
	parseFloatPtr := func(s string) *float64 {
		if s == "" {
			return nil
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil
		}
		return &f
	}
	parseTimePtr := func(s string) *time.Time {
		if s == "" {
			return nil
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil
		}
		t := time.Unix(n, 0).UTC()
		return &t
	}
	parseInt64 := func(s string) int64 {
		n, _ := strconv.ParseInt(s, 10, 64)
		return n
	}
	return &service.UserPlatformQuotaCacheEntry{
		DailyUsageUSD:      parseFloat(m["daily_usage"]),
		WeeklyUsageUSD:     parseFloat(m["weekly_usage"]),
		MonthlyUsageUSD:    parseFloat(m["monthly_usage"]),
		Version:            parseInt64(m["version"]),
		SchemaVersion:      parseInt64(m["schema_version"]),
		DailyLimitUSD:      parseFloatPtr(m["daily_limit"]),
		WeeklyLimitUSD:     parseFloatPtr(m["weekly_limit"]),
		MonthlyLimitUSD:    parseFloatPtr(m["monthly_limit"]),
		DailyWindowStart:   parseTimePtr(m["daily_window_start"]),
		WeeklyWindowStart:  parseTimePtr(m["weekly_window_start"]),
		MonthlyWindowStart: parseTimePtr(m["monthly_window_start"]),
	}
}

func (c *billingCache) GetUserPlatformQuotaCache(ctx context.Context, userID int64, platform string) (*service.UserPlatformQuotaCacheEntry, bool, error) {
	key := userPlatformQuotaCacheKey(userID, platform)
	m, found := c.hashes.getAll(key)
	entry := parseUserPlatformQuotaHash(m)
	if !found || entry == nil {
		// 空表 → key 不存在 → MISS
		return nil, false, nil
	}
	return entry, true, nil
}

func (c *billingCache) SetUserPlatformQuotaCache(ctx context.Context, userID int64, platform string, entry *service.UserPlatformQuotaCacheEntry, ttl time.Duration) error {
	if entry == nil {
		return nil
	}
	key := userPlatformQuotaCacheKey(userID, platform)

	// 浮点可空字段：nil → 空字符串（读取时 parseFloatPtr 返回 nil，表示无限额）
	fmtFloatPtr := func(p *float64) string {
		if p == nil {
			return ""
		}
		return strconv.FormatFloat(*p, 'f', -1, 64)
	}
	// time.Time 可空字段：nil → 空字符串；有值 → unix 秒
	fmtTimePtr := func(p *time.Time) string {
		if p == nil {
			return ""
		}
		return strconv.FormatInt(p.Unix(), 10)
	}

	c.hashes.setFields(key, map[string]string{
		"daily_usage":          strconv.FormatFloat(entry.DailyUsageUSD, 'f', -1, 64),
		"weekly_usage":         strconv.FormatFloat(entry.WeeklyUsageUSD, 'f', -1, 64),
		"monthly_usage":        strconv.FormatFloat(entry.MonthlyUsageUSD, 'f', -1, 64),
		"version":              strconv.FormatInt(entry.Version, 10),
		"schema_version":       strconv.FormatInt(entry.SchemaVersion, 10),
		"daily_limit":          fmtFloatPtr(entry.DailyLimitUSD),
		"weekly_limit":         fmtFloatPtr(entry.WeeklyLimitUSD),
		"monthly_limit":        fmtFloatPtr(entry.MonthlyLimitUSD),
		"daily_window_start":   fmtTimePtr(entry.DailyWindowStart),
		"weekly_window_start":  fmtTimePtr(entry.WeeklyWindowStart),
		"monthly_window_start": fmtTimePtr(entry.MonthlyWindowStart),
	}, ttl)
	return nil
}

func (c *billingCache) DeleteUserPlatformQuotaCache(ctx context.Context, userID int64, platform string) error {
	c.hashes.delete(userPlatformQuotaCacheKey(userID, platform))
	return nil
}

// userPlatformQuotaDirtySetKey 返回脏集（dirty set）的 key。
// 使用与 userPlatformQuotaCacheKey 相同的前缀 "billing:"。
func userPlatformQuotaDirtySetKey() string { return "billing:" + "upq:dirty" }

// userPlatformQuotaDirtyTTLSeconds 脏集兜底 TTL（秒）：初始写入与 Readd 共用，
// 确保 flusher 长期停摆时脏集最终过期；正常运行因持续写入不断续期。
const userPlatformQuotaDirtyTTLSeconds = 86400

// userPlatformQuotaDirtyMember 构造脏集成员字符串 "userID:platform"。
func userPlatformQuotaDirtyMember(userID int64, platform string) string {
	return strconv.FormatInt(userID, 10) + ":" + platform
}

func (c *billingCache) IncrUserPlatformQuotaUsageCache(ctx context.Context, userID int64, platform string, cost float64, ttl time.Duration, markDirty bool) error {
	key := userPlatformQuotaCacheKey(userID, platform)
	// 对应原 updateUserPlatformQuotaUsageScript：EXISTS + schema_version 双重守卫。
	// 旧版 entry（schema_version 不匹配，包括缺字段的 0 值）不参与累加，由上层走 DB fallback 后
	// SetCache 重建为新版 entry —— 若此处仍累加，上层覆盖时会丢失这部分增量，导致缓存 usage 比真实偏小。
	// key 不存在同样跳过（由下次 SetCache 重建）。
	applied := c.hashes.mutate(key, ttl, func(fields map[string]string) bool {
		ver, err := strconv.ParseInt(fields["schema_version"], 10, 64)
		if err != nil || ver != service.UserPlatformQuotaCacheSchemaV1 {
			return false
		}
		for _, field := range []string{"daily_usage", "weekly_usage", "monthly_usage"} {
			cur, _ := strconv.ParseFloat(fields[field], 64)
			fields[field] = strconv.FormatFloat(cur+cost, 'f', -1, 64)
		}
		version, _ := strconv.ParseInt(fields["version"], 10, 64)
		fields["version"] = strconv.FormatInt(version+1, 10)
		return true
	})
	if applied && markDirty {
		c.dirtySets.add(userPlatformQuotaDirtySetKey(), userPlatformQuotaDirtyTTLSeconds*time.Second, userPlatformQuotaDirtyMember(userID, platform))
	}
	return nil
}

// parseUserPlatformQuotaDirtyMember 将脏集成员字符串 "userID:platform" 解析为
// service.UserPlatformQuotaKey。解析失败返回 ok=false。
func parseUserPlatformQuotaDirtyMember(m string) (service.UserPlatformQuotaKey, bool) {
	parts := strings.SplitN(m, ":", 2)
	if len(parts) != 2 {
		return service.UserPlatformQuotaKey{}, false
	}
	uid, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return service.UserPlatformQuotaKey{}, false
	}
	return service.UserPlatformQuotaKey{UserID: uid, Platform: parts[1]}, true
}

// PopDirtyUserPlatformQuotaKeys 从脏集随机弹出最多 n 个 key。
// 脏集为空时返回 (nil, nil)。
func (c *billingCache) PopDirtyUserPlatformQuotaKeys(ctx context.Context, n int) ([]service.UserPlatformQuotaKey, error) {
	members := c.dirtySets.popN(userPlatformQuotaDirtySetKey(), n)
	if len(members) == 0 {
		return nil, nil
	}
	keys := make([]service.UserPlatformQuotaKey, 0, len(members))
	for _, m := range members {
		k, ok := parseUserPlatformQuotaDirtyMember(m)
		if !ok {
			log.Printf("billing_cache: skipping invalid dirty member %q", m)
			continue
		}
		keys = append(keys, k)
	}
	return keys, nil
}

// ReaddDirtyUserPlatformQuotaKeys 将 keys 重新加入脏集（flush 失败时回填）。
// 同时刷新脏集兜底 TTL。空切片时直接返回 nil。
func (c *billingCache) ReaddDirtyUserPlatformQuotaKeys(ctx context.Context, keys []service.UserPlatformQuotaKey) error {
	if len(keys) == 0 {
		return nil
	}
	members := make([]string, len(keys))
	for i, k := range keys {
		members[i] = userPlatformQuotaDirtyMember(k.UserID, k.Platform)
	}
	c.dirtySets.add(userPlatformQuotaDirtySetKey(), userPlatformQuotaDirtyTTLSeconds*time.Second, members...)
	return nil
}

// BatchGetUserPlatformQuotaCache 批量获取多个 user×platform 的 quota cache。
// 返回切片与 keys 顺序、长度对齐；MISS 或解析失败位置返回 nil。
func (c *billingCache) BatchGetUserPlatformQuotaCache(ctx context.Context, keys []service.UserPlatformQuotaKey) ([]*service.UserPlatformQuotaCacheEntry, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	results := make([]*service.UserPlatformQuotaCacheEntry, len(keys))
	for i, k := range keys {
		m, _ := c.hashes.getAll(userPlatformQuotaCacheKey(k.UserID, k.Platform))
		results[i] = parseUserPlatformQuotaHash(m)
	}
	return results, nil
}
