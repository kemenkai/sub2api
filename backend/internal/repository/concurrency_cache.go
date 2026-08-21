package repository

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// 并发控制缓存常量定义
//
// 单进程化说明（SQLite-only 本地单机部署）：
// 原实现使用 Redis 有序集合（ZSET，member=requestID，score=获取时间戳）+ Lua 脚本
// 保证多实例间的原子性与时钟一致。单进程下：
//  1. 有序集合用 map[member]Unix秒 模拟，按时间戳惰性裁剪过期成员（ZREMRANGEBYSCORE）
//  2. 所有复合操作在单把互斥锁下完成，与原 Lua 原子语义等价
//  3. 时间源从 Redis TIME 变为本地 time.Now()（多实例时钟漂移问题不存在）
//  4. 活跃索引（active index）是为避免 Redis SCAN 的性能优化，进程内遍历 map 代价
//     可忽略，因此整体移除；清理任务直接遍历全部槽位
//  5. CleanupStaleProcessSlots 的跨进程前缀语义退化为“清除非当前前缀的槽位 +
//     清空全部等待计数”，进程重启后内存本为空，等价于启动时清空
const (
	// 并发槽位键前缀（历史命名，现仅作为内部 map 的分区标识）
	accountSlotKeyPrefix = "concurrency:account:"
	userSlotKeyPrefix    = "concurrency:user:"
	apiKeySlotKeyPrefix  = "concurrency:api_key:"

	liveAccountSlotKeyPrefix = "concurrency:live:account:"
	liveUserSlotKeyPrefix    = "concurrency:live:user:"
	liveAPIKeySlotKeyPrefix  = "concurrency:live:api_key:"

	// API-key-scoped client WebSocket ingress leases use a shorter TTL than
	// ordinary request slots, because idle ingress sessions do not hold a turn slot.
	openAIWSIngressLeaseKeyPrefix  = "concurrency:openai_ws_ingress:api_key:"
	openAIWSIngressLeaseTTLSeconds = 60
	liveLeaseTTLSeconds            = 60

	// 等待队列计数器前缀
	waitQueueKeyPrefix   = "concurrency:wait:"
	accountWaitKeyPrefix = "wait:account:"

	// 默认槽位过期时间（分钟），可通过配置覆盖
	defaultSlotTTLMinutes = 15
)

// waitCounter 模拟原 Redis 等待队列计数器（INCR + EXPIRE 每次入队刷新 TTL）。
type waitCounter struct {
	count     int64
	expiresAt time.Time
}

func (w *waitCounter) expired(now time.Time) bool {
	return !w.expiresAt.IsZero() && now.After(w.expiresAt)
}

type concurrencyCache struct {
	mu                  sync.RWMutex
	slotTTLSeconds      int // 槽位过期时间（秒）
	waitQueueTTLSeconds int // 等待队列过期时间（秒）

	// slots 模拟 ZSET：slotKey → member(requestID/leaseID) → 获取时间（Unix 秒）
	slots map[string]map[string]int64
	// waits 模拟等待队列计数器：waitKey → 计数 + TTL
	waits map[string]*waitCounter

	// nowFn 时间源（Unix 秒），默认 time.Now；测试可注入以模拟时间流逝。
	nowFn func() int64
}

// NewConcurrencyCache 创建并发控制缓存
// slotTTLMinutes: 槽位过期时间（分钟），0 或负数使用默认值 15 分钟
// waitQueueTTLSeconds: 等待队列过期时间（秒），0 或负数使用 slot TTL
//
// store 参数仅用于保持与其他缓存一致的构造函数形态；
// 并发槽位需要 map[member]time 结构，由本结构自行持有。
func NewConcurrencyCache(_ *memoryStore, slotTTLMinutes int, waitQueueTTLSeconds int) service.ConcurrencyCache {
	if slotTTLMinutes <= 0 {
		slotTTLMinutes = defaultSlotTTLMinutes
	}
	if waitQueueTTLSeconds <= 0 {
		waitQueueTTLSeconds = slotTTLMinutes * 60
	}
	return &concurrencyCache{
		slotTTLSeconds:      slotTTLMinutes * 60,
		waitQueueTTLSeconds: waitQueueTTLSeconds,
		slots:               make(map[string]map[string]int64),
		waits:               make(map[string]*waitCounter),
		nowFn:               func() int64 { return time.Now().Unix() },
	}
}

// Helper functions for key generation（沿用原 Redis key 格式作为内部 map 的分区标识，
// 保证账号/用户/APIKey 等不同维度的槽位互不冲突）
func accountSlotKey(accountID int64) string {
	return accountSlotKeyPrefix + strconv.FormatInt(accountID, 10)
}

func userSlotKey(userID int64) string {
	return userSlotKeyPrefix + strconv.FormatInt(userID, 10)
}

func apiKeySlotKey(apiKeyID int64) string {
	return apiKeySlotKeyPrefix + strconv.FormatInt(apiKeyID, 10)
}

func liveAccountSlotKey(accountID int64) string {
	return liveAccountSlotKeyPrefix + strconv.FormatInt(accountID, 10)
}

func liveUserSlotKey(userID int64) string {
	return liveUserSlotKeyPrefix + strconv.FormatInt(userID, 10)
}

func liveAPIKeySlotKey(apiKeyID int64) string {
	return liveAPIKeySlotKeyPrefix + strconv.FormatInt(apiKeyID, 10)
}

func openAIWSIngressLeaseKey(apiKeyID int64) string {
	return openAIWSIngressLeaseKeyPrefix + strconv.FormatInt(apiKeyID, 10)
}

func waitQueueKey(userID int64) string {
	return waitQueueKeyPrefix + strconv.FormatInt(userID, 10)
}

func accountWaitKey(accountID int64) string {
	return accountWaitKeyPrefix + strconv.FormatInt(accountID, 10)
}

// now 返回当前时间（Unix 秒），对应原 Lua 内的 Redis TIME。
func (c *concurrencyCache) now() int64 {
	if c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now().Unix()
}

// pruneSlotLocked 对应 ZREMRANGEBYSCORE key -inf expireBefore（含端点）；
// 空集合随即删除（对应原 key 级 EXPIRE/DEL 的回收效果）。调用方须持有写锁。
func (c *concurrencyCache) pruneSlotLocked(key string, expireBefore int64) {
	members, ok := c.slots[key]
	if !ok {
		return
	}
	for member, ts := range members {
		if ts <= expireBefore {
			delete(members, member)
		}
	}
	if len(members) == 0 {
		delete(c.slots, key)
	}
}

// slotCountLocked 裁剪过期成员后返回集合大小。调用方须持有锁。
func (c *concurrencyCache) slotCountLocked(key string, expireBefore int64) int {
	c.pruneSlotLocked(key, expireBefore)
	return len(c.slots[key])
}

// addSlotLocked 写入/刷新成员时间戳。调用方须持有写锁。
func (c *concurrencyCache) addSlotLocked(key, member string, now int64) {
	members, ok := c.slots[key]
	if !ok {
		members = make(map[string]int64)
		c.slots[key] = members
	}
	members[member] = now
}

// removeSlotLocked 对应 ZREM；空集合随即删除。调用方须持有写锁。
func (c *concurrencyCache) removeSlotLocked(key, member string) {
	members, ok := c.slots[key]
	if !ok {
		return
	}
	delete(members, member)
	if len(members) == 0 {
		delete(c.slots, key)
	}
}

// acquireSlotLocked 对应原 acquireScript：
// 先按 TTL 裁剪普通槽位与 live 槽位；requestID 已存在则刷新时间戳直接成功（重试幂等）；
// 否则普通+live 合计未达上限时占槽。调用方须持有写锁。
func (c *concurrencyCache) acquireSlotLocked(key, liveKey string, maxConcurrency int, requestID string, now int64) bool {
	c.pruneSlotLocked(key, now-int64(c.slotTTLSeconds))
	c.pruneSlotLocked(liveKey, now-liveLeaseTTLSeconds)

	if members, ok := c.slots[key]; ok {
		if _, exists := members[requestID]; exists {
			members[requestID] = now
			return true
		}
	}

	count := len(c.slots[key]) + len(c.slots[liveKey])
	if count < maxConcurrency {
		c.addSlotLocked(key, requestID, now)
		return true
	}
	return false
}

// getCountLocked 对应原 getCountScript：裁剪后返回普通+live 合计。调用方须持有锁。
func (c *concurrencyCache) getCountLocked(key, liveKey string, now int64) int {
	regular := c.slotCountLocked(key, now-int64(c.slotTTLSeconds))
	live := c.slotCountLocked(liveKey, now-liveLeaseTTLSeconds)
	return regular + live
}

// waitCountLocked 读取等待计数；已过期的计数视为 0（惰性过期，对应原 key TTL）。
// 调用方须持有锁；不做删除以避免读路径加写锁。
func (c *concurrencyCache) waitCountLocked(key string) int64 {
	wc, ok := c.waits[key]
	if !ok || wc.expired(time.Now()) {
		return 0
	}
	return wc.count
}

// incrementWaitLocked 对应原 incrementWaitScript / incrementAccountWaitScript：
// 当前计数未达 maxWait 时 +1 并刷新 TTL，否则失败。调用方须持有写锁。
func (c *concurrencyCache) incrementWaitLocked(key string, maxWait int) bool {
	now := time.Now()
	wc, ok := c.waits[key]
	if ok && wc.expired(now) {
		delete(c.waits, key)
		wc, ok = nil, false
	}
	current := int64(0)
	if ok {
		current = wc.count
	}
	if current >= int64(maxWait) {
		return false
	}
	c.waits[key] = &waitCounter{
		count:     current + 1,
		expiresAt: now.Add(time.Duration(c.waitQueueTTLSeconds) * time.Second),
	}
	return true
}

// decrementWaitLocked 对应原 decrementWaitScript：计数大于 0 时 -1，不会产生负值。
// 调用方须持有写锁。
func (c *concurrencyCache) decrementWaitLocked(key string) {
	wc, ok := c.waits[key]
	if !ok || wc.expired(time.Now()) {
		return
	}
	if wc.count > 0 {
		wc.count--
	}
}

// Account slot operations

func (c *concurrencyCache) AcquireAccountSlot(ctx context.Context, accountID int64, maxConcurrency int, requestID string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.acquireSlotLocked(accountSlotKey(accountID), liveAccountSlotKey(accountID), maxConcurrency, requestID, c.now()), nil
}

func (c *concurrencyCache) ReleaseAccountSlot(ctx context.Context, accountID int64, requestID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeSlotLocked(accountSlotKey(accountID), requestID)
	return nil
}

func (c *concurrencyCache) GetAccountConcurrency(ctx context.Context, accountID int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getCountLocked(accountSlotKey(accountID), liveAccountSlotKey(accountID), c.now()), nil
}

func (c *concurrencyCache) GetAccountConcurrencyBatch(ctx context.Context, accountIDs []int64) (map[int64]int, error) {
	if len(accountIDs) == 0 {
		return map[int64]int{}, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	result := make(map[int64]int, len(accountIDs))
	for _, accountID := range accountIDs {
		result[accountID] = c.getCountLocked(accountSlotKey(accountID), liveAccountSlotKey(accountID), now)
	}
	return result, nil
}

// User slot operations

func (c *concurrencyCache) AcquireUserSlot(ctx context.Context, userID int64, maxConcurrency int, requestID string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.acquireSlotLocked(userSlotKey(userID), liveUserSlotKey(userID), maxConcurrency, requestID, c.now()), nil
}

func (c *concurrencyCache) ReleaseUserSlot(ctx context.Context, userID int64, requestID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeSlotLocked(userSlotKey(userID), requestID)
	return nil
}

func (c *concurrencyCache) GetUserConcurrency(ctx context.Context, userID int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getCountLocked(userSlotKey(userID), liveUserSlotKey(userID), c.now()), nil
}

// API key slot operations（stats-only：Track 不做并发上限判断）

func (c *concurrencyCache) TrackAPIKeySlot(ctx context.Context, apiKeyID int64, requestID string) error {
	// 对应原 trackSlotScript：裁剪过期成员后写入/刷新 requestID。
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	key := apiKeySlotKey(apiKeyID)
	c.pruneSlotLocked(key, now-int64(c.slotTTLSeconds))
	c.addSlotLocked(key, requestID, now)
	return nil
}

func (c *concurrencyCache) ReleaseAPIKeySlot(ctx context.Context, apiKeyID int64, requestID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeSlotLocked(apiKeySlotKey(apiKeyID), requestID)
	return nil
}

// OpenAI WebSocket ingress lease operations

func (c *concurrencyCache) AcquireOpenAIWSIngressLease(ctx context.Context, apiKeyID int64, maxConnections int, leaseID string) (bool, error) {
	if c == nil || apiKeyID <= 0 || maxConnections <= 0 || leaseID == "" {
		return false, nil
	}
	// 对应原 acquireOpenAIWSIngressLeaseScript：
	// 先收割过期租约；leaseID 已存在则刷新直接成功；否则未达上限时占租。
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	key := openAIWSIngressLeaseKey(apiKeyID)
	c.pruneSlotLocked(key, now-openAIWSIngressLeaseTTLSeconds)
	if members, ok := c.slots[key]; ok {
		if _, exists := members[leaseID]; exists {
			members[leaseID] = now
			return true, nil
		}
	}
	if len(c.slots[key]) < maxConnections {
		c.addSlotLocked(key, leaseID, now)
		return true, nil
	}
	return false, nil
}

func (c *concurrencyCache) RefreshOpenAIWSIngressLease(ctx context.Context, apiKeyID int64, leaseID string) (bool, error) {
	if c == nil || apiKeyID <= 0 || leaseID == "" {
		return false, nil
	}
	// 对应原 refreshOpenAIWSIngressLeaseScript：不重建已丢失的租约成员——
	// 丢失租约的调用方必须终止本地 WebSocket，而不是静默超限继续。
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	key := openAIWSIngressLeaseKey(apiKeyID)
	c.pruneSlotLocked(key, now-openAIWSIngressLeaseTTLSeconds)
	members, ok := c.slots[key]
	if !ok {
		return false, nil
	}
	if _, exists := members[leaseID]; !exists {
		return false, nil
	}
	members[leaseID] = now
	return true, nil
}

func (c *concurrencyCache) ReleaseOpenAIWSIngressLease(ctx context.Context, apiKeyID int64, leaseID string) error {
	if c == nil || apiKeyID <= 0 || leaseID == "" {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeSlotLocked(openAIWSIngressLeaseKey(apiKeyID), leaseID)
	return nil
}

// Live lease operations

func (c *concurrencyCache) AcquireLiveLease(
	ctx context.Context,
	accountID int64,
	accountMax int,
	userID int64,
	userMax int,
	apiKeyID int64,
	leaseID string,
	replacingRegularSlots bool,
) (bool, error) {
	if c == nil || accountID <= 0 || userID <= 0 || apiKeyID <= 0 || leaseID == "" {
		return false, nil
	}
	// 对应原 acquireLiveLeaseScript：
	// 裁剪三个 live 集合；leaseID 已存在则幂等成功（不刷新，刷新走 RefreshLiveLease）；
	// 账号/用户任一维度超限则失败；replacingRegularSlots 时允许各维度 +1 的置换余量。
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	accountRegular := accountSlotKey(accountID)
	accountLive := liveAccountSlotKey(accountID)
	userRegular := userSlotKey(userID)
	userLive := liveUserSlotKey(userID)
	apiLive := liveAPIKeySlotKey(apiKeyID)

	c.pruneSlotLocked(accountLive, now-liveLeaseTTLSeconds)
	c.pruneSlotLocked(userLive, now-liveLeaseTTLSeconds)
	c.pruneSlotLocked(apiLive, now-liveLeaseTTLSeconds)
	if _, exists := c.slots[accountLive][leaseID]; exists {
		return true, nil
	}
	// 原脚本不裁剪普通槽位（依赖 key 级 TTL 自然过期）；内存实现按 member 时间戳
	// 惰性裁剪，与所有读路径的计数口径一致。
	accountCount := c.slotCountLocked(accountRegular, now-int64(c.slotTTLSeconds)) + len(c.slots[accountLive])
	userCount := c.slotCountLocked(userRegular, now-int64(c.slotTTLSeconds)) + len(c.slots[userLive])
	allowance := 0
	if replacingRegularSlots {
		allowance = 1
	}
	if accountMax > 0 && accountCount >= accountMax+allowance {
		return false, nil
	}
	if userMax > 0 && userCount >= userMax+allowance {
		return false, nil
	}
	c.addSlotLocked(accountLive, leaseID, now)
	c.addSlotLocked(userLive, leaseID, now)
	c.addSlotLocked(apiLive, leaseID, now)
	return true, nil
}

func (c *concurrencyCache) RefreshLiveLease(ctx context.Context, accountID, userID, apiKeyID int64, leaseID string) (bool, error) {
	if c == nil || leaseID == "" {
		return false, nil
	}
	// 对应原 refreshLiveLeaseScript：三个 live 集合都必须持有该 leaseID，
	// 任一缺失则整体刷新失败（不重建）。
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	keys := []string{
		liveAccountSlotKey(accountID),
		liveUserSlotKey(userID),
		liveAPIKeySlotKey(apiKeyID),
	}
	for _, key := range keys {
		c.pruneSlotLocked(key, now-liveLeaseTTLSeconds)
		if _, exists := c.slots[key][leaseID]; !exists {
			return false, nil
		}
	}
	for _, key := range keys {
		c.slots[key][leaseID] = now
	}
	return true, nil
}

func (c *concurrencyCache) ReleaseLiveLease(ctx context.Context, accountID, userID, apiKeyID int64, leaseID string) error {
	if c == nil || leaseID == "" {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeSlotLocked(liveAccountSlotKey(accountID), leaseID)
	c.removeSlotLocked(liveUserSlotKey(userID), leaseID)
	c.removeSlotLocked(liveAPIKeySlotKey(apiKeyID), leaseID)
	return nil
}

func (c *concurrencyCache) GetAPIKeyConcurrencyBatch(ctx context.Context, apiKeyIDs []int64) (map[int64]int, error) {
	if len(apiKeyIDs) == 0 {
		return map[int64]int{}, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	result := make(map[int64]int, len(apiKeyIDs))
	for _, apiKeyID := range apiKeyIDs {
		result[apiKeyID] = c.getCountLocked(apiKeySlotKey(apiKeyID), liveAPIKeySlotKey(apiKeyID), now)
	}
	return result, nil
}

// Wait queue operations

func (c *concurrencyCache) IncrementWaitCount(ctx context.Context, userID int64, maxWait int) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.incrementWaitLocked(waitQueueKey(userID), maxWait), nil
}

func (c *concurrencyCache) DecrementWaitCount(ctx context.Context, userID int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.decrementWaitLocked(waitQueueKey(userID))
	return nil
}

// Account wait queue operations

func (c *concurrencyCache) IncrementAccountWaitCount(ctx context.Context, accountID int64, maxWait int) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.incrementWaitLocked(accountWaitKey(accountID), maxWait), nil
}

func (c *concurrencyCache) DecrementAccountWaitCount(ctx context.Context, accountID int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.decrementWaitLocked(accountWaitKey(accountID))
	return nil
}

func (c *concurrencyCache) GetAccountWaitingCount(ctx context.Context, accountID int64) (int, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return int(c.waitCountLocked(accountWaitKey(accountID))), nil
}

func (c *concurrencyCache) GetAccountsLoadBatch(ctx context.Context, accounts []service.AccountWithConcurrency) (map[int64]*service.AccountLoadInfo, error) {
	if len(accounts) == 0 {
		return map[int64]*service.AccountLoadInfo{}, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	loadMap := make(map[int64]*service.AccountLoadInfo, len(accounts))
	for _, acc := range accounts {
		currentConcurrency := c.getCountLocked(accountSlotKey(acc.ID), liveAccountSlotKey(acc.ID), now)
		waitingCount := int(c.waitCountLocked(accountWaitKey(acc.ID)))
		loadRate := 0
		if acc.MaxConcurrency > 0 {
			loadRate = (currentConcurrency + waitingCount) * 100 / acc.MaxConcurrency
		}
		loadMap[acc.ID] = &service.AccountLoadInfo{
			AccountID:          acc.ID,
			CurrentConcurrency: currentConcurrency,
			WaitingCount:       waitingCount,
			LoadRate:           loadRate,
		}
	}
	return loadMap, nil
}

func (c *concurrencyCache) GetUsersLoadBatch(ctx context.Context, users []service.UserWithConcurrency) (map[int64]*service.UserLoadInfo, error) {
	if len(users) == 0 {
		return map[int64]*service.UserLoadInfo{}, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	loadMap := make(map[int64]*service.UserLoadInfo, len(users))
	for _, u := range users {
		currentConcurrency := c.getCountLocked(userSlotKey(u.ID), liveUserSlotKey(u.ID), now)
		waitingCount := int(c.waitCountLocked(waitQueueKey(u.ID)))
		loadRate := 0
		if u.MaxConcurrency > 0 {
			loadRate = (currentConcurrency + waitingCount) * 100 / u.MaxConcurrency
		}
		loadMap[u.ID] = &service.UserLoadInfo{
			UserID:             u.ID,
			CurrentConcurrency: currentConcurrency,
			WaitingCount:       waitingCount,
			LoadRate:           loadRate,
		}
	}
	return loadMap, nil
}

func (c *concurrencyCache) CleanupExpiredAccountSlots(ctx context.Context, accountID int64) error {
	// 对应原 cleanupExpiredSlotsScript：裁剪过期成员，空集合删除。
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneSlotLocked(accountSlotKey(accountID), c.now()-int64(c.slotTTLSeconds))
	return nil
}

// CleanupExpiredAccountSlotKeys 清理账号与用户两类槽位中的过期成员。
// 原实现通过活跃索引定位候选以避免 Redis SCAN；进程内遍历 map 代价可忽略，
// 直接全量扫描所有普通槽位与等待计数（含未被任何路径触碰的残留），语义等价且更彻底。
func (c *concurrencyCache) CleanupExpiredAccountSlotKeys(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	nowTime := time.Now()
	for key := range c.slots {
		// live 槽位与 WS ingress 租约按各自更短的 TTL 裁剪
		expireBefore := now - int64(c.slotTTLSeconds)
		if isLiveSlotKey(key) {
			expireBefore = now - liveLeaseTTLSeconds
		} else if isWSIngressSlotKey(key) {
			expireBefore = now - openAIWSIngressLeaseTTLSeconds
		}
		c.pruneSlotLocked(key, expireBefore)
	}
	for key, wc := range c.waits {
		if wc.expired(nowTime) {
			delete(c.waits, key)
		}
	}
	return nil
}

func isLiveSlotKey(key string) bool {
	return strings.HasPrefix(key, liveAccountSlotKeyPrefix) ||
		strings.HasPrefix(key, liveUserSlotKeyPrefix) ||
		strings.HasPrefix(key, liveAPIKeySlotKeyPrefix)
}

func isWSIngressSlotKey(key string) bool {
	return strings.HasPrefix(key, openAIWSIngressLeaseKeyPrefix)
}

// CleanupStaleProcessSlots 启动时清理旧进程遗留槽位与等待计数。
// 单进程语义：内存状态随进程重启天然清空，正常路径下此方法启动时面对的是空表；
// 仍保留“按前缀清除非当前进程槽位 + 清空全部等待计数”的逻辑，
// 以覆盖进程内重建缓存实例的边角场景。
// API Key 槽位是 stats-only 数据：每次 Track/读取都会按分数裁剪过期成员，可自愈，不参与清理。
func (c *concurrencyCache) CleanupStaleProcessSlots(ctx context.Context, activeRequestPrefix string) error {
	if activeRequestPrefix == "" {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, members := range c.slots {
		// 只清理账号/用户的普通槽位；live 与 api_key 槽位按分数自愈
		if isLiveSlotKey(key) || isWSIngressSlotKey(key) || strings.HasPrefix(key, apiKeySlotKeyPrefix) {
			continue
		}
		for member := range members {
			if len(member) < len(activeRequestPrefix) || member[:len(activeRequestPrefix)] != activeRequestPrefix {
				delete(members, member)
			}
		}
		if len(members) == 0 {
			delete(c.slots, key)
		}
	}
	// 等待计数属于已死进程，直接全部清空
	c.waits = make(map[string]*waitCounter)
	return nil
}
