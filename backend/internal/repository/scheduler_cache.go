package repository

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	schedulerBucketSetKey          = "sched:buckets"
	schedulerOutboxWatermarkKey    = "sched:outbox:watermark"
	schedulerAccountPrefix         = "sched:acc:"
	schedulerAccountMetaPrefix     = "sched:meta:"
	schedulerAccountLastUsedPrefix = "sched:acc:last_used:"
	schedulerActivePrefix          = "sched:active:"
	schedulerReadyPrefix           = "sched:ready:"
	schedulerVersionPrefix         = "sched:ver:"
	schedulerEpochPrefix           = "sched:epoch:"
	schedulerRetiredPrefix         = "sched:retired:"
	schedulerSnapshotPrefix        = "sched:"
	schedulerLockPrefix            = "sched:lock:"

	// snapshotGraceTTLSeconds 旧快照过期的宽限期（秒）。
	// 替代立即删除，让正在读取旧版本的 reader 有足够时间完成读取。
	snapshotGraceTTLSeconds = 60
)

const (
	schedulerGroupLifecycleLockPrefix      = "sched:group:lifecycle-lock:"
	schedulerGroupLifecycleOwnerTokenBytes = 16
)

// ============================================
// 进程内调度快照缓存（替代原 Redis 实现）
// ============================================
//
// 单进程化说明（SQLite-only 本地单机部署）：
//   - 原实现的 7 个 Lua 脚本（epoch 校验、版本分配、激活 CAS、retire/reopen、
//     租约互斥释放、last_used 单调更新）全部由一把 RWMutex 下的 map 操作替代，
//    单进程内与原 Lua 原子语义等价。
//   - 快照 ZSET（member=账号ID，score=序号）用“按最后序号排序的去重 ID 列表”模拟；
//     旧快照的 EXPIRE 宽限期用 expiresAt 惰性过期模拟。
//   - 账号 JSON 序列化逻辑保持不变（full + metadata 双 payload），
//     只是存储介质从 Redis 字符串变为进程内 []byte。

// schedulerBucketState 单个分桶的调度状态。
type schedulerBucketState struct {
	epoch          int64                // sched:epoch: —— writer 代际（fencing）
	retired        bool                 // sched:retired: —— 持久退休标记
	versionCounter int64                // sched:ver: —— 快照版本号分配器
	activeVersion  string               // sched:active: —— 当前激活版本（空串表示无）
	ready          bool                 // sched:ready: —— 快照可读标记
	snapshots      map[string][]int64   // version → 有序去重账号 ID
	snapshotExpiry map[string]time.Time // 退休/换版旧快照的宽限期到期时刻
}

// schedulerAccountEntry 账号缓存条目：full + metadata 双 payload 与 last_used 侧写键。
type schedulerAccountEntry struct {
	full           []byte // sched:acc:{id} —— 完整账号 JSON
	meta           []byte // sched:meta:{id} —— 调度元数据 JSON
	lastUsedMillis int64  // sched:acc:last_used:{id} —— 单调递增的最后使用时间
	hasLastUsed    bool
}

// schedulerLifecycleLeaseEntry 分组生命周期租约：owner token + 过期时刻。
type schedulerLifecycleLeaseEntry struct {
	ownerToken string
	expiresAt  time.Time
}

type schedulerCache struct {
	mu sync.RWMutex

	buckets   map[string]*schedulerBucketState // key = bucket.String()
	bucketSet map[string]struct{}              // sched:buckets —— 已注册分桶
	accounts  map[int64]*schedulerAccountEntry

	lifecycleLeases map[int64]schedulerLifecycleLeaseEntry // groupID → 租约
	bucketLocks     map[string]time.Time                   // 分桶重建锁 → 过期时刻

	outboxWatermark    int64
	outboxWatermarkSet bool

	// nowFn 时间源，默认 time.Now；测试可注入以模拟宽限期/租约过期。
	nowFn func() time.Time
}

func NewSchedulerCache(_ *memoryStore) service.SchedulerCache {
	return newSchedulerCache()
}

func newSchedulerCache() *schedulerCache {
	return &schedulerCache{
		buckets:         make(map[string]*schedulerBucketState),
		bucketSet:       make(map[string]struct{}),
		accounts:        make(map[int64]*schedulerAccountEntry),
		lifecycleLeases: make(map[int64]schedulerLifecycleLeaseEntry),
		bucketLocks:     make(map[string]time.Time),
		nowFn:           time.Now,
	}
}

func (c *schedulerCache) now() time.Time {
	if c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

// bucketStateLocked 返回分桶状态（不存在则创建）。调用方须持有锁。
func (c *schedulerCache) bucketStateLocked(bucket service.SchedulerBucket) *schedulerBucketState {
	key := bucket.String()
	b, ok := c.buckets[key]
	if !ok {
		b = &schedulerBucketState{
			snapshots:      make(map[string][]int64),
			snapshotExpiry: make(map[string]time.Time),
		}
		c.buckets[key] = b
	}
	return b
}

// snapshotIDs 读取指定版本的有序账号 ID；宽限期已过的旧快照视为不存在
// （惰性过期，不做删除以避免读路径升级写锁）。调用方须持有锁。
func (b *schedulerBucketState) snapshotIDs(version string, now time.Time) ([]int64, bool) {
	ids, ok := b.snapshots[version]
	if !ok {
		return nil, false
	}
	if expiry, hasExpiry := b.snapshotExpiry[version]; hasExpiry && now.After(expiry) {
		return nil, false
	}
	return ids, true
}

func (c *schedulerCache) GetSnapshot(ctx context.Context, bucket service.SchedulerBucket) ([]*service.Account, bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	b, ok := c.buckets[bucket.String()]
	if !ok || !b.ready || b.activeVersion == "" {
		return nil, false, nil
	}
	ids, ok := b.snapshotIDs(b.activeVersion, c.now())
	if !ok || len(ids) == 0 {
		// 空快照视为缓存未命中，触发数据库回退查询
		// 这解决了新分组创建后立即绑定账号时的竞态条件问题
		return nil, false, nil
	}

	accounts := make([]*service.Account, 0, len(ids))
	for _, id := range ids {
		entry, ok := c.accounts[id]
		if !ok {
			// 元数据缺失时安全回源，而不是返回残缺快照
			return nil, false, nil
		}
		account, err := decodeCachedAccount(entry.meta)
		if err != nil {
			return nil, false, err
		}
		if entry.hasLastUsed {
			if err := applySchedulerLastUsed(account, strconv.FormatInt(entry.lastUsedMillis, 10)); err != nil {
				return nil, false, err
			}
		}
		accounts = append(accounts, account)
	}

	return accounts, true, nil
}

func (c *schedulerCache) CaptureBucketWriteToken(ctx context.Context, bucket service.SchedulerBucket) (service.SchedulerBucketWriteToken, error) {
	// 对应原 captureBucketWriteTokenScript：
	// 已退休 → -1；epoch 不存在则初始化为 1；epoch 非法（<1）→ -2；否则返回当前 epoch。
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.bucketStateLocked(bucket)
	if b.retired {
		return service.SchedulerBucketWriteToken{}, fmt.Errorf("%w: bucket=%s", service.ErrSchedulerBucketRetired, bucket.String())
	}
	if b.epoch == 0 {
		b.epoch = 1
	}
	if b.epoch < 1 {
		return service.SchedulerBucketWriteToken{}, fmt.Errorf("%w: bucket=%s", service.ErrSchedulerBucketWriteFenced, bucket.String())
	}
	return service.SchedulerBucketWriteToken{Bucket: bucket, Epoch: b.epoch}, nil
}

func (c *schedulerCache) RetireBucket(ctx context.Context, bucket service.SchedulerBucket) error {
	// 对应原 retireBucketScript：
	// 首次退休推进 epoch 并打上退休标记；重复退休保持幂等（不再推进）。
	// 同时摘除分桶注册、给当前激活快照设置宽限期、清除 ready/active。
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.bucketStateLocked(bucket)
	if !b.retired {
		b.epoch++
		if b.epoch < 1 {
			b.epoch = 1
		}
		b.retired = true
	} else if b.epoch < 1 {
		b.epoch = 1
	}

	delete(c.bucketSet, bucket.String())
	if b.activeVersion != "" {
		b.snapshotExpiry[b.activeVersion] = c.now().Add(snapshotGraceTTLSeconds * time.Second)
	}
	b.ready = false
	b.activeVersion = ""
	if b.epoch < 1 {
		return fmt.Errorf("retire scheduler bucket %s returned invalid epoch %d", bucket.String(), b.epoch)
	}
	return nil
}

func (c *schedulerCache) ReopenBucket(ctx context.Context, bucket service.SchedulerBucket) (service.SchedulerBucketWriteToken, error) {
	// 对应原 reopenBucketScript：
	// 未退休：epoch 不存在则初始化为 1 并返回；否则直接返回当前 epoch（幂等）。
	// 已退休：清除退休标记并沿用退休代际（退休时 epoch 即为退休代际）；
	// 同时清除 ready/active 并给旧激活快照设置宽限期。
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.bucketStateLocked(bucket)
	if !b.retired {
		if b.epoch == 0 {
			b.epoch = 1
		}
		if b.epoch < 1 {
			return service.SchedulerBucketWriteToken{}, fmt.Errorf("%w: bucket=%s", service.ErrSchedulerBucketWriteFenced, bucket.String())
		}
		return service.SchedulerBucketWriteToken{Bucket: bucket, Epoch: b.epoch}, nil
	}

	if b.epoch < 1 {
		return service.SchedulerBucketWriteToken{}, fmt.Errorf("%w: bucket=%s", service.ErrSchedulerBucketWriteFenced, bucket.String())
	}
	b.retired = false
	delete(c.bucketSet, bucket.String())
	if b.activeVersion != "" {
		b.snapshotExpiry[b.activeVersion] = c.now().Add(snapshotGraceTTLSeconds * time.Second)
	}
	b.ready = false
	b.activeVersion = ""
	return service.SchedulerBucketWriteToken{Bucket: bucket, Epoch: b.epoch}, nil
}

func (c *schedulerCache) TryAcquireGroupLifecycleLease(ctx context.Context, groupID int64, ttl time.Duration) (service.SchedulerGroupLifecycleLease, bool, error) {
	if groupID <= 0 {
		return service.SchedulerGroupLifecycleLease{}, false, fmt.Errorf("%w: group id must be positive", service.ErrSchedulerGroupLifecycleLeaseInvalid)
	}
	if ttl <= 0 {
		return service.SchedulerGroupLifecycleLease{}, false, fmt.Errorf("%w: ttl must be positive", service.ErrSchedulerGroupLifecycleLeaseInvalid)
	}
	if err := ctx.Err(); err != nil {
		return service.SchedulerGroupLifecycleLease{}, false, err
	}
	ownerToken, err := newSchedulerGroupLifecycleOwnerToken()
	if err != nil {
		return service.SchedulerGroupLifecycleLease{}, false, err
	}
	// 对应原 SET NX EX：已有未过期租约时获取失败
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.lifecycleLeases[groupID]; ok && c.now().Before(existing.expiresAt) {
		return service.SchedulerGroupLifecycleLease{}, false, nil
	}
	c.lifecycleLeases[groupID] = schedulerLifecycleLeaseEntry{
		ownerToken: ownerToken,
		expiresAt:  c.now().Add(ttl),
	}
	return service.SchedulerGroupLifecycleLease{GroupID: groupID, OwnerToken: ownerToken}, true, nil
}

func (c *schedulerCache) ReleaseGroupLifecycleLease(ctx context.Context, lease service.SchedulerGroupLifecycleLease) error {
	if !lease.ValidFor(lease.GroupID) {
		return service.ErrSchedulerGroupLifecycleLeaseInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// 对应原 releaseGroupLifecycleLeaseScript：先比较所有者令牌再删除，
	// 过期持有者的延迟释放不能误删继任租约。
	c.mu.Lock()
	defer c.mu.Unlock()
	existing, ok := c.lifecycleLeases[lease.GroupID]
	if !ok || c.now().After(existing.expiresAt) || existing.ownerToken != lease.OwnerToken {
		return fmt.Errorf("%w: group=%d", service.ErrSchedulerGroupLifecycleLeaseLost, lease.GroupID)
	}
	delete(c.lifecycleLeases, lease.GroupID)
	return nil
}

func newSchedulerGroupLifecycleOwnerToken() (string, error) {
	raw := make([]byte, schedulerGroupLifecycleOwnerTokenBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate scheduler group lifecycle owner token: %w", err)
	}
	return hex.EncodeToString(raw), nil
}

func (c *schedulerCache) SetSnapshot(ctx context.Context, bucket service.SchedulerBucket, token service.SchedulerBucketWriteToken, accounts []service.Account) error {
	if !token.ValidFor(bucket) {
		return fmt.Errorf("%w: bucket=%s", service.ErrSchedulerBucketWriteFenced, bucket.String())
	}
	// 分配版本与激活指针是两个 fencing 边界；中间写入的数据只有通过第二次校验才能发布。
	version, err := c.allocateSnapshotVersion(ctx, bucket, token)
	if err != nil {
		return err
	}
	if _, err := c.writeSnapshotVersionAndReturnAccountIDs(ctx, bucket, version, accounts); err != nil {
		return err
	}
	return c.activateSnapshotVersion(ctx, bucket, token, version)
}

// SetSnapshotAndReturnAccountIDs 完整发布快照，并返回实际成功编码并写入的有序账号 ID。
// 该可选能力只供同一重建批次复用，返回前仍会完成版本激活与 fencing 校验。
func (c *schedulerCache) SetSnapshotAndReturnAccountIDs(ctx context.Context, bucket service.SchedulerBucket, token service.SchedulerBucketWriteToken, accounts []service.Account) ([]int64, error) {
	if !token.ValidFor(bucket) {
		return nil, fmt.Errorf("%w: bucket=%s", service.ErrSchedulerBucketWriteFenced, bucket.String())
	}
	version, err := c.allocateSnapshotVersion(ctx, bucket, token)
	if err != nil {
		return nil, err
	}
	accountIDs, err := c.writeSnapshotVersionAndReturnAccountIDs(ctx, bucket, version, accounts)
	if err != nil {
		return nil, err
	}
	if err := c.activateSnapshotVersion(ctx, bucket, token, version); err != nil {
		return nil, err
	}
	return accountIDs, nil
}

// SetSnapshotByAccountIDs 复用同批次首次完整写入后得到的账号成员。
// 每个桶仍独立分配版本、写入有序集合并执行激活 fencing，只省略重复的账号 JSON 与全局键写入。
func (c *schedulerCache) SetSnapshotByAccountIDs(ctx context.Context, bucket service.SchedulerBucket, token service.SchedulerBucketWriteToken, accountIDs []int64) error {
	if !token.ValidFor(bucket) {
		return fmt.Errorf("%w: bucket=%s", service.ErrSchedulerBucketWriteFenced, bucket.String())
	}
	version, err := c.allocateSnapshotVersion(ctx, bucket, token)
	if err != nil {
		return err
	}
	if err := c.writeSnapshotAccountIDs(ctx, bucket, version, accountIDs); err != nil {
		return err
	}
	return c.activateSnapshotVersion(ctx, bucket, token, version)
}

// allocateSnapshotVersion 对应原 allocateSnapshotVersionScript：
// 已退休 → ErrSchedulerBucketRetired；epoch 与 token 代际不匹配 → ErrSchedulerBucketWriteFenced；
// 否则版本计数器 +1 并返回新版本号。
func (c *schedulerCache) allocateSnapshotVersion(ctx context.Context, bucket service.SchedulerBucket, token service.SchedulerBucketWriteToken) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.bucketStateLocked(bucket)
	if b.retired {
		return "", fmt.Errorf("%w: bucket=%s", service.ErrSchedulerBucketRetired, bucket.String())
	}
	if b.epoch < 1 || b.epoch != token.Epoch {
		return "", fmt.Errorf("%w: bucket=%s", service.ErrSchedulerBucketWriteFenced, bucket.String())
	}
	b.versionCounter++
	return strconv.FormatInt(b.versionCounter, 10), nil
}

func (c *schedulerCache) writeSnapshotVersionAndReturnAccountIDs(ctx context.Context, bucket service.SchedulerBucket, version string, accounts []service.Account) ([]int64, error) {
	accountIDs, err := c.writeAccountIDs(ctx, accounts)
	if err != nil {
		return nil, err
	}
	if err := c.writeSnapshotAccountIDs(ctx, bucket, version, accountIDs); err != nil {
		return nil, err
	}
	return accountIDs, nil
}

func (c *schedulerCache) writeSnapshotAccountIDs(ctx context.Context, bucket service.SchedulerBucket, version string, accountIDs []int64) error {
	members := schedulerSnapshotIDs(accountIDs)
	if len(members) == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.bucketStateLocked(bucket)
	b.snapshots[version] = members
	delete(b.snapshotExpiry, version)
	return nil
}

// schedulerSnapshotIDs 模拟原 ZADD（score=序号）+ ZRANGE 的成员语义：
// 使用序号作为分数，保持数据库返回的排序语义；重复 ID 按最后一个序号覆盖；
// 输出按序号升序去重。
func schedulerSnapshotIDs(accountIDs []int64) []int64 {
	if len(accountIDs) == 0 {
		return nil
	}
	type member struct {
		id  int64
		idx int
	}
	lastIdx := make(map[int64]int, len(accountIDs))
	for idx, accountID := range accountIDs {
		lastIdx[accountID] = idx
	}
	members := make([]member, 0, len(lastIdx))
	for id, idx := range lastIdx {
		members = append(members, member{id: id, idx: idx})
	}
	sort.Slice(members, func(i, j int) bool { return members[i].idx < members[j].idx })
	out := make([]int64, len(members))
	for i, m := range members {
		out[i] = m.id
	}
	return out
}

// activateSnapshotVersion 对应原 activateSnapshotScript：原子 CAS 切换快照版本。
// 仅当新版本号 >= 当前激活版本时才切换，防止并发写入导致版本回滚。
// 退休或 epoch 不匹配时删除未发布快照并报 fencing 错误；
// 旧快照使用宽限期而非立即删除，避免与 reader 竞态。
func (c *schedulerCache) activateSnapshotVersion(ctx context.Context, bucket service.SchedulerBucket, token service.SchedulerBucketWriteToken, version string) error {
	newVersion, err := strconv.ParseInt(version, 10, 64)
	if err != nil {
		return fmt.Errorf("%w: bucket=%s", service.ErrSchedulerBucketWriteFenced, bucket.String())
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.bucketStateLocked(bucket)
	if b.retired {
		delete(b.snapshots, version)
		return fmt.Errorf("%w: bucket=%s", service.ErrSchedulerBucketRetired, bucket.String())
	}
	if b.epoch < 1 || b.epoch != token.Epoch {
		delete(b.snapshots, version)
		return fmt.Errorf("%w: bucket=%s", service.ErrSchedulerBucketWriteFenced, bucket.String())
	}

	currentActive := b.activeVersion
	if currentActive != "" {
		if curVersion, parseErr := strconv.ParseInt(currentActive, 10, 64); parseErr == nil && newVersion < curVersion {
			// 版本过旧：丢弃未发布快照，不切换（原脚本 return 0，调用方不视为错误）
			delete(b.snapshots, version)
			return nil
		}
	}

	b.activeVersion = version
	b.ready = true
	c.bucketSet[bucket.String()] = struct{}{}

	if currentActive != "" && currentActive != version {
		b.snapshotExpiry[currentActive] = c.now().Add(snapshotGraceTTLSeconds * time.Second)
	}
	return nil
}

func (c *schedulerCache) GetAccount(ctx context.Context, accountID int64) (*service.Account, error) {
	c.mu.RLock()
	entry, ok := c.accounts[accountID]
	c.mu.RUnlock()
	if !ok {
		return nil, nil
	}
	account, err := decodeCachedAccount(entry.full)
	if err != nil {
		return nil, err
	}
	if entry.hasLastUsed {
		if err := applySchedulerLastUsed(account, strconv.FormatInt(entry.lastUsedMillis, 10)); err != nil {
			return nil, err
		}
	}
	return account, nil
}

func (c *schedulerCache) SetAccount(ctx context.Context, account *service.Account) error {
	if account == nil || account.ID <= 0 {
		return nil
	}
	accountIDs, err := c.writeAccountIDs(ctx, []service.Account{*account})
	if err != nil {
		return err
	}
	if len(accountIDs) == 0 {
		return c.DeleteAccount(ctx, account.ID)
	}
	return nil
}

func (c *schedulerCache) DeleteAccount(ctx context.Context, accountID int64) error {
	if accountID <= 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.accounts, accountID)
	return nil
}

func (c *schedulerCache) UpdateLastUsed(ctx context.Context, updates map[int64]time.Time) error {
	if len(updates) == 0 {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	for id, usedAt := range updates {
		if id <= 0 {
			continue
		}
		millis, err := schedulerLastUsedMillis(usedAt)
		if err != nil {
			// 对应原行为：不可编码的 last_used 直接删除该账号缓存条目
			slog.Warn("scheduler cache removes account with unencodable payload",
				"account_id", id,
				"error", err,
			)
			delete(c.accounts, id)
			continue
		}
		entry, ok := c.accounts[id]
		if !ok {
			// 对应原 Lua 的 EXISTS 守卫：账号缓存不存在时不写入 last_used
			continue
		}
		// 单调递增：只接受更大的时间戳
		if !entry.hasLastUsed || millis > entry.lastUsedMillis {
			entry.lastUsedMillis = millis
			entry.hasLastUsed = true
		}
	}
	return nil
}

func (c *schedulerCache) TryLockBucket(ctx context.Context, bucket service.SchedulerBucket, ttl time.Duration) (bool, error) {
	// 分布式锁退化为进程内互斥：对应原 SET NX EX
	key := schedulerBucketKey(schedulerLockPrefix, bucket)
	c.mu.Lock()
	defer c.mu.Unlock()
	if expiry, ok := c.bucketLocks[key]; ok && c.now().Before(expiry) {
		return false, nil
	}
	c.bucketLocks[key] = c.now().Add(ttl)
	return true, nil
}

func (c *schedulerCache) UnlockBucket(ctx context.Context, bucket service.SchedulerBucket) error {
	key := schedulerBucketKey(schedulerLockPrefix, bucket)
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.bucketLocks, key)
	return nil
}

func (c *schedulerCache) ListBuckets(ctx context.Context) ([]service.SchedulerBucket, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]service.SchedulerBucket, 0, len(c.bucketSet))
	for entry := range c.bucketSet {
		bucket, ok := service.ParseSchedulerBucket(entry)
		if !ok {
			continue
		}
		out = append(out, bucket)
	}
	return out, nil
}

func (c *schedulerCache) GetOutboxWatermark(ctx context.Context) (int64, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if !c.outboxWatermarkSet {
		return 0, nil
	}
	return c.outboxWatermark, nil
}

func (c *schedulerCache) SetOutboxWatermark(ctx context.Context, id int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.outboxWatermark = id
	c.outboxWatermarkSet = true
	return nil
}

func schedulerBucketKey(prefix string, bucket service.SchedulerBucket) string {
	return fmt.Sprintf("%s%d:%s:%s", prefix, bucket.GroupID, bucket.Platform, bucket.Mode)
}

func schedulerGroupLifecycleLockKey(groupID int64) string {
	return schedulerGroupLifecycleLockPrefix + strconv.FormatInt(groupID, 10)
}

func schedulerSnapshotKey(bucket service.SchedulerBucket, version string) string {
	return fmt.Sprintf("%s%d:%s:%s:v%s", schedulerSnapshotPrefix, bucket.GroupID, bucket.Platform, bucket.Mode, version)
}

func schedulerAccountKey(id string) string {
	return schedulerAccountPrefix + id
}

func schedulerAccountMetaKey(id string) string {
	return schedulerAccountMetaPrefix + id
}

func schedulerLastUsedKey(id string) string {
	return schedulerAccountLastUsedPrefix + id
}

func ptrTime(t time.Time) *time.Time {
	return &t
}

func schedulerLastUsedMillis(value time.Time) (int64, error) {
	if _, err := value.MarshalJSON(); err != nil {
		return 0, err
	}
	return value.UTC().UnixMilli(), nil
}

func applySchedulerLastUsed(account *service.Account, value any) error {
	if account == nil || value == nil {
		return nil
	}
	var raw string
	switch typed := value.(type) {
	case string:
		raw = typed
	case []byte:
		raw = string(typed)
	default:
		return fmt.Errorf("unexpected last_used cache type: %T", value)
	}
	millis, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid last_used cache value %q: %w", raw, err)
	}
	lastUsedAt := time.UnixMilli(millis).UTC()
	if account.LastUsedAt == nil || lastUsedAt.After(*account.LastUsedAt) {
		account.LastUsedAt = ptrTime(lastUsedAt)
	}
	return nil
}

func decodeCachedAccount(val any) (*service.Account, error) {
	var payload []byte
	switch raw := val.(type) {
	case string:
		payload = []byte(raw)
	case []byte:
		payload = raw
	default:
		return nil, fmt.Errorf("unexpected account cache type: %T", val)
	}
	var account service.Account
	if err := json.Unmarshal(payload, &account); err != nil {
		return nil, err
	}
	return &account, nil
}

func (c *schedulerCache) writeAccountIDs(ctx context.Context, accounts []service.Account) ([]int64, error) {
	if len(accounts) == 0 {
		return nil, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	accountIDs := make([]int64, 0, len(accounts))
	for _, account := range accounts {
		fullPayload, metaPayload, err := marshalSchedulerCacheAccount(account)
		if err != nil {
			slog.Warn("scheduler cache skips account with unencodable payload",
				"account_id", account.ID,
				"error", err,
			)
			continue
		}

		entry, ok := c.accounts[account.ID]
		if !ok {
			entry = &schedulerAccountEntry{}
			c.accounts[account.ID] = entry
		}
		entry.full = fullPayload
		entry.meta = metaPayload
		// Keep the hot LastUsedAt side key untouched: a lagging snapshot rebuild
		// must not overwrite a newer scheduler update.
		accountIDs = append(accountIDs, account.ID)
	}
	return accountIDs, nil
}

func marshalSchedulerCacheAccount(account service.Account) ([]byte, []byte, error) {
	fullPayload, err := json.Marshal(account)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal account: %w", err)
	}
	metaPayload, err := json.Marshal(buildSchedulerMetadataAccount(account))
	if err != nil {
		return nil, nil, fmt.Errorf("marshal account metadata: %w", err)
	}
	return fullPayload, metaPayload, nil
}

func buildSchedulerMetadataAccount(account service.Account) service.Account {
	return service.Account{
		ID:                      account.ID,
		Name:                    account.Name,
		Platform:                account.Platform,
		Type:                    account.Type,
		Concurrency:             account.Concurrency,
		LoadFactor:              account.LoadFactor,
		Priority:                account.Priority,
		RateMultiplier:          account.RateMultiplier,
		Status:                  account.Status,
		LastUsedAt:              account.LastUsedAt,
		ExpiresAt:               account.ExpiresAt,
		AutoPauseOnExpired:      account.AutoPauseOnExpired,
		Schedulable:             account.Schedulable,
		RateLimitedAt:           account.RateLimitedAt,
		RateLimitResetAt:        account.RateLimitResetAt,
		OverloadUntil:           account.OverloadUntil,
		TempUnschedulableUntil:  account.TempUnschedulableUntil,
		TempUnschedulableReason: account.TempUnschedulableReason,
		SessionWindowStart:      account.SessionWindowStart,
		SessionWindowEnd:        account.SessionWindowEnd,
		SessionWindowStatus:     account.SessionWindowStatus,
		ParentAccountID:         account.ParentAccountID,
		QuotaDimension:          account.QuotaDimension,
		AccountGroups:           filterSchedulerAccountGroups(account.AccountGroups),
		GroupIDs:                filterSchedulerGroupIDs(account.GroupIDs, account.AccountGroups),
		Credentials:             filterSchedulerCredentials(account.Credentials),
		Extra:                   filterSchedulerExtra(account.Extra),
	}
}

func filterSchedulerAccountGroups(accountGroups []service.AccountGroup) []service.AccountGroup {
	if len(accountGroups) == 0 {
		return nil
	}

	filtered := make([]service.AccountGroup, 0, len(accountGroups))
	for _, ag := range accountGroups {
		if ag.GroupID <= 0 {
			continue
		}
		filtered = append(filtered, service.AccountGroup{
			AccountID: ag.AccountID,
			GroupID:   ag.GroupID,
			Priority:  ag.Priority,
			CreatedAt: ag.CreatedAt,
		})
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

func filterSchedulerGroupIDs(groupIDs []int64, accountGroups []service.AccountGroup) []int64 {
	if len(groupIDs) == 0 && len(accountGroups) == 0 {
		return nil
	}

	seen := make(map[int64]struct{}, len(groupIDs)+len(accountGroups))
	filtered := make([]int64, 0, len(groupIDs)+len(accountGroups))
	for _, id := range groupIDs {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		filtered = append(filtered, id)
	}
	for _, ag := range accountGroups {
		if ag.GroupID <= 0 {
			continue
		}
		if _, ok := seen[ag.GroupID]; ok {
			continue
		}
		seen[ag.GroupID] = struct{}{}
		filtered = append(filtered, ag.GroupID)
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

func filterSchedulerCredentials(credentials map[string]any) map[string]any {
	if len(credentials) == 0 {
		return nil
	}
	keys := []string{"model_mapping", "compact_model_mapping", "api_key", "project_id", "oauth_type", "plan_type"}
	filtered := make(map[string]any)
	for _, key := range keys {
		if value, ok := credentials[key]; ok && value != nil {
			filtered[key] = value
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

func filterSchedulerExtra(extra map[string]any) map[string]any {
	if len(extra) == 0 {
		return nil
	}
	keys := []string{
		"quota_limit",
		"quota_used",
		"quota_daily_limit",
		"quota_daily_used",
		"quota_daily_start",
		"quota_daily_reset_mode",
		"quota_daily_reset_hour",
		"quota_weekly_limit",
		"quota_weekly_used",
		"quota_weekly_start",
		"quota_weekly_reset_mode",
		"quota_weekly_reset_day",
		"quota_weekly_reset_hour",
		"quota_reset_timezone",
		"mixed_scheduling",
		"window_cost_limit",
		"window_cost_sticky_reserve",
		"max_sessions",
		"session_idle_timeout_minutes",
		"openai_oauth_responses_websockets_v2_enabled",
		"openai_oauth_responses_websockets_v2_mode",
		"openai_apikey_responses_websockets_v2_enabled",
		"openai_apikey_responses_websockets_v2_mode",
		"responses_websockets_v2_enabled",
		"openai_ws_enabled",
		"openai_ws_force_http",
		"openai_responses_mode",
		"openai_responses_supported",
		// 透传开关必须进投影：候选过滤(ListSchedulableAccounts)读的是本投影，
		// 而 Account.IsModelSupported 靠 extra 上的这两个键短路 model_mapping 白名单。
		// 裁掉它们，透传账号在选号阶段会退回按(常为过期的)白名单判定并被误判为
		// model_not_supported —— 转发阶段却仍按透传工作，表现为"单独测账号能通、
		// 走网关报 no available accounts"。
		"openai_passthrough",
		"openai_oauth_passthrough",
		"codex_fingerprint_mode",
		"codex_fingerprint_seed",
		"codex_5h_used_percent",
		"codex_7d_used_percent",
		"codex_5h_reset_at",
		"codex_7d_reset_at",
		"codex_5h_reset_after_seconds",
		"codex_7d_reset_after_seconds",
		"codex_usage_updated_at",
		"auto_pause_5h_threshold",
		"auto_pause_7d_threshold",
		"auto_pause_5h_disabled",
		"auto_pause_7d_disabled",
		"model_rate_limits",
		service.UpstreamBillingProbeExtraKey,
		service.GrokMediaEligibleExtraKey,
		"grok_billing_snapshot",
	}
	filtered := make(map[string]any)
	for _, key := range keys {
		if value, ok := extra[key]; ok && value != nil {
			if key == service.UpstreamBillingProbeExtraKey {
				filteredProbe := filterSchedulerUpstreamBillingProbe(value)
				if filteredProbe == nil {
					continue
				}
				value = filteredProbe
			}
			filtered[key] = value
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

func filterSchedulerUpstreamBillingProbe(value any) map[string]any {
	source, ok := value.(map[string]any)
	if !ok {
		return nil
	}

	status, ok := source["status"].(string)
	if !ok || status == "" {
		return nil
	}
	filtered := map[string]any{"status": status}
	for _, key := range []string{"received_at", "fresh_until", "next_probe_at"} {
		if field, exists := source[key]; exists && field != nil {
			filtered[key] = field
		}
	}
	data, ok := source["data"].(map[string]any)
	if !ok {
		return filtered
	}
	filteredData := make(map[string]any)
	for _, key := range []string{
		"billing_scope",
		"resolved_rate_multiplier",
		"peak_rate_enabled",
		"peak_start",
		"peak_end",
		"peak_rate_multiplier",
		"timezone",
	} {
		if field, exists := data[key]; exists && field != nil {
			filteredData[key] = field
		}
	}
	if len(filteredData) > 0 {
		filtered["data"] = filteredData
	}
	return filtered
}
