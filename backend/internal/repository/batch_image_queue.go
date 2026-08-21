package repository

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	defaultBatchImageInflightPrefix = "batch_image:queue:inflight:"
	defaultBatchImageLockPrefix     = "batch_image:queue:lock:"
	defaultBatchImageInflightTTL    = 7 * 24 * time.Hour
	defaultBatchImageJobLockTTL     = 5 * time.Minute

	// batchImageReservePollInterval 是 Reserve 空轮询的间隔。
	batchImageReservePollInterval = time.Second
)

// batchImageQueue 进程内批图任务队列（替代原 Redis LIST/ZSET 实现）。
//
// 单进程语义映射：
//   - ready list   -> []string（原 LPUSH+RPOP 即 FIFO：append 入队、pop 队首）；
//   - delayed zset -> map[batchID]dueUnixMs；
//   - active zset  -> map[batchID]lastActiveUnixMs；
//   - inflight 去重键 -> memoryStore SetNX（保留 TTL，防止 Ack 丢失时永久挡住重投）；
//   - job 锁       -> map[key]{token, expireAt}，token 比对实现 compare-and-delete/refresh。
//
// 所有复合操作在 q.mu 下原子完成；进程崩溃时整个队列状态随之消失，
// 原方案针对「两步之间崩溃」设计的 Lua 原子性在内存态下自然成立。
type batchImageQueue struct {
	store *memoryStore

	mu      sync.Mutex
	ready   []string
	delayed map[string]int64
	active  map[string]int64
	locks   map[string]*batchImageJobLockEntry

	inflightPrefix string
	inflightTTL    time.Duration
	lockTTL        time.Duration
}

type batchImageJobLockEntry struct {
	token    string
	expireAt time.Time
}

func NewBatchImageQueue(store *memoryStore, cfg *config.Config) service.BatchImageQueue {
	return newBatchImageQueueWithOptions(store, batchImageQueueOptionsFromConfig(cfg))
}

type batchImageQueueOptions struct {
	InflightPrefix string
	InflightTTL    time.Duration
	LockTTL        time.Duration
}

func newBatchImageQueueWithOptions(store *memoryStore, opts batchImageQueueOptions) *batchImageQueue {
	opts = normalizeBatchImageQueueOptions(opts)
	return &batchImageQueue{
		store:          store,
		delayed:        make(map[string]int64),
		active:         make(map[string]int64),
		locks:          make(map[string]*batchImageJobLockEntry),
		inflightPrefix: opts.InflightPrefix,
		inflightTTL:    opts.InflightTTL,
		lockTTL:        opts.LockTTL,
	}
}

func batchImageQueueOptionsFromConfig(cfg *config.Config) batchImageQueueOptions {
	if cfg == nil {
		return batchImageQueueOptions{}
	}
	return batchImageQueueOptions{
		InflightPrefix: cfg.BatchImage.InflightKeyPrefix,
		InflightTTL:    time.Duration(cfg.BatchImage.InflightTTLSeconds) * time.Second,
		LockTTL:        time.Duration(cfg.BatchImage.JobLockTTLSeconds) * time.Second,
	}
}

func normalizeBatchImageQueueOptions(opts batchImageQueueOptions) batchImageQueueOptions {
	if opts.InflightPrefix == "" {
		opts.InflightPrefix = defaultBatchImageInflightPrefix
	}
	if opts.InflightTTL <= 0 {
		opts.InflightTTL = defaultBatchImageInflightTTL
	}
	if opts.LockTTL <= 0 {
		opts.LockTTL = defaultBatchImageJobLockTTL
	}
	return opts
}

// Enqueue 入队；inflight 去重键已存在时返回 ErrBatchImageAlreadyQueued。
func (q *batchImageQueue) Enqueue(_ context.Context, batchID string) error {
	if !service.IsValidBatchImageID(batchID) {
		return service.ErrInvalidBatchImageQueuePayload
	}

	if !q.store.SetNX(q.inflightKey(batchID), batchID, q.inflightTTL) {
		return service.ErrBatchImageAlreadyQueued
	}
	q.mu.Lock()
	q.ready = append(q.ready, batchID)
	q.mu.Unlock()
	return nil
}

func (q *batchImageQueue) Reserve(ctx context.Context, blockTimeout time.Duration) (service.ReservedBatchImageJob, error) {
	deadline := time.Now().Add(blockTimeout)
	for {
		batchID, err := q.reserveOnce()
		if err == nil {
			return service.ReservedBatchImageJob{BatchID: batchID}, nil
		}
		if !errors.Is(err, service.ErrBatchImageQueueEmpty) {
			return service.ReservedBatchImageJob{}, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return service.ReservedBatchImageJob{}, service.ErrBatchImageQueueEmpty
		}
		wait := batchImageReservePollInterval
		if remaining < wait {
			wait = remaining
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return service.ReservedBatchImageJob{}, ctx.Err()
		case <-timer.C:
		}
	}
}

// reserveOnce 原子地从 ready 弹出并写入 active（持有 q.mu，等价原 RPOP+ZADD Lua）。
func (q *batchImageQueue) reserveOnce() (string, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.ready) == 0 {
		return "", service.ErrBatchImageQueueEmpty
	}
	batchID := q.ready[0]
	q.ready = q.ready[1:]
	if !service.IsValidBatchImageID(batchID) {
		// 非法 payload 直接丢弃，不写入 active，避免 stale 恢复无限重投。
		return "", service.ErrInvalidBatchImageQueuePayload
	}
	q.active[batchID] = time.Now().UnixMilli()
	return batchID, nil
}

func (q *batchImageQueue) RequeueAfter(_ context.Context, batchID string, delay time.Duration) error {
	if !service.IsValidBatchImageID(batchID) {
		return service.ErrInvalidBatchImageQueuePayload
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.active, batchID)
	delete(q.delayed, batchID)
	if delay <= 0 {
		q.ready = append(q.ready, batchID)
	} else {
		q.delayed[batchID] = time.Now().Add(delay).UnixMilli()
	}
	return nil
}

func (q *batchImageQueue) Ack(_ context.Context, batchID string) error {
	if !service.IsValidBatchImageID(batchID) {
		return service.ErrInvalidBatchImageQueuePayload
	}
	q.mu.Lock()
	delete(q.active, batchID)
	delete(q.delayed, batchID)
	q.mu.Unlock()
	q.store.Delete(q.inflightKey(batchID))
	return nil
}

func (q *batchImageQueue) Heartbeat(_ context.Context, batchID string) error {
	if !service.IsValidBatchImageID(batchID) {
		return service.ErrInvalidBatchImageQueuePayload
	}
	// 只刷新已存在的 active 成员（原 ZAddXX 语义）：Ack/Requeue 之后的
	// 竞态心跳不得把幽灵成员塞回 active。
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.active[batchID]; ok {
		q.active[batchID] = time.Now().UnixMilli()
	}
	return nil
}

func (q *batchImageQueue) MoveDueDelayedToReady(_ context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 100
	}
	nowMs := time.Now().UnixMilli()

	q.mu.Lock()
	defer q.mu.Unlock()
	due := collectDue(q.delayed, nowMs, limit)
	for _, id := range due {
		delete(q.delayed, id)
		q.ready = append(q.ready, id)
	}
	return len(due), nil
}

func (q *batchImageQueue) RecoverStaleActive(_ context.Context, staleAfter time.Duration, limit int) (int, error) {
	if staleAfter <= 0 {
		return 0, service.ErrInvalidBatchImageQueuePayload
	}
	if limit <= 0 {
		limit = 100
	}
	cutoff := time.Now().Add(-staleAfter).UnixMilli()

	q.mu.Lock()
	defer q.mu.Unlock()
	stale := collectDue(q.active, cutoff, limit)
	for _, id := range stale {
		delete(q.active, id)
		q.ready = append(q.ready, id)
	}
	return len(stale), nil
}

// collectDue 返回 score <= cutoff 的 member（按 score 升序，至多 limit 个），
// 与原 ZRANGEBYSCORE ... LIMIT 0 limit 语义一致。
func collectDue(m map[string]int64, cutoff int64, limit int) []string {
	type entry struct {
		id    string
		score int64
	}
	entries := make([]entry, 0, len(m))
	for id, score := range m {
		if score <= cutoff {
			entries = append(entries, entry{id: id, score: score})
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].score < entries[j].score })
	if len(entries) > limit {
		entries = entries[:limit]
	}
	ids := make([]string, len(entries))
	for i, e := range entries {
		ids[i] = e.id
	}
	return ids
}

func (q *batchImageQueue) TryAcquireJobLock(_ context.Context, batchID string, ttl time.Duration) (service.BatchImageJobLock, bool, error) {
	if !service.IsValidBatchImageID(batchID) {
		return nil, false, service.ErrInvalidBatchImageQueuePayload
	}
	if ttl <= 0 {
		ttl = q.lockTTL
	}
	token, err := newBatchImageLockToken()
	if err != nil {
		return nil, false, err
	}
	key := q.lockKey(batchID)

	q.mu.Lock()
	defer q.mu.Unlock()
	if cur, ok := q.locks[key]; ok && time.Now().Before(cur.expireAt) {
		return nil, false, nil
	}
	q.locks[key] = &batchImageJobLockEntry{token: token, expireAt: time.Now().Add(ttl)}
	return &batchImageJobLock{queue: q, key: key, token: token}, true, nil
}

func (q *batchImageQueue) inflightKey(batchID string) string {
	return q.inflightPrefix + batchID
}

func (q *batchImageQueue) lockKey(batchID string) string {
	return defaultBatchImageLockPrefix + batchID
}

type batchImageJobLock struct {
	queue *batchImageQueue
	key   string
	token string
}

// Release 仅在仍持有锁（token 匹配）时删除，等价原 compare-and-delete Lua。
func (l *batchImageJobLock) Release(_ context.Context) error {
	if l == nil || l.queue == nil || l.key == "" || l.token == "" {
		return nil
	}
	l.queue.mu.Lock()
	defer l.queue.mu.Unlock()
	if cur, ok := l.queue.locks[l.key]; ok && cur.token == l.token {
		delete(l.queue.locks, l.key)
	}
	return nil
}

// Refresh 在仍持有锁（token 匹配）时续期 TTL，供长处理任务的心跳调用。
func (l *batchImageJobLock) Refresh(_ context.Context, ttl time.Duration) error {
	if l == nil || l.queue == nil || l.key == "" || l.token == "" {
		return nil
	}
	if ttl <= 0 {
		ttl = defaultBatchImageJobLockTTL
	}
	l.queue.mu.Lock()
	defer l.queue.mu.Unlock()
	if cur, ok := l.queue.locks[l.key]; ok && cur.token == l.token {
		cur.expireAt = time.Now().Add(ttl)
	}
	return nil
}

var _ service.BatchImageJobLockRefresher = (*batchImageJobLock)(nil)

func newBatchImageLockToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

var _ service.BatchImageQueue = (*batchImageQueue)(nil)
