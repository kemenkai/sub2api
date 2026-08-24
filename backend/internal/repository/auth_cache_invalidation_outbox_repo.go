package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

type authCacheInvalidationOutboxRepository struct {
	db *sql.DB
}

func NewAuthCacheInvalidationOutboxRepository(db *sql.DB) service.AuthCacheInvalidationOutboxRepository {
	return &authCacheInvalidationOutboxRepository{db: db}
}

func (r *authCacheInvalidationOutboxRepository) Claim(ctx context.Context, workerID string, limit int, lease time.Duration) ([]service.AuthCacheInvalidationEvent, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("nil auth cache invalidation outbox database")
	}
	if limit <= 0 {
		limit = 100
	}
	leaseSeconds := int64(lease / time.Second)
	if leaseSeconds < 1 {
		leaseSeconds = 30
	}
	// SQLite 无 FOR UPDATE SKIP LOCKED；单写者串行化下改为
	// “UPDATE ... WHERE id IN (SELECT ... LIMIT n) RETURNING *” 单语句认领。
	// 时间一律用 Go 传参（与 available_at/claimed_at 的写入格式保持一致）。
	now := time.Now()
	leaseExpiry := now.Add(-time.Duration(leaseSeconds) * time.Second)
	rows, err := r.db.QueryContext(ctx, `
		UPDATE auth_cache_invalidation_outbox
		SET claimed_at = $1, claimed_by = $2
		WHERE id IN (
			SELECT id
			FROM auth_cache_invalidation_outbox
			WHERE available_at <= $1
			  AND (claimed_at IS NULL OR claimed_at < $3)
			ORDER BY id ASC
			LIMIT $4
		)
		RETURNING id, cache_key, attempts, delivery_stage, created_at
	`, now, workerID, leaseExpiry, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	events := make([]service.AuthCacheInvalidationEvent, 0, limit)
	for rows.Next() {
		var event service.AuthCacheInvalidationEvent
		if err := rows.Scan(&event.ID, &event.CacheKey, &event.Attempts, &event.Stage, &event.CreatedAt); err != nil {
			return nil, err
		}
		event.CacheKey = strings.TrimSpace(event.CacheKey)
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return events, nil
}

func (r *authCacheInvalidationOutboxRepository) ScheduleSecondPass(ctx context.Context, id int64, workerID string, availableAt time.Time) error {
	result, err := r.db.ExecContext(ctx, `
		UPDATE auth_cache_invalidation_outbox
		SET delivery_stage = 1,
			available_at = $3,
			last_error = NULL,
			claimed_at = NULL,
			claimed_by = NULL
		WHERE id = $1 AND claimed_by = $2 AND delivery_stage = 0
	`, id, workerID, availableAt)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return fmt.Errorf("auth cache invalidation claim %d cannot schedule second pass", id)
	}
	return nil
}

func (r *authCacheInvalidationOutboxRepository) DeleteClaimed(ctx context.Context, id int64, workerID string) error {
	result, err := r.db.ExecContext(ctx, `
		DELETE FROM auth_cache_invalidation_outbox
		WHERE id = $1 AND claimed_by = $2
	`, id, workerID)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return fmt.Errorf("auth cache invalidation claim %d is no longer owned by %s", id, workerID)
	}
	return nil
}

func (r *authCacheInvalidationOutboxRepository) RetryClaimed(ctx context.Context, id int64, workerID string, availableAt time.Time, lastError string) error {
	result, err := r.db.ExecContext(ctx, `
		UPDATE auth_cache_invalidation_outbox
		SET attempts = attempts + 1,
			available_at = $3,
			last_error = $4,
			claimed_at = NULL,
			claimed_by = NULL
		WHERE id = $1 AND claimed_by = $2
	`, id, workerID, availableAt, lastError)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return fmt.Errorf("auth cache invalidation claim %d is no longer owned by %s", id, workerID)
	}
	return nil
}

func (r *authCacheInvalidationOutboxRepository) Stats(ctx context.Context) (service.AuthCacheInvalidationOutboxStats, error) {
	var (
		stats     service.AuthCacheInvalidationOutboxStats
		oldest    sql.NullString
		lastError sql.NullString
	)
	err := r.db.QueryRowContext(ctx, `
		SELECT COUNT(*), MIN(created_at), COALESCE(MAX(attempts), 0),
			(SELECT last_error
			 FROM auth_cache_invalidation_outbox
			 WHERE last_error IS NOT NULL
			 ORDER BY available_at DESC, id DESC
			 LIMIT 1)
		FROM auth_cache_invalidation_outbox
	`).Scan(&stats.Pending, &oldest, &stats.MaxAttempts, &lastError)
	if err != nil {
		return stats, err
	}
	if oldest.Valid {
		// SQLite 聚合表达式丢失列类型，驱动返回文本而非 time.Time，需手工解析。
		value, parseErr := parseSQLiteTimeText(oldest.String)
		if parseErr != nil {
			return stats, fmt.Errorf("解析最早创建时间 %q: %w", oldest.String, parseErr)
		}
		stats.OldestCreatedAt = &value
	}
	if lastError.Valid {
		stats.LastError = lastError.String
	}
	return stats, nil
}

// ========== PG 触发器（迁移 184/186/193）的 Go 层等价实现 ==========
//
// 原 PG 触发器在 api_keys / users / groups / user_allowed_groups 变更时向
// auth_cache_invalidation_outbox 写入失效事件（cache_key = API key 明文的
// SHA-256 hex，明文不出库）。SQLite 版本改为在对应 repo 写方法内联调用以下
// 辅助函数；调用方需保证与数据变更使用同一 executor（同事务）以保持幂等耐久。

// authCacheKeyHash 等价于迁移 184 的 encode(sha256(convert_to(raw_key, 'UTF8')), 'hex')。
func authCacheKeyHash(rawKey string) string {
	sum := sha256.Sum256([]byte(rawKey))
	return hex.EncodeToString(sum[:])
}

// enqueueAuthCacheInvalidation 等价于迁移 184 的 enqueue_auth_cache_invalidation：
// 空 key 跳过；created_at/available_at 显式写 Go 时间，保证与 Claim 的比较口径一致。
// 去重/合并由消费端天然容忍（重复失效同一 cache_key 无副作用），与 PG 触发器一致。
func enqueueAuthCacheInvalidation(ctx context.Context, exec sqlExecutor, rawKeys []string) error {
	if exec == nil {
		return nil
	}
	now := time.Now()
	const chunkSize = 200
	for start := 0; start < len(rawKeys); start += chunkSize {
		end := start + chunkSize
		if end > len(rawKeys) {
			end = len(rawKeys)
		}
		var sb strings.Builder
		sb.WriteString("INSERT INTO auth_cache_invalidation_outbox (cache_key, created_at, available_at) VALUES ")
		args := make([]any, 0, (end-start)*3)
		argIdx := 1
		wrote := false
		for _, rawKey := range rawKeys[start:end] {
			if rawKey == "" {
				continue
			}
			if wrote {
				sb.WriteString(", ")
			}
			fmt.Fprintf(&sb, "($%d, $%d, $%d)", argIdx, argIdx+1, argIdx+2)
			hash := authCacheKeyHash(rawKey)
			args = append(args, hash, now, now)
			argIdx += 3
			wrote = true
		}
		if !wrote {
			continue
		}
		if _, err := exec.ExecContext(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return nil
}

// selectActiveAPIKeyStrings 取出满足条件的未软删除 API key 明文（跳过空 key），
// 对应触发器里 SELECT k.key ... AND k.deleted_at IS NULL AND k.key <> ”。
func selectActiveAPIKeyStrings(ctx context.Context, exec sqlExecutor, where string, args ...any) ([]string, error) {
	if exec == nil {
		return nil, nil
	}
	rows, err := exec.QueryContext(ctx,
		"SELECT key FROM api_keys WHERE deleted_at IS NULL AND key <> '' AND "+where, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	keys := make([]string, 0)
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return keys, nil
}

// enqueueAuthCacheInvalidationForUser 等价于 trg_users_auth_cache_invalidation 的写入部分。
func enqueueAuthCacheInvalidationForUser(ctx context.Context, exec sqlExecutor, userID int64) error {
	keys, err := selectActiveAPIKeyStrings(ctx, exec, "user_id = $1", userID)
	if err != nil {
		return err
	}
	return enqueueAuthCacheInvalidation(ctx, exec, keys)
}

// enqueueAuthCacheInvalidationForGroup 等价于 trg_groups_auth_cache_invalidation 的写入部分。
func enqueueAuthCacheInvalidationForGroup(ctx context.Context, exec sqlExecutor, groupID int64) error {
	keys, err := selectActiveAPIKeyStrings(ctx, exec, "group_id = $1", groupID)
	if err != nil {
		return err
	}
	return enqueueAuthCacheInvalidation(ctx, exec, keys)
}

// enqueueAuthCacheInvalidationForUserGroup 等价于
// trg_user_allowed_groups_auth_cache_invalidation 的写入部分（要求分组为 is_exclusive，
// 由调用方判断）。仅失效同时绑定该用户与该分组的 key。
func enqueueAuthCacheInvalidationForUserGroup(ctx context.Context, exec sqlExecutor, userID, groupID int64) error {
	keys, err := selectActiveAPIKeyStrings(ctx, exec, "user_id = $1 AND group_id = $2", userID, groupID)
	if err != nil {
		return err
	}
	return enqueueAuthCacheInvalidation(ctx, exec, keys)
}

// groupExclusiveIDs 返回给定分组中 is_exclusive = TRUE 的分组集合（不过滤 deleted_at，
// 与触发器中 EXISTS (SELECT 1 FROM groups g WHERE g.id = ... AND g.is_exclusive) 口径一致）。
func groupExclusiveIDs(ctx context.Context, exec sqlExecutor, groupIDs []int64) (map[int64]bool, error) {
	out := make(map[int64]bool, len(groupIDs))
	unique := uniquePositiveInt64s(groupIDs)
	if len(unique) == 0 || exec == nil {
		return out, nil
	}
	placeholders := make([]string, len(unique))
	args := make([]any, len(unique))
	for i, id := range unique {
		placeholders[i] = "$" + itoa(i+1)
		args[i] = id
	}
	rows, err := exec.QueryContext(ctx,
		"SELECT id FROM groups WHERE is_exclusive = TRUE AND id IN ("+strings.Join(placeholders, ", ")+")",
		args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
