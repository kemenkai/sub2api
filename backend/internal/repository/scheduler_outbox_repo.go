package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

type schedulerOutboxRepository struct {
	db *sql.DB
}

type schedulerOutboxCleanupLease struct {
	done *atomic.Bool
}

const schedulerOutboxDefaultCleanSize = 5000

// schedulerOutboxCleanupMu 取代原 PG advisory lock：SQLite-only 本地部署为单进程，
// 进程内互斥锁即可保证 cleanup 单运行者。
var schedulerOutboxCleanupMu sync.Mutex

func NewSchedulerOutboxRepository(db *sql.DB) service.SchedulerOutboxRepository {
	return &schedulerOutboxRepository{db: db}
}

func (r *schedulerOutboxRepository) ListAfterAndReleaseDedup(ctx context.Context, afterID int64, limit int) ([]service.SchedulerOutboxEvent, error) {
	if limit <= 0 {
		limit = 100
	}
	// SQLite 不支持 CTE 内的数据修改语句（PG 的 WITH ... UPDATE ... RETURNING），
	// 改为短事务内「SELECT → UPDATE 释放 dedup_key」两步；SQLite 单写者串行化，
	// 语义与原 FOR UPDATE 版本等价。
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	rows, err := tx.QueryContext(ctx, `
		SELECT id, event_type, account_id, group_id, payload, created_at
		FROM scheduler_outbox
		WHERE id > $1
		ORDER BY id ASC
		LIMIT $2
	`, afterID, limit)
	if err != nil {
		return nil, err
	}

	selectedIDs := make([]int64, 0, limit)
	events := make([]service.SchedulerOutboxEvent, 0, limit)
	for rows.Next() {
		var (
			payloadRaw []byte
			accountID  sql.NullInt64
			groupID    sql.NullInt64
			event      service.SchedulerOutboxEvent
		)
		if err := rows.Scan(&event.ID, &event.EventType, &accountID, &groupID, &payloadRaw, &event.CreatedAt); err != nil {
			_ = rows.Close()
			return nil, err
		}
		selectedIDs = append(selectedIDs, event.ID)
		if accountID.Valid {
			v := accountID.Int64
			event.AccountID = &v
		}
		if groupID.Valid {
			v := groupID.Int64
			event.GroupID = &v
		}
		if len(payloadRaw) > 0 {
			var payload map[string]any
			if err := json.Unmarshal(payloadRaw, &payload); err != nil {
				return nil, err
			}
			event.Payload = payload
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	// 释放已选中行的 dedup_key，允许后续相同事件重新入队。
	if len(selectedIDs) > 0 {
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(selectedIDs)), ",")
		args := make([]any, 0, len(selectedIDs))
		for _, id := range selectedIDs {
			args = append(args, id)
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE scheduler_outbox
			SET dedup_key = NULL
			WHERE dedup_key IS NOT NULL
				AND id IN (`+placeholders+`)
		`, args...); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return events, nil
}

func (r *schedulerOutboxRepository) FirstCreatedAtAfter(ctx context.Context, afterID int64) (time.Time, bool, error) {
	var createdAt time.Time
	err := r.db.QueryRowContext(ctx, `
		SELECT created_at
		FROM scheduler_outbox
		WHERE id > $1
		ORDER BY id ASC
		LIMIT 1
	`, afterID).Scan(&createdAt)
	if err == sql.ErrNoRows {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	return createdAt, true, nil
}

func (r *schedulerOutboxRepository) MaxID(ctx context.Context) (int64, error) {
	var maxID int64
	if err := r.db.QueryRowContext(ctx, "SELECT COALESCE(MAX(id), 0) FROM scheduler_outbox").Scan(&maxID); err != nil {
		return 0, err
	}
	return maxID, nil
}

func (r *schedulerOutboxRepository) DeleteConsumedUpTo(ctx context.Context, watermark int64, limit int) (int64, error) {
	if watermark <= 0 {
		return 0, nil
	}
	if limit <= 0 {
		limit = schedulerOutboxDefaultCleanSize
	}
	// created_at < 当前时间 - 10s 防御序列号在事务内提前分配但提交延迟的竞争：
	// 若某 Tx 在 watermark 推进前持有 id=N（未提交），watermark 跨过 N 后该 Tx 才提交，
	// 此时 row N 已经"低于 watermark"但从未被 poll；10s 宽限期让此类慢事务有机会
	// 提交后被消费，再被 cleanup 删除。
	// SQLite 不支持 DELETE ... USING，改为 WHERE id IN (子查询)；created_at 由
	// CURRENT_TIMESTAMP 默认值写入（'YYYY-MM-DD HH:MM:SS'），参数用同格式文本比较。
	cutoff := time.Now().UTC().Add(-10 * time.Second).Format("2006-01-02 15:04:05")
	result, err := r.db.ExecContext(ctx, `
		DELETE FROM scheduler_outbox
		WHERE id IN (
			SELECT id
			FROM scheduler_outbox
			WHERE id <= $1
				AND created_at < $2
			ORDER BY id ASC
			LIMIT $3
		)
	`, watermark, cutoff, limit)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (r *schedulerOutboxRepository) TryAcquireCleanupLock(ctx context.Context) (service.SchedulerOutboxCleanupLease, bool, error) {
	if !schedulerOutboxCleanupMu.TryLock() {
		return nil, false, nil
	}
	return &schedulerOutboxCleanupLease{done: &atomic.Bool{}}, true, nil
}

func (l *schedulerOutboxCleanupLease) Release() {
	if l == nil || l.done == nil || !l.done.CompareAndSwap(false, true) {
		return
	}
	schedulerOutboxCleanupMu.Unlock()
}

func enqueueSchedulerOutbox(ctx context.Context, exec sqlExecutor, eventType string, accountID *int64, groupID *int64, payload any) error {
	if exec == nil {
		return nil
	}
	var payloadArg any
	var payloadJSON []byte
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		payloadArg = encoded
		payloadJSON = encoded
	}
	query := `
		INSERT INTO scheduler_outbox (event_type, account_id, group_id, payload)
		VALUES ($1, $2, $3, $4)
	`
	args := []any{eventType, accountID, groupID, payloadArg}
	if schedulerOutboxEventSupportsDedup(eventType) {
		dedupKey := schedulerOutboxDedupKey(eventType, accountID, groupID, payloadJSON)
		query = `
			INSERT INTO scheduler_outbox (event_type, account_id, group_id, payload, dedup_key)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
		`
		args = append(args, dedupKey)
	}
	_, err := exec.ExecContext(ctx, query, args...)
	return err
}

func schedulerOutboxDedupKey(eventType string, accountID *int64, groupID *int64, payloadJSON []byte) string {
	h := sha256.New()
	_, _ = h.Write([]byte(eventType))
	_, _ = h.Write([]byte{0})
	if accountID != nil {
		_, _ = h.Write([]byte(strconv.FormatInt(*accountID, 10)))
	}
	_, _ = h.Write([]byte{0})
	if groupID != nil {
		_, _ = h.Write([]byte(strconv.FormatInt(*groupID, 10)))
	}
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(payloadJSON)
	return fmt.Sprintf("scheduler_outbox:%s", hex.EncodeToString(h.Sum(nil)))
}

func schedulerOutboxEventSupportsDedup(eventType string) bool {
	switch eventType {
	case service.SchedulerOutboxEventAccountChanged,
		service.SchedulerOutboxEventGroupChanged,
		service.SchedulerOutboxEventFullRebuild:
		return true
	default:
		return false
	}
}

// openaiLongContextBillingEnabledKey 须与 service.openAILongContextBillingEnabledKey 保持一致
// （service 包未导出该常量）。
const openaiLongContextBillingEnabledKey = "openai_long_context_billing_enabled"

// propagateOpenAILongContextBillingToShadows 是原 PG 迁移 175 的
// accounts_propagate_openai_long_context_billing_extra 触发器的 Go 层移植：
// openai 母账号的长上下文计费开关变化后，同步到其全部 spark 影子账号
// （parent_account_id = 母账号 AND platform='openai' AND quota_dimension='spark'），
// 并对值实际发生变化的影子账号补发 account_changed outbox 事件。
// 条件更新（IS NOT）保证幂等：无变化的影子不会被触碰、不会重复发事件。
func propagateOpenAILongContextBillingToShadows(ctx context.Context, exec sqlExecutor, parentID int64, enabled bool) error {
	if exec == nil {
		return nil
	}
	jsonValue := "false"
	intValue := 0
	if enabled {
		jsonValue = "true"
		intValue = 1
	}
	rows, err := exec.QueryContext(ctx, `
		UPDATE accounts
		SET extra = json_set(COALESCE(extra, '{}'), '$.`+openaiLongContextBillingEnabledKey+`', json($1)),
		    updated_at = CURRENT_TIMESTAMP
		WHERE parent_account_id = $2
		  AND platform = 'openai'
		  AND quota_dimension = 'spark'
		  AND deleted_at IS NULL
		  AND json_extract(COALESCE(extra, '{}'), '$.`+openaiLongContextBillingEnabledKey+`') IS NOT $3
		RETURNING id
	`, jsonValue, parentID, intValue)
	if err != nil {
		return err
	}
	shadowIDs := make([]int64, 0, 1)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return err
		}
		shadowIDs = append(shadowIDs, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, id := range shadowIDs {
		if err := enqueueSchedulerOutbox(ctx, exec, service.SchedulerOutboxEventAccountChanged, &id, nil, nil); err != nil {
			return err
		}
	}
	return nil
}
