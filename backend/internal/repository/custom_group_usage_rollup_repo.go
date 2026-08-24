package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/timezone"
	"github.com/Wei-Shaw/sub2api/internal/pkg/usagestats"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

func (r *usageLogRepository) getAllGroupUsageSummaryFromRollups(ctx context.Context, todayStart time.Time) (results []usagestats.GroupUsageSummary, err error) {
	todayStart = service.GroupUsageTodayStart(todayStart)
	yesterdayStart := service.GroupUsageYesterdayStart(todayStart)
	timezoneName := service.GroupUsageTimezoneName()
	todayDate := service.GroupUsageDate(todayStart)
	yesterdayDate := service.GroupUsageDate(yesterdayStart)

	// PG 原版在 SQL 内用 AT TIME ZONE / ::date 计算水位状态与派生边界；
	// SQLite 无命名时区，改为在 Go 侧读取状态行并计算：
	//   valid         = 状态行存在且 timezone 匹配且 closed_before <= today
	//   tail_start    = closed_before 当日应用时区零点（无效时为 epoch）
	//   retained_date = retained_from 在应用时区下的日历日
	var (
		closedBefore string
		stateTZ      string
	)
	stateErr := scanSingleRow(ctx, r.sql,
		`SELECT closed_before, timezone_name FROM usage_group_rollup_state WHERE id = 1`,
		nil, &closedBefore, &stateTZ)
	if stateErr != nil && !errors.Is(stateErr, sql.ErrNoRows) {
		return nil, stateErr
	}
	valid := stateErr == nil && stateTZ == timezoneName && closedBefore <= todayDate

	retainedFromDate := "1970-01-01"
	tailStart := time.Date(1970, 1, 1, 0, 0, 0, 0, timezone.Location())
	if valid {
		var retainedFromStr string
		if err := scanSingleRow(ctx, r.sql,
			`SELECT retained_from FROM usage_group_rollup_state WHERE id = 1`,
			nil, &retainedFromStr); err != nil {
			return nil, err
		}
		retainedFrom, parseErr := parseFlexibleSQLiteTime(retainedFromStr)
		if parseErr != nil {
			return nil, fmt.Errorf("解析 retained_from %q: %w", retainedFromStr, parseErr)
		}
		retainedFromDate = service.GroupUsageDate(retainedFrom)
		tailStart, parseErr = service.ParseGroupUsageDate(closedBefore)
		if parseErr != nil {
			return nil, fmt.Errorf("解析分组用量汇总水位 %q: %w", closedBefore, parseErr)
		}
	}

	// created_at 为本地时区 RFC3339 文本，比较边界统一转为本地时间。
	todayStartLocal := todayStart.In(timezone.Location())
	yesterdayStartLocal := yesterdayStart.In(timezone.Location())

	historical := make(map[int64]struct{ total, yesterday float64 })
	if valid {
		rows, err := r.sql.QueryContext(ctx, `
			SELECT
				rollup.group_id,
				COALESCE(SUM(rollup.actual_cost), 0) AS actual_cost,
				COALESCE(SUM(rollup.actual_cost) FILTER (WHERE rollup.bucket_date = $3), 0) AS yesterday_cost
			FROM usage_group_daily_rollups rollup
			WHERE rollup.bucket_date >= $1
				AND rollup.bucket_date < $2
			GROUP BY rollup.group_id
		`, retainedFromDate, closedBefore, yesterdayDate)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var groupID int64
			var total, yesterday float64
			if err := rows.Scan(&groupID, &total, &yesterday); err != nil {
				_ = rows.Close()
				return nil, err
			}
			historical[groupID] = struct{ total, yesterday float64 }{total, yesterday}
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}

	tail := make(map[int64]struct{ total, today, yesterday float64 })
	{
		rows, err := r.sql.QueryContext(ctx, `
			SELECT
				ul.group_id,
				COALESCE(SUM(ul.actual_cost), 0) AS actual_cost,
				COALESCE(SUM(ul.actual_cost) FILTER (WHERE ul.created_at >= $2), 0) AS today_cost,
				COALESCE(SUM(ul.actual_cost) FILTER (WHERE ul.created_at >= $3 AND ul.created_at < $2), 0) AS yesterday_cost
			FROM usage_logs ul
			WHERE ul.created_at >= $1
			GROUP BY ul.group_id
		`, tailStart, todayStartLocal, yesterdayStartLocal)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var groupID sql.NullInt64
			var total, today, yesterday float64
			if err := rows.Scan(&groupID, &total, &today, &yesterday); err != nil {
				_ = rows.Close()
				return nil, err
			}
			if !groupID.Valid {
				continue
			}
			tail[groupID.Int64] = struct{ total, today, yesterday float64 }{total, today, yesterday}
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}

	groupRows, err := r.sql.QueryContext(ctx, `SELECT id FROM groups ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := groupRows.Close(); closeErr != nil && err == nil {
			err = closeErr
			results = nil
		}
	}()

	results = make([]usagestats.GroupUsageSummary, 0)
	for groupRows.Next() {
		var row usagestats.GroupUsageSummary
		if err := groupRows.Scan(&row.GroupID); err != nil {
			return nil, err
		}
		h := historical[row.GroupID]
		t := tail[row.GroupID]
		row.TotalCost = h.total + t.total
		row.TodayCost = t.today
		row.YesterdayCost = h.yesterday + t.yesterday
		results = append(results, row)
	}
	if err := groupRows.Err(); err != nil {
		return nil, err
	}
	return results, nil
}

// parseFlexibleSQLiteTime 兼容解析驱动写入的时间文本：
// t.String() 格式（如 "2026-08-21 14:13:45.016538 +0800 CST"，本地 time.Now() 写入时
// 还会带 " m=+..." 单调时钟后缀）、RFC3339 与 'YYYY-MM-DD HH:MM:SS'（SQLite DEFAULT CURRENT_TIMESTAMP）。
func parseFlexibleSQLiteTime(value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, fmt.Errorf("空时间字符串")
	}
	// time.Parse 无法处理 Go 单调时钟后缀（" m=±..."），先剥离。
	if idx := strings.Index(value, " m="); idx >= 0 {
		value = value[:idx]
	}
	if t, err := time.Parse(sqlDriverTimeLayout, value); err == nil {
		return t, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return t, nil
	}
	if t, err := time.ParseInLocation("2006-01-02 15:04:05", value, timezone.Location()); err == nil {
		return t, nil
	}
	return time.Time{}, fmt.Errorf("无法解析时间 %q", value)
}

// SyncGroupUsageRollups 将服务端配置时区今日以前的用量发布为分组日桶。
func (r *dashboardAggregationRepository) SyncGroupUsageRollups(ctx context.Context, todayStart time.Time) error {
	if r == nil || r.sql == nil {
		return nil
	}
	todayStart = service.GroupUsageTodayStart(todayStart)
	if db, ok := r.sql.(*sql.DB); ok {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		txRepo := newDashboardAggregationRepositoryWithSQL(tx)
		if err := txRepo.syncGroupUsageRollupsInTx(ctx, todayStart); err != nil {
			_ = tx.Rollback()
			return err
		}
		return tx.Commit()
	}
	return r.syncGroupUsageRollupsInTx(ctx, todayStart)
}

func (r *dashboardAggregationRepository) syncGroupUsageRollupsInTx(ctx context.Context, todayStart time.Time) error {
	var closedBefore string
	var stateTimezoneName string
	// SQLite 单写者串行化，无需 FOR UPDATE 行锁（原 PG 版带 FOR UPDATE）。
	if err := scanSingleRow(ctx, r.sql, `
		SELECT closed_before, timezone_name
		FROM usage_group_rollup_state
		WHERE id = 1
	`, nil, &closedBefore, &stateTimezoneName); err != nil {
		return fmt.Errorf("读取分组用量汇总水位: %w", err)
	}

	todayDate := service.GroupUsageDate(todayStart)
	timezoneName := service.GroupUsageTimezoneName()
	timezoneChanged := stateTimezoneName != timezoneName
	var closedTime time.Time
	if !timezoneChanged {
		var err error
		closedTime, err = service.ParseGroupUsageDate(closedBefore)
		if err != nil {
			return fmt.Errorf("解析分组用量汇总水位 %q: %w", closedBefore, err)
		}
		todayDateTime, err := service.ParseGroupUsageDate(todayDate)
		if err != nil {
			return err
		}
		if closedTime.After(todayDateTime) {
			return fmt.Errorf("分组用量汇总水位位于未来: %s", closedBefore)
		}
		if closedBefore == todayDate {
			return nil
		}
	}

	// SQLite 聚合表达式丢失列类型信息，驱动返回文本而非 time.Time，需手工解析。
	var earliest sql.NullString
	if err := scanSingleRow(ctx, r.sql, "SELECT MIN(created_at) FROM usage_logs", nil, &earliest); err != nil {
		return fmt.Errorf("读取最早用量记录: %w", err)
	}
	retainedFrom := todayStart
	if earliest.Valid {
		parsed, err := parseFlexibleSQLiteTime(earliest.String)
		if err != nil {
			return fmt.Errorf("解析最早用量记录时间 %q: %w", earliest.String, err)
		}
		retainedFrom = parsed.UTC()
	}
	retainedDate := service.GroupUsageDate(retainedFrom)
	retainedDateTime, err := service.ParseGroupUsageDate(retainedDate)
	if err != nil {
		return err
	}
	rebuildStartDate := retainedDate
	if !timezoneChanged && closedTime.After(retainedDateTime) {
		rebuildStartDate = closedBefore
	}
	rebuildStart, err := service.ParseGroupUsageDate(rebuildStartDate)
	if err != nil {
		return err
	}

	if _, err := r.sql.ExecContext(ctx, `
		DELETE FROM usage_group_daily_rollups
		WHERE bucket_date < $1
			OR (bucket_date >= $2 AND bucket_date < $3)
			OR bucket_date >= $3
	`, retainedDate, rebuildStartDate, todayDate); err != nil {
		return fmt.Errorf("清理分组用量日桶: %w", err)
	}

	// created_at 为本地时区 RFC3339 文本：substr 前 10 位即应用时区日历日
	// （替代 PG 的 (created_at AT TIME ZONE $tz)::date）；
	// 比较边界传入本地时间（替代原 rebuildStart.UTC()/todayStart.UTC()，
	// 文本序比较要求与存储值同为本地偏移）。
	if _, err := r.sql.ExecContext(ctx, `
		INSERT INTO usage_group_daily_rollups (bucket_date, group_id, actual_cost, computed_at)
		SELECT
			substr(created_at, 1, 10) AS bucket_date,
			group_id,
			COALESCE(SUM(actual_cost), 0) AS actual_cost,
			$3
		FROM usage_logs
		WHERE group_id IS NOT NULL
			AND created_at >= $1
			AND created_at < $2
		GROUP BY 1, 2
		ON CONFLICT (bucket_date, group_id)
		DO UPDATE SET
			actual_cost = EXCLUDED.actual_cost,
			computed_at = EXCLUDED.computed_at
	`, rebuildStart, todayStart.In(timezone.Location()), time.Now()); err != nil {
		return fmt.Errorf("重建分组用量日桶: %w", err)
	}

	if _, err := r.sql.ExecContext(ctx, `
		UPDATE usage_group_rollup_state
		SET closed_before = $1,
			retained_from = $2,
			timezone_name = $3,
			updated_at = $4
		WHERE id = 1
	`, todayDate, retainedFrom, timezoneName, time.Now()); err != nil {
		return fmt.Errorf("更新分组用量汇总水位: %w", err)
	}
	return nil
}

func lockGroupUsageRollupState(ctx context.Context, tx *sql.Tx) error {
	// SQLite 单写者串行化，保留该函数仅作读取校验（原 PG 版带 FOR UPDATE）。
	var id int16
	if err := tx.QueryRowContext(ctx, `
		SELECT id
		FROM usage_group_rollup_state
		WHERE id = 1
	`).Scan(&id); err != nil {
		return fmt.Errorf("锁定分组用量汇总水位: %w", err)
	}
	return nil
}

func invalidateGroupUsageRollupsAt(ctx context.Context, tx *sql.Tx, affectedAt time.Time) error {
	// PG 原版为 LEAST(closed_before, ($1::timestamptz AT TIME ZONE $2)::date)；
	// 应用时区日历日改由 Go 侧计算（service.GroupUsageDate），LEAST → min。
	affectedDate := service.GroupUsageDate(affectedAt)
	_, err := tx.ExecContext(ctx, `
		UPDATE usage_group_rollup_state
		SET closed_before = min(closed_before, $1),
			updated_at = $2
		WHERE id = 1
	`, affectedDate, time.Now())
	return err
}
