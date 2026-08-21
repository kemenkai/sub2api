//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestUsageLogRepositoryGetAllGroupUsageSummaryUsesRollupTail(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := newUsageLogRepositoryWithSQL(nil, db)
	useGroupUsageRepositoryTestTimezone(t, "America/New_York")
	todayStart := time.Date(2026, 3, 9, 4, 0, 0, 0, time.UTC)

	// 水位状态：closed_before=2026-03-08，时区匹配 → valid。
	mock.ExpectQuery(`SELECT closed_before, timezone_name FROM usage_group_rollup_state`).
		WillReturnRows(sqlmock.NewRows([]string{"closed_before", "timezone_name"}).
			AddRow("2026-03-08", "America/New_York"))
	mock.ExpectQuery(`SELECT retained_from FROM usage_group_rollup_state`).
		WillReturnRows(sqlmock.NewRows([]string{"retained_from"}).
			AddRow("2026-03-01T05:00:00Z"))
	// historical：bucket_date ∈ [retained_from 的应用时区日历日, closed_before)。
	mock.ExpectQuery(`FROM usage_group_daily_rollups`).
		WithArgs("2026-03-01", "2026-03-08", "2026-03-08").
		WillReturnRows(sqlmock.NewRows([]string{"group_id", "actual_cost", "yesterday_cost"}).
			AddRow(int64(7), 10.0, 2.0))
	// tail：created_at >= tail_start（边界为 Go 计算，用 AnyArg 兜底）。
	mock.ExpectQuery(`FROM usage_logs`).
		WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnRows(sqlmock.NewRows([]string{"group_id", "actual_cost", "today_cost", "yesterday_cost"}).
			AddRow(int64(7), 2.5, 1.25, 0.5))
	mock.ExpectQuery(`SELECT id FROM groups`).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(7)))

	result, err := repo.GetAllGroupUsageSummary(context.Background(), todayStart)
	require.NoError(t, err)
	require.Equal(t, int64(7), result[0].GroupID)
	require.InDelta(t, 12.5, result[0].TotalCost, 0.0000001)
	require.InDelta(t, 1.25, result[0].TodayCost, 0.0000001)
	require.InDelta(t, 2.5, result[0].YesterdayCost, 0.0000001)
	require.NoError(t, mock.ExpectationsWereMet())
}
