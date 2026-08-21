//go:build unit

package repository

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestMigrateSQLite_BootstrapCreatesAllTablesAndSeeds 验证 SQLite schema 初始化：
// ent 表 + 原生 SQL 基线表 + 种子数据均可创建且幂等。
func TestMigrateSQLite_BootstrapCreatesAllTablesAndSeeds(t *testing.T) {
	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?mode=memory&cache=shared&_pragma=foreign_keys(1)&_fk=1", t.Name()))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)

	ctx := context.Background()
	require.NoError(t, MigrateSQLite(ctx, db))
	// 幂等：第二次执行不得报错。
	require.NoError(t, MigrateSQLite(ctx, db))

	// ent schema 之外的基线表必须存在。
	extraTables := []string{
		"channels", "channel_groups", "channel_model_pricing", "channel_pricing_intervals",
		"channel_account_stats_pricing_rules", "channel_account_stats_model_pricing",
		"channel_account_stats_pricing_intervals",
		"channel_monitor_aggregation_watermark", "channel_monitor_v2_config",
		"channel_monitor_v2_metrics_1m", "channel_monitor_v2_error_metrics_1m",
		"channel_monitor_v2_watermarks",
		"usage_dashboard_aggregation_watermark", "usage_dashboard_hourly",
		"usage_dashboard_hourly_users", "usage_dashboard_daily", "usage_dashboard_daily_users",
		"usage_group_daily_rollups", "usage_group_rollup_state",
		"usage_billing_dedup", "usage_billing_dedup_archive",
		"scheduler_outbox", "auth_cache_invalidation_outbox",
		"user_provider_default_grants", "user_avatars", "user_group_rate_multipliers",
		"user_affiliates", "user_affiliate_ledger",
		"passkey_credentials", "passkey_user_handles",
		"audit_logs", "deleted_api_key_audits", "content_moderation_logs",
		"prompt_audit_jobs", "prompt_audit_events",
		"scheduled_test_plans", "scheduled_test_results",
		"ops_error_logs", "ops_system_metrics", "ops_job_heartbeats",
		"ops_alert_rules", "ops_alert_events", "ops_alert_silences",
		"ops_metrics_hourly", "ops_metrics_daily",
		"ops_system_logs", "ops_system_log_cleanup_audits", "ops_ingress_reject_aggregates",
	}
	for _, table := range extraTables {
		var name string
		err := db.QueryRowContext(ctx,
			`SELECT name FROM sqlite_master WHERE type = 'table' AND name = $1`, table).Scan(&name)
		require.NoError(t, err, "table %s should exist", table)
	}

	// 单行水位/配置表种子。
	for _, table := range []string{
		"channel_monitor_aggregation_watermark",
		"channel_monitor_v2_config",
		"channel_monitor_v2_watermarks",
		"usage_dashboard_aggregation_watermark",
		"usage_group_rollup_state",
	} {
		var count int
		require.NoError(t, db.QueryRowContext(ctx,
			fmt.Sprintf(`SELECT COUNT(1) FROM %s WHERE id = 1`, table)).Scan(&count))
		require.Equal(t, 1, count, "table %s should have singleton row", table)
	}

	// 内置告警规则种子（8 条，幂等）。
	var ruleCount int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(1) FROM ops_alert_rules`).Scan(&ruleCount))
	require.Equal(t, 8, ruleCount)

	// 内置监控模板种子（5 条，幂等）。
	var tplCount int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(1) FROM channel_monitor_request_templates`).Scan(&tplCount))
	require.Equal(t, 5, tplCount)

	// 默认分组种子（迁移 008 语义：空库时创建 default 分组）。
	var groupCount int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(1) FROM groups WHERE name = 'default'`).Scan(&groupCount))
	require.Equal(t, 1, groupCount)
}
