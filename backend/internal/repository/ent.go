// Package repository 提供应用程序的基础设施层组件。
// 包括数据库连接初始化、ORM 客户端管理、Redis 连接等核心功能。
package repository

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/timezone"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	_ "modernc.org/sqlite" // SQLite 驱动（纯 Go，无 CGO），driver 名 "sqlite"
)

// defaultSQLitePath 是未配置 database.path 时的兜底路径。
const defaultSQLitePath = "./data/sub2api.db"

// sqliteDSN 构建 SQLite 连接串。
// 通过 _pragma 让每条新连接都启用 WAL、busy_timeout 与外键约束。
func sqliteDSN(path string) string {
	return fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_fk=1", path)
}

// OpenSQLiteDB 打开 SQLite 数据库并应用连接设置。
// SQLite 是单写者数据库：强制单连接可避免 SQLITE_BUSY 写冲突。
func OpenSQLiteDB(path string) (*sql.DB, error) {
	if strings.TrimSpace(path) == "" {
		path = defaultSQLitePath
	}
	// 自动创建数据目录（":memory:" 等特殊 DSN 跳过）。
	if !strings.HasPrefix(path, ":") {
		if dir := filepath.Dir(path); dir != "." && dir != "" {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("create database directory %s: %w", dir, err)
			}
		}
	}
	db, err := sql.Open("sqlite", sqliteDSN(path))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

// MigrateSQLite 在给定的 SQLite 连接上执行完整的 schema 初始化：
//  1. ent auto-migrate（ent schema 覆盖的表）
//  2. 非 ent 管理表的基线 DDL（ops_* / usage_dashboard_* / channels 等）
//  3. 种子数据（单行水位表、内置告警规则、内置监控模板、默认分组）
//
// 全部幂等，可在每次启动时安全重放。setup 向导与 InitEnt 共用该入口。
// 注意：内部创建的 ent.Client 不会 Close——ent Client.Close 会连带关闭传入的 db。
func MigrateSQLite(ctx context.Context, db *sql.DB) error {
	client := ent.NewClient(ent.Driver(entsql.OpenDB(dialect.SQLite, db)))
	return migrateSQLite(ctx, client, db)
}

func migrateSQLite(ctx context.Context, client *ent.Client, db *sql.DB) error {
	// 列重命名必须先于 ent auto-migrate：ent 只会新增新列，并在整表重建时丢弃它不认识的旧列。
	if err := migrateSQLiteGroupModelAllowlist(ctx, db); err != nil {
		return fmt.Errorf("sqlite group model_allowlist migration: %w", err)
	}
	if err := client.Schema.Create(ctx); err != nil {
		return fmt.Errorf("ent schema migrate: %w", err)
	}
	if err := applySQLiteSchemaBootstrap(ctx, db); err != nil {
		return fmt.Errorf("sqlite schema bootstrap: %w", err)
	}
	if err := seedSQLiteData(ctx, db); err != nil {
		return fmt.Errorf("sqlite seed data: %w", err)
	}
	if err := repairSQLiteData(ctx, db); err != nil {
		return fmt.Errorf("sqlite data repair: %w", err)
	}
	return ensureDefaultGroup(ctx, client)
}

// repairSQLiteData 执行幂等的存量数据修复与迁移补列（每次启动安全重放）。
func repairSQLiteData(ctx context.Context, db *sql.DB) error {
	// 上游迁移 232/234：渠道定价表新增 1h 缓存写入价与 max 推理强度倍率列。
	// 基线 DDL 的 CREATE TABLE IF NOT EXISTS 不会给存量表补列，这里按 PRAGMA 判断后补 ALTER。
	for _, spec := range []sqliteColumnSpec{
		{table: "channel_model_pricing", column: "cache_write_1h_price", ddl: "NUMERIC"},
		{table: "channel_model_pricing", column: "max_reasoning_effort_multiplier", ddl: "NUMERIC"},
		{table: "channel_pricing_intervals", column: "cache_write_1h_price", ddl: "NUMERIC"},
		{table: "channel_account_stats_model_pricing", column: "cache_write_1h_price", ddl: "NUMERIC"},
		{table: "channel_account_stats_pricing_intervals", column: "cache_write_1h_price", ddl: "NUMERIC"},
	} {
		if err := ensureSQLiteColumn(ctx, db, spec); err != nil {
			return err
		}
	}
	// 修复早期 SQLite 版探针快照写入的双重嵌套：
	// extra.upstream_billing_probe 曾被误写为 {"upstream_billing_probe": {...}}，
	// 这里把内层快照提升回正确层级。
	_, err := db.ExecContext(ctx, `
		UPDATE accounts
		SET extra = json_set(extra, '$.upstream_billing_probe',
		                     json_extract(extra, '$.upstream_billing_probe.upstream_billing_probe'))
		WHERE json_type(extra, '$.upstream_billing_probe.upstream_billing_probe') IS NOT NULL
	`)
	return err
}

// sqliteColumnSpec 描述一个需要在存量表上幂等补齐的列。
type sqliteColumnSpec struct {
	table  string
	column string
	ddl    string
}

// sqliteTableColumns 读取表的列名集合；表不存在时返回空集合。
// 注意：SQLite 单连接池下必须先把 PRAGMA 游标读完并关闭，再执行后续语句，否则自锁。
func sqliteTableColumns(ctx context.Context, db *sql.DB, table string) (map[string]struct{}, error) {
	rows, err := db.QueryContext(ctx, "PRAGMA table_info("+table+")")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	columns := make(map[string]struct{})
	for rows.Next() {
		var (
			cid          int
			name         string
			columnType   string
			notNull      int
			defaultValue sql.NullString
			primaryKey   int
		)
		if err := rows.Scan(&cid, &name, &columnType, &notNull, &defaultValue, &primaryKey); err != nil {
			return nil, err
		}
		columns[name] = struct{}{}
	}
	return columns, rows.Err()
}

// ensureSQLiteColumn 在表存在且缺少该列时执行 ALTER TABLE ADD COLUMN（幂等）。
func ensureSQLiteColumn(ctx context.Context, db *sql.DB, spec sqliteColumnSpec) error {
	columns, err := sqliteTableColumns(ctx, db, spec.table)
	if err != nil {
		return err
	}
	if len(columns) == 0 {
		// 表尚不存在：由基线 DDL 的 CREATE TABLE 负责，最终形态已含该列。
		return nil
	}
	if _, ok := columns[spec.column]; ok {
		return nil
	}
	_, err = db.ExecContext(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", spec.table, spec.column, spec.ddl))
	if err != nil {
		return fmt.Errorf("add column %s.%s: %w", spec.table, spec.column, err)
	}
	return nil
}

// migrateSQLiteGroupModelAllowlist 是上游 PG 迁移 235/236 的 SQLite 移植：
// groups.models_list_config 更名为 model_allowlist（两者 JSON 形态一致，数据原样保留）。
// 必须在 ent auto-migrate 之前执行：ent 只会按 schema 新增 model_allowlist 列，
// 并在整表重建时丢弃它不认识的旧列，事后再回填就来不及了。幂等，可重复执行：
//  1. 只有旧列            -> RENAME COLUMN（SQLite ≥ 3.25 支持）；
//  2. 两列并存            -> 新列仍为空时用旧列回填，旧列保留不动；
//  3. 只有新列 / 两列都无 -> 交给 ent 按默认值补建，无事可做。
func migrateSQLiteGroupModelAllowlist(ctx context.Context, db *sql.DB) error {
	columns, err := sqliteTableColumns(ctx, db, "groups")
	if err != nil {
		return err
	}
	_, hasOld := columns["models_list_config"]
	_, hasNew := columns["model_allowlist"]
	switch {
	case hasOld && !hasNew:
		_, err = db.ExecContext(ctx, `ALTER TABLE groups RENAME COLUMN models_list_config TO model_allowlist`)
		return err
	case hasOld && hasNew:
		_, err = db.ExecContext(ctx, `
			UPDATE groups
			SET model_allowlist = models_list_config
			WHERE (model_allowlist IS NULL OR CAST(model_allowlist AS TEXT) IN ('', '{}', 'null'))
			  AND models_list_config IS NOT NULL
			  AND CAST(models_list_config AS TEXT) NOT IN ('', '{}', 'null')
		`)
		return err
	default:
		return nil
	}
}

// InitEnt 初始化 Ent ORM 客户端并返回客户端实例和底层的 *sql.DB。
//
// 该函数执行以下操作：
//  1. 初始化全局时区设置，确保时间处理一致性
//  2. 打开 SQLite 数据库文件（自动创建数据目录，启用 WAL）
//  3. 执行 schema 初始化（ent auto-migrate + 原生 SQL 表基线 DDL + 种子数据）
//  4. 创建并返回 Ent 客户端实例
//
// 重要提示：调用者必须负责关闭返回的 ent.Client（关闭时会自动关闭底层的 driver/db）。
//
// 参数：
//   - cfg: 应用程序配置，包含数据库文件路径和时区设置
//
// 返回：
//   - *ent.Client: Ent ORM 客户端，用于执行数据库操作
//   - *sql.DB: 底层的 SQL 数据库连接，可用于直接执行原生 SQL
//   - error: 初始化过程中的错误
func InitEnt(cfg *config.Config) (*ent.Client, *sql.DB, error) {
	// 优先初始化时区设置，确保所有时间操作使用统一的时区。
	if err := timezone.Init(cfg.Timezone); err != nil {
		return nil, nil, err
	}

	db, err := OpenSQLiteDB(cfg.Database.Path)
	if err != nil {
		return nil, nil, err
	}

	migrationCtx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	// 创建 Ent 客户端，绑定到已配置的数据库驱动。
	drv := entsql.OpenDB(dialect.SQLite, db)
	client := ent.NewClient(ent.Driver(drv))

	if err := migrateSQLite(migrationCtx, client, db); err != nil {
		_ = client.Close()
		return nil, nil, err
	}

	// 启动阶段：从配置或数据库中确保系统密钥可用。
	if err := ensureBootstrapSecrets(migrationCtx, client, cfg); err != nil {
		_ = client.Close()
		return nil, nil, err
	}

	// 在密钥补齐后执行完整配置校验，避免空 jwt.secret 导致服务运行时失败。
	if err := cfg.Validate(); err != nil {
		_ = client.Close()
		return nil, nil, fmt.Errorf("validate config after secret bootstrap: %w", err)
	}

	// SIMPLE 模式：启动时补齐各平台默认分组。
	// - anthropic/openai/gemini: 确保存在 <platform>-default
	// - antigravity: 仅要求存在 >=2 个未软删除分组（用于 claude/gemini 混合调度场景）
	if cfg.RunMode == config.RunModeSimple {
		seedCtx, seedCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer seedCancel()
		if err := ensureSimpleModeDefaultGroups(seedCtx, client); err != nil {
			_ = client.Close()
			return nil, nil, err
		}
		if err := ensureSimpleModeAdminConcurrency(seedCtx, client); err != nil {
			_ = client.Close()
			return nil, nil, err
		}
	}

	return client, db, nil
}
