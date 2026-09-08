package repository

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/ent/group"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// 本文件取代原 backend/migrations/ 下的 PostgreSQL 迁移体系（SQLite-only 硬分叉）。
//
// 背景：原项目用 228 个 PG SQL 迁移建表，其中约一半表从未纳入 ent schema
// （ops_*、usage_dashboard_*、channels、passkey_* 等纯原生 SQL 管理的表）。
// ent auto-migrate（client.Schema.Create）只负责 ent schema 覆盖的表，
// 本文件负责其余表的 SQLite 基线 DDL，以及原迁移中的种子数据。
//
// 类型映射约定（PG → SQLite）：
//   - BIGSERIAL PRIMARY KEY → INTEGER PRIMARY KEY AUTOINCREMENT
//   - TIMESTAMPTZ           → DATETIME（DEFAULT CURRENT_TIMESTAMP）
//   - DATE                  → TEXT（'YYYY-MM-DD'）
//   - JSONB / JSON          → TEXT
//   - BIGINT[] / TEXT[]     → TEXT（PG 数组字面量，由上层编码）
//   - DECIMAL/NUMERIC       → NUMERIC
//   - BYTEA                 → BLOB
//   - INET                  → TEXT
//   - BOOLEAN               → BOOLEAN（0/1）
//
// 有意省略的 PG 特性：
//   - plpgsql 触发器（如 usage_group_rollup_state 失效触发器）：SQLite 不支持，
//     对应失效逻辑需在 Go 层补齐（后续阶段处理）。
//   - jsonb_typeof / 正则（~）CHECK 约束：SQLite 无内建正则，相关约束直接省略。
//   - 纯历史迁移工件表（orphan_allowed_groups_audit、auth_identity_migration_reports、
//     billing_usage_entries、ops_retry_attempts、sora_* 等）不再创建：它们要么已被后续
//     迁移删除，要么只在一次性历史数据迁移中写入，运行时代码零引用。

// sqliteExtraSchemaSQL 包含所有非 ent 管理表的基线 DDL。
// 全部幂等（IF NOT EXISTS），可在每次启动时安全重放。
const sqliteExtraSchemaSQL = `
-- ========== 渠道（channels 域，原生 SQL 管理） ==========

CREATE TABLE IF NOT EXISTS channels (
    id                     INTEGER PRIMARY KEY AUTOINCREMENT,
    name                   TEXT NOT NULL,
    description            TEXT DEFAULT '',
    status                 TEXT NOT NULL DEFAULT 'active',
    model_mapping          TEXT DEFAULT '{}',
    billing_model_source   TEXT DEFAULT 'channel_mapped',
    restrict_models        BOOLEAN DEFAULT 0,
    features               TEXT NOT NULL DEFAULT '',
    apply_pricing_to_account_stats BOOLEAN NOT NULL DEFAULT 0,
    features_config        TEXT NOT NULL DEFAULT '{}',
    created_at             DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at             DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_channels_name ON channels (name);
CREATE INDEX IF NOT EXISTS idx_channels_status ON channels (status);

CREATE TABLE IF NOT EXISTS channel_groups (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id  INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    group_id    INTEGER NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_channel_groups_group_id ON channel_groups (group_id);
CREATE INDEX IF NOT EXISTS idx_channel_groups_channel_id ON channel_groups (channel_id);

CREATE TABLE IF NOT EXISTS channel_model_pricing (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id         INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    models             TEXT NOT NULL DEFAULT '[]',
    input_price        NUMERIC,
    output_price       NUMERIC,
    cache_write_price  NUMERIC,
    cache_write_1h_price NUMERIC,
    cache_read_price   NUMERIC,
    image_output_price NUMERIC,
    billing_mode       TEXT NOT NULL DEFAULT 'token',
    per_request_price  NUMERIC,
    platform           TEXT NOT NULL DEFAULT 'anthropic',
    image_input_price  NUMERIC,
    time_pricing       TEXT,
    fast_multiplier    NUMERIC,
    flex_multiplier    NUMERIC,
    max_reasoning_effort_multiplier NUMERIC,
    created_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (fast_multiplier IS NULL OR fast_multiplier > 0),
    CHECK (flex_multiplier IS NULL OR flex_multiplier > 0),
    CHECK (max_reasoning_effort_multiplier IS NULL OR max_reasoning_effort_multiplier > 0)
);
CREATE INDEX IF NOT EXISTS idx_channel_model_pricing_channel_id ON channel_model_pricing (channel_id);
CREATE INDEX IF NOT EXISTS idx_channel_model_pricing_platform ON channel_model_pricing (platform);

CREATE TABLE IF NOT EXISTS channel_pricing_intervals (
    id                     INTEGER PRIMARY KEY AUTOINCREMENT,
    pricing_id             INTEGER NOT NULL REFERENCES channel_model_pricing(id) ON DELETE CASCADE,
    min_tokens             INTEGER NOT NULL DEFAULT 0,
    max_tokens             INTEGER,
    tier_label             TEXT,
    input_price            NUMERIC,
    output_price           NUMERIC,
    cache_write_price      NUMERIC,
    cache_write_1h_price   NUMERIC,
    cache_read_price       NUMERIC,
    per_request_price      NUMERIC,
    sort_order             INTEGER NOT NULL DEFAULT 0,
    input_multiplier       NUMERIC,
    output_multiplier      NUMERIC,
    cache_write_multiplier NUMERIC,
    cache_read_multiplier  NUMERIC,
    created_at             DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at             DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (input_multiplier IS NULL OR input_multiplier > 0),
    CHECK (output_multiplier IS NULL OR output_multiplier > 0),
    CHECK (cache_write_multiplier IS NULL OR cache_write_multiplier > 0),
    CHECK (cache_read_multiplier IS NULL OR cache_read_multiplier > 0)
);
CREATE INDEX IF NOT EXISTS idx_channel_pricing_intervals_pricing_id ON channel_pricing_intervals (pricing_id);

CREATE TABLE IF NOT EXISTS channel_account_stats_pricing_rules (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id  INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    name        TEXT NOT NULL DEFAULT '',
    group_ids   TEXT NOT NULL DEFAULT '{}',
    account_ids TEXT NOT NULL DEFAULT '{}',
    sort_order  INTEGER NOT NULL DEFAULT 0,
    created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_cas_pricing_rules_channel_id ON channel_account_stats_pricing_rules(channel_id);

CREATE TABLE IF NOT EXISTS channel_account_stats_model_pricing (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_id            INTEGER NOT NULL REFERENCES channel_account_stats_pricing_rules(id) ON DELETE CASCADE,
    platform           TEXT NOT NULL DEFAULT '',
    models             TEXT NOT NULL DEFAULT '[]',
    billing_mode       TEXT NOT NULL DEFAULT 'token',
    input_price        NUMERIC,
    output_price       NUMERIC,
    cache_write_price  NUMERIC,
    cache_write_1h_price NUMERIC,
    cache_read_price   NUMERIC,
    image_output_price NUMERIC,
    per_request_price  NUMERIC,
    created_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_cas_model_pricing_rule_id ON channel_account_stats_model_pricing(rule_id);

CREATE TABLE IF NOT EXISTS channel_account_stats_pricing_intervals (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    pricing_id        INTEGER NOT NULL REFERENCES channel_account_stats_model_pricing(id) ON DELETE CASCADE,
    min_tokens        INTEGER NOT NULL DEFAULT 0,
    max_tokens        INTEGER,
    tier_label        TEXT,
    input_price       NUMERIC,
    output_price      NUMERIC,
    cache_write_price NUMERIC,
    cache_write_1h_price NUMERIC,
    cache_read_price  NUMERIC,
    per_request_price NUMERIC,
    sort_order        INTEGER NOT NULL DEFAULT 0,
    created_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_account_stats_pricing_intervals_pricing_id ON channel_account_stats_pricing_intervals (pricing_id);

-- ========== 渠道监控 ==========

CREATE TABLE IF NOT EXISTS channel_monitor_aggregation_watermark (
    id                   INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    last_aggregated_date TEXT,
    updated_at           DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS channel_monitor_v2_config (
    id                       INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    version                  INTEGER NOT NULL DEFAULT 1,
    enabled                  BOOLEAN NOT NULL DEFAULT 1,
    refresh_interval_seconds INTEGER NOT NULL DEFAULT 60
        CHECK (refresh_interval_seconds IN (60, 300)),
    platforms                TEXT NOT NULL DEFAULT '[{"platform":"anthropic","enabled":true,"models":[]},{"platform":"openai","enabled":true,"models":[]},{"platform":"grok","enabled":true,"models":[]},{"platform":"kiro","enabled":true,"models":[]},{"platform":"gemini","enabled":true,"models":[]},{"platform":"antigravity","enabled":true,"models":[]}]',
    group_ids                TEXT NOT NULL DEFAULT '{}',
    ignored_error_categories TEXT NOT NULL DEFAULT '{}',
    health_thresholds        TEXT NOT NULL DEFAULT '{"minimum_sample":50,"warning_error_rate":0.05,"critical_error_rate":0.20,"target_ttft_ms":3000,"warning_ttft_ms":8000,"critical_ttft_ms":20000,"warning_cache_rate":0,"critical_cache_rate":0,"error_weight":0.60,"ttft_weight":0.20,"cache_weight":0.20}',
    updated_by               INTEGER,
    updated_at               DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS channel_monitor_v2_metrics_1m (
    bucket_start               DATETIME NOT NULL,
    platform                   TEXT NOT NULL,
    group_id                   INTEGER NOT NULL DEFAULT 0,
    model                      TEXT NOT NULL,
    success_requests           INTEGER NOT NULL DEFAULT 0,
    error_requests             INTEGER NOT NULL DEFAULT 0,
    upstream_affected_requests INTEGER NOT NULL DEFAULT 0,
    upstream_attempt_count     INTEGER NOT NULL DEFAULT 0,
    input_tokens               INTEGER NOT NULL DEFAULT 0,
    output_tokens              INTEGER NOT NULL DEFAULT 0,
    cache_creation_tokens      INTEGER NOT NULL DEFAULT 0,
    cache_read_tokens          INTEGER NOT NULL DEFAULT 0,
    ttft_sum_ms                INTEGER NOT NULL DEFAULT 0,
    ttft_count                 INTEGER NOT NULL DEFAULT 0,
    duration_sum_ms            INTEGER NOT NULL DEFAULT 0,
    duration_count             INTEGER NOT NULL DEFAULT 0,
    computed_at                DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (bucket_start, platform, group_id, model)
);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_metrics_platform_time ON channel_monitor_v2_metrics_1m (platform, bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_metrics_group_time ON channel_monitor_v2_metrics_1m (group_id, bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_metrics_model_time ON channel_monitor_v2_metrics_1m (model, bucket_start DESC);

CREATE TABLE IF NOT EXISTS channel_monitor_v2_user_metrics_1m (
    bucket_start      DATETIME NOT NULL,
    platform          TEXT NOT NULL,
    group_id          INTEGER NOT NULL DEFAULT 0,
    model             TEXT NOT NULL,
    user_id           INTEGER NOT NULL,
    success_requests  INTEGER NOT NULL DEFAULT 0,
    error_requests    INTEGER NOT NULL DEFAULT 0,
    input_tokens      INTEGER NOT NULL DEFAULT 0,
    output_tokens     INTEGER NOT NULL DEFAULT 0,
    cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
    cache_read_tokens INTEGER NOT NULL DEFAULT 0,
    ttft_sum_ms       INTEGER NOT NULL DEFAULT 0,
    ttft_count        INTEGER NOT NULL DEFAULT 0,
    duration_sum_ms   INTEGER NOT NULL DEFAULT 0,
    duration_count    INTEGER NOT NULL DEFAULT 0,
    computed_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (bucket_start, platform, group_id, model, user_id)
);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_user_metrics_user_time ON channel_monitor_v2_user_metrics_1m (user_id, bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_user_metrics_time ON channel_monitor_v2_user_metrics_1m (bucket_start DESC);

CREATE TABLE IF NOT EXISTS channel_monitor_v2_latency_histograms_1m (
    bucket_start   DATETIME NOT NULL,
    platform       TEXT NOT NULL,
    group_id       INTEGER NOT NULL DEFAULT 0,
    model          TEXT NOT NULL,
    user_id        INTEGER NOT NULL DEFAULT 0,
    metric         TEXT NOT NULL CHECK (metric IN ('ttft', 'duration')),
    upper_bound_ms INTEGER NOT NULL,
    sample_count   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (bucket_start, platform, group_id, model, user_id, metric, upper_bound_ms)
);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_histograms_time ON channel_monitor_v2_latency_histograms_1m (bucket_start DESC, metric);

CREATE TABLE IF NOT EXISTS channel_monitor_v2_metrics_rollup (
    bucket_start               DATETIME NOT NULL,
    bucket_seconds             INTEGER NOT NULL CHECK (bucket_seconds IN (300, 3600, 43200, 86400)),
    platform                   TEXT NOT NULL,
    group_id                   INTEGER NOT NULL DEFAULT 0,
    model                      TEXT NOT NULL,
    success_requests           INTEGER NOT NULL DEFAULT 0,
    error_requests             INTEGER NOT NULL DEFAULT 0,
    upstream_affected_requests INTEGER NOT NULL DEFAULT 0,
    upstream_attempt_count     INTEGER NOT NULL DEFAULT 0,
    input_tokens               INTEGER NOT NULL DEFAULT 0,
    output_tokens              INTEGER NOT NULL DEFAULT 0,
    cache_creation_tokens      INTEGER NOT NULL DEFAULT 0,
    cache_read_tokens          INTEGER NOT NULL DEFAULT 0,
    ttft_sum_ms                INTEGER NOT NULL DEFAULT 0,
    ttft_count                 INTEGER NOT NULL DEFAULT 0,
    duration_sum_ms            INTEGER NOT NULL DEFAULT 0,
    duration_count             INTEGER NOT NULL DEFAULT 0,
    computed_at                DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (bucket_seconds, bucket_start, platform, group_id, model)
);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_metrics_rollup_platform_time ON channel_monitor_v2_metrics_rollup (bucket_seconds, platform, bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_metrics_rollup_group_time ON channel_monitor_v2_metrics_rollup (bucket_seconds, group_id, bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_metrics_rollup_model_time ON channel_monitor_v2_metrics_rollup (bucket_seconds, model, bucket_start DESC);

CREATE TABLE IF NOT EXISTS channel_monitor_v2_user_metrics_rollup (
    bucket_start          DATETIME NOT NULL,
    bucket_seconds        INTEGER NOT NULL CHECK (bucket_seconds IN (300, 3600, 43200, 86400)),
    platform              TEXT NOT NULL,
    group_id              INTEGER NOT NULL DEFAULT 0,
    model                 TEXT NOT NULL,
    user_id               INTEGER NOT NULL,
    success_requests      INTEGER NOT NULL DEFAULT 0,
    error_requests        INTEGER NOT NULL DEFAULT 0,
    input_tokens          INTEGER NOT NULL DEFAULT 0,
    output_tokens         INTEGER NOT NULL DEFAULT 0,
    cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
    cache_read_tokens     INTEGER NOT NULL DEFAULT 0,
    ttft_sum_ms           INTEGER NOT NULL DEFAULT 0,
    ttft_count            INTEGER NOT NULL DEFAULT 0,
    duration_sum_ms       INTEGER NOT NULL DEFAULT 0,
    duration_count        INTEGER NOT NULL DEFAULT 0,
    computed_at           DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (bucket_seconds, bucket_start, platform, group_id, model, user_id)
);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_user_rollup_user_time ON channel_monitor_v2_user_metrics_rollup (bucket_seconds, user_id, bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_user_rollup_time ON channel_monitor_v2_user_metrics_rollup (bucket_seconds, bucket_start DESC);

CREATE TABLE IF NOT EXISTS channel_monitor_v2_error_metrics_rollup (
    bucket_start      DATETIME NOT NULL,
    bucket_seconds    INTEGER NOT NULL CHECK (bucket_seconds IN (300, 3600, 43200, 86400)),
    platform          TEXT NOT NULL,
    group_id          INTEGER NOT NULL DEFAULT 0,
    model             TEXT NOT NULL,
    error_category    TEXT NOT NULL,
    taxonomy_version  INTEGER NOT NULL,
    error_requests    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (bucket_seconds, bucket_start, platform, group_id, model, error_category, taxonomy_version)
);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_errors_rollup_time ON channel_monitor_v2_error_metrics_rollup (bucket_seconds, bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_errors_rollup_category_time ON channel_monitor_v2_error_metrics_rollup (bucket_seconds, error_category, bucket_start DESC);

CREATE TABLE IF NOT EXISTS channel_monitor_v2_latency_histograms_rollup (
    bucket_start   DATETIME NOT NULL,
    bucket_seconds INTEGER NOT NULL CHECK (bucket_seconds IN (300, 3600, 43200, 86400)),
    platform       TEXT NOT NULL,
    group_id       INTEGER NOT NULL DEFAULT 0,
    model          TEXT NOT NULL,
    user_id        INTEGER NOT NULL DEFAULT 0,
    metric         TEXT NOT NULL CHECK (metric IN ('ttft', 'duration')),
    upper_bound_ms INTEGER NOT NULL,
    sample_count   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (bucket_seconds, bucket_start, platform, group_id, model, user_id, metric, upper_bound_ms)
);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_histograms_rollup_time ON channel_monitor_v2_latency_histograms_rollup (bucket_seconds, bucket_start DESC, metric);

CREATE TABLE IF NOT EXISTS channel_monitor_v2_error_metrics_1m (
    bucket_start      DATETIME NOT NULL,
    platform          TEXT NOT NULL,
    group_id          INTEGER NOT NULL DEFAULT 0,
    model             TEXT NOT NULL,
    error_category    TEXT NOT NULL,
    taxonomy_version  INTEGER NOT NULL,
    error_requests    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (bucket_start, platform, group_id, model, error_category, taxonomy_version)
);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_errors_time ON channel_monitor_v2_error_metrics_1m (bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_channel_monitor_v2_errors_category_time ON channel_monitor_v2_error_metrics_1m (error_category, bucket_start DESC);

CREATE TABLE IF NOT EXISTS channel_monitor_v2_watermarks (
    id                   INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    usage_coverage_start DATETIME,
    error_coverage_start DATETIME,
    data_through         DATETIME,
    last_successful_at   DATETIME,
    backfill_cursor      DATETIME,
    updated_at           DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ========== 用量看板聚合 ==========

CREATE TABLE IF NOT EXISTS usage_dashboard_aggregation_watermark (
    id                 INTEGER PRIMARY KEY,
    last_aggregated_at DATETIME NOT NULL DEFAULT '1970-01-01 00:00:00',
    updated_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS usage_dashboard_hourly (
    bucket_start          DATETIME PRIMARY KEY,
    total_requests        INTEGER NOT NULL DEFAULT 0,
    input_tokens          INTEGER NOT NULL DEFAULT 0,
    output_tokens         INTEGER NOT NULL DEFAULT 0,
    cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
    cache_read_tokens     INTEGER NOT NULL DEFAULT 0,
    total_cost            NUMERIC NOT NULL DEFAULT 0,
    actual_cost           NUMERIC NOT NULL DEFAULT 0,
    account_cost          NUMERIC NOT NULL DEFAULT 0,
    total_duration_ms     INTEGER NOT NULL DEFAULT 0,
    active_users          INTEGER NOT NULL DEFAULT 0,
    computed_at           DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_usage_dashboard_hourly_bucket_start ON usage_dashboard_hourly (bucket_start DESC);

CREATE TABLE IF NOT EXISTS usage_dashboard_hourly_users (
    bucket_start DATETIME NOT NULL,
    user_id      INTEGER NOT NULL,
    PRIMARY KEY (bucket_start, user_id)
);
CREATE INDEX IF NOT EXISTS idx_usage_dashboard_hourly_users_bucket_start ON usage_dashboard_hourly_users (bucket_start);

CREATE TABLE IF NOT EXISTS usage_dashboard_daily (
    bucket_date           TEXT PRIMARY KEY,
    total_requests        INTEGER NOT NULL DEFAULT 0,
    input_tokens          INTEGER NOT NULL DEFAULT 0,
    output_tokens         INTEGER NOT NULL DEFAULT 0,
    cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
    cache_read_tokens     INTEGER NOT NULL DEFAULT 0,
    total_cost            NUMERIC NOT NULL DEFAULT 0,
    actual_cost           NUMERIC NOT NULL DEFAULT 0,
    account_cost          NUMERIC NOT NULL DEFAULT 0,
    total_duration_ms     INTEGER NOT NULL DEFAULT 0,
    active_users          INTEGER NOT NULL DEFAULT 0,
    computed_at           DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_usage_dashboard_daily_bucket_date ON usage_dashboard_daily (bucket_date DESC);

CREATE TABLE IF NOT EXISTS usage_dashboard_daily_users (
    bucket_date TEXT NOT NULL,
    user_id     INTEGER NOT NULL,
    PRIMARY KEY (bucket_date, user_id)
);
CREATE INDEX IF NOT EXISTS idx_usage_dashboard_daily_users_bucket_date ON usage_dashboard_daily_users (bucket_date);

CREATE TABLE IF NOT EXISTS usage_group_daily_rollups (
    bucket_date TEXT NOT NULL,
    group_id    INTEGER NOT NULL,
    actual_cost NUMERIC NOT NULL DEFAULT 0,
    computed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (bucket_date, group_id)
);

CREATE TABLE IF NOT EXISTS usage_group_rollup_state (
    id            INTEGER PRIMARY KEY CHECK (id = 1),
    closed_before TEXT NOT NULL DEFAULT '1970-01-01',
    retained_from DATETIME NOT NULL DEFAULT '1970-01-01 00:00:00',
    timezone_name TEXT NOT NULL DEFAULT 'Asia/Shanghai',
    updated_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ========== 计费幂等 ==========

CREATE TABLE IF NOT EXISTS usage_billing_dedup (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id          TEXT NOT NULL,
    api_key_id          INTEGER NOT NULL,
    request_fingerprint TEXT NOT NULL,
    created_at          DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_usage_billing_dedup_request_api_key ON usage_billing_dedup (request_id, api_key_id);

CREATE TABLE IF NOT EXISTS usage_billing_dedup_archive (
    request_id          TEXT NOT NULL,
    api_key_id          INTEGER NOT NULL,
    request_fingerprint TEXT NOT NULL,
    created_at          DATETIME NOT NULL,
    archived_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (request_id, api_key_id)
);

-- usage_logs 表由 ent auto-migrate 创建；该唯一索引来自原 PG 迁移 027
-- （usage_logs 幂等约束），ent schema 未覆盖，在此补建。
-- 注意：ent 的 usage_logs.request_id 可空；SQLite 与 PG 的唯一索引都把 NULL 视为互不相同，语义一致。
CREATE UNIQUE INDEX IF NOT EXISTS idx_usage_logs_request_id_api_key_unique ON usage_logs (request_id, api_key_id);

-- ========== 调度 outbox ==========

CREATE TABLE IF NOT EXISTS scheduler_outbox (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT NOT NULL,
    account_id INTEGER,
    group_id   INTEGER,
    payload    TEXT,
    dedup_key  TEXT,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_scheduler_outbox_created_at ON scheduler_outbox (created_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_scheduler_outbox_pending_dedup_key
    ON scheduler_outbox (dedup_key)
    WHERE dedup_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS auth_cache_invalidation_outbox (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    cache_key      TEXT NOT NULL,
    created_at     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    available_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    delivery_stage INTEGER NOT NULL DEFAULT 0 CHECK (delivery_stage IN (0, 1)),
    attempts       INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error     TEXT,
    claimed_at     DATETIME,
    claimed_by     TEXT
);
CREATE INDEX IF NOT EXISTS idx_auth_cache_invalidation_outbox_available ON auth_cache_invalidation_outbox (available_at, id) WHERE claimed_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_auth_cache_invalidation_outbox_lease ON auth_cache_invalidation_outbox (claimed_at) WHERE claimed_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_auth_cache_invalidation_outbox_cache_key ON auth_cache_invalidation_outbox (cache_key);
CREATE INDEX IF NOT EXISTS idx_auth_cache_invalidation_outbox_created_at ON auth_cache_invalidation_outbox (created_at);

-- ========== 用户域（原生 SQL 管理） ==========

CREATE TABLE IF NOT EXISTS user_provider_default_grants (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id       INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    provider_type TEXT NOT NULL,
    grant_reason  TEXT NOT NULL DEFAULT 'first_bind',
    granted_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT user_provider_default_grants_provider_type_check
        CHECK (provider_type IN ('email', 'linuxdo', 'wechat', 'oidc', 'github', 'google', 'dingtalk')),
    CONSTRAINT user_provider_default_grants_reason_check
        CHECK (grant_reason IN ('signup', 'first_bind'))
);
CREATE UNIQUE INDEX IF NOT EXISTS user_provider_default_grants_user_provider_reason_key ON user_provider_default_grants (user_id, provider_type, grant_reason);
CREATE INDEX IF NOT EXISTS user_provider_default_grants_user_id_idx ON user_provider_default_grants (user_id);

CREATE TABLE IF NOT EXISTS user_avatars (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id          INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    storage_provider TEXT NOT NULL DEFAULT 'database',
    storage_key      TEXT NOT NULL DEFAULT '',
    url              TEXT NOT NULL DEFAULT '',
    content_type     TEXT NOT NULL DEFAULT '',
    byte_size        INTEGER NOT NULL DEFAULT 0,
    sha256           TEXT NOT NULL DEFAULT '',
    created_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS user_avatars_user_id_key ON user_avatars (user_id);

CREATE TABLE IF NOT EXISTS user_group_rate_multipliers (
    user_id         INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    group_id        INTEGER NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    rate_multiplier NUMERIC,
    rpm_override    INTEGER,
    created_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, group_id)
);
CREATE INDEX IF NOT EXISTS idx_user_group_rate_multipliers_group_id ON user_group_rate_multipliers(group_id);

CREATE TABLE IF NOT EXISTS user_affiliates (
    user_id            INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    aff_code           TEXT NOT NULL UNIQUE,
    inviter_id         INTEGER REFERENCES users(id) ON DELETE SET NULL,
    aff_count          INTEGER NOT NULL DEFAULT 0,
    aff_quota          NUMERIC NOT NULL DEFAULT 0,
    aff_history_quota  NUMERIC NOT NULL DEFAULT 0,
    aff_frozen_quota   NUMERIC NOT NULL DEFAULT 0,
    aff_rebate_rate_percent NUMERIC,
    aff_code_custom    BOOLEAN NOT NULL DEFAULT 0,
    created_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_user_affiliates_inviter_id ON user_affiliates(inviter_id);
CREATE INDEX IF NOT EXISTS idx_user_affiliates_aff_quota ON user_affiliates(aff_quota);
CREATE INDEX IF NOT EXISTS idx_user_affiliates_admin_settings ON user_affiliates (updated_at) WHERE aff_code_custom = 1 OR aff_rebate_rate_percent IS NOT NULL;

CREATE TABLE IF NOT EXISTS user_affiliate_ledger (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id            INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    action             TEXT NOT NULL,
    amount             NUMERIC NOT NULL,
    source_user_id     INTEGER REFERENCES users(id) ON DELETE SET NULL,
    frozen_until       DATETIME,
    source_order_id    INTEGER REFERENCES payment_orders(id) ON DELETE SET NULL,
    balance_after      NUMERIC,
    aff_quota_after    NUMERIC,
    aff_frozen_quota_after  NUMERIC,
    aff_history_quota_after NUMERIC,
    created_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_user_affiliate_ledger_user_id ON user_affiliate_ledger(user_id);
CREATE INDEX IF NOT EXISTS idx_user_affiliate_ledger_action ON user_affiliate_ledger(action);
CREATE INDEX IF NOT EXISTS idx_ual_frozen_thaw ON user_affiliate_ledger (user_id, frozen_until) WHERE frozen_until IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_user_affiliate_ledger_source_order_id ON user_affiliate_ledger(source_order_id) WHERE source_order_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_user_affiliate_ledger_rebate_lookup ON user_affiliate_ledger(action, source_order_id, user_id, source_user_id, created_at) WHERE action = 'accrue';

-- payment_audit_logs 表由 ent 管理；此唯一索引来自原迁移 131（不在 ent schema 中），
-- payment_fulfillment 的 ON CONFLICT (order_id, action) 依赖它。
CREATE UNIQUE INDEX IF NOT EXISTS idx_payment_audit_logs_order_action_uniq ON payment_audit_logs(order_id, action);

-- ========== Passkey ==========

CREATE TABLE IF NOT EXISTS passkey_credentials (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id         INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    credential_id   BLOB NOT NULL UNIQUE,
    name            TEXT NOT NULL DEFAULT 'Passkey',
    credential_data TEXT NOT NULL,
    last_used_at    DATETIME,
    created_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS passkey_credentials_user_id_idx ON passkey_credentials (user_id);
CREATE INDEX IF NOT EXISTS passkey_credentials_last_used_at_idx ON passkey_credentials (last_used_at);

CREATE TABLE IF NOT EXISTS passkey_user_handles (
    user_id     INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    user_handle BLOB NOT NULL UNIQUE,
    created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ========== 审计 / 日志 ==========

CREATE TABLE IF NOT EXISTS audit_logs (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    actor_user_id     INTEGER,
    actor_email       TEXT NOT NULL DEFAULT '',
    actor_role        TEXT NOT NULL DEFAULT '',
    auth_method       TEXT NOT NULL DEFAULT '',
    credential_masked TEXT NOT NULL DEFAULT '',
    action            TEXT NOT NULL DEFAULT '',
    method            TEXT NOT NULL DEFAULT '',
    path              TEXT NOT NULL DEFAULT '',
    request_id        TEXT NOT NULL DEFAULT '',
    client_ip         TEXT NOT NULL DEFAULT '',
    user_agent        TEXT NOT NULL DEFAULT '',
    request_body      TEXT NOT NULL DEFAULT '',
    status_code       INTEGER NOT NULL DEFAULT 0,
    latency_ms        INTEGER NOT NULL DEFAULT 0,
    extra             TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_audit_logs_created_at_id ON audit_logs (created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_audit_logs_actor_created ON audit_logs (actor_user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_audit_logs_action ON audit_logs (action);
CREATE INDEX IF NOT EXISTS idx_audit_logs_client_ip ON audit_logs (client_ip);

CREATE TABLE IF NOT EXISTS deleted_api_key_audits (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    key        TEXT NOT NULL,
    api_key_id INTEGER NOT NULL,
    user_id    INTEGER NOT NULL,
    key_name   TEXT NOT NULL DEFAULT '',
    deleted_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS deletedapikeyaudit_key ON deleted_api_key_audits (key);
CREATE INDEX IF NOT EXISTS deletedapikeyaudit_user_id ON deleted_api_key_audits (user_id);

CREATE TABLE IF NOT EXISTS content_moderation_logs (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id          TEXT NOT NULL DEFAULT '',
    user_id             INTEGER REFERENCES users(id) ON DELETE SET NULL,
    user_email          TEXT NOT NULL DEFAULT '',
    api_key_id          INTEGER REFERENCES api_keys(id) ON DELETE SET NULL,
    api_key_name        TEXT NOT NULL DEFAULT '',
    group_id            INTEGER REFERENCES groups(id) ON DELETE SET NULL,
    group_name          TEXT NOT NULL DEFAULT '',
    endpoint            TEXT NOT NULL DEFAULT '',
    provider            TEXT NOT NULL DEFAULT '',
    model               TEXT NOT NULL DEFAULT '',
    mode                TEXT NOT NULL DEFAULT '',
    action              TEXT NOT NULL DEFAULT '',
    flagged             BOOLEAN NOT NULL DEFAULT 0,
    highest_category    TEXT NOT NULL DEFAULT '',
    highest_score       NUMERIC NOT NULL DEFAULT 0,
    category_scores     TEXT NOT NULL DEFAULT '{}',
    threshold_snapshot  TEXT NOT NULL DEFAULT '{}',
    input_excerpt       TEXT NOT NULL DEFAULT '',
    upstream_latency_ms INTEGER,
    error               TEXT NOT NULL DEFAULT '',
    violation_count     INTEGER NOT NULL DEFAULT 0,
    auto_banned         BOOLEAN NOT NULL DEFAULT 0,
    email_sent          BOOLEAN NOT NULL DEFAULT 0,
    queue_delay_ms      INTEGER,
    matched_keyword     TEXT NOT NULL DEFAULT '',
    created_at          DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_content_moderation_logs_created_at ON content_moderation_logs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_content_moderation_logs_group_created_at ON content_moderation_logs(group_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_content_moderation_logs_flagged_created_at ON content_moderation_logs(flagged, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_content_moderation_logs_user_created_at ON content_moderation_logs(user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_content_moderation_logs_api_key_created_at ON content_moderation_logs(api_key_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_content_moderation_logs_endpoint_created_at ON content_moderation_logs(endpoint, created_at DESC);

-- ========== Prompt 审计 ==========

CREATE TABLE IF NOT EXISTS prompt_audit_jobs (
    id                    INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id            TEXT NOT NULL DEFAULT '',
    user_id               INTEGER REFERENCES users(id) ON DELETE SET NULL,
    username_snapshot     TEXT NOT NULL DEFAULT '',
    user_email_snapshot   TEXT NOT NULL DEFAULT '',
    api_key_id            INTEGER REFERENCES api_keys(id) ON DELETE SET NULL,
    api_key_name_snapshot TEXT NOT NULL DEFAULT '',
    group_id              INTEGER REFERENCES groups(id) ON DELETE SET NULL,
    group_name            TEXT NOT NULL DEFAULT '',
    provider              TEXT NOT NULL DEFAULT '',
    endpoint              TEXT NOT NULL DEFAULT '',
    protocol              TEXT NOT NULL DEFAULT '',
    model                 TEXT NOT NULL DEFAULT '',
    prompt_hash           TEXT NOT NULL DEFAULT '',
    redacted_preview      TEXT NOT NULL DEFAULT '',
    prompt_length         INTEGER NOT NULL DEFAULT 0,
    message_count         INTEGER NOT NULL DEFAULT 0,
    stage                 TEXT NOT NULL DEFAULT 'http',
    execution_mode        TEXT NOT NULL DEFAULT 'async_audit',
    config_version        INTEGER NOT NULL DEFAULT 1,
    status                TEXT NOT NULL DEFAULT 'staging',
    attempts              INTEGER NOT NULL DEFAULT 0,
    max_attempts          INTEGER NOT NULL DEFAULT 3,
    claim_version         INTEGER NOT NULL DEFAULT 0,
    next_attempt_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    processing_started_at DATETIME,
    processed_at          DATETIME,
    last_error_code       TEXT NOT NULL DEFAULT '',
    last_error_message    TEXT NOT NULL DEFAULT '',
    created_at            DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at            DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT chk_prompt_audit_jobs_status
        CHECK (status IN ('staging', 'queued', 'processing', 'retry', 'done', 'failed')),
    CONSTRAINT chk_prompt_audit_jobs_execution_mode
        CHECK (execution_mode IN ('async_audit', 'blocking')),
    CONSTRAINT chk_prompt_audit_jobs_nonnegative
        CHECK (
            attempts >= 0 AND max_attempts >= 0 AND claim_version >= 0 AND
            prompt_length >= 0 AND message_count >= 0 AND config_version >= 1
        )
);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_jobs_schedule ON prompt_audit_jobs(status, next_attempt_at, id);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_jobs_request ON prompt_audit_jobs(request_id);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_jobs_user_created ON prompt_audit_jobs(user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_jobs_api_key_created ON prompt_audit_jobs(api_key_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_jobs_group_created ON prompt_audit_jobs(group_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_jobs_prompt_hash ON prompt_audit_jobs(prompt_hash);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_jobs_created ON prompt_audit_jobs(created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS prompt_audit_events (
    id                    INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id                INTEGER NOT NULL REFERENCES prompt_audit_jobs(id) ON DELETE CASCADE,
    request_id            TEXT NOT NULL DEFAULT '',
    user_id               INTEGER REFERENCES users(id) ON DELETE SET NULL,
    username_snapshot     TEXT NOT NULL DEFAULT '',
    user_email_snapshot   TEXT NOT NULL DEFAULT '',
    api_key_id            INTEGER REFERENCES api_keys(id) ON DELETE SET NULL,
    api_key_name_snapshot TEXT NOT NULL DEFAULT '',
    group_id              INTEGER REFERENCES groups(id) ON DELETE SET NULL,
    group_name            TEXT NOT NULL DEFAULT '',
    provider              TEXT NOT NULL DEFAULT '',
    endpoint              TEXT NOT NULL DEFAULT '',
    protocol              TEXT NOT NULL DEFAULT '',
    model                 TEXT NOT NULL DEFAULT '',
    prompt_hash           TEXT NOT NULL DEFAULT '',
    redacted_preview      TEXT NOT NULL DEFAULT '',
    stage                 TEXT NOT NULL DEFAULT 'http',
    decision              TEXT NOT NULL DEFAULT 'pass',
    risk_level            TEXT NOT NULL DEFAULT 'low',
    action                TEXT NOT NULL DEFAULT 'Allow',
    categories            TEXT NOT NULL DEFAULT '[]',
    matched_scanners      TEXT NOT NULL DEFAULT '[]',
    scanner_scores        TEXT NOT NULL DEFAULT '{}',
    scanner_evidence      TEXT NOT NULL DEFAULT '{}',
    scanner_backend       TEXT NOT NULL DEFAULT 'qwen3guard-openai',
    scanner_version       TEXT NOT NULL DEFAULT '',
    guard_endpoint_id     TEXT NOT NULL DEFAULT '',
    policy_id             TEXT NOT NULL DEFAULT '',
    policy_version        INTEGER NOT NULL DEFAULT 0,
    config_version        INTEGER NOT NULL DEFAULT 1,
    chunk_total           INTEGER NOT NULL DEFAULT 0,
    latency_ms            INTEGER NOT NULL DEFAULT 0,
    full_prompt           TEXT NOT NULL DEFAULT '',
    created_at            DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT chk_prompt_audit_events_decision
        CHECK (decision IN ('pass', 'flag', 'critical')),
    CONSTRAINT chk_prompt_audit_events_risk_level
        CHECK (risk_level IN ('low', 'medium', 'high', 'critical')),
    CONSTRAINT chk_prompt_audit_events_action
        CHECK (action IN ('Allow', 'Warn', 'Block')),
    CONSTRAINT chk_prompt_audit_events_nonnegative
        CHECK (policy_version >= 0 AND config_version >= 1 AND chunk_total >= 0 AND latency_ms >= 0)
);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_events_job ON prompt_audit_events(job_id);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_events_request ON prompt_audit_events(request_id);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_events_decision_created ON prompt_audit_events(decision, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_events_risk_created ON prompt_audit_events(risk_level, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_events_user_created ON prompt_audit_events(user_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_events_api_key_created ON prompt_audit_events(api_key_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_events_group_created ON prompt_audit_events(group_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_events_prompt_hash ON prompt_audit_events(prompt_hash);
CREATE INDEX IF NOT EXISTS idx_prompt_audit_events_created ON prompt_audit_events(created_at DESC, id DESC);

-- ========== 定时测试 ==========

CREATE TABLE IF NOT EXISTS scheduled_test_plans (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id      INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    model_id        TEXT NOT NULL DEFAULT '',
    cron_expression TEXT NOT NULL DEFAULT '*/30 * * * *',
    enabled         BOOLEAN NOT NULL DEFAULT 1,
    max_results     INTEGER NOT NULL DEFAULT 50,
    auto_recover    BOOLEAN NOT NULL DEFAULT 0,
    last_run_at     DATETIME,
    next_run_at     DATETIME,
    created_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_stp_account_id ON scheduled_test_plans(account_id);
CREATE INDEX IF NOT EXISTS idx_stp_enabled_next_run ON scheduled_test_plans(enabled, next_run_at) WHERE enabled = 1;

CREATE TABLE IF NOT EXISTS scheduled_test_results (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    plan_id       INTEGER NOT NULL REFERENCES scheduled_test_plans(id) ON DELETE CASCADE,
    status        TEXT NOT NULL DEFAULT 'success',
    response_text TEXT NOT NULL DEFAULT '',
    error_message TEXT NOT NULL DEFAULT '',
    latency_ms    INTEGER NOT NULL DEFAULT 0,
    started_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_str_plan_created ON scheduled_test_results(plan_id, created_at DESC);

-- ========== Ops 监控 ==========

CREATE TABLE IF NOT EXISTS ops_error_logs (
    id                     INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id             TEXT,
    client_request_id      TEXT,
    user_id                INTEGER,
    api_key_id             INTEGER,
    account_id             INTEGER,
    group_id               INTEGER,
    client_ip              TEXT,
    platform               TEXT,
    model                  TEXT,
    request_path           TEXT,
    stream                 BOOLEAN NOT NULL DEFAULT 0,
    user_agent             TEXT,
    error_phase            TEXT NOT NULL,
    error_type             TEXT NOT NULL,
    severity               TEXT NOT NULL DEFAULT 'P2',
    status_code            INTEGER,
    is_business_limited    BOOLEAN NOT NULL DEFAULT 0,
    error_message          TEXT,
    error_body             TEXT,
    error_source           TEXT,
    error_owner            TEXT,
    account_status         TEXT,
    upstream_status_code   INTEGER,
    upstream_error_message TEXT,
    upstream_error_detail  TEXT,
    provider_error_code    TEXT,
    provider_error_type    TEXT,
    network_error_type     TEXT,
    retry_after_seconds    INTEGER,
    duration_ms            INTEGER,
    time_to_first_token_ms INTEGER,
    auth_latency_ms        INTEGER,
    routing_latency_ms     INTEGER,
    upstream_latency_ms    INTEGER,
    response_latency_ms    INTEGER,
    upstream_errors        TEXT,
    is_count_tokens        BOOLEAN NOT NULL DEFAULT 0,
    resolved               BOOLEAN NOT NULL DEFAULT 0,
    resolved_at            DATETIME,
    resolved_by_user_id    INTEGER,
    inbound_endpoint       TEXT,
    upstream_endpoint      TEXT,
    requested_model        TEXT,
    upstream_model         TEXT,
    request_type           INTEGER,
    attempted_key_prefix   TEXT,
    deleted_key_owner_user_id INTEGER,
    deleted_key_name       TEXT,
    api_key_prefix         TEXT,
    created_at             DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_ops_error_logs_created_at ON ops_error_logs (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_error_logs_platform_time ON ops_error_logs (platform, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_error_logs_group_time ON ops_error_logs (group_id, created_at DESC) WHERE group_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_ops_error_logs_account_time ON ops_error_logs (account_id, created_at DESC) WHERE account_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_ops_error_logs_status_time ON ops_error_logs (status_code, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_error_logs_phase_time ON ops_error_logs (error_phase, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_error_logs_type_time ON ops_error_logs (error_type, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_error_logs_request_id ON ops_error_logs (request_id);
CREATE INDEX IF NOT EXISTS idx_ops_error_logs_client_request_id ON ops_error_logs (client_request_id);
CREATE INDEX IF NOT EXISTS idx_ops_error_logs_is_count_tokens ON ops_error_logs(is_count_tokens) WHERE is_count_tokens = 1;
CREATE INDEX IF NOT EXISTS idx_ops_error_logs_resolved_time ON ops_error_logs (resolved, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_error_logs_unresolved_time ON ops_error_logs (created_at DESC) WHERE resolved = 0;

CREATE TABLE IF NOT EXISTS ops_system_metrics (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    window_minutes    INTEGER NOT NULL DEFAULT 1,
    platform          TEXT,
    group_id          INTEGER,
    success_count     INTEGER NOT NULL DEFAULT 0,
    error_count_total INTEGER NOT NULL DEFAULT 0,
    business_limited_count INTEGER NOT NULL DEFAULT 0,
    error_count_sla   INTEGER NOT NULL DEFAULT 0,
    upstream_error_count_excl_429_529 INTEGER NOT NULL DEFAULT 0,
    upstream_429_count INTEGER NOT NULL DEFAULT 0,
    upstream_529_count INTEGER NOT NULL DEFAULT 0,
    token_consumed    INTEGER NOT NULL DEFAULT 0,
    qps               REAL,
    tps               REAL,
    duration_p50_ms   INTEGER,
    duration_p90_ms   INTEGER,
    duration_p95_ms   INTEGER,
    duration_p99_ms   INTEGER,
    duration_avg_ms   REAL,
    duration_max_ms   INTEGER,
    ttft_p50_ms       INTEGER,
    ttft_p90_ms       INTEGER,
    ttft_p95_ms       INTEGER,
    ttft_p99_ms       INTEGER,
    ttft_avg_ms       REAL,
    ttft_max_ms       INTEGER,
    cpu_usage_percent REAL,
    memory_used_mb    INTEGER,
    memory_total_mb   INTEGER,
    memory_usage_percent REAL,
    db_ok             BOOLEAN,
    redis_ok          BOOLEAN,
    db_conn_active    INTEGER,
    db_conn_idle      INTEGER,
    db_conn_waiting   INTEGER,
    goroutine_count   INTEGER,
    concurrency_queue_depth INTEGER,
    redis_conn_total  INTEGER,
    redis_conn_idle   INTEGER,
    account_switch_count INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_ops_system_metrics_created_at ON ops_system_metrics (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_system_metrics_window_time ON ops_system_metrics (window_minutes, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_system_metrics_platform_time ON ops_system_metrics (platform, created_at DESC) WHERE platform IS NOT NULL AND platform <> '' AND group_id IS NULL;
CREATE INDEX IF NOT EXISTS idx_ops_system_metrics_group_time ON ops_system_metrics (group_id, created_at DESC) WHERE group_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS ops_job_heartbeats (
    job_name        TEXT PRIMARY KEY,
    last_run_at     DATETIME,
    last_success_at DATETIME,
    last_error_at   DATETIME,
    last_error      TEXT,
    last_duration_ms INTEGER,
    last_result     TEXT,
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS ops_alert_rules (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    name              TEXT NOT NULL,
    description       TEXT,
    enabled           BOOLEAN NOT NULL DEFAULT 1,
    severity          TEXT NOT NULL DEFAULT 'warning',
    metric_type       TEXT NOT NULL,
    operator          TEXT NOT NULL,
    threshold         REAL NOT NULL,
    window_minutes    INTEGER NOT NULL DEFAULT 5,
    sustained_minutes INTEGER NOT NULL DEFAULT 5,
    cooldown_minutes  INTEGER NOT NULL DEFAULT 10,
    filters           TEXT,
    notify_email      BOOLEAN NOT NULL DEFAULT 1,
    last_triggered_at DATETIME,
    created_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ops_alert_rules_name_unique ON ops_alert_rules (name);
CREATE INDEX IF NOT EXISTS idx_ops_alert_rules_enabled ON ops_alert_rules (enabled);

CREATE TABLE IF NOT EXISTS ops_alert_events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_id         INTEGER,
    severity        TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'firing',
    title           TEXT,
    description     TEXT,
    metric_value    REAL,
    threshold_value REAL,
    dimensions      TEXT,
    fired_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    resolved_at     DATETIME,
    email_sent      BOOLEAN NOT NULL DEFAULT 0,
    created_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_ops_alert_events_rule_status ON ops_alert_events (rule_id, status);
CREATE INDEX IF NOT EXISTS idx_ops_alert_events_fired_at ON ops_alert_events (fired_at DESC);

CREATE TABLE IF NOT EXISTS ops_alert_silences (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_id    INTEGER NOT NULL,
    platform   TEXT NOT NULL,
    group_id   INTEGER,
    region     TEXT,
    until      DATETIME NOT NULL,
    reason     TEXT,
    created_by INTEGER,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_ops_alert_silences_lookup ON ops_alert_silences (rule_id, platform, group_id, region, until);

CREATE TABLE IF NOT EXISTS ops_metrics_hourly (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    bucket_start      DATETIME NOT NULL,
    platform          TEXT,
    group_id          INTEGER,
    success_count     INTEGER NOT NULL DEFAULT 0,
    error_count_total INTEGER NOT NULL DEFAULT 0,
    business_limited_count INTEGER NOT NULL DEFAULT 0,
    error_count_sla   INTEGER NOT NULL DEFAULT 0,
    upstream_error_count_excl_429_529 INTEGER NOT NULL DEFAULT 0,
    upstream_429_count INTEGER NOT NULL DEFAULT 0,
    upstream_529_count INTEGER NOT NULL DEFAULT 0,
    token_consumed    INTEGER NOT NULL DEFAULT 0,
    duration_p50_ms   INTEGER,
    duration_p90_ms   INTEGER,
    duration_p95_ms   INTEGER,
    duration_p99_ms   INTEGER,
    ttft_p50_ms       INTEGER,
    ttft_p90_ms       INTEGER,
    ttft_p95_ms       INTEGER,
    ttft_p99_ms       INTEGER,
    duration_avg_ms   REAL,
    duration_max_ms   INTEGER,
    ttft_avg_ms       REAL,
    ttft_max_ms       INTEGER,
    ttft_sample_count INTEGER NOT NULL DEFAULT 0,
    computed_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ops_metrics_hourly_unique_dim ON ops_metrics_hourly ( bucket_start, COALESCE(platform, ''), COALESCE(group_id, 0) );
CREATE INDEX IF NOT EXISTS idx_ops_metrics_hourly_bucket ON ops_metrics_hourly (bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_ops_metrics_hourly_platform_bucket ON ops_metrics_hourly (platform, bucket_start DESC) WHERE platform IS NOT NULL AND platform <> '' AND group_id IS NULL;
CREATE INDEX IF NOT EXISTS idx_ops_metrics_hourly_group_bucket ON ops_metrics_hourly (group_id, bucket_start DESC) WHERE group_id IS NOT NULL AND group_id <> 0;

CREATE TABLE IF NOT EXISTS ops_metrics_daily (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    bucket_date       TEXT NOT NULL,
    platform          TEXT,
    group_id          INTEGER,
    success_count     INTEGER NOT NULL DEFAULT 0,
    error_count_total INTEGER NOT NULL DEFAULT 0,
    business_limited_count INTEGER NOT NULL DEFAULT 0,
    error_count_sla   INTEGER NOT NULL DEFAULT 0,
    upstream_error_count_excl_429_529 INTEGER NOT NULL DEFAULT 0,
    upstream_429_count INTEGER NOT NULL DEFAULT 0,
    upstream_529_count INTEGER NOT NULL DEFAULT 0,
    token_consumed    INTEGER NOT NULL DEFAULT 0,
    duration_p50_ms   INTEGER,
    duration_p90_ms   INTEGER,
    duration_p95_ms   INTEGER,
    duration_p99_ms   INTEGER,
    ttft_p50_ms       INTEGER,
    ttft_p90_ms       INTEGER,
    ttft_p95_ms       INTEGER,
    ttft_p99_ms       INTEGER,
    duration_avg_ms   REAL,
    duration_max_ms   INTEGER,
    ttft_avg_ms       REAL,
    ttft_max_ms       INTEGER,
    ttft_sample_count INTEGER NOT NULL DEFAULT 0,
    computed_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ops_metrics_daily_unique_dim ON ops_metrics_daily ( bucket_date, COALESCE(platform, ''), COALESCE(group_id, 0) );
CREATE INDEX IF NOT EXISTS idx_ops_metrics_daily_bucket ON ops_metrics_daily (bucket_date DESC);
CREATE INDEX IF NOT EXISTS idx_ops_metrics_daily_platform_bucket ON ops_metrics_daily (platform, bucket_date DESC) WHERE platform IS NOT NULL AND platform <> '' AND group_id IS NULL;
CREATE INDEX IF NOT EXISTS idx_ops_metrics_daily_group_bucket ON ops_metrics_daily (group_id, bucket_date DESC) WHERE group_id IS NOT NULL AND group_id <> 0;

CREATE TABLE IF NOT EXISTS ops_system_logs (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    level             TEXT NOT NULL,
    component         TEXT NOT NULL DEFAULT '',
    message           TEXT NOT NULL,
    request_id        TEXT,
    client_request_id TEXT,
    user_id           INTEGER,
    account_id        INTEGER,
    platform          TEXT,
    model             TEXT,
    api_key_id        INTEGER,
    host              TEXT,
    extra             TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_ops_system_logs_created_at_id ON ops_system_logs (created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_ops_system_logs_level_created_at ON ops_system_logs (level, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_system_logs_component_created_at ON ops_system_logs (component, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_system_logs_request_id ON ops_system_logs (request_id);
CREATE INDEX IF NOT EXISTS idx_ops_system_logs_client_request_id ON ops_system_logs (client_request_id);
CREATE INDEX IF NOT EXISTS idx_ops_system_logs_user_id_created_at ON ops_system_logs (user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_system_logs_account_id_created_at ON ops_system_logs (account_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_system_logs_platform_model_created_at ON ops_system_logs (platform, model, created_at DESC);

CREATE TABLE IF NOT EXISTS ops_system_log_cleanup_audits (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    operator_id  INTEGER NOT NULL,
    conditions   TEXT NOT NULL DEFAULT '{}',
    deleted_rows INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_ops_system_log_cleanup_audits_created_at ON ops_system_log_cleanup_audits (created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS ops_ingress_reject_aggregates (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    bucket_start  DATETIME NOT NULL,
    reject_reason TEXT NOT NULL,
    route_family  TEXT NOT NULL,
    protocol      TEXT NOT NULL,
    client_ip     TEXT NOT NULL,
    user_id       INTEGER NOT NULL DEFAULT 0,
    api_key_id    INTEGER NOT NULL DEFAULT 0,
    request_count INTEGER NOT NULL DEFAULT 0,
    first_seen    DATETIME NOT NULL,
    last_seen     DATETIME NOT NULL,
    created_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT ops_ingress_reject_aggregates_dimensions_unique UNIQUE
        (bucket_start, reject_reason, route_family, protocol, client_ip, user_id, api_key_id)
);
CREATE INDEX IF NOT EXISTS idx_ops_ingress_reject_aggregates_bucket ON ops_ingress_reject_aggregates (bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_ops_ingress_reject_aggregates_reason_bucket ON ops_ingress_reject_aggregates (reject_reason, bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_ops_ingress_reject_aggregates_ip_bucket ON ops_ingress_reject_aggregates (client_ip, bucket_start DESC);

-- ========== 插件系统（原迁移 229 / 230，原生 SQL 管理，非 ent） ==========
-- 最终形态已含 230 的 artifact_data 列（BLOB 对应 BYTEA）。

CREATE TABLE IF NOT EXISTS sub2api_plugin_installations (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    plugin_key       TEXT NOT NULL UNIQUE,
    name             TEXT NOT NULL,
    version          TEXT NOT NULL,
    description      TEXT NOT NULL DEFAULT '',
    author           TEXT NOT NULL DEFAULT '',
    manifest         TEXT NOT NULL DEFAULT '{}',
    artifact_data    BLOB,
    artifact_path    TEXT NOT NULL,
    install_path     TEXT NOT NULL,
    binary_path      TEXT NOT NULL,
    binary_sha256    TEXT NOT NULL,
    signature_status TEXT NOT NULL DEFAULT 'unsigned',
    state            TEXT NOT NULL DEFAULT 'disabled',
    config_encrypted TEXT NOT NULL DEFAULT '',
    last_error       TEXT NOT NULL DEFAULT '',
    installed_by     INTEGER REFERENCES users(id) ON DELETE SET NULL,
    installed_at     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    enabled_at       DATETIME,
    updated_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT sub2api_plugin_installations_state_check
        CHECK (state IN ('disabled', 'starting', 'enabled', 'error', 'incompatible')),
    CONSTRAINT sub2api_plugin_installations_signature_status_check
        CHECK (signature_status IN ('trusted', 'unsigned'))
);

CREATE TABLE IF NOT EXISTS sub2api_plugin_bindings (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    plugin_id       INTEGER NOT NULL REFERENCES sub2api_plugin_installations(id) ON DELETE CASCADE,
    capability      TEXT NOT NULL,
    platform        TEXT NOT NULL,
    account_type    TEXT NOT NULL,
    enabled         BOOLEAN NOT NULL DEFAULT 0,
    rollout_percent INTEGER NOT NULL DEFAULT 100,
    created_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT sub2api_plugin_bindings_rollout_check CHECK (rollout_percent BETWEEN 0 AND 100),
    CONSTRAINT sub2api_plugin_bindings_scope_unique UNIQUE (plugin_id, capability, platform, account_type)
);
CREATE INDEX IF NOT EXISTS idx_sub2api_plugin_bindings_plugin_id
    ON sub2api_plugin_bindings(plugin_id);
CREATE INDEX IF NOT EXISTS idx_sub2api_plugin_bindings_enabled_scope
    ON sub2api_plugin_bindings(platform, account_type, capability)
    WHERE enabled = 1;
CREATE UNIQUE INDEX IF NOT EXISTS idx_sub2api_plugin_bindings_one_enabled_scope
    ON sub2api_plugin_bindings(capability, platform, account_type)
    WHERE enabled = 1;
`

// sqliteSeedSQL 为单行水位/配置表写入初始行（幂等）。
// 对应原迁移：126 / 194 / 034 / 222 的单行表种子。
const sqliteSeedSQL = `
INSERT OR IGNORE INTO channel_monitor_aggregation_watermark (id) VALUES (1);
INSERT OR IGNORE INTO channel_monitor_v2_config (id) VALUES (1);
INSERT OR IGNORE INTO channel_monitor_v2_watermarks (id) VALUES (1);
INSERT OR IGNORE INTO usage_dashboard_aggregation_watermark (id) VALUES (1);
INSERT OR IGNORE INTO usage_group_rollup_state (id, closed_before, retained_from, timezone_name)
VALUES (1, '1970-01-01', '1970-01-01 00:00:00', 'Asia/Shanghai');
`

// opsAlertRuleSeed 对应原迁移 033 的内置告警规则种子。
type opsAlertRuleSeed struct {
	Name, Description, MetricType, Operator, Severity string
	Threshold                                         float64
	WindowMinutes, SustainedMinutes, CooldownMinutes  int
}

var defaultOpsAlertRuleSeeds = []opsAlertRuleSeed{
	{"错误率过高", "当错误率超过 5% 且持续 5 分钟时触发告警", "error_rate", ">", "P1", 5.0, 5, 5, 20},
	{"成功率过低", "当成功率低于 95% 且持续 5 分钟时触发告警（服务可用性下降）", "success_rate", "<", "P0", 95.0, 5, 5, 15},
	{"P99延迟过高", "当 P99 延迟超过 3000ms 且持续 10 分钟时触发告警", "p99_latency_ms", ">", "P2", 3000.0, 5, 10, 30},
	{"P95延迟过高", "当 P95 延迟超过 2000ms 且持续 10 分钟时触发告警", "p95_latency_ms", ">", "P2", 2000.0, 5, 10, 30},
	{"CPU使用率过高", "当 CPU 使用率超过 85% 且持续 10 分钟时触发告警", "cpu_usage_percent", ">", "P2", 85.0, 5, 10, 30},
	{"内存使用率过高", "当内存使用率超过 90% 且持续 10 分钟时触发告警（可能导致 OOM）", "memory_usage_percent", ">", "P1", 90.0, 5, 10, 20},
	{"并发队列积压", "当并发队列深度超过 100 且持续 5 分钟时触发告警（系统处理能力不足）", "concurrency_queue_depth", ">", "P1", 100.0, 5, 5, 20},
	{"错误率极高", "当错误率超过 20% 且持续 1 分钟时触发告警（服务严重异常）", "error_rate", ">", "P0", 20.0, 1, 1, 15},
}

// monitorTemplateSeed 对应原迁移 129 / 139 的内置渠道监控请求模板种子。
type monitorTemplateSeed struct {
	Name, Provider, APIMode, Description string
	ExtraHeaders                         string
	BodyOverrideMode                     string
	BodyOverride                         *string
}

func strPtr(s string) *string { return &s }

var defaultMonitorTemplateSeeds = []monitorTemplateSeed{
	{
		Name:     "Claude Code 伪装",
		Provider: "anthropic",
		APIMode:  "chat_completions",
		Description: "完整模拟 Claude Code 2.1.114 客户端：UA + anthropic-beta + system + metadata.user_id 全部对齐，" +
			"绕过 Anthropic 上游 'Claude Code only' 限制（如 Max 套餐）。",
		ExtraHeaders: `{
  "User-Agent": "claude-cli/2.1.114 (external, sdk-cli)",
  "X-App": "cli",
  "anthropic-version": "2023-06-01",
  "anthropic-beta": "claude-code-20250219,interleaved-thinking-2025-05-14,context-management-2025-06-27,prompt-caching-scope-2026-01-05,advisor-tool-2026-03-01",
  "anthropic-dangerous-direct-browser-access": "true"
}`,
		BodyOverrideMode: "merge",
		BodyOverride: strPtr(`{
  "system": [
    {
      "type": "text",
      "text": "You are Claude Code, Anthropic's official CLI for Claude."
    }
  ],
  "metadata": {
    "user_id": "user_0000000000000000000000000000000000000000000000000000000000000000_account_00000000-0000-0000-0000-000000000000_session_00000000-0000-0000-0000-000000000000"
  }
}`),
	},
	{
		Name:             "OpenAI Compatible 默认检测",
		Provider:         "openai",
		APIMode:          "chat_completions",
		Description:      "适用于大多数 OpenAI-compatible 上游：POST /v1/chat/completions，后端自动生成 messages 数学 challenge。",
		ExtraHeaders:     "{}",
		BodyOverrideMode: "off",
	},
	{
		Name:             "OpenAI Compatible 低 token 检测",
		Provider:         "openai",
		APIMode:          "chat_completions",
		Description:      "仍走 /v1/chat/completions，仅把 max_tokens 调低；model/messages/stream 由后端保护，避免误伤 challenge。",
		ExtraHeaders:     "{}",
		BodyOverrideMode: "merge",
		BodyOverride:     strPtr(`{"max_tokens": 20}`),
	},
	{
		Name:             "OpenAI Responses / 本站自检",
		Provider:         "openai",
		APIMode:          "responses",
		Description:      "适用于本站或原生 Responses API：POST /v1/responses，默认 payload 自动带 instructions 与 input，避免 Instructions are required。",
		ExtraHeaders:     "{}",
		BodyOverrideMode: "off",
	},
	{
		Name:             "OpenAI Responses 低 token 检测",
		Provider:         "openai",
		APIMode:          "responses",
		Description:      "仍走 /v1/responses，仅把 max_output_tokens 调低；instructions/input/model/stream 由后端保护。",
		ExtraHeaders:     "{}",
		BodyOverrideMode: "merge",
		BodyOverride:     strPtr(`{"max_output_tokens": 20}`),
	},
}

// execSQLScript 逐条执行以分号分隔的 SQL 脚本。
// modernc.org/sqlite 不保证单条 Exec 执行多语句，这里显式拆分。
// 注意：脚本内不允许出现含分号的字符串字面量（当前 DDL/种子满足该约束）。
func execSQLScript(ctx context.Context, db *sql.DB, script string) error {
	for _, stmt := range strings.Split(script, ";") {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("exec bootstrap statement failed: %w\nstatement: %s", err, stmt)
		}
	}
	return nil
}

// applySQLiteSchemaBootstrap 创建 ent schema 未覆盖的表与索引（幂等）。
func applySQLiteSchemaBootstrap(ctx context.Context, db *sql.DB) error {
	if err := execSQLScript(ctx, db, sqliteExtraSchemaSQL); err != nil {
		return err
	}
	return execSQLScript(ctx, db, sqliteSeedSQL)
}

// seedSQLiteData 写入需要动态值的种子数据（幂等）：
//   - 内置告警规则（原迁移 033）
//   - 内置渠道监控请求模板（原迁移 129 / 139）
func seedSQLiteData(ctx context.Context, db *sql.DB) error {
	for _, rule := range defaultOpsAlertRuleSeeds {
		if _, err := db.ExecContext(ctx, `
			INSERT INTO ops_alert_rules (
				name, description, enabled, metric_type, operator, threshold,
				window_minutes, sustained_minutes, severity, notify_email, cooldown_minutes
			) VALUES ($1, $2, 1, $3, $4, $5, $6, $7, $8, 1, $9)
			ON CONFLICT (name) DO NOTHING`,
			rule.Name, rule.Description, rule.MetricType, rule.Operator, rule.Threshold,
			rule.WindowMinutes, rule.SustainedMinutes, rule.Severity, rule.CooldownMinutes,
		); err != nil {
			return fmt.Errorf("seed ops alert rule %q: %w", rule.Name, err)
		}
	}

	now := time.Now()
	for _, tpl := range defaultMonitorTemplateSeeds {
		if _, err := db.ExecContext(ctx, `
			INSERT INTO channel_monitor_request_templates (
				name, provider, api_mode, description, extra_headers,
				body_override_mode, body_override, created_at, updated_at
			)
			SELECT $1, $2, $3, $4, $5, $6, $7, $8, $8
			WHERE NOT EXISTS (
				SELECT 1 FROM channel_monitor_request_templates
				WHERE provider = $2 AND name = $1
			)`,
			tpl.Name, tpl.Provider, tpl.APIMode, tpl.Description, tpl.ExtraHeaders,
			tpl.BodyOverrideMode, tpl.BodyOverride, now,
		); err != nil {
			return fmt.Errorf("seed monitor template %q: %w", tpl.Name, err)
		}
	}
	return nil
}

// ensureDefaultGroup 对应原迁移 008：全新安装时补一个 'default' 分组（幂等）。
func ensureDefaultGroup(ctx context.Context, client *dbent.Client) error {
	count, err := client.Group.Query().Count(ctx)
	if err != nil {
		return fmt.Errorf("count groups: %w", err)
	}
	if count > 0 {
		return nil
	}
	exists, err := client.Group.Query().Where(group.NameEQ("default")).Exist(ctx)
	if err != nil {
		return fmt.Errorf("check default group: %w", err)
	}
	if exists {
		return nil
	}
	_, err = client.Group.Create().
		SetName("default").
		SetDescription("Default group").
		SetPlatform(service.PlatformAnthropic).
		SetStatus(service.StatusActive).
		SetSubscriptionType(service.SubscriptionTypeStandard).
		SetRateMultiplier(1.0).
		SetIsExclusive(false).
		Save(ctx)
	if err != nil {
		if dbent.IsConstraintError(err) {
			return nil
		}
		return fmt.Errorf("create default group: %w", err)
	}
	return nil
}
