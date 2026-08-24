package repository

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// opsPreaggPercentileContSelect 生成 percentile_cont(p) 的 SQLite 模拟 SELECT 表达式。
// 输入 CTE 需含列 v（值）、rn（分区内按 v 升序的 ROW_NUMBER）、n（分区行数）。
// PG percentile_cont(p) 取 0 基位置 p*(n-1) 并对相邻两行线性插值；n=0 时分区不存在，
// 条件聚合结果为 NULL，与 PG FILTER 后空集语义一致。
func opsPreaggPercentileContSelect(p float64, alias string) string {
	pos := fmt.Sprintf("%g*(n-1)", p)
	return "MAX(CASE WHEN rn = CAST(" + pos + " AS INTEGER)+1 THEN v END)" +
		" + (MAX(CASE WHEN rn = MIN(CAST(" + pos + " AS INTEGER)+2, n) THEN v END)" +
		" - MAX(CASE WHEN rn = CAST(" + pos + " AS INTEGER)+1 THEN v END))" +
		" * (" + pos + " - CAST(" + pos + " AS INTEGER)) AS " + alias
}

// buildOpsHourlyUpsertSQL 按维度级别生成 hourly 聚合 upsert SQL。
// 原 PG 实现用 GROUPING SETS 一次产出 overall/platform/group 三个粒度；
// SQLite 不支持 GROUPING SETS，改为每个粒度一条 INSERT（level 0/1/2）。
func buildOpsHourlyUpsertSQL(level int) string {
	// dims 为除 bucket_start 外的分组列（usage/error 两侧列名一致）。
	var dims []string
	switch level {
	case 1:
		dims = []string{"platform"}
	case 2:
		dims = []string{"platform", "group_id"}
	}

	partition := "bucket_start"
	dimSelect := ""
	dimSelectU := ""
	dimGroupBy := ""
	dimGroupByU := ""
	if len(dims) > 0 {
		joined := strings.Join(dims, ", ")
		partition += ", " + joined
		dimSelect = ", " + joined
		dimGroupBy = ", " + joined
		for _, dim := range dims {
			dimSelectU += ", u." + dim
			dimGroupByU += ", u." + dim
		}
	}
	// error 侧分组列：platform 归一化为 'unknown'（原 error_base 的 COALESCE 语义）。
	errorDimSelect := ""
	if len(dims) > 0 {
		errorDimSelect = "\n    COALESCE(platform, 'unknown') AS platform,"
		if level == 2 {
			errorDimSelect += "\n    group_id,"
		}
	}

	// 组级：排除 group_id 为 NULL 的 error 行（对应原 HAVING GROUPING(group_id)=1 OR group_id IS NOT NULL）。
	errorHaving := ""
	if level == 2 {
		errorHaving = "\n  HAVING group_id IS NOT NULL"
	}

	dPctJoin := "u.bucket_start = d.bucket_start"
	tPctJoin := "u.bucket_start = t.bucket_start"
	for _, dim := range dims {
		dPctJoin += " AND u." + dim + " = d." + dim
		tPctJoin += " AND u." + dim + " = t." + dim
	}

	platformExpr := "NULL"
	groupExpr := "NULL"
	if level >= 1 {
		platformExpr = "NULLIF(platform, '')"
	}
	if level >= 2 {
		groupExpr = "group_id"
	}

	return `
WITH usage_base AS (
  SELECT
    strftime('%Y-%m-%d %H:00:00', substr(ul.created_at, 1, 19)) AS bucket_start,
    g.platform AS platform,
    ul.group_id AS group_id,
    ul.duration_ms AS duration_ms,
    ul.first_token_ms AS first_token_ms,
    (ul.input_tokens + ul.output_tokens + ul.cache_creation_tokens + ul.cache_read_tokens) AS tokens
  FROM usage_logs ul
  JOIN groups g ON g.id = ul.group_id
  WHERE ul.created_at >= $1 AND ul.created_at < $2
),
d_rank AS (
  SELECT bucket_start` + dimSelect + `, duration_ms AS v,
         ROW_NUMBER() OVER (PARTITION BY ` + partition + ` ORDER BY duration_ms) AS rn,
         COUNT(*) OVER (PARTITION BY ` + partition + `) AS n
  FROM usage_base
  WHERE duration_ms IS NOT NULL
),
d_pct AS (
  SELECT bucket_start` + dimSelect + `,
         ` + opsPreaggPercentileContSelect(0.50, "p50") + `,
         ` + opsPreaggPercentileContSelect(0.90, "p90") + `,
         ` + opsPreaggPercentileContSelect(0.95, "p95") + `,
         ` + opsPreaggPercentileContSelect(0.99, "p99") + `
  FROM d_rank
  GROUP BY bucket_start` + dimGroupBy + `
),
t_rank AS (
  SELECT bucket_start` + dimSelect + `, first_token_ms AS v,
         ROW_NUMBER() OVER (PARTITION BY ` + partition + ` ORDER BY first_token_ms) AS rn,
         COUNT(*) OVER (PARTITION BY ` + partition + `) AS n
  FROM usage_base
  WHERE first_token_ms IS NOT NULL
),
t_pct AS (
  SELECT bucket_start` + dimSelect + `,
         ` + opsPreaggPercentileContSelect(0.50, "p50") + `,
         ` + opsPreaggPercentileContSelect(0.90, "p90") + `,
         ` + opsPreaggPercentileContSelect(0.95, "p95") + `,
         ` + opsPreaggPercentileContSelect(0.99, "p99") + `
  FROM t_rank
  GROUP BY bucket_start` + dimGroupBy + `
),
usage_agg AS (
  SELECT
    u.bucket_start` + dimSelectU + `,
    COUNT(*) AS success_count,
    COUNT(u.first_token_ms) AS ttft_sample_count,
    COALESCE(SUM(u.tokens), 0) AS token_consumed,
    d.p50 AS duration_p50_ms,
    d.p90 AS duration_p90_ms,
    d.p95 AS duration_p95_ms,
    d.p99 AS duration_p99_ms,
    AVG(u.duration_ms) AS duration_avg_ms,
    MAX(u.duration_ms) AS duration_max_ms,
    t.p50 AS ttft_p50_ms,
    t.p90 AS ttft_p90_ms,
    t.p95 AS ttft_p95_ms,
    t.p99 AS ttft_p99_ms,
    AVG(u.first_token_ms) AS ttft_avg_ms,
    MAX(u.first_token_ms) AS ttft_max_ms
  FROM usage_base u
  LEFT JOIN d_pct d ON ` + dPctJoin + `
  LEFT JOIN t_pct t ON ` + tPctJoin + `
  GROUP BY u.bucket_start` + dimGroupByU + `
),
error_agg AS (
  SELECT
    strftime('%Y-%m-%d %H:00:00', substr(created_at, 1, 19)) AS bucket_start,` + errorDimSelect + `
    COUNT(*) FILTER (WHERE COALESCE(status_code, 0) >= 400) AS error_count_total,
    COUNT(*) FILTER (WHERE COALESCE(status_code, 0) >= 400 AND is_business_limited) AS business_limited_count,
    COUNT(*) FILTER (WHERE COALESCE(status_code, 0) >= 400 AND NOT is_business_limited) AS error_count_sla,
    COUNT(*) FILTER (WHERE error_owner = 'provider' AND NOT is_business_limited AND COALESCE(upstream_status_code, status_code, 0) NOT IN (429, 529)) AS upstream_error_count_excl_429_529,
    COUNT(*) FILTER (WHERE error_owner = 'provider' AND NOT is_business_limited AND COALESCE(upstream_status_code, status_code, 0) = 429) AS upstream_429_count,
    COUNT(*) FILTER (WHERE error_owner = 'provider' AND NOT is_business_limited AND COALESCE(upstream_status_code, status_code, 0) = 529) AS upstream_529_count
  FROM ops_error_logs
  -- Exclude count_tokens requests from error metrics as they are informational probes
  WHERE created_at >= $1 AND created_at < $2
    AND is_count_tokens = FALSE
  GROUP BY bucket_start` + dimGroupBy + errorHaving + `
),
combined AS (
  -- SQLite 无 FULL OUTER JOIN：UNION ALL 后按键再聚合，语义等价。
  SELECT bucket_start` + dimSelect + `,
         SUM(success_count) AS success_count,
         SUM(ttft_sample_count) AS ttft_sample_count,
         SUM(token_consumed) AS token_consumed,
         MAX(duration_p50_ms) AS duration_p50_ms,
         MAX(duration_p90_ms) AS duration_p90_ms,
         MAX(duration_p95_ms) AS duration_p95_ms,
         MAX(duration_p99_ms) AS duration_p99_ms,
         MAX(duration_avg_ms) AS duration_avg_ms,
         MAX(duration_max_ms) AS duration_max_ms,
         MAX(ttft_p50_ms) AS ttft_p50_ms,
         MAX(ttft_p90_ms) AS ttft_p90_ms,
         MAX(ttft_p95_ms) AS ttft_p95_ms,
         MAX(ttft_p99_ms) AS ttft_p99_ms,
         MAX(ttft_avg_ms) AS ttft_avg_ms,
         MAX(ttft_max_ms) AS ttft_max_ms,
         SUM(error_count_total) AS error_count_total,
         SUM(business_limited_count) AS business_limited_count,
         SUM(error_count_sla) AS error_count_sla,
         SUM(upstream_error_count_excl_429_529) AS upstream_error_count_excl_429_529,
         SUM(upstream_429_count) AS upstream_429_count,
         SUM(upstream_529_count) AS upstream_529_count
  FROM (
    SELECT bucket_start` + dimSelect + `,
           success_count, ttft_sample_count, token_consumed,
           duration_p50_ms, duration_p90_ms, duration_p95_ms, duration_p99_ms,
           duration_avg_ms, duration_max_ms,
           ttft_p50_ms, ttft_p90_ms, ttft_p95_ms, ttft_p99_ms,
           ttft_avg_ms, ttft_max_ms,
           0 AS error_count_total, 0 AS business_limited_count, 0 AS error_count_sla,
           0 AS upstream_error_count_excl_429_529, 0 AS upstream_429_count, 0 AS upstream_529_count
    FROM usage_agg
    UNION ALL
    SELECT bucket_start` + dimSelect + `,
           0, 0, 0,
           NULL, NULL, NULL, NULL, NULL, NULL,
           NULL, NULL, NULL, NULL, NULL, NULL,
           error_count_total, business_limited_count, error_count_sla,
           upstream_error_count_excl_429_529, upstream_429_count, upstream_529_count
    FROM error_agg
  )
  GROUP BY bucket_start` + dimGroupBy + `
)
INSERT INTO ops_metrics_hourly (
  bucket_start,
  platform,
  group_id,
  success_count,
  ttft_sample_count,
  error_count_total,
  business_limited_count,
  error_count_sla,
  upstream_error_count_excl_429_529,
  upstream_429_count,
  upstream_529_count,
  token_consumed,
  duration_p50_ms,
  duration_p90_ms,
  duration_p95_ms,
  duration_p99_ms,
  duration_avg_ms,
  duration_max_ms,
  ttft_p50_ms,
  ttft_p90_ms,
  ttft_p95_ms,
  ttft_p99_ms,
  ttft_avg_ms,
  ttft_max_ms,
  computed_at
)
SELECT
  bucket_start,
  ` + platformExpr + ` AS platform,
  ` + groupExpr + ` AS group_id,
  success_count,
  ttft_sample_count,
  error_count_total,
  business_limited_count,
  error_count_sla,
  upstream_error_count_excl_429_529,
  upstream_429_count,
  upstream_529_count,
  token_consumed,
  CAST(ROUND(duration_p50_ms) AS INTEGER),
  CAST(ROUND(duration_p90_ms) AS INTEGER),
  CAST(ROUND(duration_p95_ms) AS INTEGER),
  CAST(ROUND(duration_p99_ms) AS INTEGER),
  duration_avg_ms,
  CAST(ROUND(duration_max_ms) AS INTEGER),
  CAST(ROUND(ttft_p50_ms) AS INTEGER),
  CAST(ROUND(ttft_p90_ms) AS INTEGER),
  CAST(ROUND(ttft_p95_ms) AS INTEGER),
  CAST(ROUND(ttft_p99_ms) AS INTEGER),
  ttft_avg_ms,
  CAST(ROUND(ttft_max_ms) AS INTEGER),
  CURRENT_TIMESTAMP
FROM combined
WHERE bucket_start IS NOT NULL
ON CONFLICT (bucket_start, COALESCE(platform, ''), COALESCE(group_id, 0)) DO UPDATE SET
  success_count = EXCLUDED.success_count,
  ttft_sample_count = EXCLUDED.ttft_sample_count,
  error_count_total = EXCLUDED.error_count_total,
  business_limited_count = EXCLUDED.business_limited_count,
  error_count_sla = EXCLUDED.error_count_sla,
  upstream_error_count_excl_429_529 = EXCLUDED.upstream_error_count_excl_429_529,
  upstream_429_count = EXCLUDED.upstream_429_count,
  upstream_529_count = EXCLUDED.upstream_529_count,
  token_consumed = EXCLUDED.token_consumed,

  duration_p50_ms = EXCLUDED.duration_p50_ms,
  duration_p90_ms = EXCLUDED.duration_p90_ms,
  duration_p95_ms = EXCLUDED.duration_p95_ms,
  duration_p99_ms = EXCLUDED.duration_p99_ms,
  duration_avg_ms = EXCLUDED.duration_avg_ms,
  duration_max_ms = EXCLUDED.duration_max_ms,

  ttft_p50_ms = EXCLUDED.ttft_p50_ms,
  ttft_p90_ms = EXCLUDED.ttft_p90_ms,
  ttft_p95_ms = EXCLUDED.ttft_p95_ms,
  ttft_p99_ms = EXCLUDED.ttft_p99_ms,
  ttft_avg_ms = EXCLUDED.ttft_avg_ms,
  ttft_max_ms = EXCLUDED.ttft_max_ms,

  computed_at = CURRENT_TIMESTAMP
`
}

func (r *opsRepository) UpsertHourlyMetrics(ctx context.Context, startTime, endTime time.Time) error {
	if r == nil || r.db == nil {
		return fmt.Errorf("nil ops repository")
	}
	if startTime.IsZero() || endTime.IsZero() || !endTime.After(startTime) {
		return nil
	}

	start := startTime.UTC()
	end := endTime.UTC()

	// 原 PG 实现用一条 GROUPING SETS 语句产出 overall/platform/group 三个粒度；
	// SQLite 不支持 GROUPING SETS，改为每个粒度一条 upsert（同一事务保证原子性）。
	// ON CONFLICT 目标表达式与 idx_ops_metrics_hourly_unique_dim 表达式索引一致。
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for level := 0; level <= 2; level++ {
		if _, err := tx.ExecContext(ctx, buildOpsHourlyUpsertSQL(level), start, end); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (r *opsRepository) UpsertDailyMetrics(ctx context.Context, startTime, endTime time.Time) error {
	if r == nil || r.db == nil {
		return fmt.Errorf("nil ops repository")
	}
	if startTime.IsZero() || endTime.IsZero() || !endTime.After(startTime) {
		return nil
	}

	start := startTime.UTC()
	end := endTime.UTC()

	q := `
INSERT INTO ops_metrics_daily (
  bucket_date,
  platform,
  group_id,
  success_count,
  ttft_sample_count,
  error_count_total,
  business_limited_count,
  error_count_sla,
  upstream_error_count_excl_429_529,
  upstream_429_count,
  upstream_529_count,
  token_consumed,
  duration_p50_ms,
  duration_p90_ms,
  duration_p95_ms,
  duration_p99_ms,
  duration_avg_ms,
  duration_max_ms,
  ttft_p50_ms,
  ttft_p90_ms,
  ttft_p95_ms,
  ttft_p99_ms,
  ttft_avg_ms,
  ttft_max_ms,
  computed_at
)
SELECT
  substr(bucket_start, 1, 10) AS bucket_date,
  platform,
  group_id,

  COALESCE(SUM(success_count), 0) AS success_count,
  COALESCE(SUM(ttft_sample_count), 0) AS ttft_sample_count,
  COALESCE(SUM(error_count_total), 0) AS error_count_total,
  COALESCE(SUM(business_limited_count), 0) AS business_limited_count,
  COALESCE(SUM(error_count_sla), 0) AS error_count_sla,
  COALESCE(SUM(upstream_error_count_excl_429_529), 0) AS upstream_error_count_excl_429_529,
  COALESCE(SUM(upstream_429_count), 0) AS upstream_429_count,
  COALESCE(SUM(upstream_529_count), 0) AS upstream_529_count,
  COALESCE(SUM(token_consumed), 0) AS token_consumed,

  -- Approximation: weighted average for p50/p90, max for p95/p99 (conservative tail).
  CAST(ROUND(SUM(duration_p50_ms * success_count) FILTER (WHERE duration_p50_ms IS NOT NULL)
    / NULLIF(SUM(success_count) FILTER (WHERE duration_p50_ms IS NOT NULL), 0)) AS INTEGER) AS duration_p50_ms,
  CAST(ROUND(SUM(duration_p90_ms * success_count) FILTER (WHERE duration_p90_ms IS NOT NULL)
    / NULLIF(SUM(success_count) FILTER (WHERE duration_p90_ms IS NOT NULL), 0)) AS INTEGER) AS duration_p90_ms,
  MAX(duration_p95_ms) AS duration_p95_ms,
  MAX(duration_p99_ms) AS duration_p99_ms,
  SUM(duration_avg_ms * success_count) FILTER (WHERE duration_avg_ms IS NOT NULL)
    / NULLIF(SUM(success_count) FILTER (WHERE duration_avg_ms IS NOT NULL), 0) AS duration_avg_ms,
  MAX(duration_max_ms) AS duration_max_ms,

  -- TTFT is weighted by ttft_sample_count (streaming rows only), NOT success_count,
  -- because first_token_ms is recorded only for streaming requests.
  CAST(ROUND(SUM(ttft_p50_ms * ttft_sample_count) FILTER (WHERE ttft_p50_ms IS NOT NULL)
    / NULLIF(SUM(ttft_sample_count) FILTER (WHERE ttft_p50_ms IS NOT NULL), 0)) AS INTEGER) AS ttft_p50_ms,
  CAST(ROUND(SUM(ttft_p90_ms * ttft_sample_count) FILTER (WHERE ttft_p90_ms IS NOT NULL)
    / NULLIF(SUM(ttft_sample_count) FILTER (WHERE ttft_p90_ms IS NOT NULL), 0)) AS INTEGER) AS ttft_p90_ms,
  MAX(ttft_p95_ms) AS ttft_p95_ms,
  MAX(ttft_p99_ms) AS ttft_p99_ms,
  SUM(ttft_avg_ms * ttft_sample_count) FILTER (WHERE ttft_avg_ms IS NOT NULL)
    / NULLIF(SUM(ttft_sample_count) FILTER (WHERE ttft_avg_ms IS NOT NULL), 0) AS ttft_avg_ms,
  MAX(ttft_max_ms) AS ttft_max_ms,

  CURRENT_TIMESTAMP
FROM ops_metrics_hourly
WHERE bucket_start >= $1 AND bucket_start < $2
GROUP BY 1, 2, 3
ON CONFLICT (bucket_date, COALESCE(platform, ''), COALESCE(group_id, 0)) DO UPDATE SET
  success_count = EXCLUDED.success_count,
  ttft_sample_count = EXCLUDED.ttft_sample_count,
  error_count_total = EXCLUDED.error_count_total,
  business_limited_count = EXCLUDED.business_limited_count,
  error_count_sla = EXCLUDED.error_count_sla,
  upstream_error_count_excl_429_529 = EXCLUDED.upstream_error_count_excl_429_529,
  upstream_429_count = EXCLUDED.upstream_429_count,
  upstream_529_count = EXCLUDED.upstream_529_count,
  token_consumed = EXCLUDED.token_consumed,

  duration_p50_ms = EXCLUDED.duration_p50_ms,
  duration_p90_ms = EXCLUDED.duration_p90_ms,
  duration_p95_ms = EXCLUDED.duration_p95_ms,
  duration_p99_ms = EXCLUDED.duration_p99_ms,
  duration_avg_ms = EXCLUDED.duration_avg_ms,
  duration_max_ms = EXCLUDED.duration_max_ms,

  ttft_p50_ms = EXCLUDED.ttft_p50_ms,
  ttft_p90_ms = EXCLUDED.ttft_p90_ms,
  ttft_p95_ms = EXCLUDED.ttft_p95_ms,
  ttft_p99_ms = EXCLUDED.ttft_p99_ms,
  ttft_avg_ms = EXCLUDED.ttft_avg_ms,
  ttft_max_ms = EXCLUDED.ttft_max_ms,

  computed_at = CURRENT_TIMESTAMP
`

	_, err := r.db.ExecContext(ctx, q, start, end)
	return err
}

func (r *opsRepository) GetLatestHourlyBucketStart(ctx context.Context) (time.Time, bool, error) {
	if r == nil || r.db == nil {
		return time.Time{}, false, fmt.Errorf("nil ops repository")
	}

	// SQLite 聚合表达式丢失列类型，驱动返回文本而非 time.Time，需手工解析。
	var value sql.NullString
	if err := r.db.QueryRowContext(ctx, `SELECT MAX(bucket_start) FROM ops_metrics_hourly`).Scan(&value); err != nil {
		return time.Time{}, false, err
	}
	if !value.Valid {
		return time.Time{}, false, nil
	}
	t, err := parseSQLiteTimeText(value.String)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("解析 ops_metrics_hourly.bucket_start %q: %w", value.String, err)
	}
	return t.UTC(), true, nil
}

func (r *opsRepository) GetLatestDailyBucketDate(ctx context.Context) (time.Time, bool, error) {
	if r == nil || r.db == nil {
		return time.Time{}, false, fmt.Errorf("nil ops repository")
	}

	var value sql.NullString
	if err := r.db.QueryRowContext(ctx, `SELECT MAX(bucket_date) FROM ops_metrics_daily`).Scan(&value); err != nil {
		return time.Time{}, false, err
	}
	if !value.Valid {
		return time.Time{}, false, nil
	}
	parsed, err := parseSQLiteTimeText(value.String)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("解析 ops_metrics_daily.bucket_date %q: %w", value.String, err)
	}
	t := parsed.UTC()
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC), true, nil
}
