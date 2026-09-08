package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"regexp"
	"sort"
	"strings"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// ollamaCloudBaseURLRegex 与原 PG 正则一致：scheme/host 大小写不敏感，
// 可选 www.、可选 :443、可选路径 /v1（路径大小写敏感）。
const ollamaCloudBaseURLRegex = `^[hH][tT][tT][pP][sS]://([wW][wW][wW]\.)?[oO][lL][lL][aA][mM][aA]\.[cC][oO][mM](:443)?(/v1)?$`

var ollamaCloudBaseURLRegexp = regexp.MustCompile(ollamaCloudBaseURLRegex)

// ollamaCloudBaseURLGlobs 枚举全部 8 种合法 URL 的 GLOB 模式：
// scheme/host 字母转为字符类（大小写不敏感），路径 /v1 保持小写字面量
// （与原 PG 正则语义一致）。SQLite 无正则运算符，用 GLOB 全串匹配等价表达。
var ollamaCloudBaseURLGlobs = func() []string {
	out := make([]string, 0, 8)
	for _, www := range []string{"", "www."} {
		for _, port := range []string{"", ":443"} {
			for _, path := range []string{"", "/v1"} {
				raw := "https://" + www + "ollama.com" + port + path
				out = append(out, globCaseInsensitiveExceptSuffix(raw, path))
			}
		}
	}
	return out
}()

// globCaseInsensitiveExceptSuffix 将 raw 中除 suffix 以外的字母转为 GLOB
// 大小写字符类（如 o → [oO]），suffix 保持原样（大小写敏感）。
func globCaseInsensitiveExceptSuffix(raw, suffix string) string {
	head := strings.TrimSuffix(raw, suffix)
	var sb strings.Builder
	for _, c := range head {
		if c >= 'a' && c <= 'z' {
			sb.WriteByte('[')
			sb.WriteRune(c)
			sb.WriteRune(c - 32)
			sb.WriteByte(']')
		} else {
			sb.WriteRune(c)
		}
	}
	sb.WriteString(suffix)
	return sb.String()
}

// ollamaCloudUsagePlatformsSQL 是 service.isOllamaCloudUsagePlatform 的 SQL
// 镜像：Ollama Cloud key 允许挂在 openai/anthropic 与国产 OpenAI 兼容平台
// 下复用。所有平台白名单 SQL 只允许引用本常量，不得各处重写字面量，防止漂移。
const ollamaCloudUsagePlatformsSQL = "'openai', 'anthropic', 'kimi', 'zhipu', 'deepseek'"

var ollamaCloudUsageEligibleSQL = `
	platform IN (` + ollamaCloudUsagePlatformsSQL + `)
	AND type = 'apikey'
	AND ` + ollamaCloudBaseURLMatchesSQL("credentials ->> 'base_url'") + `
	AND json_type(credentials, '$.api_key') = 'text'
`

func ollamaCloudBaseURLMatchesSQL(expression string) string {
	trimmed := "trim(" + expression + ")"
	patterns := make([]string, 0, len(ollamaCloudBaseURLGlobs))
	for _, glob := range ollamaCloudBaseURLGlobs {
		patterns = append(patterns, trimmed+" GLOB '"+glob+"'")
	}
	return "(" + strings.Join(patterns, " OR ") + ")"
}

// ollamaCloudBaseURLCandidateMatch 是 ollamaCloudBaseURLMatchesSQL 的 Go 侧等价判定
// （单测用来对账 service.IsOllamaCloudUsageAccount 的语义）。
func ollamaCloudBaseURLCandidateMatch(baseURL string) bool {
	return ollamaCloudBaseURLRegexp.MatchString(strings.TrimSpace(baseURL))
}

// ListOllamaCloudUsageGroupAccounts resolves every sibling for all supplied
// identities with one ID query and one batch hydration. API keys are query
// parameters only; no derived shared key is persisted.
func (r *accountRepository) ListOllamaCloudUsageGroupAccounts(ctx context.Context, accounts []*service.Account) ([]service.Account, error) {
	if r == nil || r.sql == nil {
		return nil, service.ErrOllamaCloudUsageUnavailable
	}
	keys := make([]string, 0, len(accounts))
	seen := make(map[string]struct{}, len(accounts))
	for _, account := range accounts {
		if !service.IsOllamaCloudUsageAccount(account) || account.Credentials == nil {
			continue
		}
		apiKey, ok := account.Credentials["api_key"].(string)
		if !ok || apiKey == "" {
			continue
		}
		if _, duplicate := seen[apiKey]; duplicate {
			continue
		}
		seen[apiKey] = struct{}{}
		keys = append(keys, apiKey)
	}
	if len(keys) == 0 {
		return []service.Account{}, nil
	}
	placeholders := make([]string, len(keys))
	args := make([]any, len(keys))
	for i, key := range keys {
		placeholders[i] = "$" + itoa(i+1)
		args[i] = key
	}
	rows, err := r.sql.QueryContext(ctx, `
		SELECT id
		FROM accounts
		WHERE deleted_at IS NULL
			AND `+ollamaCloudUsageEligibleSQL+`
			AND credentials ->> 'api_key' IN (`+strings.Join(placeholders, ", ")+`)
		ORDER BY id
	`, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	ids := make([]int64, 0, len(keys))
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	hydrated, err := r.GetByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	result := make([]service.Account, 0, len(hydrated))
	for _, account := range hydrated {
		if account != nil {
			result = append(result, *account)
		}
	}
	return result, nil
}

func (r *accountRepository) SaveOllamaCloudUsageSession(ctx context.Context, account *service.Account, ciphertext string, autoRefresh bool) error {
	return r.updateOllamaCloudUsageGroup(ctx, account, map[string]any{
		service.OllamaCloudUsageSessionExtraKey:     ciphertext,
		service.OllamaCloudUsageAutoRefreshExtraKey: autoRefresh,
	}, false)
}

func (r *accountRepository) DeleteOllamaCloudUsageSession(ctx context.Context, account *service.Account) error {
	return r.updateOllamaCloudUsageGroup(ctx, account, map[string]any{}, false)
}

func (r *accountRepository) SetOllamaCloudUsageAutoRefresh(ctx context.Context, account *service.Account, enabled bool) error {
	if !ollamaCloudUsageAccountHasSession(account) {
		return service.ErrOllamaCloudUsageSessionRequired
	}
	payload := ollamaCloudUsageManagedPayload(account)
	payload[service.OllamaCloudUsageAutoRefreshExtraKey] = enabled
	return r.updateOllamaCloudUsageGroup(ctx, account, payload, true)
}

func (r *accountRepository) UpdateOllamaCloudUsageSnapshot(ctx context.Context, account *service.Account, snapshot *service.OllamaCloudUsageSnapshot) error {
	if account == nil || snapshot == nil {
		return service.ErrAccountNilInput
	}
	if !ollamaCloudUsageAccountHasSession(account) {
		return service.ErrOllamaCloudUsageSessionRequired
	}
	payload := ollamaCloudUsageManagedPayload(account)
	payload[service.OllamaCloudUsageSnapshotExtraKey] = snapshot
	return r.updateOllamaCloudUsageGroup(ctx, account, payload, true)
}

// DisableOllamaCloudUsageAutoRefresh is group-scoped and retains the loaded
// identity CAS. It cannot disable a new group after the account changes key.
func (r *accountRepository) DisableOllamaCloudUsageAutoRefresh(ctx context.Context, account *service.Account) error {
	if !ollamaCloudUsageAccountHasSession(account) {
		return service.ErrOllamaCloudUsageSessionRequired
	}
	payload := ollamaCloudUsageManagedPayload(account)
	payload[service.OllamaCloudUsageAutoRefreshExtraKey] = false
	delete(payload, service.OllamaCloudUsageSnapshotExtraKey)
	return r.updateOllamaCloudUsageGroup(ctx, account, payload, true)
}

func ollamaCloudUsageManagedPayload(account *service.Account) map[string]any {
	payload := make(map[string]any, 3)
	if account == nil || account.Extra == nil {
		return payload
	}
	for _, key := range []string{
		service.OllamaCloudUsageSessionExtraKey,
		service.OllamaCloudUsageAutoRefreshExtraKey,
		service.OllamaCloudUsageSnapshotExtraKey,
	} {
		if value, ok := account.Extra[key]; ok {
			payload[key] = value
		}
	}
	return payload
}

func ollamaCloudUsageAccountHasSession(account *service.Account) bool {
	if account == nil || account.Extra == nil {
		return false
	}
	value, ok := account.Extra[service.OllamaCloudUsageSessionExtraKey].(string)
	return ok && value != ""
}

type lockedOllamaCloudUsageMember struct {
	id            int64
	anchorMatches bool
	sessionJSON   string
	autoJSON      string
	snapshotJSON  string
}

func (r *accountRepository) updateOllamaCloudUsageGroup(
	ctx context.Context,
	account *service.Account,
	payload map[string]any,
	requireExpectedState bool,
) error {
	if account == nil {
		return service.ErrAccountNilInput
	}
	if r == nil || r.client == nil || !service.IsOllamaCloudUsageAccount(account) {
		return service.ErrOllamaCloudUsageUnavailable
	}
	apiKey, ok := account.Credentials["api_key"].(string)
	if !ok || apiKey == "" {
		return service.ErrOllamaCloudUsageAccountInvalid
	}
	apply := func(txCtx context.Context, client *dbent.Client) error {
		matchesProxy, err := lockAndMatchProbeProxyIdentity(txCtx, client, account)
		if err != nil {
			return err
		}
		if !matchesProxy {
			return service.ErrOllamaCloudUsageIdentityChanged
		}
		members, err := lockOllamaCloudUsageGroup(txCtx, client, account, apiKey)
		if err != nil {
			return err
		}
		anchorMatches := false
		for _, member := range members {
			anchorMatches = anchorMatches || member.anchorMatches
		}
		if !anchorMatches {
			return service.ErrOllamaCloudUsageIdentityChanged
		}
		if requireExpectedState {
			expectedSession, err := canonicalAccountExtraJSON(account, service.OllamaCloudUsageSessionExtraKey)
			if err != nil {
				return err
			}
			expectedAuto, err := canonicalAccountExtraJSON(account, service.OllamaCloudUsageAutoRefreshExtraKey)
			if err != nil {
				return err
			}
			expectedSnapshot, err := canonicalAccountExtraJSON(account, service.OllamaCloudUsageSnapshotExtraKey)
			if err != nil {
				return err
			}
			stateMatches := false
			for _, member := range members {
				if canonicalJSON(member.sessionJSON) == expectedSession &&
					canonicalJSON(member.autoJSON) == expectedAuto &&
					canonicalJSON(member.snapshotJSON) == expectedSnapshot {
					stateMatches = true
					break
				}
			}
			if !stateMatches {
				return service.ErrOllamaCloudUsageIdentityChanged
			}
		}
		encoded, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		memberIDs := make([]int64, len(members))
		for index := range members {
			memberIDs[index] = members[index].id
		}
		// PG: (COALESCE(extra,'{}') - k1 - k2 - k3) || payload（顶层键替换）。
		// SQLite: json_remove 删键后 json_patch 合并；三键已删除，patch 等价顶层替换。
		idArgs := int64Args(memberIDs)
		args := make([]any, 0, len(idArgs)+3)
		args = append(args, string(encoded), apiKey, time.Now())
		args = append(args, idArgs...)
		result, err := client.ExecContext(txCtx, `
			UPDATE accounts
			SET extra = json_patch(
					json_remove(COALESCE(extra, '{}'),
						'$.ollama_cloud_usage_session',
						'$.ollama_cloud_usage_auto_refresh',
						'$.ollama_cloud_usage_snapshot'),
					$1),
				updated_at = $3
			WHERE deleted_at IS NULL
				AND `+ollamaCloudUsageEligibleSQL+`
				AND credentials ->> 'api_key' = $2
				AND id IN (`+inClause(4, len(memberIDs))+`)
		`, args...)
		if err != nil {
			return err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if affected != int64(len(members)) {
			return service.ErrOllamaCloudUsageIdentityChanged
		}
		return nil
	}
	if dbent.TxFromContext(ctx) != nil {
		return apply(ctx, clientFromContext(ctx, r.client))
	}
	tx, err := r.client.Tx(ctx)
	if errors.Is(err, dbent.ErrTxStarted) {
		return apply(ctx, r.client)
	}
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	txCtx := dbent.NewTxContext(ctx, tx)
	if err := apply(txCtx, tx.Client()); err != nil {
		return err
	}
	return tx.Commit()
}

func lockOllamaCloudUsageGroup(
	ctx context.Context,
	client *dbent.Client,
	account *service.Account,
	apiKey string,
) ([]lockedOllamaCloudUsageMember, error) {
	credentials, err := json.Marshal(normalizeJSONMap(account.Credentials))
	if err != nil {
		return nil, err
	}
	var proxyID any
	if account.ProxyID != nil {
		proxyID = *account.ProxyID
	}
	rows, err := client.QueryContext(ctx, `
		SELECT
			id,
			id = $2
				AND platform = $3
				AND type = $4
				AND CAST(credentials AS TEXT) = $5
				AND proxy_id IS $6,
			COALESCE(extra -> 'ollama_cloud_usage_session', 'null'),
			COALESCE(extra -> 'ollama_cloud_usage_auto_refresh', 'null'),
			COALESCE(extra -> 'ollama_cloud_usage_snapshot', 'null')
		FROM accounts
		WHERE deleted_at IS NULL
			AND `+ollamaCloudUsageEligibleSQL+`
			AND credentials ->> 'api_key' = $1
		ORDER BY id
	`, apiKey, account.ID, account.Platform, account.Type, string(credentials), proxyID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	members := make([]lockedOllamaCloudUsageMember, 0, 1)
	for rows.Next() {
		var member lockedOllamaCloudUsageMember
		if err := rows.Scan(&member.id, &member.anchorMatches, &member.sessionJSON, &member.autoJSON, &member.snapshotJSON); err != nil {
			return nil, err
		}
		members = append(members, member)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(members) == 0 {
		return nil, service.ErrOllamaCloudUsageIdentityChanged
	}
	return members, nil
}

func canonicalAccountExtraJSON(account *service.Account, key string) (string, error) {
	var value any
	if account != nil && account.Extra != nil {
		value = account.Extra[key]
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return canonicalJSON(string(raw)), nil
}

func canonicalJSON(raw string) string {
	var value any
	if err := json.Unmarshal([]byte(raw), &value); err != nil {
		return ""
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	return string(encoded)
}

// ollamaSnapshotTimes 是快照里三个时间字段的宽松解析结果。
// PG 版用 jsonpath datetime() 逐字段解析并 fail-open（非法值视为缺失），
// Go 侧用 time.Parse 逐字段解析保持同一口径。
type ollamaSnapshotTimes struct {
	status        string
	fetchedAt     *time.Time
	lastAttemptAt *time.Time
	nextRefreshAt *time.Time
}

func parseOllamaSnapshotTimes(raw sql.NullString) ollamaSnapshotTimes {
	out := ollamaSnapshotTimes{}
	if !raw.Valid {
		return out
	}
	trimmed := strings.TrimSpace(raw.String)
	if trimmed == "" || trimmed == "null" {
		return out
	}
	var doc struct {
		Status        string `json:"status"`
		FetchedAt     string `json:"fetched_at"`
		LastAttemptAt string `json:"last_attempt_at"`
		NextRefreshAt string `json:"next_refresh_at"`
	}
	if err := json.Unmarshal([]byte(trimmed), &doc); err != nil {
		return out
	}
	out.status = doc.Status
	parse := func(value string) *time.Time {
		if value == "" {
			return nil
		}
		ts, err := time.Parse(time.RFC3339Nano, value)
		if err != nil {
			return nil
		}
		ts = ts.UTC()
		return &ts
	}
	out.fetchedAt = parse(doc.FetchedAt)
	out.lastAttemptAt = parse(doc.LastAttemptAt)
	out.nextRefreshAt = parse(doc.NextRefreshAt)
	return out
}

// ollamaDueCandidate 携带 SQL 版 due_class/due_at 排序键的 Go 等价物。
type ollamaDueCandidate struct {
	id       int64
	apiKey   string
	dueClass int
	dueAt    *time.Time
}

// evaluateOllamaDueCandidate 复刻 PG 版 timed/candidates 两个 CTE 的判定逻辑
// （规则与 service.ollamaCloudUsageAutoRefreshDueAt 保持一致）：
//   - 快照缺失/非法、状态未知、必需时间缺失 → dueClass 0（fail-open，立即到期）
//   - ok：有晚于 fetched_at 的活动；due_at = max(min(lastUsed+debounce, fetched+maxWait), fetched+minFetch)
//   - failed/unauthorized：有晚于 last_attempt 的活动；due_at = max(min(...), next_refresh_at)
//
// 返回 ok=false 表示未到期（SQL 中 due_class IS NULL 被过滤）。
func evaluateOllamaDueCandidate(
	snapshot ollamaSnapshotTimes,
	snapshotMissing bool,
	groupLastUsedAt *time.Time,
	now time.Time,
	debounce, maxWait time.Duration,
) (dueClass int, dueAt *time.Time, ok bool) {
	var activityDueAt *time.Time
	switch snapshot.status {
	case service.OllamaCloudUsageStatusOK:
		if snapshot.fetchedAt != nil && groupLastUsedAt != nil && groupLastUsedAt.After(*snapshot.fetchedAt) {
			due := minTime(groupLastUsedAt.Add(debounce), snapshot.fetchedAt.Add(maxWait))
			if floor := snapshot.fetchedAt.Add(service.OllamaCloudUsageMinFetchInterval); due.Before(floor) {
				due = floor
			}
			dueCopy := due
			activityDueAt = &dueCopy
		}
	case service.OllamaCloudUsageStatusFailed, service.OllamaCloudUsageStatusUnauthorized:
		if snapshot.lastAttemptAt != nil && groupLastUsedAt != nil && groupLastUsedAt.After(*snapshot.lastAttemptAt) {
			due := minTime(groupLastUsedAt.Add(debounce), snapshot.lastAttemptAt.Add(maxWait))
			if snapshot.nextRefreshAt != nil && snapshot.nextRefreshAt.After(due) {
				due = *snapshot.nextRefreshAt
			}
			dueCopy := due
			activityDueAt = &dueCopy
		}
	}

	switch {
	case snapshotMissing || snapshot.status == "" ||
		(snapshot.status != service.OllamaCloudUsageStatusOK &&
			snapshot.status != service.OllamaCloudUsageStatusFailed &&
			snapshot.status != service.OllamaCloudUsageStatusUnauthorized):
		return 0, activityDueAt, true
	case snapshot.status == service.OllamaCloudUsageStatusOK && snapshot.fetchedAt == nil:
		return 0, activityDueAt, true
	case (snapshot.status == service.OllamaCloudUsageStatusFailed || snapshot.status == service.OllamaCloudUsageStatusUnauthorized) &&
		snapshot.lastAttemptAt == nil:
		return 0, activityDueAt, true
	case activityDueAt != nil && !now.Before(*activityDueAt):
		return 1, activityDueAt, true
	default:
		return 0, nil, false
	}
}

func ollamaDueCandidateLess(a, b ollamaDueCandidate) bool {
	if a.dueClass != b.dueClass {
		return a.dueClass < b.dueClass
	}
	// NULLS FIRST
	if (a.dueAt == nil) != (b.dueAt == nil) {
		return a.dueAt == nil
	}
	if a.dueAt != nil && b.dueAt != nil && !a.dueAt.Equal(*b.dueAt) {
		return a.dueAt.Before(*b.dueAt)
	}
	return a.id < b.id
}

// ListDueOllamaCloudUsageAccounts returns at most one truly-due activity-driven
// candidate per exact API key. Due timing (debounce, max-wait, failure backoff)
// is evaluated before LIMIT so non-due active groups cannot starve due ones.
// Account.LastUsedAt is stamped with the group MAX(last_used_at) for a service
// pure-function recheck against races between list and refresh.
//
// SQLite 移植说明：PG 版在 SQL 内用 jsonpath datetime() + timestamptz 完成解析、
// 比较与排序；SQLite 的时间函数无法解析驱动写入的时间格式，且没有 jsonpath，
// 因此改为两次查询取回原始数据后在 Go 内完成相同的过滤/排序（数据量小，本地部署）。
func (r *accountRepository) ListDueOllamaCloudUsageAccounts(
	ctx context.Context,
	now time.Time,
	debounce, maxWait time.Duration,
	limit int,
) ([]service.Account, error) {
	if limit <= 0 {
		return []service.Account{}, nil
	}
	if r == nil || r.sql == nil {
		return nil, errors.New("account repository SQL executor not configured")
	}
	if debounce <= 0 {
		debounce = time.Minute
	}
	if maxWait <= 0 {
		maxWait = time.Hour
	}

	// 分组活动：每个精确 api_key 的 MAX(last_used_at)。
	activityRows, err := r.sql.QueryContext(ctx, `
		SELECT credentials ->> 'api_key', MAX(last_used_at)
		FROM accounts
		WHERE deleted_at IS NULL
			AND `+ollamaCloudUsageEligibleSQL+`
		GROUP BY credentials ->> 'api_key'
	`)
	if err != nil {
		return nil, err
	}
	groupLastUsed := make(map[string]*time.Time)
	for activityRows.Next() {
		var apiKey string
		var rawLastUsed sql.NullString
		if err := activityRows.Scan(&apiKey, &rawLastUsed); err != nil {
			_ = activityRows.Close()
			return nil, err
		}
		if rawLastUsed.Valid {
			if ts, parseErr := parseSQLDriverTime(rawLastUsed.String); parseErr == nil {
				groupLastUsed[apiKey] = &ts
			}
		}
	}
	if err := activityRows.Close(); err != nil {
		return nil, err
	}
	if err := activityRows.Err(); err != nil {
		return nil, err
	}

	// 候选：开启自动刷新且持有会话的账号。
	candidateRows, err := r.sql.QueryContext(ctx, `
		SELECT id, credentials ->> 'api_key', extra -> 'ollama_cloud_usage_snapshot'
		FROM accounts
		WHERE deleted_at IS NULL
			AND status = 'active'
			AND `+ollamaCloudUsageEligibleSQL+`
			AND json_type(extra, '$.ollama_cloud_usage_session') = 'text'
			AND json_type(extra, '$.ollama_cloud_usage_auto_refresh') = 'true'
		ORDER BY id
	`)
	if err != nil {
		return nil, err
	}
	type candidateRow struct {
		id       int64
		apiKey   string
		snapshot sql.NullString
	}
	candidates := make([]candidateRow, 0)
	for candidateRows.Next() {
		var row candidateRow
		if err := candidateRows.Scan(&row.id, &row.apiKey, &row.snapshot); err != nil {
			_ = candidateRows.Close()
			return nil, err
		}
		candidates = append(candidates, row)
	}
	if err := candidateRows.Close(); err != nil {
		return nil, err
	}
	if err := candidateRows.Err(); err != nil {
		return nil, err
	}

	// Go 侧判定 + 每组取第一名（PG: row_number() OVER (PARTITION BY api_key ...)）。
	bestByKey := make(map[string]ollamaDueCandidate)
	for _, row := range candidates {
		times := parseOllamaSnapshotTimes(row.snapshot)
		snapshotMissing := !row.snapshot.Valid || strings.TrimSpace(row.snapshot.String) == "" || strings.TrimSpace(row.snapshot.String) == "null"
		dueClass, dueAt, ok := evaluateOllamaDueCandidate(times, snapshotMissing, groupLastUsed[row.apiKey], now, debounce, maxWait)
		if !ok {
			continue
		}
		candidate := ollamaDueCandidate{id: row.id, apiKey: row.apiKey, dueClass: dueClass, dueAt: dueAt}
		if best, exists := bestByKey[row.apiKey]; !exists || ollamaDueCandidateLess(candidate, best) {
			bestByKey[row.apiKey] = candidate
		}
	}
	ranked := make([]ollamaDueCandidate, 0, len(bestByKey))
	for _, candidate := range bestByKey {
		ranked = append(ranked, candidate)
	}
	sort.Slice(ranked, func(i, j int) bool { return ollamaDueCandidateLess(ranked[i], ranked[j]) })
	if len(ranked) > limit {
		ranked = ranked[:limit]
	}
	if len(ranked) == 0 {
		return []service.Account{}, nil
	}

	ids := make([]int64, 0, len(ranked))
	for _, candidate := range ranked {
		ids = append(ids, candidate.id)
	}
	accounts, err := r.GetByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]*service.Account, len(accounts))
	for _, account := range accounts {
		if account != nil {
			byID[account.ID] = account
		}
	}
	result := make([]service.Account, 0, len(ranked))
	for _, candidate := range ranked {
		account := byID[candidate.id]
		if account == nil {
			continue
		}
		// Stamp group MAX(last_used_at) for service due evaluation.
		if lastUsed := groupLastUsed[candidate.apiKey]; lastUsed != nil {
			ts := lastUsed.UTC()
			account.LastUsedAt = &ts
		} else {
			account.LastUsedAt = nil
		}
		result = append(result, *account)
	}
	return result, nil
}
