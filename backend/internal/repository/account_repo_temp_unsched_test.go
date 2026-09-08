package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"regexp"
	"strings"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
)

func TestAccountRepository_SetTempUnschedulable_NoRowsAffectedDoesNotWriteOutbox(t *testing.T) {
	exec := &recordingSQLExecutor{result: rowsAffectedResult(0)}
	repo := newAccountRepositoryWithSQL(nil, exec, nil)
	until := time.Now().Add(10 * time.Minute)

	err := repo.SetTempUnschedulable(context.Background(), 42, until, "retry")
	require.NoError(t, err)
	require.Len(t, exec.execQueries, 1)
	require.Contains(t, exec.execQueries[0], "UPDATE accounts")
	require.NotContains(t, strings.Join(exec.execQueries, "\n"), "scheduler_outbox")
}

func TestAccountRepository_ResetQuotaUsedAndClearRateLimitCooldown_NoRowsAffectedReturnsNotFoundWithoutOutbox(t *testing.T) {
	exec := &recordingSQLExecutor{result: rowsAffectedResult(0)}
	repo := newAccountRepositoryWithSQL(nil, exec, nil)

	err := repo.ResetQuotaUsedAndClearRateLimitCooldown(context.Background(), 42)

	require.ErrorIs(t, err, service.ErrAccountNotFound)
	require.Len(t, exec.execQueries, 1)
	require.Contains(t, exec.execQueries[0], "UPDATE accounts")
	require.NotContains(t, strings.Join(exec.execQueries, "\n"), "scheduler_outbox")
}

func TestAccountRepository_GrokCredentialConditionalMutationsAreEligibleAndAtomicallyPropagated(t *testing.T) {
	proxyID := int64(77)
	snapshot := service.GrokCredentialMutationSnapshot{
		CredentialsJSON: `{"access_token":"access","refresh_token":"refresh","_token_version":123}`,
		ProxyID:         &proxyID,
	}

	t.Run("permanent", func(t *testing.T) {
		var capturedSQL string
		matcher := sqlmock.QueryMatcherFunc(func(expectedSQL, actualSQL string) error {
			capturedSQL = actualSQL
			return sqlmock.QueryMatcherRegexp.Match(expectedSQL, actualSQL)
		})
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(matcher))
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
		t.Cleanup(func() { _ = client.Close() })

		mock.ExpectBegin()
		mock.ExpectQuery("UPDATE accounts").
			WithArgs(service.StatusError, "revoked", int64(42), service.StatusActive, service.PlatformGrok, service.AccountTypeOAuth,
				snapshot.CredentialsJSON, proxyID, string(service.GrokCredentialReasonProxyInvalid), sqlmock.AnyArg()).
			WillReturnRows(sqlmock.NewRows([]string{"id"}))
		mock.ExpectRollback()
		repo := newAccountRepositoryWithSQL(client, db, nil)

		updated, err := repo.SetGrokCredentialErrorIfMatch(context.Background(), 42, snapshot, "revoked")

		require.NoError(t, err)
		require.False(t, updated)
		normalized := normalizeSQLWhitespace(capturedSQL)
		require.Contains(t, normalized, "UPDATE accounts AS a")
		require.Contains(t, normalized, "a.schedulable IS TRUE")
		require.Contains(t, normalized, "a.temp_unschedulable_until IS NULL OR a.temp_unschedulable_until <= $10")
		require.Contains(t, normalized, "a.rate_limit_reset_at IS NULL OR a.rate_limit_reset_at <= $10")
		require.Contains(t, normalized, "a.overload_until IS NULL OR a.overload_until <= $10")
		require.Contains(t, normalized, "CAST(a.credentials AS TEXT) = $7")
		require.Contains(t, normalized, "a.proxy_id IS $8")
		require.Contains(t, normalized, "NOT EXISTS ( SELECT 1 FROM proxies p")
		require.Contains(t, normalized, "RETURNING a.id")
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("transient", func(t *testing.T) {
		var capturedSQL string
		matcher := sqlmock.QueryMatcherFunc(func(expectedSQL, actualSQL string) error {
			capturedSQL = actualSQL
			return sqlmock.QueryMatcherRegexp.Match(expectedSQL, actualSQL)
		})
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(matcher))
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
		t.Cleanup(func() { _ = client.Close() })

		mock.ExpectBegin()
		mock.ExpectQuery("UPDATE accounts").
			WithArgs(sqlmock.AnyArg(), "temporary", int64(42), service.StatusActive, service.PlatformGrok, service.AccountTypeOAuth,
				snapshot.CredentialsJSON, proxyID, sqlmock.AnyArg()).
			WillReturnRows(sqlmock.NewRows([]string{"id"}))
		mock.ExpectRollback()
		repo := newAccountRepositoryWithSQL(client, db, nil)

		updated, err := repo.SetGrokCredentialTempUnschedulableIfMatch(
			context.Background(), 42, snapshot, time.Now().Add(time.Minute), "temporary",
		)

		require.NoError(t, err)
		require.False(t, updated)
		normalized := normalizeSQLWhitespace(capturedSQL)
		require.Contains(t, normalized, "UPDATE accounts AS a")
		require.Contains(t, normalized, "a.schedulable IS TRUE")
		require.Contains(t, normalized, "a.temp_unschedulable_until IS NULL OR a.temp_unschedulable_until <= $9")
		require.Contains(t, normalized, "a.rate_limit_reset_at IS NULL OR a.rate_limit_reset_at <= $9")
		require.Contains(t, normalized, "a.overload_until IS NULL OR a.overload_until <= $9")
		require.Contains(t, normalized, "CAST(a.credentials AS TEXT) = $7")
		require.Contains(t, normalized, "a.proxy_id IS $8")
		require.Contains(t, normalized, "RETURNING a.id")
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestAccountRepository_GrokCredentialCommitCarriesOutboxAcrossCallerCancellation(t *testing.T) {
	snapshot := service.GrokCredentialMutationSnapshot{CredentialsJSON: `{"access_token":"access","refresh_token":"refresh"}`}
	tests := []struct {
		name   string
		mutate func(context.Context, *accountRepository) (bool, error)
	}{
		{
			name: "permanent",
			mutate: func(ctx context.Context, repo *accountRepository) (bool, error) {
				return repo.SetGrokCredentialErrorIfMatch(ctx, 42, snapshot, string(service.GrokCredentialReasonRevoked))
			},
		},
		{
			name: "transient",
			mutate: func(ctx context.Context, repo *accountRepository) (bool, error) {
				return repo.SetGrokCredentialTempUnschedulableIfMatch(ctx, 42, snapshot, time.Now().Add(time.Minute), string(service.GrokCredentialReasonRefreshTransient))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// SQLite 版：UPDATE...RETURNING 与 outbox INSERT 是同一事务内的两条语句。
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
			t.Cleanup(func() { _ = client.Close() })

			mock.ExpectBegin()
			mock.ExpectQuery("UPDATE accounts").WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(42)))
			mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox")).
				WithArgs(service.SchedulerOutboxEventAccountChanged, int64(42)).
				WillReturnResult(sqlmock.NewResult(1, 1))
			mock.ExpectCommit()
			repo := newAccountRepositoryWithSQL(client, db, nil)

			updated, err := tt.mutate(context.Background(), repo)

			require.NoError(t, err)
			require.True(t, updated)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// grokMutationMockRepo 返回走同一事务（UPDATE...RETURNING + outbox INSERT）的
// repo 与 mock；matched=false 时 UPDATE 返回空结果集并回滚。
func grokMutationMockRepo(t *testing.T, matched bool, updateArgs ...any) (*accountRepository, sqlmock.Sqlmock, *string) {
	t.Helper()
	var capturedSQL string
	matcher := sqlmock.QueryMatcherFunc(func(expectedSQL, actualSQL string) error {
		// SQLite 版 UPDATE...RETURNING 与 outbox INSERT 是同一事务内的两条独立
		// 语句；只捕获 UPDATE 语句用于断言语义。
		if strings.Contains(actualSQL, "UPDATE accounts") {
			capturedSQL = actualSQL
		}
		return sqlmock.QueryMatcherRegexp.Match(expectedSQL, actualSQL)
	})
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(matcher))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() { _ = client.Close() })

	mock.ExpectBegin()
	query := mock.ExpectQuery("UPDATE accounts")
	if len(updateArgs) > 0 {
		driverArgs := make([]driver.Value, len(updateArgs))
		for i := range updateArgs {
			driverArgs[i] = updateArgs[i]
		}
		query = query.WithArgs(driverArgs...)
	}
	if matched {
		query.WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(42)))
		mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox")).
			WithArgs(service.SchedulerOutboxEventAccountChanged, int64(42)).
			WillReturnResult(sqlmock.NewResult(1, 1))
		mock.ExpectCommit()
	} else {
		query.WillReturnRows(sqlmock.NewRows([]string{"id"}))
		mock.ExpectRollback()
	}
	return newAccountRepositoryWithSQL(client, db, nil), mock, &capturedSQL
}

func TestAccountRepository_SetGrokOAuthErrorIfCredentialsUnchanged_RequiresActiveExactCredentialMatch(t *testing.T) {
	repo, mock, captured := grokMutationMockRepo(t, false)

	applied, err := repo.SetGrokOAuthErrorIfCredentialsUnchanged(
		context.Background(),
		42,
		map[string]any{"access_token": "observed", "_token_version": int64(7)},
		"missing refresh token",
	)

	require.NoError(t, err)
	require.False(t, applied)
	normalized := normalizeSQLWhitespace(*captured)
	require.Contains(t, normalized, "UPDATE accounts AS a")
	require.Contains(t, normalized, "RETURNING a.id")
	require.Contains(t, normalized, "platform = $4")
	require.Contains(t, normalized, "type = $5")
	require.Contains(t, normalized, "status = $6")
	require.Contains(t, normalized, "CAST(a.credentials AS TEXT) = $7")
	require.Contains(t, normalized, "NULLIF(TRIM(a.credentials->>'refresh_token'), '') IS NULL")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountRepository_SetGrokOAuthErrorIfCredentialsUnchanged_AppliedWritesOutbox(t *testing.T) {
	repo, mock, captured := grokMutationMockRepo(t, true)

	applied, err := repo.SetGrokOAuthErrorIfCredentialsUnchanged(
		context.Background(),
		42,
		map[string]any{"access_token": "observed"},
		"missing refresh token",
	)

	require.NoError(t, err)
	require.True(t, applied)
	normalized := normalizeSQLWhitespace(*captured)
	require.Contains(t, normalized, "UPDATE accounts AS a")
	require.Contains(t, normalized, "RETURNING a.id")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountRepository_SetGrokOAuthRefreshErrorIfCredentialsUnchanged_UsesAttemptCredentialsAndProxy(t *testing.T) {
	proxyID := int64(17)
	repo, mock, captured := grokMutationMockRepo(t, false,
		service.StatusError, "revoked", int64(42), service.PlatformGrok, service.AccountTypeOAuth, service.StatusActive,
		`{"_token_version":7,"refresh_token":"attempted"}`, proxyID, sqlmock.AnyArg())

	applied, err := repo.SetGrokOAuthRefreshErrorIfCredentialsUnchanged(
		context.Background(),
		42,
		map[string]any{"refresh_token": "attempted", "_token_version": int64(7)},
		&proxyID,
		"revoked",
	)

	require.NoError(t, err)
	require.False(t, applied)
	normalized := normalizeSQLWhitespace(*captured)
	require.Contains(t, normalized, "CAST(a.credentials AS TEXT) = $7")
	require.Contains(t, normalized, "proxy_id IS $8")
	require.NotContains(t, normalized, "credentials->>'refresh_token'",
		"background invalid_grant CAS must accept the attempted refresh token; only reconciliation requires it missing")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountRepository_SetGrokOAuthRefreshTempUnschedulableIfCredentialsUnchanged_UsesAttemptCredentialsAndProxy(t *testing.T) {
	proxyID := int64(19)
	repo, mock, captured := grokMutationMockRepo(t, false,
		sqlmock.AnyArg(), "retry exhausted", int64(42), service.PlatformGrok, service.AccountTypeOAuth, service.StatusActive,
		`{"_token_version":8,"refresh_token":"attempted"}`, proxyID, sqlmock.AnyArg())

	applied, err := repo.SetGrokOAuthRefreshTempUnschedulableIfCredentialsUnchanged(
		context.Background(),
		42,
		map[string]any{"refresh_token": "attempted", "_token_version": int64(8)},
		&proxyID,
		time.Now().Add(10*time.Minute),
		"retry exhausted",
	)

	require.NoError(t, err)
	require.False(t, applied)
	normalized := normalizeSQLWhitespace(*captured)
	require.Contains(t, normalized, "CAST(a.credentials AS TEXT) = $7")
	require.Contains(t, normalized, "proxy_id IS $8")
	require.Contains(t, normalized, "a.temp_unschedulable_until IS NULL OR a.temp_unschedulable_until < $1")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountRepository_UpdateGrokOAuthCredentialsIfUnchanged_UsesExactAttemptStateAndAtomicOutbox(t *testing.T) {
	proxyID := int64(29)
	repo, mock, captured := grokMutationMockRepo(t, true,
		`{"_token_version":10,"refresh_token":"rotated"}`, int64(42), service.PlatformGrok, service.AccountTypeOAuth,
		`{"_token_version":9,"refresh_token":"attempted"}`, proxyID, sqlmock.AnyArg())

	applied, err := repo.UpdateGrokOAuthCredentialsIfUnchanged(
		context.Background(),
		42,
		map[string]any{"refresh_token": "attempted", "_token_version": int64(9)},
		&proxyID,
		map[string]any{"refresh_token": "rotated", "_token_version": int64(10)},
	)

	require.NoError(t, err)
	require.True(t, applied)
	normalized := normalizeSQLWhitespace(*captured)
	require.Contains(t, normalized, "UPDATE accounts AS a")
	require.Contains(t, normalized, "credentials = $1")
	require.Contains(t, normalized, "CAST(a.credentials AS TEXT) = $5")
	require.Contains(t, normalized, "proxy_id IS $6")
	require.Contains(t, normalized, "RETURNING a.id")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountRepository_ListOAuthRefreshCandidatePage_SQLFilter(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	var capturedSQL string
	var capturedArgs []any
	mock.ExpectQuery("SELECT id").
		WillReturnRows(sqlmock.NewRows([]string{"id"})).
		WillDelayFor(0)

	repo := newAccountRepositoryWithSQL(nil, captureQuerySQL{db: db, captured: &capturedSQL, args: &capturedArgs}, nil)

	page, err := repo.ListOAuthRefreshCandidatePage(context.Background(), service.OAuthRefreshPageOptions{
		Platforms:            []string{service.PlatformAnthropic, service.PlatformOpenAI, service.PlatformGemini, service.PlatformAntigravity, service.PlatformGrok},
		AfterID:              100,
		Limit:                200,
		ActiveOnly:           true,
		IncludeSetupToken:    true,
		RequireRefreshToken:  true,
		ExcludeRetryCooldown: true,
	})
	require.NoError(t, err)
	require.Empty(t, page.Accounts)

	normalized := normalizeSQLWhitespace(capturedSQL)
	require.Contains(t, normalized, "deleted_at IS NULL")
	require.Contains(t, normalized, "schedulable = TRUE",
		"permanently unschedulable accounts must not remain OAuth refresh candidates")
	require.Contains(t, normalized, "status = 'active'")
	// setup-token 的 access_token 同为 8h 短期令牌，必须与 oauth 一起纳入后台刷新候选
	require.Contains(t, normalized, "type IN ('oauth', 'setup-token')")
	require.Contains(t, normalized, "platform IN ($1,$2,$3,$4,$5)")
	require.NotContains(t, normalized, "platform IN ('anthropic'",
		"candidate platforms must come from the refresher registry instead of a second hard-coded list")
	require.Contains(t, normalized, "json_type(credentials, '$.refresh_token') IS NOT NULL")
	require.Contains(t, normalized, "trim(credentials->>'refresh_token') <> ''")
	require.Contains(t, normalized, "temp_unschedulable_until > $7")
	require.Contains(t, normalized, "temp_unschedulable_reason LIKE 'token refresh retry exhausted:%'")
	require.Contains(t, normalized, "IS NOT TRUE",
		"must use IS NOT TRUE so accounts with NULL temp_unschedulable_until are not silently excluded by 3-valued logic")
	require.NotContains(t, normalized, "AND NOT (",
		"plain NOT (...) excludes NULL temp_unschedulable_until rows (the common healthy case)")
	require.Contains(t, normalized, "id > $6")
	require.Contains(t, normalized, "ORDER BY id ASC")
	require.Contains(t, normalized, "LIMIT $8")
	require.NotContains(t, normalized, "credentials->>'expires_at'")
	require.Len(t, capturedArgs, 8)
	require.Equal(t, int64(100), capturedArgs[5])
	require.Equal(t, 200, capturedArgs[7])
	require.Equal(t, service.PlatformAnthropic, capturedArgs[0])
	require.Equal(t, service.PlatformGrok, capturedArgs[4])
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountRepository_ListOAuthRefreshCandidatePage_ReconciliationExcludesAPIKeys(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	var capturedSQL string
	mock.ExpectQuery("SELECT id").WillReturnRows(sqlmock.NewRows([]string{"id"}))
	repo := newAccountRepositoryWithSQL(nil, captureQuerySQL{db: db, captured: &capturedSQL}, nil)

	page, err := repo.ListOAuthRefreshCandidatePage(context.Background(), service.OAuthRefreshPageOptions{
		Platforms: []string{service.PlatformGrok},
		AfterID:   0,
		Limit:     50,
	})
	require.NoError(t, err)
	require.Empty(t, page.Accounts)

	normalized := normalizeSQLWhitespace(capturedSQL)
	require.Contains(t, normalized, "type = 'oauth'")
	require.NotContains(t, normalized, "type IN ('oauth', 'setup-token')")
	require.NotContains(t, normalized, "type = 'api-key'")
	require.NotContains(t, normalized, "json_type(credentials, '$.refresh_token')",
		"reconciliation must be able to find structurally invalid OAuth rows")
	require.Contains(t, normalized, "ORDER BY id ASC")
	require.NoError(t, mock.ExpectationsWereMet())
}

type captureQuerySQL struct {
	db       *sql.DB
	captured *string
	args     *[]any
}

func (c captureQuerySQL) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return c.db.ExecContext(ctx, query, args...)
}

func (c captureQuerySQL) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if c.captured != nil {
		*c.captured = query
	}
	if c.args != nil {
		*c.args = append([]any(nil), args...)
	}
	return c.db.QueryContext(ctx, query, args...)
}

func normalizeSQLWhitespace(sql string) string {
	return strings.Join(regexp.MustCompile(`\s+`).Split(strings.TrimSpace(sql), -1), " ")
}

type rowsAffectedResult int64

func (r rowsAffectedResult) LastInsertId() (int64, error) { return 0, nil }
func (r rowsAffectedResult) RowsAffected() (int64, error) { return int64(r), nil }

type recordingSQLExecutor struct {
	result      sql.Result
	err         error
	afterExec   func()
	execQueries []string
	execArgs    [][]any
}

func (e *recordingSQLExecutor) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	e.execQueries = append(e.execQueries, query)
	e.execArgs = append(e.execArgs, append([]any(nil), args...))
	if e.err != nil {
		return nil, e.err
	}
	if e.afterExec != nil {
		e.afterExec()
	}
	return e.result, nil
}

func (e *recordingSQLExecutor) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return nil, sql.ErrNoRows
}
