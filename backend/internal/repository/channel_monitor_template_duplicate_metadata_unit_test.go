//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
)

func TestApplyChannelMonitorTemplatePreservesDuplicateOperationMetadataAtomically(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() { _ = client.Close() })

	const templateID int64 = 7
	monitorIDs := []int64{41, 42}

	mock.ExpectBegin()
	expectChannelMonitorTemplateForApply(mock, templateID)
	mock.ExpectExec(`(?s)UPDATE "channel_monitors" SET "body_override" = NULL, "updated_at" = \$1, "api_mode" = \$2, "body_override_mode" = \$3 WHERE .*"template_id" = \$4.*"id" IN \(\$5, \$6\).*"provider" = \$7.*"api_mode" = \$8`).
		WithArgs(
			sqlmock.AnyArg(),
			service.MonitorAPIModeResponses,
			service.MonitorBodyOverrideModeOff,
			templateID,
			monitorIDs[0],
			monitorIDs[1],
			service.MonitorProviderOpenAI,
			service.MonitorAPIModeResponses,
		).
		WillReturnResult(sqlmock.NewResult(0, 2))
	// SQLite 语义：json_patch 覆盖模板头，同时用 json_extract/json_object 保留行内幂等 operation ID 键。
	mock.ExpectExec(`(?s)UPDATE channel_monitors\s+SET extra_headers = json_patch\(\$1, CASE\s+WHEN json_extract\(COALESCE\(extra_headers, '\{\}'\), \$3\) IS NOT NULL\s+THEN json_object\(\$2, json_extract\(COALESCE\(extra_headers, '\{\}'\), \$3\)\)\s+ELSE '\{\}'\s+END\)\s+WHERE template_id = \$4\s+AND id IN \(\$5,\$6\)\s+AND provider = \$7\s+AND api_mode = \$8`).
		WithArgs(
			`{"User-Agent":"template-client"}`,
			service.ChannelMonitorDuplicateOperationIDMetadataKey,
			`$."`+service.ChannelMonitorDuplicateOperationIDMetadataKey+`"`,
			templateID,
			monitorIDs[0],
			monitorIDs[1],
			service.MonitorProviderOpenAI,
			service.MonitorAPIModeResponses,
		).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()

	repo := NewChannelMonitorRequestTemplateRepository(client, db)
	affected, err := repo.ApplyToMonitors(context.Background(), templateID, monitorIDs)

	require.NoError(t, err)
	require.Equal(t, int64(2), affected)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestApplyChannelMonitorTemplateRollsBackWhenHeaderRowCountDiffers(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() { _ = client.Close() })

	const templateID int64 = 7

	mock.ExpectBegin()
	expectChannelMonitorTemplateForApply(mock, templateID)
	mock.ExpectExec(`(?s)UPDATE "channel_monitors" SET .*WHERE `).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectExec(`(?s)UPDATE channel_monitors\s+SET extra_headers = json_patch\(\$1, CASE.*json_object\(\$2,.*WHERE template_id = \$4.*AND id IN \(\$5,\$6\)`).
		WithArgs(
			`{"User-Agent":"template-client"}`,
			service.ChannelMonitorDuplicateOperationIDMetadataKey,
			`$."`+service.ChannelMonitorDuplicateOperationIDMetadataKey+`"`,
			templateID,
			int64(41),
			int64(42),
			service.MonitorProviderOpenAI,
			service.MonitorAPIModeResponses,
		).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectRollback()

	repo := NewChannelMonitorRequestTemplateRepository(client, db)
	affected, err := repo.ApplyToMonitors(context.Background(), templateID, []int64{41, 42})

	require.Zero(t, affected)
	require.EqualError(t, err, "apply template headers: affected 1 rows, expected 2")
	require.NoError(t, mock.ExpectationsWereMet())
}

func expectChannelMonitorTemplateForApply(mock sqlmock.Sqlmock, templateID int64) {
	now := time.Now()
	mock.ExpectQuery(`(?s)SELECT .* FROM "channel_monitor_request_templates" WHERE "channel_monitor_request_templates"\."id" = \$1 LIMIT 2`).
		WithArgs(templateID).
		WillReturnRows(sqlmock.NewRows([]string{
			"id", "created_at", "updated_at", "name", "provider", "api_mode", "description",
			"extra_headers", "body_override_mode", "body_override",
		}).AddRow(
			templateID, now, now, "monitor-template", service.MonitorProviderOpenAI,
			service.MonitorAPIModeResponses, "", []byte(`{"User-Agent":"template-client"}`),
			service.MonitorBodyOverrideModeOff, nil,
		))
}
