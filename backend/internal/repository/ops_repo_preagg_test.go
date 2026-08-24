package repository

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestOpsRepositoryGetLatestHourlyBucketStartParsesText(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := &opsRepository{db: db}

	mock.ExpectQuery(`SELECT MAX\(bucket_start\) FROM ops_metrics_hourly`).
		WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow("2026-08-21 11:00:00"))

	got, ok, err := repo.GetLatestHourlyBucketStart(context.Background())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, time.Date(2026, 8, 21, 11, 0, 0, 0, time.UTC), got)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestOpsRepositoryGetLatestHourlyBucketStartEmpty(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := &opsRepository{db: db}

	mock.ExpectQuery(`SELECT MAX\(bucket_start\) FROM ops_metrics_hourly`).
		WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(nil))

	_, ok, err := repo.GetLatestHourlyBucketStart(context.Background())
	require.NoError(t, err)
	require.False(t, ok)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestOpsRepositoryGetLatestDailyBucketDateParsesText(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := &opsRepository{db: db}

	mock.ExpectQuery(`SELECT MAX\(bucket_date\) FROM ops_metrics_daily`).
		WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow("2026-08-21"))

	got, ok, err := repo.GetLatestDailyBucketDate(context.Background())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, time.Date(2026, 8, 21, 0, 0, 0, 0, time.UTC), got)
	require.NoError(t, mock.ExpectationsWereMet())
}
