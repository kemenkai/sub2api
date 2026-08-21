//go:build unit

package repository

import (
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestSafeDateFormat(t *testing.T) {
	tests := []struct {
		name        string
		granularity string
		expected    string
	}{
		// 合法值（SQLite 分组表达式模板，{col} 为列占位符）
		{"hour", "hour", `substr({col}, 1, 13) || ':00'`},
		{"day", "day", `substr({col}, 1, 10)`},
		{"week", "week", `strftime('%G', substr({col}, 1, 19)) || '-' || strftime('%V', substr({col}, 1, 19))`},
		{"month", "month", `substr({col}, 1, 7)`},

		// 非法值回退到默认
		{"空字符串", "", `substr({col}, 1, 10)`},
		{"未知粒度 year", "year", `substr({col}, 1, 10)`},
		{"未知粒度 minute", "minute", `substr({col}, 1, 10)`},

		// 恶意字符串
		{"SQL 注入尝试", "'; DROP TABLE users; --", `substr({col}, 1, 10)`},
		{"带引号", "day'", `substr({col}, 1, 10)`},
		{"带括号", "day)", `substr({col}, 1, 10)`},
		{"Unicode", "日", `substr({col}, 1, 10)`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := safeDateFormat(tc.granularity)
			require.Equal(t, tc.expected, got, "safeDateFormat(%q)", tc.granularity)
		})
	}
}

func TestBuildUsageLogBatchInsertQuery_UsesConflictDoNothing(t *testing.T) {
	log := &service.UsageLog{
		UserID:       1,
		APIKeyID:     2,
		AccountID:    3,
		RequestID:    "req-batch-no-update",
		Model:        "gpt-5",
		InputTokens:  10,
		OutputTokens: 5,
		TotalCost:    1.2,
		ActualCost:   1.2,
		CreatedAt:    time.Now().UTC(),
	}
	prepared := prepareUsageLogInsert(log)

	query, _ := buildUsageLogBatchInsertQuery([]string{usageLogBatchKey(log.RequestID, log.APIKeyID)}, map[string]usageLogInsertPrepared{
		usageLogBatchKey(log.RequestID, log.APIKeyID): prepared,
	})

	require.Contains(t, query, "ON CONFLICT (request_id, api_key_id) DO NOTHING")
	require.NotContains(t, strings.ToUpper(query), "DO UPDATE")
}
