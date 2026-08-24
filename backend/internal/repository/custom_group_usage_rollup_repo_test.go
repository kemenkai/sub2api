//go:build unit

package repository

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseFlexibleSQLiteTime(t *testing.T) {
	setGroupUsageRollupTestTimezone(t)

	cases := []struct {
		name  string
		input string
		want  time.Time
	}{
		{
			name:  "driver string UTC",
			input: "2026-08-20 16:00:00 +0000 UTC",
			want:  time.Date(2026, 8, 20, 16, 0, 0, 0, time.UTC),
		},
		{
			name:  "driver string local with monotonic suffix",
			input: "2026-08-21 14:13:45.016538 +0800 CST m=+2045.534206918",
			want:  time.Date(2026, 8, 21, 14, 13, 45, 16538000, time.FixedZone("CST", 8*3600)),
		},
		{
			name:  "rfc3339",
			input: "2026-08-21T14:13:45.016538+08:00",
			want:  time.Date(2026, 8, 21, 6, 13, 45, 16538000, time.UTC),
		},
		{
			name:  "plain local",
			input: "2026-08-21 14:13:45",
			want:  time.Date(2026, 8, 21, 6, 13, 45, 0, time.UTC),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseFlexibleSQLiteTime(tc.input)
			require.NoError(t, err)
			require.True(t, tc.want.Equal(got), "want %v, got %v", tc.want, got)
		})
	}

	_, err := parseFlexibleSQLiteTime("")
	require.Error(t, err)
	_, err = parseFlexibleSQLiteTime("not-a-time")
	require.Error(t, err)
}
