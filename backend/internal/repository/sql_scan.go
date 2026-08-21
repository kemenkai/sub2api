package repository

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"time"
)

// sqlDriverTimeLayout 是 modernc sqlite 驱动绑定 time.Time 参数时的文本格式
// （t.String()，如 "2026-08-20 06:46:21.395 +0000 UTC"）。
const sqlDriverTimeLayout = "2006-01-02 15:04:05.999999999 -0700 MST"

// parseSQLDriverTime 解析驱动写入的时间文本。MAX() 等聚合表达式会让驱动丢失
// 列类型信息、不再自动回扫 time.Time，需要在 Go 侧手工解析。
func parseSQLDriverTime(raw string) (time.Time, error) {
	return time.Parse(sqlDriverTimeLayout, strings.TrimSpace(raw))
}

// inClause 返回从 start 开始的 count 个 $n 占位符（"$1,$2,$3"），
// 用于把 PG 的 `= ANY($n)` 数组写法改写为 SQLite 的 `IN (...)`。
func inClause(start, count int) string {
	var b strings.Builder
	for i := 0; i < count; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('$')
		b.WriteString(strconv.Itoa(start + i))
	}
	return b.String()
}

// int64Args 把 []int64 展开为参数切片，配合 inClause 使用。
func int64Args(ids []int64) []any {
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	return args
}

type sqlQueryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// scanSingleRow 执行查询并扫描第一行到 dest。
// 若无结果，可通过 errors.Is(err, sql.ErrNoRows) 判断。
// 如果 Close 失败，会与原始错误合并返回。
// 设计目的：仅依赖 QueryContext，避免 QueryRowContext 对 *sql.Tx 的强绑定，
// 让 ent.Tx 也能作为 sqlExecutor/Queryer 使用。
func scanSingleRow(ctx context.Context, q sqlQueryer, query string, args []any, dest ...any) (err error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()

	if !rows.Next() {
		if err = rows.Err(); err != nil {
			return err
		}
		return sql.ErrNoRows
	}
	if err = rows.Scan(dest...); err != nil {
		return err
	}
	if err = rows.Err(); err != nil {
		return err
	}
	return nil
}
