package repository

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"

	_ "modernc.org/sqlite"
)

// SQLiteDumper implements service.DBDumper for the embedded SQLite database.
//
// Dump 使用 SQLite 在线备份语义（VACUUM INTO 生成一致性快照文件），
// 等价于原 pg_dump 的逻辑快照：边服务边备份，结果是一个完整自洽的数据库文件。
//
// Restore 无法在服务运行期间安全替换被 WAL 连接占用的数据库文件，
// 因此明确拒绝并提示运维操作路径（停服后手工替换文件）。
type SQLiteDumper struct {
	cfg *config.DatabaseConfig
}

// NewSQLiteDumper creates a new SQLiteDumper
func NewSQLiteDumper(cfg *config.Config) service.DBDumper {
	return &SQLiteDumper{cfg: &cfg.Database}
}

// Dump 生成数据库的一致性快照并以流式 reader 返回（调用方关闭 reader 时清理临时文件）。
func (d *SQLiteDumper) Dump(ctx context.Context) (io.ReadCloser, error) {
	path := strings.TrimSpace(d.cfg.Path)
	if path == "" {
		path = defaultSQLitePath
	}

	db, err := sql.Open("sqlite", sqliteDSN(path))
	if err != nil {
		return nil, fmt.Errorf("open sqlite for dump: %w", err)
	}
	defer func() { _ = db.Close() }()

	tmp, err := os.CreateTemp("", "sub2api-backup-*.db")
	if err != nil {
		return nil, fmt.Errorf("create temp snapshot file: %w", err)
	}
	tmpPath := tmp.Name()
	_ = tmp.Close()
	// VACUUM INTO 要求目标文件不存在或为空数据库；先删除占位文件。
	_ = os.Remove(tmpPath)

	if _, err := db.ExecContext(ctx, `VACUUM INTO ?`, tmpPath); err != nil {
		_ = os.Remove(tmpPath)
		return nil, fmt.Errorf("sqlite backup (VACUUM INTO): %w", err)
	}

	f, err := os.Open(tmpPath)
	if err != nil {
		_ = os.Remove(tmpPath)
		return nil, fmt.Errorf("open snapshot: %w", err)
	}
	return &tempFileReadCloser{File: f, path: tmpPath}, nil
}

// Restore 不支持在线恢复：运行中的服务持有 WAL 连接，直接替换文件会导致连接分裂。
// 运维路径：停止服务 → 用备份文件替换 database.path 指向的文件 → 重启服务。
func (d *SQLiteDumper) Restore(ctx context.Context, data io.Reader) error {
	return fmt.Errorf(
		"sqlite online restore is not supported: stop the server, replace the database file at %s with the backup file, then restart",
		filepath.Clean(strings.TrimSpace(d.cfg.Path)),
	)
}

// tempFileReadCloser 在关闭时删除底层临时文件。
type tempFileReadCloser struct {
	*os.File
	path string
}

func (c *tempFileReadCloser) Close() error {
	err := c.File.Close()
	_ = os.Remove(c.path)
	return err
}
