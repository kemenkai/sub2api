//go:build !windows

package sysutil

import (
	"log"
	"os"
	"syscall"
	"time"
)

// reExecSelf 用同一二进制与参数替换当前进程镜像，实现无外部依赖的自重启。
// 监听 socket 不会被继承（Go 运行时已设置 CLOEXEC），新进程重新绑定端口，
// 端口仅瞬时空窗。SQLite（WAL）对进程替换是崩溃安全的。
func reExecSelf() error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	go func() {
		// Give a moment for logs to flush and the HTTP response to be sent
		time.Sleep(100 * time.Millisecond)
		if err := syscall.Exec(exe, os.Args, os.Environ()); err != nil {
			log.Printf("re-exec self failed: %v", err)
			os.Exit(1)
		}
	}()
	return nil
}
