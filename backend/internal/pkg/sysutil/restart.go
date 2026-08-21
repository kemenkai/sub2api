// Package sysutil provides system-level utilities for process management.
package sysutil

import (
	"log"
	"os"
	"runtime"
	"time"
)

// RestartService triggers a service restart.
//
// 两种路径：
//   - Linux + systemd（检测 INVOCATION_ID 环境变量）：优雅退出，由 systemd
//     Restart=always 拉起新进程。
//   - 其他环境（本地开发、macOS、裸二进制运行）：自重启（re-exec 自身进程镜像），
//     无需任何外部进程管理器。
func RestartService() error {
	if runtime.GOOS == "linux" && os.Getenv("INVOCATION_ID") != "" {
		log.Println("Initiating service restart by graceful exit...")
		log.Println("systemd will automatically restart the service (Restart=always)")

		// Give a moment for logs to flush and response to be sent
		go func() {
			time.Sleep(100 * time.Millisecond)
			os.Exit(0)
		}()
		return nil
	}

	log.Println("Initiating self-restart (re-exec process image)...")
	return reExecSelf()
}

// RestartServiceAsync is a fire-and-forget version of RestartService.
// It logs errors instead of returning them, suitable for goroutine usage.
func RestartServiceAsync() {
	if err := RestartService(); err != nil {
		log.Printf("Service restart failed: %v", err)
		log.Println("Please restart the service manually.")
	}
}
