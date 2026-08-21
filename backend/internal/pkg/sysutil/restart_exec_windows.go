//go:build windows

package sysutil

import "errors"

// reExecSelf 在 Windows 上不支持自重启。
func reExecSelf() error {
	return errors.New("self-restart is not supported on Windows; please restart the service manually")
}
