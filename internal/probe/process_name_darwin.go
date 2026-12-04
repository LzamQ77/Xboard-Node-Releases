//go:build darwin

package probe

import (
	"context"
	"errors"
	"golang.org/x/sys/unix"
)

func processName(ctx context.Context, pid int32) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	info, err := unix.SysctlKinfoProc("kern.proc.pid", int(pid))
	if err != nil {
		return "", err
	}
	var name []byte
	for _, b := range info.Proc.P_comm {
		if b == 0 {
			break
		}
		name = append(name, byte(b))
	}
	// Darwin's kernel name may be truncated. Do not use gopsutil's fallback,
	// which reads argv; an unidentified process makes missing rows unknown.
	if len(name) >= 15 {
		return "", errors.New("long process name not supported")
	}
	return string(name), nil
}
