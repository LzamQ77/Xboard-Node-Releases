//go:build linux

package probe

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// gopsutil's Name falls back to cmdline for Linux's truncated 15-byte comm.
// Read only comm and an executable symlink basename instead. Neither command
// arguments nor environment files are accessed, and paths never leave this file.
func processName(ctx context.Context, pid int32) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	root := filepath.Join("/proc", strconv.Itoa(int(pid)))
	return processNameAt(ctx, root)
}
func processNameAt(ctx context.Context, root string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	data, err := os.ReadFile(filepath.Join(root, "comm"))
	if err != nil {
		return "", err
	}
	name := strings.TrimSuffix(string(data), "\n")
	if len(name) >= 15 {
		target, err := os.Readlink(filepath.Join(root, "exe"))
		if err != nil {
			return "", err
		}
		name = filepath.Base(strings.TrimSuffix(target, " (deleted)"))
	}
	return name, nil
}
