//go:build !linux && !darwin

package probe

import (
	"context"
	"errors"
)

func processName(ctx context.Context, _ int32) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return "", errors.New("process names not supported on this platform")
}
