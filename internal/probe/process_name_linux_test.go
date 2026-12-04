//go:build linux

package probe

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestLinuxProcessNameDoesNotReadArgumentsOrEnvironment(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "comm"), []byte("long-process-na\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/private/path/long-process-name", filepath.Join(root, "exe")); err != nil {
		t.Fatal(err)
	}
	// No cmdline or environ file exists. Recovering the full basename still
	// succeeds using the symlink alone, including the long-name case where
	// gopsutil would access cmdline.
	name, err := processNameAt(context.Background(), root)
	if err != nil || name != "long-process-name" {
		t.Fatalf("basename recovery %q: %v", name, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := processNameAt(ctx, root); !errors.Is(err, context.Canceled) {
		t.Fatal("name read ignored cancellation")
	}
}
