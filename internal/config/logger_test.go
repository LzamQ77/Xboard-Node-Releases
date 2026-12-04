package config

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestInitLoggerRestrictsFilePermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not expose Unix permission bits")
	}
	t.Cleanup(func() { InitLogger(LogConfig{Output: "stdout"}) })

	for _, existing := range []bool{false, true} {
		name := "new"
		if existing {
			name = "existing"
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "node.log")
			if existing {
				if err := os.WriteFile(path, []byte("previous log\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			InitLogger(LogConfig{Output: path})
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if got := info.Mode().Perm(); got != 0o600 {
				t.Fatalf("log file permission = %04o, want 0600", got)
			}
		})
	}
}
