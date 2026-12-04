package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
)

func TestShutdownWinsReloadDuringDrain(t *testing.T) {
	shutdownCtx, stop := context.WithCancel(context.Background())
	defer stop()
	serviceCtx, cancelService := context.WithCancel(shutdownCtx)
	defer cancelService()
	reloadCh := make(chan *config.RootConfig, 1)
	reloadCh <- &config.RootConfig{}
	doneCh := make(chan struct{})
	defer func() {
		select {
		case <-doneCh:
		default:
			close(doneCh)
		}
	}()
	result := make(chan *config.RootConfig, 1)
	go func() { result <- waitForServices(shutdownCtx, reloadCh, doneCh, cancelService) }()

	select {
	case <-serviceCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("reload did not begin service drain")
	}
	stop()
	close(doneCh)
	select {
	case root := <-result:
		if root != nil {
			t.Fatal("shutdown restarted services after a concurrent reload")
		}
	case <-time.After(time.Second):
		t.Fatal("service drain did not finish")
	}
}

func TestReloadUsesLatestValidConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yml")
	writeConfig := func(nodeID int) *config.RootConfig {
		t.Helper()
		data := fmt.Sprintf("panel:\n  url: https://panel.example.com\n  token: test\n  node_id: %d\n", nodeID)
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		root, err := config.LoadRoot(path)
		if err != nil {
			t.Fatal(err)
		}
		return root
	}
	checkNodeID := func(root *config.RootConfig, want int) {
		t.Helper()
		instances, err := root.NormalizeInstances()
		if err != nil {
			t.Fatal(err)
		}
		if got := instances[0].Panel.NodeID; got != want {
			t.Fatalf("reloaded node_id = %d, want %d", got, want)
		}
	}

	first := writeConfig(1)
	ch := make(chan *config.RootConfig, 1)
	offerLatestReload(ch, first)
	selected := <-ch // Old services begin shutting down after this reload.
	offerLatestReload(ch, writeConfig(2))
	offerLatestReload(ch, writeConfig(3))
	if err := os.WriteFile(path, []byte("panel: ["), 0o600); err != nil {
		t.Fatal(err)
	}
	checkNodeID(latestReloadConfig(selected, ch, path), 3)

	// An update saved during shutdown may not have passed the debounce timer.
	selected = writeConfig(4)
	writeConfig(5)
	checkNodeID(latestReloadConfig(selected, ch, path), 5)
}

func TestShutdownAllowsNormalDrainBeyondTwoMinutes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		done := make(chan struct{})
		signals := make(chan os.Signal, 1)
		result := make(chan shutdownDecision, 1)
		go func() { result <- waitForShutdown(done, signals) }()
		time.Sleep(149 * time.Second)
		synctest.Wait()
		select {
		case decision := <-result:
			t.Fatalf("forced exit before normal drain completed: %+v", decision)
		default:
		}
		close(done)
		synctest.Wait()
		if decision := <-result; decision.exitCode != 0 {
			t.Fatalf("completed drain requested forced exit: %+v", decision)
		}
	})
}
func TestShutdownForcesExitAfterFull150SecondBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		done := make(chan struct{})
		signals := make(chan os.Signal, 1)
		result := make(chan shutdownDecision, 1)
		go func() { result <- waitForShutdown(done, signals) }()
		time.Sleep(150*time.Second - time.Nanosecond)
		synctest.Wait()
		select {
		case decision := <-result:
			t.Fatalf("shutdown budget expired early: %+v", decision)
		default:
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if decision := <-result; decision.exitCode != 2 || decision.signal != nil {
			t.Fatalf("expired budget did not request timeout exit: %+v", decision)
		}
	})
}
func TestSecondShutdownSignalForcesExitImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		done := make(chan struct{})
		signals := make(chan os.Signal, 1)
		result := make(chan shutdownDecision, 1)
		go func() { result <- waitForShutdown(done, signals) }()
		time.Sleep(5 * time.Second)
		signals <- syscall.SIGTERM
		synctest.Wait()
		if decision := <-result; decision.exitCode != 1 || decision.signal != syscall.SIGTERM {
			t.Fatalf("second signal was ignored: %+v", decision)
		}
	})
}
