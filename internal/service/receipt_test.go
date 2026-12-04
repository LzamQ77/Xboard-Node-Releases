package service

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/diagnostics"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/tracker"
)

func receiptService(t *testing.T, users bool) (*Service, *fakeKernel) {
	t.Helper()
	k := &fakeKernel{}
	s := newTestService(k)
	s.cfg = &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	s.receipt = diagnostics.NewReceipt(7)
	s.tracker = tracker.New()
	cfg := &model.NodeSpec{Protocol: "vless", ServerPort: 12345, ConfigRevision: strings.Repeat("a", 64)}
	cp := &recordingControlPlane{bootstrap: controlplane.Bootstrap{Config: cfg}}
	if users {
		cp.bootstrap.Users = []model.UserSpec{{ID: 1, UUID: "user-one"}}
	} else {
		cp.bootstrap.Users = []model.UserSpec{}
	}
	s.source = cp
	if err := s.initialSetup(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s, k
}
func TestConfigReceiptsRequireActualKernelApplicationAndTrackNoUsers(t *testing.T) {
	for _, hasUsers := range []bool{false, true} {
		s, k := receiptService(t, hasUsers)
		got := s.ConfigReceiptSnapshot()
		if hasUsers {
			if got.State != "applied" || !got.KernelRunning || got.AppliedAt == nil || *got.AppliedRevision != strings.Repeat("a", 64) || got.UserCount != 1 {
				t.Fatalf("initial applied receipt: %+v", got)
			}
		} else {
			if got.State != "validated" || got.KernelRunning || got.AppliedAt != nil || got.AppliedRevision != nil || k.startCalls != 0 {
				t.Fatalf("empty users claimed applied: %+v", got)
			}
			s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncUsers, Users: []model.UserSpec{{ID: 1, UUID: "user-one"}}})
			if got = s.ConfigReceiptSnapshot(); got.State != "applied" || !got.KernelRunning || got.UserCount != 1 {
				t.Fatalf("later user start did not apply config: %+v", got)
			}
		}
	}
}
func TestMetadataOnlyRevisionDoesNotRestartOrFabricateAppliedTime(t *testing.T) {
	s, k := receiptService(t, true)
	before := s.ConfigReceiptSnapshot()
	copy := *s.lastConfig
	copy.ConfigRevision = strings.Repeat("b", 64)
	if computeConfigHash(&copy) != s.lastConfigHash {
		t.Fatal("revision metadata changed runtime hash")
	}
	s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncConfig, Config: &copy})
	got := s.ConfigReceiptSnapshot()
	if got.State != "validated" || *got.ReceivedRevision != copy.ConfigRevision || *got.AppliedRevision != strings.Repeat("a", 64) || *got.AppliedAt != *before.AppliedAt || k.startCalls != 1 {
		t.Fatalf("metadata-only config claimed applied: %+v", got)
	}
	// A real later start must use the latest desired metadata, not the old revision.
	s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncUsers, Users: []model.UserSpec{}})
	s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncUsers, Users: []model.UserSpec{{ID: 1, UUID: "user-one"}}})
	if got = s.ConfigReceiptSnapshot(); got.State != "applied" || *got.AppliedRevision != copy.ConfigRevision {
		t.Fatalf("real later start used obsolete revision: %+v", got)
	}
}
func TestFailedConfigKeepsPriorAppliedRevisionAndKernelObservationThenRecovers(t *testing.T) {
	s, k := receiptService(t, true)
	old := s.ConfigReceiptSnapshot()
	invalid := *s.lastConfig
	invalid.Protocol = "unimplemented"
	invalid.ConfigRevision = strings.Repeat("b", 64)
	s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncConfig, Config: &invalid})
	got := s.ConfigReceiptSnapshot()
	if got.State != "failed" || *got.ErrorCode != "unsupported_protocol" || *got.AppliedRevision != *old.AppliedRevision || !got.KernelRunning || *got.ReceivedRevision != invalid.ConfigRevision || k.startCalls != 1 {
		t.Fatalf("invalid config disrupted prior receipt: %+v", got)
	}
	next := *s.lastConfig
	next.ServerPort++
	next.ConfigRevision = strings.Repeat("c", 64)
	k.reloadErr = errors.New("private backend failure")
	k.startErr = errors.New("secret certificate path")
	s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncConfig, Config: &next})
	got = s.ConfigReceiptSnapshot()
	if got.State != "failed" || *got.ErrorCode != "kernel_reload_failed" || *got.AppliedRevision != *old.AppliedRevision || !got.KernelRunning {
		t.Fatalf("failed reload lost prior application: %+v", got)
	}
	k.reloadErr = nil
	k.startErr = nil
	s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncConfig, Config: &next})
	if got = s.ConfigReceiptSnapshot(); got.State != "applied" || *got.AppliedRevision != next.ConfigRevision || got.ErrorCode != nil {
		t.Fatalf("recovery not applied: %+v", got)
	}
}
func TestRejectedNormalizationAndSupersededRESTCannotOverwriteNewerReceipt(t *testing.T) {
	s, _ := receiptService(t, true)
	// Prevent resync from starting another goroutine while testing main-loop ordering.
	s.pullActive.Store(true)
	s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncConfig, ConfigAttempt: &controlplane.ConfigAttempt{Revision: strings.Repeat("b", 64), ReceivedAt: 123, ErrorCode: "invalid_config"}})
	got := s.ConfigReceiptSnapshot()
	if got.State != "failed" || *got.ErrorCode != "invalid_config" || *got.ReceivedRevision != strings.Repeat("b", 64) || !got.KernelRunning {
		t.Fatalf("rejected normalization not visible: %+v", got)
	}
	s.resyncAfterPull.Store(true)
	// Poll errors are carried to the main loop. A superseded result cannot mutate receipts.
	s.source = &nonPollingPlane{recordingControlPlane: recordingControlPlane{}}
	s.applyPullResult(context.Background(), pullResult{failed: true, attempt: &controlplane.ConfigAttempt{Revision: strings.Repeat("c", 64), ErrorCode: "invalid_config"}})
	if got = s.ConfigReceiptSnapshot(); *got.ReceivedRevision != strings.Repeat("b", 64) {
		t.Fatalf("superseded error overwrote newer receipt: %+v", got)
	}
}

type nonPollingPlane struct{ recordingControlPlane }

func (*nonPollingPlane) SupportsPolling() bool { return false }

func TestEveryNewWSConfigAttemptSupersedesOlderRESTReceipt(t *testing.T) {
	for _, kind := range []string{"metadata-only", "runtime-invalid"} {
		t.Run(kind, func(t *testing.T) {
			s, k := receiptService(t, true)
			s.source = &nonPollingPlane{}
			stale := *s.lastConfig
			stale.ConfigRevision = strings.Repeat("c", 64)
			stale.ServerPort = 23456
			ws := *s.lastConfig
			ws.ConfigRevision = strings.Repeat("b", 64)
			if kind == "runtime-invalid" {
				ws.Protocol = "unsupported"
			}
			s.pullActive.Store(true)
			s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncConfig, Config: &ws})
			want := s.ConfigReceiptSnapshot()
			desiredBefore := *s.lastConfig
			s.applyPullResult(context.Background(), pullResult{config: &stale, receiptConfig: &stale, configHash: computeConfigHash(&stale), attempt: &controlplane.ConfigAttempt{Revision: stale.ConfigRevision}})
			got := s.ConfigReceiptSnapshot()
			if got.State != want.State || *got.ReceivedRevision != *want.ReceivedRevision || s.lastConfig.ConfigRevision != desiredBefore.ConfigRevision || s.lastConfig.ServerPort != desiredBefore.ServerPort || k.startCalls != 1 {
				t.Fatalf("stale REST overwrote new WS %s: got=%+v desired=%+v", kind, got, s.lastConfig)
			}
		})
	}
}
