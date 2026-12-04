package diagnostics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestReceiptFailureRetainsPriorApplicationAndActualKernelState(t *testing.T) {
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	r := NewReceipt(9)
	r.Receive(a, 123)
	r.Validate()
	r.Applied(a)
	before := r.Snapshot(true, 3)
	r.Receive(b, 124)
	r.Validate()
	r.Fail("kernel_reload_failed")
	got := r.Snapshot(true, 4)
	if got.State != "failed" || *got.ReceivedRevision != b || *got.AppliedRevision != a || *got.AppliedAt != *before.AppliedAt || !got.KernelRunning || got.UserCount != 4 || *got.ErrorCode != "kernel_reload_failed" {
		t.Fatalf("failed attempt lost prior success: %+v", got)
	}
	*got.AppliedRevision = "mutated"
	*got.ErrorCode = "mutated"
	again := r.Snapshot(false, 0)
	if *again.AppliedRevision != a || *again.ErrorCode != "kernel_reload_failed" || again.KernelRunning {
		t.Fatalf("snapshot mutated recorder: %+v", again)
	}
	r.Receive(b, 125)
	r.Validate()
	if recovered := r.Snapshot(true, 4); recovered.State != "validated" || recovered.ErrorCode != nil || recovered.FailedAt != nil || *recovered.AppliedRevision != a {
		t.Fatalf("recovery validation: %+v", recovered)
	}
	r.Applied(b)
	if recovered := r.Snapshot(true, 4); recovered.State != "applied" || *recovered.AppliedRevision != b {
		t.Fatalf("recovery application: %+v", recovered)
	}
}
func TestNoUsersAndMetadataOnlyRevisionsAreValidatedWithoutFabricatingApplication(t *testing.T) {
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	r := NewReceipt(1)
	r.Receive(a, 123)
	r.Validate()
	if got := r.Snapshot(false, 0); got.State != "validated" || got.AppliedAt != nil || got.AppliedRevision != nil {
		t.Fatalf("no-users config claimed applied: %+v", got)
	}
	r.Applied(a)
	old := r.Snapshot(true, 1)
	r.Receive(b, 124)
	r.Validate()
	r.ConfirmApplied(b)
	got := r.Snapshot(true, 1)
	if got.State != "validated" || *got.AppliedRevision != a || *got.AppliedAt != *old.AppliedAt {
		t.Fatalf("metadata-only change claimed applied: %+v", got)
	}
	r.Receive(a, 125)
	r.Validate()
	r.ConfirmApplied(a)
	if got = r.Snapshot(true, 1); got.State != "applied" || *got.AppliedAt != *old.AppliedAt {
		t.Fatalf("same applied revision lost application timestamp: %+v", got)
	}
}
func TestRecordersBoundCodesAndSessionSequenceWithoutLeakingErrors(t *testing.T) {
	h := &HTTPRecorder{}
	h.Observe(401, "authentication_failed")
	h.Observe(200, "")
	h.Observe(0, "https://secret:token@example.invalid")
	got := h.Snapshot()
	if got.Successes != 1 || got.Failures != 2 || got.LastStatus != nil || *got.LastErrorCode != "unknown" || got.LastSuccessAt == nil {
		t.Fatalf("HTTP observation: %+v", got)
	}
	ws := &WSRecorder{}
	ws.Attempt(false)
	ws.Authenticated()
	ws.PongSent()
	ws.Closed("remote_closed", ptr(1001))
	ws.RetryAt(time.Now().Add(time.Minute))
	ws.Attempt(true)
	w := ws.Snapshot()
	if w.Connected || w.AuthenticatedAt == nil || w.LastPongSentAt == nil || w.NextRetryAt != nil || w.ReconnectAttempts != 1 || *w.LastCloseCode != 1001 {
		t.Fatalf("WS observation: %+v", w)
	}
	m1, m2 := NewMachine(), NewMachine()
	a := m1.Sample(Control{HTTP: got, WS: w}, nil)
	b := m1.Sample(Control{}, nil)
	if a.InstanceID == m2.Sample(Control{}, nil).InstanceID || len(a.InstanceID) != 32 || a.Sequence != 1 || b.Sequence != 2 || a.ConfigReceipts == nil {
		t.Fatalf("process identity/sequence: %+v %+v", a, b)
	}
	encoded, _ := json.Marshal(a)
	if strings.Contains(string(encoded), "secret") {
		t.Fatalf("wire leaked secret: %s", encoded)
	}
	if m1.Sample(Control{}, make([]Receipt, 1025)) != nil {
		t.Fatal("oversized receipt list silently truncated")
	}
	m1.sequence = MaxInteger
	if m1.Sample(Control{}, nil) != nil {
		t.Fatal("unsafe integer sequence emitted")
	}
}
func TestConcurrentObservationsAreCountedOnceAndSnapshotsAreIndependent(t *testing.T) {
	h := &HTTPRecorder{}
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); h.Observe(200, ""); _ = h.Snapshot() }()
	}
	wg.Wait()
	a := h.Snapshot()
	if a.Successes != 100 {
		t.Fatalf("lost concurrent observations: %+v", a)
	}
	*a.LastStatus = 500
	if *h.Snapshot().LastStatus != 200 {
		t.Fatal("snapshot pointer aliases recorder")
	}
}
func TestNetworkClassificationUsesTypedCauseInsteadOfUntrustedText(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{{context.Canceled, "canceled"}, {context.DeadlineExceeded, "timeout"}, {&net.DNSError{Name: "private-host", IsNotFound: true}, "dns_error"}, {fmt.Errorf("secret: %w", syscall.ECONNREFUSED), "connection_refused"}, {errors.New("timeout password=secret"), "network_error"}} {
		if got := NetworkError(tc.err); got != tc.want {
			t.Fatalf("classification %T: %s want %s", tc.err, got, tc.want)
		}
	}
}

func TestCanonicalValidWireFixturesRoundTripWithoutUnknownFields(t *testing.T) {
	data, err := os.ReadFile("../../docs/contracts/fixtures/control-diagnostics-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixtures struct {
		Valid []struct {
			Name       string          `json:"name"`
			Definition string          `json:"definition"`
			Value      json.RawMessage `json:"value"`
		} `json:"valid"`
	}
	if err = json.Unmarshal(data, &fixtures); err != nil {
		t.Fatal(err)
	}
	for _, fixture := range fixtures.Valid {
		t.Run(fixture.Name, func(t *testing.T) {
			var target any
			switch fixture.Definition {
			case "Envelope":
				target = &Envelope{}
			case "Receipt":
				target = &Receipt{}
			default:
				return
			}
			decoder := json.NewDecoder(strings.NewReader(string(fixture.Value)))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(target); err != nil {
				t.Fatalf("canonical wire disagrees with structs: %v", err)
			}
			got, err := json.Marshal(target)
			if err != nil {
				t.Fatal(err)
			}
			var a, b any
			_ = json.Unmarshal(fixture.Value, &a)
			_ = json.Unmarshal(got, &b)
			if !reflect.DeepEqual(a, b) {
				t.Fatalf("wire fields dropped or invented: %s != %s", got, fixture.Value)
			}
		})
	}
}
