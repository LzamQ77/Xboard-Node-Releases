package machine

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/diagnostics"
	"github.com/cedar2025/xboard-node/internal/panel"
	"github.com/gorilla/websocket"
)

func TestMachineDiagnosticsIncludeCompleteSortedNonShadowAssignedReceipts(t *testing.T) {
	o := testOrchestrator("")
	for _, id := range []int{8, 2, 6} {
		o.nodeStates[id] = panel.MachineNodeStatus{ID: id}
		o.nodeDiagnostics[id] = &nodeDiagnostic{receipt: diagnostics.NewReceipt(id), eligible: id != 6}
	}
	o.nodeDiagnostics[99] = &nodeDiagnostic{receipt: diagnostics.NewReceipt(99), eligible: true}
	o.nodeDiagnostics[8].receipt.Receive(strings.Repeat("a", 64), 123)
	o.nodeDiagnostics[8].receipt.Fail("invalid_config")
	a := o.controlDiagnostics()
	b := o.controlDiagnostics()
	if len(a.ConfigReceipts) != 2 || a.ConfigReceipts[0].NodeID != 2 || a.ConfigReceipts[1].NodeID != 8 || a.ConfigReceipts[1].State != "failed" || a.ConfigReceipts[1].KernelRunning || a.Sequence+1 != b.Sequence || a.InstanceID != b.InstanceID {
		t.Fatalf("receipt inventory/session: %+v", a)
	}
	delete(o.nodeStates, 8)
	if got := o.controlDiagnostics(); len(got.ConfigReceipts) != 1 || got.ConfigReceipts[0].NodeID != 2 {
		t.Fatalf("unassigned node retained: %+v", got)
	}
	for id := 1; id <= 1025; id++ {
		o.nodeStates[id] = panel.MachineNodeStatus{ID: id}
		o.nodeDiagnostics[id] = &nodeDiagnostic{receipt: diagnostics.NewReceipt(id), eligible: true}
	}
	if o.controlDiagnostics() != nil {
		t.Fatal("oversized list silently truncated")
	}
}
func TestRESTFallbackOnlyAfterControlWasServedAndKeepsPolicyReason(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"protocol":"vless"}`) }))
	defer server.Close()
	o := testOrchestrator(server.URL)
	if got := o.controlDiagnostics().Control.RestFallback; got.Active || got.Reason != nil {
		t.Fatalf("fallback claimed before first REST control: %+v", got)
	}
	if _, err := o.client.ForNode(7).GetConfig(); err != nil {
		t.Fatal(err)
	}
	if got := o.controlDiagnostics().Control.RestFallback; !got.Active || *got.Reason != "ws_unavailable" {
		t.Fatalf("missing actual REST fallback: %+v", got)
	}
	o.wsPolicyKnown = true
	o.wsPolicyEnabled = false
	if got := o.controlDiagnostics().Control.RestFallback; !got.Active || *got.Reason != "ws_disabled" {
		t.Fatalf("disabled policy confused with disconnect: %+v", got)
	}
}

func TestRESTFallbackWaitsForNewControlResponseAfterAuthenticatedSocketCloses(t *testing.T) {
	closePeer := make(chan struct{})
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/socket" {
			fmt.Fprint(w, `{"protocol":"vless"}`)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.WriteJSON(map[string]any{"event": "auth.success"})
		<-closePeer
		_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(1001, ""))
	}))
	defer server.Close()
	o := testOrchestrator(server.URL)
	if _, err := o.client.ForNode(7).GetConfig(); err != nil {
		t.Fatal(err)
	}
	status := make(chan panel.WSStatusChange, 4)
	ws := panel.NewWSClient("ws"+strings.TrimPrefix(server.URL, "http")+"/socket", "token", 1, panel.WSClientConfig{BackoffInitial: time.Hour, BackoffMax: time.Hour}, nil, func(s panel.WSStatusChange) { status <- s }, nil)
	o.ws = ws
	o.wsPolicyKnown = true
	o.wsPolicyEnabled = true
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); ws.Run(ctx) }()
	select {
	case s := <-status:
		if !s.Connected {
			t.Fatal("not authenticated")
		}
	case <-time.After(time.Second):
		t.Fatal("authentication timeout")
	}
	if o.controlDiagnostics().Control.RestFallback.Active {
		t.Fatal("connected socket reported fallback")
	}
	close(closePeer)
	select {
	case s := <-status:
		if s.Connected {
			t.Fatal("did not close")
		}
	case <-time.After(time.Second):
		t.Fatal("close timeout")
	}
	if got := o.controlDiagnostics().Control.RestFallback; got.Active || got.Reason != nil {
		t.Fatalf("startup REST was reused as fresh takeover: %+v", got)
	}
	if _, err := o.client.ForNode(7).GetConfig(); err != nil {
		t.Fatal(err)
	}
	if got := o.controlDiagnostics().Control.RestFallback; !got.Active || *got.Reason != "ws_disconnected" {
		t.Fatalf("actual new REST control not shown: %+v", got)
	}
	cancel()
	<-done
}
