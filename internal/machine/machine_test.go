package machine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/panel"
	"github.com/gorilla/websocket"
)

func testOrchestrator(url string) *Orchestrator {
	return New(&config.Config{
		Panel:   config.PanelConfig{URL: url},
		Machine: &config.MachineConfig{MachineID: 1, Token: "test"},
		Kernel:  config.KernelConfig{Type: "singbox"},
		WS: config.WSConfig{
			StatusInterval: 1, HandshakeTimeout: 1,
			BackoffInitial: 1, BackoffMax: 1,
		},
	}, BuildInfo{Version: "test-version", BuildTime: "test-build"})
}

func TestExitedNodeIsRemovedForRediscovery(t *testing.T) {
	o := testOrchestrator("")
	mailbox := controlplane.NewNodeMailbox()
	handle := &nodeHandle{mailbox: mailbox}
	o.nodes[7] = handle
	o.mailboxes[7] = mailbox
	o.statuses[7] = make(chan controlplane.StatusChange, 1)

	o.unregisterNode(7, handle)
	if _, ok := o.nodes[7]; ok {
		t.Fatal("exited node remains registered and would block restart")
	}
	if _, ok := o.mailboxes[7]; ok {
		t.Fatal("exited node mailbox remains registered")
	}
	if _, ok := o.statuses[7]; ok {
		t.Fatal("exited node status channel remains registered")
	}

	replacement := &nodeHandle{mailbox: controlplane.NewNodeMailbox()}
	o.nodes[7] = replacement
	o.mailboxes[7] = replacement.mailbox
	o.unregisterNode(7, handle)
	if o.nodes[7] != replacement || o.mailboxes[7] != replacement.mailbox {
		t.Fatal("old node cleanup removed replacement node")
	}
}

func TestFailedNodeIsReportedUntilRetryRuns(t *testing.T) {
	var configAvailable atomic.Bool
	reports := make(chan map[string]any, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/config":
			if !configAvailable.Load() {
				http.Error(w, "private-token=should-not-leave-node", http.StatusServiceUnavailable)
				return
			}
			_, _ = fmt.Fprint(w, `{"protocol":"shadowsocks","server_port":8388,"cipher":"aes-128-gcm","network":"tcp"}`)
		case "/api/v2/server/user":
			_, _ = fmt.Fprint(w, `{"users":[]}`)
		case "/api/v2/server/handshake":
			http.Error(w, "ws unavailable", http.StatusServiceUnavailable)
		case "/api/v2/server/machine/status":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode report: %v", err)
			}
			reports <- body
		case "/api/v2/server/machine/nodes":
			_, _ = fmt.Fprint(w, `{"nodes":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	o := testOrchestrator(server.URL)
	o.cfg.Node.TrackInterval = 1
	o.cfg.Node.DeviceReportInterval = 1
	o.cfg.WS.DiscoveryInterval = 1
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	assigned := panel.MachineNode{ID: 7, Type: "shadowsocks", Name: "test node"}
	state := func(want string) panel.MachineNodeStatus {
		t.Helper()
		deadline := time.After(3 * time.Second)
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			o.mu.Lock()
			got := o.nodeStates[7]
			o.mu.Unlock()
			if got.State == want {
				return got
			}
			select {
			case <-deadline:
				t.Fatalf("node state = %q; want %q", got.State, want)
			case <-tick.C:
			}
		}
	}

	o.startNode(ctx, assigned)
	failed := state("failed")
	if failed.LastError != "initial setup failed" || strings.Contains(failed.LastError, "private-token") {
		t.Fatalf("unsafe or missing failure category: %+v", failed)
	}
	o.reportMachineStatus()
	first := <-reports
	nodes, ok := first["nodes"].([]any)
	if !ok || len(nodes) != 1 {
		t.Fatalf("failed node disappeared from report: %#v", first["nodes"])
	}
	if got := nodes[0].(map[string]any)["state"]; got != "failed" {
		t.Fatalf("reported state = %v, want failed", got)
	}

	configAvailable.Store(true)
	o.startNode(ctx, assigned)
	running := state("running")
	if running.LastError != "" {
		t.Fatalf("successful retry retained old failure: %+v", running)
	}
	o.reportMachineStatus()
	second := <-reports
	nodes = second["nodes"].([]any)
	if len(nodes) != 1 || nodes[0].(map[string]any)["state"] != "running" {
		t.Fatalf("successful retry not reported: %#v", second["nodes"])
	}

	cancel()
	o.stopAll()
	o.rediscover(context.Background())
	o.mu.Lock()
	_, retained := o.nodeStates[7]
	o.mu.Unlock()
	if retained {
		t.Fatal("removed node retained stale fleet status")
	}
}

func TestMachineStatusOmitsOversizedNodeSet(t *testing.T) {
	reports := make(chan map[string]json.RawMessage, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode report: %v", err)
		}
		reports <- body
	}))
	defer server.Close()
	o := testOrchestrator(server.URL)
	for id := 1; id <= 1025; id++ {
		o.nodeStates[id] = panel.MachineNodeStatus{ID: id, State: "running", Kernel: "singbox"}
	}
	o.reportMachineStatus()
	got := <-reports
	if _, ok := got["nodes"]; ok {
		t.Fatal("incomplete node set was sent")
	}
	if _, ok := got["agent"]; !ok {
		t.Fatal("oversized node set suppressed agent metadata")
	}
	if _, ok := got["cpu"]; !ok {
		t.Fatal("oversized node set suppressed resource load")
	}
}

func TestMachineAgentMetadataIsPrintableAndBounded(t *testing.T) {
	o := New(&config.Config{
		InstanceID: strings.Repeat("界", 100) + "\nsecret",
		Panel:      config.PanelConfig{URL: "http://example.test"},
		Machine:    &config.MachineConfig{MachineID: 1, Token: "test"},
	}, BuildInfo{Version: strings.Repeat("v", 80) + "\x00", BuildTime: "now\nthen"})
	if len(o.agent.Version) > 64 || len(o.agent.BuildTime) > 64 || len(o.agent.InstanceID) > 128 {
		t.Fatalf("agent metadata exceeded byte limits: %+v", o.agent)
	}
	if strings.ContainsAny(o.agent.Version+o.agent.BuildTime+o.agent.InstanceID, "\x00\n\r") {
		t.Fatalf("agent metadata contains control characters: %+v", o.agent)
	}
}

func TestRediscoveryRetriesFailedWebSocketHandshake(t *testing.T) {
	var handshakes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/handshake":
			if handshakes.Add(1) == 1 {
				http.Error(w, "temporary failure", http.StatusServiceUnavailable)
				return
			}
			_, _ = fmt.Fprint(w, `{"websocket":{"enabled":true,"ws_url":"ws://127.0.0.1:1/ws"}}`)
		case "/api/v2/server/machine/nodes":
			_, _ = fmt.Fprint(w, `{"nodes":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	o := testOrchestrator(server.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	o.refreshWS(ctx)
	if o.ws != nil {
		t.Fatal("WebSocket started despite failed handshake")
	}
	o.rediscover(ctx)
	if o.pendingWS == nil || handshakes.Load() != 2 {
		t.Fatalf("rediscovery did not retry WebSocket handshake: candidate=%v calls=%d", o.pendingWS, handshakes.Load())
	}
}

func TestRediscoveryRetriesWebSocketWhenNodeListFails(t *testing.T) {
	var handshakes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/handshake":
			if handshakes.Add(1) == 1 {
				http.Error(w, "temporary failure", http.StatusServiceUnavailable)
				return
			}
			_, _ = fmt.Fprint(w, `{"websocket":{"enabled":true,"ws_url":"ws://127.0.0.1:1/ws"}}`)
		case "/api/v2/server/machine/nodes":
			http.Error(w, "nodes temporarily unavailable", http.StatusServiceUnavailable)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	o := testOrchestrator(server.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	o.refreshWS(ctx)
	o.rediscover(ctx)
	if o.pendingWS == nil || handshakes.Load() != 2 {
		t.Fatalf("nodes failure suppressed WebSocket retry: candidate=%v handshakes=%d", o.pendingWS, handshakes.Load())
	}
}

func TestMachineWebSocketFollowsPanelURLAndDisable(t *testing.T) {
	newWSServer := func() (*httptest.Server, <-chan struct{}, <-chan struct{}) {
		connected := make(chan struct{}, 2)
		closed := make(chan struct{}, 2)
		upgrader := websocket.Upgrader{}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("machine_id") != "1" || r.URL.Query().Get("token") != "test" {
				http.Error(w, "invalid machine auth", http.StatusUnauthorized)
				return
			}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			if err := conn.WriteJSON(map[string]string{"event": "auth.success"}); err != nil {
				return
			}
			connected <- struct{}{}
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					closed <- struct{}{}
					return
				}
			}
		}))
		return server, connected, closed
	}
	first, firstConnected, firstClosed := newWSServer()
	second, secondConnected, secondClosed := newWSServer()
	badDialed := make(chan struct{}, 1)
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case badDialed <- struct{}{}:
		default:
		}
		http.Error(w, "not a websocket endpoint", http.StatusNotFound)
	}))
	var enabled atomic.Bool
	enabled.Store(true)
	var configured atomic.Bool
	configured.Store(true)
	var unavailable atomic.Bool
	var wsURL atomic.Value
	wsURL.Store("ws" + strings.TrimPrefix(first.URL, "http"))
	panelServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/handshake":
			if unavailable.Load() {
				http.Error(w, "temporary failure", http.StatusServiceUnavailable)
				return
			}
			_, _ = fmt.Fprintf(w, `{"websocket":{"enabled":%t,"configured":%t,"ws_url":%q}}`, enabled.Load(), configured.Load(), wsURL.Load().(string))
		case "/api/v2/server/machine/nodes":
			_, _ = fmt.Fprint(w, `{"nodes":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		panelServer.Close()
		first.Close()
		second.Close()
		bad.Close()
	}()
	o := testOrchestrator(panelServer.URL)
	statuses := make(chan controlplane.StatusChange, 4)
	o.registerNode(7, statuses)
	wait := func(ch <-chan struct{}, name string) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for %s", name)
		}
	}
	waitStatus := func(connected bool) {
		t.Helper()
		select {
		case got := <-statuses:
			if got.Connected != connected {
				t.Fatalf("WS status = %v, want %v", got.Connected, connected)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for WS status %v", connected)
		}
	}

	o.refreshWS(ctx)
	wait(firstConnected, "first WS connection")
	waitStatus(true)
	old := o.ws

	// The worker heartbeat may briefly expire while its existing socket is
	// healthy. configured=true distinguishes this from an admin disable.
	enabled.Store(false)
	o.rediscover(ctx)
	if o.ws != old || !old.IsConnected() {
		t.Fatal("temporary worker heartbeat loss closed the working WS")
	}
	enabled.Store(true)

	// An invalid replacement endpoint must not tear down a healthy socket.
	wsURL.Store("ws" + strings.TrimPrefix(bad.URL, "http"))
	o.rediscover(ctx)
	wait(badDialed, "invalid WS endpoint attempt")
	if o.ws != old || !old.IsConnected() {
		t.Fatal("invalid replacement endpoint closed the working WS")
	}

	wsURL.Store("ws" + strings.TrimPrefix(second.URL, "http"))
	o.rediscover(ctx)
	wait(firstClosed, "old WS close")
	wait(secondConnected, "new WS connection")
	waitStatus(true)
	if o.ws == old || o.wsURL != wsURL.Load().(string) {
		t.Fatal("machine kept the obsolete WS endpoint")
	}
	o.onWSStatusFrom(old, panel.WSStatusChange{Connected: false})
	select {
	case status := <-statuses:
		t.Fatalf("obsolete WS changed current status: %+v", status)
	default:
	}

	unavailable.Store(true)
	o.rediscover(ctx)
	if o.ws == nil || !o.ws.IsConnected() {
		t.Fatal("temporary handshake failure stopped a working WS connection")
	}
	unavailable.Store(false)
	configured.Store(false)
	enabled.Store(false)
	o.rediscover(ctx)
	wait(secondClosed, "disabled WS close")
	waitStatus(false)
	if o.ws != nil || o.wsURL != "" {
		t.Fatal("machine kept WS active after panel disabled it")
	}
}

func TestMachineWebSocketPromotionDeliversConnectedWithNearlyFullStatusChannel(t *testing.T) {
	o := testOrchestrator("")
	old := panel.NewWSClient("", "", 0, panel.WSClientConfig{}, nil, nil, nil)
	candidate := panel.NewWSClient("", "", 0, panel.WSClientConfig{}, nil, nil, nil)
	o.ws, o.wsURL = old, "ws://old.example"
	o.pendingWS, o.pendingWSURL = candidate, "ws://new.example"
	oldCtx, oldCancel := context.WithCancel(context.Background())
	defer oldCancel()
	o.wsCancel = oldCancel
	statuses := make(chan controlplane.StatusChange, 4)
	for range 3 {
		statuses <- controlplane.StatusChange{Connected: false}
	}
	o.registerNode(7, statuses)

	o.onWSStatusFrom(candidate, panel.WSStatusChange{Connected: true})
	if oldCtx.Err() != context.Canceled || o.ws != candidate || o.pendingWS != nil {
		t.Fatal("authenticated WS candidate was not promoted")
	}
	for range 3 {
		<-statuses
	}
	select {
	case status := <-statuses:
		if !status.Connected {
			t.Fatal("promotion queued a disconnect instead of connected status")
		}
	default:
		t.Fatal("promotion dropped connected status from nearly full channel")
	}
}

func TestLegacyHandshakeDisabledStopsMachineWebSocket(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"websocket":{"enabled":false}}`)
	}))
	defer server.Close()
	o := testOrchestrator(server.URL)
	o.ws = panel.NewWSClient("ws://old.example", "test", 0, panel.WSClientConfig{}, nil, nil, nil)
	o.wsURL = "ws://old.example"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	oldCtx, oldCancel := context.WithCancel(ctx)
	o.wsCancel = oldCancel
	o.refreshWS(ctx)
	if o.ws != nil || o.wsURL != "" || oldCtx.Err() != context.Canceled {
		t.Fatal("old panel enabled=false did not disable WS")
	}
}

func TestObsoleteMachineWebSocketCannotUpdateNodeMailbox(t *testing.T) {
	o := testOrchestrator("")
	old := panel.NewWSClient("", "", 0, panel.WSClientConfig{}, nil, nil, nil)
	current := panel.NewWSClient("", "", 0, panel.WSClientConfig{}, nil, nil, nil)
	o.ws = current
	mailbox := controlplane.NewNodeMailbox()
	mailbox.MarkReady()
	o.nodes[7] = &nodeHandle{mailbox: mailbox, kernelCfg: config.KernelConfig{Type: "singbox"}}
	o.mailboxes[7] = mailbox
	event := panel.WSEvent{Type: panel.WSEventSyncUsers, NodeID: 7, Users: []panel.User{{ID: 1, UUID: "user-1"}}}
	o.onWSEventFrom(old, event)
	if state := mailbox.DrainIfReady(); state.HasUsers {
		t.Fatal("obsolete WS updated the node mailbox")
	}
	o.onWSEventFrom(current, event)
	state := mailbox.DrainIfReady()
	if !state.HasUsers || len(state.Users) != 1 || state.Users[0].ID != 1 {
		t.Fatalf("current WS event was not delivered: %+v", state)
	}
}

func TestWebSocketEventUsesNodeKernel(t *testing.T) {
	o := testOrchestrator("")
	mailbox := controlplane.NewNodeMailbox()
	mailbox.MarkReady()
	o.nodes[7] = &nodeHandle{mailbox: mailbox, kernelCfg: config.KernelConfig{Type: "xray"}}
	o.mailboxes[7] = mailbox
	o.onWSEvent(panel.WSEvent{
		Type:   panel.WSEventSyncConfig,
		NodeID: 7,
		Config: &panel.NodeConfig{
			Protocol: "shadowsocks", ServerPort: 8388,
			CustomOutbounds: []panel.OutboundConfig{{
				Tag: "hy2", Protocol: "hysteria2",
				Settings: map[string]any{"server": "2.2.2.2", "server_port": 8443},
			}},
		},
	})
	state := mailbox.DrainIfReady()
	if !state.HasConfig || state.Config != nil || state.ConfigAttempt == nil || state.ConfigAttempt.ErrorCode != "invalid_config" {
		t.Fatalf("unsupported config must be rejected while preserving a safe failed receipt: %+v", state)
	}
	// The same config is valid for sing-box; this ensures the test checks the
	// selected per-node kernel rather than a generally invalid payload.
	_, err := controlplane.TranslateWSEvent(panel.WSEvent{
		Type: panel.WSEventSyncConfig,
		Config: &panel.NodeConfig{
			Protocol: "shadowsocks", ServerPort: 8388,
			CustomOutbounds: []panel.OutboundConfig{{
				Tag: "hy2", Protocol: "hysteria2",
				Settings: map[string]any{"server": "2.2.2.2", "server_port": 8443},
			}},
		},
	}, o.cfg.Kernel)
	if err != nil {
		t.Fatalf("sing-box should accept comparison payload: %v", err)
	}
}
