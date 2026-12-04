package singbox

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/service"
)

func availableTCPPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return port
}

func testRunningSingBox(t *testing.T) (*SingBox, *model.NodeSpec, []model.UserSpec) {
	t.Helper()
	s := New(config.KernelConfig{Type: "sing-box", LogLevel: "error"})
	nc := &model.NodeSpec{Protocol: "socks", ListenIP: "127.0.0.1", ServerPort: availableTCPPort(t)}
	users := []model.UserSpec{{ID: 1, UUID: "test-user"}}
	if err := s.Start(nc, users, kernel.TLSCert{}); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	t.Cleanup(s.Stop)
	return s, nc, users
}

func TestStaticConfigHashDetectsOutboundButNotRouteRules(t *testing.T) {
	nc := &model.NodeSpec{Protocol: "socks", ListenIP: "127.0.0.1", ServerPort: 1080}
	base, err := staticConfigHash(buildConfig(config.KernelConfig{}, nc, testUsers, kernel.TLSCert{}))
	if err != nil {
		t.Fatal(err)
	}
	withRules := *nc
	withRules.CustomRoutes = []map[string]any{{"domain": []string{"example.com"}, "outbound": "block"}}
	rulesHash, err := staticConfigHash(buildConfig(config.KernelConfig{}, &withRules, testUsers, kernel.TLSCert{}))
	if err != nil {
		t.Fatal(err)
	}
	if rulesHash != base {
		t.Fatal("routing rules should remain hot-swappable")
	}
	withOutbound := *nc
	withOutbound.CustomOutbounds = []model.OutboundConfig{{Tag: "extra", Protocol: "direct"}}
	outboundHash, err := staticConfigHash(buildConfig(config.KernelConfig{}, &withOutbound, testUsers, kernel.TLSCert{}))
	if err != nil {
		t.Fatal(err)
	}
	if outboundHash == base {
		t.Fatal("outbound change must require a full restart")
	}
}

func TestReloadProtocolSwitchRemovesOldInbound(t *testing.T) {
	s, nc, users := testRunningSingBox(t)
	oldBox := s.box
	updated := *nc
	updated.Protocol = "http"
	if err := s.Reload(&updated, users, kernel.TLSCert{}); err != nil {
		t.Fatalf("Reload() error = %v", err)
	}
	if s.box != oldBox {
		t.Fatal("protocol switch should update inbounds without restarting the box")
	}
	im := service.FromContext[adapter.InboundManager](s.ctx)
	if _, exists := im.Get("socks-in"); exists {
		t.Fatal("old socks inbound still registered")
	}
	if _, exists := im.Get("http-in"); !exists {
		t.Fatal("new http inbound missing")
	}
}

func TestReloadOutboundChangeRestartsBox(t *testing.T) {
	s, nc, users := testRunningSingBox(t)
	oldBox := s.box
	updated := *nc
	updated.CustomOutbounds = []model.OutboundConfig{{Tag: "extra", Protocol: "direct"}}
	if err := s.Reload(&updated, users, kernel.TLSCert{}); err != nil {
		t.Fatalf("Reload() error = %v", err)
	}
	if s.box == oldBox {
		t.Fatal("outbound change was not applied through a full restart")
	}
	om := service.FromContext[adapter.OutboundManager](s.ctx)
	if _, exists := om.Outbound("extra"); !exists {
		t.Fatal("new outbound was not installed")
	}
}

func TestReloadRoutingFailureDoesNotCommitState(t *testing.T) {
	s, nc, users := testRunningSingBox(t)
	updated := *nc
	updated.CustomRoutes = []map[string]any{{"rule_set": []string{"missing-rule-set"}, "outbound": "block"}}
	if err := s.Reload(&updated, users, kernel.TLSCert{}); err == nil {
		t.Fatal("Reload() accepted a route with a missing rule set")
	}
	if s.nodeConfig != nc {
		t.Fatal("failed route reload committed the new node config")
	}
}

func TestReloadInboundBindFailureRestoresPreviousListener(t *testing.T) {
	s, nc, users := testRunningSingBox(t)
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	updated := *nc
	updated.ServerPort = occupied.Addr().(*net.TCPAddr).Port
	if err := s.Reload(&updated, users, kernel.TLSCert{}); err == nil {
		t.Fatal("Reload() succeeded despite an occupied target port")
	}
	if s.nodeConfig != nc {
		t.Fatal("failed reload committed the new node config")
	}
	oldAddress := net.JoinHostPort(nc.ListenIP, strconv.Itoa(nc.ServerPort))
	conn, err := net.DialTimeout("tcp", oldAddress, time.Second)
	if err != nil {
		t.Fatalf("previous listener was not restored: %v", err)
	}
	conn.Close()
}

func TestStartWhileRunningReusesListenPort(t *testing.T) {
	s, nc, users := testRunningSingBox(t)
	if err := s.Start(nc, users, kernel.TLSCert{}); err != nil {
		t.Fatalf("second Start() on same port error = %v", err)
	}
}

func TestFullRestartPreservesDrainingAndFinalTraffic(t *testing.T) {
	s, nc, users := testRunningSingBox(t)
	oldTracker := s.connTracker
	oldStats := oldTracker.users[1]
	oldStats.upload.Add(100)
	oldStats.download.Add(200)
	oldStats.addConn("1.1.1.1") // Keep the old box draining during the first snapshot.

	if err := s.Start(nc, users, kernel.TLSCert{}); err != nil {
		t.Fatalf("restart error = %v", err)
	}
	newStats := s.connTracker.users[1]
	oldStats.upload.Add(20)
	oldStats.download.Add(30)
	newStats.upload.Add(5)
	newStats.download.Add(7)
	traffic, aliveIPs, count, err := s.GetUserTraffic(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := traffic[1]; got != [2]int64{125, 237} {
		t.Fatalf("traffic while draining = %v, want [125 237]", got)
	}
	if !aliveIPs[1]["1.1.1.1"] || count != 1 {
		t.Fatalf("draining connection missing: aliveIPs=%v count=%d", aliveIPs, count)
	}

	oldStats.removeConn("1.1.1.1")
	deadline := time.Now().Add(2 * time.Second)
	for {
		s.mu.RLock()
		retired := len(s.retiredTrackers)
		s.mu.RUnlock()
		if retired == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("old tracker did not retire after connections drained")
		}
		time.Sleep(10 * time.Millisecond)
	}
	traffic, _, _, err = s.GetUserTraffic(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := traffic[1]; got != [2]int64{125, 237} {
		t.Fatalf("traffic dropped after retirement = %v, want [125 237]", got)
	}
}

func TestStopWaitsForRetiredBoxAndFoldsFinalTraffic(t *testing.T) {
	s, nc, users := testRunningSingBox(t)
	oldTracker := s.connTracker
	oldStats := oldTracker.users[1]
	oldStats.addConn("1.1.1.1")
	oldStats.upload.Add(100)
	oldStats.download.Add(200)
	if err := s.Start(nc, users, kernel.TLSCert{}); err != nil {
		t.Fatalf("restart error = %v", err)
	}
	s.connTracker.users[1].upload.Add(5)
	s.connTracker.users[1].download.Add(7)

	stopped := make(chan struct{})
	go func() {
		s.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("Stop returned while retired box still had an active connection")
	case <-time.After(50 * time.Millisecond):
	}
	oldStats.upload.Add(20)
	oldStats.download.Add(30)
	oldStats.removeConn("1.1.1.1")
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not wait for retired box to finish")
	}

	s.mu.RLock()
	retired := len(s.retiredTrackers)
	base := s.trafficBase[1]
	s.mu.RUnlock()
	if retired != 0 {
		t.Fatalf("Stop left %d retired trackers", retired)
	}
	if base != [2]int64{125, 237} {
		t.Fatalf("final traffic base = %v, want [125 237]", base)
	}
	traffic, _, _, err := s.GetUserTraffic(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := traffic[1]; got != base {
		t.Fatalf("traffic after Stop = %v, want %v", got, base)
	}
}

func TestFailedRestartRollbackPreservesTraffic(t *testing.T) {
	s, nc, users := testRunningSingBox(t)
	s.connTracker.users[1].upload.Add(50)
	s.connTracker.users[1].download.Add(80)
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	updated := *nc
	updated.ServerPort = occupied.Addr().(*net.TCPAddr).Port
	if err := s.Start(&updated, users, kernel.TLSCert{}); err == nil {
		t.Fatal("Start() succeeded despite an occupied target port")
	}
	if !s.IsRunning() || s.nodeConfig != nc {
		t.Fatal("previous instance was not restored")
	}
	traffic, _, _, err := s.GetUserTraffic(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := traffic[1]; got != [2]int64{50, 80} {
		t.Fatalf("traffic after rollback = %v, want [50 80]", got)
	}
}
