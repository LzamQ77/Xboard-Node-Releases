package controlplane

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/diagnostics"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/panel"
)

func TestMachineNormalizationFailureIsCarriedToMainLoopWithoutMutatingReceipt(t *testing.T) {
	revision := strings.Repeat("a", 64)
	raw := `{"protocol":"shadowsocks","config_revision":"` + revision + `","server_port":8388,"custom_outbounds":[{"tag":"hy2","protocol":"hysteria2","settings":{"server":"example.invalid","server_port":8443}}]}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(raw)) }))
	defer server.Close()
	cp := NewMachinePanelControlPlane(panel.NewClient(config.PanelConfig{URL: server.URL, MachineID: 1, NodeID: 7}), config.KernelConfig{Type: "xray"}, nil, nil)
	recorder := diagnostics.NewReceipt(7)
	cp.SetConfigReceipt(recorder)
	value, err := cp.Poll(context.Background())
	if err == nil || value.Config != nil || value.ConfigAttempt == nil || value.ConfigAttempt.ErrorCode != "invalid_config" || value.ConfigAttempt.Revision != revision {
		t.Fatalf("failed normalization disappeared: %+v %v", value, err)
	}
	if got := recorder.Snapshot(false, 0); got.State != "unknown" {
		t.Fatalf("async fetch mutated receipt before ordering check: %+v", got)
	}
	event, err := TranslateWSEvent(panel.WSEvent{Type: panel.WSEventSyncConfig, NodeID: 7, Config: &panel.NodeConfig{Protocol: "shadowsocks", ConfigRevision: revision, CustomOutbounds: []panel.OutboundConfig{{Tag: "hy2", Protocol: "hysteria2"}}}}, config.KernelConfig{Type: "xray"})
	if err == nil || event.Config != nil || event.ConfigAttempt == nil || event.ConfigAttempt.ErrorCode != "invalid_config" {
		t.Fatalf("WS normalization failure disappeared: %+v %v", event, err)
	}
}
func TestMailboxLatestRejectedConfigIsNotReplacedByInitialRESTBaseline(t *testing.T) {
	m := NewNodeMailbox()
	revision := strings.Repeat("a", 64)
	attempt := &ConfigAttempt{Revision: revision, ReceivedAt: 123, ErrorCode: "invalid_config"}
	m.Apply(Event{Type: EventSyncConfig, ConfigAttempt: attempt})
	attempt.Revision = "mutated"
	m.SeedBaseline(nil, &model.NodeSpec{Protocol: "vless"})
	m.MarkReady()
	got := m.DrainIfReady()
	if !got.HasConfig || got.Config != nil || got.ConfigAttempt == nil || got.ConfigAttempt.Revision != revision || got.ConfigAttempt.ErrorCode != "invalid_config" {
		t.Fatalf("rejected latest config replaced by older REST: %+v", got)
	}
	m.Apply(Event{Type: EventSyncConfig, Config: &model.NodeSpec{Protocol: "vless", ConfigRevision: revision, ConfigReceivedAt: 456}, ConfigAttempt: &ConfigAttempt{Revision: revision, ReceivedAt: 456}})
	got = m.DrainIfReady()
	if got.Config == nil || got.Config.ConfigRevision != revision || got.Config.ConfigReceivedAt != 456 || got.ConfigAttempt.ErrorCode != "" {
		t.Fatalf("recovery metadata lost in mailbox: %+v", got)
	}
}
func TestRevisionMetadataIsExcludedFromRuntimeSerialization(t *testing.T) {
	cfg, err := model.NodeSpecFromPanelValidated(&panel.NodeConfig{Protocol: "vless", ConfigRevision: strings.Repeat("a", 64), ConfigReceivedAt: 123}, config.KernelConfig{Type: "singbox"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConfigRevision != strings.Repeat("a", 64) || cfg.ConfigReceivedAt != 123 {
		t.Fatalf("revision metadata lost: %+v", cfg)
	}
	encoded, _ := json.Marshal(cfg)
	if strings.Contains(string(encoded), "revision") || strings.Contains(string(encoded), "received_at") {
		t.Fatalf("metadata included in runtime hash serialization: %s", encoded)
	}
	cfg = model.NodeSpecFromPanel(&panel.NodeConfig{Protocol: "vless", ConfigRevision: "secret-not-an-opaque-revision"})
	if cfg.ConfigRevision != "" {
		t.Fatal("unbounded revision accepted")
	}
}
