package panel

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/probe"
)

func wireProbeConfig() probe.Config {
	latency := 1000.
	return probe.Config{Enabled: true, Revision: strings.Repeat("a", 64), IntervalSeconds: 60, ProcessNames: []string{}, Tasks: []probe.Task{}, AlertAfterFailures: 3, RecoveryAfterSuccesses: 1, LatencyThresholdMS: &latency, LossThresholdPct: 50}
}
func TestProbeAPIUsesMachineIdentityAndExactContract(t *testing.T) {
	var configCalls, reportCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]json.RawMessage
		if json.NewDecoder(r.Body).Decode(&payload) != nil {
			t.Error("invalid JSON")
		}
		if string(payload["machine_id"]) != "42" || string(payload["token"]) != `"test-token"` || payload["node_id"] != nil || r.URL.RawQuery != "" {
			t.Error("incorrect machine authentication")
		}
		switch r.URL.Path {
		case "/api/v2/server/machine/probe/config":
			configCalls.Add(1)
			json.NewEncoder(w).Encode(map[string]any{"data": wireProbeConfig()})
		case "/api/v2/server/machine/probe/report":
			reportCalls.Add(1)
			if string(payload["schema_version"]) != "1" || string(payload["config_revision"]) != `"`+strings.Repeat("a", 64)+`"` {
				t.Error("report shape changed")
			}
			w.Write([]byte(`{"data":true}`))
		default:
			t.Error("unexpected endpoint")
		}
	}))
	defer server.Close()
	client := NewClient(config.PanelConfig{URL: server.URL, MachineID: 42, Token: "test-token"})
	cfg, err := client.FetchProbeConfig(context.Background())
	if err != nil || cfg.Revision != wireProbeConfig().Revision {
		t.Fatalf("config: %v", err)
	}
	if err := client.ReportProbe(context.Background(), probe.Report{SchemaVersion: 1, ConfigRevision: cfg.Revision, Results: []probe.Result{}}); err != nil {
		t.Fatal(err)
	}
	if configCalls.Load() != 1 || reportCalls.Load() != 1 {
		t.Fatal("missing API call")
	}
}
func TestProbeMissingEndpointCancellationAndSafeErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/machine/probe/config":
			http.Error(w, "secret body token", 404)
		default:
			io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
		}
	}))
	defer server.Close()
	client := NewClient(config.PanelConfig{URL: server.URL, MachineID: 42, Token: "secret-token"})
	if _, err := client.FetchProbeConfig(context.Background()); !errors.Is(err, ErrProbeUnsupported) {
		t.Fatalf("404 not unsupported: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := client.ReportProbe(ctx, probe.Report{})
	if err == nil || strings.Contains(err.Error(), "secret") || time.Since(start) > time.Second {
		t.Fatalf("unsafe or uncancelled API error: %v", err)
	}
}
func TestProbeAuthenticatedRequestsDoNotFollowRedirects(t *testing.T) {
	var received atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { received.Add(1) }))
	defer destination.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	client := NewClient(config.PanelConfig{URL: server.URL, MachineID: 1, Token: "secret"})
	_, err := client.FetchProbeConfig(context.Background())
	if err == nil || received.Load() != 0 {
		t.Fatal("authenticated probe POST followed redirect")
	}
}
