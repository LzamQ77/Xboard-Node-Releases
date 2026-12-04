package panel

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/diagnostics"
)

func TestMachineHTTPDiagnosticsShareNodeControlRequestsAndExcludeOptionalProbe(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/probe/") {
			http.NotFound(w, r)
			return
		}
		if r.URL.Path == "/api/v2/server/config" {
			w.Write([]byte(`{"protocol":"vless","server_port":12345}`))
			return
		}
		if r.URL.Path == "/api/v2/server/user" {
			w.Write([]byte(`{"users":[]}`))
			return
		}
		w.WriteHeader(200)
	}))
	defer server.Close()
	c := NewClient(config.PanelConfig{URL: server.URL, MachineID: 1, Token: "private-token"})
	n1, n2 := c.ForNode(1), c.ForNode(2)
	if c.RESTControlUsed() {
		t.Fatal("REST fallback claimed before serving control")
	}
	if _, err := n1.GetConfig(); err != nil {
		t.Fatal(err)
	}
	if _, err := n2.GetUsers(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.FetchProbeConfig(context.Background()); !errors.Is(err, ErrProbeUnsupported) {
		t.Fatalf("old probe endpoint: %v", err)
	}
	if err := c.ReportMachineStatus(0, [2]uint64{}, [2]uint64{}, [2]uint64{}, 0, 0, nil, nil); err != nil {
		t.Fatal(err)
	}
	for _, client := range []*Client{c, n1, n2} {
		got := client.HTTPDiagnostics()
		if got.Successes != 3 || got.Failures != 0 || !client.RESTControlUsed() {
			t.Fatalf("shared control counter must count each request once, probe excluded: %+v", got)
		}
	}
	if n1.apiSuccess.Load() != 1 || n2.apiSuccess.Load() != 1 {
		t.Fatal("legacy per-node metrics were merged")
	}
}
func TestMalformedConfigReportsSafeFailedAttemptWithoutDoubleCounting(t *testing.T) {
	revision := strings.Repeat("a", 64)
	server, c := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"bad"`)
		w.Write([]byte(`{"server_port":12345,"config_revision":"` + revision + `","private":"secret-material"}`))
	})
	defer server.Close()
	value, err := c.GetConfig()
	var failure *ConfigResponseError
	if value != nil || !errors.As(err, &failure) || failure.Revision != revision {
		t.Fatalf("invalid config attempt: value=%+v err=%v", value, err)
	}
	got := c.HTTPDiagnostics()
	if got.Failures != 1 || got.Successes != 0 || *got.LastErrorCode != "invalid_response" || *got.LastStatus != 200 {
		t.Fatalf("body validation counted twice or as success: %+v", got)
	}
	c.CommitConfigETag()
	if c.configETag != "" {
		t.Fatal("invalid response committed ETag")
	}
	encoded, _ := json.Marshal(got)
	if strings.Contains(string(encoded), "secret-material") {
		t.Fatalf("secret in diagnostics: %s", encoded)
	}
}
func TestControlHTTPAuthenticationAndMalformedRosterRemainDistinct(t *testing.T) {
	for _, tc := range []struct {
		status     int
		body, code string
	}{{401, "private auth rejection", "authentication_failed"}, {200, `{"nodes":null}`, "invalid_response"}} {
		t.Run(tc.code, func(t *testing.T) {
			server, c := newTestServer(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(tc.status); w.Write([]byte(tc.body)) })
			defer server.Close()
			if _, err := c.GetMachineNodes(); err == nil {
				t.Fatal("invalid roster accepted")
			}
			got := c.HTTPDiagnostics()
			if got.Failures != 1 || got.Successes != 0 || *got.LastErrorCode != tc.code {
				t.Fatalf("wrong diagnosis: %+v", got)
			}
		})
	}
}
func TestMachineOnlyCanonicalDiagnosticEnvelopeDoesNotDuplicateLegacyMetrics(t *testing.T) {
	reports := make(chan map[string]json.RawMessage, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p map[string]json.RawMessage
		_ = json.NewDecoder(r.Body).Decode(&p)
		reports <- p
	}))
	defer server.Close()
	c := NewClient(config.PanelConfig{URL: server.URL, MachineID: 1, Token: "secret"})
	env := diagnostics.NewMachine().Sample(diagnostics.Control{HTTP: diagnostics.HTTP{Scope: "control_api"}}, nil)
	if err := c.ReportMachineStatus(0, [2]uint64{}, [2]uint64{}, [2]uint64{}, 0, 0, nil, nil, env); err != nil {
		t.Fatal(err)
	}
	p := <-reports
	if _, ok := p["control_diagnostics"]; !ok {
		t.Fatal("machine envelope missing")
	}
	if _, ok := p["metrics"]; ok {
		t.Fatal("duplicated into legacy metrics")
	}
	legacy := NewClient(config.PanelConfig{URL: server.URL, NodeID: 7, Token: "secret"})
	if err := legacy.ReportMachineStatus(0, [2]uint64{}, [2]uint64{}, [2]uint64{}, 0, 0, nil, nil, env); err != nil {
		t.Fatal(err)
	}
	if _, ok := (<-reports)["control_diagnostics"]; ok {
		t.Fatal("non-machine client sent unsupported diagnostics")
	}
}

func TestDiagnosticBodyClosingTwiceRecordsOneRequest(t *testing.T) {
	recorder := &diagnostics.HTTPRecorder{}
	body := &diagnosticBody{ReadCloser: http.NoBody, recorder: recorder, status: 200}
	_ = body.Close()
	_ = body.Close()
	if got := recorder.Snapshot(); got.Successes != 1 || got.Failures != 0 {
		t.Fatalf("duplicate close counted twice: %+v", got)
	}
}
