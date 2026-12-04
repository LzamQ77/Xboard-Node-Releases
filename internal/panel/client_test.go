package panel

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
)

func newTestServer(handler http.HandlerFunc) (*httptest.Server, *Client) {
	ts := httptest.NewServer(handler)
	client := NewClient(config.PanelConfig{
		URL:    ts.URL,
		Token:  "test-token",
		NodeID: 1,
	})
	return ts, client
}

func TestGetConfig_Success(t *testing.T) {
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/server/UniProxy/config" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		if r.URL.Query().Get("token") != "test-token" {
			t.Errorf("missing token in query")
		}
		if r.URL.Query().Get("node_id") != "1" {
			t.Errorf("missing node_id in query")
		}
		w.Header().Set("ETag", `"etag-1"`)
		json.NewEncoder(w).Encode(NodeConfig{
			Protocol:   "shadowsocks",
			ServerPort: 111,
			Cipher:     "aes-128-gcm",
		})
	})
	defer ts.Close()

	cfg, err := client.GetConfig()
	if err != nil {
		t.Fatalf("GetConfig: %v", err)
	}
	if cfg == nil {
		t.Fatal("expected non-nil config")
	}
	if cfg.Protocol != "shadowsocks" {
		t.Errorf("protocol: got %q", cfg.Protocol)
	}
	if cfg.ServerPort != 111 {
		t.Errorf("server_port: got %d", cfg.ServerPort)
	}
}

func TestGetConfig_NotModified(t *testing.T) {
	callCount := 0
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		if callCount == 1 {
			w.Header().Set("ETag", `"etag-1"`)
			json.NewEncoder(w).Encode(NodeConfig{Protocol: "shadowsocks"})
			return
		}
		if r.Header.Get("If-None-Match") != `"etag-1"` {
			t.Errorf("expected If-None-Match header, got %q", r.Header.Get("If-None-Match"))
		}
		w.WriteHeader(http.StatusNotModified)
	})
	defer ts.Close()

	// First call — get config
	cfg, err := client.GetConfig()
	if err != nil || cfg == nil {
		t.Fatalf("first GetConfig: err=%v cfg=%v", err, cfg)
	}
	client.CommitConfigETag()

	// Second call — should be 304
	cfg, err = client.GetConfig()
	if err != nil {
		t.Fatalf("second GetConfig: %v", err)
	}
	if cfg != nil {
		t.Error("expected nil config for 304")
	}
	// A spurious commit after 304 must not discard the accepted ETag.
	client.CommitConfigETag()
	cfg, err = client.GetConfig()
	if err != nil || cfg != nil {
		t.Fatalf("third GetConfig after 304: cfg=%v err=%v", cfg, err)
	}
}

func TestGetConfigETagIsCommittedOnlyAfterAcceptance(t *testing.T) {
	var sent []string
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		sent = append(sent, r.Header.Get("If-None-Match"))
		if r.Header.Get("If-None-Match") == `"config-v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"config-v1"`)
		json.NewEncoder(w).Encode(NodeConfig{Protocol: "shadowsocks"})
	})
	defer ts.Close()

	for i := 0; i < 2; i++ {
		cfg, err := client.GetConfig()
		if err != nil || cfg == nil {
			t.Fatalf("uncommitted fetch %d: cfg=%v err=%v", i, cfg, err)
		}
	}
	client.CommitConfigETag()
	cfg, err := client.GetConfig()
	if err != nil || cfg != nil {
		t.Fatalf("committed fetch: cfg=%v err=%v", cfg, err)
	}
	if len(sent) != 3 || sent[0] != "" || sent[1] != "" || sent[2] != `"config-v1"` {
		t.Fatalf("If-None-Match values = %q", sent)
	}
}

func TestGetConfigCommitClearsETagWhenResponseHasNone(t *testing.T) {
	var sent []string
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		sent = append(sent, r.Header.Get("If-None-Match"))
		if len(sent) == 1 {
			w.Header().Set("ETag", `"config-v1"`)
		}
		json.NewEncoder(w).Encode(NodeConfig{Protocol: "shadowsocks"})
	})
	defer ts.Close()

	for i := 0; i < 3; i++ {
		if _, err := client.GetConfig(); err != nil {
			t.Fatal(err)
		}
		client.CommitConfigETag()
	}
	if len(sent) != 3 || sent[0] != "" || sent[1] != `"config-v1"` || sent[2] != "" {
		t.Fatalf("If-None-Match values = %q", sent)
	}
}

func TestGetMachineNodesRejectsMissingArray(t *testing.T) {
	for _, tc := range []struct {
		body    string
		wantErr bool
	}{
		{`null`, true},
		{`{}`, true},
		{`{"nodes":null}`, true},
		{`{"nodes":{}}`, true},
		{`{"nodes":[]}`, false},
	} {
		t.Run(tc.body, func(t *testing.T) {
			ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
				w.Write([]byte(tc.body))
			})
			defer ts.Close()
			resp, err := client.GetMachineNodes()
			if (err != nil) != tc.wantErr {
				t.Fatalf("GetMachineNodes() = %#v, %v; wantErr=%v", resp, err, tc.wantErr)
			}
			if !tc.wantErr && (resp == nil || resp.Nodes == nil || len(resp.Nodes) != 0) {
				t.Fatalf("empty array should be accepted: %#v", resp)
			}
		})
	}
}

func TestReportMachineStatusFleetPayloadAndLegacyOmission(t *testing.T) {
	reports := make(chan map[string]json.RawMessage, 3)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v2/server/machine/status" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		var payload map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Errorf("decode report: %v", err)
		}
		reports <- payload
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()
	client := NewClient(config.PanelConfig{URL: ts.URL, Token: "machine-secret", MachineID: 12})

	agent := &MachineAgent{Version: "v2", BuildTime: "2026-10-28", InstanceID: "panel-machine-12"}
	nodes := []MachineNodeStatus{{ID: 7, State: "failed", Kernel: "xray", LastError: "kernel startup failed"}}
	if err := client.ReportMachineStatus(23.5, [2]uint64{100, 40}, [2]uint64{20, 5}, [2]uint64{200, 80}, -1, -1, agent, nodes); err != nil {
		t.Fatal(err)
	}
	first := <-reports
	if string(first["machine_id"]) != "12" || string(first["token"]) != `"machine-secret"` {
		t.Fatalf("machine authentication missing: %v", first)
	}
	if _, ok := first["net"]; ok {
		t.Fatal("unavailable first network sample was reported")
	}
	if string(first["agent"]) != `{"version":"v2","build_time":"2026-10-28","instance_id":"panel-machine-12"}` {
		t.Fatalf("agent metadata mismatch: %s", first["agent"])
	}
	if string(first["nodes"]) != `[{"id":7,"state":"failed","kernel":"xray","last_error":"kernel startup failed"}]` {
		t.Fatalf("node states mismatch: %s", first["nodes"])
	}
	if _, ok := first["mem"]; !ok {
		t.Fatal("existing machine resource fields missing")
	}

	if err := client.ReportMachineStatus(0, [2]uint64{}, [2]uint64{}, [2]uint64{}, 0, 0, agent, []MachineNodeStatus{}); err != nil {
		t.Fatal(err)
	}
	if got := string((<-reports)["nodes"]); got != "[]" {
		t.Fatalf("known empty node set must be explicit [], got %s", got)
	}

	if err := client.ReportMachineStatus(0, [2]uint64{}, [2]uint64{}, [2]uint64{}, 0, 0, nil, nil); err != nil {
		t.Fatal(err)
	}
	legacy := <-reports
	if _, ok := legacy["agent"]; ok {
		t.Fatal("legacy report unexpectedly included agent")
	}
	if _, ok := legacy["nodes"]; ok {
		t.Fatal("legacy report unexpectedly included nodes")
	}
}

func TestRequestErrorDoesNotExposeToken(t *testing.T) {
	ts, client := newTestServer(func(http.ResponseWriter, *http.Request) {})
	ts.Close()
	client.token = "secret+token"
	_, err := client.GetConfig()
	if err == nil {
		t.Fatal("expected connection error")
	}
	if strings.Contains(err.Error(), client.token) || strings.Contains(err.Error(), "secret%2Btoken") {
		t.Fatalf("request error contains token: %v", err)
	}
}

func TestInvalidRequestURLDoesNotExposeToken(t *testing.T) {
	client := NewClient(config.PanelConfig{URL: "http://%", Token: "secret+token", NodeID: 1})
	_, err := client.GetConfig()
	if err == nil {
		t.Fatal("expected invalid URL error")
	}
	if strings.Contains(err.Error(), client.token) || strings.Contains(err.Error(), "secret%2Btoken") {
		t.Fatalf("request construction error contains token: %v", err)
	}
}

func TestGetConfig_ServerError(t *testing.T) {
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("internal error"))
	})
	defer ts.Close()

	_, err := client.GetConfig()
	if err == nil {
		t.Fatal("expected error for 500 response")
	}
}

func TestGetUsers_Success(t *testing.T) {
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/server/UniProxy/user" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		w.Header().Set("ETag", `"users-etag-1"`)
		json.NewEncoder(w).Encode(UsersResponse{
			Users: []User{
				{ID: 1, UUID: "uuid-1", SpeedLimit: 3, DeviceLimit: 2},
				{ID: 2, UUID: "uuid-2", SpeedLimit: 0, DeviceLimit: 0},
			},
		})
	})
	defer ts.Close()

	users, err := client.GetUsers()
	if err != nil {
		t.Fatalf("GetUsers: %v", err)
	}
	if len(users) != 2 {
		t.Fatalf("users count: got %d", len(users))
	}
	if users[0].UUID != "uuid-1" {
		t.Errorf("user[0].uuid: got %q", users[0].UUID)
	}
}

func TestGetUsersRequiresUsersArray(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    string
		wantErr bool
	}{
		{"top-level null", `null`, true},
		{"missing users", `{}`, true},
		{"users null", `{"users":null}`, true},
		{"users object", `{"users":{}}`, true},
		{"users string", `{"users":"invalid"}`, true},
		{"malformed JSON", `{"users":[}`, true},
		{"empty users array", `{"users":[]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("ETag", `"users-v2"`)
				w.Write([]byte(tc.body))
			})
			defer ts.Close()

			users, err := client.GetUsers()
			if (err != nil) != tc.wantErr {
				t.Fatalf("GetUsers() = %v, %v; wantErr=%v", users, err, tc.wantErr)
			}
			if !tc.wantErr && (users == nil || len(users) != 0) {
				t.Fatalf("empty users array must be delivered as non-nil empty slice: %v", users)
			}
			if tc.wantErr {
				client.CommitUsersETag()
				if client.userETag != "" {
					t.Fatalf("invalid response committed ETag %q", client.userETag)
				}
			}
		})
	}
}

func TestGetUsers_NotModified(t *testing.T) {
	callCount := 0
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		if callCount == 1 {
			w.Header().Set("ETag", `"u-etag"`)
			json.NewEncoder(w).Encode(UsersResponse{Users: []User{{ID: 1, UUID: "u1"}}})
			return
		}
		w.WriteHeader(http.StatusNotModified)
	})
	defer ts.Close()

	users, _ := client.GetUsers()
	if len(users) != 1 {
		t.Fatalf("first call: got %d users", len(users))
	}
	client.CommitUsersETag()
	users, err := client.GetUsers()
	if err != nil {
		t.Fatalf("second GetUsers: %v", err)
	}
	if users != nil {
		t.Error("expected nil for 304")
	}
	client.CommitUsersETag()
	users, err = client.GetUsers()
	if err != nil || users != nil {
		t.Fatalf("third GetUsers after 304: users=%v err=%v", users, err)
	}
}

func TestGetUsersETagRequiresSuccessfulApplication(t *testing.T) {
	var sent []string
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		sent = append(sent, r.Header.Get("If-None-Match"))
		if r.Header.Get("If-None-Match") == `"users-v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"users-v1"`)
		json.NewEncoder(w).Encode(UsersResponse{Users: []User{{ID: 7, UUID: "user-7"}}})
	})
	defer ts.Close()

	for i := 0; i < 2; i++ {
		users, err := client.GetUsers()
		if err != nil || len(users) != 1 {
			t.Fatalf("uncommitted fetch %d: users=%v err=%v", i, users, err)
		}
		// The service would not commit if applying this snapshot failed.
	}
	client.CommitUsersETag()
	users, err := client.GetUsers()
	if err != nil || users != nil {
		t.Fatalf("committed fetch: users=%v err=%v", users, err)
	}
	client.CommitUsersETag() // 304 must not clear the accepted ETag.
	users, err = client.GetUsers()
	if err != nil || users != nil {
		t.Fatalf("fetch after 304 commit: users=%v err=%v", users, err)
	}
	if len(sent) != 4 || sent[0] != "" || sent[1] != "" || sent[2] != `"users-v1"` || sent[3] != `"users-v1"` {
		t.Fatalf("If-None-Match values = %q", sent)
	}
}

func TestGetUsersCommitClearsETagWhenResponseHasNone(t *testing.T) {
	var sent []string
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		sent = append(sent, r.Header.Get("If-None-Match"))
		if len(sent) == 1 {
			w.Header().Set("ETag", `"users-v1"`)
		}
		json.NewEncoder(w).Encode(UsersResponse{Users: []User{}})
	})
	defer ts.Close()

	for i := 0; i < 3; i++ {
		if _, err := client.GetUsers(); err != nil {
			t.Fatal(err)
		}
		client.CommitUsersETag()
	}
	if len(sent) != 3 || sent[0] != "" || sent[1] != `"users-v1"` || sent[2] != "" {
		t.Fatalf("If-None-Match values = %q", sent)
	}
}

func TestPushTraffic_Success(t *testing.T) {
	var received map[string]interface{}
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			t.Errorf("expected POST, got %s", r.Method)
		}
		if r.URL.Path != "/api/v1/server/UniProxy/push" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		json.NewDecoder(r.Body).Decode(&received)
		w.WriteHeader(http.StatusOK)
	})
	defer ts.Close()

	data := map[int][2]int64{
		1: {1024, 2048},
		2: {512, 256},
	}
	if err := client.PushTraffic(data); err != nil {
		t.Fatalf("PushTraffic: %v", err)
	}
	if received == nil {
		t.Fatal("server received nil payload")
	}
	// Verify token was injected
	if received["token"] != "test-token" {
		t.Errorf("token: got %v", received["token"])
	}
}

func TestPushTraffic_Empty(t *testing.T) {
	called := false
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	})
	defer ts.Close()

	if err := client.PushTraffic(nil); err != nil {
		t.Fatalf("PushTraffic nil: %v", err)
	}
	if called {
		t.Error("should not call server for empty traffic")
	}
}

func TestPushAlive_Success(t *testing.T) {
	var received map[string]interface{}
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/server/UniProxy/alive" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		json.NewDecoder(r.Body).Decode(&received)
		w.WriteHeader(http.StatusOK)
	})
	defer ts.Close()

	data := map[int][]string{
		1: {"1.2.3.4", "5.6.7.8"},
	}
	if err := client.PushAlive(data); err != nil {
		t.Fatalf("PushAlive: %v", err)
	}
	if received == nil {
		t.Fatal("server received nil")
	}
}

func TestReportSendsEmptyIPListToClearOfflineUser(t *testing.T) {
	var received map[string]json.RawMessage
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/server/report" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			t.Errorf("decode report: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	})
	defer ts.Close()
	if err := client.Report(nil, map[int][]string{1: {}}, nil, 0, [2]uint64{}, [2]uint64{}, [2]uint64{}, nil); err != nil {
		t.Fatalf("Report: %v", err)
	}
	var alive map[string][]string
	if err := json.Unmarshal(received["alive"], &alive); err != nil {
		t.Fatalf("decode alive: %v", err)
	}
	if ips, ok := alive["1"]; !ok || ips == nil || len(ips) != 0 {
		t.Fatalf("offline user tombstone missing: %#v", alive)
	}
}

func TestPushStatus_Success(t *testing.T) {
	var received map[string]interface{}
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/server/UniProxy/status" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		json.NewDecoder(r.Body).Decode(&received)
		w.WriteHeader(http.StatusOK)
	})
	defer ts.Close()

	err := client.PushStatus(50.0, [2]uint64{8192, 4096}, [2]uint64{2048, 1024}, [2]uint64{100000, 50000})
	if err != nil {
		t.Fatalf("PushStatus: %v", err)
	}
	if received["cpu"].(float64) != 50.0 {
		t.Errorf("cpu: got %v", received["cpu"])
	}
}

func TestResetETags(t *testing.T) {
	callCount := 0
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		if callCount <= 2 {
			w.Header().Set("ETag", `"e1"`)
			json.NewEncoder(w).Encode(NodeConfig{Protocol: "ss"})
			return
		}
		// After reset, should NOT send If-None-Match
		if r.Header.Get("If-None-Match") != "" {
			t.Errorf("expected no If-None-Match after reset, got %q", r.Header.Get("If-None-Match"))
		}
		json.NewEncoder(w).Encode(NodeConfig{Protocol: "ss"})
	})
	defer ts.Close()

	client.GetConfig()
	client.ResetETags()
	client.GetConfig()
}

func TestPushTraffic_ServerError(t *testing.T) {
	ts, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte("unavailable"))
	})
	defer ts.Close()

	data := map[int][2]int64{1: {100, 200}}
	err := client.PushTraffic(data)
	if err == nil {
		t.Fatal("expected error for 503")
	}
}

func TestClient_NodeTypeInQuery(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("node_type") != "vmess" {
			t.Errorf("node_type: got %q, want vmess", r.URL.Query().Get("node_type"))
		}
		json.NewEncoder(w).Encode(NodeConfig{Protocol: "vmess"})
	}))
	defer ts.Close()

	client := NewClient(config.PanelConfig{
		URL:      ts.URL,
		Token:    "tok",
		NodeID:   1,
		NodeType: "vmess",
	})
	client.GetConfig()
}

func TestStringOrArrayDecodeHook(t *testing.T) {
	// Test case: []interface{} -> StringOrArray
	input := map[string]interface{}{
		"padding_scheme": []interface{}{"stop=8", "0=30-30", "1=100-400"},
	}

	type TestConfig struct {
		PaddingScheme StringOrArray `json:"padding_scheme"`
	}

	var cfg TestConfig
	if err := decodeWeakRaw(input, &cfg); err != nil {
		t.Fatalf("decodeWeakRaw failed: %v", err)
	}

	want := "stop=8\n0=30-30\n1=100-400"
	if string(cfg.PaddingScheme) != want {
		t.Errorf("got %q, want %q", cfg.PaddingScheme, want)
	}
}

func TestStringOrArrayDecodeHook_String(t *testing.T) {
	// Test case: string -> StringOrArray
	input := map[string]interface{}{
		"padding_scheme": "stop=8\n0=30-30",
	}

	type TestConfig struct {
		PaddingScheme StringOrArray `json:"padding_scheme"`
	}

	var cfg TestConfig
	if err := decodeWeakRaw(input, &cfg); err != nil {
		t.Fatalf("decodeWeakRaw failed: %v", err)
	}

	want := "stop=8\n0=30-30"
	if string(cfg.PaddingScheme) != want {
		t.Errorf("got %q, want %q", cfg.PaddingScheme, want)
	}
}
