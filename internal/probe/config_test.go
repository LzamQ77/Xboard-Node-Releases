package probe

import (
	"encoding/json"
	"strings"
	"testing"
)

func testConfig() Config {
	return Config{Enabled: true, Revision: strings.Repeat("a", 64), IntervalSeconds: 60, ProcessNames: []string{}, Tasks: []Task{}, AlertAfterFailures: 3, RecoveryAfterSuccesses: 1, LatencyThresholdMS: ptr(1000.), LossThresholdPct: 50}
}
func testTask(kind, target string) Task {
	t := Task{ID: "test", Name: "Test", Type: kind, Target: target, Enabled: true, IntervalSeconds: 30, TimeoutMS: 250, PacketCount: 1}
	if kind == "http" {
		t.ExpectedStatus = ptr(200)
	}
	if kind == "tcp" {
		t.Port = ptr(443)
	}
	return t
}
func TestConfigRejectsInvalidTargetsAndBounds(t *testing.T) {
	cases := []struct {
		name string
		task Task
	}{
		{"raw path space", testTask("http", "http://example.com/a b")},
		{"unicode space", testTask("http", "http://example.com/a\u00a0b")},
		{"explicit port zero", testTask("http", "http://example.com:0/")},
		{"userinfo", testTask("http", "http://user:secret@example.com/")},
		{"query", testTask("http", "http://example.com/?token=secret")},
		{"empty query", testTask("http", "http://example.com/?")},
		{"fragment", testTask("http", "http://example.com/#secret")},
		{"empty fragment", testTask("http", "http://example.com/#")},
		{"http scheme", testTask("http", "file:///etc/passwd")},
		{"tcp url", testTask("tcp", "http://example.com")},
		{"tcp port in host", testTask("tcp", "example.com:80")},
		{"cidr", testTask("icmp", "192.0.2.0/24")},
		{"range", testTask("icmp", "192.0.2.1-255")},
		{"ipv6 zone", testTask("icmp", "fe80::1%eth0")},
		{"bad dns label", testTask("tcp", "x..invalid")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.task.Validate() == nil {
				t.Fatal("accepted unsafe target")
			}
		})
	}
	for _, target := range []string{"example.com", "127.0.0.1", "::1", "a-b.example."} {
		if err := testTask("icmp", target).Validate(); err != nil {
			t.Errorf("valid target %s: %v", target, err)
		}
	}
	c := testConfig()
	c.Tasks = []Task{testTask("tcp", "localhost"), testTask("tcp", "localhost")}
	if c.Validate() == nil {
		t.Fatal("accepted duplicate task IDs")
	}
	c = testConfig()
	c.ProcessNames = []string{"valid", "/secret/path"}
	if c.Validate() == nil {
		t.Fatal("accepted executable path")
	}
	c = testConfig()
	c.Tasks = make([]Task, 17)
	if c.Validate() == nil {
		t.Fatal("accepted more than 16 tasks")
	}
}
func TestDecodeConfigRejectsUnknownMissingAndNullFields(t *testing.T) {
	original, _ := json.Marshal(testConfig())
	var fields map[string]any
	json.Unmarshal(original, &fields)
	for _, name := range []string{"enabled", "revision", "interval_seconds", "process_names", "tasks", "alert_after_failures", "recovery_after_successes", "loss_threshold_pct"} {
		t.Run(name, func(t *testing.T) {
			for _, absent := range []bool{true, false} {
				var m map[string]any
				json.Unmarshal(original, &m)
				if absent {
					delete(m, name)
				} else {
					m[name] = nil
				}
				data, _ := json.Marshal(m)
				if _, err := DecodeConfig(data); err == nil {
					t.Fatal("accepted omitted/null required field")
				}
			}
		})
	}
	fields["token"] = "secret"
	data, _ := json.Marshal(fields)
	if _, err := DecodeConfig(data); err == nil {
		t.Fatal("accepted unknown field")
	}
	if _, err := DecodeConfig(append(original, []byte(" {}")...)); err == nil {
		t.Fatal("accepted trailing JSON")
	}
	c, err := DecodeConfig(original)
	if err != nil || c.Validate() != nil {
		t.Fatalf("valid config: %v", err)
	}
}
func TestWireRetainsNullsAndEmptyArrays(t *testing.T) {
	s := emptyHost()
	s.SampleID = strings.Repeat("b", 32)
	report := Report{SchemaVersion: 1, ConfigRevision: strings.Repeat("a", 64), Host: &s, Results: []Result{}}
	encoded, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	var wire map[string]any
	json.Unmarshal(encoded, &wire)
	host := wire["host"].(map[string]any)
	for _, field := range []string{"cpu_percent", "memory", "load", "network"} {
		if v, ok := host[field]; !ok || v != nil {
			t.Errorf("%s must be explicit null", field)
		}
	}
	for _, field := range []string{"cpu_per_core", "disks", "disk_io", "interfaces", "processes", "errors"} {
		if _, ok := host[field].([]any); !ok {
			t.Errorf("%s must be array", field)
		}
	}
}

func TestNonICMPPacketCountIsCanonicalOne(t *testing.T) {
	for _, kind := range []string{"tcp", "http"} {
		target := "localhost"
		if kind == "http" {
			target = "https://localhost"
		}
		task := testTask(kind, target)
		task.PacketCount = 2
		if task.Validate() == nil {
			t.Fatalf("accepted noncanonical %s packet count", kind)
		}
	}
}

func TestHTTPUnicodePathLengthUsesContractCharacters(t *testing.T) {
	task := testTask("http", "https://example.test/"+strings.Repeat("汉", 200))
	if len(task.Target) <= 512 {
		t.Fatal("fixture must exceed the old byte limit")
	}
	config := testConfig()
	config.Tasks = []Task{task}
	encoded, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeConfig(encoded); err != nil {
		t.Fatalf("valid Unicode target rejected: %v", err)
	}
	task.Target = "https://example.test/" + strings.Repeat("汉", 512)
	if task.Validate() == nil {
		t.Fatal("target exceeding 512 characters was accepted")
	}
}
