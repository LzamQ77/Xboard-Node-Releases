package probe

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/url"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
var processPattern = regexp.MustCompile(`^[A-Za-z0-9_.+-]{1,64}$`)
var revisionPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
var numericRangePattern = regexp.MustCompile(`^[0-9.]+-[0-9.]+$`)
var hostnamePattern = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?\.?$`)

// DecodeConfig rejects unknown, absent and null non-nullable fields before a
// configuration can cause network traffic. Invalid updates leave the last
// accepted configuration running.
func DecodeConfig(data []byte) (Config, error) {
	var c Config
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return c, errors.New("invalid probe config")
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return c, errors.New("invalid probe config trailing data")
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return c, err
	}
	keys := []string{"enabled", "revision", "interval_seconds", "process_names", "tasks", "alert_after_failures", "recovery_after_successes", "latency_threshold_ms", "loss_threshold_pct"}
	if err := requireFields(raw, keys, "latency_threshold_ms"); err != nil {
		return c, err
	}
	var tasks []map[string]json.RawMessage
	if err := json.Unmarshal(raw["tasks"], &tasks); err != nil {
		return c, err
	}
	for _, t := range tasks {
		if err := requireFields(t, []string{"id", "name", "type", "target", "port", "enabled", "interval_seconds", "timeout_ms", "packet_count", "expected_status"}, "port", "expected_status"); err != nil {
			return c, err
		}
	}
	return c, c.Validate()
}
func requireFields(raw map[string]json.RawMessage, keys []string, nullable ...string) error {
	for _, k := range keys {
		v, ok := raw[k]
		if !ok {
			return fmt.Errorf("missing probe field %s", k)
		}
		if bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
			allowed := false
			for _, n := range nullable {
				allowed = allowed || k == n
			}
			if !allowed {
				return fmt.Errorf("null probe field %s", k)
			}
		}
	}
	return nil
}
func (c Config) Validate() error {
	if !revisionPattern.MatchString(c.Revision) || c.IntervalSeconds < 30 || c.IntervalSeconds > 300 || len(c.ProcessNames) > 16 || len(c.Tasks) > 16 || c.ProcessNames == nil || c.Tasks == nil {
		return errors.New("invalid probe config bounds")
	}
	if c.AlertAfterFailures < 1 || c.AlertAfterFailures > 10 || c.RecoveryAfterSuccesses < 1 || c.RecoveryAfterSuccesses > 10 || !finite(c.LossThresholdPct) || c.LossThresholdPct < 0 || c.LossThresholdPct > 100 {
		return errors.New("invalid probe thresholds")
	}
	if c.LatencyThresholdMS != nil && (!finite(*c.LatencyThresholdMS) || *c.LatencyThresholdMS < 1 || *c.LatencyThresholdMS > 60000) {
		return errors.New("invalid latency threshold")
	}
	names := map[string]bool{}
	for _, n := range c.ProcessNames {
		if !processPattern.MatchString(n) || names[n] {
			return errors.New("invalid process name")
		}
		names[n] = true
	}
	ids := map[string]bool{}
	for _, t := range c.Tasks {
		if err := t.Validate(); err != nil {
			return err
		}
		if ids[t.ID] {
			return errors.New("duplicate probe task")
		}
		ids[t.ID] = true
	}
	return nil
}
func (t Task) Validate() error {
	if !idPattern.MatchString(t.ID) || utf8.RuneCountInString(t.Name) < 1 || utf8.RuneCountInString(t.Name) > 64 || utf8.RuneCountInString(t.Target) == 0 || utf8.RuneCountInString(t.Target) > 512 || t.IntervalSeconds < 30 || t.IntervalSeconds > 3600 || t.TimeoutMS < 250 || t.TimeoutMS > 10000 || t.PacketCount < 1 || t.PacketCount > 5 {
		return errors.New("invalid probe task bounds")
	}
	if t.Type != "icmp" && t.PacketCount != 1 {
		return errors.New("non-icmp packet count must be one")
	}
	switch t.Type {
	case "http":
		if strings.IndexFunc(t.Target, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
			return errors.New("invalid http target whitespace")
		}
		u, e := url.Parse(t.Target)
		if e != nil || u.Opaque != "" || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(t.Target, "#") || !validHost(u.Hostname()) || t.Port != nil || t.ExpectedStatus == nil || *t.ExpectedStatus < 200 || *t.ExpectedStatus > 599 {
			return errors.New("invalid http target")
		}
		if p := u.Port(); p != "" {
			var n int
			if _, err := fmt.Sscanf(p, "%d", &n); err != nil || n < 1 || n > 65535 {
				return errors.New("invalid http port")
			}
		}
	case "tcp", "icmp":
		if !validHost(t.Target) || t.ExpectedStatus != nil {
			return errors.New("invalid host target")
		}
		if t.Type == "tcp" && (t.Port == nil || *t.Port < 1 || *t.Port > 65535) {
			return errors.New("invalid tcp port")
		}
		if t.Type == "icmp" && t.Port != nil {
			return errors.New("invalid icmp port")
		}
	default:
		return errors.New("invalid probe type")
	}
	return nil
}
func validHost(h string) bool {
	if net.ParseIP(h) != nil {
		return true
	}
	if numericRangePattern.MatchString(h) || len(h) > 253 || !hostnamePattern.MatchString(h) || strings.Contains(h, "..") {
		return false
	}
	for _, label := range strings.Split(strings.TrimSuffix(h, "."), ".") {
		if len(label) > 63 || strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") {
			return false
		}
	}
	return true
}
func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }
