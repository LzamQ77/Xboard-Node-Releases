package panel

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/diagnostics"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/go-viper/mapstructure/v2"
)

var (
	trafficMapPool = sync.Pool{New: func() interface{} { return make(map[string][2]int64) }}
	aliveMapPool   = sync.Pool{New: func() interface{} { return make(map[string][]string) }}
	onlineMapPool  = sync.Pool{New: func() interface{} { return make(map[string]int) }}
)

// Client communicates with the Xboard panel API.
// When machineID > 0 the client uses machine-level authentication
// (machine_id + token) instead of the legacy (token + node_type) scheme.
type Client struct {
	baseURL     string
	token       string
	nodeID      int
	nodeType    string
	machineID   int
	httpClient  *http.Client
	controlHTTP *diagnostics.HTTPRecorder

	configETag        string
	pendingConfigETag string
	hasPendingConfig  bool
	userETag          string
	pendingUserETag   string
	hasPendingUsers   bool
	etagMu            sync.Mutex

	apiSuccess atomic.Uint64
	apiFailure atomic.Uint64
}

// NewClient creates a new panel API client.
func NewClient(cfg config.PanelConfig) *Client {
	return &Client{
		baseURL:     strings.TrimRight(cfg.URL, "/"),
		token:       cfg.Token,
		nodeID:      cfg.NodeID,
		nodeType:    cfg.NodeType,
		machineID:   cfg.MachineID,
		controlHTTP: &diagnostics.HTTPRecorder{},
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        10,
				MaxIdleConnsPerHost: 10,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}
}

// ForNode returns a new client bound to a specific node_id, sharing the
// same base URL, auth and HTTP transport. ETags and metric counters start fresh.
func (c *Client) ForNode(nodeID int) *Client {
	return &Client{
		baseURL:     c.baseURL,
		token:       c.token,
		nodeID:      nodeID,
		nodeType:    c.nodeType,
		machineID:   c.machineID,
		httpClient:  c.httpClient,
		controlHTTP: c.controlHTTP,
	}
}

// ResetConfigETag clears the cached config ETag so the next GetConfig call
// returns a full response instead of 304. Used by machine mode after a
// pre-fetch to probe the transport type.
func (c *Client) ResetConfigETag() {
	c.etagMu.Lock()
	c.configETag = ""
	c.pendingConfigETag = ""
	c.hasPendingConfig = false
	c.etagMu.Unlock()
}

// CommitConfigETag marks the last fetched config as accepted. Until this is
// called, subsequent GetConfig requests continue to use the last accepted
// ETag, so an invalid config cannot become permanently hidden behind a 304.
func (c *Client) CommitConfigETag() {
	c.etagMu.Lock()
	if c.hasPendingConfig {
		c.configETag = c.pendingConfigETag
		c.pendingConfigETag = ""
		c.hasPendingConfig = false
	}
	c.etagMu.Unlock()
}

// CommitUsersETag marks the last fetched user snapshot as accepted. A failed
// user update remains eligible for a full retry instead of turning into a 304.
func (c *Client) CommitUsersETag() {
	c.etagMu.Lock()
	if c.hasPendingUsers {
		c.userETag = c.pendingUserETag
		c.pendingUserETag = ""
		c.hasPendingUsers = false
	}
	c.etagMu.Unlock()
}

// Handshake calls the new v2 API to get WS config + initial data in one shot.
func (c *Client) Handshake() (*HandshakeResponse, error) {
	resp, err := c.doRequest("POST", "/api/v2/server/handshake", nil, "")
	if err != nil {
		return nil, fmt.Errorf("handshake: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("handshake status %d: %s", resp.StatusCode, body)
	}

	var hs HandshakeResponse
	if err := json.NewDecoder(resp.Body).Decode(&hs); err != nil {
		markInvalidResponse(resp)
		return nil, fmt.Errorf("decode handshake: %w", err)
	}
	return &hs, nil
}

// Report sends consolidated traffic + alive + status data to the panel.
// The optional metrics map allows the node to submit richer telemetry
// (active connections, per-core CPU, GC stats, limiter hits, etc.)
// without changing the core schema of status.
func (c *Client) Report(traffic map[int][2]int64, alive map[int][]string, online map[int]int,
	cpu float64, mem, swap, disk [2]uint64,
	metrics map[string]interface{},
) error {
	payload := make(map[string]interface{})

	if len(traffic) > 0 {
		t := trafficMapPool.Get().(map[string][2]int64)
		for uid, d := range traffic {
			t[strconv.Itoa(uid)] = d
		}
		payload["traffic"] = t
		defer func() {
			for k := range t {
				delete(t, k)
			}
			trafficMapPool.Put(t)
		}()
	}

	if alive != nil {
		a := aliveMapPool.Get().(map[string][]string)
		for uid, ips := range alive {
			a[strconv.Itoa(uid)] = ips
		}
		payload["alive"] = a
		defer func() {
			for k := range a {
				delete(a, k)
			}
			aliveMapPool.Put(a)
		}()
	}

	if len(online) > 0 {
		o := onlineMapPool.Get().(map[string]int)
		for uid, count := range online {
			o[strconv.Itoa(uid)] = count
		}
		payload["online"] = o
		defer func() {
			for k := range o {
				delete(o, k)
			}
			onlineMapPool.Put(o)
		}()
	}

	status := map[string]interface{}{
		"cpu":  cpu,
		"mem":  map[string]interface{}{"total": mem[0], "used": mem[1]},
		"swap": map[string]interface{}{"total": swap[0], "used": swap[1]},
		"disk": map[string]interface{}{"total": disk[0], "used": disk[1]},
	}
	payload["status"] = status

	if len(metrics) > 0 {
		payload["metrics"] = metrics
	}

	return c.postJSON("/api/v2/server/report", payload)
}

// decodeWeakRaw decodes an interface (from JSON map) into a struct using weak type conversion.
func decodeWeakRaw(input map[string]interface{}, output interface{}) error {
	config := &mapstructure.DecoderConfig{
		Metadata:         nil,
		Result:           output,
		WeaklyTypedInput: true,
		TagName:          "json",
		DecodeHook: mapstructure.ComposeDecodeHookFunc(
			func(f, t reflect.Type, v interface{}) (interface{}, error) {
				// Handle []interface{} -> StringOrArray
				if t == reflect.TypeOf(StringOrArray("")) && f.Kind() == reflect.Slice {
					arr, _ := v.([]interface{})
					var strs []string
					for _, x := range arr {
						if s, ok := x.(string); ok {
							strs = append(strs, s)
						}
					}
					return StringOrArray(strings.Join(strs, "\n")), nil
				}
				return v, nil
			},
			mapstructure.StringToSliceHookFunc(","),
		),
	}
	decoder, _ := mapstructure.NewDecoder(config)
	return decoder.Decode(input)
}

// configPath returns the API path for config fetching.
// Machine mode uses the v2 endpoint; legacy mode uses the v1 UniProxy endpoint.
func (c *Client) configPath() string {
	if c.machineID > 0 {
		return "/api/v2/server/config"
	}
	return "/api/v1/server/UniProxy/config"
}

// userPath returns the API path for user fetching.
func (c *Client) userPath() string {
	if c.machineID > 0 {
		return "/api/v2/server/user"
	}
	return "/api/v1/server/UniProxy/user"
}

// GetConfig fetches node configuration. Returns nil if not modified (304).
func (c *Client) GetConfig() (*NodeConfig, error) {
	c.etagMu.Lock()
	etag := c.configETag
	c.pendingConfigETag = ""
	c.hasPendingConfig = false
	c.etagMu.Unlock()
	resp, err := c.doRequest("GET", c.configPath(), nil, etag)
	if err != nil {
		return nil, fmt.Errorf("get config: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode == http.StatusNotModified {
		c.controlHTTP.MarkRESTUsed()
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, body)
	}

	var raw map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, invalidConfigResponse(resp, "", fmt.Errorf("decode raw config: %w", err))
	}

	var cfg NodeConfig
	// Use mapstructure for weak type conversion (string -> int, bool -> string, etc.)
	if err := decodeWeakRaw(raw, &cfg); err != nil {
		return nil, invalidConfigResponse(resp, cfg.ConfigRevision, fmt.Errorf("weak decode config: %w", err))
	}

	// Basic validation
	if cfg.Protocol == "" {
		return nil, invalidConfigResponse(resp, cfg.ConfigRevision, fmt.Errorf("invalid config: missing protocol"))
	}

	cfg.ConfigReceivedAt = time.Now().Unix()
	c.controlHTTP.MarkRESTUsed()
	c.etagMu.Lock()
	c.pendingConfigETag = resp.Header.Get("ETag")
	c.hasPendingConfig = true
	c.etagMu.Unlock()
	return &cfg, nil
}

// GetUsers fetches available users. Returns nil if not modified (304).
func (c *Client) GetUsers() ([]User, error) {
	c.etagMu.Lock()
	etag := c.userETag
	c.pendingUserETag = ""
	c.hasPendingUsers = false
	c.etagMu.Unlock()
	resp, err := c.doRequest("GET", c.userPath(), nil, etag)
	if err != nil {
		return nil, fmt.Errorf("get users: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode == http.StatusNotModified {
		c.controlHTTP.MarkRESTUsed()
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, body)
	}

	var raw struct {
		Users json.RawMessage `json:"users"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		markInvalidResponse(resp)
		return nil, fmt.Errorf("decode: %w", err)
	}
	if len(raw.Users) == 0 || bytes.Equal(bytes.TrimSpace(raw.Users), []byte("null")) {
		markInvalidResponse(resp)
		return nil, fmt.Errorf("decode users: missing users array")
	}
	var users []User
	if err := json.Unmarshal(raw.Users, &users); err != nil {
		markInvalidResponse(resp)
		return nil, fmt.Errorf("decode users array: %w", err)
	}
	if users == nil {
		return nil, fmt.Errorf("decode users: users must be an array")
	}

	c.etagMu.Lock()
	c.pendingUserETag = resp.Header.Get("ETag")
	c.hasPendingUsers = true
	c.etagMu.Unlock()
	return users, nil
}

// PushTraffic submits per-user traffic data
func (c *Client) PushTraffic(data map[int][2]int64) error {
	if len(data) == 0 {
		return nil
	}
	payload := make(map[string]interface{}, len(data))
	for uid, traffic := range data {
		payload[strconv.Itoa(uid)] = traffic
	}
	return c.postJSON("/api/v1/server/UniProxy/push", payload)
}

// PushAlive submits online user IPs
func (c *Client) PushAlive(data map[int][]string) error {
	if len(data) == 0 {
		return nil
	}
	payload := make(map[string]interface{}, len(data))
	for uid, ips := range data {
		payload[strconv.Itoa(uid)] = ips
	}
	return c.postJSON("/api/v1/server/UniProxy/alive", payload)
}

// PushStatus submits system status to the panel
func (c *Client) PushStatus(cpu float64, mem, swap, disk [2]uint64) error {
	payload := map[string]interface{}{
		"cpu":  cpu,
		"mem":  map[string]interface{}{"total": mem[0], "used": mem[1]},
		"swap": map[string]interface{}{"total": swap[0], "used": swap[1]},
		"disk": map[string]interface{}{"total": disk[0], "used": disk[1]},
	}
	return c.postJSON("/api/v1/server/UniProxy/status", payload)
}

// ResetETags clears cached ETags, forcing full responses
func (c *Client) ResetETags() {
	c.etagMu.Lock()
	c.configETag = ""
	c.pendingConfigETag = ""
	c.hasPendingConfig = false
	c.userETag = ""
	c.pendingUserETag = ""
	c.hasPendingUsers = false
	c.etagMu.Unlock()
}

// GetMachineNodes fetches the list of active nodes bound to this machine.
func (c *Client) GetMachineNodes() (*MachineNodesResponse, error) {
	resp, err := c.doRequest("POST", "/api/v2/server/machine/nodes", nil, "")
	if err != nil {
		return nil, fmt.Errorf("get machine nodes: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("machine nodes status %d: %s", resp.StatusCode, body)
	}

	var raw struct {
		Nodes      json.RawMessage   `json:"nodes"`
		BaseConfig MachineBaseConfig `json:"base_config"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		markInvalidResponse(resp)
		return nil, fmt.Errorf("decode machine nodes: %w", err)
	}
	if len(raw.Nodes) == 0 || bytes.Equal(bytes.TrimSpace(raw.Nodes), []byte("null")) {
		markInvalidResponse(resp)
		return nil, fmt.Errorf("decode machine nodes: missing nodes array")
	}
	var out MachineNodesResponse
	if err := json.Unmarshal(raw.Nodes, &out.Nodes); err != nil {
		markInvalidResponse(resp)
		return nil, fmt.Errorf("decode machine nodes array: %w", err)
	}
	if out.Nodes == nil {
		markInvalidResponse(resp)
		return nil, fmt.Errorf("decode machine nodes: nodes must be an array")
	}
	out.BaseConfig = raw.BaseConfig
	return &out, nil
}

// ReportMachineStatus sends machine-level load and optional fleet status to the
// panel. netIn/netOut are bytes/sec; negative values mean "unavailable"
// (first sample). Passing nil agent/nodes retains the original wire format.
func (c *Client) ReportMachineStatus(cpu float64, mem, swap, disk [2]uint64, netIn, netOut float64, agent *MachineAgent, nodes []MachineNodeStatus, control ...*diagnostics.Envelope) error {
	payload := map[string]interface{}{
		"cpu":  cpu,
		"mem":  map[string]interface{}{"total": mem[0], "used": mem[1]},
		"swap": map[string]interface{}{"total": swap[0], "used": swap[1]},
		"disk": map[string]interface{}{"total": disk[0], "used": disk[1]},
	}
	if netIn >= 0 && netOut >= 0 {
		payload["net"] = map[string]interface{}{"in_speed": netIn, "out_speed": netOut}
	}
	if agent != nil {
		payload["agent"] = agent
	}
	if nodes != nil {
		payload["nodes"] = nodes
	}
	if len(control) > 0 && control[0] != nil && c.machineID > 0 {
		payload["control_diagnostics"] = control[0]
	}
	return c.postJSON("/api/v2/server/machine/status", payload)
}

// injectAuth writes authentication fields into a payload map.
func (c *Client) injectAuth(m map[string]interface{}) {
	m["token"] = c.token
	if c.machineID > 0 {
		m["machine_id"] = c.machineID
		if c.nodeID > 0 {
			m["node_id"] = c.nodeID
		}
	} else {
		m["node_id"] = c.nodeID
		if c.nodeType != "" {
			m["node_type"] = c.nodeType
		}
	}
}

// authQuery builds URL query parameters for GET requests.
func (c *Client) authQuery() url.Values {
	q := url.Values{}
	q.Set("token", c.token)
	if c.machineID > 0 {
		q.Set("machine_id", strconv.Itoa(c.machineID))
		if c.nodeID > 0 {
			q.Set("node_id", strconv.Itoa(c.nodeID))
		}
	} else {
		q.Set("node_id", strconv.Itoa(c.nodeID))
		if c.nodeType != "" {
			q.Set("node_type", c.nodeType)
		}
	}
	return q
}

// postJSON marshals a map payload (with auth fields injected) and POSTs it.
func (c *Client) postJSON(path string, payload map[string]interface{}) error {
	c.injectAuth(payload)

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}

	resp, err := c.doRequest("POST", path, body, "")
	if err != nil {
		return fmt.Errorf("post %s: %w", path, err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("status %d: %s", resp.StatusCode, respBody)
	}
	c.apiSuccess.Add(1)
	return nil
}

func (c *Client) doRequest(method, path string, body []byte, ifNoneMatch string) (*http.Response, error) {
	fullURL := c.baseURL + path

	var bodyReader io.Reader
	if method == "GET" {
		fullURL += "?" + c.authQuery().Encode()
	} else if body != nil {
		bodyReader = bytes.NewReader(body)
	} else {
		authOnly := make(map[string]interface{})
		c.injectAuth(authOnly)
		merged, _ := json.Marshal(authOnly)
		bodyReader = bytes.NewReader(merged)
	}

	req, err := http.NewRequest(method, fullURL, bodyReader)
	if err != nil {
		return nil, redactTokenError(err, c.token)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}

	nlog.Core().Debug("panel request", "method", method, "path", path)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		c.apiFailure.Add(1)
		c.controlHTTP.Observe(0, diagnostics.NetworkError(err))
		return nil, redactTokenError(err, c.token)
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 400 {
		c.apiSuccess.Add(1)
	} else {
		c.apiFailure.Add(1)
	}

	code := ""
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		code = "authentication_failed"
	} else if resp.StatusCode < 200 || resp.StatusCode >= 400 {
		code = "http_error"
	}
	resp.Body = &diagnosticBody{ReadCloser: resp.Body, recorder: c.controlHTTP, status: resp.StatusCode, code: code}
	nlog.Core().Debug("panel response", "method", method, "path", path, "status", resp.StatusCode)
	return resp, nil
}

// redactedTokenError keeps the original error available through errors.Is/As
// while preventing request URLs with authentication tokens from reaching logs.
type redactedTokenError struct {
	err   error
	token string
}

func (e redactedTokenError) Error() string {
	message := strings.ReplaceAll(e.err.Error(), url.QueryEscape(e.token), "[REDACTED]")
	return strings.ReplaceAll(message, e.token, "[REDACTED]")
}

func (e redactedTokenError) Unwrap() error { return e.err }

func redactTokenError(err error, token string) error {
	if err == nil || token == "" {
		return err
	}
	return redactedTokenError{err: err, token: token}
}

// drainAndClose reads any remaining bytes (up to 512B) and closes the body.
// This allows the HTTP transport to reuse the underlying TCP connection.
func drainAndClose(body io.ReadCloser) {
	io.CopyN(io.Discard, body, 512)
	body.Close()
}

// APIMetrics holds aggregated API call statistics.
type APIMetrics struct {
	Success uint64
	Failure uint64
}

// SnapshotMetrics returns a snapshot of API metrics.
func (c *Client) SnapshotMetrics() APIMetrics {
	return APIMetrics{
		Success: c.apiSuccess.Load(),
		Failure: c.apiFailure.Load(),
	}
}
