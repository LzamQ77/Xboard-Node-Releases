package panel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cedar2025/xboard-node/internal/diagnostics"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/gorilla/websocket"
)

// WSEvent types
const (
	WSEventSyncConfig    = "sync.config"
	WSEventSyncUsers     = "sync.users"
	WSEventSyncUserDelta = "sync.user.delta"
	WSEventSyncDevices   = "sync.devices"   // panel → node: global device state
	WSEventSyncNodes     = "sync.nodes"     // panel → machine: node list changed
	WSEventReportDevices = "report.devices" // node → panel: report device snapshot
)

// WSEvent is a parsed data event delivered to the service layer.
type WSEvent struct {
	Type        string
	Config      *NodeConfig
	Users       []User
	DeltaAction string // "add" or "remove" (only for sync.user.delta)
	DeltaUsers  []User // users affected by the delta

	// Device sync fields
	DeviceUsers map[int][]string // userID -> IPs (for sync.devices)
	NodeID      int

	// Machine node discovery fields (for sync.nodes)
	Nodes []MachineNode
}

// WSStatusChange notifies the service when WS connectivity changes.
type WSStatusChange struct {
	Connected bool
}

// wsMessage is the JSON envelope for all WS messages.
type wsMessage struct {
	Event     string          `json:"event"`
	Data      json.RawMessage `json:"data,omitempty"`
	Timestamp int64           `json:"timestamp,omitempty"`
}

// Payload structures for data events.
type syncConfigPayload struct {
	Config    NodeConfig `json:"config"`
	Timestamp int64      `json:"timestamp"`
	NodeID    int        `json:"node_id"`
}

type syncUsersPayload struct {
	Users     []User `json:"users"`
	Timestamp int64  `json:"timestamp"`
	NodeID    int    `json:"node_id"`
}

type syncUserDeltaPayload struct {
	Action    string `json:"action"`
	Users     []User `json:"users"`
	Timestamp int64  `json:"timestamp"`
	NodeID    int    `json:"node_id"`
}

// syncDevicesPayload carries global device state from panel.
type syncDevicesPayload struct {
	Users     map[int][]string `json:"users"`
	Timestamp int64            `json:"timestamp"`
	NodeID    int              `json:"node_id"`
}

// syncNodesPayload carries the updated node list for a machine.
type syncNodesPayload struct {
	Nodes []MachineNode `json:"nodes"`
}

// WSClientConfig holds WebSocket client tuning options.
type WSClientConfig struct {
	StatusInterval   time.Duration
	HandshakeTimeout time.Duration
	BackoffInitial   time.Duration
	BackoffMax       time.Duration
	MachineID        int
}

// WSClient connects to the panel's Workerman WS server using native WebSocket.
// Authentication is done via query parameters (token + node_id) during the
// WebSocket handshake — no separate auth step needed.
type WSClient struct {
	wsURL    string // base WS URL, e.g. ws://panel.example.com:8076
	token    string
	nodeID   int
	onEvent  func(WSEvent)
	onStatus func(WSStatusChange)
	onPing   func() map[string]interface{}

	cfg WSClientConfig

	connected   atomic.Bool
	diagnostics diagnostics.WSRecorder

	// writeCh allows sending messages from outside the connect loop.
	// It is set in connect() and cleared on disconnect.
	writeMu sync.RWMutex
	writeCh chan wsMessage
}

// NewWSClient creates a new WebSocket client.
// wsURL is the base WebSocket URL (e.g. "ws://panel.example.com:8076").
// token and nodeID are used for authentication via query parameters.
func NewWSClient(wsURL string, token string, nodeID int, cfg WSClientConfig, onEvent func(WSEvent), onStatus func(WSStatusChange), onPing func() map[string]interface{}) *WSClient {
	// Apply defaults
	if cfg.StatusInterval == 0 {
		cfg.StatusInterval = 10 * time.Second
	}
	if cfg.HandshakeTimeout == 0 {
		cfg.HandshakeTimeout = 15 * time.Second
	}
	if cfg.BackoffInitial == 0 {
		cfg.BackoffInitial = time.Second
	}
	if cfg.BackoffMax == 0 {
		cfg.BackoffMax = 60 * time.Second
	}
	return &WSClient{
		wsURL:    wsURL,
		token:    token,
		nodeID:   nodeID,
		cfg:      cfg,
		onEvent:  onEvent,
		onStatus: onStatus,
		onPing:   onPing,
	}
}

func (w *WSClient) IsConnected() bool           { return w.connected.Load() }
func (w *WSClient) Diagnostics() diagnostics.WS { return w.diagnostics.Snapshot() }

func (w *WSClient) notifyStatus(connected bool) {
	if w.onStatus != nil {
		w.onStatus(WSStatusChange{Connected: connected})
	}
}

// Run connects and reconnects until ctx is cancelled.
func (w *WSClient) Run(ctx context.Context) {
	backoff := w.cfg.BackoffInitial
	retried := false
	for {
		w.diagnostics.Attempt(retried)
		retried = true
		start := time.Now()
		err := w.connect(ctx)
		if err != nil {
			w.diagnostics.Failure(wsErrorCode(err))
		}

		wasConnected := w.connected.Swap(false)
		if wasConnected {
			w.notifyStatus(false)
		}

		if err != nil {
			nlog.Core().Warn("ws disconnected", "error", err)
			if !wasConnected {
				w.notifyStatus(false)
			}
		}

		select {
		case <-ctx.Done():
			return
		default:
		}

		// Reset backoff if the connection was up for a meaningful duration.
		if time.Since(start) > 2*time.Minute {
			backoff = w.cfg.BackoffInitial
		}

		// Apply exponential backoff with jitter to prevent thundering herd.
		jitter := time.Duration(rand.Int63n(int64(backoff / 5)))
		wait := backoff + jitter
		w.diagnostics.RetryAt(time.Now().Add(wait))

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if backoff < w.cfg.BackoffMax {
			backoff = min(backoff*2, w.cfg.BackoffMax)
		}
	}
}

func (w *WSClient) connect(ctx context.Context) (resultErr error) {
	u, err := url.Parse(w.wsURL)
	if err != nil {
		if parseErr, ok := err.(*url.Error); ok {
			// url.Error includes the original URL, which may contain signed query
			// parameters supplied by the panel.
			err = parseErr.Err
		}
		return fmt.Errorf("parse ws url: %w", err)
	}
	q := u.Query()
	q.Set("token", w.token)
	if w.cfg.MachineID > 0 {
		q.Set("machine_id", strconv.Itoa(w.cfg.MachineID))
	} else {
		q.Set("node_id", strconv.Itoa(w.nodeID))
	}
	u.RawQuery = q.Encode()

	// The query contains the authentication token and must never be logged.
	nlog.Core().Debug("ws connecting", "endpoint", u.Scheme+"://"+u.Host)

	dialer := websocket.Dialer{
		HandshakeTimeout: w.cfg.HandshakeTimeout,
	}
	conn, response, err := dialer.DialContext(ctx, u.String(), nil)
	if err != nil {
		code := diagnostics.NetworkError(err)
		if response != nil {
			if response.Body != nil {
				response.Body.Close()
			}
			if response.StatusCode == 401 || response.StatusCode == 403 {
				code = "authentication_failed"
			}
		}
		return wsFailure(code, fmt.Errorf("dial: %w", redactTokenError(err, w.token)))
	}
	defer conn.Close()
	defer func() {
		code := wsErrorCode(resultErr)
		if ctx.Err() != nil {
			code = "canceled"
		}
		var closeCode *int
		var closed *websocket.CloseError
		if errors.As(resultErr, &closed) {
			closeCode = &closed.Code
		}
		w.diagnostics.Closed(code, closeCode)
	}()

	conn.SetReadLimit(10 << 20) // 10MB max message size

	// Read first message — expect auth.success or error
	if err := conn.SetReadDeadline(time.Now().Add(w.cfg.HandshakeTimeout)); err != nil {
		return fmt.Errorf("set auth read deadline: %w", err)
	}
	var firstMsg wsMessage
	if err := conn.ReadJSON(&firstMsg); err != nil {
		return wsFailure("read_error", fmt.Errorf("read auth response: %w", err))
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		return fmt.Errorf("clear auth read deadline: %w", err)
	}
	nlog.Core().Debug("ws recv", "event", firstMsg.Event)

	if firstMsg.Event == "error" {
		var errData struct {
			Message string `json:"message"`
		}
		if err := json.Unmarshal(firstMsg.Data, &errData); err != nil {
			return wsFailure("authentication_failed", fmt.Errorf("auth failed (unable to parse error: %v)", err))
		}
		return wsFailure("authentication_failed", fmt.Errorf("auth failed: %w", redactTokenError(fmt.Errorf("%s", errData.Message), w.token)))
	}

	if firstMsg.Event != "auth.success" {
		return wsFailure("protocol_error", fmt.Errorf("unexpected websocket event %q before auth.success", firstMsg.Event))
	}

	// Ping interval: send pong responses to server pings.
	// We also use this timer to trigger periodic status pushes.
	reportTicker := time.NewTicker(w.cfg.StatusInterval)
	defer reportTicker.Stop()

	// writeCh decouples data collection from network I/O.
	writeCh := make(chan wsMessage, 16)
	w.writeMu.Lock()
	w.writeCh = writeCh
	w.writeMu.Unlock()
	defer func() {
		w.writeMu.Lock()
		w.writeCh = nil
		w.writeMu.Unlock()
	}()
	w.diagnostics.Authenticated()
	w.connected.Store(true)
	w.notifyStatus(true)

	errCh := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			var msg wsMessage
			if err := conn.ReadJSON(&msg); err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
			w.diagnostics.Received()
			nlog.Core().Debug("ws recv", "event", msg.Event)
			w.handleMessage(msg)
			if msg.Event == "ping" {
				select {
				case writeCh <- wsMessage{Event: "pong"}:
				default:
					nlog.Core().Warn("ws write channel full, skipping pong")
				}
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			conn.WriteMessage(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			<-done
			return nil

		case err := <-errCh:
			return wsFailure("read_error", fmt.Errorf("read: %w", err))

		case <-reportTicker.C:
			// Send periodic node.status via WebSocket
			if w.onPing != nil {
				msg := wsMessage{Event: "node.status"}
				if stats := w.onPing(); stats != nil {
					data, _ := json.Marshal(stats)
					msg.Data = data
					msg.Timestamp = time.Now().Unix()
				}
				select {
				case writeCh <- msg:
				default:
					nlog.Core().Warn("ws write channel full, skipping status push (network slow?)")
				}
			}

		case msg := <-writeCh:
			// Perform the actual network write asynchronously in this loop.
			nlog.Core().Debug("ws send", "event", msg.Event)
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := w.writeJSON(conn, msg); err != nil {
				return err
			}
		}
	}
}

func (w *WSClient) handleMessage(msg wsMessage) {
	switch msg.Event {
	case "ping":
		// Server ping — handled by the pong timer reset above
		nlog.Core().Debug("ws received ping")

	case "auth.success":
		nlog.Core().Debug("ws auth confirmed")

	case WSEventSyncConfig:
		w.handleDataEvent(msg)

	case WSEventSyncUsers:
		w.handleDataEvent(msg)

	case WSEventSyncUserDelta:
		w.handleDataEvent(msg)

	case WSEventSyncDevices:
		w.handleDataEvent(msg)

	case WSEventSyncNodes:
		w.handleDataEvent(msg)

	default:
		nlog.Core().Debug("ws unknown event", "event", msg.Event)
	}
}

func (w *WSClient) handleDataEvent(msg wsMessage) {
	var event WSEvent
	event.Type = msg.Event

	// Helper to unmarshal and decode with weak Typing
	decodeData := func(data []byte, target interface{}) error {
		var raw map[string]interface{}
		if err := json.Unmarshal(data, &raw); err != nil {
			return err
		}
		return decodeWeakRaw(raw, target)
	}

	switch msg.Event {
	case WSEventSyncConfig:
		nlog.Core().Debug("ws sync config event received")
		var p syncConfigPayload
		if err := decodeData(msg.Data, &p); err != nil {
			nlog.Core().Warn("ws: cannot decode config payload", "error", err)
			return
		}
		if p.Config.Protocol == "" {
			nlog.Core().Warn("ws: config payload missing protocol")
		}
		p.Config.ConfigReceivedAt = time.Now().Unix()
		event.Config = &p.Config
		if p.NodeID > 0 {
			event.NodeID = p.NodeID
		} else if p.Config.NodeID > 0 {
			event.NodeID = p.Config.NodeID
		}

	case WSEventSyncUsers:
		nlog.Core().Debug("ws sync users event received")
		var p syncUsersPayload
		if err := decodeData(msg.Data, &p); err != nil {
			nlog.Core().Warn("ws: cannot decode users payload", "error", err)
			return
		}
		if p.Users == nil {
			nlog.Core().Warn("ws: users payload missing users array")
			return
		}
		event.Users = p.Users
		event.NodeID = p.NodeID

	case WSEventSyncUserDelta:
		nlog.Core().Debug("ws sync user delta event received")
		var p syncUserDeltaPayload
		if err := decodeData(msg.Data, &p); err != nil {
			nlog.Core().Warn("ws: cannot decode user delta payload", "error", err)
			return
		}
		if p.Action == "" {
			nlog.Core().Warn("ws: user delta payload missing action")
			return
		}
		if len(p.Users) == 0 {
			nlog.Core().Warn("ws: user delta payload has no users")
			return
		}
		event.DeltaAction = p.Action
		event.DeltaUsers = p.Users
		event.NodeID = p.NodeID

	case WSEventSyncDevices:
		nlog.Core().Debug("ws sync devices event received")
		var p syncDevicesPayload
		if err := decodeData(msg.Data, &p); err != nil {
			nlog.Core().Warn("ws: cannot decode devices payload", "error", err)
			return
		}
		event.DeviceUsers = p.Users
		event.NodeID = p.NodeID

	case WSEventSyncNodes:
		nlog.Core().Info("ws sync nodes event received (machine node list changed)")
		var p syncNodesPayload
		if err := decodeData(msg.Data, &p); err != nil {
			nlog.Core().Warn("ws: cannot decode nodes payload", "error", err)
			return
		}
		event.Nodes = p.Nodes
	}

	w.onEvent(event)
}

// SendDeviceReport sends local device snapshot to panel via WS.
func (w *WSClient) SendDeviceReport(devices map[int][]string) {
	w.SendDeviceReportForNode(0, devices)
}

// SendDeviceReportForNode sends a device report tagged with a specific node_id.
// nodeID == 0 omits the field (legacy single-node mode).
func (w *WSClient) SendDeviceReportForNode(nodeID int, devices map[int][]string) {
	if !w.connected.Load() {
		return
	}

	var payload interface{}
	if nodeID > 0 {
		payload = map[string]interface{}{"node_id": nodeID, "devices": devices}
	} else {
		payload = devices
	}

	d, err := json.Marshal(payload)
	if err != nil {
		return
	}
	msg := wsMessage{
		Event:     WSEventReportDevices,
		Data:      d,
		Timestamp: time.Now().Unix(),
	}

	if !w.enqueue(msg) {
		nlog.Core().Warn("ws write channel full, skipping device report")
	}
}

// SendNodeStatus sends a node.status event with the given node_id (machine mode).
func (w *WSClient) SendNodeStatus(nodeID int, stats map[string]interface{}) {
	if !w.connected.Load() || stats == nil {
		return
	}
	if nodeID > 0 {
		stats["node_id"] = nodeID
	}
	data, _ := json.Marshal(stats)
	msg := wsMessage{
		Event:     "node.status",
		Data:      data,
		Timestamp: time.Now().Unix(),
	}
	if !w.enqueue(msg) {
		nlog.Core().Warn("ws write channel full, skipping node status")
	}
}

// SendRaw sends a raw message to the panel via WebSocket.
func (w *WSClient) SendRaw(event string, data json.RawMessage) {
	if !w.connected.Load() {
		return
	}

	msg := wsMessage{
		Event:     event,
		Data:      data,
		Timestamp: time.Now().Unix(),
	}

	if !w.enqueue(msg) {
		nlog.Core().Warn("ws write channel full, skipping raw message", "event", event)
	}
}

func (w *WSClient) enqueue(msg wsMessage) bool {
	w.writeMu.RLock()
	defer w.writeMu.RUnlock()
	if w.writeCh == nil || !w.connected.Load() {
		return false
	}
	select {
	case w.writeCh <- msg:
		return true
	default:
		return false
	}
}

// wsFailure keeps a bounded diagnostic category separate from the local error.
type wsDiagnosticError struct {
	code string
	err  error
}

func (e wsDiagnosticError) Error() string    { return e.err.Error() }
func (e wsDiagnosticError) Unwrap() error    { return e.err }
func wsFailure(code string, err error) error { return wsDiagnosticError{code: code, err: err} }
func wsErrorCode(err error) string {
	if err == nil {
		return "remote_closed"
	}
	var closed *websocket.CloseError
	if errors.As(err, &closed) {
		return "remote_closed"
	}
	var syntax *json.SyntaxError
	var malformed *json.UnmarshalTypeError
	if errors.As(err, &syntax) || errors.As(err, &malformed) {
		return "protocol_error"
	}
	var tagged wsDiagnosticError
	if errors.As(err, &tagged) {
		if tagged.code == "authentication_failed" || tagged.code == "protocol_error" {
			return tagged.code
		}
		code := diagnostics.NetworkError(err)
		if code != "network_error" {
			return code
		}
		return tagged.code
	}
	return diagnostics.NetworkError(err)
}

// writeJSON records pong evidence only after the socket accepts the write.
func (w *WSClient) writeJSON(conn interface{ WriteJSON(any) error }, msg wsMessage) error {
	if err := conn.WriteJSON(msg); err != nil {
		return wsFailure("write_error", fmt.Errorf("write: %w", err))
	}
	if msg.Event == "pong" {
		w.diagnostics.PongSent()
	}
	return nil
}

// LastAuthenticatedClose is private-clock evidence for actual REST takeover.
func (w *WSClient) LastAuthenticatedClose() time.Time { return w.diagnostics.LastAuthenticatedClose() }
