// Package diagnostics contains bounded, secret-free process-local observations.
// It never decides proxy availability or changes the control transport.
package diagnostics

import (
	"crypto/rand"
	"encoding/hex"
	"regexp"
	"sync"
	"time"
)

const MaxInteger uint64 = 9007199254740991

var revisionPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)

func Revision(value string) *string {
	if !revisionPattern.MatchString(value) {
		return nil
	}
	return &value
}
func ptr[T any](value T) *T { return &value }
func clone[T any](value *T) *T {
	if value == nil {
		return nil
	}
	return ptr(*value)
}
func nowSeconds() int64 { return time.Now().Unix() }
func increment(value uint64) uint64 {
	if value < MaxInteger {
		return value + 1
	}
	return value
}

type HTTP struct {
	Scope         string  `json:"scope"`
	LastSuccessAt *int64  `json:"last_success_at"`
	LastFailureAt *int64  `json:"last_failure_at"`
	LastErrorCode *string `json:"last_error_code"`
	LastStatus    *int    `json:"last_status"`
	Successes     uint64  `json:"successes"`
	Failures      uint64  `json:"failures"`
}
type WS struct {
	Enabled           bool    `json:"enabled"`
	Connected         bool    `json:"connected"`
	AuthenticatedAt   *int64  `json:"authenticated_at"`
	LastReceivedAt    *int64  `json:"last_received_at"`
	LastPongSentAt    *int64  `json:"last_pong_sent_at"`
	LastClosedAt      *int64  `json:"last_closed_at"`
	LastCloseCode     *int    `json:"last_close_code"`
	LastErrorCode     *string `json:"last_error_code"`
	ReconnectAttempts uint64  `json:"reconnect_attempts"`
	NextRetryAt       *int64  `json:"next_retry_at"`
}
type RestFallback struct {
	Active bool    `json:"active"`
	Reason *string `json:"reason"`
}
type Control struct {
	HTTP         HTTP         `json:"http"`
	WS           WS           `json:"ws"`
	RestFallback RestFallback `json:"rest_fallback"`
}
type Receipt struct {
	NodeID           int     `json:"node_id"`
	State            string  `json:"state"`
	ReceivedRevision *string `json:"received_revision"`
	AppliedRevision  *string `json:"applied_revision"`
	ReceivedAt       *int64  `json:"received_at"`
	ValidatedAt      *int64  `json:"validated_at"`
	AppliedAt        *int64  `json:"applied_at"`
	FailedAt         *int64  `json:"failed_at"`
	ErrorCode        *string `json:"error_code"`
	KernelRunning    bool    `json:"kernel_running"`
	UserCount        int     `json:"user_count"`
}
type Envelope struct {
	SchemaVersion  int       `json:"schema_version"`
	InstanceID     string    `json:"instance_id"`
	Sequence       uint64    `json:"sequence"`
	SampledAt      int64     `json:"sampled_at"`
	Control        Control   `json:"control"`
	ConfigReceipts []Receipt `json:"config_receipts"`
}

type HTTPRecorder struct {
	mu              sync.Mutex
	value           HTTP
	restUsed        bool
	lastRESTSuccess time.Time
}

func (r *HTTPRecorder) Observe(status int, code string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	at := nowSeconds()
	r.value.Scope = "control_api"
	if status >= 100 && status <= 599 {
		r.value.LastStatus = ptr(status)
	} else {
		r.value.LastStatus = nil
	}
	if code == "" {
		r.value.LastSuccessAt = ptr(at)
		r.value.Successes = increment(r.value.Successes)
	} else {
		r.value.LastFailureAt = ptr(at)
		r.value.LastErrorCode = ptr(httpCode(code))
		r.value.Failures = increment(r.value.Failures)
	}
}
func (r *HTTPRecorder) MarkRESTUsed() {
	if r != nil {
		r.mu.Lock()
		r.restUsed = true
		r.lastRESTSuccess = time.Now()
		r.mu.Unlock()
	}
}
func (r *HTTPRecorder) RESTUsed() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.restUsed
}

// RESTUsedAfter compares process-local monotonic clocks, not wire seconds.
func (r *HTTPRecorder) RESTUsedAfter(after time.Time) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.restUsed && (after.IsZero() || r.lastRESTSuccess.After(after))
}
func (r *HTTPRecorder) Snapshot() HTTP {
	if r == nil {
		return HTTP{Scope: "control_api"}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	value := r.value
	value.Scope = "control_api"
	value.LastSuccessAt = clone(value.LastSuccessAt)
	value.LastFailureAt = clone(value.LastFailureAt)
	value.LastErrorCode = clone(value.LastErrorCode)
	value.LastStatus = clone(value.LastStatus)
	return value
}
func httpCode(code string) string {
	switch code {
	case "dns_error", "tls_error", "timeout", "connection_refused", "network_error", "authentication_failed", "http_error", "invalid_response", "canceled":
		return code
	default:
		return "unknown"
	}
}

type WSRecorder struct {
	mu                     sync.Mutex
	value                  WS
	lastAuthenticatedClose time.Time
}

func (r *WSRecorder) Attempt(retry bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.value.Enabled = true
	r.value.NextRetryAt = nil
	if retry {
		r.value.ReconnectAttempts = increment(r.value.ReconnectAttempts)
	}
}
func (r *WSRecorder) Authenticated() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.value.Enabled = true
	r.value.Connected = true
	at := nowSeconds()
	r.value.AuthenticatedAt = ptr(at)
	r.value.LastReceivedAt = ptr(at)
	r.value.NextRetryAt = nil
}
func (r *WSRecorder) Received() {
	r.mu.Lock()
	r.value.LastReceivedAt = ptr(nowSeconds())
	r.mu.Unlock()
}
func (r *WSRecorder) PongSent() {
	r.mu.Lock()
	r.value.LastPongSentAt = ptr(nowSeconds())
	r.mu.Unlock()
}
func (r *WSRecorder) Failure(code string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.value.Connected = false
	r.value.NextRetryAt = nil
	r.value.LastErrorCode = ptr(wsCode(code))
}
func (r *WSRecorder) Closed(code string, closeCode *int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.value.Connected {
		r.lastAuthenticatedClose = time.Now()
	}
	r.value.Connected = false
	r.value.LastClosedAt = ptr(nowSeconds())
	r.value.LastErrorCode = ptr(wsCode(code))
	if closeCode != nil && *closeCode >= 1000 && *closeCode <= 4999 {
		r.value.LastCloseCode = clone(closeCode)
	} else {
		r.value.LastCloseCode = nil
	}
}
func (r *WSRecorder) RetryAt(at time.Time) {
	r.mu.Lock()
	r.value.NextRetryAt = ptr(at.Unix())
	r.mu.Unlock()
}
func (r *WSRecorder) LastAuthenticatedClose() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastAuthenticatedClose
}
func (r *WSRecorder) Snapshot() WS {
	r.mu.Lock()
	defer r.mu.Unlock()
	v := r.value
	v.AuthenticatedAt = clone(v.AuthenticatedAt)
	v.LastReceivedAt = clone(v.LastReceivedAt)
	v.LastPongSentAt = clone(v.LastPongSentAt)
	v.LastClosedAt = clone(v.LastClosedAt)
	v.LastCloseCode = clone(v.LastCloseCode)
	v.LastErrorCode = clone(v.LastErrorCode)
	v.NextRetryAt = clone(v.NextRetryAt)
	return v
}
func wsCode(code string) string {
	switch code {
	case "dns_error", "tls_error", "timeout", "connection_refused", "network_error", "authentication_failed", "protocol_error", "read_error", "write_error", "remote_closed", "canceled":
		return code
	default:
		return "unknown"
	}
}

type ReceiptRecorder struct {
	mu    sync.Mutex
	value Receipt
}

func NewReceipt(nodeID int) *ReceiptRecorder {
	return &ReceiptRecorder{value: Receipt{NodeID: nodeID, State: "unknown"}}
}
func (r *ReceiptRecorder) Receive(revision string, at int64) {
	if r == nil {
		return
	}
	if at <= 0 {
		at = nowSeconds()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.value.State = "received"
	r.value.ReceivedRevision = Revision(revision)
	r.value.ReceivedAt = ptr(at)
	r.value.ValidatedAt = nil
	r.value.FailedAt = nil
	r.value.ErrorCode = nil
}
func (r *ReceiptRecorder) Validate() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.value.State = "validated"
	r.value.ValidatedAt = ptr(nowSeconds())
	r.value.FailedAt = nil
	r.value.ErrorCode = nil
}
func (r *ReceiptRecorder) Applied(revision string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rev := Revision(revision)
	r.value.AppliedRevision = rev
	r.value.AppliedAt = ptr(nowSeconds())
	if equalRevision(r.value.ReceivedRevision, rev) {
		r.value.State = "applied"
		r.value.FailedAt = nil
		r.value.ErrorCode = nil
	}
}

// ConfirmApplied acknowledges an already applied revision without inventing a new application time.
func (r *ReceiptRecorder) ConfirmApplied(revision string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.value.AppliedAt != nil && equalRevision(r.value.AppliedRevision, Revision(revision)) {
		r.value.State = "applied"
		r.value.FailedAt = nil
		r.value.ErrorCode = nil
	}
}
func (r *ReceiptRecorder) Fail(code string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.value.State = "failed"
	r.value.FailedAt = ptr(nowSeconds())
	switch code {
	case "invalid_config", "unsupported_protocol", "certificate_error", "kernel_start_failed", "kernel_reload_failed", "apply_failed":
		r.value.ErrorCode = ptr(code)
	default:
		r.value.ErrorCode = ptr("unknown")
	}
}
func (r *ReceiptRecorder) Snapshot(running bool, users int) Receipt {
	if r == nil {
		return Receipt{State: "unknown"}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	v := r.value
	v.KernelRunning = running
	if users < 0 {
		users = 0
	}
	v.UserCount = users
	v.ReceivedRevision = clone(v.ReceivedRevision)
	v.AppliedRevision = clone(v.AppliedRevision)
	v.ReceivedAt = clone(v.ReceivedAt)
	v.ValidatedAt = clone(v.ValidatedAt)
	v.AppliedAt = clone(v.AppliedAt)
	v.FailedAt = clone(v.FailedAt)
	v.ErrorCode = clone(v.ErrorCode)
	return v
}
func equalRevision(a, b *string) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

type MachineRecorder struct {
	mu         sync.Mutex
	instanceID string
	sequence   uint64
}

func NewMachine() *MachineRecorder {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil
	}
	return &MachineRecorder{instanceID: hex.EncodeToString(id[:])}
}
func (r *MachineRecorder) Sample(control Control, receipts []Receipt) *Envelope {
	if r == nil || len(receipts) > 1024 {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sequence >= MaxInteger {
		return nil
	}
	r.sequence++
	if receipts == nil {
		receipts = []Receipt{}
	}
	return &Envelope{SchemaVersion: 1, InstanceID: r.instanceID, Sequence: r.sequence, SampledAt: nowSeconds(), Control: control, ConfigReceipts: receipts}
}
