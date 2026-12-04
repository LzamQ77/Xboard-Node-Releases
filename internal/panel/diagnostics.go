package panel

import (
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/cedar2025/xboard-node/internal/diagnostics"
)

type diagnosticBody struct {
	io.ReadCloser
	mu       sync.Mutex
	once     sync.Once
	recorder *diagnostics.HTTPRecorder
	status   int
	code     string
}

func (b *diagnosticBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		b.mu.Lock()
		b.code = diagnostics.NetworkError(err)
		b.mu.Unlock()
	}
	return n, err
}
func (b *diagnosticBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() { b.mu.Lock(); code := b.code; b.mu.Unlock(); b.recorder.Observe(b.status, code) })
	return err
}
func markInvalidResponse(resp *http.Response) {
	if body, ok := resp.Body.(*diagnosticBody); ok {
		body.mu.Lock()
		if body.code == "" {
			body.code = "invalid_response"
		}
		body.mu.Unlock()
	}
}
func (c *Client) HTTPDiagnostics() diagnostics.HTTP { return c.controlHTTP.Snapshot() }
func (c *Client) RESTControlUsedAfter(after time.Time) bool {
	return c.controlHTTP.RESTUsedAfter(after)
}
func (c *Client) RESTControlUsed() bool { return c.controlHTTP.RESTUsed() }

// ConfigResponseError carries only safe receipt metadata in addition to the
// existing local error. It is never itself marshalled or sent to the panel.
type ConfigResponseError struct {
	Revision   string
	ReceivedAt int64
	err        error
}

func (e *ConfigResponseError) Error() string { return e.err.Error() }
func (e *ConfigResponseError) Unwrap() error { return e.err }
func invalidConfigResponse(resp *http.Response, revision string, err error) error {
	markInvalidResponse(resp)
	return &ConfigResponseError{Revision: revision, ReceivedAt: time.Now().Unix(), err: err}
}
