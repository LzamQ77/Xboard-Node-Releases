package panel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/cedar2025/xboard-node/internal/probe"
)

var ErrProbeUnsupported = errors.New("panel probe endpoint unavailable")

// ProbeStatusError exposes only a bounded status category, never response
// bodies, URLs, tokens or the authenticated request.
type ProbeStatusError struct{ Status int }

func (e ProbeStatusError) ProbeReportInvalid() bool { return e.Status == 422 }
func (e ProbeStatusError) Error() string            { return "panel probe request rejected" }
func (c *Client) probeRequest(ctx context.Context, path string, payload any) ([]byte, error) {
	if c.machineID <= 0 {
		return nil, ErrProbeUnsupported
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, errors.New("encode probe request")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(encoded))
	if err != nil {
		return nil, errors.New("create probe request")
	}
	req.Header.Set("Content-Type", "application/json")
	// Use a separate client policy: an authenticated POST must never redirect
	// into a network probe target or a different panel URL.
	client := &http.Client{Transport: c.httpClient.Transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("probe request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode == 404 || resp.StatusCode == 405 {
		return nil, ErrProbeUnsupported
	}
	if resp.StatusCode != 200 {
		return nil, ProbeStatusError{resp.StatusCode}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 128*1024+1))
	if err != nil || len(data) > 128*1024 {
		return nil, errors.New("read probe response")
	}
	return data, nil
}
func (c *Client) FetchProbeConfig(ctx context.Context) (probe.Config, error) {
	payload := map[string]any{"machine_id": c.machineID, "token": c.token}
	data, err := c.probeRequest(ctx, "/api/v2/server/machine/probe/config", payload)
	if err != nil {
		return probe.Config{}, err
	}
	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(data, &envelope) != nil {
		return probe.Config{}, errors.New("invalid probe config response")
	}
	return probe.DecodeConfig(envelope.Data)
}
func (c *Client) ReportProbe(ctx context.Context, report probe.Report) error {
	payload := struct {
		probe.Report
		MachineID int    `json:"machine_id"`
		Token     string `json:"token"`
	}{report, c.machineID, c.token}
	data, err := c.probeRequest(ctx, "/api/v2/server/machine/probe/report", payload)
	if err != nil {
		return err
	}
	var response struct {
		Data bool `json:"data"`
	}
	if json.Unmarshal(data, &response) != nil || !response.Data {
		return errors.New("invalid probe report response")
	}
	return nil
}
