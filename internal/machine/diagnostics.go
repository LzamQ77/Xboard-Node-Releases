package machine

import (
	"sort"
	"time"

	"github.com/cedar2025/xboard-node/internal/diagnostics"
	"github.com/cedar2025/xboard-node/internal/service"
)

type nodeDiagnostic struct {
	receipt  *diagnostics.ReceiptRecorder
	service  *service.Service
	eligible bool
}

// controlDiagnostics observes each independently owned service without holding
// the orchestrator lock while consulting a kernel or receipt collector.
func (o *Orchestrator) controlDiagnostics() *diagnostics.Envelope {
	o.mu.Lock()
	rows := make(map[int]nodeDiagnostic, len(o.nodeDiagnostics))
	for id, row := range o.nodeDiagnostics {
		if _, assigned := o.nodeStates[id]; assigned && row.eligible {
			rows[id] = *row
		}
	}
	ws := o.ws
	if ws == nil {
		ws = o.pendingWS
	}
	policyKnown, enabled := o.wsPolicyKnown, o.wsPolicyEnabled
	o.mu.Unlock()
	receiptRows := make([]diagnostics.Receipt, 0, len(rows))
	ids := make([]int, 0, len(rows))
	for id := range rows {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	for _, id := range ids {
		row := rows[id]
		if row.service != nil {
			if receipt := row.service.ConfigReceiptSnapshot(); receipt != nil {
				receiptRows = append(receiptRows, *receipt)
				continue
			}
		}
		receiptRows = append(receiptRows, row.receipt.Snapshot(false, 0))
	}
	state := diagnostics.WS{Enabled: enabled}
	if ws != nil {
		state = ws.Diagnostics()
		state.Enabled = true
	}
	fallback := diagnostics.RestFallback{}
	var after time.Time
	if ws != nil && state.AuthenticatedAt != nil && !(policyKnown && !enabled) {
		after = ws.LastAuthenticatedClose()
	}
	if !state.Connected && o.client.RESTControlUsedAfter(after) {
		reason := "ws_unavailable"
		if policyKnown && !enabled {
			reason = "ws_disabled"
		} else if state.AuthenticatedAt != nil {
			reason = "ws_disconnected"
		}
		fallback.Active = true
		fallback.Reason = &reason
	}
	return o.diagnostics.Sample(diagnostics.Control{HTTP: o.client.HTTPDiagnostics(), WS: state, RestFallback: fallback}, receiptRows)
}
