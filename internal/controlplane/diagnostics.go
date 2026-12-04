package controlplane

import (
	"errors"
	"time"

	"github.com/cedar2025/xboard-node/internal/diagnostics"
	"github.com/cedar2025/xboard-node/internal/panel"
)

// ConfigAttempt is internal metadata, never a second wire representation. It
// travels with a snapshot so superseded async reads cannot publish stale receipts.
type ConfigAttempt struct {
	Revision   string
	ReceivedAt int64
	ErrorCode  string
}

func AttemptFromConfig(value *panel.NodeConfig) *ConfigAttempt {
	if value == nil {
		return nil
	}
	revision := ""
	if r := diagnostics.Revision(value.ConfigRevision); r != nil {
		revision = *r
	}
	at := value.ConfigReceivedAt
	if at <= 0 {
		at = time.Now().Unix()
	}
	return &ConfigAttempt{Revision: revision, ReceivedAt: at}
}
func AttemptFromError(err error) *ConfigAttempt {
	var failure *panel.ConfigResponseError
	if errors.As(err, &failure) {
		return &ConfigAttempt{Revision: failure.Revision, ReceivedAt: failure.ReceivedAt, ErrorCode: "invalid_config"}
	}
	return nil
}

type ReceiptSource interface {
	ConfigReceipt() *diagnostics.ReceiptRecorder
}

func (p *MachinePanelControlPlane) SetConfigReceipt(value *diagnostics.ReceiptRecorder) {
	p.receipt = value
}
func (p *MachinePanelControlPlane) ConfigReceipt() *diagnostics.ReceiptRecorder { return p.receipt }
