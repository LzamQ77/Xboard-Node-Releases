package service

import (
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/diagnostics"
	"github.com/cedar2025/xboard-node/internal/model"
)

// ConfigReceiptSnapshot observes real kernel state independently of service liveness.
func (s *Service) ConfigReceiptSnapshot() *diagnostics.Receipt {
	if s.receipt == nil {
		return nil
	}
	s.metricsMu.RLock()
	users := len(s.lastUsers)
	s.metricsMu.RUnlock()
	value := s.receipt.Snapshot(s.kernel.IsRunning(), users)
	return &value
}
func (s *Service) receiveConfig(attempt *controlplane.ConfigAttempt, cfg *model.NodeSpec) bool {
	if s.receipt == nil {
		return attempt == nil || attempt.ErrorCode == ""
	}
	if attempt == nil && cfg != nil {
		attempt = &controlplane.ConfigAttempt{Revision: cfg.ConfigRevision, ReceivedAt: cfg.ConfigReceivedAt}
	}
	if attempt == nil {
		return true
	}
	s.receipt.Receive(attempt.Revision, attempt.ReceivedAt)
	s.certApplyFailed = false
	if attempt.ErrorCode != "" {
		s.receipt.Fail(attempt.ErrorCode)
		return false
	}
	return true
}
func (s *Service) validateReceipt(cfg *model.NodeSpec) bool {
	if err := validateNodeRuntime(s.cfg, s.kernel.Protocols(), cfg, s.cert.TLSCert()); err != nil {
		code := "invalid_config"
		if cfg != nil && !containsString(s.kernel.Protocols(), cfg.Protocol) {
			code = "unsupported_protocol"
		} else if cfg != nil && (validateTLSRequirements(cfg, s.cert.TLSCert(), cfgKernelType(s.cfg)) != nil || validateRuntimeCertConfig(cfg) != nil) {
			code = "certificate_error"
		}
		s.receipt.Fail(code)
		return false
	}
	s.receipt.Validate()
	return true
}
func (s *Service) markConfigApplied(cfg *model.NodeSpec) {
	if s.receipt == nil || cfg == nil {
		return
	}
	if s.certApplyFailed {
		s.receipt.Fail("certificate_error")
		return
	}
	s.receipt.Applied(cfg.ConfigRevision)
}
func (s *Service) confirmUnchangedConfig(cfg *model.NodeSpec) {
	if s.receipt == nil || cfg == nil {
		return
	}
	// Preserve the latest desired metadata for a later real Start, while the
	// last successful runtime configuration remains an independent observation.
	s.metricsMu.Lock()
	s.lastConfig = cfg
	s.metricsMu.Unlock()
	if s.appliedState.Config != nil && computeConfigHash(s.appliedState.Config) == computeConfigHash(cfg) {
		s.receipt.ConfirmApplied(cfg.ConfigRevision)
	}
}
