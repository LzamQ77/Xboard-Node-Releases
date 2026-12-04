// Package machine implements the machine-mode orchestrator that dynamically
// discovers nodes from the panel's machine API and manages their lifecycles.
package machine

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/diagnostics"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/monitor"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/cedar2025/xboard-node/internal/panel"
	"github.com/cedar2025/xboard-node/internal/probe"
	"github.com/cedar2025/xboard-node/internal/service"
)

// nodeHandle tracks a running node service.
type nodeHandle struct {
	cancel    context.CancelFunc
	done      chan struct{}
	mailbox   *controlplane.NodeMailbox
	kernelCfg config.KernelConfig
}

// BuildInfo is taken from the running xboard-node binary, rather than the
// installer metadata (which can describe a different binary after upgrades).
type BuildInfo struct {
	Version   string
	BuildTime string
}

// Orchestrator manages all nodes bound to a panel machine. It:
//   - discovers nodes via GET /machine/nodes
//   - starts / stops Service instances as nodes are added / removed
//   - maintains a shared WS connection that demuxes events by node_id
//   - reports machine-level load via POST /machine/status
type Orchestrator struct {
	diagnostics     *diagnostics.MachineRecorder
	nodeDiagnostics map[int]*nodeDiagnostic
	wsPolicyKnown   bool
	wsPolicyEnabled bool
	cfg             *config.Config
	client          *panel.Client // machine-level client (no node_id)
	agent           panel.MachineAgent

	mu         sync.Mutex
	nodes      map[int]*nodeHandle             // node_id → active handle
	nodeStates map[int]panel.MachineNodeStatus // discovered nodes, including failed services
	// Serialize periodic discovery with immediate sync.nodes refreshes.
	discoveryMu sync.Mutex

	// Per-node mailbox keyed by node_id. Shared WS events are aggregated here
	// and each node service drains the latest state when ready.
	eventsMu  sync.RWMutex
	mailboxes map[int]*controlplane.NodeMailbox
	statuses  map[int]chan<- controlplane.StatusChange

	// Shared WS client (nil when WS is disabled).
	ws            *panel.WSClient
	wsURL         string
	wsCancel      context.CancelFunc
	pendingWS     *panel.WSClient
	pendingWSURL  string
	pendingCancel context.CancelFunc

	// runCtx is stored from Run() so that onWSEvent can trigger rediscover
	// for sync.nodes events without blocking the main loop.
	runCtx context.Context

	pullInterval time.Duration
	pushInterval time.Duration
}

// New creates a machine orchestrator from the given config and binary build.
func New(cfg *config.Config, build BuildInfo) *Orchestrator {
	panelCfg := config.PanelConfig{
		URL:       cfg.Panel.URL,
		Token:     cfg.Machine.Token,
		MachineID: cfg.Machine.MachineID,
	}
	return &Orchestrator{
		cfg:         cfg,
		diagnostics: diagnostics.NewMachine(), nodeDiagnostics: make(map[int]*nodeDiagnostic),
		client: panel.NewClient(panelCfg),
		agent: panel.MachineAgent{
			Version:    cleanMetadata(build.Version, 64),
			BuildTime:  cleanMetadata(build.BuildTime, 64),
			InstanceID: cleanMetadata(cfg.InstanceID, 128),
		},
		nodes:      make(map[int]*nodeHandle),
		nodeStates: make(map[int]panel.MachineNodeStatus),
		mailboxes:  make(map[int]*controlplane.NodeMailbox),
		statuses:   make(map[int]chan<- controlplane.StatusChange),
	}
}

// Run is the main loop. It blocks until ctx is cancelled.
func (o *Orchestrator) Run(ctx context.Context) error {
	o.runCtx = ctx
	// Probe configuration, collection and delivery are independent of discovery,
	// heartbeat and proxy lifecycle. Cancellation follows normal machine shutdown.
	probeCtx, stopProbe := context.WithCancel(ctx)
	defer stopProbe()
	go probe.NewScheduler(o.client).Run(probeCtx)
	nodesResp, err := o.client.GetMachineNodes()
	if err != nil {
		return fmt.Errorf("initial node discovery: %w", err)
	}

	o.applyIntervals(nodesResp.BaseConfig)
	nlog.Core().Info(fmt.Sprintf("machine %d: discovered %d nodes",
		o.cfg.Machine.MachineID, len(nodesResp.Nodes)))

	// Start machine-level WS as early as possible so sync.nodes can reach an
	// empty machine before the first node is attached.
	o.refreshWS(ctx)

	// Start initial nodes.
	for _, n := range nodesResp.Nodes {
		o.startNode(ctx, n)
	}

	discoveryTicker := time.NewTicker(o.pullInterval)
	statusTicker := time.NewTicker(o.pushInterval)
	defer discoveryTicker.Stop()
	defer statusTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			o.stopAll()
			return nil

		case <-discoveryTicker.C:
			o.rediscover(ctx)

		case <-statusTicker.C:
			o.reportMachineStatus()
		}
	}
}

// ─── Node lifecycle ──────────────────────────────────────────────────────

func (o *Orchestrator) startNode(ctx context.Context, mn panel.MachineNode) {
	nodeCfg := o.cfg.ExpandMachineNode(mn.ID, mn.Type)
	o.mu.Lock()
	if o.nodeDiagnostics == nil {
		o.nodeDiagnostics = make(map[int]*nodeDiagnostic)
	}
	observation := o.nodeDiagnostics[mn.ID]
	if observation == nil {
		observation = &nodeDiagnostic{receipt: diagnostics.NewReceipt(mn.ID)}
		o.nodeDiagnostics[mn.ID] = observation
	}
	observation.eligible = mn.ParentID == 0
	if _, exists := o.nodes[mn.ID]; exists {
		o.mu.Unlock()
		return
	}
	// Keep the previous safe failure reason visible while a retry is starting.
	// It is cleared only after the new Service enters its event loop.
	status := o.nodeStates[mn.ID]
	status.ID = mn.ID
	status.State = "starting"
	status.Kernel = cleanMetadata(nodeCfg.Kernel.Type, 64)
	o.nodeStates[mn.ID] = status

	nodeCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	mb := controlplane.NewNodeMailbox()
	handle := &nodeHandle{cancel: cancel, done: done, mailbox: mb, kernelCfg: nodeCfg.Kernel}
	o.nodes[mn.ID] = handle
	o.mu.Unlock()

	o.eventsMu.Lock()
	o.mailboxes[mn.ID] = mb
	o.eventsMu.Unlock()

	perNodeClient := o.client.ForNode(mn.ID)

	// Pre-fetch node config to detect transport-based kernel requirements.
	// If the transport (e.g. xhttp) is incompatible with the configured kernel
	// (e.g. singbox), auto-switch to the required kernel for this node.
	if cfgSnapshot, err := perNodeClient.GetConfig(); err == nil && cfgSnapshot != nil {
		if resolved := model.ResolveKernelForTransport(cfgSnapshot.Network, nodeCfg.Kernel.Type); resolved != nodeCfg.Kernel.Type {
			nlog.Core().Info(fmt.Sprintf("machine: auto-switching kernel for node %d (%s→%s, transport=%s)",
				mn.ID, nodeCfg.Kernel.Type, resolved, cfgSnapshot.Network))
			nodeCfg.Kernel.Type = resolved
		}
	}
	o.mu.Lock()
	handle.kernelCfg = nodeCfg.Kernel
	status = o.nodeStates[mn.ID]
	status.Kernel = cleanMetadata(nodeCfg.Kernel.Type, 64)
	o.nodeStates[mn.ID] = status
	o.mu.Unlock()
	// Reset cached ETag so the subsequent GetConfig in Initial() gets a full response.
	perNodeClient.ResetConfigETag()

	// The adapter resolves the shared connection on every call so a WebSocket
	// discovered after node startup also becomes available to this service.
	push := &machineNodePush{nodeID: mn.ID, orchestrator: o}

	// The registerFn is called by MachinePanelControlPlane.Initial() to expose
	// the node mailbox + status channel to the Service.
	nodeID := mn.ID
	registerFn := func(st chan<- controlplane.StatusChange) *controlplane.NodeMailbox {
		o.registerNode(nodeID, st)
		return mb
	}

	cp := controlplane.NewMachinePanelControlPlane(perNodeClient, nodeCfg.Kernel, push, registerFn)
	cp.SetConfigReceipt(observation.receipt)
	svc := service.NewWithControlPlane(nodeCfg, cp)
	o.mu.Lock()
	observation.service = svc
	o.mu.Unlock()

	nlog.Core().Info(fmt.Sprintf("machine: starting node %d (%s/%s)",
		mn.ID, mn.Type, mn.Name))

	go func() {
		defer close(done)
		defer o.unregisterNode(mn.ID, handle)
		err := svc.RunWithReady(nodeCtx, func() {
			o.setNodeState(mn.ID, handle, "running", "")
		})
		if nodeCtx.Err() == nil {
			o.setNodeState(mn.ID, handle, "failed", safeNodeError(err))
		}
		if err != nil && nodeCtx.Err() == nil {
			nlog.Core().Error("machine node exited with error",
				"node_id", mn.ID, "error", err)
		}
	}()
}

func (o *Orchestrator) stopNode(nodeID int) {
	o.mu.Lock()
	h, ok := o.nodes[nodeID]
	if !ok {
		o.mu.Unlock()
		return
	}
	o.mu.Unlock()

	nlog.Core().Info(fmt.Sprintf("machine: stopping node %d", nodeID))
	h.cancel()
	<-h.done
	o.mu.Lock()
	delete(o.nodeStates, nodeID)
	delete(o.nodeDiagnostics, nodeID)
	o.mu.Unlock()
}

func (o *Orchestrator) stopAll() {
	o.mu.Lock()
	handles := make(map[int]*nodeHandle, len(o.nodes))
	for id, h := range o.nodes {
		handles[id] = h
	}
	o.mu.Unlock()

	for id, h := range handles {
		nlog.Core().Info(fmt.Sprintf("machine: stopping node %d", id))
		h.cancel()
	}
	for _, h := range handles {
		<-h.done
	}

	o.mu.Lock()
	wsCancel := o.wsCancel
	pendingCancel := o.pendingCancel
	o.mu.Unlock()
	if wsCancel != nil {
		wsCancel()
	}
	if pendingCancel != nil {
		pendingCancel()
	}
}

// ─── Node discovery ──────────────────────────────────────────────────────

func (o *Orchestrator) rediscover(ctx context.Context) {
	o.discoveryMu.Lock()
	defer o.discoveryMu.Unlock()
	nodesResp, err := o.client.GetMachineNodes()
	if err != nil {
		nlog.Core().Warn("machine node discovery failed", "error", err)
		// WebSocket recovery is independent of node-list discovery.
		o.refreshWS(ctx)
		return
	}

	wanted := make(map[int]panel.MachineNode, len(nodesResp.Nodes))
	for _, n := range nodesResp.Nodes {
		wanted[n.ID] = n
	}

	o.mu.Lock()
	var toRemove []int
	for id := range o.nodes {
		if _, ok := wanted[id]; !ok {
			toRemove = append(toRemove, id)
		}
	}
	o.mu.Unlock()

	for _, id := range toRemove {
		o.stopNode(id)
	}
	// Failed services have no active handle, but their last failure must also
	// disappear once the panel no longer assigns that node to this machine.
	o.mu.Lock()
	for id := range o.nodeStates {
		if _, ok := wanted[id]; !ok {
			delete(o.nodeStates, id)
			delete(o.nodeDiagnostics, id)
		}
	}
	o.mu.Unlock()

	for _, n := range nodesResp.Nodes {
		o.startNode(ctx, n) // no-op if already running
	}
	// Retry failed startup handshakes after nodes have been reconciled so
	// a slow handshake cannot delay node removal or restart.
	o.refreshWS(ctx)
}

// ─── Machine status reporting ────────────────────────────────────────────

func (o *Orchestrator) reportMachineStatus() {
	s := monitor.Collect()
	o.mu.Lock()
	nodes := make([]panel.MachineNodeStatus, 0, len(o.nodeStates))
	for _, state := range o.nodeStates {
		nodes = append(nodes, state)
	}
	o.mu.Unlock()
	if len(nodes) > 1024 {
		// A partial node list would wrongly hide the omitted services on the
		// panel. Keep reporting resource load and mark the node extension absent.
		nlog.Core().Warn("machine has more than 1024 nodes; omitting node status extension", "count", len(nodes))
		nodes = nil
	} else {
		sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	}
	if err := o.client.ReportMachineStatus(
		s.CPU,
		[2]uint64{s.MemTotal, s.MemUsed},
		[2]uint64{s.SwapTotal, s.SwapUsed},
		[2]uint64{s.DiskTotal, s.DiskUsed},
		s.NetInSpeed, s.NetOutSpeed,
		&o.agent, nodes, o.controlDiagnostics(),
	); err != nil {
		nlog.Core().Warn("machine status report failed", "error", err)
	}
}

func (o *Orchestrator) setNodeState(nodeID int, handle *nodeHandle, state, lastError string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.nodes[nodeID] != handle {
		return
	}
	status := o.nodeStates[nodeID]
	status.State = state
	status.LastError = lastError
	o.nodeStates[nodeID] = status
}

// Only fixed, bounded error categories leave the machine. Raw startup errors
// can contain panel response bodies, URLs, credentials, or kernel configuration.
func safeNodeError(err error) string {
	if err == nil {
		return "node service stopped unexpectedly"
	}
	message := err.Error()
	switch {
	case strings.HasPrefix(message, "cert manager:"):
		return "certificate setup failed"
	case strings.HasPrefix(message, "initial setup: start kernel"):
		return "kernel startup failed"
	case strings.HasPrefix(message, "initial setup:"):
		return "initial setup failed"
	default:
		return "node service exited unexpectedly"
	}
}

func cleanMetadata(raw string, maxBytes int) string {
	var out strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		if !unicode.IsPrint(r) {
			continue
		}
		if out.Len()+utf8.RuneLen(r) > maxBytes {
			break
		}
		out.WriteRune(r)
	}
	return out.String()
}

// ─── WS mux ─────────────────────────────────────────────────────────────

func (o *Orchestrator) refreshWS(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	hs, err := o.client.Handshake()
	if err != nil {
		nlog.Core().Warn("machine ws handshake failed, keeping current transport", "error", err)
		return
	}
	if ctx.Err() != nil {
		return
	}
	o.mu.Lock()
	o.wsPolicyKnown = true
	o.wsPolicyEnabled = hs.WebSocket.Enabled
	if hs.WebSocket.Configured != nil {
		o.wsPolicyEnabled = *hs.WebSocket.Configured
	}
	o.mu.Unlock()
	// On newer panels, configured reports the admin switch independently of
	// worker availability. A missing worker heartbeat must not tear down a
	// healthy socket. Older panels omit configured, so retain their original
	// enabled=false behavior (which also covers an explicit admin disable).
	if hs.WebSocket.Configured != nil && *hs.WebSocket.Configured && !hs.WebSocket.Enabled {
		return
	}
	desiredURL := ""
	if hs.WebSocket.Enabled && (hs.WebSocket.Configured == nil || *hs.WebSocket.Configured) {
		desiredURL = hs.WebSocket.WSURL
		if desiredURL == "" {
			nlog.Core().Warn("machine: enabled ws handshake missing URL; keeping current transport")
			return
		}
	}

	o.mu.Lock()
	if desiredURL == "" {
		if o.pendingCancel != nil {
			o.pendingCancel()
		}
		o.pendingWS, o.pendingWSURL, o.pendingCancel = nil, "", nil
		if o.wsCancel != nil {
			o.wsCancel()
		}
		if o.ws != nil {
			o.onWSStatus(panel.WSStatusChange{Connected: false})
		}
		o.ws, o.wsURL, o.wsCancel = nil, "", nil
		o.mu.Unlock()
		nlog.Core().Info("machine: ws disabled by panel, REST only")
		return
	}
	if o.pendingWSURL == desiredURL || (o.wsURL == desiredURL && o.ws != nil) {
		if o.wsURL == desiredURL && o.pendingCancel != nil {
			o.pendingCancel()
			o.pendingWS, o.pendingWSURL, o.pendingCancel = nil, "", nil
		}
		o.mu.Unlock()
		return
	}
	if o.pendingCancel != nil {
		o.pendingCancel()
	}
	o.pendingWS, o.pendingWSURL, o.pendingCancel = nil, "", nil

	wsCfg := panel.WSClientConfig{
		StatusInterval:   time.Duration(o.cfg.WS.StatusInterval) * time.Second,
		HandshakeTimeout: time.Duration(o.cfg.WS.HandshakeTimeout) * time.Second,
		BackoffInitial:   time.Duration(o.cfg.WS.BackoffInitial) * time.Second,
		BackoffMax:       time.Duration(o.cfg.WS.BackoffMax) * time.Second,
		MachineID:        o.cfg.Machine.MachineID,
	}

	var ws *panel.WSClient
	ws = panel.NewWSClient(
		desiredURL,
		o.cfg.Machine.Token,
		0, // no single node_id
		wsCfg,
		func(event panel.WSEvent) { o.onWSEventFrom(ws, event) },
		func(status panel.WSStatusChange) { o.onWSStatusFrom(ws, status) },
		nil, // per-node status is sent via machineNodePush
	)

	wsCtx, wsCancel := context.WithCancel(ctx)
	o.pendingWS = ws
	o.pendingWSURL = desiredURL
	o.pendingCancel = wsCancel
	o.mu.Unlock()
	go ws.Run(wsCtx)

	nlog.Core().Info("machine: ws candidate started")
}

// onWSEvent routes a WS event to the correct node's channel.
// sync.nodes is a machine-level event that triggers immediate rediscovery.
func (o *Orchestrator) onWSEvent(event panel.WSEvent) {
	o.onWSEventFrom(nil, event)
}

func (o *Orchestrator) onWSEventFrom(source *panel.WSClient, event panel.WSEvent) {
	// sync.nodes is a machine-level event, not per-node
	if event.Type == panel.WSEventSyncNodes {
		o.mu.Lock()
		current := source == nil || o.ws == source
		o.mu.Unlock()
		if !current {
			return
		}
		nlog.Core().Info("machine received sync.nodes, triggering immediate rediscovery")
		go o.rediscover(o.runCtx)
		return
	}

	nodeID := event.NodeID
	if nodeID == 0 {
		nlog.Core().Debug("machine ws event missing node_id, dropping", "type", event.Type)
		return
	}

	o.mu.Lock()
	if source != nil && o.ws != source {
		o.mu.Unlock()
		return
	}
	handle := o.nodes[nodeID]
	var kernelCfg config.KernelConfig
	if handle != nil {
		kernelCfg = handle.kernelCfg
	}
	o.mu.Unlock()
	if handle == nil {
		nlog.Core().Debug("machine ws event for unknown node", "node_id", nodeID, "type", event.Type)
		return
	}
	translated, err := controlplane.TranslateWSEvent(event, kernelCfg)
	if err != nil {
		nlog.Core().Warn("machine ws event translation failed",
			"type", event.Type, "node_id", nodeID, "error", err)
		if translated.ConfigAttempt == nil {
			return
		}
	}

	o.eventsMu.RLock()
	mailbox, ok := o.mailboxes[nodeID]
	o.eventsMu.RUnlock()
	if !ok {
		nlog.Core().Debug("machine ws event for unknown node", "node_id", nodeID, "type", event.Type)
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.nodes[nodeID] != handle || (source != nil && o.ws != source) {
		return
	}
	mailbox.Apply(translated)
}

// onWSStatus broadcasts WS connectivity changes to all registered nodes.
func (o *Orchestrator) onWSStatus(status panel.WSStatusChange) {
	change := controlplane.StatusChange{Connected: status.Connected}
	o.eventsMu.RLock()
	defer o.eventsMu.RUnlock()
	for _, ch := range o.statuses {
		select {
		case ch <- change:
		default:
		}
	}
}

func (o *Orchestrator) onWSStatusFrom(source *panel.WSClient, status panel.WSStatusChange) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.pendingWS == source {
		if !status.Connected {
			return
		}
		if o.wsCancel != nil {
			o.wsCancel()
		}
		o.ws, o.wsURL, o.wsCancel = source, o.pendingWSURL, o.pendingCancel
		o.pendingWS, o.pendingWSURL, o.pendingCancel = nil, "", nil
		o.onWSStatus(status)
		return
	}
	if o.ws == source {
		o.onWSStatus(status)
	}
}

func (o *Orchestrator) registerNode(nodeID int, st chan<- controlplane.StatusChange) {
	o.eventsMu.Lock()
	o.statuses[nodeID] = st
	o.eventsMu.Unlock()
}

func (o *Orchestrator) unregisterNode(nodeID int, handle *nodeHandle) {
	o.mu.Lock()
	if o.nodes[nodeID] != handle {
		o.mu.Unlock()
		return
	}
	delete(o.nodes, nodeID)
	o.mu.Unlock()
	o.eventsMu.Lock()
	if o.mailboxes[nodeID] == handle.mailbox {
		delete(o.mailboxes, nodeID)
		delete(o.statuses, nodeID)
	}
	o.eventsMu.Unlock()
}

func (o *Orchestrator) applyIntervals(bc panel.MachineBaseConfig) {
	o.pullInterval = time.Duration(bc.PullInterval) * time.Second
	if o.pullInterval < 30*time.Second {
		o.pullInterval = 60 * time.Second
	}
	o.pushInterval = time.Duration(bc.PushInterval) * time.Second
	if o.pushInterval < 10*time.Second {
		o.pushInterval = 60 * time.Second
	}
}

// ─── Virtual PushClient ─────────────────────────────────────────────────

// machineNodePush implements controlplane.PushClient for a single node
// backed by the shared machine WS connection. Events are routed by the
// WS mux directly to the Service's channels; this adapter only provides
// connectivity status and send capabilities.
type machineNodePush struct {
	nodeID       int
	orchestrator *Orchestrator
}

func (p *machineNodePush) Run(ctx context.Context) {
	// The shared WS mux pushes events into our channels; we just wait.
	<-ctx.Done()
}

func (p *machineNodePush) IsConnected() bool {
	p.orchestrator.mu.Lock()
	ws := p.orchestrator.ws
	p.orchestrator.mu.Unlock()
	return ws != nil && ws.IsConnected()
}

func (p *machineNodePush) SendDeviceReport(devices map[int][]string) {
	p.orchestrator.mu.Lock()
	ws := p.orchestrator.ws
	p.orchestrator.mu.Unlock()
	if ws == nil {
		return
	}
	payload := map[string]interface{}{
		"node_id": p.nodeID,
	}
	// Flatten into the standard format with node_id wrapper.
	strDevices := make(map[string][]string, len(devices))
	for uid, ips := range devices {
		strDevices[fmt.Sprintf("%d", uid)] = ips
	}
	payload["devices"] = strDevices
	data, _ := json.Marshal(payload)
	ws.SendRaw(panel.WSEventReportDevices, data)
}
