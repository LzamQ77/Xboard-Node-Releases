package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/cert"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/limiter"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/tracker"
	"golang.org/x/time/rate"
)

type fakeKernel struct {
	running bool

	startErr    error
	updateErr   error
	addErr      error
	reloadErr   error
	traffic     map[int][2]int64
	stopTraffic map[int][2]int64

	startCalls  int
	updateCalls int
	addCalls    int
	removeCalls int

	onUpdateUsers func([]model.UserSpec)
	onAddUsers    func([]model.UserSpec)
	onRemoveUsers func([]model.UserSpec)

	speedLimitFunc  func(string) *rate.Limiter
	deviceLimitFunc func(string) (int, bool)
}

func (f *fakeKernel) Name() string                      { return "fake" }
func (f *fakeKernel) Protocols() []string               { return []string{"vless"} }
func (f *fakeKernel) Capabilities() kernel.Capabilities { return kernel.Capabilities{} }
func (f *fakeKernel) Start(nodeConfig *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	_, _, _ = nodeConfig, users, tls
	f.startCalls++
	if f.startErr != nil {
		return f.startErr
	}
	f.running = true
	return nil
}
func (f *fakeKernel) Stop() {
	if f.stopTraffic != nil {
		f.traffic = f.stopTraffic
	}
	f.running = false
}
func (f *fakeKernel) IsRunning() bool { return f.running }
func (f *fakeKernel) Reload(nodeConfig *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	_, _, _ = nodeConfig, users, tls
	return f.reloadErr
}
func (f *fakeKernel) AddUsers(users []model.UserSpec) (int, error) {
	f.addCalls++
	if f.onAddUsers != nil {
		f.onAddUsers(users)
	}
	if f.addErr != nil {
		return 0, f.addErr
	}
	return len(users), nil
}
func (f *fakeKernel) RemoveUsers(users []model.UserSpec) (int, error) {
	f.removeCalls++
	if f.onRemoveUsers != nil {
		f.onRemoveUsers(users)
	}
	return len(users), nil
}
func (f *fakeKernel) UpdateUsers(users []model.UserSpec) (int, int, error) {
	f.updateCalls++
	if f.onUpdateUsers != nil {
		f.onUpdateUsers(users)
	}
	if f.updateErr != nil {
		return 0, 0, f.updateErr
	}
	return len(users), 0, nil
}
func (f *fakeKernel) GetUserTraffic(ctx context.Context) (map[int][2]int64, map[int]map[string]bool, int, error) {
	_ = ctx
	return f.traffic, nil, 0, nil
}

type recordingControlPlane struct {
	bootstrap   controlplane.Bootstrap
	pollErr     error
	pollResult  controlplane.Snapshot
	pollStarted chan struct{}
	pollRelease <-chan struct{}
	commits     int
	userCommits int
	reports     []controlplane.ReportPayload
}

type blockingReportControlPlane struct {
	*recordingControlPlane
	started chan struct{}
	release chan struct{}
	calls   int
}

func (p *blockingReportControlPlane) Report(payload controlplane.ReportPayload) error {
	p.calls++
	if p.calls == 1 {
		close(p.started)
		<-p.release
		return errors.New("first report failed")
	}
	p.reports = append(p.reports, payload)
	return nil
}

func (p *recordingControlPlane) Initial(context.Context, func() map[string]interface{}, chan<- controlplane.Event, chan<- controlplane.StatusChange) (controlplane.Bootstrap, error) {
	return p.bootstrap, nil
}
func (p *recordingControlPlane) Poll(ctx context.Context) (controlplane.Snapshot, error) {
	if p.pollStarted != nil {
		p.pollStarted <- struct{}{}
	}
	if p.pollRelease != nil {
		select {
		case <-p.pollRelease:
		case <-ctx.Done():
			return controlplane.Snapshot{}, ctx.Err()
		}
	}
	return p.pollResult, p.pollErr
}
func (p *recordingControlPlane) Discover(context.Context, func() map[string]interface{}, chan<- controlplane.Event, chan<- controlplane.StatusChange) (controlplane.PushClient, error) {
	return nil, nil
}
func (p *recordingControlPlane) Metrics() controlplane.APIMetrics { return controlplane.APIMetrics{} }
func (p *recordingControlPlane) SupportsPolling() bool            { return true }
func (p *recordingControlPlane) SupportsDiscovery() bool          { return false }
func (p *recordingControlPlane) SupportsReporting() bool          { return true }
func (p *recordingControlPlane) SupportsDeviceReports() bool      { return false }
func (p *recordingControlPlane) Report(payload controlplane.ReportPayload) error {
	p.reports = append(p.reports, payload)
	return nil
}
func (p *recordingControlPlane) ReportDevices(controlplane.PushClient, map[int][]string) {}
func (p *recordingControlPlane) CommitConfigETag()                                       { p.commits++ }
func (p *recordingControlPlane) CommitUsersETag()                                        { p.userCommits++ }
func (f *fakeKernel) CloseConnection(ctx context.Context, connID string) error {
	_, _ = ctx, connID
	return nil
}
func (f *fakeKernel) CloseUserConnections(ctx context.Context, uuid string) error {
	_, _ = ctx, uuid
	return nil
}
func (f *fakeKernel) SetSpeedLimitFunc(fn func(uuid string) *rate.Limiter) { f.speedLimitFunc = fn }
func (f *fakeKernel) SetDeviceLimitFunc(fn func(uuid string) (int, bool))  { f.deviceLimitFunc = fn }
func (f *fakeKernel) UpdateGlobalDevices(users map[int][]string)           { _ = users }
func (f *fakeKernel) ClearGlobalDevices()                                  {}

func newTestService(k *fakeKernel) *Service {
	sharedLimiter := limiter.New()
	s := &Service{
		kernel:       k,
		limiter:      sharedLimiter,
		speedTracker: limiter.NewSpeedTracker(sharedLimiter),
		cert:         cert.NewManager(config.CertConfig{}),
	}
	k.SetSpeedLimitFunc(s.speedTracker.GetLimiter)
	k.SetDeviceLimitFunc(s.limiter.GetDeviceLimitByUUID)
	return s
}

func TestApplyUserUpdatePreparesLimiterBeforeKernelUpdate(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	oldUsers := []model.UserSpec{{ID: 1, UUID: "uuid-old", SpeedLimit: 4}}
	s.updateUserState(oldUsers)

	newUsers := []model.UserSpec{{ID: 2, UUID: "uuid-new", SpeedLimit: 8}}
	k.onUpdateUsers = func(users []model.UserSpec) {
		if len(users) != 1 || users[0].UUID != "uuid-new" {
			t.Fatalf("unexpected users passed to UpdateUsers: %#v", users)
		}
		if got := k.speedLimitFunc("uuid-new"); got == nil {
			t.Fatal("expected new user's limiter to be visible before kernel UpdateUsers")
		}
	}

	s.applyUserUpdate(context.Background(), newUsers, computeUserHash(newUsers))

	if got := k.updateCalls; got != 1 {
		t.Fatalf("UpdateUsers call count = %d, want 1", got)
	}
	if len(s.lastUsers) != 1 || s.lastUsers[0].UUID != "uuid-new" {
		t.Fatalf("lastUsers = %#v, want new users", s.lastUsers)
	}
	if s.speedTracker.GetLimiter("uuid-new") == nil {
		t.Fatal("expected limiter for new user after successful update")
	}
}

func TestApplyUserUpdateRestoresStateWhenKernelAndRestartFail(t *testing.T) {
	k := &fakeKernel{
		running:   true,
		updateErr: errors.New("update failed"),
		startErr:  errors.New("restart failed"),
	}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	oldUsers := []model.UserSpec{{ID: 1, UUID: "uuid-old", SpeedLimit: 4}}
	s.updateUserState(oldUsers)
	oldHash := s.lastUserHash

	newUsers := []model.UserSpec{{ID: 2, UUID: "uuid-new", SpeedLimit: 8}}
	s.applyUserUpdate(context.Background(), newUsers, computeUserHash(newUsers))

	if got := k.startCalls; got != 1 {
		t.Fatalf("Start call count = %d, want 1", got)
	}
	if len(s.lastUsers) != 1 || s.lastUsers[0].UUID != "uuid-old" {
		t.Fatalf("lastUsers = %#v, want restored old users", s.lastUsers)
	}
	if s.lastUserHash != oldHash {
		t.Fatalf("lastUserHash = %q, want %q", s.lastUserHash, oldHash)
	}
	if s.speedTracker.GetLimiter("uuid-old") == nil {
		t.Fatal("expected old limiter to be restored after rollback")
	}
	if s.speedTracker.GetLimiter("uuid-new") != nil {
		t.Fatal("expected new limiter to be removed after rollback")
	}
}

func TestInitialUserSyncStartsStoppedKernel(t *testing.T) {
	k := &fakeKernel{}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless", ServerPort: 12345}
	users := []model.UserSpec{{ID: 1, UUID: "uuid-new"}}
	s.applyUserUpdate(context.Background(), users, computeUserHash(users))
	if k.startCalls != 1 || k.updateCalls != 0 || !k.running {
		t.Fatalf("first user sync did not start kernel: starts=%d updates=%d running=%v", k.startCalls, k.updateCalls, k.running)
	}
	if len(s.lastUsers) != 1 || s.lastUsers[0].UUID != "uuid-new" {
		t.Fatalf("users not recorded: %#v", s.lastUsers)
	}
}

func TestEmptyUserSyncStopsKernelAndKeepsDrainedTraffic(t *testing.T) {
	k := &fakeKernel{running: true, traffic: map[int][2]int64{1: {10, 0}}, stopTraffic: map[int][2]int64{1: {15, 3}}}
	s := newTestService(k)
	s.tracker = tracker.New()
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "uuid-old"}})
	empty := []model.UserSpec{}
	s.applyUserUpdate(context.Background(), empty, computeUserHash(empty))
	if k.running || len(s.lastUsers) != 0 || k.updateCalls != 0 {
		t.Fatalf("empty user sync was not applied: running=%v users=%#v updates=%d", k.running, s.lastUsers, k.updateCalls)
	}
	if got := s.tracker.FlushTraffic()[1]; got != [2]int64{15, 3} {
		t.Fatalf("drained traffic lost when users became empty: %v", got)
	}
}

func TestConfigUpdateWithoutUsersKeepsDrainedTraffic(t *testing.T) {
	k := &fakeKernel{running: true, stopTraffic: map[int][2]int64{1: {7, 9}}}
	s := newTestService(k)
	s.tracker = tracker.New()
	if !s.applyChanges(context.Background(), true, false) {
		t.Fatal("empty user config update failed")
	}
	if got := s.tracker.FlushTraffic()[1]; got != [2]int64{7, 9} {
		t.Fatalf("drained traffic lost on config update: %v", got)
	}
}

func TestInitialSetupCommitsETagOnlyAfterKernelStarts(t *testing.T) {
	users := []model.UserSpec{{ID: 1, UUID: "uuid-new"}}
	for _, startErr := range []error{nil, errors.New("bind failed")} {
		k := &fakeKernel{startErr: startErr}
		s := newTestService(k)
		s.cfg = &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
		cp := &recordingControlPlane{bootstrap: controlplane.Bootstrap{
			Config: &model.NodeSpec{Protocol: "vless", ServerPort: 12345}, Users: users,
		}}
		s.source = cp
		_ = s.initialSetup(context.Background())
		want := 1
		if startErr != nil {
			want = 0
		}
		if cp.commits != want || cp.userCommits != want {
			t.Fatalf("startErr=%v: ETag commits config=%d users=%d, want %d", startErr, cp.commits, cp.userCommits, want)
		}
	}
}

func TestFailedConfigApplyDoesNotCommitETag(t *testing.T) {
	k := &fakeKernel{running: true, reloadErr: errors.New("reload failed"), startErr: errors.New("restart failed")}
	s := newTestService(k)
	s.cfg = &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	s.lastConfig = &model.NodeSpec{Protocol: "vless", ServerPort: 12345}
	s.lastConfigHash = computeConfigHash(s.lastConfig)
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "uuid-new"}})
	cp := &recordingControlPlane{}
	s.source = cp
	newConfig := &model.NodeSpec{Protocol: "vless", ServerPort: 12346}
	s.applyPullResult(context.Background(), pullResult{config: newConfig, configHash: computeConfigHash(newConfig)})
	if cp.commits != 0 || s.lastConfigHash == computeConfigHash(newConfig) {
		t.Fatalf("failed config was marked accepted: commits=%d hash=%q", cp.commits, s.lastConfigHash)
	}
}

func TestFailedUserApplyDoesNotCommitETag(t *testing.T) {
	k := &fakeKernel{running: true, updateErr: errors.New("update failed"), startErr: errors.New("restart failed")}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless", ServerPort: 12345}
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "uuid-old"}})
	oldHash := s.lastUserHash
	cp := &recordingControlPlane{}
	s.source = cp
	users := []model.UserSpec{{ID: 1, UUID: "uuid-new"}}
	s.applyPullResult(context.Background(), pullResult{users: users, userHash: computeUserHash(users)})
	if cp.userCommits != 0 || s.lastUserHash != oldHash {
		t.Fatalf("failed users were accepted: commits=%d hash=%q", cp.userCommits, s.lastUserHash)
	}
}

func TestSuccessfulUserApplyCommitsETag(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless", ServerPort: 12345}
	cp := &recordingControlPlane{}
	s.source = cp
	users := []model.UserSpec{{ID: 1, UUID: "uuid-new"}}
	s.applyPullResult(context.Background(), pullResult{users: users, userHash: computeUserHash(users)})
	if cp.userCommits != 1 || s.lastUserHash != computeUserHash(users) {
		t.Fatalf("successful user update not accepted: commits=%d hash=%q", cp.userCommits, s.lastUserHash)
	}
}

func TestFailedConfigAndUserApplyRestoresUsersAndETags(t *testing.T) {
	k := &fakeKernel{running: true, reloadErr: errors.New("reload failed"), startErr: errors.New("restart failed")}
	s := newTestService(k)
	s.cfg = &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	s.lastConfig = &model.NodeSpec{Protocol: "vless", ServerPort: 12345}
	s.lastConfigHash = computeConfigHash(s.lastConfig)
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "uuid-old"}})
	oldHash := s.lastUserHash
	cp := &recordingControlPlane{}
	s.source = cp
	config := &model.NodeSpec{Protocol: "vless", ServerPort: 12346}
	users := []model.UserSpec{{ID: 1, UUID: "uuid-new"}}
	s.applyPullResult(context.Background(), pullResult{
		config: config, configHash: computeConfigHash(config),
		users: users, userHash: computeUserHash(users),
	})
	if cp.commits != 0 || cp.userCommits != 0 || s.lastUserHash != oldHash || s.lastUsers[0].UUID != "uuid-old" {
		t.Fatalf("failed snapshot was accepted: configETag=%d usersETag=%d users=%#v", cp.commits, cp.userCommits, s.lastUsers)
	}
}

func TestResyncPendingRetriesWhenPullIsSkippedOrFails(t *testing.T) {
	k := &fakeKernel{}
	s := newTestService(k)
	s.cert = cert.NewManager(config.CertConfig{})
	s.pullResults = make(chan pullResult, 1)
	cp := &recordingControlPlane{pollErr: errors.New("panel unavailable")}
	s.source = cp
	s.wsResyncPending.Store(true)
	s.pullBackoff.onFailure()
	s.pullViaAPIAsync(context.Background())
	if !s.wsResyncPending.Load() {
		t.Fatal("backoff discarded pending WebSocket reconciliation")
	}
	s.pullViaAPIAsync(context.Background())
	deadline := time.After(time.Second)
	for s.pullActive.Load() {
		select {
		case <-deadline:
			t.Fatal("failed pull did not finish")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	if !s.wsResyncPending.Load() {
		t.Fatal("failed pull discarded pending WebSocket reconciliation")
	}
}

func TestReconnectDuringPullSchedulesFreshReconciliation(t *testing.T) {
	s := newTestService(&fakeKernel{})
	s.pullResults = make(chan pullResult, 2)
	release := make(chan struct{})
	cp := &recordingControlPlane{pollStarted: make(chan struct{}, 2), pollRelease: release}
	s.source = cp
	ctx := context.Background()
	s.pullViaAPIAsync(ctx)
	select {
	case <-cp.pollStarted:
	case <-time.After(time.Second):
		t.Fatal("first poll did not start")
	}
	s.handleWSStatus(ctx, controlplane.StatusChange{Connected: true})
	if !s.resyncAfterPull.Load() {
		t.Fatal("reconnect did not schedule a fresh poll")
	}
	close(release)
	var first pullResult
	select {
	case first = <-s.pullResults:
	case <-time.After(time.Second):
		t.Fatal("first poll did not finish")
	}
	if !s.pullActive.Load() {
		t.Fatal("poll became inactive before its snapshot was applied")
	}
	s.applyPullResult(ctx, first)
	select {
	case <-cp.pollStarted:
	case <-time.After(time.Second):
		t.Fatal("fresh reconciliation poll did not start")
	}
	select {
	case second := <-s.pullResults:
		s.applyPullResult(ctx, second)
	case <-time.After(time.Second):
		t.Fatal("fresh reconciliation poll did not finish")
	}
	if s.wsResyncPending.Load() || s.pullActive.Load() {
		t.Fatal("reconciliation did not settle after fresh poll")
	}
}

func TestWebSocketConfigDuringPullDiscardsOlderRESTSnapshot(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.cfg = &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	s.pullResults = make(chan pullResult, 2)
	old := &model.NodeSpec{Protocol: "vless", ServerPort: 12345}
	stale := &model.NodeSpec{Protocol: "vless", ServerPort: 12346}
	fresh := &model.NodeSpec{Protocol: "vless", ServerPort: 12347}
	s.lastConfig = old
	s.lastConfigHash = computeConfigHash(old)
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "uuid-1"}})
	release := make(chan struct{})
	cp := &recordingControlPlane{
		pollResult:  controlplane.Snapshot{Config: stale},
		pollStarted: make(chan struct{}, 2),
		pollRelease: release,
	}
	s.source = cp
	ctx := context.Background()
	s.pullViaAPIAsync(ctx)
	<-cp.pollStarted
	s.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncConfig, Config: fresh})
	if s.lastConfigHash != computeConfigHash(fresh) {
		t.Fatal("WebSocket config was not applied")
	}
	close(release)
	var first pullResult
	select {
	case first = <-s.pullResults:
	case <-time.After(time.Second):
		t.Fatal("stale REST poll did not complete")
	}
	cp.pollResult = controlplane.Snapshot{Config: fresh}
	s.applyPullResult(ctx, first)
	if s.lastConfigHash != computeConfigHash(fresh) || cp.commits != 0 {
		t.Fatalf("stale REST snapshot replaced WS state: hash=%q commits=%d", s.lastConfigHash, cp.commits)
	}
	select {
	case second := <-s.pullResults:
		s.applyPullResult(ctx, second)
	case <-time.After(time.Second):
		t.Fatal("fresh reconciliation did not complete")
	}
	if s.lastConfigHash != computeConfigHash(fresh) {
		t.Fatalf("fresh reconciliation lost WS config: %q", s.lastConfigHash)
	}
}

func TestFailedWebSocketConfigSchedulesRESTReconciliation(t *testing.T) {
	k := &fakeKernel{running: true, reloadErr: errors.New("reload failed"), startErr: errors.New("restart failed")}
	s := newTestService(k)
	s.cfg = &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	s.lastConfig = &model.NodeSpec{Protocol: "vless", ServerPort: 12345}
	s.lastConfigHash = computeConfigHash(s.lastConfig)
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "uuid-1"}})
	s.source = &recordingControlPlane{}
	s.pullBackoff.onFailure() // keep the scheduled pull pending for inspection
	s.handleWSEvent(context.Background(), controlplane.Event{
		Type:   controlplane.EventSyncConfig,
		Config: &model.NodeSpec{Protocol: "vless", ServerPort: 12346},
	})
	if !s.wsResyncPending.Load() {
		t.Fatal("failed WebSocket config apply was not scheduled for REST retry")
	}
}

func TestFailedWebSocketUsersSchedulesRESTReconciliation(t *testing.T) {
	k := &fakeKernel{running: true, updateErr: errors.New("update failed"), startErr: errors.New("restart failed")}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless", ServerPort: 12345}
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "uuid-old"}})
	s.source = &recordingControlPlane{}
	s.pullBackoff.onFailure()
	s.handleWSEvent(context.Background(), controlplane.Event{
		Type:  controlplane.EventSyncUsers,
		Users: []model.UserSpec{{ID: 1, UUID: "uuid-new"}},
	})
	if !s.wsResyncPending.Load() || s.lastUsers[0].UUID != "uuid-old" {
		t.Fatalf("failed WebSocket users not queued for retry or state not restored: pending=%v users=%#v", s.wsResyncPending.Load(), s.lastUsers)
	}
}

func TestDevicePushDoesNotSupersedeRESTSnapshot(t *testing.T) {
	s := newTestService(&fakeKernel{})
	s.pullActive.Store(true)
	s.handleWSEvent(context.Background(), controlplane.Event{
		Type:        controlplane.EventSyncDevices,
		DeviceUsers: map[int][]string{1: {"1.2.3.4"}},
	})
	if s.resyncAfterPull.Load() {
		t.Fatal("device-only push superseded config/user REST snapshot")
	}
}

func TestResyncDuringFailedPullSurvivesBackoff(t *testing.T) {
	s := newTestService(&fakeKernel{})
	s.pullResults = make(chan pullResult, 1)
	release := make(chan struct{})
	cp := &recordingControlPlane{
		pollErr:     errors.New("temporary panel failure"),
		pollStarted: make(chan struct{}, 2),
		pollRelease: release,
	}
	s.source = cp
	ctx := context.Background()
	s.pullViaAPIAsync(ctx)
	<-cp.pollStarted
	s.requestWSResync(ctx, "test")
	close(release)
	deadline := time.After(time.Second)
	for s.pullActive.Load() {
		select {
		case <-deadline:
			t.Fatal("failed poll did not finish")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	if !s.wsResyncPending.Load() {
		t.Fatal("failed in-flight poll discarded later resync")
	}
	s.pullViaAPIAsync(ctx) // skipped by backoff
	if !s.wsResyncPending.Load() {
		t.Fatal("backoff skip discarded later resync")
	}
	cp.pollErr = nil
	s.pullViaAPIAsync(ctx)
	select {
	case result := <-s.pullResults:
		s.applyPullResult(ctx, result)
	case <-time.After(time.Second):
		t.Fatal("retry poll did not finish")
	}
	if s.wsResyncPending.Load() {
		t.Fatal("successful retry left pending reconciliation")
	}
}

func TestShutdownSamplesFinalTrafficBeforeReport(t *testing.T) {
	k := &fakeKernel{running: true, traffic: map[int][2]int64{7: {13, 21}}}
	s := newTestService(k)
	s.tracker = tracker.New()
	cp := &recordingControlPlane{}
	s.source, s.sink = cp, cp
	s.reportShutdown()
	if len(cp.reports) != 1 || cp.reports[0].Traffic[7] != [2]int64{13, 21} {
		t.Fatalf("final kernel counters not reported: %#v", cp.reports)
	}
}

func TestShutdownIncludesTrafficAccruedDuringKernelDrain(t *testing.T) {
	k := &fakeKernel{
		running:     true,
		traffic:     map[int][2]int64{7: {10, 0}},
		stopTraffic: map[int][2]int64{7: {15, 0}},
	}
	s := newTestService(k)
	s.tracker = tracker.New()
	cp := &recordingControlPlane{}
	s.source, s.sink = cp, cp
	s.reportShutdown()
	if len(cp.reports) != 1 || cp.reports[0].Traffic[7] != [2]int64{15, 0} {
		t.Fatalf("drain traffic not included in final report: %#v", cp.reports)
	}
}

func TestShutdownWaitsForFailedAsyncReportBeforeFinalPush(t *testing.T) {
	k := &fakeKernel{running: true, traffic: map[int][2]int64{7: {15, 0}}}
	s := newTestService(k)
	s.tracker = tracker.New()
	s.tracker.Process(map[int][2]int64{7: {10, 0}}, nil, 0)
	cp := &blockingReportControlPlane{
		recordingControlPlane: &recordingControlPlane{},
		started:               make(chan struct{}),
		release:               make(chan struct{}),
	}
	s.source, s.sink = cp, cp
	s.pushReportAsync()
	select {
	case <-cp.started:
	case <-time.After(time.Second):
		t.Fatal("asynchronous report did not start")
	}
	done := make(chan struct{})
	go func() {
		s.reportShutdown()
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("shutdown finished before the in-flight report resolved")
	case <-time.After(20 * time.Millisecond):
	}
	close(cp.release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shutdown did not complete after report failure")
	}
	if len(cp.reports) != 1 || cp.reports[0].Traffic[7] != [2]int64{15, 0} {
		t.Fatalf("restored plus final traffic not reported: %#v", cp.reports)
	}
}

func TestApplyUserDeltaAddPreparesLimiterBeforeKernelUpdate(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	oldUsers := []model.UserSpec{{ID: 1, UUID: "uuid-old", SpeedLimit: 4}}
	s.updateUserState(oldUsers)

	delta := []model.UserSpec{{ID: 2, UUID: "uuid-new", SpeedLimit: 8}}
	k.onAddUsers = func(users []model.UserSpec) {
		if len(users) != 1 || users[0].UUID != "uuid-new" {
			t.Fatalf("unexpected users passed to AddUsers: %#v", users)
		}
		if got := k.speedLimitFunc("uuid-new"); got == nil {
			t.Fatal("expected delta user's limiter to be visible before kernel AddUsers")
		}
	}

	s.applyUserDelta(context.Background(), "add", delta)

	if got := k.addCalls; got != 1 {
		t.Fatalf("AddUsers call count = %d, want 1", got)
	}
	if s.speedTracker.GetLimiter("uuid-new") == nil {
		t.Fatal("expected limiter for delta-added user after successful update")
	}
}

func TestApplyUserDeltaReplacesSingleUserWithoutStoppingKernel(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless", ServerPort: 12345}
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "uuid-old"}})
	s.applyUserDelta(context.Background(), "add", []model.UserSpec{{ID: 1, UUID: "uuid-new"}})
	if k.removeCalls != 0 || k.addCalls != 0 || k.updateCalls != 1 {
		t.Fatalf("expected atomic replacement, got remove=%d add=%d update=%d", k.removeCalls, k.addCalls, k.updateCalls)
	}
	if !k.running || len(s.lastUsers) != 1 || s.lastUsers[0].UUID != "uuid-new" {
		t.Fatalf("replacement did not keep the kernel active: running=%v users=%#v", k.running, s.lastUsers)
	}
}

func TestValidateNodeRuntimeRejectsUnsupportedDNSProvider(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"http"}, &model.NodeSpec{
		Protocol: "http",
		CertConfig: &config.CertConfig{
			CertMode:    "dns",
			DNSProvider: "3123123",
			Domain:      "example.com",
		},
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if err.Error() == "" {
		t.Fatal("expected non-empty error")
	}
	if got := err.Error(); !strings.HasPrefix(got, `unsupported cert_config.dns_provider "3123123" (supported: `) {
		t.Fatalf("unexpected error: %v", got)
	}
}

func TestValidateNodeRuntimeAllowsSelfManagedTLSBeforeFilesExist(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"anytls", "hysteria"}, &model.NodeSpec{
		Protocol: "anytls",
		CertConfig: &config.CertConfig{
			CertMode: "self",
			Domain:   "example.com",
		},
	}, kernel.TLSCert{})
	if err != nil {
		t.Fatalf("expected self-managed TLS config to pass validation, got %v", err)
	}
}

func TestValidateNodeRuntimeAllowsSingboxRealityWithRequiredFields(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"vless"}, &model.NodeSpec{
		Protocol: "vless",
		TLS:      2,
		TLSSettings: map[string]any{
			"private_key": "test-key",
			"server_name": "example.com",
		},
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err != nil {
		t.Fatalf("expected sing-box reality validation to pass, got %v", err)
	}
}

func TestValidateNodeRuntimeRejectsRealityWithoutTLSSettings(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"vless"}, &model.NodeSpec{
		Protocol: "vless",
		TLS:      2,
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if got := err.Error(); got != "reality tls requires tls_settings" {
		t.Fatalf("unexpected error: %v", got)
	}
}

func TestValidateNodeRuntimeRejectsRealityWithoutPrivateKey(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"vless"}, &model.NodeSpec{
		Protocol: "vless",
		TLS:      2,
		TLSSettings: map[string]any{
			"server_name": "example.com",
		},
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if got := err.Error(); got != "reality tls requires tls_settings.private_key" {
		t.Fatalf("unexpected error: %v", got)
	}
}

func TestValidateNodeRuntimeRejectsRealityWithoutServerNameOrDest(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"vless"}, &model.NodeSpec{
		Protocol: "vless",
		TLS:      2,
		TLSSettings: map[string]any{
			"private_key": "test-key",
		},
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if got := err.Error(); got != "reality tls requires tls_settings.server_name or tls_settings.dest" {
		t.Fatalf("unexpected error: %v", got)
	}
}
