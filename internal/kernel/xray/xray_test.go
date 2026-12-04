package xray

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	appstats "github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common/protocol"
	xrayCore "github.com/xtls/xray-core/core"
	featurebandwidth "github.com/xtls/xray-core/features/bandwidth"
	xraystats "github.com/xtls/xray-core/features/stats"
	"golang.org/x/time/rate"
)

func newStatsManager(t *testing.T) xraystats.Manager {
	t.Helper()
	mgr, err := appstats.NewManager(context.Background(), &appstats.Config{})
	if err != nil {
		t.Fatalf("stats.NewManager() error = %v", err)
	}
	return mgr
}

func mustRegisterCounter(t *testing.T, mgr xraystats.Manager, name string) xraystats.Counter {
	t.Helper()
	counter, err := mgr.RegisterCounter(name)
	if err != nil {
		t.Fatalf("RegisterCounter(%q) error = %v", name, err)
	}
	return counter
}

func counterName(userID int, direction string) string {
	return fmt.Sprintf("user>>>%s>>>traffic>>>%s", userEmail(userID), direction)
}

func newStatsBackedXray(t *testing.T, users []model.UserSpec, ld *LimitDispatcher) (*Xray, xraystats.Manager) {
	t.Helper()
	mgr := newStatsManager(t)
	inst := new(xrayCore.Instance)
	if err := inst.AddFeature(mgr); err != nil {
		t.Fatalf("Instance.AddFeature(stats) error = %v", err)
	}
	x := New(config.KernelConfig{Type: "xray"})
	x.instance = inst
	x.limitDispatcher = ld
	x.users = users
	x.cumTraffic = make(map[int][2]int64)
	x.trackStatsUsersLocked(users)
	x.running.Store(true)
	return x, mgr
}

func TestXrayGetUserTrafficUsesBuiltInStatsAndDispatcherState(t *testing.T) {
	users := []model.UserSpec{
		{ID: 1, UUID: "uuid-1"},
		{ID: 2, UUID: "uuid-2"},
	}

	ld := newTestDispatcher()
	email1 := userEmail(1)
	email2 := userEmail(2)
	ld.UpdateLimits(map[string]int{email1: 1, email2: 2}, nil, nil)
	ld.mu.Lock()
	ld.limitedIPs[email1] = map[string]int{"1.1.1.1": 1}
	ld.mu.Unlock()
	ref := &atomic.Int64{}
	ref.Store(1)
	ic := &ipCounter{}
	ic.ips.Store("2.2.2.2", ref)
	ld.unlimitedIPs.Store(email2, ic)
	ld.connCount.Store(7)

	x, mgr := newStatsBackedXray(t, users, ld)
	up1 := mustRegisterCounter(t, mgr, counterName(1, "uplink"))
	down1 := mustRegisterCounter(t, mgr, counterName(1, "downlink"))
	up2 := mustRegisterCounter(t, mgr, counterName(2, "uplink"))
	down2 := mustRegisterCounter(t, mgr, counterName(2, "downlink"))
	up1.Add(100)
	down1.Add(200)
	up2.Add(50)
	down2.Add(80)

	traffic, aliveIPs, connCount, err := x.GetUserTraffic(context.Background())
	if err != nil {
		t.Fatalf("GetUserTraffic() error = %v", err)
	}
	if connCount != 7 {
		t.Fatalf("connCount = %d, want 7", connCount)
	}
	if got := traffic[1]; got != [2]int64{100, 200} {
		t.Fatalf("traffic[1] = %v, want [100 200]", got)
	}
	if got := traffic[2]; got != [2]int64{50, 80} {
		t.Fatalf("traffic[2] = %v, want [50 80]", got)
	}
	if !aliveIPs[1]["1.1.1.1"] {
		t.Fatal("expected limited-user IP to be reported")
	}
	if !aliveIPs[2]["2.2.2.2"] {
		t.Fatal("expected unlimited-user IP to be reported")
	}

	up1.Add(30)
	down1.Add(40)
	traffic, _, _, err = x.GetUserTraffic(context.Background())
	if err != nil {
		t.Fatalf("second GetUserTraffic() error = %v", err)
	}
	if got := traffic[1]; got != [2]int64{130, 240} {
		t.Fatalf("traffic[1] after second poll = %v, want [130 240]", got)
	}
	if got := traffic[2]; got != [2]int64{50, 80} {
		t.Fatalf("traffic[2] after second poll = %v, want [50 80]", got)
	}
}

func TestXrayStopPreservesFinalTrafficCounters(t *testing.T) {
	user := model.UserSpec{ID: 1, UUID: "uuid-1"}
	x, mgr := newStatsBackedXray(t, []model.UserSpec{user}, newTestDispatcher())
	uplink := mustRegisterCounter(t, mgr, counterName(1, "uplink"))
	downlink := mustRegisterCounter(t, mgr, counterName(1, "downlink"))
	uplink.Add(100)
	downlink.Add(200)
	if _, _, _, err := x.GetUserTraffic(context.Background()); err != nil {
		t.Fatalf("initial traffic sample: %v", err)
	}

	// Bytes accrued after the last periodic sample must remain reportable once
	// Stop has drained and closed the instance.
	uplink.Add(30)
	downlink.Add(40)
	x.Stop()
	got, _, _, err := x.GetUserTraffic(context.Background())
	if err != nil {
		t.Fatalf("final traffic sample: %v", err)
	}
	if want := [2]int64{130, 240}; got[1] != want {
		t.Fatalf("final traffic = %v, want %v", got[1], want)
	}
	got[1] = [2]int64{}
	again, _, _, err := x.GetUserTraffic(context.Background())
	if err != nil || again[1] != [2]int64{130, 240} {
		t.Fatalf("stopped traffic snapshot was mutable: traffic=%v error=%v", again, err)
	}
}

func freeXrayPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return port
}

func TestXrayRestartKeepsOldAndNewTrafficThroughStop(t *testing.T) {
	user := model.UserSpec{ID: 1, UUID: "test-user"}
	x := New(config.KernelConfig{Type: "xray", LogLevel: "error"})
	first := &model.NodeSpec{Protocol: "socks", ListenIP: "127.0.0.1", ServerPort: freeXrayPort(t)}
	if err := x.Start(first, []model.UserSpec{user}, kernel.TLSCert{}); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	t.Cleanup(x.Stop)
	old := x.instance
	oldMgr := old.GetFeature(xraystats.ManagerType()).(xraystats.Manager)
	oldUp := mustRegisterCounter(t, oldMgr, counterName(1, "uplink"))
	oldUp.Add(25)
	if _, _, _, err := x.GetUserTraffic(context.Background()); err != nil {
		t.Fatalf("first traffic sample: %v", err)
	}

	// Keep the retired instance draining long enough to check traffic from
	// both generations after the replacement has started.
	oldLD := newTestDispatcher()
	oldLD.connCount.Store(1)
	t.Cleanup(func() { oldLD.connCount.Store(0) })
	x.mu.Lock()
	x.limitDispatcher = oldLD
	x.mu.Unlock()
	second := *first
	second.ServerPort = freeXrayPort(t)
	if err := x.Start(&second, []model.UserSpec{user}, kernel.TLSCert{}); err != nil {
		t.Fatalf("second Start: %v", err)
	}
	newMgr := x.instance.GetFeature(xraystats.ManagerType()).(xraystats.Manager)
	newUp := mustRegisterCounter(t, newMgr, counterName(1, "uplink"))
	newUp.Add(100)
	oldUp.Add(5)
	traffic, _, _, err := x.GetUserTraffic(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := traffic[1][0]; got != 130 {
		t.Fatalf("traffic during old instance drain = %d, want 130", got)
	}

	stopped := make(chan struct{})
	go func() {
		x.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("Stop returned while old instance still had an active connection")
	case <-time.After(50 * time.Millisecond):
	}
	oldUp.Add(7)
	oldLD.connCount.Store(0)
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not wait for retired instance")
	}
	traffic, _, _, err = x.GetUserTraffic(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := traffic[1][0]; got != 137 {
		t.Fatalf("final traffic after Stop = %d, want 137", got)
	}
}

func TestXrayRemovedUserCountersRemainTracked(t *testing.T) {
	removedUser := model.UserSpec{ID: 1, UUID: "11111111-1111-1111-1111-111111111111"}
	keptUser := model.UserSpec{ID: 2, UUID: "22222222-2222-2222-2222-222222222222"}
	for _, tc := range []struct {
		name   string
		remove func(*Xray) error
	}{
		{"UpdateUsers", func(x *Xray) error {
			_, _, err := x.UpdateUsers([]model.UserSpec{keptUser})
			return err
		}},
		{"RemoveUsers", func(x *Xray) error {
			_, err := x.RemoveUsers([]model.UserSpec{removedUser})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := New(config.KernelConfig{Type: "xray", LogLevel: "error"})
			node := &model.NodeSpec{Protocol: "vless", ListenIP: "127.0.0.1", ServerPort: freeXrayPort(t)}
			if err := x.Start(node, []model.UserSpec{removedUser, keptUser}, kernel.TLSCert{}); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(x.Stop)
			mgr := x.instance.GetFeature(xraystats.ManagerType()).(xraystats.Manager)
			uplink, err := xraystats.GetOrRegisterCounter(mgr, counterName(removedUser.ID, "uplink"))
			if err != nil {
				t.Fatal(err)
			}
			uplink.Add(10)
			if _, _, _, err := x.GetUserTraffic(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := tc.remove(x); err != nil {
				t.Fatalf("remove: %v", err)
			}
			// A link admitted before credential removal can still deliver bytes.
			uplink.Add(15)
			traffic, _, _, err := x.GetUserTraffic(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if got := traffic[removedUser.ID][0]; got != 25 {
				t.Fatalf("removed user traffic = %d, want 25", got)
			}
		})
	}
}

func TestXrayUpdateDispatcherLimitsPropagatesDeviceMetadata(t *testing.T) {
	x := New(config.KernelConfig{Type: "xray"})
	ld := newTestDispatcher()
	x.limitDispatcher = ld

	users := []model.UserSpec{
		{ID: 7, UUID: "uuid-7", DeviceLimit: 2, SpeedLimit: 12},
		{ID: 9, UUID: "uuid-9", DeviceLimit: 0, SpeedLimit: 0},
	}

	x.updateDispatcherLimits(users)

	if got := ld.deviceLimits[userEmail(7)]; got != 2 {
		t.Fatalf("deviceLimits[email] = %d, want 2", got)
	}
	if got := ld.deviceLimits["uuid-7"]; got != 2 {
		t.Fatalf("deviceLimits[uuid] = %d, want 2", got)
	}
	if _, ok := ld.deviceLimits[userEmail(9)]; ok {
		t.Fatal("unexpected device limit entry for unlimited user")
	}
}

func TestXraySetSpeedLimitFuncUsesPatchedCorePath(t *testing.T) {
	x := New(config.KernelConfig{Type: "xray"})
	called := false

	x.SetSpeedLimitFunc(func(string) *rate.Limiter {
		called = true
		return rate.NewLimiter(rate.Limit(1), 1)
	})

	if called {
		t.Fatal("patched xray path should not consult external speed-limit callbacks")
	}

	mu, err := toMemoryUser("vless", &model.NodeSpec{Protocol: "vless"}, model.UserSpec{ID: 1, UUID: "11111111-1111-1111-1111-111111111111", SpeedLimit: 8})
	if err != nil {
		t.Fatalf("toMemoryUser() error = %v", err)
	}
	if mu.Level != 0 {
		t.Fatalf("MemoryUser.Level = %d, want 0", mu.Level)
	}
}

func TestXrayCapabilities(t *testing.T) {
	x := New(config.KernelConfig{Type: "xray"})
	caps := x.Capabilities()
	if !caps.PerUserSpeedLimit || !caps.DeviceLimit || !caps.BuiltInTrafficStats || !caps.AliveIPTracking {
		t.Fatalf("unexpected positive xray capabilities: %+v", caps)
	}
	if caps.ForceCloseConnection || caps.ForceCloseUser {
		t.Fatalf("unexpected force-close xray capabilities: %+v", caps)
	}
}

func TestXrayUpdateBandwidthLimitsWritesPatchedCoreFeature(t *testing.T) {
	inst := new(xrayCore.Instance)
	bm := featurebandwidth.New()
	if err := inst.AddFeature(bm); err != nil {
		t.Fatalf("Instance.AddFeature(bandwidth) error = %v", err)
	}
	x := New(config.KernelConfig{Type: "xray"})
	x.instance = inst
	x.updateBandwidthLimits([]model.UserSpec{{ID: 1, UUID: "uuid-1", SpeedLimit: 8}})
	lim := bm.GetUserLimiter(userEmail(1))
	if lim == nil {
		t.Fatal("expected patched bandwidth feature to receive user limiter")
	}
}

func TestXrayUpdateBandwidthLimitsUsesSpeedLimitFunc(t *testing.T) {
	inst := new(xrayCore.Instance)
	bm := featurebandwidth.New()
	if err := inst.AddFeature(bm); err != nil {
		t.Fatalf("Instance.AddFeature(bandwidth) error = %v", err)
	}
	x := New(config.KernelConfig{Type: "xray"})
	x.instance = inst
	x.users = []model.UserSpec{{ID: 1, UUID: "uuid-1", SpeedLimit: 8}}
	shared := rate.NewLimiter(7, 7)
	x.SetSpeedLimitFunc(func(uuid string) *rate.Limiter {
		if uuid != "uuid-1" {
			t.Fatalf("unexpected uuid: %s", uuid)
		}
		return shared
	})
	lim := bm.GetUserLimiter(userEmail(1))
	if lim != shared {
		t.Fatal("expected patched bandwidth feature to consume shared limiter from callback")
	}
}

func TestXrayUpdateBandwidthLimitsFallsBackToUserSpeed(t *testing.T) {
	inst := new(xrayCore.Instance)
	bm := featurebandwidth.New()
	if err := inst.AddFeature(bm); err != nil {
		t.Fatalf("Instance.AddFeature(bandwidth) error = %v", err)
	}
	x := New(config.KernelConfig{Type: "xray"})
	x.instance = inst
	x.users = []model.UserSpec{{ID: 2, UUID: "uuid-2", SpeedLimit: 16}}
	x.updateBandwidthLimits(nil)
	if bm.GetUserLimiter(userEmail(2)) == nil {
		t.Fatal("expected fallback limiter derived from user speed")
	}
}

func TestXrayUpdateUsersLimitOnlyRefreshesDispatcherAndBandwidth(t *testing.T) {
	x := New(config.KernelConfig{Type: "xray"})
	ld := newTestDispatcher()
	inst := new(xrayCore.Instance)
	bm := featurebandwidth.New()
	if err := inst.AddFeature(bm); err != nil {
		t.Fatalf("Instance.AddFeature(bandwidth) error = %v", err)
	}
	x.instance = inst
	x.limitDispatcher = ld
	x.users = []model.UserSpec{{ID: 1, UUID: "uuid-1", DeviceLimit: 1, SpeedLimit: 8}}

	added, removed, err := x.UpdateUsers([]model.UserSpec{{ID: 1, UUID: "uuid-1", DeviceLimit: 3, SpeedLimit: 16}})
	if err != nil {
		t.Fatalf("UpdateUsers() error = %v", err)
	}
	if added != 0 || removed != 0 {
		t.Fatalf("UpdateUsers() counts = (%d, %d), want (0, 0)", added, removed)
	}
	if got := ld.deviceLimits[userEmail(1)]; got != 3 {
		t.Fatalf("device limit after refresh = %d, want 3", got)
	}
	if bm.GetUserLimiter(userEmail(1)) == nil {
		t.Fatal("expected bandwidth limiter to be refreshed for unchanged user set")
	}
}

func TestXrayUpdateUsersInvalidUUIDKeepsOldUser(t *testing.T) {
	x := New(config.KernelConfig{Type: "xray"})
	x.instance = new(xrayCore.Instance)
	x.protocol = "vless"
	x.nodeConfig = &model.NodeSpec{Protocol: "vless"}
	x.users = []model.UserSpec{{ID: 1, UUID: "11111111-1111-1111-1111-111111111111"}}

	added, removed, err := x.UpdateUsers([]model.UserSpec{{ID: 1, UUID: "not-a-valid-uuid-value-longer-than-thirty"}})
	if err == nil {
		t.Fatal("expected invalid replacement credential to fail")
	}
	if added != 0 || removed != 0 {
		t.Fatalf("failed update counts = (%d, %d), want (0, 0)", added, removed)
	}
	if got := x.users[0].UUID; got != "11111111-1111-1111-1111-111111111111" {
		t.Fatalf("old user was replaced after validation failed: %q", got)
	}
}

type failingUserManager struct {
	users          map[string]*protocol.MemoryUser
	failNextAdd    error
	failNextRemove error
	failAddAt      int
	failRemoveAt   int
	addCalls       int
	removeCalls    int
}

func (m *failingUserManager) AddUser(_ context.Context, user *protocol.MemoryUser) error {
	m.addCalls++
	if err := m.failNextAdd; err != nil && (m.failAddAt == 0 || m.addCalls == m.failAddAt) {
		m.failNextAdd = nil
		return err
	}
	m.users[user.Email] = user
	return nil
}

func (m *failingUserManager) RemoveUser(_ context.Context, email string) error {
	m.removeCalls++
	if err := m.failNextRemove; err != nil && (m.failRemoveAt == 0 || m.removeCalls == m.failRemoveAt) {
		m.failNextRemove = nil
		return err
	}
	delete(m.users, email)
	return nil
}

func (m *failingUserManager) GetUser(_ context.Context, email string) *protocol.MemoryUser {
	return m.users[email]
}

func (m *failingUserManager) GetUsers(context.Context) []*protocol.MemoryUser {
	out := make([]*protocol.MemoryUser, 0, len(m.users))
	for _, user := range m.users {
		out = append(out, user)
	}
	return out
}

func (m *failingUserManager) GetUsersCount(context.Context) int64 {
	return int64(len(m.users))
}

func TestApplyUserManagerDiffRestoresOldUserAfterAddFailure(t *testing.T) {
	email := userEmail(1)
	old := &protocol.MemoryUser{Email: email}
	replacement := &protocol.MemoryUser{Email: email}
	wantErr := errors.New("add failed")
	um := &failingUserManager{users: map[string]*protocol.MemoryUser{email: old}, failNextAdd: wantErr}

	err := applyUserManagerDiff(context.Background(), um,
		[]model.UserSpec{{ID: 1, UUID: "old"}},
		[]preparedMemoryUser{{id: 1, user: replacement}})
	if !errors.Is(err, wantErr) {
		t.Fatalf("error = %v, want add failure", err)
	}
	if got := um.users[email]; got != old {
		t.Fatalf("old user was not restored after add failure: got %p, want %p", got, old)
	}
}

func TestApplyUserManagerDiffStopsBeforeAddAfterRemoveFailure(t *testing.T) {
	email := userEmail(1)
	old := &protocol.MemoryUser{Email: email}
	wantErr := errors.New("remove failed")
	um := &failingUserManager{users: map[string]*protocol.MemoryUser{email: old}, failNextRemove: wantErr}

	err := applyUserManagerDiff(context.Background(), um,
		[]model.UserSpec{{ID: 1, UUID: "old"}},
		[]preparedMemoryUser{{id: 1, user: &protocol.MemoryUser{Email: email}}})
	if !errors.Is(err, wantErr) {
		t.Fatalf("error = %v, want remove failure", err)
	}
	if um.addCalls != 0 || um.users[email] != old {
		t.Fatalf("remove failure changed users: addCalls=%d users=%v", um.addCalls, um.users)
	}
}

func TestApplyUserManagerDiffRestoresEarlierRemovalAfterLaterFailure(t *testing.T) {
	firstEmail, secondEmail := userEmail(1), userEmail(2)
	first := &protocol.MemoryUser{Email: firstEmail}
	second := &protocol.MemoryUser{Email: secondEmail}
	wantErr := errors.New("second remove failed")
	um := &failingUserManager{
		users:          map[string]*protocol.MemoryUser{firstEmail: first, secondEmail: second},
		failNextRemove: wantErr,
		failRemoveAt:   2,
	}

	err := applyUserManagerDiff(context.Background(), um,
		[]model.UserSpec{{ID: 1}, {ID: 2}}, nil)
	if !errors.Is(err, wantErr) {
		t.Fatalf("error = %v, want second remove failure", err)
	}
	if um.users[firstEmail] != first || um.users[secondEmail] != second {
		t.Fatalf("earlier removal was not rolled back: users=%v", um.users)
	}
}

func TestApplyUserManagerDiffRemovesEarlierAdditionAfterLaterFailure(t *testing.T) {
	firstEmail, secondEmail := userEmail(1), userEmail(2)
	wantErr := errors.New("second add failed")
	um := &failingUserManager{
		users:       make(map[string]*protocol.MemoryUser),
		failNextAdd: wantErr,
		failAddAt:   2,
	}

	err := applyUserManagerDiff(context.Background(), um, nil,
		[]preparedMemoryUser{
			{id: 1, user: &protocol.MemoryUser{Email: firstEmail}},
			{id: 2, user: &protocol.MemoryUser{Email: secondEmail}},
		})
	if !errors.Is(err, wantErr) {
		t.Fatalf("error = %v, want second add failure", err)
	}
	if len(um.users) != 0 {
		t.Fatalf("earlier addition was not rolled back: users=%v", um.users)
	}
}

func TestXrayRemoveUsersStopsKernelWhenLastUserRemoved(t *testing.T) {
	x := New(config.KernelConfig{Type: "xray"})
	x.instance = new(xrayCore.Instance)
	ld := newTestDispatcher()
	x.limitDispatcher = ld
	x.users = []model.UserSpec{{ID: 1, UUID: "uuid-1"}}
	x.running.Store(true)

	removed, err := x.RemoveUsers([]model.UserSpec{{ID: 1, UUID: "uuid-1"}})
	if err != nil {
		t.Fatalf("RemoveUsers() error = %v", err)
	}
	if removed != 1 {
		t.Fatalf("removed = %d, want 1", removed)
	}
	if x.IsRunning() {
		t.Fatal("expected xray to stop when last user is removed")
	}
}
