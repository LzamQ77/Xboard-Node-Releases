package probe

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakePanel struct {
	mu       sync.Mutex
	config   Config
	fetchErr error
	report   func(context.Context, Report) error
	fetched  atomic.Int32
}

func (p *fakePanel) FetchProbeConfig(ctx context.Context) (Config, error) {
	p.fetched.Add(1)
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.config, p.fetchErr
}
func (p *fakePanel) ReportProbe(ctx context.Context, r Report) error {
	if p.report != nil {
		return p.report(ctx, r)
	}
	return nil
}
func (p *fakePanel) set(c Config) { p.mu.Lock(); p.config = c; p.mu.Unlock() }

type collectorFunc func(context.Context, []string) (*HostSnapshot, error)

func (f collectorFunc) Collect(c context.Context, n []string) (*HostSnapshot, error) { return f(c, n) }

type checkerFunc func(context.Context, Task) Outcome

func (f checkerFunc) Check(c context.Context, t Task) Outcome { return f(c, t) }
func fastScheduler(p Panel) *Scheduler {
	s := NewScheduler(p)
	s.tickInterval = 2 * time.Millisecond
	s.configInterval = 3 * time.Millisecond
	s.reportInterval = 5 * time.Millisecond
	s.apiTimeout = 30 * time.Millisecond
	return s
}
func waitUntil(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition did not become true")
}
func startScheduler(t *testing.T, s *Scheduler) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("scheduler leaked a worker on cancellation")
		}
	})
	return cancel, done
}
func sampleAt(now int64) *HostSnapshot {
	s := emptyHost()
	s.SampleID, _ = newID()
	s.SampledAt = now
	return &s
}
func resultAt(t Task, now int64) Outcome {
	id, _ := newID()
	return Outcome{Result: Result{ResultID: id, TaskID: t.ID, CheckedAt: now, Status: "up"}, Capability: "supported"}
}
func TestSchedulerLimitsWorkersAndKeepsHostIndependent(t *testing.T) {
	c := testConfig()
	for i := range 16 {
		task := testTask("tcp", "localhost")
		task.ID = fmt.Sprintf("t%d", i)
		c.Tasks = append(c.Tasks, task)
	}
	p := &fakePanel{config: c}
	s := fastScheduler(p)
	var active, maxActive, completed, hostCalls atomic.Int32
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	s.collector = collectorFunc(func(context.Context, []string) (*HostSnapshot, error) {
		hostCalls.Add(1)
		return sampleAt(time.Now().Unix()), nil
	})
	s.checker = checkerFunc(func(ctx context.Context, task Task) Outcome {
		a := active.Add(1)
		defer active.Add(-1)
		for {
			m := maxActive.Load()
			if a <= m || maxActive.CompareAndSwap(m, a) {
				break
			}
		}
		select {
		case <-ctx.Done():
		case <-release:
		}
		completed.Add(1)
		return resultAt(task, time.Now().Unix())
	})
	cancel, done := startScheduler(t, s)
	waitUntil(t, func() bool { return active.Load() == 4 && hostCalls.Load() == 1 && s.Snapshot().Host != nil })
	if maxActive.Load() > 4 {
		t.Fatal("more than four network workers")
	}
	releaseOnce.Do(func() { close(release) })
	waitUntil(t, func() bool { return len(s.Snapshot().Results) == 16 })
	if completed.Load() != 16 || maxActive.Load() > 4 {
		t.Fatal("task scheduling duplicated or exceeded worker cap")
	}
	cancel()
	<-done
	if active.Load() != 0 {
		t.Fatal("worker remained after shutdown")
	}
}
func TestSchedulerRevisionScopeRejectsOldResultsEvenWhenRevisionReturns(t *testing.T) {
	a := testConfig()
	task := testTask("tcp", "localhost")
	a.Tasks = []Task{task}
	b := testConfig()
	b.Revision = strings.Repeat("b", 64)
	b.Enabled = false
	p := &fakePanel{config: a}
	s := fastScheduler(p)
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var count atomic.Int32
	s.collector = collectorFunc(func(ctx context.Context, _ []string) (*HostSnapshot, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
			return sampleAt(time.Now().Unix()), nil
		}
	})
	s.checker = checkerFunc(func(ctx context.Context, t Task) Outcome {
		if count.Add(1) == 1 {
			started <- struct{}{}
			<-release
		}
		return resultAt(t, time.Now().Unix())
	})
	startScheduler(t, s)
	<-started
	p.set(b)
	waitUntil(t, func() bool { return s.Snapshot().ConfigRevision == b.Revision })
	p.set(a)
	waitUntil(t, func() bool { _, scope := s.reportSnapshot(); return scope == 3 })
	close(release)
	waitUntil(t, func() bool { return len(s.Snapshot().Results) == 1 })
	if count.Load() != 2 {
		t.Fatal("current revision task not resampled")
	}
	// The first result's old scope is rejected even though its hash equals A.
	_, scope := s.reportSnapshot()
	if scope != 3 {
		t.Fatalf("expected three scopes, got %d", scope)
	}
}
func TestReportRetryKeepsSameIDsAndLongOutageExpiresPending(t *testing.T) {
	var clock atomic.Int64
	clock.Store(1000)
	c := testConfig()
	p := &fakePanel{config: c}
	s := fastScheduler(p)
	s.now = func() time.Time { return time.Unix(clock.Load(), 0) }
	calls := make(chan Report, 20)
	var attempts atomic.Int32
	p.report = func(ctx context.Context, r Report) error {
		calls <- r
		if attempts.Add(1) <= 2 {
			return errors.New("offline")
		}
		return nil
	}
	s.collector = collectorFunc(func(context.Context, []string) (*HostSnapshot, error) { return sampleAt(clock.Load()), nil })
	startScheduler(t, s)
	first := <-calls
	clock.Add(61)
	waitUntil(t, func() bool { return s.Snapshot().Host != nil && s.Snapshot().Host.SampleID != first.Host.SampleID })
	second, third := <-calls, <-calls
	if first.Host.SampleID != second.Host.SampleID || first.Host.SampleID != third.Host.SampleID {
		t.Fatal("failed report retries generated new sample IDs")
	}
	fourth := <-calls
	if fourth.Host.SampleID == first.Host.SampleID {
		t.Fatal("new host sample never delivered after retry succeeded")
	}
	clock.Add(601)
	waitUntil(t, func() bool { return s.Snapshot().Host != nil && s.Snapshot().Host.SampledAt == clock.Load() })
	for {
		select {
		case r := <-calls:
			if r.Host != nil && clock.Load()-r.Host.SampledAt > 600 {
				t.Fatal("expired sample was retried")
			}
		default:
			return
		}
	}
}
func TestSlowReportAndHostFailureDoNotBlockConfigurationOrNetwork(t *testing.T) {
	c := testConfig()
	c.Tasks = []Task{testTask("tcp", "localhost")}
	p := &fakePanel{config: c}
	s := fastScheduler(p)
	var activeReports atomic.Int32
	p.report = func(ctx context.Context, r Report) error {
		activeReports.Add(1)
		defer activeReports.Add(-1)
		<-ctx.Done()
		return ctx.Err()
	}
	s.collector = collectorFunc(func(ctx context.Context, _ []string) (*HostSnapshot, error) { <-ctx.Done(); return nil, ctx.Err() })
	s.checker = checkerFunc(func(ctx context.Context, t Task) Outcome { return resultAt(t, time.Now().Unix()) })
	cancel, done := startScheduler(t, s)
	waitUntil(t, func() bool { return activeReports.Load() == 1 && len(s.Snapshot().Results) == 1 })
	updated := testConfig()
	updated.Revision = strings.Repeat("b", 64)
	updated.Enabled = false
	p.set(updated)
	waitUntil(t, func() bool {
		return s.Snapshot().ConfigRevision == updated.Revision && s.Snapshot().Host == nil && len(s.Snapshot().Results) == 0
	})
	cancel()
	<-done
	if activeReports.Load() != 0 {
		t.Fatal("API goroutine leaked")
	}
}
func TestOldPanelFailureDoesNotStartDefaultNetworkTargetsOrEmptyReports(t *testing.T) {
	p := &fakePanel{fetchErr: errors.New("404 unsupported")}
	s := fastScheduler(p)
	var reports, collects, checks atomic.Int32
	p.report = func(context.Context, Report) error { reports.Add(1); return nil }
	s.collector = collectorFunc(func(context.Context, []string) (*HostSnapshot, error) { collects.Add(1); return nil, nil })
	s.checker = checkerFunc(func(context.Context, Task) Outcome { checks.Add(1); return Outcome{} })
	cancel, done := startScheduler(t, s)
	waitUntil(t, func() bool { return p.fetched.Load() >= 3 })
	cancel()
	<-done
	if reports.Load() != 0 || collects.Load() != 0 || checks.Load() != 0 {
		t.Fatal("unsupported panel triggered work or empty report")
	}
}
func TestExpireReportDropsOnlyStaleIdentities(t *testing.T) {
	r := Report{SchemaVersion: 1, ConfigRevision: strings.Repeat("a", 64), Host: sampleAt(10), Results: []Result{{ResultID: strings.Repeat("a", 32), CheckedAt: 10}, {ResultID: strings.Repeat("b", 32), CheckedAt: 999}}}
	fresh := expireReport(r, 1000)
	if fresh.Host != nil || len(fresh.Results) != 1 || fresh.Results[0].CheckedAt != 999 || len(r.Results) != 2 {
		t.Fatal("expiry lost current data or mutated retained report")
	}
}

func TestReportPendingExpiresDuringLongOutage(t *testing.T) {
	var clock atomic.Int64
	clock.Store(1000)
	p := &fakePanel{config: testConfig()}
	s := fastScheduler(p)
	s.now = func() time.Time { return time.Unix(clock.Load(), 0) }
	calls := make(chan Report, 20)
	p.report = func(ctx context.Context, r Report) error { calls <- r; return errors.New("offline") }
	s.collector = collectorFunc(func(context.Context, []string) (*HostSnapshot, error) { return sampleAt(clock.Load()), nil })
	startScheduler(t, s)
	first := <-calls
	clock.Add(601)
	waitUntil(t, func() bool { return s.Snapshot().Host != nil && s.Snapshot().Host.SampledAt == clock.Load() })
	for {
		select {
		case next := <-calls:
			if next.Host.SampleID == first.Host.SampleID {
				t.Fatal("expired pending report reused an old ID")
			}
			if next.Host.SampledAt == clock.Load() {
				return
			}
		case <-time.After(time.Second):
			t.Fatal("fresh sample did not replace expired pending report")
		}
	}
}
func TestReportPendingDoesNotSurviveConfigurationABA(t *testing.T) {
	a := testConfig()
	b := testConfig()
	b.Revision = strings.Repeat("b", 64)
	b.Enabled = false
	p := &fakePanel{config: a}
	s := fastScheduler(p)
	var firstID atomic.Value
	firstID.Store("")
	var violation, newSampleDelivered atomic.Bool
	p.report = func(ctx context.Context, r Report) error {
		_, scope := s.reportSnapshot()
		old := firstID.Load().(string)
		if old == "" {
			firstID.Store(r.Host.SampleID)
		} else if scope == 3 {
			if r.Host.SampleID == old {
				violation.Store(true)
			} else {
				newSampleDelivered.Store(true)
			}
		}
		return errors.New("offline")
	}
	s.collector = collectorFunc(func(context.Context, []string) (*HostSnapshot, error) { return sampleAt(time.Now().Unix()), nil })
	startScheduler(t, s)
	waitUntil(t, func() bool { return firstID.Load().(string) != "" })
	p.set(b)
	waitUntil(t, func() bool { _, scope := s.reportSnapshot(); return scope == 2 })
	p.set(a)
	waitUntil(t, func() bool { return newSampleDelivered.Load() })
	if violation.Load() {
		t.Fatal("A to B to A reused old pending sample ID")
	}
}
