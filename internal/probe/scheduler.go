package probe

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"
)

type Panel interface {
	FetchProbeConfig(context.Context) (Config, error)
	ReportProbe(context.Context, Report) error
}
type Collector interface {
	Collect(context.Context, []string) (*HostSnapshot, error)
}
type Checker interface {
	Check(context.Context, Task) Outcome
}
type taskJob struct {
	scope    uint64
	ctx      context.Context
	revision string
	task     Task
}
type taskResult struct {
	scope    uint64
	revision string
	out      Outcome
}
type hostJob struct {
	scope    uint64
	ctx      context.Context
	revision string
	names    []string
}
type hostResult struct {
	scope    uint64
	revision string
	host     *HostSnapshot
}

// Scheduler isolates host sampling, four network workers, configuration fetches
// and report retries. None executes on the machine heartbeat goroutine.
type Scheduler struct {
	panel          Panel
	collector      Collector
	checker        Checker
	mu             sync.RWMutex
	snapshot       Report
	scope          uint64
	scopeContext   context.Context
	now            func() time.Time
	tickInterval   time.Duration
	configInterval time.Duration
	reportInterval time.Duration
	apiTimeout     time.Duration
}

func NewScheduler(panel Panel) *Scheduler {
	return &Scheduler{panel: panel, collector: NewHostCollector(), checker: NewNetworkRunner(), now: time.Now, tickInterval: time.Second, configInterval: 60 * time.Second, reportInterval: 10 * time.Second, apiTimeout: 10 * time.Second, snapshot: Report{SchemaVersion: 1, Results: []Result{}}}
}
func (s *Scheduler) Snapshot() Report {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := s.snapshot
	out.Results = append([]Result{}, out.Results...)
	return out
}
func (s *Scheduler) Run(ctx context.Context) {
	configs := make(chan Config, 1)
	taskJobs := make(chan taskJob, 16)
	taskResults := make(chan taskResult, 16)
	hostJobs := make(chan hostJob, 1)
	hostResults := make(chan hostResult, 1)
	var wg sync.WaitGroup
	start := func(fn func()) { wg.Add(1); go func() { defer wg.Done(); fn() }() }
	start(func() { s.configLoop(ctx, configs) })
	start(func() { s.reportLoop(ctx) })
	for range 4 {
		start(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case j := <-taskJobs:
					if j.ctx.Err() != nil {
						continue
					}
					out := s.checker.Check(j.ctx, j.task)
					select {
					case taskResults <- taskResult{j.scope, j.revision, out}:
					case <-ctx.Done():
						return
					}
				}
			}
		})
	}
	start(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case j := <-hostJobs:
				if j.ctx.Err() != nil {
					continue
				}
				sampleCtx, cancel := context.WithTimeout(j.ctx, 10*time.Second)
				host, _ := s.collector.Collect(sampleCtx, j.names)
				cancel()
				select {
				case hostResults <- hostResult{j.scope, j.revision, host}:
				case <-ctx.Done():
					return
				}
			}
		}
	})
	ticker := time.NewTicker(s.tickInterval)
	defer ticker.Stop()
	var cfg Config
	var scope uint64
	var revisionCtx context.Context
	var cancel context.CancelFunc
	nextHost := time.Time{}
	hostRunning := false
	next := map[string]time.Time{}
	running := map[string]bool{}
	results := map[string]Result{}
	icmpCapability := "unsupported"
	publish := func(host *HostSnapshot, replaceHost bool) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if replaceHost {
			s.snapshot.Host = host
		}
		s.snapshot.ConfigRevision = cfg.Revision
		s.scope = scope
		s.scopeContext = revisionCtx
		s.snapshot.Results = make([]Result, 0, len(results))
		for _, v := range results {
			s.snapshot.Results = append(s.snapshot.Results, v)
		}
		sort.Slice(s.snapshot.Results, func(i, j int) bool { return s.snapshot.Results[i].TaskID < s.snapshot.Results[j].TaskID })
	}
	dispatch := func() {
		if !cfg.Enabled || revisionCtx == nil {
			return
		}
		now := s.now()
		expired := false
		for id, r := range results {
			if now.Unix()-r.CheckedAt > 600 {
				delete(results, id)
				next[id] = time.Time{}
				expired = true
			}
		}
		host := s.Snapshot().Host
		if host != nil && now.Unix()-host.SampledAt > 600 {
			nextHost = time.Time{}
			publish(nil, true)
		} else if expired {
			publish(nil, false)
		}
		if !hostRunning && !now.Before(nextHost) {
			select {
			case hostJobs <- hostJob{scope, revisionCtx, cfg.Revision, append([]string{}, cfg.ProcessNames...)}:
				hostRunning = true
				nextHost = now.Add(time.Duration(cfg.IntervalSeconds) * time.Second)
			default:
			}
		}
		for _, task := range cfg.Tasks {
			if !task.Enabled || running[task.ID] || now.Before(next[task.ID]) {
				continue
			}
			select {
			case taskJobs <- taskJob{scope, revisionCtx, cfg.Revision, task}:
				running[task.ID] = true
				next[task.ID] = now.Add(time.Duration(task.IntervalSeconds) * time.Second)
			default:
			}
		}
	}
	for {
		select {
		case <-ctx.Done():
			if cancel != nil {
				cancel()
			}
			wg.Wait()
			if closer, ok := s.checker.(interface{ Close() }); ok {
				closer.Close()
			}
			return
		case c := <-configs:
			if c.Validate() != nil || c.Revision == cfg.Revision {
				continue
			}
			if cancel != nil {
				cancel()
			}
			cfg = c
			scope++
			revisionCtx, cancel = context.WithCancel(ctx)
			nextHost = time.Time{}
			hostRunning = false
			next = map[string]time.Time{}
			running = map[string]bool{}
			results = map[string]Result{}
			icmpCapability = "unsupported"
			publish(nil, true)
			dispatch()
		case r := <-hostResults:
			if r.revision != cfg.Revision || r.scope != scope {
				continue
			}
			hostRunning = false
			if r.host != nil && cfg.Enabled {
				r.host.Capabilities.ICMP = icmpCapability
				publish(r.host, true)
			}
		case r := <-taskResults:
			if r.revision != cfg.Revision || r.scope != scope {
				continue
			}
			running[r.out.Result.TaskID] = false
			if cfg.Enabled {
				results[r.out.Result.TaskID] = r.out.Result
				for _, t := range cfg.Tasks {
					if t.ID == r.out.Result.TaskID && t.Type == "icmp" {
						icmpCapability = r.out.Capability
					}
				}
				// Snapshots are immutable once published; update capabilities by copy.
				current := s.Snapshot().Host
				if current != nil {
					copy := *current
					copy.Capabilities.ICMP = icmpCapability
					publish(&copy, true)
				} else {
					publish(nil, false)
				}
			}
		case <-ticker.C:
			dispatch()
		}
	}
}
func (s *Scheduler) configLoop(ctx context.Context, out chan Config) {
	ticker := time.NewTicker(s.configInterval)
	defer ticker.Stop()
	for {
		requestCtx, cancel := context.WithTimeout(ctx, s.apiTimeout)
		cfg, err := s.panel.FetchProbeConfig(requestCtx)
		cancel()
		if err == nil && cfg.Validate() == nil {
			select {
			case out <- cfg:
			case <-ctx.Done():
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
func (s *Scheduler) reportSnapshot() (Report, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := s.snapshot
	out.Results = append([]Result{}, out.Results...)
	return out, s.scope
}
func expireReport(r Report, now int64) Report {
	if r.Host != nil && now-r.Host.SampledAt > 600 {
		r.Host = nil
	}
	fresh := make([]Result, 0, len(r.Results))
	for _, result := range r.Results {
		if now-result.CheckedAt <= 600 {
			fresh = append(fresh, result)
		}
	}
	r.Results = fresh
	return r
}
func (s *Scheduler) reportLoop(ctx context.Context) {
	ticker := time.NewTicker(s.reportInterval)
	defer ticker.Stop()
	var pending *Report
	var pendingScope uint64
	lastSignature := ""
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		current, scope := s.reportSnapshot()
		current = expireReport(current, s.now().Unix())
		if current.ConfigRevision == "" {
			continue
		}
		if pending != nil && (pendingScope != scope || reportSignature(expireReport(*pending, s.now().Unix())) != reportSignature(*pending)) {
			pending = nil
		}
		if pending == nil {
			if current.Host == nil && len(current.Results) == 0 {
				continue
			}
			if reportSignature(current) == lastSignature {
				continue
			}
			pending = &current
			pendingScope = scope
		}
		base, valid := s.contextForScope(pendingScope)
		if !valid {
			pending = nil
			continue
		}
		requestCtx, cancel := context.WithTimeout(base, s.apiTimeout)
		err := s.panel.ReportProbe(requestCtx, *pending)
		cancel()
		invalid, ok := err.(interface{ ProbeReportInvalid() bool })
		if err == nil || (ok && invalid.ProbeReportInvalid()) {
			lastSignature = reportSignature(*pending)
			pending = nil
		}
	}
}
func (s *Scheduler) contextForScope(scope uint64) (context.Context, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.scopeContext, s.scope == scope && s.scopeContext != nil
}
func reportSignature(r Report) string {
	var b strings.Builder
	b.WriteString(r.ConfigRevision)
	if r.Host != nil {
		b.WriteString(r.Host.SampleID)
	}
	for _, v := range r.Results {
		b.WriteString(v.ResultID)
	}
	return b.String()
}
