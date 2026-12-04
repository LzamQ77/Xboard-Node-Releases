package probe

import (
	"context"
	"errors"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/host"
	"github.com/shirou/gopsutil/v4/load"
	"github.com/shirou/gopsutil/v4/mem"
	gnet "github.com/shirou/gopsutil/v4/net"
	"github.com/shirou/gopsutil/v4/process"
)

type cpuCounter struct{ total, busy float64 }
type processCounter struct {
	seconds float64
	created int64
}
type rawHost struct {
	snapshot   HostSnapshot
	cpu        []cpuCounter
	processCPU map[int32]processCounter
	members    map[string][]int32
}

// HostCollector owns its baselines. It does not use monitor's global CPU or
// interface sampler, so heartbeat and probe frequencies cannot distort rates.
type HostCollector struct {
	mu         sync.Mutex
	now        func() time.Time
	read       func(context.Context, []string) rawHost
	previous   rawHost
	previousAt time.Time
}

func NewHostCollector() *HostCollector { return &HostCollector{now: time.Now, read: readHost} }
func (c *HostCollector) Collect(ctx context.Context, names []string) (*HostSnapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	id, err := newID()
	if err != nil {
		return nil, err
	}
	now := c.now()
	raw := c.read(ctx, names)
	s := raw.snapshot
	s.SampleID = id
	s.SampledAt = now.Unix()
	elapsed := now.Sub(c.previousAt).Seconds()
	s.CPUPerCore = make([]*float64, 0, len(raw.cpu))
	var totalDelta, busyDelta float64
	validCPU := 0
	for i, v := range raw.cpu {
		var percent *float64
		if !c.previousAt.IsZero() && i < len(c.previous.cpu) {
			p := c.previous.cpu[i]
			total := v.total - p.total
			busy := v.busy - p.busy
			if total > 0 && busy >= 0 {
				percent = ptr(min(100., busy/total*100))
				validCPU++
				totalDelta += total
				busyDelta += busy
			}
		}
		s.CPUPerCore = append(s.CPUPerCore, percent)
	}
	if len(raw.cpu) > 0 && len(raw.cpu) == len(c.previous.cpu) && validCPU == len(raw.cpu) && totalDelta > 0 {
		s.CPUPercent = ptr(min(100., busyDelta/totalDelta*100))
	}
	previousInterfaces := map[string]Interface{}
	for _, i := range c.previous.snapshot.Interfaces {
		previousInterfaces[i.Name] = i
	}
	total := Network{}
	allRates := true
	included := 0
	for i := range s.Interfaces {
		v := &s.Interfaces[i]
		if old, ok := previousInterfaces[v.Name]; ok && !c.previousAt.IsZero() {
			v.RXBytesPerSecond = rate(v.RXBytes, old.RXBytes, elapsed)
			v.TXBytesPerSecond = rate(v.TXBytes, old.TXBytes, elapsed)
		}
		if v.IncludedInTotals {
			included++
			total.RXBytes = boundedSum(total.RXBytes, v.RXBytes)
			total.TXBytes = boundedSum(total.TXBytes, v.TXBytes)
			if v.RXBytesPerSecond == nil || v.TXBytesPerSecond == nil {
				allRates = false
			} else {
				if total.RXBytesPerSecond == nil {
					total.RXBytesPerSecond = ptr(0.)
					total.TXBytesPerSecond = ptr(0.)
				}
				*total.RXBytesPerSecond += *v.RXBytesPerSecond
				*total.TXBytesPerSecond += *v.TXBytesPerSecond
			}
		}
	}
	if s.Capabilities.Interfaces == "supported" && included > 0 {
		if !allRates {
			total.RXBytesPerSecond = nil
			total.TXBytesPerSecond = nil
		}
		s.Network = &total
	}
	oldIO := map[string]DiskIO{}
	for _, d := range c.previous.snapshot.DiskIO {
		oldIO[d.Name] = d
	}
	for i := range s.DiskIO {
		v := &s.DiskIO[i]
		if p, ok := oldIO[v.Name]; ok && !c.previousAt.IsZero() {
			v.ReadBytesPerSecond = rate(v.ReadBytes, p.ReadBytes, elapsed)
			v.WriteBytesPerSecond = rate(v.WriteBytes, p.WriteBytes, elapsed)
		}
	}
	for i := range s.Processes {
		p := &s.Processes[i]
		if p.Status != "running" {
			continue
		}
		var sum float64
		complete := true
		found := false
		cpuSamples := 0
		// The selected name's CPU uses only processes actually observed in this
		// sample. PID birth time prevents PID reuse from creating a bogus delta.
		for pid, current := range raw.processCPU {
			if !member(raw.members[p.Name], pid) {
				continue
			}
			found = true
			cpuSamples++
			old, ok := c.previous.processCPU[pid]
			if !ok || old.created != current.created || elapsed <= 0 || current.seconds < old.seconds {
				complete = false
				continue
			}
			sum += (current.seconds - old.seconds) / elapsed * 100
		}
		if complete && found && cpuSamples == p.Instances {
			p.CPUPercent = ptr(min(6553600., sum))
		}
	}
	c.previous = raw
	c.previousAt = now
	return &s, nil
}
func member(pids []int32, pid int32) bool {
	for _, p := range pids {
		if p == pid {
			return true
		}
	}
	return false
}
func rate(current, previous uint64, elapsed float64) *float64 {
	if elapsed <= 0 || current < previous {
		return nil
	}
	return ptr(float64(current-previous) / elapsed)
}

const maxJSONInteger uint64 = 9007199254740991

func bound(v uint64) uint64 { return min(v, maxJSONInteger) }
func boundedSum(a, b uint64) uint64 {
	if a >= maxJSONInteger || b >= maxJSONInteger-a {
		return maxJSONInteger
	}
	return a + b
}
func capability(err error) string {
	if err == nil {
		return "supported"
	}
	if errors.Is(err, os.ErrPermission) {
		return "permission_denied"
	}
	m := strings.ToLower(err.Error())
	if strings.Contains(m, "not implemented") || strings.Contains(m, "not supported") {
		return "unsupported"
	}
	return "error"
}
func (s *HostSnapshot) failure(section string, err error) {
	if len(s.Errors) < 16 {
		s.Errors = append(s.Errors, CollectionError{section, collectionCode(err)})
	}
}
func collectionCode(err error) string {
	c := capability(err)
	if c == "error" {
		return "collection_error"
	}
	return c
}
func emptyHost() HostSnapshot {
	return HostSnapshot{System: System{OS: runtime.GOOS, Arch: runtime.GOARCH}, CPUPerCore: []*float64{}, Disks: []Disk{}, DiskIO: []DiskIO{}, Interfaces: []Interface{}, Processes: []Process{}, Errors: []CollectionError{}, Capabilities: Capabilities{Host: "supported", Disks: "supported", DiskIO: "supported", Interfaces: "supported", Processes: "supported", ICMP: "unsupported", TCP: "supported", HTTP: "supported"}}
}
func readHost(ctx context.Context, names []string) rawHost {
	r := rawHost{snapshot: emptyHost(), processCPU: map[int32]processCounter{}}
	s := &r.snapshot
	if uptime, e := host.UptimeWithContext(ctx); e == nil {
		s.System.UptimeSeconds = ptr(bound(uptime))
	} else {
		s.Capabilities.Host = capability(e)
		s.failure("uptime", e)
	}
	if count, e := cpu.CountsWithContext(ctx, true); e == nil && count > 0 {
		s.System.CPUCores = ptr(min(count, 65536))
	} else if e != nil {
		s.Capabilities.Host = capability(e)
		s.failure("cpu_cores", e)
	}
	if times, e := cpu.TimesWithContext(ctx, true); e == nil {
		for _, t := range times[:min(len(times), 256)] {
			total := t.Total()
			if runtime.GOOS == "linux" {
				total -= t.Guest + t.GuestNice
			}
			r.cpu = append(r.cpu, cpuCounter{total: total, busy: total - t.Idle - t.Iowait})
		}
	} else {
		s.Capabilities.Host = capability(e)
		s.failure("cpu", e)
	}
	vm, ve := mem.VirtualMemoryWithContext(ctx)
	sw, se := mem.SwapMemoryWithContext(ctx)
	if ve == nil && se == nil {
		s.Memory = &Memory{bound(vm.Total), bound(vm.Used), bound(sw.Total), bound(sw.Used)}
	} else {
		if ve != nil {
			s.failure("memory", ve)
			s.Capabilities.Host = capability(ve)
		}
		if se != nil {
			s.failure("swap", se)
			s.Capabilities.Host = capability(se)
		}
	}
	if l, e := load.AvgWithContext(ctx); e == nil {
		s.Load = &Load{l.Load1, l.Load5, l.Load15}
	} else {
		s.failure("load", e)
	}
	if partitions, e := disk.PartitionsWithContext(ctx, false); e == nil {
		sort.Slice(partitions, func(i, j int) bool { return partitions[i].Mountpoint < partitions[j].Mountpoint })
		seen := map[string]bool{}
		for _, p := range partitions {
			if len(s.Disks) >= 32 {
				break
			}
			if seen[p.Mountpoint] || len(p.Mountpoint) > 256 || len(p.Fstype) > 64 {
				continue
			}
			seen[p.Mountpoint] = true
			if usage, e := disk.UsageWithContext(ctx, p.Mountpoint); e == nil {
				s.Disks = append(s.Disks, Disk{p.Mountpoint, p.Fstype, bound(usage.Total), bound(usage.Used)})
			} else {
				s.Capabilities.Disks = capability(e)
				s.failure("disks", e)
			}
		}
	} else {
		s.Capabilities.Disks = capability(e)
		s.failure("disks", e)
	}
	if io, e := disk.IOCountersWithContext(ctx); e == nil {
		keys := make([]string, 0, len(io))
		for k := range io {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys[:min(len(keys), 32)] {
			v := io[k]
			if len(k) <= 128 {
				s.DiskIO = append(s.DiskIO, DiskIO{Name: k, ReadBytes: bound(v.ReadBytes), WriteBytes: bound(v.WriteBytes)})
			}
		}
	} else {
		s.Capabilities.DiskIO = capability(e)
		s.failure("disk_io", e)
	}
	if counters, e := gnet.IOCountersWithContext(ctx, true); e == nil {
		sort.Slice(counters, func(i, j int) bool { return counters[i].Name < counters[j].Name })
		for _, v := range counters[:min(len(counters), 64)] {
			if len(v.Name) <= 64 {
				s.Interfaces = append(s.Interfaces, Interface{Name: v.Name, IncludedInTotals: includedInterface(v.Name), RXBytes: bound(v.BytesRecv), TXBytes: bound(v.BytesSent)})
			}
		}
	} else {
		s.Capabilities.Interfaces = capability(e)
		s.failure("interfaces", e)
	}
	readProcesses(ctx, names, &r)
	return r
}
func includedInterface(name string) bool {
	for _, p := range []string{"lo", "docker", "veth", "br-", "virbr", "vnet", "tun", "tap"} {
		if strings.HasPrefix(strings.ToLower(name), p) {
			return false
		}
	}
	return true
}
func readProcesses(ctx context.Context, names []string, r *rawHost) {
	s := &r.snapshot
	selected := map[string]bool{}
	for _, n := range names {
		selected[n] = true
	}
	ownPID := int32(os.Getpid())
	ownName := "xboard-node"
	selected[ownName] = true
	rows := map[string]*Process{}
	for name := range selected {
		rows[name] = &Process{Name: name, Status: "missing", RSSBytes: nil}
	}
	pids := []int32{ownPID}
	var err error
	if len(names) > 0 {
		pids, err = process.PidsWithContext(ctx)
	}
	if err != nil {
		s.Capabilities.Processes = capability(err)
		s.failure("processes", err)
		for _, p := range rows {
			p.Status = "unknown"
			s.Processes = append(s.Processes, *p)
		}
		sort.Slice(s.Processes, func(i, j int) bool { return s.Processes[i].Name < s.Processes[j].Name })
		return
	}
	var partialErr error
	// Process membership is kept in a private CPU grouping map below; no args,
	// environment or user identity is ever read. Executable symlinks may be
	// used locally to recover a basename; no paths are uploaded.
	groups := map[string][]int32{}
	for _, pid := range pids {
		p := &process.Process{Pid: pid}
		if ctx.Err() != nil {
			partialErr = ctx.Err()
			break
		}
		name := ownName
		if p.Pid != ownPID {
			var e error
			name, e = processName(ctx, p.Pid)
			if e != nil {
				if !errors.Is(e, os.ErrNotExist) {
					partialErr = e
				}
				continue
			}
		}
		row, ok := rows[name]
		if !ok {
			continue
		}
		row.Status = "running"
		row.Instances++
		groups[name] = append(groups[name], p.Pid)
		if row.PID == nil || p.Pid < *row.PID {
			row.PID = ptr(p.Pid)
		}
		if usage, e := p.MemoryInfoWithContext(ctx); e == nil {
			if row.RSSBytes == nil && row.Instances == 1 {
				row.RSSBytes = ptr(uint64(0))
			}
			if row.RSSBytes != nil {
				*row.RSSBytes = boundedSum(*row.RSSBytes, usage.RSS)
			}
		} else {
			row.RSSBytes = nil
			s.failure("process_memory", e)
			s.Capabilities.Processes = capability(e)
		}
		t, e := p.TimesWithContext(ctx)
		birth, be := p.CreateTimeWithContext(ctx)
		if e == nil && be == nil {
			r.processCPU[p.Pid] = processCounter{seconds: t.User + t.System, created: birth}
		} else {
			if e == nil {
				e = be
			}
			s.failure("process_cpu", e)
			s.Capabilities.Processes = capability(e)
		}
	}
	if partialErr != nil {
		s.Capabilities.Processes = capability(partialErr)
		s.failure("processes", partialErr)
	}
	for _, p := range rows {
		if partialErr != nil && p.Status == "missing" {
			p.Status = "unknown"
		}
		s.Processes = append(s.Processes, *p)
	}
	sort.Slice(s.Processes, func(i, j int) bool { return s.Processes[i].Name < s.Processes[j].Name })
	// Keep all members for CPU aggregation in private raw state.
	r.members = groups
}
