package probe

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

func TestHostRatesStartUnknownAndUseIndependentDeviceBaselines(t *testing.T) {
	now := time.Unix(1000, 0)
	cycle := 0
	collector := &HostCollector{now: func() time.Time { return now }, read: func(context.Context, []string) rawHost {
		s := emptyHost()
		s.System.UptimeSeconds = ptr(uint64(99999))
		s.Interfaces = []Interface{{Name: "eth0", IncludedInTotals: true, RXBytes: uint64(100 + cycle*300), TXBytes: uint64(200 + cycle*100)}, {Name: "lo", IncludedInTotals: false, RXBytes: uint64(999 + cycle*10000), TXBytes: uint64(999 + cycle*10000)}}
		s.DiskIO = []DiskIO{{Name: "sda", ReadBytes: uint64(100 + cycle*200), WriteBytes: uint64(100 + cycle*400)}}
		s.Disks = []Disk{{"/", "ext4", 1000, 300}, {"/data", "xfs", 9000, 3000}}
		s.Processes = []Process{{Name: "xboard-node", PID: ptr(int32(7)), Instances: 1, Status: "running", RSSBytes: ptr(uint64(500))}}
		return rawHost{snapshot: s, cpu: []cpuCounter{{float64(100 + cycle*100), float64(20 + cycle*50)}, {float64(100 + cycle*100), float64(40 + cycle*25)}}, processCPU: map[int32]processCounter{7: {float64(10 + cycle*3), 1}}, members: map[string][]int32{"xboard-node": {7}}}
	}}
	first, err := collector.Collect(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if first.CPUPercent != nil || first.CPUPerCore[0] != nil || first.Network.RXBytesPerSecond != nil || first.DiskIO[0].ReadBytesPerSecond != nil || first.Processes[0].CPUPercent != nil {
		t.Fatal("first sample fabricated a rate")
	}
	if *first.System.UptimeSeconds != 99999 {
		t.Fatal("OS uptime overwritten with process uptime")
	}
	cycle++
	now = now.Add(2 * time.Second)
	second, _ := collector.Collect(context.Background(), nil)
	if *second.CPUPercent != 37.5 || *second.Network.RXBytesPerSecond != 150 || *second.Network.TXBytesPerSecond != 50 || *second.DiskIO[0].WriteBytesPerSecond != 200 || *second.Processes[0].CPUPercent != 150 {
		t.Fatalf("incorrect deltas: %+v", second)
	}
	if second.Network.RXBytes != 400 || len(second.Interfaces) != 2 || len(second.Disks) != 2 {
		t.Fatal("lost interface or mounted disk detail")
	}
	if first.SampleID == second.SampleID || len(second.SampleID) != 32 {
		t.Fatal("new sample must use fresh random128 ID")
	}
	// Reading a retained snapshot must not mutate its prior nulls.
	if first.Network.RXBytesPerSecond != nil {
		t.Fatal("published snapshot mutated")
	}
	cycle = 0
	now = now.Add(2 * time.Second)
	reset, _ := collector.Collect(context.Background(), nil)
	if reset.Network.RXBytesPerSecond != nil || reset.DiskIO[0].ReadBytesPerSecond != nil || reset.Processes[0].CPUPercent != nil {
		t.Fatal("counter reset must invalidate rates")
	}
}
func TestCollectionFailureDoesNotReuseLastMetrics(t *testing.T) {
	now := time.Unix(1000, 0)
	failed := false
	c := &HostCollector{now: func() time.Time { return now }, read: func(context.Context, []string) rawHost {
		s := emptyHost()
		if failed {
			s.Capabilities.Interfaces = "permission_denied"
			s.failure("interfaces", os.ErrPermission)
		} else {
			s.Interfaces = []Interface{{Name: "eth0", IncludedInTotals: true, RXBytes: 100, TXBytes: 200}}
		}
		return rawHost{snapshot: s}
	}}
	c.Collect(context.Background(), nil)
	failed = true
	now = now.Add(time.Second)
	s, _ := c.Collect(context.Background(), nil)
	if s.Network != nil || len(s.Interfaces) != 0 || s.Capabilities.Interfaces != "permission_denied" || s.Errors[0].Code != "permission_denied" {
		t.Fatal("collection failure turned into zero or stale metrics")
	}
	failed = false
	now = now.Add(time.Second)
	s, _ = c.Collect(context.Background(), nil)
	if s.Network.RXBytesPerSecond != nil {
		t.Fatal("rate bridged a failed sample")
	}
	if collectionCode(errors.New("credential secret")) != "collection_error" {
		t.Fatal("unsafe error category")
	}
}
func TestPIDReuseAndMissingCPUDoNotFabricateZero(t *testing.T) {
	now := time.Unix(1000, 0)
	birth := int64(1)
	hasCPU := true
	c := &HostCollector{now: func() time.Time { return now }, read: func(context.Context, []string) rawHost {
		s := emptyHost()
		s.Processes = []Process{{Name: "xboard-node", PID: ptr(int32(7)), Instances: 1, Status: "running"}}
		raw := rawHost{snapshot: s, members: map[string][]int32{"xboard-node": {7}}, processCPU: map[int32]processCounter{}}
		if hasCPU {
			raw.processCPU[7] = processCounter{10, birth}
		}
		return raw
	}}
	c.Collect(context.Background(), nil)
	birth = 2
	now = now.Add(time.Second)
	s, _ := c.Collect(context.Background(), nil)
	if s.Processes[0].CPUPercent != nil {
		t.Fatal("PID reused CPU baseline")
	}
	hasCPU = false
	now = now.Add(time.Second)
	s, _ = c.Collect(context.Background(), nil)
	if s.Processes[0].CPUPercent != nil {
		t.Fatal("unavailable CPU became zero")
	}
}
func TestRealHostCollectionIncludesOnlyRequestedProcessesAndSelf(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := NewHostCollector().Collect(ctx, []string{"xboard-impossible-process"})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, p := range s.Processes {
		if p.Name != "xboard-node" && p.Name != "xboard-impossible-process" {
			t.Fatalf("unrequested process leaked %s", p.Name)
		}
		if p.Name == "xboard-node" && p.PID != nil && *p.PID == int32(os.Getpid()) && p.Status == "running" {
			found = true
		}
	}
	if !found {
		t.Fatalf("Node process missing: %+v", s.Processes)
	}
	if s.System.OS == "" || s.System.Arch == "" || len(s.SampleID) != 32 {
		t.Fatal("missing host identity")
	}
	for _, e := range s.Errors {
		if strings.Contains(e.Code, " ") {
			t.Fatal("raw errors escaped")
		}
	}
}
