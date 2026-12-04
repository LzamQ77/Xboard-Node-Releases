// Package probe contains the isolated, opt-in network and host telemetry plane.
// Its wire format is docs/contracts/machine-probe-v1.json; it never extends the
// existing machine heartbeat or exposes a new listening service.
package probe

import (
	"crypto/rand"
	"encoding/hex"
)

type Task struct {
	ID              string `json:"id"`
	Name            string `json:"name"`
	Type            string `json:"type"`
	Target          string `json:"target"`
	Port            *int   `json:"port"`
	Enabled         bool   `json:"enabled"`
	IntervalSeconds int    `json:"interval_seconds"`
	TimeoutMS       int    `json:"timeout_ms"`
	PacketCount     int    `json:"packet_count"`
	ExpectedStatus  *int   `json:"expected_status"`
}
type Config struct {
	Enabled                bool     `json:"enabled"`
	Revision               string   `json:"revision"`
	IntervalSeconds        int      `json:"interval_seconds"`
	ProcessNames           []string `json:"process_names"`
	Tasks                  []Task   `json:"tasks"`
	AlertAfterFailures     int      `json:"alert_after_failures"`
	RecoveryAfterSuccesses int      `json:"recovery_after_successes"`
	LatencyThresholdMS     *float64 `json:"latency_threshold_ms"`
	LossThresholdPct       float64  `json:"loss_threshold_pct"`
}
type System struct {
	OS            string  `json:"os"`
	Arch          string  `json:"arch"`
	UptimeSeconds *uint64 `json:"uptime_seconds"`
	CPUCores      *int    `json:"cpu_cores"`
}
type Memory struct {
	TotalBytes     uint64 `json:"total_bytes"`
	UsedBytes      uint64 `json:"used_bytes"`
	SwapTotalBytes uint64 `json:"swap_total_bytes"`
	SwapUsedBytes  uint64 `json:"swap_used_bytes"`
}
type Load struct {
	One     float64 `json:"one"`
	Five    float64 `json:"five"`
	Fifteen float64 `json:"fifteen"`
}
type Disk struct {
	Mountpoint string `json:"mountpoint"`
	Filesystem string `json:"filesystem"`
	TotalBytes uint64 `json:"total_bytes"`
	UsedBytes  uint64 `json:"used_bytes"`
}
type DiskIO struct {
	Name                string   `json:"name"`
	ReadBytes           uint64   `json:"read_bytes"`
	WriteBytes          uint64   `json:"write_bytes"`
	ReadBytesPerSecond  *float64 `json:"read_bytes_per_second"`
	WriteBytesPerSecond *float64 `json:"write_bytes_per_second"`
}
type Network struct {
	RXBytes          uint64   `json:"rx_bytes"`
	TXBytes          uint64   `json:"tx_bytes"`
	RXBytesPerSecond *float64 `json:"rx_bytes_per_second"`
	TXBytesPerSecond *float64 `json:"tx_bytes_per_second"`
}
type Interface struct {
	Name             string   `json:"name"`
	IncludedInTotals bool     `json:"included_in_totals"`
	RXBytes          uint64   `json:"rx_bytes"`
	TXBytes          uint64   `json:"tx_bytes"`
	RXBytesPerSecond *float64 `json:"rx_bytes_per_second"`
	TXBytesPerSecond *float64 `json:"tx_bytes_per_second"`
}
type Process struct {
	Name       string   `json:"name"`
	PID        *int32   `json:"pid"`
	Instances  int      `json:"instances"`
	Status     string   `json:"status"`
	CPUPercent *float64 `json:"cpu_percent"`
	RSSBytes   *uint64  `json:"rss_bytes"`
}
type Capabilities struct {
	Host       string `json:"host"`
	Disks      string `json:"disks"`
	DiskIO     string `json:"disk_io"`
	Interfaces string `json:"interfaces"`
	Processes  string `json:"processes"`
	ICMP       string `json:"icmp"`
	TCP        string `json:"tcp"`
	HTTP       string `json:"http"`
}
type CollectionError struct {
	Section string `json:"section"`
	Code    string `json:"code"`
}
type HostSnapshot struct {
	SampleID     string            `json:"sample_id"`
	SampledAt    int64             `json:"sampled_at"`
	System       System            `json:"system"`
	CPUPercent   *float64          `json:"cpu_percent"`
	CPUPerCore   []*float64        `json:"cpu_per_core"`
	Memory       *Memory           `json:"memory"`
	Load         *Load             `json:"load"`
	Network      *Network          `json:"network"`
	Disks        []Disk            `json:"disks"`
	DiskIO       []DiskIO          `json:"disk_io"`
	Interfaces   []Interface       `json:"interfaces"`
	Processes    []Process         `json:"processes"`
	Capabilities Capabilities      `json:"capabilities"`
	Errors       []CollectionError `json:"errors"`
}
type Result struct {
	ResultID        string   `json:"result_id"`
	TaskID          string   `json:"task_id"`
	CheckedAt       int64    `json:"checked_at"`
	Status          string   `json:"status"`
	LatencyMS       *float64 `json:"latency_ms"`
	PacketLossPct   *float64 `json:"packet_loss_pct"`
	PacketsSent     *int     `json:"packets_sent"`
	PacketsReceived *int     `json:"packets_received"`
	HTTPStatus      *int     `json:"http_status"`
	ErrorCode       *string  `json:"error_code"`
}
type Report struct {
	SchemaVersion  int           `json:"schema_version"`
	ConfigRevision string        `json:"config_revision"`
	Host           *HostSnapshot `json:"host"`
	Results        []Result      `json:"results"`
}

func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
func ptr[T any](v T) *T { return &v }
