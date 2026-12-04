package controlplane

import (
	"context"

	"github.com/cedar2025/xboard-node/internal/model"
)

type EventType string

const (
	EventSyncConfig    EventType = "sync.config"
	EventSyncUsers     EventType = "sync.users"
	EventSyncUserDelta EventType = "sync.user.delta"
	EventSyncDevices   EventType = "sync.devices"
)

type Event struct {
	ConfigAttempt *ConfigAttempt
	Type          EventType
	Config        *model.NodeSpec
	Users         []model.UserSpec
	DeltaAction   string
	DeltaUsers    []model.UserSpec
	DeviceUsers   map[int][]string
}

type StatusChange struct {
	Connected   bool
	NeedsResync bool
}

type APIMetrics struct {
	Success uint64
	Failure uint64
}

type Bootstrap struct {
	ConfigAttempt *ConfigAttempt
	PushInterval  int
	PullInterval  int
	Push          PushClient
	Config        *model.NodeSpec
	Users         []model.UserSpec
	Mailbox       *NodeMailbox
}

type Snapshot struct {
	ConfigAttempt *ConfigAttempt
	Config        *model.NodeSpec
	Users         []model.UserSpec
}

type ReportPayload struct {
	Traffic map[int][2]int64
	Alive   map[int][]string
	Online  map[int]int
	CPU     float64
	Mem     [2]uint64
	Swap    [2]uint64
	Disk    [2]uint64
	Metrics map[string]interface{}
}

type PushClient interface {
	Run(ctx context.Context)
	IsConnected() bool
	SendDeviceReport(devices map[int][]string)
}

type Source interface {
	Initial(ctx context.Context, metricsFn func() map[string]interface{}, events chan<- Event, statuses chan<- StatusChange) (Bootstrap, error)
	Poll(ctx context.Context) (Snapshot, error)
	Discover(ctx context.Context, metricsFn func() map[string]interface{}, events chan<- Event, statuses chan<- StatusChange) (PushClient, error)
	Metrics() APIMetrics
	SupportsPolling() bool
	SupportsDiscovery() bool
}

// ConfigETagCommitter is implemented by sources that cache panel config ETags.
// A fetched ETag is only committed after the service accepts the snapshot.
type ConfigETagCommitter interface {
	CommitConfigETag()
}

// UsersETagCommitter is implemented by sources that cache panel user ETags.
// A fetched ETag is committed only after the service applies the user state.
type UsersETagCommitter interface {
	CommitUsersETag()
}

type Sink interface {
	Report(payload ReportPayload) error
	ReportDevices(push PushClient, devices map[int][]string)
	SupportsReporting() bool
	SupportsDeviceReports() bool
}

type ControlPlane interface {
	Source
	Sink
}
