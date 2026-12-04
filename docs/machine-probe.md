# Machine probe v1

The additive wire contract is `contracts/machine-probe-v1.json`. Machine mode
starts an independent scheduler using the existing machine ID and token. It
never changes the old `/machine/status` request or proxy listeners. Configuration
must first be accepted from `/machine/probe/config`; an older panel returning
404/405 leaves the old heartbeat and services running. The panel default enables
host sampling and contains no network targets.

The scheduler has separate configuration (60s), host sampling (configured
30–300s), four network workers (at most 16 tasks), and report/retry (10s) loops.
API requests and each complete network task have a 10s deadline. Revision changes
cancel old work and discard old snapshots, including an A → B → A configuration
sequence. Failed delivery retains the exact random 128-bit sample/result IDs.
Samples older than 600s are discarded and resampled; an invalid 422 response is
not retried until new samples exist. No empty reports are sent.

Host CPU, process CPU, interface bandwidth and disk I/O have independent counter
baselines. Their first sample, reset counters and failed collection have null
rates. OS uptime comes from gopsutil host uptime, rather than Node process age.
Disk mounts and I/O devices are separate lists. Interface totals exclude
loopback and common bridge/container/tunnel names, and `included_in_totals`
identifies each included interface. All interfaces still have individual counters.

Processes include configured basenames plus this process under `xboard-node`.
Only names, PID, count, CPU and RSS leave the machine. Linux reads comm and, for
truncated names, the executable symlink's basename. It deliberately avoids
`gopsutil.Process.Name`, whose long-name fallback reads command-line arguments.
Darwin uses the kernel name and marks truncated names unsupported/unknown;
other platforms mark process-name collection unsupported. No argv or environment
is read. An incomplete name scan makes unobserved processes unknown rather than
missing. Process CPU follows the usual per-core convention and may exceed 100%.

HTTP probes use a separate unauthenticated transport with no environment proxy,
cookies, request body, response-body reads or redirects. URLs with userinfo,
query or fragment are rejected. HTTP response status must match the configured
expected status; HTTPS validates certificates. TCP failures have no packet-loss
fields. ICMP uses raw sockets and validates source IP, echo ID, sequence and a
random nonce. Lack of raw-socket permission is unsupported/permission_denied,
with null packet statistics. Raw sockets may require root or CAP_NET_RAW; the
implementation does not change service permissions.

Validation:

```sh
go test -race ./internal/probe ./internal/panel ./internal/machine
go test -mod=readonly -tags='with_quic with_utls with_wireguard with_acme with_clash_api' ./...
go vet -mod=readonly -tags='with_quic with_utls with_wireguard with_acme with_clash_api' ./...
XBOARD_PROBE_ICMP_INTEGRATION=1 go test -run TestRealICMPLoopback -v ./internal/probe
```

The ICMP integration test requires local raw-socket permission. It can run in an
owned Linux container with network mode `none` and only `NET_RAW`; it uses only
127.0.0.1. The normal test suite skips this explicit integration test and covers
permission denial, correlation, real TCP/HTTP/HTTPS loopback, cancellation,
collection failures, scheduler concurrency and retry identity without privilege.

The first SIGTERM/SIGINT allows a complete 150-second normal drain, including
final traffic delivery and service cleanup. A second explicit signal still
forces immediate exit. The generated systemd unit uses `TimeoutStopSec=180`,
leaving another 30 seconds beyond the application budget. Existing units must be
inspected and given at least this timeout before a controlled upgrade; systemd's
global default must not shorten the drain. Allow at least 240 seconds for the
outer upgrade/SSH operation, then verify the process has actually exited before
replacing the binary. Keep the existing machine ID, token, configuration and
certificate paths. Do not replace a running executable or use the upstream
upgrade path as a custom release path. These source changes do not edit an
installed unit, deploy a binary, or change credentials.
