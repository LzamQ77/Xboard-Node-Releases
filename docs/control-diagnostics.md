# Machine control diagnostics and configuration receipts v1

This optional extension is sent once in `control_diagnostics` on the authenticated
machine status request. It is independent of host/network probes and existing
per-node API metrics. Standalone/node-mode does not send this machine extension.
Older panels may omit revisions or ignore the extension; service behavior and
ETag acceptance continue unchanged. The canonical schema and examples are in
`docs/contracts/control-diagnostics-v1.json` and `docs/contracts/fixtures/`.

The random process ID and increasing sample sequence identify observations from
one machine process. HTTP observations are shared by machine and `ForNode`
clients. Probe endpoint requests are excluded. Each HTTP request is counted once,
after body validation/close, including invalid responses. Error output contains
fixed categories, never raw remote errors, hostnames, URLs, credentials or config.
WS observations refer to the current effective client: authenticated connection,
actual received messages, successfully written pongs, closure and actual retry
attempts/deadlines. In v1, `last_received_at` starts at successful authentication
and then tracks received JSON messages; an explicit authentication rejection is
represented by its close time/error category without a successful receive time.
A queued pong is not a successful write. REST fallback refers
to control synchronization, and needs an actually served REST config/users call.
After an authenticated socket closes, a new successful REST response is required
before takeover is reported; startup REST evidence is insufficient during the
disconnect grace period. Process-local monotonic clocks enforce this ordering.
None of these observations prove that a user's proxy traffic can reach the Internet.

Receipts cover all currently assigned, enabled, non-shadow nodes, including failed
starts. Removed nodes disappear. An oversized list is omitted rather than silently
truncated. The receipt observes actual kernel state and current cached user count
independently of the last configuration attempt. Previous successful revision and
application time remain historical evidence when a newer attempt fails. Config
normalization, runtime validation, certificate, start and reload failures yield
bounded categories. REST attempts travel to the service loop before observation,
so superseded asynchronous responses cannot replace a newer WS receipt.

`received` means a config response arrived; `validated` means runtime validation
succeeded; `applied` requires an actual successful kernel Start/Reload in this
process. With no users, the config is cached and its ETag can be committed, while
the receipt stays validated and the kernel stays stopped. Users-only changes do
not mint a revision. A later genuine kernel start can apply the desired revision.

PHP supplies opaque HMAC revisions. Go never substitutes an unsalted raw config
hash. Revision and receive-time metadata are excluded from Go's existing runtime
hash. A new revision with identical normalized runtime configuration stays
validated without a restart or fabricated `applied_at`; the previous successful
revision/time remain visible. Re-acknowledging the same genuinely applied revision
retains its original application time. This conservative rule also covers app-key
rotation and PHP `base_config` changes that do not alter the normalized node
runtime. Current machine pull/push intervals are initialized from the machine
roster and node handshake; existing loops do not dynamically rebuild their timers
on every roster/config response. This feature reports that boundary and does not
add a timer-reload mechanism or claim those base settings were reapplied.

No production update or remote restart is part of this source change. Validate the
new wire contract against PHP and the Admin UI before a separately reviewed rollout.
