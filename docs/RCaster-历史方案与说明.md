# RCaster 历史方案与说明

> 本文件由原根目录 `README.md` 改名保留，用于记录项目演进、设计取舍和历史验证过程。
> 它可能包含仅供内部参考的部署背景，不应作为新的项目入口文档，也不应包含或传播任何真实凭据。

RCaster is a Rust NTRIP Caster implemented from the design in
[`rust-rewrite-plan.md`](rust-rewrite-plan.md).

## Current state

The repository contains the Gate 1 source-fencing and user-admission
foundations plus the current standalone and clustered Caster implementation:

- `rcaster-core` contains the in-process dispatch fence and a bounded NTRIP1/2
  protocol layer covering request heads, Basic auth, body framing, incremental
  chunked decoding, and NTRIP1/2 response encoding.
- `rcaster-core` also contains an incremental RTCM3/RTCM2/BINEX/CMR/NMEA demux
  with CRC24Q, RTCM2 6-of-8 parity, BINEX checksum/CRC16, Trimble packet
  checksum, frame resynchronization, correction detection, and message-number
  profiling.
- RTCM3 profiling includes MSM metadata, 1005/1006 or NMEA GGA position
  extraction, and 1033 antenna/receiver metadata with station ID extraction.
- RTCM2, BINEX, and CMR/CMR+ are currently format-level sources: their complete
  records are validated and forwarded, but their observation fields are not
  semantically decoded.
- RTCM3 MSM headers expose satellite and signal counts from their masks.
- RTCM3 MSM profiles now expose the actual satellite and signal IDs from the
  masks; admin/public monitor snapshots include these arrays.
- NMEA GSV parsing adds satellite system, PRN, elevation, azimuth and SNR to the
  live profile; the public monitor renders these as an SVG skyplot.
- RTCM3 MSM4–7 observation cells now decode pseudorange, carrier phase, Doppler,
  lock time, half-cycle ambiguity and C/N0 for GPS, GLONASS, Galileo, SBAS,
  QZSS, NavIC and BeiDou. GLONASS frequency-channel data is retained.
- Legacy RTCM3 1001–1004 and 1009–1012 observations decode L1/L2 pseudorange,
  carrier phase, lock time, ambiguity and C/N0 where present.
- Observation samples are bounded to the latest epoch per GNSS and are exposed
  in the admin and public monitor profiles. The skyplot falls back to the
  maximum RTCM C/N0 when GSV SNR is absent.
- Source admission policy evaluates observe/enforce mode, allowed formats,
  minimum valid frames, and required correction data.
- The listener keeps a claimed source VALIDATING until a bounded admission window
  accepts its correction frames.
- A bounded source-admission window buffers demux frames until a final decision,
  releasing original bytes only after ACCEPT and rejecting pending windows at
  byte/frame limits or EOF.
- ACCEPT freezes the DataProfile into a standard STR record; Hub sourcetable
  responses include detected format, message set, position, and device metadata.
- VALIDATING sources are hidden from the sourcetable, cannot be subscribed, and
  cannot publish packets; the local source becomes visible only after ACCEPT.
- Account snapshots model users and mountpoint ownership. The service authorizer
  verifies NTRIP1 mount passwords and NTRIP2 owner credentials with Argon2id
  outside Tokio worker threads. Successful user-password and NTRIP1 upload-password
  logins rehash legacy Argon2 parameters to the current defaults using a
  revision-checked update without changing `auth_version`.
- NTRIP, administrator and public password verification share one
  `auth_max_concurrency` semaphore (default 4); excess authentication work is
  rejected before it reaches the blocking pool.
- NTRIP source/client authentication failures also use the existing per-IP
  rolling failure window and lockout before another Argon2 verification runs.
- NTRIP client/source authentication failures are also recorded in a
  cluster-shared, short-TTL etcd window, so moving to another Caster does not
  bypass the five-failure lockout. Administrator and public web login failures
  use the same shared window for both IP and username keys.
- `rcaster_auth_failure_fallback_total` counts shared authentication limiter
  failures that degraded to node-local protection because etcd was unavailable.
- Prometheus alert rules and operator procedures are provided in
  [`deploy/prometheus/rcaster-alerts.yml`](deploy/prometheus/rcaster-alerts.yml)
  and [`docs/runbooks/rcaster.md`](docs/runbooks/rcaster.md).
- Linux builds expose `rcaster_process_resident_memory_bytes` and
  `rcaster_process_open_fds` for soak and leak investigations; unsupported
  platforms report `NaN`.
- Linux builds expose `rcaster_node_clock_offset_seconds` and
  `rcaster_node_clock_synchronized` from chrony when available, with an
  `adjtimex` fallback.
  Prometheus computes cluster skew from the difference between node offset
  maxima and minima; unavailable readings report `NaN`.
- `rcaster-service` contains atomic etcd source claims, activation, and cleanup.
- The service also contains a bounded Tokio request-head reader that preserves
  bytes read past the NTRIP Header boundary for the body state machine.
- NTRIP2 sourcetable requests can reuse a connection when the client explicitly
  requests keep-alive; data-stream requests still close after one response.
- NEAR core selection now filters RTCM3-only usable sources, computes Haversine
  distance, applies HDOP/position uncertainty and switches after a stable
  observation window.
- NEAR subscribers can provide `Ntrip-GGA` at connect time and subsequent NMEA
  GGA lines; selected local or relayed correction data is filtered to RTCM3.
- NEAR switches establish the next source before replacing the current
  subscription and replay that source's cached 1005/1006 station frame at the
  switch boundary.
- Advertised NEAR mountpoints are emitted as one synthetic RTCM3 STR row and are
  excluded from normal source uploads and NEAR candidate selection.
- A minimal TCP NTRIP listener routes authorized source uploads and client
  subscriptions through an in-memory, single-source fan-out hub.
- A cluster admission runtime creates lease-bound client/source sessions through
  the shared admission coordinator, supervises its caster lease, and releases
  sessions and claims explicitly.
- A shared cluster runtime handle safely serializes concurrent admissions from
  multiple listener connections; this favors correctness over per-node batching
  throughput.
- The NTRIP listener can use that cluster runtime for source/client admission;
  connection guards release etcd sessions and claims asynchronously on close.
- Cluster-owned sources check the Caster lease before every publish. A lost or
  unrenewable lease immediately closes the source socket, which drops its Hub
  lease and disconnects subscribers before any later correction packet is
  forwarded. The lease-health watch also closes a completely silent source
  without waiting for its next read or read timeout.
- Cluster runtimes watch Caster Config from revision + 1, use the latest snapshot
  for each admission, stop new admission when Watch becomes unhealthy, and
  resynchronize after stream cancellation, compaction, or reconnect.
- Cluster runtimes watch `runtime/sources/`; ACTIVE records now carry the final
  STR and are merged into each Caster's public sourcetable. VALIDATING sources
  remain private, and source deletion removes the remote STR entry.
- Cluster runtimes also watch `online/users/` and expose a local session count;
  Prometheus session metrics no longer require a periodic etcd Range.
- An owner-side relay gRPC stream validates cluster, source generation, and
  source connection identity before subscribing to the local ACTIVE source.
  Edge casters share one on-demand upstream relay per remote mountpoint.
- Optional `health_bind` exposes `/health/live`, `/health/ready`, and `/metrics`;
  readiness follows config, blacklist, source-watch, and lease health. Metrics
  include config generation, source admission counters, active sources,
  listener connections, subscribers, visible cluster sessions, relay count, and aggregate source
  packet/byte/valid-frame/CRC counters.
- `rcaster_cluster_dependency_healthy{kind=...}` reports lease, config,
  blacklist, source-watch and account-watch health independently, making the
  cause of `readiness=false` directly visible.
- `rcaster_source_rejections_total{reason=...}` separates no-valid-frame,
  format, missing-correction-data and unknown-data admission failures.
- `/metrics` can require `Authorization: Bearer <health_metrics_token>`. Binding
  health to `0.0.0.0` or `[::]` requires that token; readiness and liveness
  probes remain unauthenticated for load balancers.
- Optional `admin_bind` exposes mTLS management routes for cluster status,
  users, mountpoints, blacklist rules, sources, source detail, stream summary,
  sessions, relays, config status, versions, and NEAR state. Password and
  upload-password hashes are never returned.
- Cluster users and mountpoints are stored under etcd `config/users/` and
  `config/mounts/`, watched by every Caster, and used by NTRIP authentication
  without restart. Management updates use revision CAS.
- The connection command watcher also watches `config/users/`; disabling or
  deleting a user cancels every locally bound client and source connection for
  that user, while new authentication immediately uses the updated account.
  User updates also cancel local administrator and public monitor WebSockets;
  the one-second authorization poll remains as a fallback when Watch is down.
- Authentication results carry user and Mountpoint etcd revisions into client
  and source admission. The final session/claim transaction compares both
  revisions, so a Watch-delayed old password or disabled Mountpoint cannot
  create online state after it changes.
- The admin API supports user and mountpoint create/update/delete, including
  owner checks, password hashing, and deletion guards for referenced accounts
  and active sources.
- Disabling a mountpoint with an ACTIVE source now records the disabled state,
  writes an owner disconnect command, and returns `affected_connections`.
  Delete remains 409 by default; `?force=true` requests owner cleanup and waits
  up to five seconds for the source route to disappear before deleting.
- `DELETE /admin/v1/sources/{mountpoint}` and
  `DELETE /admin/v1/sessions/{id}` write short-lease owner commands and return
  202. The owner Caster cancels the local connection, then its normal guards
  release the etcd session/source claim.
- `GET /admin/v1/users/{id}/sessions` filters the cluster session snapshot by
  user ID.
- High-value management writes produce local append-only JSONL audit events with
  request ID, actor, source IP, action, target and result. Set `audit_log` in the
  node config to enable it; `GET /admin/v1/audit` reads recent records across
  rotated files. Rotation defaults to 16 MiB and retention to 90 days, set by
  `audit_max_bytes` and `audit_retention_days`. A startup/hourly janitor removes
  expired rotated files even when no new audit events arrive.
- Administrator accounts can log in through the mTLS management listener. The
  browser receives a short-lived HttpOnly session Cookie, unsafe requests
  require CSRF, and automation can create and revoke bearer API tokens with
  `admin:read`/`admin:write` scopes and optional expiry.
- Upgrade mutations require the dedicated `upgrade:write` scope;
  `admin:write` alone cannot preview, start, cancel or roll back upgrades.
- An API token can only create child tokens whose scopes are a subset of its
  own scopes, preventing privilege escalation through token minting.
- API token authentication records `last_used_at` in a separate TTL key at
  most once per hour, so requests do not rewrite or shorten the token's own
  expiry lease.
- Session cookies are path-scoped to `/admin` for management and `/api/v1` for
  the public API, reducing exposure to unrelated listener routes.
- Session and API-token secrets use SHA-256 because they are 256-bit random
  values; existing Argon2 token records remain accepted as a compatibility
  fallback. User passwords continue to use Argon2id.
- The mTLS admin listener serves a small login-driven HTML dashboard at
  `/admin/` for cluster status, users, mountpoints, blacklist, sources, relays,
  sessions, and API tokens, refreshing every five seconds. It can create, edit,
  and delete users, mountpoints, and blacklist rules using revision checks and
  inspect per-source health/profile.
- `GET /admin/v1/ws?mountpoint=...` upgrades authenticated management requests
  to WebSocket and publishes one aggregate `monitor_snapshot` per second. Only
  parsed profile, health, STR and subscriber data is sent; raw correction bytes
  never leave the Caster. Remote streams reuse the local relay for monitoring.
- Admin and public WebSockets reject a browser `Origin` that does not match the
  original HTTPS `Host`; requests without `Origin` remain available to
  non-browser clients. Reverse proxies must preserve the external Host header.
- `POST`/`DELETE /admin/v1/streams/{mountpoint}/monitor` advertise and cancel
  that WebSocket. Cancellation closes every administrator monitor for the
  mountpoint, and `GET /admin/v1/near/clients` exposes active synthetic NEAR
  sessions.
- Optional `public_bind` starts a separate HTTPS listener without a client
  certificate. It serves anonymous `GET /api/v1/public/str`,
  `GET /api/v1/mountpoints`, and GeoJSON
  `GET /api/v1/public/map/stations`, filtering out `advertise=false` mounts and
  omitting owner IDs, IPs, secrets, and raw data. It reuses `tls_certificate`
  and `tls_private_key`.
- Optional `proxy_protocol` accepts HAProxy PROXY v1/v2 headers before TLS or
  NTRIP parsing, but only from configured `trusted_l4_cidrs`. Reported client
  and source IPs feed blacklist, quota, sessions, cooldown and audit records.
- NTRIP, public HTTPS, and mTLS admin listeners watch their certificate,
  private-key, and trusted client-CA files and atomically replace the acceptor
  for new connections. Invalid or partially updated files keep the previous
  working certificate. Certificate expiry produces WARNING logs at 30 days and
  CRITICAL logs at 14, 7, and expiry. `/metrics` exposes
  `rcaster_tls_certificate_expires_seconds`, and `/admin/v1/versions` returns
  `tls_certificate_expires_at`.
- The public listener also serves a small login-driven station page at `/`.
  Ordinary users can log in with `web_enabled=true`, request a 60-second,
  single-use monitor ticket bound to their IP and mountpoint, and open a public
  monitor WebSocket. The ticket is delivered as a path-scoped HttpOnly cookie;
  query-string tickets are rejected. Consumption uses a revision-checked etcd
  delete and clears the cookie during the WebSocket handshake.
- The public page renders station GeoJSON as an inline SVG scatter map and
  plots persisted bitrate history with an inline canvas chart. Current MSM
  satellite and signal IDs are rendered as live badges.
- The station map supports wheel zoom, pointer dragging and clicking a station
  to start its monitor. With `public_map_tiles` configured it renders HTTPS XYZ
  raster tiles with attribution and restricts the page CSP to that tile origin;
  without tiles it keeps the offline SVG scatter-map fallback. Pan/zoom and
  periodic refreshes request only the current map bbox. At low zoom nearby
  stations are grouped into clickable count clusters.
- Public STR, mountpoint, map and history JSON responses include a content ETag
  and use `If-None-Match` with a five-second public cache. Responses of at
  least 128 bytes support Brotli and gzip `Accept-Encoding` negotiation with
  encoding-specific ETags.

```json
"public_map_tiles": {
  "url_template": "https://tile.example.com/{z}/{x}/{y}.png",
  "attribution": "© Example Maps",
  "min_zoom": 1,
  "max_zoom": 18
}
```

Only deploy a tile source whose terms and usage limits permit your traffic.
The URL must be HTTPS and contain all three `{z}`, `{x}`, and `{y}` placeholders.

For an L4 load balancer that emits PROXY Protocol:

```json
"proxy_protocol": {
  "trusted_l4_cidrs": ["10.20.0.0/24"]
}
```

When enabled, every trusted L4 connection must send a valid v1 or v2 header.
A header sent by any other peer is rejected rather than trusted.
- Public login uses the same per-IP/per-username attempt window and failure
  lockout policy as administrator login.
- Public monitor WebSockets enforce node-wide 2000, per-user 2 and per-IP 4
  concurrent connection limits, plus 200 viewers per mountpoint. Monitor ticket
  starts are limited to 30 per user per minute.
- Stream summary includes the frozen DataProfile byte/frame/CRC/message/MSM
  counters captured at source acceptance.
- Admission-fed sources refresh their Hub profile while streaming, so stream
  summary also reports current CRC error counts and ratio.
- Sources without an admission window use the same incremental parser as a
  passive analysis path, so their live profile and correction/CRC health stay
  current without changing raw byte forwarding.
- Hub also tracks live packet count, byte count and last-packet age for each
  ACTIVE source; stream summary returns these health fields plus a rolling
  5-second bitrate estimate.
- Hub records a bounded 5-minute, one-sample-per-second health history.
  `GET /admin/v1/streams/{mountpoint}/history` and
  `GET /api/v1/public/streams/{mountpoint}/history` expose recent packet,
  byte, bitrate and warning points.
- Set `history_db` in node config to persist that ring in a local redb file.
  Active-source history is restored on startup and saved once per second.
- Stream summary raises `STREAM_HEALTH_WARNING` when no packet has arrived for
  over 10 seconds, no valid correction has arrived for the same window, or CRC
  errors exceed 10% of integrity attempts.
- Node config can override these defaults with `source_stale_after_ms` and
  `source_max_crc_ratio`.
- Cluster Caster Config can override the same thresholds through
  `source_health.observation_timeout_s` and
  `source_health.crc_error_ratio_max`; running Hubs apply changes without a
  restart.
- Caster Config `limits.max_source_bitrate_bps` applies a one-second ingress
  limit before fan-out. Exceeding sources are broadcast no further and their
  connection is closed; relayed inputs use the same Hub limit.
- Hub also enforces `max_sources`, `max_subscribers` and
  `max_subscribers_per_source`; these limits update with Caster Config and
  reject new claims/subscriptions without affecting existing streams.
- Sources waiting for admission have a separate `max_validating_sources`
  budget, defaulting to 64 locally and in Caster Config. Accepted sources stop
  consuming that budget immediately.
- Standalone config also enforces `validation_buffer_max_bytes` (64 MiB by
  default) against the worst-case product of `max_validating_sources` and
  per-source admission `max_bytes`.
- The listener enforces node-wide `max_connections` before request parsing or
  authentication, covering plain NTRIP and TLS connections with one shared
  budget. The default is 3000.
- A shared accept-rate token bucket defaults to `accept_rate_per_second=1000`
  across plain and TLS listeners, bounding handshake and reconnect storms
  before a connection slot or request buffer is allocated.
- `GET /admin/v1/config`, `PUT /admin/v1/config`, and
  `POST /admin/v1/config/apply` read and publish generation-checked Caster
  Config. Published changes propagate through the existing config Watch.
- `POST /admin/v1/config/reload` forces a linear etcd read and replaces the
  local snapshot when its revision is newer; continued Watch failures still make
  readiness unhealthy.
- `GET/POST /admin/v1/maintenance` toggles node maintenance. Maintenance makes
  readiness false and rejects new NTRIP/TLS connections while existing streams
  continue; the state is also published in `runtime/version-status`. Set
  `maintenance_state` to a local file to persist and restore the state after a
  process restart.
- Each successful config publish archives the new generation atomically under
  `config/revisions/{generation}`; `GET /admin/v1/config/revisions` lists recent
  configurations. `config_revision_retention` defaults to 200 and bounds the
  archive; pruning failure does not roll back the successful config publish.
- Each Caster publishes a lease-bound `runtime/version-status/{caster_id}`
  record with version, build, OS/arch, schemas, runtime epoch, relay endpoint and
  health. `GET /admin/v1/versions` returns the cluster-wide node view. Health
  changes rewrite the record only when the value changes.
- `POST /admin/v1/operations/preview` and `POST /admin/v1/operations` support
  previewing and executing `config.rollback`; operation state is persisted under
  `runtime/operations/{operation_id}` and can be read from the management API.
- Upgrade manifests require an Ed25519 signature from a node-configured trusted
  key. Preflight validates the target OS/arch, N/N-1 schemas, artifact host,
  SHA-256, active node health and the requested edge-before-core order. It also
  rejects active etcd alarms, a missing leader/member list, and backend usage
  above 90% of the configured/default quota.
- `POST /admin/v1/upgrades/preview` returns a state-bound digest; starting an
  upgrade requires that digest, so node versions or Caster Config changes force
  a new preview. `POST /admin/v1/upgrades`, operation GET, cancel and rollback
  are available under that route.
- A rollout holds `locks/upgrade/global`, writes one
  `runtime/upgrade-commands/{operation}/{caster}` at a time, waits for a healthy
  node version plus the stability window, and stops on failure. Node results are
  persisted under `runtime/upgrade-states/`.
- The separate `rcaster-updater` binary supervises the service, downloads only
  the signed HTTPS artifact, verifies its SHA-256 again, switches A/B slots and
  restores the previous slot when readiness fails.
- `GET /admin/v1/sources/{mountpoint}/health` exposes the same local profile and
  live health counters as a dedicated owner-side health response, including the
  age of the latest recognized correction record.
- When the source is owned by another Caster, admin health uses the internal mTLS
  relay service to query the owner.
- Blacklist rules support `POST`/`PATCH /admin/v1/blacklist`, detail GET, and
  revision-checked `DELETE /admin/v1/blacklist/{id}` with CIDR uniqueness and
  etcd CAS.
- Cluster runtimes also watch `config/blacklist/`; dynamic CIDR quota=0 denies
  clients before authentication while source uploads ignore IP rules.
- After the claim succeeds, source records become ACTIVE either immediately in
  legacy mode or only after the admission window accepts; disconnect removes
  claim, source record, and session.
- User and IP admission locks serialize quota checks and conditionally commit session indexes.
- Source admission commits the owner session and source claim in one transaction.
- Enforce-mode source rejection writes a cluster-wide 30-second cooldown keyed
  by mountpoint and source IP. Reconnecting sources receive 429; admins can list
  and clear cooldowns through `/admin/v1/source-cooldowns`.
- Client and source admission reject stale Caster Config revisions and resume after reloading.
- Integration tests verify single-claim ownership and stale-owner fencing after lease expiry.
- Integration tests verify final-slot races, stale lock takeover, atomic source rollback,
  cluster-wide user limits, and IP quota isolation.
- Integration tests verify stale configuration rejection and recovery for clients and sources.
- The admission spike record is in
  [`docs/superpowers/reports/2026-11-22-etcd-admission-spike.md`](docs/superpowers/reports/2026-11-22-etcd-admission-spike.md).

The lock-based design saturated at roughly 100/s for one hot user and roughly
66/s for one shared NAT IP. Revision records sustained 1000 admissions/s for
unique users, but still saturated near 130/s for hot scopes. The selected
coordinator prototype batches admissions under one lease-fenced owner and
sustained 1000/s for hot users and shared NAT IP with p99 around 20 ms.
The same workload over a loopback gRPC channel sustained roughly 992–994/s;
gRPC now requires internal mTLS, a cluster-scoped service token, and
`admission:write` authorization.
Service tokens can be rotated without restart and support optional per-token
token-bucket rate limits.
Admission mTLS server certificates and trusted client CAs can be rotated for
new TLS connections without restarting the listener.
Cluster Caster, coordinator, and updater etcd clients share a reloadable mTLS
channel. Changed CA, certificate, or private-key files are checked, probed
against etcd, and atomically applied to new requests; invalid material keeps
the previous credentials. Disconnected lease keepalives reconnect through the
current credential set.
If a Caster's etcd lease expires after a client-network partition, the
keepalive supervisor marks the node not ready, grants a replacement lease,
republishes version status, and returns to ready without restarting when etcd
becomes reachable again. Keepalive, lease grant, and status publication calls
are bounded by a timeout derived from the configured lease TTL.
Local mTLS RTT emulation from 20–250 ms completed successfully; real
cross-region network validation remains required.
Client and Source admissions now share the coordinator's user quota and atomic
Source claim transaction; gRPC exposes both admission types.
`rcaster-rtklib` contains a supervised, bounded decoder-worker protocol.
A fixture worker verifies crash, timeout, oversize, and restart behavior. The
optional `rtklib-ffi` feature adds a worker backed by the RTKLIB C ABI; RTKLIB
source is supplied at build time and is not vendored.
The official RTKLIB `str2str` has also been built from source and used as both
an NTRIP source uploader and subscriber against RCaster with a synthetic RTCM3
1005 stream. A real RTK base module has been validated over NTRIP2, and BKG BNC
2.13.7, Lefebure NTRIP Client 2017.07.27, and u-center 25.03 have also passed
live C63 source/subscriber checks. The Windows RTKLIB 2.5.0 `strsvr` GUI also
passed a manually configured live C63 subscription. See
[`docs/runbooks/ntrip-compatibility-matrix.md`](docs/runbooks/ntrip-compatibility-matrix.md).

A minimal standalone TCP/TLS NTRIP Caster can now be run from the `rcaster`
binary. It accepts NTRIP1/NTRIP2 source uploads, fans data out to local
subscribers, and loads users and mountpoints from a redb account database.
On Unix-like systems, Ctrl+C and SIGTERM both trigger controlled shutdown so
listener tasks stop, connection guards release admission state, and the Caster
lease is revoked before exit.

This is not production-complete: deeper RTCM2/BINEX/CMR semantic fields and
field validation remain pending. Automatic upgrades still require
operator-managed release keys and deployment/soak validation on real nodes.

## Development

Requirements:

- Rust 1.88 or newer. The 1.88 MSRV is required by the patched `time` release
  that resolves RUSTSEC-2026-0009.
- `protoc`, required by `etcd-client`.
- etcd 3.5 reachable at `http://127.0.0.1:2379`.
- Optional: an RTKLIB `v2.4.3-b34` source checkout and a working C compiler for
  the `rtklib-ffi` feature.

GitHub Actions runs formatting, Clippy, the full workspace test suite against
etcd 3.5.21, a RustSec dependency advisory scan, a real etcd client-certificate
rotation test, a three-member etcd leader-failover Watch test, a real etcd
snapshot restore drill, a real HAProxy PROXY Protocol v2 source-IP test, and a
real RTKLIB `str2str` source/client round-trip test, plus a locked release build
for pushes and pull requests.

Run a local TCP data-plane smoke or capacity probe:

```bash
cargo run -p rcaster-service --example data_plane_soak -- \
  --sources 10 --subscribers 1000 --duration-s 60 --rate-kib 100
```

For a connection-count probe, use a low correction rate so socket and task
overhead dominate:

```bash
cargo run -p rcaster-service --example data_plane_soak -- \
  --sources 1 --subscribers 10000 --duration-s 5 --rate-kib 1
```

The probe establishes connections before starting data loops, so 10,000
connections can take tens of seconds to set up while setup traffic does not
inflate the timed throughput result. Client sockets use distinct `127/8`
source addresses so repeated Windows runs do not exhaust the dynamic port
range through `TIME_WAIT` on a single loopback address. The probe closes with
zero linger and raises its accept-rate limit to the requested connection
capacity, so the result measures connection capacity rather than the default
1000/s admission rate.

For a mountpoint-count probe:

```bash
cargo run -p rcaster-service --example data_plane_soak -- \
  --sources 10000 --subscribers 1 --duration-s 5 --rate-kib 1
```

The probe reports source/subscriber throughput, post-stop connection counts,
and Linux start/max/end RSS and FD values for leak investigations.

For a cross-node relay probe against real Caster listeners, use
`cluster_soak`. It opens source streams over NTRIP2/TLS and distributes
subscribers across the supplied endpoints so remote nodes exercise relay:

```bash
cargo run -p rcaster-service --example cluster_soak -- \
  --endpoints caster-a:2102,caster-b:2102,caster-c:2102 \
  --sources 10 --subscribers 50 --duration-s 60 --rate-kib 1 \
  --mount-prefix SOAK --username soak-user --password secret \
  --ca-certificate cluster-ca.crt
```

Mountpoints must be pre-created and owned by the supplied user. The source
stream emits valid RTCM3 MSM4 1074 frames so it satisfies correction-data
admission policies. `--mount-start` selects the first numeric mountpoint.

On Unix-like systems, all TLS, etcd, coordinator, updater, and upgrade-signing
private-key files must not grant group or other permissions (`0600` or
stricter); insecure modes fail before the key is used.

Start etcd and run the workspace tests:

```bash
docker compose up -d etcd
cargo test --workspace
```

Set `RCASTER_ETCD_ENDPOINT` to test against a different etcd endpoint.

Create a consistent etcd backend snapshot without overwriting an existing file:

```bash
cargo run -p rcaster-app --bin rcaster -- etcd-backup \
  --etcd-endpoint http://127.0.0.1:2379 \
  --output backups/rcaster-$(date +%Y%m%dT%H%M%SZ).db
```

The command writes a temporary file and renames it only after all snapshot
chunks are synced. Restore with the matching etcd version's
`etcdutl snapshot restore`, start the restored cluster without application
traffic, then clear stale operational state before starting Casters:

For scheduled backups, use `--backup-dir` instead of `--output`:

```bash
rcaster etcd-backup --etcd-endpoint https://10.0.0.9:2379 \
  --backup-dir /var/lib/rcaster/etcd-backups --retention 672 \
  --etcd-ca ca.crt --etcd-certificate node.crt \
  --etcd-private-key node.key --etcd-domain etcd.internal
```

Each run creates a private `rcaster-<unix-time>.db` snapshot and prunes only
older files matching that prefix and suffix. The provided
`rcaster-etcd-backup.service` and `.timer` run every 15 minutes on one node,
use `/etc/rcaster/etcd-backup.env`, and retain 672 snapshots (seven days) by
default. The timer has a one-second accuracy window so the configured RPO
remains at most 15 minutes outside planned outages.

```bash
cargo run -p rcaster-app --bin rcaster -- etcd-recovery-prepare \
  --etcd-endpoint http://127.0.0.1:2379 \
  --cluster-id production \
  --confirm production
```

The recovery command first validates that the Caster Config, user/mountpoint
references, and password hashes are readable. It then atomically removes
`runtime/`, `online/`, and `locks/` keys while preserving the configuration and
its generation archives. `--confirm` must exactly match `--cluster-id`.
Never restore old online/session/claim runtime keys into an active cluster.

Enable periodic standalone backups in the Caster configuration:

```json
"standalone_backup_dir": "backups",
"standalone_backup_interval_s": 3600,
"standalone_backup_retention": 168
```

The running Caster reads its consistent redb account snapshot, creates a unique
timestamped directory, writes `accounts.json` and the original `caster.json`,
and syncs both files. It retains the latest 168 backups by default and prunes
only its own `standalone-*` directories. Cluster mode uses etcd snapshots
instead.

For a manual export when no Caster process holds the redb database:

```bash
cargo run -r -p rcaster-app --bin rcaster -- backup-standalone \
  --database examples/accounts.redb \
  --config examples/standalone.caster.json \
  --output-dir backups/standalone-$(date +%Y%m%dT%H%M%SZ)
```

The command refuses an existing output directory and fails if a running Caster
still holds the redb file lock. `accounts.json` contains password hashes, so
protect and encrypt standalone backups like the original database and
TLS/private-key material. On Unix-like systems, backup files are created with
mode `0600`.

To build and test the optional RTKLIB worker:

```bash
export RTKLIB_SOURCE_DIR=/path/to/RTKLIB
cargo build -p rcaster-rtklib --features rtklib-ffi \
  --bin rtklib-decoder-worker
cp target/debug/rtklib-decoder-worker /tmp/rtklib-decoder-worker
RCASTER_RTKLIB_WORKER_BIN=/tmp/rtklib-decoder-worker \
cargo test -p rcaster-rtklib --features rtklib-ffi
```

CI also builds the worker binary, copies it to a stable temporary path, and
sets `RCASTER_RTKLIB_WORKER_BIN` before running the worker integration tests.
This avoids Cargo `--test` removing or replacing the normal worker executable
while tests are starting.

To run the official RTKLIB source/client integration test:

```bash
git init /tmp/RTKLIB
git -C /tmp/RTKLIB remote add origin https://github.com/tomojitakasu/RTKLIB.git
git -C /tmp/RTKLIB fetch --depth 1 origin 71db0ffa0d9735697c6adfd06fdf766d0e5ce807
git -C /tmp/RTKLIB checkout --detach FETCH_HEAD
make -C /tmp/RTKLIB/app/str2str/gcc
RCASTER_STR2STR_BIN=/tmp/RTKLIB/app/str2str/gcc/str2str \
  cargo test -p rcaster-app --test rtklib_str2str -- --ignored
RCASTER_RTKLIB_TEST_DATA=/tmp/RTKLIB/test/data/rcvraw \
  cargo test -p rcaster-core --test real_fixtures -- --ignored
```

To verify the public BINEX stream fixture:

```bash
curl -fsSL \
  https://raw.githubusercontent.com/nav-solutions/data/ac313e643ca24e8f06bd6c280198b28c14d467a9/BIN/mfle20200105.bnx.gz \
  | gzip -dc > /tmp/mfle20200105.bnx
RCASTER_BINEX_FIXTURE=/tmp/mfle20200105.bnx \
  cargo test -p rcaster-core --test real_binex -- --ignored
```

To verify real etcd client-certificate rotation with a local TLS-capable
`etcd.exe`:

```bash
RCASTER_ETCD_BIN=/path/to/etcd \
  cargo test -p rcaster-service --test etcd_credentials_reload -- --ignored
```

Run the minimal standalone caster:

```bash
cargo run -p rcaster-app --bin rcaster -- import-accounts \
  --database examples/accounts.redb \
  --input examples/standalone.accounts.json
cargo run -p rcaster-app --bin rcaster -- serve \
  --config examples/standalone.caster.json
```

The example owner credentials are `owner` / `change-me`; the NTRIP1 mount
upload password is also `change-me`. These credentials are development-only.
Generate replacement hashes by piping a password into `rcaster hash-password`.
Set `client_auth_required` to `true` to require an enabled NTRIP user for client
subscriptions; the shipped example leaves client authentication disabled.
`client_auth_require_tls` and `source_auth_require_tls` default to `true`;
authenticated client and source requests are rejected on the plaintext listener
unless the corresponding option is explicitly set to `false`. The development
examples opt out so they can run without certificates.

Start one shared admission coordinator:

```bash
cargo run -p rcaster-app --bin rcaster -- coordinator \
  --etcd-endpoint http://127.0.0.1:2379 \
  --cluster-id development \
  --bind 127.0.0.1:19090
```

For internal mTLS, add:

```bash
--tls-certificate coordinator.crt \
--tls-private-key coordinator.key \
--client-ca cluster-ca.crt \
--service-token change-me
```

`examples/cluster.caster.json` enables etcd admission through that coordinator.
Set `relay_bind` in the same cluster block to start the internal mTLS relay
listener; `relay_endpoint` is the address other casters use to reach it.
Relay limits default to `relay_max_relays=100`, `relay_max_starting=16`,
`relay_max_inbound=500`, and `relay_idle_timeout_ms=30000`; all four can be set
in the cluster block.
Publish a Caster Config for the selected cluster before starting each Caster:

```bash
cargo run -p rcaster-app --bin rcaster -- serve \
  --config examples/cluster.caster.json
```

If `coordinator_endpoint` is omitted, the Caster starts a local coordinator for
single-process development. Multiple Caster processes should set the same
`coordinator_endpoint`; the standalone coordinator command currently uses
plaintext gRPC unless all mTLS options are provided.

Caster-side coordinator mTLS is configured under `cluster.coordinator_tls`:

```json
"coordinator_tls": {
  "ca_certificate": "cluster-ca.crt",
  "certificate": "caster.crt",
  "private_key": "caster.key",
  "server_ocsp_response": "caster.ocsp.der",
  "server_ocsp_responder": {
    "url": "https://ocsp.example.com",
    "refresh_interval_s": 3600
  },
  "server_name": "coordinator.internal",
  "service_token": "change-me"
}
```

`server_ocsp_response` optionally staples a pre-generated DER response for the
management and relay mTLS server certificate. `server_ocsp_responder`
optionally refreshes that response from an online OCSP responder instead. When
both are configured, the online response is preferred and the DER file is the
fallback for a failed fetch without a cached response. The default refresh
interval is one hour.

For the management mTLS listener, set top-level
`"admin_client_crl": "cluster.crl"` to check client certificate revocation.
CRL and CA changes are reloaded for new TLS connections; a revoked client is
rejected on its next handshake. Set `"relay_client_crl": "relay.crl"` to enable
the same client-certificate revocation check for relay gRPC. Relay CRL files
are reloaded every 10 seconds for new connections; invalid updates keep the
previous working CRL.

etcd client mTLS is configured under `cluster.etcd_tls`:

```json
"etcd_tls": {
  "ca_certificate": "etcd-ca.crt",
  "certificate": "caster-etcd.crt",
  "private_key": "caster-etcd.key",
  "domain_name": "etcd.internal"
}
```

Enable signed upgrades in the Caster config with the release public key and the
only allowed HTTPS artifact hosts:

```json
"upgrade": {
  "trusted_public_keys": ["64-hex-character-ed25519-public-key"],
  "artifact_hosts": ["updates.example.com"],
  "require_approval": true
}
```

With `require_approval=true`, `POST /admin/v1/upgrades` creates a
`PENDING_APPROVAL` operation without acquiring the rollout lock. A different
administrator must call `POST /admin/v1/upgrades/{operation_id}/approve`; the
preview digest is revalidated before the operation starts. Approval identity
uses the stable user ID, not the reusable username.

Run the service under the separate updater process. The updater starts and
restarts the service, so do not also launch the same Caster under a second
supervisor:

```json
{
  "etcd_endpoints": ["http://127.0.0.1:2379"],
  "cluster_id": "development",
  "caster_id": "caster-dev-01",
  "work_dir": "upgrade-slots",
  "service_program": "/opt/rcaster/rcaster",
  "service_args": ["serve", "--config", "/etc/rcaster/caster.json"],
  "health_url": "http://127.0.0.1:19091/health/ready",
  "trusted_public_keys": ["64-hex-character-ed25519-public-key"],
  "artifact_hosts": ["updates.example.com"]
}
```

```bash
cargo run -p rcaster-app --bin rcaster-updater -- \
  supervise --config /etc/rcaster/updater.json
```

The signature covers the compact JSON manifest with fields ordered as
`schema_version`, `version`, `os`, `arch`, `config_schema`, `etcd_schema`,
`api_schema`, `artifact_url`, `artifact_size`, `artifact_sha256`. The API body
places that object in `manifest` and the 128-hex-character signature beside it.
Sign it on the release machine; never copy the private key to a Caster:

```bash
cargo run -p rcaster-app --bin rcaster-upgrade-signer -- \
  --private-key release.key --manifest release-manifest.json
```

The coordinator command accepts the equivalent `--etcd-ca`,
`--etcd-certificate`, `--etcd-private-key`, and `--etcd-domain` options.

A hardened systemd service template is provided at
[`deploy/systemd/rcaster.service`](deploy/systemd/rcaster.service) for direct
service management. When using the A/B updater, enable
[`deploy/systemd/rcaster-updater.service`](deploy/systemd/rcaster-updater.service)
instead; do not enable both units for the same Caster. Both templates use a
dedicated `rcaster` system user, a read-only system filesystem, `UMask=0077`,
low-port binding, and `LimitNOFILE=131072`. Create the account from
[`deploy/sysusers/rcaster.conf`](deploy/sysusers/rcaster.conf) before
installing either unit:

```bash
sudo install -m 0644 deploy/sysusers/rcaster.conf /usr/lib/sysusers.d/rcaster.conf
sudo systemd-sysusers
```

Keep configuration and TLS material in `/etc/rcaster`; the private key must be
owned by `rcaster:rcaster` with mode `0600` so the permission check and service
user can both read it. Writable state and logs are supplied through
`/var/lib/rcaster` and `/var/log/rcaster`. The units declare mutual
`Conflicts=` entries, so enabling both cannot double-supervise the process.

Source admission can be enabled in Caster configuration:

```json
"source_admission": {
  "mode": "enforce",
  "allowed_formats": ["rtcm3", "rtcm2", "binex", "cmr", "nmea"],
  "require_correction_data": true,
  "msm": {
    "restrict_versions": false,
    "allowed_versions": [4]
  },
  "min_valid_frames": 1,
  "max_bytes": 65536,
  "max_frames": 512,
  "timeout_ms": 5000,
  "read_timeout_ms": 30000
}
```

The source receives a successful connection response after claim, but remains
VALIDATING and is not fanned out until the bounded window accepts it.
Streaming, Content-Length, and chunked source bodies all use the same demux and
admission policy.
`allowed_formats` accepts `rtcm3`, `rtcm2`, `binex`, `cmr`, and `nmea`.
When `msm.restrict_versions=true`, every observed RTCM3 MSM version must be in
`allowed_versions`; `enforce` rejects other versions and `observe` records a
warning while accepting the source.
An individual mountpoint can add its own expectation in the account record or
management API:

```json
"source_expectation": {
  "formats": ["rtcm3"],
  "msm_versions": [4]
}
```

The primary detected format must be listed in `formats`. For RTCM3, non-empty
`msm_versions` further narrows the Caster-wide MSM policy. `enforce` rejects a
mismatch and records the expected-format or MSM-version rejection metric;
`observe` reports the warning without disconnecting the source.
`max_unknown_ratio` and `min_observed_bytes` can reject streams dominated by
unrecognized bytes; observe mode reports the violation without disconnecting.
BINEX currently recognizes big-endian regular-checksum (`E2`) records; CMR
currently expects the Trimble TrimComm packet envelope used by common NTRIP
base receivers.
`timeout_ms` is the total admission-window deadline. After acceptance,
`read_timeout_ms` is the content idle/read timeout and does not reuse the
admission deadline.

User connection quotas are configured under `session_limits`. Clients and source
uploads share the same per-user counter, so the final slot can only be claimed
by one connection.

Client IP quotas and pre-auth CIDR denies are configured in the same block:

```json
"session_limits": {
  "default_max_sessions": 3,
  "default_max_ip_sessions": 16,
  "per_ip": {
    "192.0.2.0/24": 0,
    "198.51.100.0/24": 4
  }
}
```

`quota=0` denies the client before password verification, positive quotas count
client streams only, and the longest matching CIDR wins. Source uploads ignore
IP rules.

To run a TLS listener alongside cleartext, add these fields to the config:

```json
{
  "tls_bind": "0.0.0.0:2102",
  "tls_certificate": "server.crt",
  "tls_private_key": "server.key",
  "tls_ocsp_response": "server.ocsp.der",
  "tls_ocsp_responder": {
    "url": "https://ocsp.example.com",
    "refresh_interval_s": 3600
  },
  "tls_handshake_timeout_ms": 5000
}
```

TLS certificate and key paths are resolved relative to the config file. The
optional `tls_ocsp_response` is a pre-generated DER OCSP response for the
listener certificate. `tls_ocsp_responder` can instead fetch and refresh the
response from an `http://` or `https://` OCSP endpoint. If both are configured,
the online response is preferred and the DER file is the fallback for a failed
fetch without a cached response. OCSP, certificate, and key changes are
reloaded atomically for new connections; invalid, expired, revoked, or empty
responses keep the previous working configuration. The current standalone
binary always keeps the cleartext listener active.
