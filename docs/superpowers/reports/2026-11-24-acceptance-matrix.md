# RCaster Acceptance Matrix

Status date: 2026-11-27 CST

Deployed soak release:
`76f542d70efce5cbc9b3a29213654ea62bb3d555dfb98336fd7570f59498ae2c`

Deployed soak source code commit:
`9bdc2f8`

Local remediation code commit:
`599d76e` (committed locally, not pushed or deployed)

V3 unified PKI implementation:

- Implemented locally in the current dirty worktree.
- Not committed and not pushed.
- Deployed to an isolated five-node acceptance topology: three cores, one
  public edge and one WSL edge.
- Local automated tests and core PKI acceptance largely pass.
- Direct public control-plane connectivity and a positive real-receiver NTRIP
  TLS test remain blocked.
- The frozen 72-hour soak completed and G0 passed on 2026-11-27.

Current local release artifacts:

> These V3 acceptance-build hashes identify the current dirty worktree. They
> are not a release candidate until the worktree is committed and frozen.

- core `rcaster`:
  `c40494215c67d354af90d7a5f2fc2ccfe71f0698f861193f0753698afb526b7f`
- edge `rcaster`:
  `c241386b8babab5aa87d6e4fb9fa4a31ee4cc957d2848e3fb76cd65d0c5a5bb3`
- `target/release/rcaster-updater`:
  `BB8598766BEE99E34277C227734D67BDD793632FD275FF29831BC44E0D9741EF`
- `target/release/rcaster-upgrade-signer`:
  `199E3CE6FF4AD1970DCBBE53489BFE25493FA0B7ADF695D88F3FCA927A00B52D`

## Status

- **Verified**: current source and runtime evidence prove the requirement.
- **Partial**: the implementation and automated coverage exist, but the
  requirement also asks for a real external environment or longer run that is
  not yet proven.
- **Pending**: required evidence does not exist yet.
- **Not applicable**: explicitly excluded by the design.

The 72-hour acceptance run started between 20:12:42 and 20:12:45 CST on
2026-11-24 and is expected to finish by 20:12:45 CST on 2026-11-27. Until that
window exits successfully, functional implementation and short-run tests must
not be described as final production acceptance.

## Requirements by Design Section

| Design section | Current status | Authoritative evidence | Remaining proof |
|---|---|---|---|
| 18.1 Functional behavior | Partial | Workspace and service integration tests cover NTRIP1/2 authentication, source admission, private source-table filtering, source fencing, local and cross-node relay, moving and failover NEAR switching, previewed user/mountpoint/session batch operations, admin sessions/CSRF/API scopes, WebSocket lifecycle and optional RTKLIB isolation. The live compatibility matrix records the real CH340 base, RTKLIB, u-center, BNC and Lefebure. The standalone L2 test proves quasi-static and moving selection, 99/101 km boundaries, hysteresis, jump/rate/HDOP/TTL handling, active-source failover, no-alternative timeout and 50/50 non-station full-table samples. | Real CMR/CMR+ capture remains external-compatibility proof. Production-default query cadence still implies roughly 5–8 seconds for some stationary switches. |
| 18.2 Consistency and ownership | Verified | `source_fencing`, `user_admission`, `revision_admission`, `config_revision`, `cluster_runtime`, `blacklist_write`, `account_directory`, `connections` and `upgrade` integration tests cover races, stale revisions, generation/connection fencing, owner commands and cleanup. Live cluster ownership was checked at 3/2/3/2 across four nodes. | Re-run the same assertions after the 72-hour run exits to prove no orphan state remains. |
| 18.3 Capacity | Verified | Target-node probes completed 10 sources/8,000 subscribers, 1 source/10,000 subscribers and 10,000 mountpoints. Coordinator spikes achieved about 1,000 admissions/s. A local four-Caster cluster with 500 sources and 100 cross-node relay subscribers ran 30 seconds: 16,872,000 source bytes and 3,373,032 subscriber bytes. | The frozen soak remains the long-duration stability run, not a capacity proof gap. |
| 18.4 Stability | Verified | The four local soak units completed approximately 259,200 seconds with exit status 0, zero restarts, empty stderr, non-zero traffic, zero remaining sources/subscribers, and bounded RSS/FD. The cross-region relay soak also reached the configured 259,200-second window; its final `Broken pipe` was connection teardown at the scheduled stop point and is accepted as normal shutdown. All Caster processes remained active and ready, etcd retained quorum, and post-run state contained no active sources, sessions or commands. | G0 passed. Long-run evidence for the replacement cross-region soak helper should still emit a result JSON in a future maintenance rerun, but it is not a G0 blocker. |
| 18.5 Security | Partial | Automated tests cover forced TLS, mTLS etcd/relay, admin authorization, CSRF, token scope escalation, trusted proxy IP handling, WebSocket origin, private-key permissions and log redaction paths. RustSec scanned 248 dependencies with no known vulnerability. Live checks confirmed public plaintext 2101 is closed and private SOAK sources are absent from TLS source tables. An extended deterministic 4,096-seed protocol campaign covers random 1–1024-byte chunks with bounded queues and no panic. | Coverage-guided long-running fuzzers for the RTKLIB worker and protocol decoders; production certificate/OCSP validation. |
| 18.6 Multi-protocol regression | Partial | Frozen official RTCM2/RTCM3 fixtures and a 17.6 MB real BINEX stream pass across chunk boundaries. Deterministic malformed, split, oversized and resynchronization cases pass for RTCM2, RTCM3, BINEX, CMR/CMR+, NMEA and mixed streams. A new 64-seed random-input test proves the demux pending buffer never exceeds 8 KiB. | No public, traceable real CMR/CMR+ capture was found; CMR remains structurally validated with synthetic fixtures only. |
| 18.7 NTRIP compatibility | Verified | Byte-level request/response tests pass. Live clients include RTKLIB `str2str`, Windows `strsvr`, BKG BNC 2.13.7, Lefebure 2017.07.27, u-center 25.03 and the local CH340 RTK base. | No remaining proof in the agreed acceptance scope. Additional receiver models and other commercial clients were explicitly removed from acceptance on 2026-11-26. |
| 18.8 STR lifecycle | Verified | NTRIP, source-fencing, cluster-runtime and public API tests cover VALIDATING visibility, ACTIVE publication, private filtering, source generation changes, remote owner routing and removal. `second_caster_serves_cached_etcd_str_without_local_source` proves Caster B serves its locally cached source table without owning the source. A late-position test proves 1005/1006 and format details refresh the existing ACTIVE etcd STR in place when they arrive after initial MSM admission. | Confirm the final soak sources disappear and public/private source tables converge after cleanup. |
| 18.9 etcd Watch | Verified | Config, blacklist, source and account watch tests cover snapshot-before-watch, incremental updates, compaction/reconnect, silent-stall detection, leader failure and full-quorum recovery. The two-Caster STR test confirms etcd changes converge into the edge source cache and are served locally. Account seeding now caps transaction operations and is covered with 500 mountpoints. | Final soak exit check should confirm no watch-related warnings and the expected cleaned key set. |
| 18.10 Ownership and reconnect | Verified | Automated tests cover owner-only writes, runtime epoch changes, source generation fencing, lease expiry, stale cache replacement and old-connection rejection. | Repeat a post-window orphan-key and source/session count audit. |
| 18.11 Automatic upgrade and rollback | Partial | Signed manifest verification, untrusted-host/size/hash rejection, two-person approval, rollout locking, failure stopping and rollback state tests pass. Updater tests cover exact-size artifact download, redirect-category rejection, command/manifest version consistency, local staging free-space rejection, operation-ID path traversal rejection, corrupt-slot-state rejection, HTTP/1.0 and HTTP/1.1 readiness probes, durable cross-restart command deduplication, slot switching, missing-current-slot fallback state repair, and SIGTERM-before-drain with KILL fallback; a real child-process test kills the supervised service and verifies restart with a new PID and healthy readiness. Artifact download/verification is separate from slot installation: cancellation or timeout during download removes only `.part` staging and does not overwrite the inactive slot; active fencing is repeated immediately before service stop and again before slot installation. Caster command watchers independently enforce command/manifest version consistency before draining. The systemd updater stop timeout covers the maximum supported 300-second drain plus shutdown grace. `DRAINING` remains non-terminal so an updater restart still applies the pending upgrade; only `APPLIED/FAILED/ROLLED_BACK` suppress command replay. Caster command watchers reject stale commands from inactive operations and commands for nodes that already wrote upgrade state. DRAINING is written with an etcd create-only transaction so a concurrent `APPLIED` terminal state cannot be overwritten. The coordinator recreates a missing current-node command after a crash and removes command keys once an operation reaches a terminal state; a restarted manager also performs the same terminal cleanup idempotently. The clustered browser gate exercises a signed upgrade through preview, cancel, rollback, second-admin approval and the expected test-node shutdown. | No real four-node signed rolling upgrade and rollback has been performed under production traffic. |
| 18.12 External DNS/LB | Partial | Real HAProxy PROXY Protocol v2 preserved the source IP; trusted proxy configuration is regression-tested; health and readiness endpoints are available. | Real GeoDNS/region VIP, draining/removal behavior, all public hostnames and production TLS certificate coverage. |
| 18.13 Public Web/STR/map/monitor | Partial | Public directory, ticket, authentication, monitor, tile-host validation and source privacy tests pass. Standalone `admin_bind` uses top-level server TLS, and standalone public sessions/tickets now use bounded in-process state instead of requiring etcd. Standalone API tokens persist in redb, support create/list/revoke/Bearer authentication, prune expired records, and are invalidated by user auth-version changes; standalone logout no longer requires cluster runtime. Standalone and clustered management now support NTRIP/Web user flags, full mountpoint coordinates/coverage/STR/source expectations, local session listing and single-session drop, live source disconnect and source cancellation when a mountpoint is disabled. The map supports WGS-84 XYZ/OSM and GCJ-02 AMap tiles with WGS-84 STR-to-tile conversion and WGS-84 bbox round-tripping. A 1,301-station CRTK.NET snapshot produced identical low-zoom cluster totals and 15/15 individually measured dense-region markers with 0.0 px maximum error in both projections. The Chromium touch gate verifies anchored mouse-wheel zoom, two-pointer pinch zoom and single-finger pan; symmetric wheel/pinch zoom from 6 to 7 keeps the viewport center at 0.5/0.5 instead of drifting. The HCI gate now covers paired coordinate and required-password validation, JSON field invalidation, configuration diff before Apply, accessible destructive-action impact dialogs, bounded stale-data retry, idle session expiry, active-socket monitor reconnect state and progressive single-flight controls. Admin and public JavaScript is served as same-origin `text/javascript` assets with direct endpoint tests. Chromium and Firefox 153.7 ESR both run standalone and clustered smoke flows, and Chromium covers admin login/logout, user and mountpoint CRUD, blacklist CRUD, API token create/list/revoke, maintenance toggle, clustered config apply, batch user-disable, health/history/operation UI, source filtering, public map/login/ticket/WebSocket, user-disable disconnect, session drop, source disconnect and mountpoint-disable source cancellation. The clustered browser gate also drives a signed upgrade through Preview, Start, Cancel, Rollback, Rollback Cancel and second-administrator Approve to `RUNNING` against a disposable Caster that shuts down as the final test step. The browser runs had no unexpected console or network errors. | Public web is not exposed on the protected test deployment (`public_bind=null`); external DNS/LB, production tile service, large-map behavior, production monitor load, physical-device touch and a real multi-node upgrade under traffic remain unverified. |

## V3 Unified PKI and Enrollment Acceptance

The V3 design is documented in
[`../specs/2026-11-27-rcaster-unified-pki-enrollment-design.md`](../specs/2026-11-27-rcaster-unified-pki-enrollment-design.md).
The executable test and release gate is
[`../../rcaster-v3-pki-acceptance-checklist.md`](../../rcaster-v3-pki-acceptance-checklist.md).

| V3 area | Code/local status | Deployment status | Required proof |
|---|---|---|---|
| Unified node identity | Implemented; tests pass | Verified internally | One node certificate reused by etcd, Coordinator, Relay, Admin, Enrollment and Renewal on five real nodes |
| Initial three-core bootstrap | Implemented; token and material tests pass | Verified internally | Three cores obtained certificates before etcd quorum and formed a healthy 3-member etcd |
| Edge enrollment and approval | Implemented; state-machine and API tests pass | Verified internally | Edge submitted without token, appeared in Admin, was rejected or approved, activated once and could not join before approval |
| Active Issuer election | Implemented; lease/failover test passes | Verified internally | One active lease; stopping it moved issuance to a standby core |
| Admin HTTP/HTTPS login | Implemented; scheme-aware cookie/HSTS/Origin tests pass | Verified internally | All five nodes returned 200 over HTTP and HTTPS without client certificates |
| Certificate renewal | Implemented; new-key renewal and CLI test pass | Verified internally | Forced renewal changed serial/fingerprint; listener hot reloaded; stable `CURRENT` path fixed |
| Disconnect/restart recovery | Partially covered by material rollback and tests | Partial | Tunnel disconnect, normal restart, revocation and duplicate ID passed; lost local identity, interrupted activation, offline expiry and corrupt material need separate evidence |
| Revocation and CRL | Implemented; signed-CRL test passes | Verified internally | Five nodes converged on a generation-2 CRL; revoked Renewal and Relay connections failed |
| NTRIP TLS import | Implemented; public-chain and self-signed rejection tests pass | Partial | Internal/self-signed import rejection passed; a real receiver with a public CA chain remains pending |
| Issuing CA rotation | Implemented; ordered state-machine and offline CLI tests pass | Verified internally | Full generation-2 rotation and old-CA cleanup completed; direct-public topology remains unproven |
| Edge build isolation | Implemented; `--no-default-features` check passes | Verified internally | Deployed edge binary exposes no issuer commands and holds no CA private key |

V3 remains **Partial** because direct public control-plane traffic is reset and
the positive real-receiver NTRIP TLS test is missing. Internal deployment
coverage does not establish production acceptance.

## Operational Completeness Follow-up

The 2026-11-25 audit added:

- Previewed batch operations for `users.disable`, `users.delete`,
  `mountpoints.disable`, `mountpoints.change_owner` and `sessions.drop`.
- A preview digest covering target revisions, source generations and session
  caster/epoch identities, with a 409 response when state drifts before start.
- Background operation execution, per-target success/failure records, idempotent
  reruns and `/retry` for failed or partially failed operations.
- `operations:write` and `cluster:admin` scopes; cancellation by the creator or
  cluster administrators only.
- Dashboard controls for previewing, starting and looking up batch operations.
- Source Health warning/age/change metrics, backlog kicks, public monitor
  viewer/busy/start-limit metrics, and relay STARTING/failure/idle-close metrics.

Operation lease binding/background adoption, lifecycle Source events,
cursor-paginated event queries, relay slow-consumer metrics, parser
queue/framing/resynchronization metrics, and etcd watch/admission/lease runtime
metrics are implemented locally. The operational completeness plan is complete
for code and local acceptance; only protected external-environment checks
remain.

Final current-tree verification on 2026-11-26:

- `cargo fmt --all -- --check`: pass.
- `cargo test --workspace --all-features --locked`: pass.
- `cargo clippy --workspace --all-features --all-targets --locked -- -D
  warnings`: pass.
- Repository CI now mirrors the all-features Clippy, browser-asset syntax and
  all-features app-bin release gates.
- All-feature release binaries: pass.
  - `rcaster` 23,624,440 bytes,
    SHA-256
    `696EE575AC69E56005F4CC5A978CC8DE56017A2E05647C683B9C67EFF58BA029`;
  - `rcaster-updater` 7,663,280 bytes,
    SHA-256
    `BB8598766BEE99E34277C227734D67BDD793632FD275FF29831BC44E0D9741EF`;
  - `rcaster-upgrade-signer` 1,515,040 bytes,
    SHA-256
    `199E3CE6FF4AD1970DCBBE53489BFE25493FA0B7ADF695D88F3FCA927A00B52D`.
- Upgrade integration suite: 8 tests pass, including stale/terminal command
  fencing, DRAINING create-only state, slot action sequencing and terminal
  cleanup after manager restart.
- Updater unit suite: 15 tests pass, including real child restart, redirect
  rejection, disk-space preflight, slot-state recovery and deferred slot
  installation after operation cancellation.
- Last full Chromium + Firefox browser gate:
  `tools/web-e2e/runs/20261126-191527/result.json`, standalone and clustered
  pass with zero unexpected browser/network errors. The anchored wheel/pinch
  and single-finger pan checks pass in both map projection modes.

Historical current-tree verification on 2026-11-25:

- `cargo fmt --all -- --check`: pass.
- `cargo test --workspace --all-features --locked`: pass.
- All ignored external integrations rerun independently: RTKLIB fixtures and
  `str2str`, real BINEX, HAProxy PROXY v2, etcd rotation/failover/snapshot
  restore and live CRTK.NET NEAR all pass.
- `cargo clippy --workspace --all-features --all-targets --locked -- -D
  warnings`: pass.
- Release build: pass; `target/release/rcaster` SHA-256
  `55F31D9C0BEB22602411D362973804DC7AEC874F2DC2E557629DC5B9C1CDA7AE`.
- The full ignored integration suite was rerun after the source lifecycle
  changes. One initial leader-failover attempt hit a temporary etcd startup
  race; the failing test then passed alone and the complete ignored suite
  passed on the next run.
- After the final NEAR, metrics and browser changes, all available ignored
  integrations were rerun: official RTKLIB fixtures, 17,596,434-byte real
  BINEX (90,010 frames), RTKLIB `str2str`, HAProxy PROXY v2, etcd credential
  rotation, leader/full-quorum recovery, snapshot restore, offline CRTK and
  live CRTK.NET sampling all pass.
- NEAR validation report:
  `tools/near-e2e/REPORT.md`. L1 static/full-scan and moving-switch checks,
  all L2a static/boundary/hysteresis/switch/rate/jump/HDOP/TTL/failover/
  no-alternative-timeout/concurrency checks, and the 1,301-source / 50
  non-station-query L2b sample pass.
- Browser validation: `tools/web-e2e/runs/20261126-015339/result.json`.
  Standalone admin/public browser flows and clustered etcd/mTLS/public flows
  pass with no unexpected console or network failures.
- CRTK map validation: `tools/web-e2e/MAP_REPORT.md` records 1,301 stations,
  identical cluster totals, 15/15 dense marker measurements and 0.0 px error
  in both WGS-84/OSM and GCJ-02/AMap projections.

## Local Design-Parity Remediation

Commit `8108912` closes the remaining code gaps tracked by
`docs/superpowers/plans/2026-11-24-design-parity-remediation.md`:

- `ProtocolDemux` now guarantees at most 8 KiB of pending bytes. A 64-seed
  deterministic random regression covers arbitrary 1–257-byte chunks without
  panics or unbounded growth.
- Source health implements short/long windows, observation timeout, valid-frame
  and CRC ratios, alert clearing, disable semantics, station changes and base
  position jumps.
- Late RTCM3 position/device fields refresh an ACTIVE source STR in place with
  source revision/value CAS and connection/epoch fencing.
- Large account seeds are split below the etcd transaction operation limit and
  covered by a 500-mountpoint watcher test.
- NEAR now enforces per-client GGA input rate and jump speed, global query QPS
  and concurrency, position TTL, and fixed-label NEAR metrics.
- A live CRTK.NET test pulls the public STR table and builds the same NEAR model
  used at runtime. The run found 1,302 RTCM3 candidates and all 26 sampled
  fixed-grid queries matched a full Haversine scan.
- The cross-Caster STR cache path is covered by an integration test: source
  Caster A uploads RTCM through NTRIP, edge Caster B converges its etcd source
  watch cache, and B serves the resulting `STR;C66` from its local source table
  while owning no source.
- Public monitor tickets are bound to source generation and close a live
  WebSocket with `SOURCE_CHANGED` after generation 1001 is replaced by 1002.
- Service-token management sessions are read-only in both the browser and the
  server: write controls are hidden and all write requests return 403.
- Standalone blacklist rules persist in a dedicated redb table, use normalized
  CIDR uniqueness and revision CAS, reload immediately, and deny matching
  clients before authentication when quota is zero.
- Standalone API tokens persist in redb with scope, expiry and last-used
  metadata. Create/list/revoke/Bearer authentication and auth-version
  invalidation are covered by API and browser tests.
- Standalone local sessions are registered with user, mountpoint, NTRIP
  version, client IP and source/client type, and can be disconnected by ID.
  Live sources can be disconnected by mountpoint in both deployment modes.
  Disabling an active mountpoint also cancels its live source.
- The real local COM3 capture again passed
  `uploaded_rtcm3_generates_active_etcd_str_record`: upload, RTCM parsing,
  admission, ACTIVE source generation and etcd STR creation with 1005/1074 and
  non-zero coordinates.
- A temporary local four-Caster cluster completed 500 sources and 100
  cross-node relay subscribers for 30 seconds, with 16,872,000 source bytes and
  3,373,032 subscriber bytes. All temporary processes and data were cleaned up.
- The management dashboard now covers the existing operational APIs rather than
  only users, mountpoints and blacklist CRUD. Config application uses the same
  source-health validation as cluster config loading.

Local verification for this remediation:

- `cargo fmt --all -- --check`: pass.
- `cargo test --workspace --all-features --locked`: pass.
- `cargo clippy --workspace --all-features --all-targets --locked -- -D warnings`:
  pass.
- Release build: pass; `target/release/rcaster` SHA-256
  `C822F31EBE2E57FEAAF34D3433BBC70E091BDE6F8F705A29C1D9F5C91030B78D`.
- The complete four-command gate was rerun on the current working tree on
  2026-11-24 23:29 CST with exit code 0. Documentation-only commits do not
  change the verified source code or release artifact.

None of this remediation was deployed, pushed, or connected to the four soak
servers. The deployed soak candidate and its 72-hour evidence remain the frozen
`76f542d...` artifact.

## Frozen Deployed Soak Candidate Evidence

The final candidate passed:

- `cargo test --workspace --all-features --locked`: 319 passed, 8 ignored,
  0 failed.
- All eight ignored external integrations, run separately with real
  dependencies: etcd credential rotation, leader failover, full-quorum
  recovery, snapshot restore, HAProxy PROXY v2, RTKLIB `str2str`, official
  RTCM fixtures and the real BINEX stream.
- `cargo clippy --workspace --all-features --all-targets --locked -- -D
  warnings`.
- All-feature release build.
- RustSec scan of 248 dependencies against 1,566 advisories.

Final 72-hour G0 evidence:

- Four Casters and the 101 coordinator are ready.
- Four local soak units completed with exit status 0, zero restarts and empty
  stderr.
- Local durations were approximately 259,200.020, 259,200.027, 259,200.104 and
  259,200.957 seconds.
- Local source traffic was 1.85–2.01 GB on the 10-source nodes and 1.14 GB on
  the 5-source node; every run ended with zero remaining sources and
  subscribers.
- The cross-region relay soak ran from 2026-11-24 20:12:42 to 2026-11-27
  20:12:51 CST, reached the configured duration, and exited during scheduled
  connection teardown with `source write failed: Broken pipe`.
- During the soak, cluster status reported 10 active sources and 60 sessions.
- Post-run health checks show zero local sources, subscribers, relays and
  cluster sessions on all four nodes.
- All three etcd members are healthy and report the same raft term and applied
  index; no source claims, sessions or commands remain in runtime state.
- Caster warning-level journals remain empty.
- Temporary soak user/mountpoints and helper files remain intentionally
  preserved pending cleanup.

## Completion Gate

Do not mark the project production-complete until:

1. All five soak units reach approximately 259,200 seconds. This passed on
   `2026-11-27`; cross-region shutdown `Broken pipe` is expected teardown.
2. The four local result JSON files parse and report approximately 259,200
   seconds, non-zero traffic, no remaining sources/subscribers and bounded
   RSS/FD. This passed. A future cross-region helper maintenance rerun should
   emit its JSON instead of exiting before serialization.
3. All four local units have exit status 0, zero restarts and empty stderr. The
   cross-region unit reached duration with zero restarts and only shutdown
   teardown noise. This passed.
4. Admin/health and etcd checks report zero active sources and sessions after
   the generators exit. This passed.
5. The temporary `soak-final` user, `SOAK000-SOAK009` mountpoints and
   `/etc/rcaster/final-soak.env` are removed only after the results are
   preserved and checked.
6. G0 has passed, so V3 acceptance may start. Temporary soak cleanup remains
   an operational follow-up and does not invalidate the completed run.
7. The frozen V3 candidate passes all local automated gates.
8. The V3 PKI checklist passes on a real three-core topology and at least two
   public edge nodes, including enrollment, approval, activation, Renewal,
   revocation/CRL, Issuer failover, Relay, Admin HTTP/HTTPS, edge build
   isolation and all PKI-023 through PKI-034 disconnect/recovery cases.
9. A real NTRIP receiver validates the public NTRIP TLS chain.
10. One complete Issuing CA rotation, a rollback drill, secret-exposure audit
    and monitoring handoff are recorded.

Items that require a separate environment or explicit operator decision are
not waived by completion of the soak: real CMR capture, production OCSP,
external DNS/LB behavior and a full signed rolling-upgrade drill. Additional
receiver models and other commercial clients are outside the agreed acceptance
scope.
