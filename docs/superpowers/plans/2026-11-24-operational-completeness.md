# RCaster Operational Completeness Plan

**Goal:** Close the remaining implementation gaps found while auditing the
current source against `rust-rewrite-plan.md`, without connecting to, querying,
or modifying the four soak servers.

**Global constraints:**

- Do not push to either Git remote.
- Do not commit the user's modified `README.md`.
- Do not touch the four soak servers or their supporting etcd/coordinator.
- Keep operational state in etcd and node-local health in memory; never add
  per-packet etcd traffic.

## Audit Findings

The completed remediation covered source admission, late STR refresh,
cross-Caster STR cache, NEAR, Source Health, management views, protocol bounds,
and large account seeding. A second audit of sections 12.5, 12.9 and 12.10
found these remaining gaps:

1. Prometheus did not expose all currently observable Source Health and slow
   subscriber signals.
2. Batch operations only supported `config.rollback`; users, mountpoints and
   sessions could not be changed through a previewed long operation.
3. Source history events were not exposed as a bounded local event interface.
4. Public/admin browser flows still lacked a repeatable browser-level test.
5. Long-duration soak and real multi-node upgrade/recovery acceptance remain
   external environment work.

## Task 11: Expand Operational Metrics

**Status:** Complete.

- [x] Expose active Source Health warning sources by fixed reason.
- [x] Expose the maximum live-source packet age.
- [x] Count station ID changes and base-position jumps.
- [x] Count subscribers disconnected for exceeding their broadcast backlog.
- [x] Add health endpoint and Hub regression tests.
- [x] Add public monitor/viewer/busy counters.
- [x] Add relay STARTING/failure/idle-close counters.
- [x] Add relay slow-consumer counters.
- [x] Add parser queue/drop/framing/resynchronization counters.
- [x] Add etcd watch-lag, admission-latency and lease-remaining gauges.
- [x] Add NEAR query latency, moving-switch and disconnect/failover paths.

Verification:

```powershell
wsl.exe --cd /mnt/e/GitHub/Rcaster -d Debian --user rtk -- bash -lc "cargo test -p rcaster-service --test health --test mountpoint_hub --locked && cargo clippy -p rcaster-service --all-features --all-targets --locked -- -D warnings"
```

## Task 12: Previewed Batch Operations

**Status:** Complete.

Implement the section 12.9 state machine for:

- [x] `users.disable` preview with target user/mountpoint/source/session counts.
- [x] Preview digest covering user, mountpoint, source-generation and session
  target revisions.
- [x] Revalidate the digest before starting and return 409 on drift.
- [x] Return 202 immediately and process targets in a background task.
- [x] Persist queued/running/succeeded/partial/failed/cancelled state and
  per-target results under `runtime/operations/{operation_id}`.
- [x] Idempotent already-disabled handling and revision-CAS user updates.
- [x] Require `admin:write` plus `operations:write`.
- [x] Allow only the creator or `cluster:admin` scope to cancel.
- [x] Bind active operation ownership to a renewable etcd lease and adopt
  stale queued/running records after the owner exits.
- [x] Add `users.delete`.
- [x] Add `mountpoints.disable`.
- [x] Add owner migration.
- [x] Add `sessions.drop`.
- [x] Add operation retry for failed targets.
- [x] Add dashboard preview/start forms and progress display.

Verification:

```powershell
wsl.exe --cd /mnt/e/GitHub/Rcaster -d Debian --user rtk -- bash -lc "cargo test -p rcaster-service --test admin_api --locked"
```

## Task 13: Source Event Interface

**Status:** Complete.

- [x] Reuse the bounded local JSONL audit sink for source events.
- [x] Emit accepted and rejected source events.
- [x] Expose a read-only admin source-event query.
- [x] Rotate and retain source events independently from business etcd state.
- [x] Verify that no event write occurs on the packet hot path.
- [x] Emit disconnected and owner-changed events.
- [x] Add source generation/connection IDs where a cluster source permit is
  available.
- [x] Emit health-alert and recovery transition events.
- [x] Add cursor pagination beyond the bounded recent-event limit.

## Task 14: Browser-Level Web Verification

**Status:** Complete.

- [x] Start an isolated local standalone and clustered test instance.
- [x] Exercise admin login, source filtering, health, history, config and
  operation lookup.
- [x] Exercise user and mountpoint create/update/disable/delete.
- [x] Exercise live user-disable disconnect, session drop and source
  disconnect against real NTRIP sockets.
- [x] Apply a clustered configuration change through the browser and verify
  automatic generation advancement.
- [x] Toggle maintenance mode through the browser in standalone and clustered
  deployments.
- [x] Exercise blacklist rule create/update/delete through the browser.
- [x] Exercise NTRIP/Web user permissions and full mountpoint metadata
  through the browser.
- [x] Exercise local session listing, single-session drop and live source
  disconnect in standalone and clustered modes.
- [x] Preview and complete a clustered batch user-disable operation through
  the browser.
- [x] Exercise public directory, map, login, ticket and monitor WebSocket.
- [x] Capture console errors and failed network requests.
- [x] Keep the test independent of the soak deployment.

Evidence:

- `tools/web-e2e/run_browser_e2e.py`
- `tools/web-e2e/runs/20261126-003511/result.json`
- Standalone: real admin login/source/health/history/config and public
  login/ticket/WebSocket, local session drop and source disconnect flows pass
  with no unexpected browser or network errors.
- Clustered: local etcd, mTLS admin configuration, RTCM3 STR publication and
  public login/ticket/WebSocket/session/source disconnect pass on the same
  isolated host.
- Both modes verify that disabling an active mountpoint closes its live source.

## Task 15: Final External Acceptance

**Status:** In progress. The frozen 72-hour soak completed on 2026-11-27 and
G0 passed. The four local units emitted valid result JSON; the cross-region unit
ran for the configured 259,200 seconds and its shutdown-time `Broken pipe` is
accepted as normal connection teardown. Other external acceptance items remain
pending.

- [x] Let the current frozen 72-hour soak reach its configured duration without
  restarting or modifying the units.
- [x] Collect the four local result JSON files, stderr/systemd evidence,
  resource samples and post-run active-source/session/command checks.
- [x] Confirm the cross-region unit reached the configured duration and classify
  its shutdown `Broken pipe` as expected teardown rather than a data-plane
  failure.
- [ ] Execute a signed rolling upgrade and rollback across four real nodes.
- [ ] Obtain a traceable real CMR/CMR+ capture.
- [ ] Validate production DNS/GeoDNS/LB and OCSP behavior.

These items must remain marked pending or partial until their real environment
evidence exists.

Additional receiver models and other commercial clients were explicitly removed
from the acceptance scope by the user on 2026-11-26. The completed RTKLIB,
`strsvr`, BKG BNC, Lefebure, u-center and real CH340 evidence remains part of
the compatibility record.

## Task 16: V3 Unified PKI Deployment Acceptance

**Status:** Pending. Code and local automated tests are complete in the dirty
worktree, but V3 has not been committed, pushed or deployed.

**Ordering:** G0 passed on 2026-11-27. V3 deployment acceptance may now start;
it has not started yet.

- [ ] Freeze the V3 candidate and rerun the full local automated gate.
- [ ] Build the edge artifact with `--no-default-features` and verify issuer
  commands and CA private keys are absent.
- [ ] Bootstrap three real core nodes with one-time tokens before etcd quorum.
- [ ] Verify one node certificate is reused by etcd, Coordinator, Relay, Admin,
  Enrollment and Renewal on each node.
- [ ] Verify exactly one Active Issuer and test lease failover during issuance.
- [ ] Enroll at least two public edge nodes with no token and no certificate;
  verify pending isolation, Admin approval/rejection and one-time activation.
- [ ] Verify Admin login over HTTP and HTTPS without browser client
  certificates, including cookie/HSTS/WebSocket scheme behavior.
- [ ] Verify node certificate renewal, `CURRENT` switching, RCaster TLS reload
  and the external etcd `LoadCredential` rolling-restart procedure.
- [ ] Execute PKI-023 through PKI-034: valid-certificate reconnect, normal
  restart, lost local identity, pending/issued enrollment interruption,
  offline expiry, revoked reconnect, permanent retirement, interrupted
  activation, partial `CURRENT`, duplicate caster ID and control-plane
  outage recovery.
- [ ] Revoke a test node and verify signed CRL convergence plus rejection of new
  Renewal and Relay connections.
- [ ] Validate public NTRIP TLS with a real receiver and reject self-signed,
  internal-CA, key-mismatch, wrong-SAN and expired material.
- [ ] Complete one Issuing CA rotation across all core nodes; force node
  re-signing individually and verify no trust outage.
- [ ] Audit Git, etcd, logs, HTTP responses and evidence packages for private
  keys, tokens and passwords.
- [ ] Exercise rollback and record evidence in the acceptance matrix.

Execution checklist:
[`../rcaster-v3-pki-acceptance-checklist.md`](../../rcaster-v3-pki-acceptance-checklist.md)
