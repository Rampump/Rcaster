# RCaster V3 Foundation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement the first independently testable V3 slice: top-level PKI configuration, conflict-safe plain/TLS listeners, scheme-aware Admin/Public HTTP behavior, and the certificate material version switcher.

**Architecture:** Configuration remains in `rcaster-app::config`. Admin/Public listeners stay in `rcaster-service` and gain plaintext entry points that share the existing request handlers. A new `pki_material` service module owns immutable certificate versions and an atomic `CURRENT` switch; production Linux uses a directory symlink while Windows uses a pointer-file fallback for local development.

**Tech Stack:** Rust 2024, Tokio, Rustls, serde_json, existing Admin/Public handlers, Windows/Linux filesystem APIs.

**Spec:** `docs/superpowers/specs/2026-11-27-rcaster-unified-pki-enrollment-design.md`

**Status:** COMPLETE — foundation, PKI core, enrollment, issuer election, renewal, revocation/CRL, NTRIP TLS import, admin UI, and CA rotation orchestration implemented and verified by the workspace test suite.

**Release status:** NOT PRODUCTION-ACCEPTED. The worktree is uncommitted and
undeployed. The frozen 72-hour soak completed and G0 passed on 2026-11-27, so
V3 deployment acceptance may start. Use
`docs/rcaster-v3-pki-acceptance-checklist.md` as the authoritative test and
go-live gate.

## Global Constraints

- Do not connect to or operate any soak server.
- Do not run `git push`.
- Do not commit generated plans or design documents.
- `pki` is always a top-level configuration object; `cluster.pki` is rejected.
- Private key source files remain `0600`; no private key enters etcd, logs, API responses, or Git.
- Admin and Public HTTP/HTTPS listeners must use different ports, including wildcard/specific-address overlap.
- Admin and Public HTTP mode must not emit HSTS or `Secure` cookies and must accept same-scheme WebSocket origins.
- Administrator authentication uses username/password only and never requires a browser client certificate.
- NTRIP TLS public-trust validation is not weakened by this plan.

---

### Task 1: Add and validate top-level PKI configuration

**Files:**
- Modify: `crates/rcaster-app/src/config.rs`
- Modify: `crates/rcaster-app/tests/standalone_config.rs`
- Create: `crates/rcaster-app/tests/pki_config.rs`

**Interfaces:**
- Produces:
  - `pub struct PkiConfig`
  - `pub enum PkiRole`
  - `pub struct PkiIssuerConfig`
  - `pub struct PkiEnrollmentConfig`
  - `pub struct PkiRenewConfig`
  - `StandaloneConfig::pki: Option<PkiConfig>`
- Produces validation variants:
  - `ConfigError::InvalidPki`
  - `ConfigError::PkiIdentityMismatch`
  - `ConfigError::InsecurePkiStatePath`

- [ ] **Step 1: Write failing config tests**

Add tests that parse this minimal shape:

```rust
let config = StandaloneConfig::load(&path).expect("load pki config");
let pki = config.pki.expect("pki");
assert_eq!(pki.cluster_id, "prod");
assert_eq!(pki.caster_id, "edge-01");
assert_eq!(pki.role, PkiRole::Edge);
assert!(!pki.issuer.enabled);
```

Also add rejection tests for edge issuer, `cluster.pki`, `/etc/rcaster/pki/node`, and mismatched legacy IDs.

- [ ] **Step 2: Run the failing tests**

Run: `cargo test -p rcaster-app --test pki_config`
Expected: FAIL because `PkiConfig` and tests do not exist.

- [ ] **Step 3: Implement the configuration model and validation**

Use `#[serde(deny_unknown_fields)]` on the new structs. Populate empty legacy `cluster.cluster_id` and `cluster.caster_id` from `pki`, but reject non-empty mismatches. Resolve relative PKI paths against the configuration directory.

Required validation:

```rust
if pki.role == PkiRole::Edge && pki.issuer.enabled {
    return Err(ConfigError::InvalidPki);
}
if pki.identity_dir.starts_with("/etc") {
    return Err(ConfigError::InsecurePkiStatePath);
}
```

- [ ] **Step 4: Run config tests**

Run: `cargo test -p rcaster-app --test pki_config --test standalone_config`
Expected: PASS.

### Task 2: Add conflict-safe plaintext listener configuration

**Files:**
- Modify: `crates/rcaster-app/src/config.rs`
- Modify: `crates/rcaster-app/tests/standalone_config.rs`

**Interfaces:**
- Produces:
  - `StandaloneConfig::admin_plain_bind: Option<String>`
  - `StandaloneConfig::public_plain_bind: Option<String>`
  - `pub(crate) fn bind_conflicts(left: &str, right: &str) -> bool`

- [ ] **Step 1: Write failing bind tests**

```rust
#[test]
fn rejects_wildcard_and_specific_plain_listener_port_overlap() {
    let config = json!({
        "bind": "127.0.0.1:2101",
        "account_db": "accounts.redb",
        "client_auth_require_tls": false,
        "source_auth_require_tls": false,
        "admin_bind": "0.0.0.0:5759",
        "admin_plain_bind": "127.0.0.1:5759"
    });
    assert!(matches!(load_config(&config), Err(ConfigError::InvalidBind)));
}
```

Add equivalent Public and distinct-port success cases.

- [ ] **Step 2: Run the failing tests**

Run: `cargo test -p rcaster-app --test standalone_config plain_listener`
Expected: FAIL.

- [ ] **Step 3: Implement listener validation**

Parse IP sockets with `std::net::SocketAddr`. Treat wildcard and specific addresses in the same family as conflicting on equal ports. Fall back to exact normalized string comparison for hostnames. Reject empty bind strings.

- [ ] **Step 4: Run config tests**

Run: `cargo test -p rcaster-app --test standalone_config`
Expected: PASS.

### Task 3: Add plaintext Admin and Public listener entry points

**Files:**
- Modify: `crates/rcaster-service/src/admin.rs`
- Modify: `crates/rcaster-service/src/public.rs`
- Modify: `crates/rcaster-service/src/lib.rs`
- Test: inline tests in `admin.rs` and `public.rs`

**Interfaces:**
- Produces:
  - `pub async fn serve_admin_plain_reloadable<F>(...)`
  - `pub async fn serve_public_plain_reloadable<F>(...)`
- Consumes:
  - Existing `handle(...)` request handlers.
  - `ProxyProtocolConfig` and connection limiters.

- [ ] **Step 1: Write a failing listener test**

Start a plaintext listener on `127.0.0.1:0`, send `GET /admin/`, and assert an HTTP 200 response without a TLS handshake.

- [ ] **Step 2: Run it**

Run: `cargo test -p rcaster-service serve_admin_plain_listener`
Expected: FAIL because the function does not exist.

- [ ] **Step 3: Implement plaintext loops**

Copy the existing accept-loop structure but pass the raw `TcpStream` to `handle`. Do not add a second request handler. Apply the same connection limits, PROXY protocol, timeouts, shutdown handling, and `REQUEST_ID`.

- [ ] **Step 4: Run listener tests**

Run: `cargo test -p rcaster-service serve_admin_plain_listener serve_public_plain_listener`
Expected: PASS.

### Task 4: Make HTTP responses and WebSocket Origin checks scheme-aware

**Files:**
- Modify: `crates/rcaster-service/src/web_security.rs`
- Modify: `crates/rcaster-service/src/admin.rs`
- Modify: `crates/rcaster-service/src/public.rs`
- Modify: `crates/rcaster-service/src/admin_auth.rs`
- Modify: `crates/rcaster-service/src/public_auth.rs`

**Interfaces:**
- Produces:
  - `pub enum RequestScheme { Http, Https }`
  - `websocket_origin_allowed_for_scheme(headers, scheme)`
  - scheme-specific session cookie names

- [ ] **Step 1: Write failing security tests**

Cover:

```rust
assert!(websocket_origin_allowed_for_scheme(
    &["Host: caster.example", "Origin: http://caster.example"],
    RequestScheme::Http,
));
assert!(!websocket_origin_allowed_for_scheme(
    &["Host: caster.example", "Origin: https://caster.example"],
    RequestScheme::Http,
));
```

Also assert HTTP responses omit HSTS and HTTP login cookies omit `Secure`.

- [ ] **Step 2: Run the failing tests**

Run: `cargo test -p rcaster-service websocket_origin http_cookie http_hsts`
Expected: FAIL.

- [ ] **Step 3: Implement scheme propagation**

Add a `REQUEST_SCHEME` task-local, scope it in each TLS/plain accept loop, and use it in response builders, cookie helpers, and WebSocket origin checks. Use distinct cookie names for HTTP and HTTPS and clear both names on logout.

- [ ] **Step 4: Run service tests**

Run: `cargo test -p rcaster-service`
Expected: PASS.

### Task 5: Implement certificate material version switching

**Files:**
- Create: `crates/rcaster-service/src/pki_material.rs`
- Modify: `crates/rcaster-service/src/lib.rs`
- Create: `crates/rcaster-service/tests/pki_material.rs`

**Interfaces:**

```rust
pub struct CertificateMaterialManager { /* root */ }

pub struct MaterialVersion {
    pub id: String,
    pub directory: PathBuf,
}

pub struct StagedMaterial {
    pub version: MaterialVersion,
    pub previous: Option<MaterialVersion>,
}

impl CertificateMaterialManager {
    pub fn new(root: impl Into<PathBuf>) -> io::Result<Self>;
    pub fn current(&self) -> io::Result<MaterialVersion>;
    pub fn stage(&self, id: &str, certificate: &[u8], private_key: &[u8], chain: &[u8]) -> io::Result<StagedMaterial>;
    pub fn activate(&self, staged: &StagedMaterial) -> io::Result<()>;
    pub fn rollback(&self, staged: &StagedMaterial) -> io::Result<()>;
}
```

- [ ] **Step 1: Write failing material tests**

Assert:

- staging writes `node.crt`, `node.key`, and `node-chain.pem`;
- Unix `CURRENT` is a symlink and resolves to a complete version;
- activate switches `CURRENT`;
- rollback restores the previous version;
- Windows fallback pointer file resolves through the manager.

- [ ] **Step 2: Run the failing tests**

Run: `cargo test -p rcaster-service --test pki_material`
Expected: FAIL because the module does not exist.

- [ ] **Step 3: Implement staging and switching**

Create `versions/<id>`, write files, `fsync`, and atomically rename a temporary symlink on Unix. On Windows, use a pointer file fallback for local development. Reject existing version IDs and group/other-readable private keys on Unix.

- [ ] **Step 4: Run tests**

Run: `cargo test -p rcaster-service --test pki_material`
Expected: PASS.

### Task 6: Wire configured listeners in the application

**Files:**
- Modify: `crates/rcaster-app/src/main.rs`
- Modify: `crates/rcaster-app/tests/serve_binary.rs`

**Interfaces:**
- Consumes:
  - `admin_plain_bind`
  - `public_plain_bind`
  - plaintext listener functions

- [ ] **Step 1: Write failing binary tests**

Add tests that start one HTTP Admin listener and one HTTP Public listener and verify login pages are reachable without TLS. Add a dual-listener test on distinct ports.

- [ ] **Step 2: Run the failing tests**

Run: `cargo test -p rcaster-app --test serve_binary plain_listener`
Expected: FAIL.

- [ ] **Step 3: Wire listeners**

Create tasks for every configured Admin and Public listener. Allow operation recovery whenever either Admin transport is enabled. Keep TLS and plain tasks independent so one bind failure aborts startup.

- [ ] **Step 4: Run binary tests**

Run: `cargo test -p rcaster-app --test serve_binary`
Expected: PASS.

### Task 7: Full foundation verification

**Files:**
- No source changes.

- [ ] **Step 1: Format**

Run: `cargo fmt --all -- --check`
Expected: PASS.

- [ ] **Step 2: Run targeted tests**

Run: `cargo test -p rcaster-app --test pki_config --test standalone_config --test serve_binary`
Expected: PASS.

- [ ] **Step 3: Run service tests**

Run: `cargo test -p rcaster-service`
Expected: PASS.

- [ ] **Step 4: Run workspace tests**

Run: `cargo test --workspace`
Expected: PASS.

- [ ] **Step 5: Inspect worktree without committing**

Run: `git status --short`
Expected: only intended source/test changes plus pre-existing user changes; no `.env`, private key, token, or generated secret files.
