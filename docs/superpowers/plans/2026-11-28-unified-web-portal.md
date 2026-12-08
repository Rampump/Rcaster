# Unified Web Portal Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Provide one browser URL with an anonymous open-source station map and a role-driven sidebar for normal users and administrators.

**Architecture:** The Public listener serves the unified portal and Public API. Nginx routes `/admin/*` to the Admin listener on the same origin. The portal establishes the public session first and additionally establishes the admin session for administrators. The existing admin application is embedded without its own sidebar.

**Tech Stack:** Rust HTTP/WebSocket services, embedded vanilla HTML/CSS/JavaScript, Nginx, existing etcd-backed sessions/accounts.

**Spec:** `docs/superpowers/specs/2026-11-28-unified-web-portal-design.md`

## Global Constraints

- NTRIP ports remain outside Nginx HTTP routing.
- Admin endpoints continue to require `role=admin`, admin session and CSRF.
- Public and admin listeners may trust PROXY protocol only from configured proxy CIDRs.
- One account database serves Public, Admin and NTRIP.
- No Git push and no soak result changes.
- Existing `/admin/` and `/public/` URLs remain available.

---

### Task 1: Public Session Roles

**Files:**
- Modify: `crates/rcaster-service/src/public_auth.rs`
- Modify: `crates/rcaster-service/src/public.rs`
- Test: `crates/rcaster-service/tests/public_api.rs`

**Interfaces:**
- Produces: `PublicSession.role: String`
- Produces: `PublicIdentity.role: String`
- Produces: login/session JSON fields `role` and `capabilities`

- [ ] Add a failing test asserting an admin public login returns
  `role=admin` and includes `admin` in capabilities.
- [ ] Run `cargo test -p rcaster-service --test public_api` and verify failure.
- [ ] Add serde-defaulted `role` fields and derive capabilities from the account
  record during login/authentication.
- [ ] Run `cargo test -p rcaster-service --test public_api`.

### Task 2: HTTP-only PROXY Protocol

**Files:**
- Modify: `crates/rcaster-app/src/config.rs`
- Modify: `crates/rcaster-app/src/main.rs`
- Test: `crates/rcaster-app/tests/standalone_config.rs`

**Interfaces:**
- Produces: optional `http_proxy_protocol.trusted_cidrs`
- Consumes: existing `ProxyProtocolConfig`

- [ ] Add a failing config test for `http_proxy_protocol`.
- [ ] Run the named test and verify failure.
- [ ] Add the config field and pass it only to Admin/Public service state.
- [ ] Verify NTRIP still receives only the existing `proxy_protocol` setting.
- [ ] Run the standalone config tests.

### Task 3: Unified Portal Shell

**Files:**
- Modify: `crates/rcaster-service/src/public.rs`
- Modify: `crates/rcaster-service/src/public_app.js`
- Test: `crates/rcaster-service/tests/public_api.rs`

**Interfaces:**
- Consumes: `POST /api/v1/auth/login`, `GET /api/v1/auth/session`
- Consumes: `POST /admin/v1/auth/login`, `GET /admin/v1/auth/csrf`
- Produces: hash routes `#/map`, `#/stations`, `#/monitor`, `#/admin/<route>`

- [ ] Add a failing HTML test for map-first layout, login button, hidden
  sidebar and role-driven navigation markers.
- [ ] Replace the public page with the unified portal shell while retaining
  all existing public element IDs.
- [ ] Implement public/admin login, logout, session restore, capability-based
  sidebar rendering and hash routing.
- [ ] Run Public API tests and JavaScript syntax validation.

### Task 4: Embedded Admin Mode

**Files:**
- Modify: `crates/rcaster-service/src/admin.rs`
- Modify: `crates/rcaster-service/src/admin_app.js`
- Test: `crates/rcaster-service/tests/admin_api.rs`

**Interfaces:**
- Consumes: query parameter `embed=1`
- Produces: admin page class `admin-embedded`

- [ ] Add a failing test asserting the admin script handles `embed=1`.
- [ ] Add the embedded-mode class and CSS that hides sidebar/login chrome.
- [ ] Preserve direct `/admin/` behavior without `embed=1`.
- [ ] Run admin API tests.

### Task 5: Nginx Deployment

**Files:**
- Create: `deploy/nginx/rcaster.conf.example`
- Modify: `docs/rcaster-deployment-guide.md`

**Interfaces:**
- Consumes: Public `127.0.0.1:8443`
- Consumes: Admin `127.0.0.1:5758`

- [ ] Add one server-block example with `/api/v1`, `/admin`, WebSocket Upgrade
  and `proxy_protocol on`.
- [ ] Document per-node hostnames and central load-balancing behavior.
- [ ] Document that NTRIP ports bypass Nginx.
- [ ] Validate with `nginx -t` where Nginx is installed.

### Task 6: End-to-end Acceptance

**Files:**
- Modify: `tools/web-e2e/run_browser_e2e.py`
- Modify: `docs/frontend-ui-feature-inventory.md`

**Interfaces:**
- Consumes: unified portal and existing APIs

- [ ] Add browser assertions for anonymous map, no sidebar, normal-user
  sidebar, admin sidebar and embedded admin mode.
- [ ] Run standalone and clustered Chromium/Firefox E2E.
- [ ] Run `cargo test --workspace`, `cargo clippy` and JavaScript checks.
- [ ] Deploy to the five-node test cluster and verify health, map access and
  administrator login.
