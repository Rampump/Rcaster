# RCaster Unified Web Portal Design

## Goal

Expose one browser URL for anonymous station discovery, authenticated user
features, and administrator controls. The default page is an anonymous
open-source map with online stations. A single login decides which sidebar
entries and application modules are available.

## Entry Point

The public listener serves the unified portal at `/` and `/public/`.
`/admin/` remains the administrator application and is loaded in embedded mode
from the portal. Existing URLs remain available for compatibility.

The deployment uses Nginx on the same host as each RCaster node:

```text
/                    -> local public listener
/app.js              -> local public listener
/api/v1/*            -> local public listener
/admin/              -> local admin listener
/admin/app.js        -> local admin listener
/admin/v1/*          -> local admin listener
```

WebSocket requests are proxied with HTTP/1.1 Upgrade headers.

## Anonymous Experience

- No sidebar.
- Open-source map occupies the main area.
- Online stations are shown as map markers.
- The header contains a Login button.
- Anonymous users can inspect advertised stations but cannot monitor or mutate.

## Authenticated Experience

`POST /api/v1/auth/login` returns `role` and `capabilities`.

Normal Web users receive:

- Map
- Stations
- Monitor
- Account/logout

Administrators receive the normal user entries plus:

- Overview
- Sources
- Users & Mountpoints
- Sessions & NEAR
- Access Security
- Configuration & Operations
- Rolling Upgrade
- PKI
- Audit

The portal creates the public Web session first. When the returned role is
`admin`, it also calls `/admin/v1/auth/login` with the same credentials and
keeps the administrator CSRF token in memory. This preserves existing admin
API security rather than weakening `/admin/v1/*`.

## Administrator Content

The existing administrator HTML remains a separate document for compatibility
and containment. With `?embed=1`, it hides its own sidebar and login chrome.
The unified portal owns the outer sidebar and loads the selected admin hash
route into an iframe. This avoids merging two large, independently tested
JavaScript applications while preserving the one-domain, one-navigation UX.

The iframe uses the same origin and existing admin session cookie. It cannot
access admin data without a valid administrator session.

## Permissions

- Anonymous: public read-only APIs only.
- Web user: public APIs requiring a Web session and CSRF.
- Admin: public APIs plus `/admin/v1/*` with admin session and CSRF.
- NTRIP permissions remain controlled by `ntrip_enabled` and mountpoint
  ownership/expectations.

Client-side capability checks only choose controls. Every backend endpoint
continues to authorize independently.

## Nginx and Client IP

Nginx sends `X-Forwarded-For: $remote_addr` to only the HTTP Public and Admin
listeners. RCaster trusts that header only from configured Nginx loopback
addresses.
NTRIP listeners remain directly reachable and do not require PROXY protocol.

Required RCaster configuration:

```json
{
  "admin_plain_bind": "127.0.0.1:5758",
  "public_plain_bind": "127.0.0.1:8443",
  "http_proxy": {
    "trusted_cidrs": ["127.0.0.1/32", "::1/128"]
  }
}
```

Required Nginx behavior:

- Preserve `Host`.
- Proxy HTTP/1.1 for WebSocket.
- Send `X-Forwarded-For: $remote_addr` to the Public and Admin upstreams.
- Never expose RCaster Admin or Public listeners directly when Nginx is the
  client-IP trust boundary.

## Multi-node Behavior

Every node runs the same Nginx route table and unified portal assets. A node can
be reached through its own hostname, IP, or a central load balancer. Admin and
emergency sessions as well as public Web sessions are stored in etcd in cluster
mode, so requests may use another healthy node without losing the session.

## Testing

- Public auth response includes role and capabilities.
- Anonymous portal renders map and no sidebar.
- Normal Web login renders user sidebar and no admin entries.
- Admin login establishes both sessions and renders admin entries.
- Admin iframe hides its own sidebar.
- Nginx forwarded IP resolves the real client IP.
- NTRIP source/client traffic remains operational without PROXY protocol.
- Standalone and clustered Chromium/Firefox browser E2E pass.
