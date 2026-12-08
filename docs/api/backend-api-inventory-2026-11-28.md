# RCaster 后端 API 清单（2026-11-28）

> 口径：以 `crates/rcaster-service/src/{admin,public,health,pki_http}.rs` 中的手写分发器为准，按「方法 + 路径模式」计数，一个 handler 承载多个方法算多条。不是 axum Router，路由靠 `if method == "..." && path == "..."` 链式匹配，顺序敏感。
> 统计结果：**95 条路由** = 管理面 76（含 2 条静态资源、1 个 WebSocket）+ 公共面 13（含 2 条静态资源、1 个 WebSocket）+ 健康面 3 + 集群入网 3。其中 JSON 接口 **86 条**，纯文本探针 3 条。
> 配套阅读：`docs/frontend-ui-feature-inventory.md`（前端页面/交互清单，2026-11-27）、`docs/superpowers/plans/2026-11-28-unified-web-portal.md`（统一门户设计：Public 监听器出页面，Nginx 把 `/admin/*` 转到 Admin 监听器）。本文只写后端接口与二者的对接关系。

## 0. 五个监听器（决定了"前端能不能打到接口"）

| 监听器 | 配置键 | 承载内容 | 备注 |
|---|---|---|---|
| NTRIP | `bind` / `tls_bind` | NTRIP 1.0/2.0 + SOURCETABLE | 不承载任何 HTTP API |
| 管理面 | `admin_bind`（TLS）/ `admin_plain_bind` | `/admin`、`/admin/app.js`、`/admin/v1/*` | init 在 `main.rs:916`、`main.rs:928` |
| 公共面 | `public_bind`（TLS）/ `public_plain_bind` | `/`、`/app.js`、`/api/v1/*` | `main.rs:1000`、`main.rs:1014` |
| 健康面 | `health_bind` | `/health/live`、`/health/ready`、`/metrics` | `main.rs:611` |
| 集群入网 | `pki.enrollment.bind` / `pki.renew.bind` | `/cluster/v1/*` | `main.rs:1025`、`main.rs:1059` |

**关键点：管理面和公共面是两个独立 TCP 监听器。** 公共面 `public.rs` 的分发器只认自己那 13 条路由，遇到 `/admin/v1/*` 直接落到末尾的 `unknown public route` → 404。

## 1. 管理面 `/admin/v1`（76 条）

鉴权：`Access::Service`（`Authorization: Bearer <service token>`，只读）或 `Access::Admin`（cookie / API token）。
写操作额外要求 `X-CSRF-Token`（仅 Session 身份）；scope 按路径前缀判定（`admin.rs:546-568`）。

### 1.1 认证 / 会话 / API 令牌（7）

| # | 方法 路径 | 功能 | 前端调用点 | standalone |
|---|---|---|---|---|
| 1 | `POST /admin/v1/auth/login` | 管理员登录，下发 `rcaster_admin_session*` cookie + csrf | `admin_app.js` 登录表单 | 可用 |
| 2 | `POST /admin/v1/auth/logout` | 清 admin cookie（`admin.rs:765`） | 公共门户 logout 也会调用 | 可用 |
| 3 | `GET /admin/v1/auth/session` | 当前身份（`service` / `session` / `api_token`） | 管理台启动探测 | 可用 |
| 4 | `GET /admin/v1/auth/csrf` | 重新取 csrf | 公共门户 `restoreAdminSession` | 可用 |
| 5 | `GET /admin/v1/api-tokens` | 列出 API 令牌 | 安全页 | 可用 |
| 6 | `POST /admin/v1/api-tokens` | 创建令牌（scopes / 有效期），返回明文一次 | 安全页 | 可用 |
| 7 | `DELETE /admin/v1/api-tokens/{id}` | 删除令牌 | 安全页 | 可用 |

### 1.2 概览 / 节点（5）

| # | 方法 路径 | 功能 | 前端 | standalone |
|---|---|---|---|---|
| 8 | `GET /admin/v1/cluster/status` | 集群/本机源数、会话数、节点状态 | 概览页 | 返回本机数据 |
| 9 | `GET /admin/v1/versions` | caster 版本、config schema、各节点版本、TLS 到期时间 | 概览页 | `nodes: []` |
| 10 | `GET /admin/v1/maintenance` | 维护态 + ready | 概览页 | 可用 |
| 11 | `POST /admin/v1/maintenance` | 切换维护态（standalone 分支 `admin.rs:721`，cluster 分支 `admin.rs:999`，**两处重复实现**） | 概览页开关 | 可用 |
| 12 | `GET /admin/v1/relays` | relay 视图 | 概览页 | 恒 `[]` |

### 1.3 数据源 / 流（12）

| # | 方法 路径 | 功能 | 前端 | standalone |
|---|---|---|---|---|
| 13 | `GET /admin/v1/sources` | 源列表，支持 `primary_format`/`caster_id`/`region`/`validation_result`/`expected_format_mismatch`/`msm_version`/`cursor`/`limit`(≤500)（`admin.rs:4321-4457`） | 数据源页 | 可用（只本机） |
| 14 | `GET /admin/v1/sources/{mp}` | 单源 STR 记录 | 未调用 | 可用 |
| 15 | `GET /admin/v1/sources/{mp}/health` | 源健康：包数/字节/码率/CRC 比/有效帧比/警告码 | 数据源页详情 | 可用 |
| 16 | `DELETE /admin/v1/sources/{mp}` | 断开源（standalone `:903`，cluster `:1699`） | 数据源页 | 可用 |
| 17 | `GET /admin/v1/source-cooldowns` | 源冷却/熔断列表 | 数据源页 | `[]` |
| 18 | `DELETE /admin/v1/source-cooldowns/{fingerprint}` | 清除冷却 | 数据源页 | 503 |
| 19 | `GET /admin/v1/source-events` | 源事件流（从审计日志前缀过滤而来，`admin.rs:2611`） | 数据源页 | 可用 |
| 20 | `GET /admin/v1/streams/{mp}/summary` | 流摘要（订阅者、码率等） | 操作确认弹窗 | 可用 |
| 21 | `GET /admin/v1/streams/{mp}/history` | 码率历史点（≤300） | 源健康图 | 可用 |
| 22 | `POST /admin/v1/streams/{mp}/monitor` | 仅写审计并返回 WS URL；**WS 不依赖它** | 未调用 | 可用 |
| 23 | `DELETE /admin/v1/streams/{mp}/monitor` | 踢掉该挂载点的管理 WS | 未调用 | 可用 |
| 24 | `GET /admin/v1/ws?mountpoint=` | 管理实时监控 WebSocket，推送 `monitor_ready` / `monitor_snapshot` / `monitor_closed` | 监控面板 | 可用 |

### 1.4 会话与 NEAR（6）

| # | 方法 路径 | 功能 | 前端 | standalone |
|---|---|---|---|---|
| 25 | `GET /admin/v1/sessions` | 当前会话（standalone 读内存，cluster 读 etcd） | NEAR 页 | 可用 |
| 26 | `DELETE /admin/v1/sessions/{id}` | 断开会话（`admin.rs:928` / `:1645`） | NEAR 页 | 可用 |
| 27 | `GET /admin/v1/near` | NEAR 开关 + 挂载点 | 未调用 | 可用 |
| 28 | `GET /admin/v1/near/clients` | NEAR 虚拟站的客户端列表 | NEAR 页 / 账号页 | **恒 `[]`**（`admin.rs:2765-2773` 直接返回空） |
| 29 | `GET /admin/v1/near/mountpoint` | NEAR 挂载点名 + generation | NEAR 页 | 可用（`mode: standalone`） |
| 30 | `PUT /admin/v1/near/mountpoint` | 改 NEAR 名（冲突校验 / 递增 generation） | NEAR 页 | 503 |

### 1.5 账号（11）

| # | 方法 路径 | 功能 | 前端 | standalone |
|---|---|---|---|---|
| 31 | `GET /admin/v1/users?search=&page=&limit=` | 用户搜索与分页列表；含 NTRIP 在线状态、在线时长和会话 IP，在线用户优先 | 用户管理页 | 可用 |
| 32 | `GET /admin/v1/users/{id}` | 单用户 | 未调用 | 可用 |
| 33 | `GET /admin/v1/users/{id}/sessions` | 该用户的会话 | 未调用 | 503 |
| 34 | `POST /admin/v1/users` | 建用户（cluster `:1758` / standalone `:3673`） | 账号页 | 可用 |
| 35 | `PATCH /admin/v1/users/{id}` | 改用户（含批量禁用） | 账号页 | 可用 |
| 36 | `DELETE /admin/v1/users/{id}` | 删用户 | 账号页 | 可用 |
| 37 | `GET /admin/v1/mountpoints?search=&page=&limit=` | 挂载点搜索与分页列表，含所有者、在线状态、Caster、接入时间、IP 和设备/软件 | 挂载点管理页 | 可用 |
| 38 | `GET /admin/v1/mountpoints/{mp}` | 单挂载点 | 未调用 | 可用 |
| 39 | `POST /admin/v1/mountpoints` | 建挂载点 | 账号页 | 可用 |
| 40 | `PATCH /admin/v1/mountpoints/{mp}` | 改挂载点（含 STR 配置/坐标/区域/广告位） | 账号页 | 可用 |
| 41 | `DELETE /admin/v1/mountpoints/{mp}` | 删挂载点 | 账号页 | 可用 |

### 1.6 安全 / 审计（6）

| # | 方法 路径 | 功能 | 前端 | standalone |
|---|---|---|---|---|
| 42 | `GET /admin/v1/blacklist` | 黑名单规则 | 安全页 | 可用 |
| 43 | `GET /admin/v1/blacklist/{id}` | 单规则 | 未调用 | 可用 |
| 44 | `POST /admin/v1/blacklist` | 新建规则（`quota` 必填） | 安全页 | 可用（`admin.rs:607`） |
| 45 | `PATCH /admin/v1/blacklist` | 更新规则（cluster 支持 `If-Match` 修订冲突） | 安全页 | 可用（无 If-Match） |
| 46 | `DELETE /admin/v1/blacklist/{id}` | 删规则 | 安全页 | 可用 |
| 47 | `GET /admin/v1/audit` | 审计事件（`limit`≤1000） | 审计页 / 升级页 / PKI 页 | 可用 |

### 1.7 配置与运维（11）

| # | 方法 路径 | 功能 | 前端 | standalone |
|---|---|---|---|---|
| 48 | `GET /admin/v1/config/status` | generation / revision / available / healthy | 运维页 | `available:false` |
| 49 | `GET /admin/v1/config` | 完整 CasterConfig + revision | 运维页编辑器 | 503 |
| 50 | `PUT /admin/v1/config` | 发布新配置（schema 校验 + generation 递增） | 运维页保存 | 503 |
| 51 | `POST /admin/v1/config/apply` | 同上（语义别名） | 运维页 | 503 |
| 52 | `POST /admin/v1/config/reload` | 从 etcd 重载并裁剪历史修订 | 运维页按钮 | 503 |
| 53 | `GET /admin/v1/config/revisions` | 配置修订历史（≤500） | 运维页回滚列表 | 503 |
| 54 | `POST /admin/v1/operations/preview` | 批量操作预演（返回 digest 供二次确认） | 运维页 | 503 |
| 55 | `POST /admin/v1/operations` | 创建批量操作 / `config.rollback` | 运维页 | 503 |
| 56 | `GET /admin/v1/operations/{id}` | 单操作状态 | 运维页轮询 | 503 |
| 57 | `POST /admin/v1/operations/{id}/cancel` | 取消 | 运维页 | 503 |
| 58 | `POST /admin/v1/operations/{id}/retry` | 重试 | 运维页 | 503 |

> `GET /admin/v1/operations`（列表）**没有实现**，只有 `/{id}`。

### 1.8 滚动升级（6）

| # | 方法 路径 | 功能 | 前端 | standalone |
|---|---|---|---|---|
| 59 | `POST /admin/v1/upgrades/preview` | 升级预演（digest） | 升级页 | 503 |
| 60 | `POST /admin/v1/upgrades` | 发起升级 | 升级页 | 503 |
| 61 | `GET /admin/v1/upgrades/{id}` | 单升级状态 | 升级页 | 503 |
| 62 | `POST /admin/v1/upgrades/{id}/cancel` | 取消 | 升级页 | 503 |
| 63 | `POST /admin/v1/upgrades/{id}/approve` | 审批 | 升级页 | 503 |
| 64 | `POST /admin/v1/upgrades/{id}/rollback` | 回滚 | 升级页 | 503 |

> `GET /admin/v1/upgrades`（列表）**没有实现**。

### 1.9 PKI（10）

| # | 方法 路径 | 功能 | 前端 | standalone |
|---|---|---|---|---|
| 65 | `GET /admin/v1/pki/join-requests` | 入网申请列表 | PKI 页 | 503（无 `pki_admin`） |
| 66 | `POST /admin/v1/pki/join-requests/{id}/approve` | 批准（同 caster_id 冲突 409） | PKI 页 | 503 |
| 67 | `POST /admin/v1/pki/join-requests/{id}/reject` | 驳回（带 reason） | PKI 页 | 503 |
| 68 | `POST /admin/v1/pki/ntrip-tls/import` | 导入 NTRIP 监听器 TLS 证书/私钥 | PKI 页 | 需 HTTPS 管理面 + `pki` 配置，否则 403/503 |
| 69 | `POST /admin/v1/pki/nodes/{caster_id}/revoke` | 按 serial 吊销节点证书 | PKI 页 | 503 |
| 70 | `GET /admin/v1/pki/crl` | 取 CRL PEM | 未调用 | 503 |
| 71 | `GET /admin/v1/pki/rotation` | Issuing CA 轮换状态 | PKI 页 | 503 |
| 72 | `POST /admin/v1/pki/rotation` | 轮换状态推进 | PKI 页 | 503 |
| 73 | `POST /admin/v1/pki/issuing-ca/rotate/prepare` | 启动新 generation | PKI 页 | 503 |
| 74 | `POST /admin/v1/pki/issuing-ca/rotate/{import\|distributed\|publish\|activate\|drain\|finalize\|abort}` | 轮换七阶段推进 | PKI 页 | 503 |

### 1.10 静态资源（2）

| # | 方法 路径 | 功能 |
|---|---|---|
| 75 | `GET /admin` `/admin/` | 管理台 HTML（内嵌 tile origins） |
| 76 | `GET /admin/app.js` | 管理台前端 JS |

## 2. 公共面 `/api/v1`（13 条）

| # | 方法 路径 | 功能 | 前端 | 鉴权 |
|---|---|---|---|---|
| 77 | `GET /` `/public/` | 公共门户 HTML | — | 匿名 |
| 78 | `GET /app.js` | 公共门户 JS | — | 匿名 |
| 79 | `POST /api/v1/auth/login` | 门户登录（返回 role/capabilities/csrf） | 登录框 | 匿名 + 限流 |
| 80 | `POST /api/v1/auth/logout` | 退出 | 退出按钮 | session + CSRF |
| 81 | `GET /api/v1/auth/session` | 会话状态（未登录也返 200 + anonymous） | 启动/刷新 | 匿名 |
| 82 | `GET /api/v1/auth/csrf` | 取 csrf | logout 兜底 | session |
| 83 | `POST /api/v1/monitors/{mp}/ticket` | 签发 60s 监控票据 cookie（限用户启动速率） | 点"监控" | session + CSRF |
| 84 | `GET /api/v1/monitors/{mp}/ws` | 监控 WebSocket（票据一次性消费） | 监控面板 | 票据 cookie |
| 85 | `GET /api/v1/mountpoints` | 挂载点目录（`cursor`/`limit`≤500/`region`） | 站点表 | 匿名 |
| 86 | `GET /api/v1/public/str` | 全量 STR JSON | **未调用** | 匿名 |
| 87 | `GET /api/v1/public/map/stations` | 地图 GeoJSON（`bbox` 过滤） | 地图 | 匿名 |
| 88 | `GET /api/v1/public/map/config` | 瓦片源与可选地图源 | 地图初始化 | 匿名 |
| 89 | `GET /api/v1/public/streams/{mp}/history` | 码率历史（≤300） | 监控图 | 匿名 |

## 3. 健康面（3 条）

| # | 方法 路径 | 功能 | 备注 |
|---|---|---|---|
| 90 | `GET /health/live` | 存活探针，`ok` | 纯文本 |
| 91 | `GET /health/ready` | 就绪探针；维护态或未就绪 → 503 `not ready` | 纯文本 |
| 92 | `GET /metrics` | Prometheus 指标；配了 `health_metrics_token` 则要求 Bearer | 纯文本 |

## 4. 集群入网面（3 条，`pki_http.rs`）

| # | 方法 路径 | 功能 |
|---|---|---|
| 93 | `POST /cluster/v1/enrollment/requests` | 节点提交 CSR 入网申请（校验 cluster_id / activation_secret） |
| 94 | `GET /cluster/v1/enrollment/requests/{id}` | 申请方轮询状态/证书 |
| 95 | `POST /cluster/v1/enrollment/requests/{id}/activate` | 激活并下发 |

> 同一个 `POST /cluster/v1/enrollment/requests` 在 bootstrap 监听器上还有一条独立实现（`pki_http.rs:209` 起）。

---

## 5. 页面 → 接口映射（前端实际调用矩阵）

管理台（`admin_app.js`）：

| 页面 | 加载时调用 | 操作时调用 |
|---|---|---|
| 概览 overview | `cluster/status`、`relays`、`maintenance`、`versions` | `POST maintenance` |
| 数据源 sources | `sources`（limit=500 循环）、`source-cooldowns`、`source-events?limit=50`、`users`、`mountpoints` | `sources/{mp}/health`、`streams/{mp}/summary`、`streams/{mp}/history`、`DELETE sources/{mp}`、`DELETE source-cooldowns/{fp}` |
| 账号 accounts | `users`、`mountpoints` | `POST/PATCH/DELETE users`、`POST/PATCH/DELETE mountpoints` |
| NEAR / 会话 near | `near/clients`、`near/mountpoint`、`sessions`、`blacklist` | `PUT near/mountpoint`、`DELETE sessions/{id}` |
| 安全 security | `blacklist`、`api-tokens` | `POST/PATCH/DELETE blacklist`、`POST/DELETE api-tokens` |
| 配置与运维 operations | `config/status`、`config`、`config/revisions?limit=20` | `PUT config` / `config/apply`、`config/reload`、`operations/preview`、`operations`、`operations/{id}`（轮询）、`cancel` / `retry` |
| 滚动升级 upgrade | 无（表单驱动） | `upgrades/preview`、`upgrades`、`upgrades/{id}`、`cancel/approve/rollback`、`audit` |
| PKI | `pki/join-requests`、`pki/rotation` | `approve`、`reject`、`pki/ntrip-tls/import`、`nodes/{id}/revoke`、`rotation`、`issuing-ca/rotate/*`、`audit` |
| 审计 audit | `audit?limit=50` | — |
| 实时监控 | — | `GET ws?mountpoint=` |

公共门户（`public_app.js`）：

| 页面 | 接口 |
|---|---|
| 地图 `#/map` | `public/map/config`、`public/map/stations?bbox=` |
| 站点 `#/stations` | `mountpoints`（limit=500 循环） |
| 监控 `#/monitor` | `monitors/{mp}/ticket` → `monitors/{mp}/ws` → `public/streams/{mp}/history?limit=300` |
| 登录/退出 | `auth/login`、`auth/logout`、`auth/session`、`auth/csrf` |
| 管理员嵌入 | `GET /admin/?embed=1#/...` iframe + **另做一次** `/admin/v1/auth/login` |

---

## 6. 目前可见的前后端交互问题

### P1 统一门户只统一到浏览器 Origin，实际靠 Nginx 拼两个监听器（高）

公共门户的"管理员"能力不是自己实现，而是：拿同一套账号在 `/api/v1/auth/login` 登录后，**再对同源 `/admin/v1/auth/login` 打一次**（`public_app.js:19` `establishAdminSession`），失败就显示 `status.adminUnavailable`，文案直接写"请确认同域 Nginx 的 /admin 路由"。

设计上这是成立的：仓库已提供 `deploy/nginx/rcaster.conf.example`，把 `/`、`/app.js`、`/api/v1/` 转给 public 监听器（8443），把 `/admin`、`/admin/` 转给 admin 监听器（5758）。但由此带来三个硬约束：

- **必须走反代**。直连 public 监听器（没有 `/admin` 前缀路由）时，`/admin/v1/*` 落在 public 分发器 → 404，门户降级为一个只读目录，且只有一句"管理员接口不可用"。
- **一个用户两次登录、两套会话、两套 csrf**（`rcaster_web_session*` 与 `rcaster_admin_session*`），退出时还要按顺序调两次 logout。
- cookie 不按端口隔离，两个监听器会互收对方的会话 cookie，暴露面被放大。

### P2 令牌 scope 与页面能力不匹配（高，仅 API 令牌）

后端写操作 scope 由路径前缀决定（`admin.rs:546-558`）：

- `/admin/v1/upgrades*` → `upgrade:write`
- `/admin/v1/pki/*` → `cluster:pki`；`/pki/issuing-ca/rotate/*` → `cluster:pki_rotate`

管理员 **cookie 会话**拿到的是全量 7 个 scope（`admin_auth.rs:549-559`：`admin:read`、`admin:write`、`operations:write`、`upgrade:write`、`cluster:admin`、`cluster:pki`、`cluster:pki_rotate`），所以浏览器里点 PKI/升级是通的。

缺口在 **API 令牌**：后端 `create_api_token` 白名单允许这 7 个，但前端创建框只有两档（`admin_app.js`）：`read = ['admin:read']`、`full = ['admin:read','admin:write','operations:write']`。**`upgrade:write` / `cluster:pki` / `cluster:pki_rotate` 在 UI 上授不出去** → 用令牌驱动升级页、PKI 页必然 403，且页面没有任何前置提示。

### P3 standalone 下大面积 503，但 UI 不按模式收敛（高）

依赖 `state.runtime` 的接口在单机部署一律 503：`config`、`config/apply`、`config/reload`、`config/revisions`、`near/mountpoint`(PUT)、`operations/*`、`upgrades/*`、`pki/join-requests`、`pki/nodes/*`、`pki/rotation`。而管理台只判断"是否 service 只读"，不判断 standalone，按钮照常渲染，点下去只能看到 `cluster runtime unavailable`。

唯一能判模式的信号是 `GET /admin/v1/config/status → {available:false}`，但只有运维页用了它。

配套两个静默失真：

- `GET /admin/v1/near/clients` 在 standalone 恒返 `{clients: []}`（`admin.rs:2765-2773`），NEAR 页在单机永远是空表 —— 看起来像"没客户端"，实际是"没实现"。
- `GET /admin/v1/relays` 在 standalone 恒返 `[]`；`GET /admin/v1/source-cooldowns` 恒返 `[]`。

### P4 死接口（定义了但前端从不调用）（中）

| 接口 | 现状 |
|---|---|
| `POST/DELETE /admin/v1/streams/{mp}/monitor` | 只写审计并回一个 WS URL；WS 自身独立鉴权，不依赖它（`admin.rs:1599-1644`）。前端直接开 WS。 |
| `GET /admin/v1/near` | 前端只用 `near/mountpoint` + `near/clients` |
| `GET /admin/v1/pki/crl` | 前端零引用 |
| `GET /admin/v1/users/{id}/sessions` | 前端零引用 |
| `GET /admin/v1/users/{id}`、`GET /admin/v1/mountpoints/{mp}`、`GET /admin/v1/sources/{mp}`、`GET /admin/v1/blacklist/{id}` | 单条读取，前端只用列表 |
| `GET /api/v1/public/str` | 公共页只用 `mountpoints` / `map/stations` |

### P5 缺列表接口（中）

`GET /admin/v1/operations` 和 `GET /admin/v1/upgrades` 都不存在，只有 `/{id}`。运维页因此看不到历史操作/升级记录，只能对刚创建的一条轮询；刷新页面即丢失。

### P6 401 语义被前端粗暴吞并（中）

`api()` 里 `if (r.status===401) { expirePublicSession(); throw ... }`。但后端把 401 用在多种场景：

- `TICKET_REQUIRED` / `INVALID_TICKET`（监控票据）
- `UNAUTHENTICATED`（管理员会话失效）
- 登录限流前后的一些鉴权失败

结果：**点一次"监控"票据失败，会把整站登录态清空**；管理员会话过期也会连带清掉公共会话。

### P7 WebSocket 状态机只实现了一半（中）

后端推三类消息：`monitor_ready`、`monitor_snapshot`、`monitor_closed{reason: AUTH_CHANGED | ADMIN_CANCELED | ...}`。前端只处理 `monitor_snapshot`，`onclose` 统一显示"Monitor closed" —— 用户无法区分"被管理员踢掉""权限变更""限流"。

### P8 `source-events` 是审计日志的伪事件流（中）

`GET /admin/v1/source-events`（`admin.rs:2611-2664`）先取最近 1000 条审计，再按 `action.starts_with("source.")` 过滤，`limit` 默认 100、`before` 是以 `request_id` 做游标。前端只请求 `?limit=50`、从不翻页 → 源事件超过 50 条就静默截断；且它与 `858da08` 新增的 source lifecycle events 是两套数据来源。

### P9 单机/集群两套写实现容易走偏（中）

用户与挂载点的 CRUD 在 `admin.rs:1758-2500`（cluster）和 `admin.rs:3673-4228`（`standalone_account_write`）各写一遍。字段校验、返回体、冲突处理不完全对称：集群侧支持 `If-Match` 修订冲突（黑名单尤其明显），单机侧没有。前端同一表单在两种部署下行为不同，但 UI 没有区分。

### P10 匿名用户也能点"监控"（低）

`/api/v1/mountpoints` 匿名可读，列表每行都渲染 Monitor 按钮（`public_app.js: load()`），点击后 POST ticket 需要 session → 401 → 触发 P6 的登出清理。文案里有 `monitor.signInPrompt`，但按钮没有禁用。

---

## 7. 建议修复顺序（按性价比）

1. **统一入口**：让同一监听器同时服务 `/api/v1` 与 `/admin/v1`（或由 public 分发器在遇到 `/admin/` 时显式 302 到管理面并提示），并在公共门户里用一条登录链路，而不是"门户登录 + admin 再登录"。
2. **给接口打能力标记**：新增 `GET /admin/v1/meta`（mode、可用功能集、可选 scope 列表），前端据此渲染；替代现在靠 401/503 猜。
3. **补齐 scope 授信**：令牌创建增加 `upgrade:write`、`cluster:pki`、`cluster:pki_rotate`。
4. **修 standalone 的假数据**：`near/clients` 单机走 `state.connections.sessions()` 过滤；`relays`/`source-cooldowns` 明确返回 `{available:false}` 而不是空数组。
5. **按错误码分流 401**：`INVALID_TICKET`/`TICKET_REQUIRED` 不清会话；只有 `UNAUTHENTICATED` 才清。
6. **补两个列表接口** `GET /operations`、`GET /upgrades`，或明确从 UI 移除"历史"期待。
7. **收敛重复实现**：`POST maintenance` 与用户/挂载点 CRUD 的单机/集群分支合并成一个带 `Runtime` 抽象的写入层。

> 本文只做清点与归因，未改任何业务代码。行号以当前 HEAD 为准，后续重构后需重新核对。

---

## 8. 鉴权矩阵（是不是"每条 API 都有鉴权"）

**结论：不是。** 95 条路由分成 5 档，其中零凭据的公开路由 12 条（外加 1 条条件鉴权的 `/metrics`），其余 82 条都要求凭据。

| 档位 | 凭据 | 覆盖路由 |
|---|---|---|
| A 完全匿名 | 无 | `GET /admin`、`/admin/`、`/admin/app.js`、`GET /`、`/public/`、`/app.js`、`POST /api/v1/auth/login`、`GET /api/v1/auth/session`（返回 anonymous）、`GET /api/v1/mountpoints`、`/api/v1/public/str`、`/api/v1/public/map/stations`、`/api/v1/public/map/config`、`/api/v1/public/streams/{mp}/history`、`GET /health/live`、`GET /health/ready` |
| B 匿名但受限 | 登录限流（IP + 用户名） | `POST /api/v1/auth/login` 失败 5 次进锁、`Retry-After` |
| C 票据（一次性） | `rcaster_monitor_ticket` cookie，Path 限定 `/api/v1/monitors/{mp}/ws`、60s、消费即失效 + 每用户启动限流 | `POST /api/v1/monitors/{mp}/ticket`（需 Web 会话 + CSRF）；`GET /api/v1/monitors/{mp}/ws` |
| D 管理员鉴权 | admin 会话 cookie（`rcaster_admin_session*`）或 `Authorization: Bearer <api token>`；Session 身份写操作还要 `X-CSRF-Token` | 其余全部 `/admin/v1/*`（含 1 个 WS） |
| E 服务令牌 | `Authorization: Bearer <service token>`，**只读**，非 GET 一律 403 | 管理面只读查询 |
| F 节点激活凭据 | 请求头 `x-rcaster-activation`（bootstrap 监听器另需 `bootstrap_token`） | `GET /cluster/v1/enrollment/requests/{id}`、`POST .../activate` |
| G 条件鉴权 | 配了 `health_metrics_token` 则要 `Bearer` | `GET /metrics` |

### 容易踩的四点

1. **`/metrics` 的鉴权是"条件式"的**：只有 `health_bind` 绑 `0.0.0.0` / `[::]` 时才强制要求 `health_metrics_token`（`config.rs:709-711`、`config.rs:1469-1472`），绑 `127.0.0.1` 时默认裸奔。所以"绑回环 + 反代暴露"这个组合会绕过这条校验。
2. **`/admin`、`/admin/app.js` 没有鉴权**：只吐 UI 壳，不含任何数据；数据全靠后续 `/admin/v1/*` 的鉴权。这本身是正常的，但意味着管理界面可被任意探测、指纹识别。
3. **`POST /cluster/v1/enrollment/requests` 不需要凭据**（只校验 `cluster_id` 是否匹配 + 把 `activation_secret` 记进待审记录），真正把关在管理员 `/pki/join-requests/{id}/approve`。也就是说任何能连到入网端口的人都能往待审队列里塞记录（有 `pending_ttl` 过期与 `source_ip` 记录，但分发器层面没有限流）——这是可被刷的 DoS 面，不是越权。
4. **D 档的 scope 不是"一个 admin:write 走天下"**：按路径前缀特化（`admin.rs:546-558`）。`admin:read` 是**所有 GET** 的统一门槛，包括读审计、读用户、读 PKI 申请；而写侧还有 `upgrade:write`、`operations:write`、`cluster:pki`、`cluster:pki_rotate` 四个独立 scope。API 令牌 UI 只授得出前两个（见 P2）。

### 两处"看起来没鉴权、实际有"的地方

- `GET /admin/v1/ws`：在全局 scope 检查之前处理（`admin.rs:378`），但它自己做了 cookie/Bearer 鉴权、Origin 校验、每 actor 每挂载点连接数限制，并绑定 `web-user:{user_id}` 取消通道。
- `GET /api/v1/auth/session`：匿名也返 200，但只返回 `authenticated:false` 与 `capabilities:["map","stations"]`，不泄露账号信息。

### 不在 HTTP 面上的鉴权

NTRIP 端口（`bind` / `tls_bind`）是另一套：源与客户端走 `account_auth` / `source_claim`，可要求 TLS（`source_auth_require_tls`、`client_auth_require_tls` 默认 true），源还要过准入校验。NTRIP 连接不入审计、不打日志，只在 etcd 会话/指标/内存里留痕——审计和 HTTP API 都看不到它。
</content>
