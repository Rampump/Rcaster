# RCaster 前端 UI 与功能清单

生成日期：2026-11-27
适用范围：`E:\GitHub\Rcaster` 当前工作区
文档目的：说明 RCaster 前端有哪些界面、每个界面能做什么、调用哪些接口、实时连接如何工作、有哪些安全限制，以及前端文件清单。本文已同步 V3 统一 PKI、节点审批、证书吊销、NTRIP TLS 导入和 Issuing CA 轮换界面。

## 1. 总览

RCaster 当前有一个统一门户，并保留管理端兼容入口：

| 前端 | 入口 | 使用者 | 主要用途 |
|---|---|---|---|
| 统一门户 | `/`、`/app.js` | 匿名访问者、普通 Web 用户、管理员 | 默认 OSM 地图和在线站点；登录后按角色加载侧栏、监控和管理模块 |
| 管理兼容入口 | `/admin`、`/admin/app.js` | 管理员、只读 service token 调用方 | 完整的原有管理应用；统一门户以 `?embed=1` 内嵌该应用 |

两个入口支持简体中文和英文。默认跟随浏览器语言，也可以从页面右上角切换；
选择会保存在浏览器本地。管理员页面通过 `lang` 查询参数继承统一门户当前语言。

实现方式：

- 原生 HTML、CSS 和 JavaScript，没有 React、Vue、Svelte 等前端框架。
- 没有 npm、Vite、Webpack、Rollup 等前端构建流程。
- HTML 模板和 CSS 写在 Rust 源文件内；JavaScript 独立放在 `.js` 文件中，通过 `include_str!` 嵌入二进制。
- 管理端保持一份 HTML，通过 hash 路由和左侧导航拆分为多个页面；每个页面只加载自己的 API 数据。
- HTTP/1.1、TLS 和 WebSocket 均由 Rust 服务端直接处理。
- Admin 与 Public 都支持独立的 HTTP 和 HTTPS 监听器；Admin 登录不要求浏览器客户端证书。
- 两个前端均支持桌面和窄屏布局；窄屏断点为 `700px`。桌面和平板使用固定左侧导航，手机窄屏改为顶部布局。

### AI 功能核对

当前前端没有发现 AI、LLM、Prompt、推理、模型调用或“人工智能”相关入口。本文中的“功能”指前端 UI、交互、接口、实时监控和运维功能；如果“AI”实际想表达的是“UI”，本文已完整覆盖。

## 2. 总体架构

```text
浏览器
  └─ 同一域名统一门户
       ├─ 匿名：OSM 地图 + 在线站点
       ├─ 普通用户：地图、站点、监控
       └─ 管理员：普通用户功能 + 管理菜单
            └─ 内嵌管理应用
                 ├─ HTTP/HTTPS 管理监听器
                 ├─ 管理会话 / API Token / PKI
                 └─ /admin/v1/* 与 /admin/v1/ws
```

推荐由 Nginx 将 `/api/v1/*` 路由到 Public listener，将 `/admin/*`
路由到 Admin listener。两者在同一浏览器 Origin 下工作，Nginx 使用 PROXY
Protocol 传递真实客户端 IP。

前端不是独立的 SPA 应用服务器，而是 RCaster 二进制的一部分。管理端和公网端的 Rust 文件同时负责：

1. 返回 HTML。
2. 返回 JavaScript。
3. 解析 HTTP 请求。
4. 提供 JSON API。
5. 鉴权和 CSRF 校验。
6. 处理 WebSocket。
7. 限制请求体、连接数、并发和慢连接。

## 3. 管理控制台

### 3.1 页面定位

管理控制台是一份 HTML 的运维界面，页面标题为 `RCaster Admin`。登录前只显示居中的管理员登录卡片；登录成功后才显示左侧导航、账户状态和当前页面。页面使用 hash 路由，可直接刷新、收藏或分享具体页面。

| Hash 路由 | 页面内容 |
|---|---|
| `#/overview` | 集群状态、Relay、节点版本和维护模式 |
| `#/sources` | 源站、健康/历史、冷却和生命周期事件 |
| `#/accounts` | 用户和挂载点 |
| `#/near` | 会话、NEAR 客户端和集群级 NEAR 名称 |
| `#/security` | API Token 和黑名单 |
| `#/operations` | 配置、Operation 查询和批量操作 |
| `#/upgrade` | 签名滚动升级 |
| `#/pki` | 入群审批、节点吊销、NTRIP TLS 导入和 CA 轮换 |
| `#/audit` | 审计记录 |

主要视觉结构：

- 登录前为居中登录卡片，不显示侧边栏。
- 登录后为深色左侧导航和账户状态栏。
- 浅灰页面背景。
- 卡片式功能区块。
- 表格展示用户、挂载点、源站、会话、黑名单、审计等数据。
- 原生多行文本框用于直接编辑 Caster 配置和签名升级请求。
- 原生 `dialog` 用于危险操作确认。
- 切换 hash 或点击左侧导航时，只请求当前页面数据；10 秒自动刷新也只刷新当前页面。

### 3.2 登录、会话和权限

功能：

- 管理员用户名和密码登录。
- Admin 同时支持 HTTP 和 HTTPS；两种入口都不要求浏览器客户端证书。
- HTTP 使用 `rcaster_admin_session` Cookie，HTTPS 使用 `rcaster_admin_session_tls`，避免同一浏览器在两个 scheme 间混用会话。
- Cookie 在 HTTP 下不设置 `Secure`，在 HTTPS 下设置 `Secure`；HSTS 只在 HTTPS 响应发送。
- WebSocket Origin 按当前请求 scheme 校验，HTTP 页面连接 `ws://`，HTTPS 页面连接 `wss://`。
- 登录成功后获取 CSRF token。
- 启动时自动恢复已有管理员 session。
- 支持管理员会话和 API Bearer Token。
- 支持特殊 service token 的只读会话。
- service token 会话可以查看数据，但所有写控件会被隐藏或禁用。
- 退出登录。
- session 过期后自动回到登录状态。
- 管理员 API Token 支持 `admin:read`、`admin:write`、`operations:write` 等 scope。
- 管理写请求要求 `X-CSRF-Token`。
- API Token 写请求要求对应 scope，不使用浏览器 CSRF token。

相关交互：

- `login()`：登录。
- `logout()`：退出。
- `load()`：恢复 session、获取 CSRF、加载全部数据。
- `expireAdminSession()`：清理失效会话。
- `api()`：统一 fetch 封装、错误解析、CSRF 注入和 401 处理。

### 3.3 全局刷新与可靠性

管理页面每 10 秒自动刷新一次。

行为：

- 刷新时保留当前键盘焦点。
- 新刷新会取消上一轮未完成 GET 请求。
- 数据加载成功时显示最近更新时间。
- 数据加载失败时显示 `Data stale` 和最近成功时间。
- 自动重试采用指数退避，最大等待 60 秒。
- 写操作通过 `guarded()` 防止同一按钮被重复点击。
- API 错误会尽量提取后端 `message` 和 `code`。
- 危险操作使用自定义确认框，并显示影响范围。

### 3.4 集群概览

功能：

- 展示当前节点 `cluster/status` 原始 JSON。
- 显示当前 Caster ID、集群 ID、ready 状态、本地源数量和集群源数量。

接口：

- `GET /admin/v1/cluster/status`

### 3.5 源站筛选和源站列表

筛选项：

- `primary_format`
- `validation_result`
- `caster_id`
- `expected_format_mismatch`
- `msm_version`

列表字段：

- Mountpoint
- Format
- Format details
- Caster ID
- Validation result
- MSM versions
- 操作按钮

功能：

- 使用游标分页，每页最多请求 500 条。
- 筛选后重新加载源表。
- 对每个源提供 Health、History、Live、Disconnect 操作。
- 只读 service 会话不显示 Disconnect。

接口：

- `GET /admin/v1/sources?...`
- `GET /admin/v1/sources/{mountpoint}/health`
- `GET /admin/v1/streams/{mountpoint}/summary`
- `GET /admin/v1/streams/{mountpoint}/history?limit=120`
- `DELETE /admin/v1/sources/{mountpoint}`
- `WS /admin/v1/ws?mountpoint={mountpoint}`

### 3.6 源站健康和历史

功能：

- 查看源站 profile 和健康数据结构。
- 查看数据包数量、字节数、最近数据包年龄、码率、纠偏数据年龄、有效帧比例和 CRC 错误率。
- 加载最近历史点并在 Canvas 上绘制码率折线。
- 没有历史点时显示 `No history points`。

接口：

- `GET /admin/v1/sources/{mountpoint}/health`
- `GET /admin/v1/streams/{mountpoint}/history?limit=120`

### 3.7 管理端实时监控

功能：

- 对某个源建立管理员 WebSocket。
- 服务端每秒推送一次快照。
- 前端显示 `monitor_ready`、`monitor_snapshot` 和关闭原因。
- 监控失败后显示 `Retry live`。
- 同一页面切换源时会关闭旧监控连接。

消息类型：

- `monitor_ready`
- `monitor_snapshot`
- `monitor_closed`

关闭原因：

- `AUTH_CHANGED`
- `ADMIN_CANCELED`
- `SOURCE_CHANGED`

限制：

- 管理端全局最多 4 个 WebSocket。
- 每个 actor 最多 4 个 WebSocket。
- 单条 WebSocket 消息最大 64 KiB。
- 发送单帧超过 2 秒会结束连接。
- 管理员 WebSocket 也会受用户禁用、session 失效和管理员主动取消影响。

### 3.8 Relay 列表

功能：

- 显示当前由本节点建立的远端 relay。
- 字段为 Mountpoint 和 Subscribers。

接口：

- `GET /admin/v1/relays`

### 3.9 用户管理

列表字段：

- Username
- Role
- Enabled
- NTRIP enabled
- Web enabled
- Action

新增字段：

- Username
- Password
- Role：`user` 或 `admin`

新增用户时，后台自动生成不会在界面展示的内部 User ID。用户名规则为
3–32 位英文或数字，必须以字母开头；账户密码为 12–64 位可打印 ASCII，
允许纯数字。非纯数字密码由 zxcvbn 拒绝常见或可预测模式。

编辑用户时才显示账户状态和权限：

- enabled：账号总开关，关闭后 Web、NTRIP 和现有会话全部失效。
- NTRIP：该账号是否允许用于 NTRIP 客户端或 NTRIP 2.0 源站认证。
- Web：该账号是否允许登录统一 Web 门户。

功能：

- 新增用户时默认启用账号、NTRIP 和 Web，不需要手工勾选。
- 新增用户。
- 编辑用户。
- 修改密码；编辑时留空表示保持原密码。
- 修改角色。
- 分别控制账号、NTRIP 和 Web 权限。
- 删除用户。
- 删除前统计当前页面对应会话数量并显示影响。
- 更新和删除使用 `If-Match` revision 防止覆盖并发修改。

接口：

- `GET /admin/v1/users`
- `POST /admin/v1/users`
- `PATCH /admin/v1/users/{user_id}`
- `DELETE /admin/v1/users/{user_id}`
- `GET /admin/v1/users/{user_id}/sessions`

### 3.10 挂载点管理

列表字段：

- Mountpoint
- Owner
- Enabled
- Region
- Latitude
- Longitude
- Coverage radius
- Action

新增/编辑字段：

- Mountpoint
- Owner username
- NTRIP1 upload password
- Region
- Latitude
- Longitude
- Coverage radius
- STR fields JSON
- Source expectation JSON
- enabled
- advertise

所有者通过用户名文本输入，后台按用户名查找并绑定，界面不显示内部 User ID。
新建挂载点默认同时支持 NTRIP 1.0 和 NTRIP 2.0。所有者留空时自动绑定
`admin` 管理员；输入不存在的用户名则创建失败。

创建挂载点默认启用并公开。启用和公开广播开关只在编辑已有挂载点时显示。

前端校验：

- Mountpoint 必填，3–64 位英文或数字。
- Owner username 可留空，留空时使用 `admin`。
- Latitude 和 Longitude 必须同时提供。
- Latitude 范围 `-90..90`。
- Longitude 范围 `-180..180`。
- 新建挂载点必须设置上传密码；上传密码 8–64 位可打印 ASCII，允许纯数字，
  不能包含空格或冒号。
- Coverage radius 必须大于 0。
- 有 Coverage radius 时必须提供坐标。
- STR fields 和 Source expectation 必须是合法 JSON。

功能：

- 新增挂载点。
- 编辑挂载点。
- 修改 NTRIP1 上传密码；留空表示保持原值。
- 控制 enabled 和 advertise。
- 关联区域、坐标、覆盖半径、STR 元数据与源站期望格式。
- 删除挂载点。
- 删除前显示 Owner、是否有活动源、待关闭会话数。
- 修改和删除使用 `If-Match` revision。

接口：

- `GET /admin/v1/mountpoints`
- `POST /admin/v1/mountpoints`
- `PATCH /admin/v1/mountpoints/{mountpoint}`
- `DELETE /admin/v1/mountpoints/{mountpoint}`

### 3.11 API Token 管理

列表字段：

- Token ID
- Name
- Owner
- Scopes
- Expires
- Action

新增字段：

- Token name
- Scope
- Expiry seconds

界面提供两种 scope：

- Read only：`admin:read`
- Read + write：`admin:read`、`admin:write`、`operations:write`

功能：

- 创建 API Token。
- 创建成功后只在当前页面显示一次明文 token，提示立即复制。
- 列出 API Token。
- 撤销 API Token。
- 撤销前显示名称和 Token ID。

接口：

- `GET /admin/v1/api-tokens`
- `POST /admin/v1/api-tokens`
- `DELETE /admin/v1/api-tokens/{token_id}`

限制：

- 当前界面没有创建 `upgrade:write` 或 `cluster:admin` scope 的选项。
- 不能通过界面创建超出当前管理员权限的 token。

### 3.12 黑名单管理

字段：

- Rule ID
- CIDR
- Quota
- Description
- Enabled

功能：

- 新增 CIDR 配额规则。
- 编辑规则。
- 删除规则。
- 更新和删除使用 `If-Match` revision。
- 删除前显示规则 ID 和 CIDR。

接口：

- `GET /admin/v1/blacklist`
- `POST /admin/v1/blacklist`
- `PATCH /admin/v1/blacklist`
- `DELETE /admin/v1/blacklist/{id}`
- `GET /admin/v1/blacklist/{id}`

### 3.13 在线会话

字段：

- Session type
- User ID
- Mountpoint
- Caster ID
- Action

功能：

- 查看集群或 standalone 在线会话。
- 按 session 断开单个客户端或源站。
- 断开前显示 Session、User、Mountpoint。

接口：

- `GET /admin/v1/sessions`
- `DELETE /admin/v1/sessions/{session_id}`

### 3.14 源站冷却

字段：

- Mountpoint
- Source IP
- Reason
- Expires
- Action

功能：

- 查看未过期的源站准入冷却。
- 手动清除指定 fingerprint 的冷却。

接口：

- `GET /admin/v1/source-cooldowns`
- `DELETE /admin/v1/source-cooldowns/{fingerprint}`

### 3.15 源站事件

字段：

- Timestamp
- Mountpoint
- Event
- Reason
- Caster ID

功能：

- 展示最近 50 条源站事件。
- 用于观察 accepted、rejected、disconnected、health_alert、health_clear 等生命周期事件。

接口：

- `GET /admin/v1/source-events?limit=50`

### 3.16 NEAR 客户端

字段：

- Cluster generation
- NEAR mountpoint
- Session type
- User ID
- Mountpoint
- Current source
- Caster ID

功能：

- 查看连接到 NEAR 虚拟源的客户端。
- 显示客户端当前实际选中的源站。
- 查看并修改整个集群统一使用的 NEAR 虚拟挂载点名称。
- 默认名称为 `AUTO_NEAR`；从任意一个管理端保存后，所有节点使用同一名称。
- NEAR 名称只作为虚拟挂载点，不允许创建同名普通挂载点，也不允许源站上传。

接口：

- `GET /admin/v1/near/clients`
- `GET /admin/v1/near`
- `GET /admin/v1/near/mountpoint`
- `PUT /admin/v1/near/mountpoint`

修改请求：

```json
{"mountpoint":"AUTO_NEAR"}
```

写入接口递增共享配置 generation，并通过 etcd 通知所有节点。返回内容包含
`mountpoint`、`generation` 和 etcd `revision`。

### 3.17 维护模式

功能：

- 查看当前 maintenance 和 ready 状态。
- 进入维护模式。
- 离开维护模式。

接口：

- `GET /admin/v1/maintenance`
- `POST /admin/v1/maintenance`

### 3.18 Caster 配置

功能：

- 查看配置的 generation 和 revision。
- 以 JSON 编辑完整 Caster 配置。
- 本地递归 diff，显示新增、删除和修改字段。
- 预览时自动把 generation 提高到当前 generation + 1。
- 必须先预览，且预览后不能继续修改文本，才能 Apply。
- Apply 使用集群配置接口。
- Reload 从 etcd 重新读取当前配置。
- 查看最近 20 个配置 revision。

接口：

- `GET /admin/v1/config/status`
- `GET /admin/v1/config`
- `GET /admin/v1/config/revisions?limit=20`
- `POST /admin/v1/config/reload`
- `POST /admin/v1/config/apply`
- `PUT /admin/v1/config`

### 3.19 节点版本

功能：

- 显示本地 RCaster 版本、config schema、caster ID、TLS 证书过期时间。
- 列出其它 Caster 的版本、健康状态、维护状态和启动时间。

接口：

- `GET /admin/v1/versions`

### 3.20 Operation 查询

功能：

- 按 operation ID 查询批量任务。
- 取消 operation。
- 重试失败或部分失败 operation。
- 显示后端返回的完整 operation JSON。

接口：

- `GET /admin/v1/operations/{operation_id}`
- `POST /admin/v1/operations/{operation_id}/cancel`
- `POST /admin/v1/operations/{operation_id}/retry`

### 3.21 批量操作

支持动作：

- Disable users
- Delete users
- Disable mountpoints
- Change mountpoint owner
- Drop sessions

功能：

- 输入一行一个目标，或使用逗号分隔。
- 用户、挂载点和会话动作先 Preview。
- 前端保存 `preview_digest`。
- Start 必须带同一个 digest，避免预览后目标集合变化。
- Owner 迁移使用 `mountpoint=owner_user_id`。
- Start 成功后自动填充 Operation ID。

接口：

- `POST /admin/v1/operations/preview`
- `POST /admin/v1/operations`

### 3.22 签名滚动升级

功能：

- 输入完整签名升级请求 JSON。
- Preview 升级计划。
- Start 升级 operation。
- 查询升级 operation。
- Approve 双人审批。
- Cancel 取消。
- Rollback 回滚。
- Cancel 和 Rollback 前弹出确认框。
- Rollback 需要先 Preview，并携带 preview digest。

接口：

- `POST /admin/v1/upgrades/preview`
- `POST /admin/v1/upgrades`
- `GET /admin/v1/upgrades/{operation_id}`
- `POST /admin/v1/upgrades/{operation_id}/approve`
- `POST /admin/v1/upgrades/{operation_id}/cancel`
- `POST /admin/v1/upgrades/{operation_id}/rollback`

### 3.23 审计

功能：

- 展示最近 50 条审计事件。
- 字段为 Timestamp、Actor、Action、Target、Result。
- 管理端所有主要写操作会记录审计事件。

接口：

- `GET /admin/v1/audit?limit=50`

### 3.24 其它管理端行为

- 危险操作统一使用自定义确认 dialog。
- 按钮动作用 `data-action-key` 防止并发提交。
- 删除和更新尽量使用 `If-Match` revision。
- 错误响应带请求 ID。
- 只读 service token 可访问读取功能。
- 管理页面每 10 秒刷新。
- 窄屏下表格允许横向滚动。

### 3.25 PKI 节点入群审批

管理页顶部新增 `PKI enrollment` 区块。

显示字段：

- 申请状态：`pending`、`approved`、`issued`、`active`、`rejected`、`expired`。
- Caster ID。
- 节点角色：`core` 或 `edge`。
- CSR 公钥 fingerprint。
- 申请的 hostname/IP。
- 申请时间。

操作：

- 对 pending 申请执行 Approve。
- 对 pending 申请执行 Reject，并提交拒绝原因。
- 对 issued/active 节点执行 Revoke。
- 危险操作显示 Caster、fingerprint、endpoint、serial 等影响信息。
- 每 10 秒刷新申请列表。
- 只读 service token 只能查看，不能审批或吊销。

接口：

- `GET /admin/v1/pki/join-requests`
- `POST /admin/v1/pki/join-requests/{request_id}/approve`
- `POST /admin/v1/pki/join-requests/{request_id}/reject`

### 3.26 节点吊销与 CRL

功能：

- 对已有 serial 的节点提交吊销。
- 吊销动作要求管理员会话，不接受只读 service token。
- 页面提示“下一次 CRL reload 后拒绝该节点”。
- Admin 可以读取当前签名 CRL。

接口：

- `POST /admin/v1/pki/nodes/{caster_id}/revoke`
- `GET /admin/v1/pki/crl`

边界：

- 吊销会写入 etcd 吊销记录并触发 Issuer 发布 CRL。
- 当前不会保证立即关闭所有已存在的 Relay 或数据面会话；新连接和重连按 CRL 校验。

### 3.27 NTRIP TLS 证书导入

管理页新增 `NTRIP TLS certificate import` 区块。

输入：

- 证书链 PEM。
- 私钥 PEM。
- 预期 DNS 名称或 IP，逗号分隔。

行为：

- 只在 Admin HTTPS 页面允许上传私钥；Admin HTTP 返回 `HTTPS_REQUIRED`。
- 后端校验证书与私钥匹配、SAN 覆盖预期名称、证书链受公网信任且未过期。
- 自签、内部 CA、错误 SAN、错误私钥和过期证书全部拒绝。
- 成功后原子写入公网证书和私钥路径；接口只返回 fingerprint、SAN、有效期和文件路径，不返回私钥。
- 页面不会显示或缓存上传的私钥。

接口：

- `POST /admin/v1/pki/ntrip-tls/import`

### 3.28 Issuing CA 轮换

管理页新增 `Issuing CA rotation` 区块。

显示：

- 当前 generation。
- previous generation。
- phase。
- 最近更新时间和操作人。
- 后端返回的完整 rotation JSON。

操作按钮：

- Prepare。
- Offline cert imported。
- Keys distributed。
- Publish trust。
- Activate。
- Drain。
- Finalize。
- Abort。

安全限制：

- 只有管理员会话或具备 `cluster:pki_rotate` 的 API Token 可以推进轮换。
- 每个阶段前显示确认对话框，提示前置操作必须已完成。
- 网页不能读取、上传或导出 CA 私钥。
- 离线 Root 签名必须在独立安全环境完成；网页只接收新 Issuing CA 公开证书和轮换状态。
- 状态机按顺序推进；进入 Issuing/Draining 后应完成收尾，不能把 Abort 当作通用回滚。

接口：

- `GET /admin/v1/pki/rotation`
- `POST /admin/v1/pki/issuing-ca/rotate/prepare`
- `POST /admin/v1/pki/issuing-ca/rotate/import`
- `POST /admin/v1/pki/issuing-ca/rotate/distributed`
- `POST /admin/v1/pki/issuing-ca/rotate/publish`
- `POST /admin/v1/pki/issuing-ca/rotate/activate`
- `POST /admin/v1/pki/issuing-ca/rotate/drain`
- `POST /admin/v1/pki/issuing-ca/rotate/finalize`
- `POST /admin/v1/pki/issuing-ca/rotate/abort`

## 4. 公网站点门户

### 4.1 页面定位

公网页面标题为 `RCaster public stations`，用于匿名查看公开站点目录和地图，也允许普通用户登录后开启实时监控。

### 4.2 匿名公开目录

功能：

- 匿名加载公开、enabled 且 advertise 的 mountpoint。
- 每页 500 条，自动按 cursor 拉完所有分页。
- 显示 Mountpoint、Format、Region。
- 每行提供 Monitor 按钮。
- 匿名用户可浏览目录和地图，但不能打开监控。

接口：

- `GET /api/v1/mountpoints?limit=500&cursor=...`
- `GET /api/v1/public/str`

### 4.3 公网用户登录

功能：

- 普通用户登录。
- 登录成功获得 CSRF token。
- 页面显示 `Signed in as ...`。
- Web 禁用、账号禁用或 auth version 变化后会自动退出登录状态。
- 退出登录。
- 页面聚焦或重新变为 visible 时刷新 session。
- 每 30 秒检查 session。
- HTTP 使用 `rcaster_web_session` Cookie，HTTPS 使用 `rcaster_web_session_tls`。
- Cookie 在 HTTP 下不设置 `Secure`，在 HTTPS 下设置 `Secure`。

接口：

- `POST /api/v1/auth/login`
- `POST /api/v1/auth/logout`
- `GET /api/v1/auth/session`
- `GET /api/v1/auth/csrf`

### 4.4 Monitor Ticket

功能：

- 用户点击 Monitor 后先申请一次性 ticket。
- ticket 绑定用户、mountpoint、client IP 和 source generation。
- ticket 有效期 60 秒。
- ticket 通过 HttpOnly、SameSite=Strict Cookie 传给 WebSocket；`Secure` 按 HTTP/HTTPS 动态设置。
- ticket 只能使用一次。

接口：

- `POST /api/v1/monitors/{mountpoint}/ticket`

限制：

- 每个用户 60 秒内最多启动 30 次 monitor。
- 同一用户最多 2 个公网 monitor。
- 同一 IP 最多 4 个公网 monitor。
- 同一 mountpoint 最多 200 个公网 monitor。
- 全局最多 2000 个公网 monitor。

### 4.5 公网实时监控

功能：

- 建立公网 WebSocket。
- 显示后端原始 monitor 消息。
- 每秒接收 `monitor_snapshot`。
- 收到快照后刷新卫星列表、天空图和码率图。
- `SOURCE_CHANGED` 时关闭并提示重新连接。
- 断线后显示 Retry monitor。
- 每 5 秒刷新一次历史码率图。

接口：

- `WS /api/v1/monitors/{mountpoint}/ws`
- `GET /api/v1/public/streams/{mountpoint}/history?limit=300`

消息类型：

- `monitor_ready`
- `monitor_snapshot`
- `monitor_closed`

关闭原因：

- `AUTH_CHANGED`
- `SOURCE_CHANGED`

### 4.6 卫星天空图

功能：

- 使用 SVG 绘制卫星天空图。
- 使用方位角确定圆周方向。
- 使用仰角确定距圆心半径。
- 卫星信号颜色：
  - SNR/CN0 ≥ 35：绿色
  - 20–35：橙色
  - < 20 或缺失：红色
- 显示卫星 ID 和对应信号值。
- 显示 satellite IDs、signal IDs 和 RTCM CN0。

数据来源：

- Monitor WebSocket 中 `monitor_snapshot.snapshot.profile`

### 4.7 公网地图

功能：

- 加载 GeoJSON 站点数据。
- 支持 XYZ 栅格瓦片底图。
- 自动按当前视口计算 bbox。
- 拖动平移。
- 鼠标滚轮缩放。
- 双指 pinch 缩放。
- 地图点和聚合簇支持鼠标点击与键盘 Enter/Space。
- 点击单站进入 Monitor。
- 点击聚合簇时放大并继续加载。
- 低缩放级别按屏幕网格聚合站点。
- 地图标签、卫星点和瓦片均有可访问性处理。
- 地图右下角显示瓦片 attribution。
- 地图工具栏右上角可切换 OpenStreetMap 与高德普通矢量地图。
- OpenStreetMap 使用 WGS-84 坐标；高德使用 GCJ-02，并自动转换 STR 站点的
  WGS-84 经纬度。
- 首次加载保持全球概览缩放级别，不会因为首批站点位置自动放大；用户通过
  滚轮、双指缩放或拖动自行浏览。
- 用户选择会保存到 `localStorage`，刷新页面后继续使用同一地图源。

接口：

- `GET /api/v1/public/map/config`
- `GET /api/v1/public/map/stations?bbox=minLon,minLat,maxLon,maxLat`

坐标系统：

- 后端公开数据为 WGS-84。
- 底图可配置为 `wgs84` 或 `gcj02`。
- `gcj02` 模式下前端执行 WGS-84 → GCJ-02 显示转换。
- 查询 bbox 时执行 GCJ-02 → WGS-84 反向转换，保证后端仍按 WGS-84 查询。
- 中国范围外不做 GCJ-02 偏移。
- `/api/v1/public/map/config` 的 `map_options` 同时返回可用底图；配置中的
  `public_map_tiles` 仍作为默认底图，并在与内置底图不同时作为
  `custom` 选项保留。

### 4.8 公网刷新行为

- 目录和地图每 5 秒自动刷新。
- 地图移动后 180 ms 防抖刷新。
- 地图请求使用递增序号，旧请求结果不会覆盖新视口。
- 数据过期时显示最近成功更新时间。
- 加载失败自动指数退避，最大 60 秒。
- 窗口 resize 后重绘地图。
- 页面恢复可见或获得焦点时检查 session。

## 5. WebSocket 协议

### 5.1 管理端

连接：

```text
/admin/v1/ws?mountpoint={mountpoint}
```

`monitor_ready`：

```json
{
  "type": "monitor_ready",
  "schema_version": 1,
  "mountpoint": "C63",
  "actor": "admin"
}
```

`monitor_snapshot`：

```json
{
  "type": "monitor_snapshot",
  "schema_version": 1,
  "mountpoint": "C63",
  "timestamp": "Unix 秒",
  "snapshot": {}
}
```

`monitor_closed`：

```json
{
  "type": "monitor_closed",
  "mountpoint": "C63",
  "reason": "AUTH_CHANGED | ADMIN_CANCELED | SOURCE_CHANGED"
}
```

### 5.2 公网

连接：

```text
/api/v1/monitors/{mountpoint}/ws
```

WebSocket Cookie：

```text
rcaster_monitor_ticket=<one-time-ticket>
```

消息结构与管理员类似，但公网快照包含公开 profile、卫星、信号、健康数据和 stream 指标。ticket 在完成 WebSocket 握手后失效。

## 6. 前端接口总表

### 6.1 管理端身份与页面

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/admin`、`/admin/` | 管理页面 |
| GET | `/admin/app.js` | 管理 JavaScript |
| POST | `/admin/v1/auth/login` | 管理员登录 |
| POST | `/admin/v1/auth/logout` | 管理员退出 |
| GET | `/admin/v1/auth/session` | 获取当前管理员身份 |
| GET | `/admin/v1/auth/csrf` | 获取 CSRF token |

### 6.2 管理端读取

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/admin/v1/cluster/status` | 集群概览 |
| GET | `/admin/v1/sources` | 源站分页、筛选 |
| GET | `/admin/v1/sources/{mountpoint}` | 单个源站 |
| GET | `/admin/v1/sources/{mountpoint}/health` | 源站健康 |
| GET | `/admin/v1/streams/{mountpoint}/summary` | 流摘要 |
| GET | `/admin/v1/streams/{mountpoint}/history` | 流历史 |
| GET | `/admin/v1/relays` | Relay 列表 |
| GET | `/admin/v1/near` | NEAR 配置 |
| GET | `/admin/v1/near/mountpoint` | 集群级 NEAR 名称 |
| GET | `/admin/v1/near/clients` | NEAR 客户端 |
| GET | `/admin/v1/users` | 用户列表 |
| GET | `/admin/v1/users/{id}` | 单用户 |
| GET | `/admin/v1/users/{id}/sessions` | 用户会话 |
| GET | `/admin/v1/mountpoints` | 挂载点列表 |
| GET | `/admin/v1/mountpoints/{name}` | 单挂载点 |
| GET | `/admin/v1/blacklist` | 黑名单 |
| GET | `/admin/v1/blacklist/{id}` | 单条黑名单 |
| GET | `/admin/v1/sessions` | 在线会话 |
| GET | `/admin/v1/source-cooldowns` | 源站冷却 |
| GET | `/admin/v1/source-events` | 源站事件 |
| GET | `/admin/v1/maintenance` | 维护状态 |
| GET | `/admin/v1/config/status` | 配置状态 |
| GET | `/admin/v1/config` | 完整配置 |
| GET | `/admin/v1/config/revisions` | 配置历史 |
| GET | `/admin/v1/versions` | 节点版本 |
| GET | `/admin/v1/operations/{id}` | Operation 详情 |
| GET | `/admin/v1/upgrades/{id}` | Upgrade 详情 |
| GET | `/admin/v1/audit` | 审计事件 |
| GET | `/admin/v1/api-tokens` | API Token 列表 |
| GET | `/admin/v1/pki/join-requests` | PKI 入群申请列表 |
| GET | `/admin/v1/pki/crl` | 当前签名 CRL |
| GET | `/admin/v1/pki/rotation` | Issuing CA 轮换状态 |

### 6.3 管理端写入

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/admin/v1/users` | 创建用户 |
| PATCH | `/admin/v1/users/{id}` | 更新用户 |
| DELETE | `/admin/v1/users/{id}` | 删除用户 |
| POST | `/admin/v1/mountpoints` | 创建挂载点 |
| PATCH | `/admin/v1/mountpoints/{name}` | 更新挂载点 |
| DELETE | `/admin/v1/mountpoints/{name}` | 删除挂载点 |
| POST/PATCH | `/admin/v1/blacklist` | 创建/更新黑名单 |
| DELETE | `/admin/v1/blacklist/{id}` | 删除黑名单 |
| POST | `/admin/v1/api-tokens` | 创建 API Token |
| DELETE | `/admin/v1/api-tokens/{id}` | 撤销 API Token |
| POST | `/admin/v1/maintenance` | 切换维护状态 |
| PUT | `/admin/v1/near/mountpoint` | 修改全集群统一 NEAR 名称 |
| POST | `/admin/v1/config/reload` | 重载配置 |
| POST | `/admin/v1/config/apply` | 应用配置 |
| PUT | `/admin/v1/config` | 兼容配置写入接口 |
| DELETE | `/admin/v1/sources/{mountpoint}` | 断开源站 |
| DELETE | `/admin/v1/sessions/{id}` | 断开会话 |
| DELETE | `/admin/v1/source-cooldowns/{fingerprint}` | 清除冷却 |
| POST | `/admin/v1/operations/preview` | 批量操作预览 |
| POST | `/admin/v1/operations` | 启动批量操作 |
| POST | `/admin/v1/operations/{id}/cancel` | 取消 Operation |
| POST | `/admin/v1/operations/{id}/retry` | 重试 Operation |
| POST | `/admin/v1/upgrades/preview` | 升级预览 |
| POST | `/admin/v1/upgrades` | 启动升级 |
| POST | `/admin/v1/upgrades/{id}/approve` | 审批升级 |
| POST | `/admin/v1/upgrades/{id}/cancel` | 取消升级 |
| POST | `/admin/v1/upgrades/{id}/rollback` | 回滚升级 |
| POST | `/admin/v1/streams/{mountpoint}/monitor` | 打开管理端 monitor ticket/连接入口 |
| DELETE | `/admin/v1/streams/{mountpoint}/monitor` | 取消该 mountpoint 的 monitor |
| POST | `/admin/v1/pki/join-requests/{id}/approve` | 批准节点入群 |
| POST | `/admin/v1/pki/join-requests/{id}/reject` | 拒绝节点入群 |
| POST | `/admin/v1/pki/nodes/{caster_id}/revoke` | 吊销节点证书 |
| POST | `/admin/v1/pki/ntrip-tls/import` | 校验并导入 NTRIP TLS 证书和私钥，仅 HTTPS |
| POST | `/admin/v1/pki/issuing-ca/rotate/prepare` | 准备 Issuing CA 轮换 |
| POST | `/admin/v1/pki/issuing-ca/rotate/import` | 标记离线签名公开证书已导入 |
| POST | `/admin/v1/pki/issuing-ca/rotate/distributed` | 标记 Issuing CA 私钥已分发 |
| POST | `/admin/v1/pki/issuing-ca/rotate/publish` | 标记新旧 trust bundle 已发布 |
| POST | `/admin/v1/pki/issuing-ca/rotate/activate` | 激活新 Issuing CA generation |
| POST | `/admin/v1/pki/issuing-ca/rotate/drain` | 进入旧 CA 重叠排空阶段 |
| POST | `/admin/v1/pki/issuing-ca/rotate/finalize` | 完成轮换 |
| POST | `/admin/v1/pki/issuing-ca/rotate/abort` | 在允许阶段中止轮换 |

### 6.4 公网

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/`、`/public/` | 公网页面 |
| GET | `/app.js` | 公网 JavaScript |
| POST | `/api/v1/auth/login` | 公网用户登录 |
| POST | `/api/v1/auth/logout` | 公网用户退出 |
| GET | `/api/v1/auth/session` | 当前公网 session |
| GET | `/api/v1/auth/csrf` | CSRF token |
| GET | `/api/v1/mountpoints` | 匿名公开站点分页 |
| GET | `/api/v1/public/str` | 完整公开 STR JSON |
| GET | `/api/v1/public/map/config` | 地图配置 |
| GET | `/api/v1/public/map/stations` | 地图 GeoJSON，支持 bbox |
| GET | `/api/v1/public/streams/{mountpoint}/history` | 公网历史码率 |
| POST | `/api/v1/monitors/{mountpoint}/ticket` | 申请一次性 monitor ticket |
| GET | `/api/v1/monitors/{mountpoint}/ws` | 公网 WebSocket |

## 7. 安全与限制

### 7.1 管理端

- 管理端支持独立 HTTP 和 HTTPS 监听器。
- 管理员登录不要求浏览器客户端证书；HTTPS 只验证服务器证书。
- 管理员登录要求 admin 账号。
- 管理会话使用 HttpOnly Cookie；只有 HTTPS 下增加 `Secure`。
- HTTP 和 HTTPS 使用不同 session Cookie 名称，避免 scheme 混用。
- HSTS 只在 HTTPS 响应中发送。
- 管理会话写请求要求 CSRF token。
- API Token 使用 Bearer 认证和 scope 校验。
- service token 为只读。
- 管理端 WebSocket 校验 Origin。
- 管理端 WebSocket Origin 校验使用当前请求 scheme；HTTP/WS 和 HTTPS/WSS 均可正常工作。
- 管理端 WebSocket 有全局和 actor 级数量限制。
- 删除、配置、批量操作、升级等操作有确认或 Preview 步骤。
- 写请求尽量使用 revision / `If-Match`。
- 错误响应包含 `request_id`。
- 禁止存储 UI 错误页缓存。
- NTRIP TLS 私钥上传只允许 Admin HTTPS，接口不会返回私钥。
- PKI 审批、吊销和 CA 轮换要求管理员身份；CA 私钥不可从网页读取或导出。

### 7.2 公网

- 匿名访问只能读取公开目录、STR 和地图。
- 监控必须登录。
- 监控 ticket 绑定 IP、mountpoint、用户和 source generation。
- ticket 60 秒过期且只能消费一次。
- WebSocket ticket Cookie 使用 HttpOnly、SameSite=Strict；HTTPS 下增加 `Secure`。
- WebSocket Origin 按当前 HTTP/HTTPS scheme 校验。
- 公网 monitor 有全局、用户、IP 和 mountpoint 四级限制。
- 公网页面不展示密码、Token、源 IP、设备序列号或内部 relay endpoint。

### 7.3 响应安全头

页面响应包含：

- `Cache-Control: no-store`
- `Content-Security-Policy`
- `X-Content-Type-Options: nosniff`
- `Strict-Transport-Security`（仅 HTTPS）
- `Referrer-Policy: no-referrer`

公网 CSP 额外限制：

- 图片只允许 same-origin、`data:` 和配置的瓦片 origin。
- WebSocket 允许 `ws:` 和 `wss:`。

### 7.4 输入和渲染

- 表格内容主要使用 `textContent`，不使用动态 `innerHTML`。
- 用户输入先做前端校验，后端仍会再次校验。
- SVG 节点通过 `createElementNS` 创建。
- URL 路径参数使用 `encodeURIComponent`。
- JSON 字段在提交前解析和验证。

## 8. 当前限制与维护注意

1. 管理端是一份原生 HTML，使用手写 hash 路由和页面级懒加载；没有组件框架、外部路由框架或构建产物。
2. 大部分 CSS 内嵌在 Rust HTML 常量中。
3. JavaScript 文件采用高度紧凑的单行函数写法，修改时建议先格式化和补回归测试。
4. 管理端和公网端已支持简体中文与英文；后端返回的部分技术错误文本保持原文。
5. 管理端 API Token UI 只提供 `admin:read` 与普通写权限组合，没有 `upgrade:write`、`cluster:admin` 或自定义 scope 编辑器。
6. 公网监控依赖后端 RTCM 解析 profile；无 profile 时只显示 `Profile unavailable`。
7. 公网地图和实时监控受服务端 map tile 配置、公示字段、账号权限和 monitor 限流共同控制。
8. 当前没有 AI/LLM 功能、AI 配置项、模型状态页或推理接口。

## 9. 前端直接文件清单

### 9.1 运行时页面和脚本

| 文件 | 约行数 | 类型 | 说明 |
|---|---:|---|---|
| `crates/rcaster-service/src/admin.rs` | 5087 | Rust + HTML/CSS | 管理端 HTML 模板、样式、HTTP/HTTPS 服务、API 路由、PKI 管理路由、WebSocket、鉴权和安全响应头 |
| `crates/rcaster-service/src/admin_app.js` | 110 | JavaScript | 管理端全部 UI 状态、PKI 审批/吊销/NTRIP TLS/CA 轮换、数据加载、表单、操作、WebSocket 和自动刷新 |
| `crates/rcaster-service/src/public.rs` | 1536 | Rust + HTML/CSS | 公网 HTML 模板、样式、HTTP/HTTPS 服务、公开 API、ticket 和公网 WebSocket |
| `crates/rcaster-service/src/public_app.js` | 38 | JavaScript | 公网目录、登录、监控、卫星图、历史图、地图、GCJ-02 转换和刷新 |

当前没有独立的 `.html`、`.css`、图片或字体前端资源文件。页面 HTML/CSS 在 Rust 文件中，两个 JavaScript 文件通过 `include_str!` 嵌入。

### 9.2 直接支撑前端的后端文件

| 文件 | 作用 |
|---|---|
| `crates/rcaster-service/src/admin_auth.rs` | 管理员 session、API Token、CSRF、登录限流、scope |
| `crates/rcaster-service/src/public_auth.rs` | 公网普通用户 session、monitor ticket、SHA-256 secret 校验 |
| `crates/rcaster-service/src/web_security.rs` | 按 HTTP/HTTPS scheme 校验 WebSocket Origin |
| `crates/rcaster-service/src/connections.rs` | 用户禁用、会话断开、源站断开和 WebSocket 健康状态 |
| `crates/rcaster-service/src/tls_reload.rs` | 管理端和公网端 TLS/证书热加载 |
| `crates/rcaster-service/src/pki.rs` | Root/Issuing/节点证书、CSR、续期、CRL 和证书验证 |
| `crates/rcaster-service/src/pki_bootstrap.rs` | 初始 core bootstrap token |
| `crates/rcaster-service/src/pki_enrollment.rs` | edge 申请状态机和 activation secret |
| `crates/rcaster-service/src/pki_http.rs` | Enrollment 与 Bootstrap HTTPS API |
| `crates/rcaster-service/src/pki_issuer.rs` | Active Issuer lease 选举 |
| `crates/rcaster-service/src/pki_material.rs` | 完整证书版本和 `CURRENT` 原子切换 |
| `crates/rcaster-service/src/pki_renewal.rs` | 节点证书 mTLS 续期服务 |
| `crates/rcaster-service/src/pki_revocation.rs` | 吊销记录、签名 CRL 和同步 |
| `crates/rcaster-service/src/pki_rotation.rs` | Issuing CA 轮换状态机 |
| `crates/rcaster-service/src/ntrip_tls.rs` | NTRIP 公网证书链、SAN 和私钥匹配校验 |
| `crates/rcaster-app/src/pki_cli.rs` | `rcaster pki` 命令 |
| `crates/rcaster-app/src/main.rs` | 管理、公网、health、Enrollment、Renewal listener 的启动和依赖注入 |

### 9.3 前端测试和验收文件

| 文件 | 作用 |
|---|---|
| `crates/rcaster-service/tests/admin_api.rs` | 管理页面、管理 API、CRUD、Operation、Upgrade、WebSocket 和浏览器流程后端验收 |
| `crates/rcaster-service/tests/public_api.rs` | 公网目录、登录、ticket、monitor、地图和管理页面隐私验收 |
| `crates/rcaster-app/tests/pki_config.rs` | 顶层 PKI 配置和安全校验 |
| `crates/rcaster-app/tests/pki_cli.rs` | PKI CLI、Root 验证、离线 CA、轮换和 NTRIP 导入 |
| `crates/rcaster-service/tests/pki_core.rs` | 节点身份、证书续期和 CRL |
| `crates/rcaster-service/tests/pki_bootstrap.rs` | Bootstrap token 哈希、一次性使用和身份绑定 |
| `crates/rcaster-service/tests/pki_material.rs` | 证书材料原子切换和回滚 |
| `crates/rcaster-service/tests/pki_enrollment.rs` | 入群审批、激活、过期和 etcd CAS |
| `crates/rcaster-service/tests/pki_issuer.rs` | Active Issuer 唯一性和故障切换 |
| `crates/rcaster-service/tests/pki_revocation.rs` | 吊销和签名 CRL |
| `crates/rcaster-service/tests/pki_rotation.rs` | Issuing CA 轮换状态机 |
| `crates/rcaster-service/tests/ntrip_tls_validation.rs` | NTRIP 公网证书和自签拒绝 |
| `crates/rcaster-app/tests/serve_binary.rs` | 真实二进制启动、TLS 页面和 standalone admin 流程 |
| `tools/web-e2e/run_browser_e2e.py` | Chromium/Firefox 浏览器端到端流程 |
| `tools/web-e2e/run_portal_features_e2e.py` | 中英文切换、OSM/高德切换和 CRTK STR 双地图渲染验收 |
| `tools/web-e2e/README.md` | 浏览器 E2E 运行说明 |
| `tools/web-e2e/MAP_REPORT.md` | 地图舍入、投影和可视区域测试记录 |

### 9.4 相关运行文档

| 文件 | 作用 |
|---|---|
| `docs/runbooks/public-map-tiles.md` | 公网地图瓦片配置说明 |
| `docs/runbooks/rcaster.md` | 部署、health、relay soak 等运维说明 |
| `docs/superpowers/specs/2026-11-27-rcaster-unified-pki-enrollment-design.md` | V3 统一 PKI、自动入群和 CA 轮换设计 |
| `docs/rcaster-v3-pki-acceptance-checklist.md` | V3 测试、部署和上线门禁 |

## 10. JavaScript 功能索引

### 10.1 管理端函数

身份和基础设施：

`api`、`login`、`logout`、`load`、`expireAdminSession`、`scheduleRefreshRetry`、`setFreshness`、`guarded`、`beginRequestScope`、`endRequestScope`、`captureFocusKey`、`restoreFocusKey`、`confirmAction`、`finishConfirm`、`row`。

源站：

`loadSources`、`sourceRow`、`showSourceHealth`、`showSourceHistory`、`drawHistory`、`monitorSource`、`retrySourceMonitor`、`disconnectSource`。

运行状态：

`loadOperationalViews`、`configRevisionRow`、`versionRow`、`sessionRow`、`cooldownRow`、`disconnectSession`、`clearCooldown`、`setMaintenance`。

用户和挂载点：

`userRow`、`clearValidation`、`invalidFields`、`validateUserForm`、`editUser`、`resetUser`、`saveUser`、`deleteUser`、`mountRow`、`optionalNumber`、`optionalJson`、`validateMountForm`、`editMount`、`resetMount`、`saveMount`、`deleteMount`。

黑名单和 API Token：

`blacklistRow`、`editBlacklist`、`addBlacklist`、`deleteBlacklist`、`apiTokenRow`、`createApiToken`、`deleteApiToken`。

配置、批量操作和升级：

`configDiff`、`parseConfigEditor`、`previewConfig`、`reloadConfig`、`saveConfig`、`batchAction`、`batchTargets`、`previewBatchDisable`、`startBatchDisable`、`loadOperation`、`controlOperation`、`parseUpgradeEditor`、`previewUpgrade`、`startUpgrade`、`loadUpgrade`、`controlUpgrade`。

PKI 与证书：

`pkiRequestRow`、`loadPkiRequests`、`decidePkiRequest`、`revokePkiNode`、`importNtripTls`、`loadRotation`、`beginRotation`、`advanceRotation`。

### 10.2 公网端函数

身份与通用：

`api`、`login`、`logout`、`refreshPublicSession`、`expirePublicSession`、`scheduleLoadRetry`、`setFreshness`、`renderFreshness`、`setLocale`、`setMapProvider`、`row`、`load`。

地图和坐标：

`clamp`、`longitudeX`、`latitudeY`、`outsideChina`、`transformLatitude`、`transformLongitude`、`wgs84ToGcj02`、`gcj02ToWgs84`、`displayPosition`、`featurePosition`、`mapZoomBounds`、`fitMap`、`renderMap`、`drawMap`、`drawMapClusters`、`zoomMapAt`、`initializeMapControls`、`mapBbox`、`refreshMap`、`scheduleMapRefresh`。

监控和可视化：

`monitor`、`retryMonitor`、`drawChart`、`renderSatellites`。

## 11. 验收测试映射

| 功能 | 对应测试或文件 |
|---|---|
| 管理登录、CRUD、Operation、Upgrade | `crates/rcaster-service/tests/admin_api.rs` |
| PKI 配置、CLI、入群、续期和轮换 | `crates/rcaster-app/tests/pki_*.rs`、`crates/rcaster-service/tests/pki_*.rs` |
| NTRIP TLS 公网证书校验 | `crates/rcaster-service/tests/ntrip_tls_validation.rs` |
| 公网登录、ticket、WebSocket、地图、隐私 | `crates/rcaster-service/tests/public_api.rs` |
| 独立二进制提供管理/公网 TLS | `crates/rcaster-app/tests/serve_binary.rs` |
| 浏览器端完整流程 | `tools/web-e2e/run_browser_e2e.py` |
| 地图投影和密集站点 | `tools/web-e2e/MAP_REPORT.md` |
| 中英文、OSM/高德切换、CRTK STR 双地图 | `tools/web-e2e/run_portal_features_e2e.py` |
| WebSocket Origin 安全 | `crates/rcaster-service/src/web_security.rs` 单元测试 |
| 管理 WebSocket 数量限制和取消 | `crates/rcaster-service/src/admin.rs` 单元测试 |
| 公网 monitor 数量限制 | `crates/rcaster-service/src/public.rs` 单元测试 |

## 12. 结论

RCaster 当前前端由两个原生 Web 界面组成：一个面向管理的综合运维控制台，一个面向公网用户的站点、地图和实时监控门户。功能重点集中在源站运维、账号与挂载点管理、集群配置、批量操作、签名滚动升级、V3 节点审批与证书运维、实时健康监控、卫星可视化和地图交互。

管理端现在同时支持 HTTP 和 HTTPS，管理员只使用用户名密码登录，不再需要浏览器客户端证书。V3 新增的 PKI 入群审批、节点吊销、NTRIP TLS 证书导入和 Issuing CA 轮换都在管理页中有对应控件；公网页面仍不需要证书。

代码中没有独立的 AI/LLM 功能；前端资源也相对集中，主要是四个运行时文件和少量后端安全/认证/PKI 支撑模块。
