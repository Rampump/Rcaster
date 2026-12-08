# RCaster 全量代码审计报告

- 日期：2026-11-28
- 范围：`crates/rcaster-app`、`crates/rcaster-core`、`crates/rcaster-service`、`crates/rcaster-rtklib`（含未提交的 PKI 新代码）
- 方法：逐文件读函数体 + 调用链交叉核验；重点覆盖认证/会话、NTRIP 数据面、集群与 gRPC、HTTP 管理端与公开端、PKI 全流程、持久化与恢复
- 结论：**未发现可直接拿管理员权限的认证绕过或前端 XSS**；发现 **2 个 P0、15 个 P1**，以及 50+ 个 P2。主要风险集中在「外部字节流的边界处理」「故障路径的降级语义」「集群租约失效后的收敛」三类。

---

## 0. 汇总

| 级别 | 数量 | 性质 |
|---|---|---|
| P0 | 2 | 未认证可打崩请求路径 / 集群双源脑裂 |
| P1 | 15 | 功能性故障、可用性事故、安全控制失效、吊销失效 |
| P2 | 52 | 行为漂移、资源泄漏、指标失真、错误码错配 |

一句话总结：**功能实现完整度很高，但"出错时怎么办"这一层普遍缺失**——accept 出错就退出监听、租约出错就换租约不管旧数据、etcd 出错就把参数错误报成 503、审计写盘失败就当没发生。

---

## 1. P0

### P0-1 公开端未认证切片下溢 panic（一条 curl 即可触发）

`crates/rcaster-service/src/public.rs:646`、`:712`

```rust
let mountpoint = &path["/api/v1/monitors/".len()..path.len() - "/ticket".len()];
```

前缀 17 字节，`POST /api/v1/monitors/ticket` 全长 23，`23 - 7 = 16 < 17` → `&path[17..16]` 直接 panic（slice index starts at 17 but ends at 16）。该切片在 `identity` 校验之前执行，属**完全未认证**入口；`/api/v1/monitors/ws` 同理。项目未设 `panic = "abort"`，故当前表现为任务崩溃 + 连接重置 + 可无限重复刷（日志放大）；一旦未来开启 `panic=abort` 即进程退出。

**修复**：统一改为
```rust
let Some(mp) = path.strip_prefix("/api/v1/monitors/")
    .and_then(|p| p.strip_suffix("/ticket")) else { return 404 };
if mp.is_empty() { return 404; }
```
并顺手修掉 `admin.rs` 的 7 处同类写法（见 P2-1）。

### P0-2 租约续期失败后不迁移旧 lease 上的 session/source → 双源脑裂

`crates/rcaster-service/src/cluster_runtime.rs:2137-2188`

`keep_lease_alive` 在 keepalive 失败时：`lease_expires_unix_ms = now` → `healthy=false` → **立刻 grant 新 lease** → `healthy=true`。但旧 lease 上的全部 `/runtime/sessions/*`、`/runtime/sources/*` 键仍绑定旧 lease（`source_claim.rs:407-413`、`admission.rs:467`），不迁移、不清算。

旧 lease TTL 到期后：本节点在线会话与源路由被 etcd 删除，**但本节点仍在本地推流**；其他 caster 视该 mountpoint 为空闲并可重新 claim → 同一 mountpoint 两个源同时推送，Relay 继续转发旧流。

**触发条件**：任意一次 keepalive 超过 `lease_ttl_s / 6`（默认配置下就是 1～2 秒）的抖动。

**修复**：续期失败先在 TTL 窗口内对**同一个 lease** 重试；确认丢失后，先关闭本节点全部会话/源（`connections.cancel_all()` + `hub.close_all_sources()`），再以新 lease 原子重写 claim；claim 增加 `owner_epoch`/fencing token，旧 epoch 不得继续服务。

---

## 2. P1

### P1-1 accept 出错连坐：整个监听退出 + 全部在途会话被 abort

`crates/rcaster-service/src/ntrip_server.rs:248`、`:322`

```rust
accepted = listener.accept() => {
    let (mut stream, peer) = accepted?;
```

`ECONNABORTED` / `EMFILE` / 对端建连即 RST 都是常态错误，`?` 会让 `serve_ntrip` 返回 → 局部 `JoinSet connections` 被 drop → **Tokio abort 全部在途连接任务**。而 `main.rs:1295` 的 `clear_task.await??` 只在停机时观测，运行期监听静默死亡且 `health_state` 仍 ready，LB 会持续把流量打过来。

**同一模式**还出现在：`pki_http.rs:76`、`:112`、`pki_renewal.rs:36`、`relay_grpc.rs:352`、`:415`、`coordinator_mtls_server.rs:127`。

**修复**：`Err(e) if is_transient(e) => { warn!(); sleep(50ms); continue; }`，连续 N 次失败才 `health.set_ready(false)` 并退出；监听任务通过 channel 上报完成/失败供 `select!` 观测。

### P1-2 NMEA GSV 解析 UTF-8 边界 panic（远程可触发）

`crates/rcaster-core/src/protocol.rs:1635`

```rust
let system = &sentence[1..3];   // 按字节切 &str
```

`valid_nmea`（1478-1500）只校验 `$`/`*HH` 与异或和，**不要求 ASCII**；`from_utf8` 也允许非 ASCII。构造 `$€GSV,1,1,00*<正确校验和>`：`€` 占字节 1..4，`&sentence[1..3]` 切在字符中间 → `byte index is not a char boundary` panic。

调用点在源数据转发（`ntrip_server.rs:1235/2204`）与 NEAR 路径（`:1812`），任一源站/NEAR 客户端发送一行即可打崩承载任务；由于 `let _ = handle_connection(...)`（`:284`）与 `let _ = connections.join_next()`（`:246`）丢弃结果，**panic 无日志、无指标**，只表现为"客户端莫名断开"。

**修复**：`sentence.get(1..3).filter(|s| s.is_ascii())`；`valid_nmea` 追加 `line.is_ascii()`。

### P1-3 数据面连接无读/写超时、无 TCP keepalive

`ntrip_server.rs:1524`（`forward_stream`）、`:1671-1675`（`stream_single_source`）、`:1770`/`:1858`（`stream_near`）；对比准入路径 `:1036/1094/1143` 是有 `read_timeout` 的。

后果两条：
- **源站卡死占坑**：源连上、拿到 `ICY 200 OK` 后一个字节不发，`stream.read()` 永久挂起，`SourceLease` 一直被持有 → 挂载点永久被占；客户端 subscribe 成功但收不到数据，只能重启进程。
- **慢客户端耗尽配额**：接收窗口归零（笔记本休眠 / NAT 老化 / 黑洞链路）时 `write_all` 永久阻塞 → `SessionPermit`、广播 receiver、连接槽全部泄漏。

**修复**：源侧 `timeout(idle_read, read)`；客户端侧 `timeout(idle_write, write_all)`；accept 后 `socket2::SockRef::set_tcp_keepalive(..)`，全部纳入配置。

### P1-4 管理员账号可被单脚本永久锁定（登录 DoS）

`crates/rcaster-service/src/admin_auth.rs:139-142` + `admin.rs:407`、`:414-418`

锁定键是**攻击者可控的** `user:{username}`，且 `retry_after()` 在**校验密码之前**返回：

```rust
state.failures = state.failures.saturating_add(1);
if state.failures >= LOGIN_MAX_FAILURES {           // 5
    state.locked_until = Some(now + LOGIN_LOCKOUT); // 300s
```

`failures` 永不随窗口衰减（只有 `attempts` 在 60s 窗口翻转时重置），`success()` 永远走不到。**任意未认证者每 5 分钟发 5 次错密码，即可无限期锁死管理员 Web 登录**。

**修复**：锁定键改 `(ip, user)` 或仅按 IP 退避；冷却期内允许正确凭证通过（校验密码优先于冷却判定）；不存在的账号也执行一次 dummy hash 保持时序一致（同时修 P2-20 的用户枚举）。

### P1-5 公开端 WebSocket 被 5 秒超时掐断，"实时监控"实际只能活 5 秒

`crates/rcaster-service/src/public.rs:316-320`（明文）、`:376-383`（TLS）

```rust
let _ = timeout(Duration::from_secs(5), handle(&mut stream, &state, &peer_ip)).await;
```

`handle` 内部在 `:733` 进入 `serve_public_websocket` 的 loop，整个 future 被 5s timeout 包裹 → 时间到即 drop。前端 `public_app.js` 的 `onclose` 不自动重连，用户手点重试每次消耗 `MonitorStartLimiter` 配额（30 次/分钟），点满转 429。

对比 `admin.rs:316-324` 的 admin 版 `handle()` 没有该 timeout —— 明显是遗漏。

**修复**：超时只包住「读请求 + 发响应」阶段；WS 升级成功后 `tokio::spawn` 长连接循环，或把 timeout 下沉到 `read_public_request` 与非 WS 分支。

### P1-6 黑名单与 IP 配额只挂在一个分支上，且双栈下完全失效

`crates/rcaster-service/src/blacklist.rs:72-74` + `ntrip_server.rs:473-481`

`is_ip_denied` 只被 `Request::Subscribe` 调用。`SourceV1`/`SourceV2`（`:635`、`:676`）、admin/public 登录、WS 入口全部不查黑名单 → 管理员设 `quota=0` 以为"封禁"，实际只能挡住客户端订阅，被拉黑 IP 仍可**上传抢占挂载点**、**爆破登录接口**。

叠加 `crates/rcaster-service/src/session_limit.rs:398-408`：`IpNetwork::contains` 只做同地址族比较，**没有 IPv4-mapped IPv6 归一化**，而 `remote_ip` 直接取 `peer.ip()`、全仓无 `to_canonical()`。绑定 `[::]:2101`（`rust-rewrite-plan.md:1684` 明确的双栈方案）时 IPv4 客户端被表示为 `::ffff:a.b.c.d`，于是 `1.2.3.4/32`、`0.0.0.0/0` 规则与 `per_ip` 配额**全部旁路**。

**修复**：黑名单/配额下沉到 accept 层（拿到 `peer.ip()` 后立即判定）；`IpAddr::to_canonical()` 在构造 `SessionRequest` 时归一化。

### P1-7 未认证登录把全局控制面锁压在 etcd 网络往返上

`public.rs:464-514` → `cluster_runtime.rs:1824-1840`、`:1083-1150`

`login_limiter.retry_after_cluster(...)` / `failure_cluster(...)` 最终进入 `record_auth_failure`，其内部是**最多 8 轮 get + lease_grant + txn**，全程持有 `SharedClusterRuntime` 的唯一 `tokio::Mutex`。同一把锁还保护 `admit_source`/`admit_client`（`:600`、`:547`）与 `update_source_str`（`:1502`）。

**后果**：公网匿名者用错密码循环打 `/api/v1/auth/login`，即可让全节点的新连接准入与 STR 更新排队；etcd 稍慢时数据面表现为"卡住"。

**修复**：认证失败计数迁出全局 runtime 锁（独立 client + 独立 Mutex，或本地 `LoginLimiter` + 定期同步）；全局锁内禁止任何网络 I/O。

### P1-8 gRPC 链路：无超时、mTLS 不绑定身份、生产路径忽略 CRL

`coordinator_grpc.rs:273-299`、`:228-256`、`:157-188`、`:392-405`

1. `admit_client`/`admit_source` 与 `Channel::connect()` **均无超时** → coordinator 半开时准入任务永久挂起，启动流程可能永久卡在 connect。
2. mTLS 只验证书链与 token scope，**从不提取 peer 证书的 CN/SAN**，也不把 token 绑定到 `caster_id`。任一持证进程可伪造 `caster_id`、`runtime_epoch`、`client_ip`，污染他人会话计数与 source route。
3. 生产路径 `serve_admission_grpc_mtls` 只设 `identity` + `client_ca_root`，**完全忽略 `client_crl_pem`**；支持 CRL 的 `coordinator_mtls_server::server_config` 只被测试使用 → 被吊销的 caster 证书仍可写准入。
4. `serve_admission_grpc`（无 TLS 分支，`:365-379`）连 service token 拦截器都没挂 → 网络可达即可创建会话、claim source。

**修复**：`Endpoint` 设 `connect_timeout`/`timeout`，RPC 外包 `tokio::time::timeout`；从 peer 证书提 SAN 并校验 `caster_id` 一致；生产路径复用带 CRL 的构造或启动即失败；无 TLS 模式至少强制 service token（更好的做法是生产构建直接禁用）。

### P1-9 升级流程：字符串比较版本、只回滚当前节点、锁 keepalive 不读响应

`upgrade.rs:904-910`、`:942-976`、`:695-709`、`:1276-1288`

- `version["software_version"] == target_version` 用**字符串完全相等**判完成。带 `v` 前缀、`+build` 元数据或格式微差时节点已升级但 `target_ready` 永假 → 超时进入回滚/半升级。
- `auto_rollback` 只对**当前失败节点**发回滚命令，此前已 `Succeeded` 的节点不回滚；且 rollback 命令复用同一 `operation_id`，而节点侧 `local_command_is_active` 要求 state key 为空、updater 又把 `APPLIED/FAILED` 视为终态 → 回滚被抑制。**多节点滚动中第 N 个失败 → 集群停在混合版本**。
- 升级锁 keepalive 把 `lease_keep_alive` 的响应流直接丢弃（`let _stream`），只调 `keeper.keep_alive()` 入队、从不读响应 → TTL 归零、1 小时后锁静默过期，本进程仍以为持锁，后续 `put_operation` 永远 Conflict，只能重启。

**修复**：semver 比较（忽略 build metadata）或以 `git_commit`/`build_id` 为准；auto_rollback 按逆序为所有已成功节点生成**新的** rollback operation；keepalive 必须消费 `stream.message()` 并检查 `ttl > 0`，失败即释放本地锁并 re-adopt。

### P1-10 PKI 吊销对「已续期节点」无效

`admin.rs:4842-4900` + `pki_revocation.rs:186-188`

吊销流程从 etcd 的 join-request 记录里取 `serial_number`（`max_by_key(created_at_unix_s)`），但**续期（`pki_renewal::handle`）只签发并返回，不回写 join-request 记录**。于是：

1. 节点续期后，etcd 里仍是**旧 serial**；
2. 管理员执行吊销，吊销的是那个早已作废的旧 serial → **当前在用的证书毫发无损**；
3. `revocation_key(cluster, caster_id)` 以 caster 为主键，同一节点再吊销会**覆盖**上一条记录，历史吊销丢失。

**修复**：续期成功后在 etcd 记录当前 serial/fingerprint/not_after；吊销改为按 **serial** 存储（`revocations/{serial}`），支持一次吊销该节点全部历史 serial；必要时对 caster 记 `revoked_after_unix` 作为兜底。

### P1-11 CRL 有效期仅 24 小时，issuer 缺席即全集群 mTLS 失败

`main.rs:1534-1543`、`:1618-1638`

`publish_crl_bundle(..., now, now + 86_400)`，且只在**持有 issuer 租约的那台 core** 的循环里每 30s 重发。一旦该租约无人持有（core 全停、PKI 未启用、`run_pki_issuer` 未启动），CRL 24 小时后过期；rustls 的 `with_crls` 会拒绝过期 CRL → **所有 mTLS 客户端证书校验失败**，管理端/Relay/Coordinator 全线不可用。

**修复**：CRL 有效期拉到 7～30 天 + 提前刷新；CRL 接近过期时置 unhealthy 并告警；或在 CRL 缺失/过期时降级为"仅链校验 + 显式告警"而不是直接断连。

### P1-12 单条 claim 竞争被升级为「协调器不可用」，整台 caster 准入被拒

`coordinator_admission.rs:552-557`（配合 `:239`）

批量 txn 失败且 config 未变时直接返回 `CoordinatorUnavailable` 并 `alive.store(false)`。而 txn 失败的最常见原因是**两个 caster 同时抢同一 mountpoint**（`prepare_source_claim` 的 `create_revision == 0` 竞争）或某用户 `mod_revision` 被管理员并发修改。

**后果**：本批所有 client/source 都以"协调器不可用"被拒（本应只有那一个 source 得到 `AlreadyClaimed`），且 `admit_client`/`admit_source` 在 `:140`/`:162` 直接失败；`keep_alive=true` 时 `keep_owner_alive` 5s 后 `alive.store(true)` 复活 → **周期性抖动**。

**修复**：txn 失败后回读 owner key 的 token/lease/mod_revision，仅当所有权确实丢失才 `alive=false`；否则拆分重试或只拒绝冲突请求（claim 冲突 → `AlreadyClaimed` → 409）。

### P1-13 审计写入静默失败、顺序无保证、失败路径漏审计

`audit.rs:69-86`、`:93-99`、`:133-136`；`admin.rs:531-535`、`:573-577`

- 每次 `record()` 独立 `spawn_blocking` 抢 `write_lock`，**任务抢锁顺序与调用顺序无关** → 日志行序 ≠ 事件发生序，事后取证的因果链断裂。
- `if let Ok(mut file) = ... else { return; }` + `let _ = file.write_all(&line);` —— 打开/写入失败（磁盘满、权限、runtime 关闭）**全部吞掉**，调用方签名无返回值可感知。
- 无效会话 401、CSRF 403、`Err(_)` 503 **均无 `audit`**（对比 `auth.login` 成功/失败/锁定都有记录）→ 持证爆破与 CSRF 尝试在审计里完全不可见。
- `read_recent` 的 `if events.len() == limit { pop_front() }` 在 `limit == 0` 时失效 → 无上限压入（当前唯一调用方 `.clamp(1,1000)` 掩盖了它，属潜伏缺陷）。

**修复**：单 writer 串行 channel 保证顺序；`record` 返回 `io::Result` 并计入 metrics/health；补齐 `auth.denied`/`csrf.reject` 事件；`limit == 0` 前置短路。

### P1-14 源站抢先注册的并发竞态被映射成 503 而非 409

`source_claim.rs:318-320` + `ntrip_server.rs:847-849`

`claim_source_with_guards` 在事务失败且 `additional_compares` 非空时**一律**返回 `GuardFailed`，而 `admit_source` 总是带 compares → 竞态被映射为 `ConfigStale/StaleLock` → **503 + Retry-After: 5**。`serve_source:847` 的 `AlreadyClaimed => 409` 因此半死。客户端会按 503 无限重试，拿不到明确的冲突语义。

**修复**：事务失败后 `get(claim_key)` 复核冲突来源，存在 claim 则返回 `AlreadyClaimed`（409），仅 compares 不满足才 `GuardFailed`。

### P1-15 准入路径 `?` 跨过清理逻辑，导致用户锁泄漏

`admission.rs:408`、`:436`、`:532`

```rust
let current_sessions = read_user_session_count(..).await?;   // 此处已持有 UserLock
```

`?` 直接返回，**不释放已持有的 `UserLock`**（后续分支都有 `release_user_lock`）；`:436` 的 IP 计数同理跳过 `release_lock(&ip_lock)`。etcd 抖动时该用户（或该用户+IP）的锁一直占到 lease 过期，期间同用户所有准入都 `UserLockBusy` → 503。

**修复**：改为 guard 结构体（`Drop` 内 best-effort release），禁止用 `?` 跨过清理逻辑。

---

## 3. P2 清单（按模块）

### 3.1 HTTP 路由与参数（admin.rs / public.rs）

| # | 位置 | 问题 |
|---|---|---|
| P2-1 | `admin.rs:1383/1601/1629/3006/3067/3079/3097` | 7 处同类型下溢切片（`/operations/cancel`、`/streams/monitor`、`/users/sessions` 等）。持任一低权限 token 即可反复制造 panic。统一改 `strip_prefix().and_then(strip_suffix)` |
| P2-2 | `admin.rs:2578-2593`、`:875-901` | API token **跨用户 IDOR**：list 不传调用者身份、delete 只校验 id 是 hex 不校验归属 → 任一 `admin:write` token 可列举/吊销其他管理员（含主账号）的 token |
| P2-3 | `admin.rs:1911-1938`、`:1970-2004` | 无"最后一个管理员"保护、无自我降权拦截 → 一次误操作即可把集群唯一管理员锁死，只能改 etcd 恢复 |
| P2-4 | `admin.rs:3674`、`:3682-3683`、`:3757`、`:3894`、`:3956`、`:4005` | standalone 分支用 `?` 于 `Option`，坏 JSON / 缺 password / 非法 latitude 全部降级成 **503**（应 400/404） |
| P2-5 | `admin.rs:3960-3964` vs `:2069-2080` | standalone 建挂载点时非法 `source_expectation` 被**静默丢弃**（集群分支是 400）→ 校验策略失效 |
| P2-6 | `admin.rs:829-832` | `expires_in_s` 传 `0`、超大值或字符串都得到 `None` → **永久 token**（调用方以为申请的是 1 小时） |
| P2-7 | `admin.rs:812-828` | `scopes` 中非字符串元素被 `filter_map` 静默丢弃，返回 201；调用方无法得知请求被部分接受 |
| P2-8 | `admin.rs:2825-2845` | `etcd_get` 的 `Err` 被 `_ =>` 归为 `None` → etcd 故障伪装成 **404 规则不存在**，运维误判后重复创建 |
| P2-9 | `admin.rs:546-558`、`:378-379` | scope 只按 method 划分：`GET /pki/join-requests`、`GET /pki/crl`、`GET /pki/rotation` 只要 `admin:read`；`/admin/v1/ws` 在 `:378` 提前 return，**完全不做 scope 判断** |
| P2-10 | `admin.rs:2611-2634` + `audit.rs:120-141` | `/source-events` 分页在 1000 条处静默截断，且每次请求全量扫描审计文件（持写锁） |
| P2-11 | `public.rs:749`、`admin.rs:4360` | 每个 GET（含 404）都先 `public_records()` / 全量记录构建：`snapshot()` 整表深拷贝 + 逐条 `source_route().await` 抢全局锁 → 匿名 `GET /favicon.ico` 循环即廉价放大 DoS |
| P2-12 | `admin.rs:1159/1222/1530/1593/4597/4832/5028` | 错误体 `message: error.to_string()` 回显 etcd 键前缀、文件路径 → 内部拓扑泄露 |
| P2-13 | `operations.rs:573-583` | `run()` 首次 load 只校验 owner 就把状态写回 `RUNNING`，循环体内才检查 `CANCELED` → **取消被无声吞掉**，破坏性动作照常执行 |
| P2-14 | `operations.rs:705-752` | `spawn_run` 的两个后台任务句柄被丢弃；`run()` 早退路径不写终态 → keepalive 每 10s 续租同一 lease 到进程退出，操作永久 RUNNING 且 `recover_stale_operations` 因 key 存在而跳过 |

### 3.2 认证与会话

| # | 位置 | 问题 |
|---|---|---|
| P2-15 | `account_auth.rs:187-189` | 纯数字密码**整体绕过 zxcvbn**：`123456789012` 可通过（返回 `Ok(())`） |
| P2-16 | `account_auth.rs:196-206` | NTRIP1 上传密码只要 8 位、无强度检查 → `aaaaaaaa` 可作上传密码（数据完整性风险 + 明文 Basic 传输） |
| P2-17 | `admin_auth.rs:395-399` | API token 可**自我派生**且不比父 token 更短命、不校验 `kind` → 撤销父 token 无法撤销子 token（持久化后门） |
| P2-18 | `admin_auth.rs:719-722` | 每次 `last_used` 刷新新建 lease 且不 revoke 旧的 → 每 token 最多堆积约 744 个未回收 lease |
| P2-19 | `admin_auth.rs:404`、`:419` | `expires_in_s` 的 `u64 → i64` 无检查，`create_api_token` 内部不校验上下限 |
| P2-20 | `admin_auth.rs:277-283`、`public_auth.rs:100-106` | 用户枚举时序侧信道：不存在/非管理员/禁用走"立即返回"，存在管理员走 ~50ms Argon2 |
| P2-21 | `public_auth.rs:306-310` | `PublicIdentity` 无 `expires_at`，`still_authorized` 只校验用户状态 → 公开监控 WS 在会话到期（甚至 logout）后仍持续推流 |
| P2-22 | `blacklist.rs:130-139` | 读路径 `self.snapshot.read().ok()` fail-open：锁中毒后整个进程生命周期内黑名单**静默全失效** |

### 3.3 数据面

| # | 位置 | 问题 |
|---|---|---|
| P2-23 | `ntrip_server.rs:754-765` | `send_client_error` 对 NTRIP 1.0 客户端也回 `HTTP/1.1 4xx`（成功路径却分版本）→ 严格 v1 客户端解析失败/挂住 |
| P2-24 | `ntrip_server.rs:1671-1674`、`:1771-1774`、`:1861-1863` | 把 `read() == 0` 当连接结束直接 return，无 HALF_CLOSED 状态 → 用 `shutdown(SHUT_WR)` 表示"只收不发"的客户端被踢 |
| P2-25 | `ntrip_server.rs:2318-2327` | 生成的 `CAS`/`NET` 记录字段与 NTRIP 2.0 规范不符（`CHN` 进了 host、`RCaster` 进了 port、`NMEA` 位置写成自由文本、字段数多一个）→ 严格解析的客户端会判整表非法 |
| P2-26 | `ntrip_server.rs:1760-1763`、`:2001-2052` | 每个 NEAR 客户端在 `source_revision` 变化时**各自整体重建** `NearIndex`（遍历全部 STR + 逐挂载点抢 runtime 锁）→ O(客户端数 × 挂载点数) |
| P2-27 | `ntrip_server.rs:544-557`、`:825-838` | 集群准入的裸 `client.txn()` **无超时**，而此时已持有本地 `SourceLease` / `hub.subscribe` 成功 → etcd 卡住则挂载点长期占死 |
| P2-28 | `hub.rs:613-655` | 全局唯一 `Mutex<HashMap<String, SourceState>>` 在每包发布路径上持有，锁内做 O(采样数) 求和 + `retain`，还嵌 `health.read()` → 所有源所有包被串行化，是数据面吞吐上限 |
| P2-29 | `hub.rs:604`、`ntrip_server.rs:1243` | 每 16 KB 数据块整体 clone 一次 `DataProfile`（含 ≤512 观测 + 3 个 BTreeSet）→ 持续堆分配放大小包尾延迟 |
| P2-30 | `connections.rs:397-425` | 断连命令键只在 `cancel()` 命中本地连接时删除；目标不存在/属于别的 caster/键格式不匹配时命令键永不删除，watch 重连后重复处理 → 键无限累积 |
| P2-31 | `ntrip_server.rs:246`、`:284`、`:269`、`:344` | 连接任务的全部结果被丢弃（`let _ =`）：错误无日志、`JoinError` panic 被忽略、PROXY 头解析失败静默关连接 → 线上"莫名断开"无法定位 |
| P2-32 | `ntrip_server.rs:2264-2265`、`:887-890`、`account_directory.rs:149-153` | `AccountDirectory::snapshot()` 返回整表**深拷贝**，却被每次 sourcetable 请求、每次源站建连、每次 NEAR 候选重建调用；sourcetable 分支无鉴权无限速 → CPU/内存放大 |

### 3.4 集群与 etcd

| # | 位置 | 问题 |
|---|---|---|
| P2-33 | `source_watch.rs:155-163`、`:217-219` | `ETCD_WATCH_IDLE_TIMEOUT = 30s`，而 etcd 默认 progress-notify 约 10 分钟 → 每个 watch 每 30s 超时重连一次，期间 `healthy=false` → **周期性准入 503** + 无意义全量 GET |
| P2-34 | `source_watch.rs:185-213`、`:224-244` | 单个坏 key（多一层级/值损坏）→ `healthy=false` + break，且 `load_sources` 对同一 key 返回 `CorruptState` → 250ms 重试死循环，需人工清 etcd 才能恢复 |
| P2-35 | `session_watch.rs:54-130` | 无 `healthy`、无指标、未纳入 `wait_for_watchers` → session watch 停止更新后在线数长期陈旧，集群仍显示正常 |
| P2-36 | `session_watch.rs:122-125` | 事件反序列化失败 `continue` 丢弃但 revision 已前移 → 该会话永久消失直到全量重载，无告警 |
| P2-37 | `cluster_runtime.rs:362-381`、`:784-786` | `keep_alive=false` 时只 grant 不续租，且 `is_healthy` 不检查 `lease_expires_unix_ms` → lease 到期后键全消失但 `healthy` 仍 true |
| P2-38 | `cluster_runtime.rs:1024-1039` | `source_cooldown_remaining` 对已过期但仍存在的 key 返回 `Some(0)`，调用方（`ntrip_server.rs:793`）把 `Some(_)` 一律当冷却中 → 源被错误 429 最多一个 lease 周期 |
| P2-39 | `cluster_runtime.rs:977-1022` | 断连命令用 `lease_grant(10)`，命令键 10s 消失；目标 caster 的 watcher 重连/停顿超过 10s 即静默丢命令；`put` 失败也不 revoke → 孤儿 lease |
| P2-40 | `cluster_runtime.rs:1468-1476`、`:1563-1593` | `Arc<Mutex<Option<ClusterRuntime>>>` 串行化几乎所有方法并在持锁期间跨 etcd `await`，数据面的 `ip_quota`/`source_route`/健康检查都排在这把锁后面 |
| P2-41 | `cluster_runtime.rs:2021-2027`、`:2125-2126` | `valid_options` 只要求 `lease_ttl_s > 0`，允许 TTL=1 → 任何 1s 抖动都触发 lease 重建，叠加 P0-2 造成大规模误驱逐 |
| P2-42 | `etcd_watch_metrics.rs:39-45` | `event_revisions.min()` 与 `response_revision` 取 max → 恒等于 header revision，`watch_lag_revisions` 无法反映真实进度；header 缺失时又低估 |
| P2-43 | `etcd_reload.rs:75-79`、`:185-208`、`:254-259` | endpoint 初始 `try_send` 到容量 64 的 channel（>64 即启动失败）；轮换只 `Insert` 从不 `Remove`（旧 endpoint 永久留在池里）；`probe` 无超时 |
| P2-44 | `coordinator_mtls_server.rs:135-139` | 每个 TCP 连接 `spawn` 后做 TLS 握手，**无握手超时、无并发上限** → Slowloris 可耗尽 fd |
| P2-45 | `relay.rs:84-99` | 所有错误统一进指数退避，包括 `source is not active` / `relay limit reached` 等非瞬态错误 → 源恢复后仍被 cooldown 挡住 |
| P2-46 | `relay.rs:183`、`:218-247` | `ensure_inner` 持 `start_gate` 跨 `await`，而 `connect_mtls` 无 connect timeout → 该 mountpoint 的 Starting 槽永久锁死 |
| P2-47 | `relay.rs:280-305`、`relay_grpc.rs:206-231` | `stream.message()` 无空闲超时 → gRPC 半开时 relay 任务永久挂起，`SourceLease` 保持 Active，relay 槽最终耗尽 |
| P2-48 | `relay_grpc.rs:177-203` | `open` 先校验 `source_generation` 再 `hub.subscribe`，两步之间源可能被替换 → 破坏 generation fencing |
| P2-49 | `upgrade.rs:1487-1538` | 本地命令处理只比 `schema_version`/`caster_id`/`action`/`target_version`，**不校验签名**；且两边都缺失时 `None == None` 为 true → 伪造命令可使节点 drain 并 shutdown |
| P2-50 | `upgrade.rs:528-535`、`:882-928` | `max_unavailable_core/edge` 只在 preflight 检查非零，实际严格串行 → 配置完全不生效 |
| P2-51 | `upgrade.rs:1317-1329`、`:935-978` | `release_lock` 只 `lease_revoke` 且失败被 `let _` 吞；终态路径不 `clear_lock_key` → 锁残留到 1 小时 TTL |
| P2-52 | `upgrade.rs:423-439` | `cancel` 只改状态、删命令、释放锁，不通知已开始的节点 → "已取消但已升级" |
| P2-53 | `upgrade.rs:1443-1450` | 本地命令 watch 的 `stream.message()` **无空闲超时**（其他 watcher 都有）→ 该 caster 永久收不到升级命令 |

### 3.5 PKI（新增代码）

| # | 位置 | 问题 |
|---|---|---|
| P2-54 | `pki_issuer.rs:234-235` | `issue_approved_requests` 对单个坏 CSR 用 `?` 返回 → **一条畸形 CSR 阻断整批已批准申请**的签发 |
| P2-55 | `pki.rs:196-204` | `renew_node_certificate` 用**新 CA 链**验证旧证书 → CA 轮换重叠期内旧证书签发的节点续期必然失败 |
| P2-56 | `pki.rs:172-194` | `issue_node_certificate` 只取 CSR 的 `public_key`，**不校验 CSR 签名**（`csr_public_key_fingerprint` 校验了，此处没有）→ 缺失 proof-of-possession，可替他人公钥申请证书 |
| P2-57 | `pki_http.rs:154-193` | 入网申请提交**无速率限制、无 TTL**：`store_pending_request` 用 `None` lease 落盘，过期记录永不清理 → 未认证者可无限灌 etcd（每份最大 128KB） |
| P2-58 | `pki_http.rs:194-206`、`pki_enrollment.rs:373-375` | `request_id` 未做字符集校验即拼进 etcd key（无穿越风险但语义不清）；`handle` 的 `/activate` 分支与 GET 分支共用前缀，脆弱的顺序依赖 |
| P2-59 | `pki.rs:650-660` | `root_certificate_from_trust_bundle` 用 `rfind(BEGIN)` 假定 root 是**最后一个** PEM 块 —— 与 `combine_trust_bundles` 内部一致，但任何外部编辑过的 bundle 都会取错 root |
| P2-60 | `pki.rs:213-254` | `crl_number` 取 `this_update_unix` 秒值 → 同一秒发布两次 CRL 号码相同 |
| P2-61 | `pki_material.rs:168-193` | Windows 下 `write_current_id` 先 `remove_file` 再 `rename`，中间存在 CURRENT 缺失窗口；旧版本目录永不清理 |
| P2-62 | `pki_bootstrap.rs:124-155` | `consume()` 在持 std `Mutex` 期间做同步文件写（`write_store` + `sync_all`），在 async 上下文里阻塞执行线程 |
| P2-63 | `pki_http.rs:258-266`、`:307-318` | 入网/引导响应把**集群 service token 明文**回给节点（依赖 TLS + activation secret，属设计选择，但一旦 TLS 校验被降级即泄露集群凭证） |

### 3.6 持久化与其余模块

| # | 位置 | 问题 |
|---|---|---|
| P2-64 | `history_store.rs:80-85` | `save` 只 `insert` 不删除 → 已删除 mountpoint 的历史永远留在 DB，重启后 `restore_history` 复活为 24h 历史（不过滤时间），`history_seed` 无界累积 |
| P2-65 | `history_store.rs:59-63` | 反序列化错误 `if let Ok(points)` 静默跳过该行；调用方 `let _ = spawn_blocking(...)` 写入失败也不可见 |
| P2-66 | `maintenance.rs:27-36` | `fs::write` 后直接 replace，**未 `sync_all`、未 fsync 父目录**；临时文件名固定 `<path>.tmp` → 并发保存互相覆盖 |
| P2-67 | `maintenance.rs:45-62` | Windows 替换路径非原子（先 rename 到 backup 再 rename 回来），中途崩溃 → 维护开关静默关闭（fail-open）；`with_extension("old")` 会丢掉真实扩展名，多个状态文件可能撞名；恢复失败被 `let _` 吞 |
| P2-68 | `account_store.rs:36-48` | 账号库（Argon2 哈希、token 哈希、黑名单）按 umask 创建，通常 0644 → 同机其他用户可离线字典攻击 |
| P2-69 | `account_store.rs:358-361` | `mod_revision.saturating_add(1)` 达 `u64::MAX` 后不再递增，乐观并发校验失效 |
| P2-70 | `near.rs:387-403` | `current` 源消失时**先选新源、后判 `valid_gga`** → `fix_quality=0` / `hdop` 超限 / `hdop=NaN` 的 GGA 也能触发换源，客户端拿到错误区域的改正数 |
| P2-71 | `near.rs:220-226`、`:331` | `longitude_scale.max(0.01)` 使 \|lat\|>89.4° 时经度窗口不足（100km 需扫 >180°）→ 极区漏选最近源；`hdop > max` 对 NaN 为 false，NaN GGA 记为 Accepted |
| P2-72 | `str_record.rs:51-58`、`:195-209` | `clean_field` 先 `take(128)` 再 trim → 多星座源的 `format_details`（逗号拼接报文号）被切在数字中间（`...,1127,113`），客户端把 `113` 当合法报文号 |
| P2-73 | `protocol.rs:1648-1649` | GSV 分包 `parse().unwrap_or_default()` → 非法字段被当作合法 0° 仰角/方位角写入，污染卫星统计与健康度 |
| P2-74 | `ntrip/chunked.rs:154-168` | `usize::from_str_radix` 接受 `+10` 与前后空白，违反 RFC 9112 的 `1*HEXDIG` → 与前置代理存在分帧差异 |
| P2-75 | `recovery.rs:74`、`:84-117` | purge 事务只守护 config key，不守护账号快照；且"删除后复核"在**已完成不可逆清理**之后才可能返回 `RuntimeStateRemaining` → 自动化把成功当失败 |
| P2-76 | `source_admission.rs:119-133` | `Pending` 在 Enforce 模式统一标为 `NoValidFrames`（实际可能是帧数不足或字节上限）→ 冷却原因/指标/告警文案错误 |
| P2-77 | `revision_admission.rs:63-66`、`:144-147` | 准入事务缺账号栅栏（`account_compares`），用户认证后被禁用仍能完成准入。当前仅测试引用，若接入生产应升为 P1 |
| P2-78 | `account.rs:43`、`:252-284` | `Mountpoint.region` 不限长、不过滤控制字符（`str_fields` 校验很完整）→ 可写入数 MB region 撑大 etcd value 与 API 响应 |

---

## 4. 已确认无问题（避免误报，供复核）

- **认证模型本身**：口令 Argon2id + `spawn_blocking`；session token 只存 SHA-256；`subtle::ConstantTimeEq` 用于所有口令/token/CSRF 比较；`auth_version` 实现会话撤销；CSRF 双令牌（`SameSite=Strict` + `X-CSRF-Token`）；Cookie 按 scheme 分名。**未发现可直接提权的认证绕过。**
- **前端 XSS**：`public_app.js` 全文 0 处 `innerHTML`；`admin_app.js` 3 处 `innerHTML` 均为纯静态常量。服务端数据一律 `textContent`/`setAttribute`/`createElementNS`。
- **证书链验证**：`verify_certificate_chain_signature` 逐级验签、自签根自验，逻辑正确；`ntrip_tls.rs` 用 `WebPkiServerVerifier` + `webpki-roots` 做公网链校验，自签/内部 CA/私钥不匹配/SAN 不覆盖全部拒绝 —— 与"NTRIP TLS 不允许自签"的要求一致。
- **协议解析主干**：`parse_head` 的 4KB/16KB/64KB 头上限、`read_request_head` 的 `buffered.drain(..consumed)`、`chunked` 状态机（`DataTerminator`/Trailers/`Done` 后 TrailingBytes）、RTCM2 汉明校验与重同步、`mask_ids`、1005 ECEF 偏移 —— 逐行核对正确，无"半包当整包""跨请求缓冲污染"。
- **源注册竞态**：`claim_source_inner` 持锁内 check+insert；`SourceLease::close` 用 id 比对防误删；`claim_compares`/`publish_compares` 带 mod_revision + value + lease 三重防护 —— 正确。
- **hub 锁序**：`sources → health`、`sources → history_seed` 一致，`publish_inner` 已把 `sender.send` 放在锁外 —— 无死锁。
- **watch 重连**：`source_watch`/`session_watch` 均为「全量快照 + revision+1 续听」—— 无 revision 断档丢事件。
- **mTLS 客户端认证**：`tls_reload` 用 `WebPkiClientVerifier` 且**未** `allow_unauthenticated()` → 客户端证书必需；CRL 为空时启动失败（fail-closed）。续期端点因此不会被自签证书冒充。
- **私钥面**：无任何 `GET .../key` 路由；`write_admin_file(..., private: true)` 强制 0600；PKI 私钥只出现在 `CaMaterial`（内存）与 0600 文件。

---

## 5. 建议修复顺序

| 阶段 | 内容 | 理由 |
|---|---|---|
| **S0（当天）** | P0-1、P1-2、P1-1 | 三个都是「一行修复 + 高收益」：一个未认证 panic、一个远程 panic、一个"一次 RST 清空全部会话" |
| **S1（本周）** | P1-3、P1-4、P1-6、P1-15 | 数据面超时/keepalive + 登录锁定 + IP 信任边界收口 + 锁泄漏。这四项决定"现场网络抖动后能否自愈" |
| **S2** | P1-5、P1-7、P1-13、P1-14 | 公开 WS 可用性、匿名流量隔离、审计可信度、错误码语义 |
| **S3** | P1-10、P1-11、P2-54～P2-58 | PKI 吊销链与 CRL 有效期 —— 决定"出事时能不能真的收回一个节点" |
| **S4** | P1-8、P1-9、P1-12 | gRPC 身份绑定 + CRL、升级回滚、准入 alive 语义 |
| **S5** | P0-2 + P2-37/41 | 租约收敛需要配合 fencing token 一起设计，改动面大，单独一轮 |
| **S6** | 其余 P2 | 按模块批量清理，建议先做 `admin.rs` 的 7 处切片与 standalone/cluster 行为对齐 |

---

## 6. 附：构建环境问题

`cargo clippy --workspace --all-targets` 在当前机器上**无法完成**：

```
thread 'main' panicked at crates/rcaster-service/build.rs:10:10:
compile admission coordinator protobuf: Custom { kind: NotFound,
error: "Could not find `protoc`." }
```

`build.rs` 硬依赖系统 `protoc`，未通过 `protoc-bin-vendored` 之类的 crate 内置。建议改为 vendored protoc（或在 `build.rs` 里回退到 `prost-build` 的 pure-rust 解析路径），否则：
- 新机器/CI 必须手工装 protobuf-compiler，`cargo test` 直接失败；
- 交叉编译与容器构建额外脆弱。

这也意味着本轮审计**未能借助 clippy 与测试套件交叉验证**，全部结论来自人工逐行阅读。
