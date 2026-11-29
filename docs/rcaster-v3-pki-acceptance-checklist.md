# RCaster V3 统一 PKI 测试与上线验收清单

- 文档日期：2026-11-27
- 适用实现：RCaster V3 统一节点 PKI、自动入群、证书续期、吊销/CRL、Issuing CA 轮换和 NTRIP TLS 导入
- 当前代码状态：V3 已实施，并于 2026-11-29 完成五节点部署验收
- 当前验收状态：G0、G1 和 G2 内部验收通过；真实公网 NTRIP TLS 接收机验收仍待完成
- 上线规则：**G0 已通过，可以开始 V3 部署验收；V3 全部验收通过前，不上线**

本清单是 V3 的测试执行和发布判定入口。设计要求见
[`2026-11-27-rcaster-unified-pki-enrollment-design.md`](superpowers/specs/2026-11-27-rcaster-unified-pki-enrollment-design.md)。

## 1. 发布门禁

| 门禁 | 内容 | 当前状态 | 通过条件 |
|---|---|---|---|
| G0：soak 收口 | 当前冻结的 72 小时 soak | 已通过 | 四个本地 soak 生成有效结果；跨节点 soak 达到配置的 259,200 秒，收尾时的 `Broken pipe` 属于按计划关闭连接的正常噪声；零重启，退出后无活动 source、session、command |
| G1：本地自动化 | 编译、单元测试、集成测试、前端语法和 edge 构建 | 本地已通过 | 在当前 V3 代码基线上重新全量执行并通过，结果归档 |
| G2：隔离部署验收 | 三核心节点、至少两个公网边缘节点、etcd、Relay、Admin | 内部通过 | 第 5 节所有内部 P0 场景通过，证据归档；公网 Web 经 Nginx 443 已验证 |
| G3：外部兼容与安全 | 真实 NTRIP TLS 接收机、浏览器、权限边界、密钥泄漏检查 | 未通过 | 使用真实公网证书和接收机验证；所有高风险项无未处置缺陷 |
| G4：上线批准 | 发布包、回滚方案、值班和监控 | 未开始 | G0-G3 全通过，发布负责人和运维负责人签字 |

### 1.1 soak 与 V3 的先后关系

1. 当前 72 小时 soak 已完成，不再修改该窗口的测试结果。
2. 四个本地结果 JSON、各单元 stderr、systemd 状态、CGroup 资源数据和 journal 摘要已归档。
3. 跨节点 soak 达到配置时长；正常收尾关闭连接产生的 `Broken pipe` 不作为数据面失败。
4. 退出后的残留状态检查已完成：无活动 source、session 或 command。
5. G0 已通过，可以将 V3 发布候选冻结为唯一测试基线。
6. V3 验收优先使用独立环境。若经操作员批准复用已退出的 soak 节点，先完成临时 soak 资源清理。

当前冻结窗口已在 **2026-11-27 20:12:42–20:12:51 CST** 收口。

### 1.2 本次 V3 执行结果

详细证据见
[`2026-11-27-v3-pki-acceptance.md`](superpowers/reports/2026-11-27-v3-pki-acceptance.md)。

| 场景 | 结果 | 说明 |
|---|---|---|
| 三 core、etcd、bootstrap 与统一身份 | 通过 | 最终信任下三个 etcd 成员健康，五个节点 ready |
| edge 申请、拒绝、审批、激活 | 通过 | pending 节点未取得证书；审批后激活，拒绝不签发 |
| Active Issuer 与故障切换 | 通过 | 只有一个 active lease；停止当前 Issuer 后 standby 接管 |
| Admin HTTP/HTTPS | 通过 | 五个节点均只凭用户名密码返回 200，无客户端证书 |
| 公网明文 NTRIP 源入口 | 通过 | 外部工作站直连公网节点上传，源站准入成功 |
| 跨节点 Relay | 通过 | 两个源节点到 WSL edge 均收到数据 |
| 真实 COM3 五挂载点全交叉 | 通过 | 5 个通用挂载点同时 ACTIVE；20/20 跨节点订阅收到真实 RTCM3，CRC 错误为 0 |
| CRTK STR / 五节点 NEAR | 通过 | 实时 CRTK 表 1,289 条；20 个候选、55 次查询全部选择正确 RTCM3 1005 station ID |
| 集群级 NEAR 名称 | 通过 | 默认 `AUTO_NEAR`；本机管理 API 改名为 `GLOBAL_TEST_NEAR` 后五节点同步，core-b 再统一恢复 `AUTO_NEAR`；NEAR 上传拒绝 |
| 断线、重启、续期热加载 | 通过 | 有效证书复用；断线恢复 ready；强制续期后新 serial |
| 吊销、CRL、被吊销后重连 | 通过 | 五节点 CRL 收敛；Renewal 和 Relay 新连接被拒绝 |
| 重复 `caster_id` | 通过 | 返回 `409 IDENTITY_CONFLICT` |
| Issuing CA generation 2 轮换 | 通过 | 离线签发、重叠信任、逐节点重签、finalize 和旧 CA 清理完成 |
| edge 构建隔离 | 通过 | release 二进制无 Issuer/rotation 命令 |
| 公网控制面入口 | 通过 | 五节点统一 Nginx 443 页面、登录、WebSocket 和 Enrollment 路由可用 |
| 真实公网 NTRIP TLS 接收机 | 未完成 | 没有公网 CA 证书，尚未完成正向握手和持续拉流 |

## 2. V3 验收资产

### 2.1 建议拓扑

```text
                         管理浏览器 / API Token
                                  |
              +-------------------+-------------------+
              |                   |                   |
          core-a              core-b              core-c
       RCaster + etcd      RCaster + etcd      RCaster + etcd
       Active Issuer       standby issuer      standby issuer
              |                   |                   |
              +------------- etcd quorum -------------+
              |                   |                   |
          edge-1 ------------- relay ------------- edge-2
       public network                         public network
       无 CA 私钥                              无 CA 私钥
```

要求：

- 三个 core 节点的 `cluster_id` 相同，`caster_id` 各不相同。
- 三个 core 节点各持有同一份当前 Issuing CA 私钥副本，但只允许一个节点通过 etcd lease 成为 Active Issuer。
- 至少两个 edge 节点通过公网访问 Enrollment/Renewal；edge 节点不得包含 CA 私钥。
- 每个节点只有一张内部节点证书，并复用于该节点的 etcd、Coordinator、Relay、Admin、Enrollment 和 Renewal。
- 普通管理员、公网用户和 NTRIP 用户都不需要客户端证书。

### 2.2 证书资产盘点

| 资产 | 数量 | 存放要求 |
|---|---:|---|
| Root CA 证书 | 1 | 可作为公开信任材料分发 |
| Root CA 私钥 | 1 | 只放加密离线介质；确认后从服务器删除 |
| Issuing CA 证书和私钥 | 每个 core 一份 | 私钥 `0600`，不得进入 etcd、Git、普通日志或网页响应 |
| 节点证书和私钥 | 每个节点一份 | 位于 `/var/lib/rcaster/pki/node/CURRENT/` 的完整版本目录 |
| NTRIP TLS/Public HTTPS 公网证书 | 0 或 1 | 只有启用公网 TLS 时需要；必须能通过公网信任链和名称校验 |
| 管理员客户端证书 | 0 | V3 不使用 |
| 普通用户/NTRIP 客户端证书 | 0 | V3 不使用 |

### 2.3 验收必须留存的证据

- 发布候选的 `git rev-parse HEAD`、未提交文件清单和二进制 SHA-256。
- 每台节点使用的配置文件名、配置摘要和 RCaster 版本；不得把私钥或密码写入证据包。
- `rcaster pki status` 输出、证书 fingerprint、serial、SAN、有效期和 CA generation。
- 所有自动化测试命令、退出码和摘要。
- Admin HTTP/HTTPS、Enrollment、Renewal、NTRIP、Relay 和 etcd 的端口与 TLS 结果。
- 审批、拒绝、吊销、续期和 CA 轮换的操作人、时间和审计记录。
- NTRIP 客户端型号/软件版本、TLS 握手结果和业务数据字节数。
- 故障注入时间线、恢复时间和恢复后的 source/session/relay 状态。

## 3. G1：本地自动化测试清单

### 3.1 全工作区门禁

在当前 V3 基线重新执行并保存输出：

```bash
cargo fmt --all -- --check
cargo check --workspace
cargo test --workspace -- --test-threads=1
cargo check -p rcaster-app --no-default-features
node --check crates/rcaster-service/src/admin_app.js
node --check crates/rcaster-service/src/public_app.js
```

通过标准：

- 所有命令退出码为 0。
- 无失败测试、无 ignored 的 V3 必需项。
- `--no-default-features` 构建不包含 `init`、`bootstrap-server`、`offline`、`rotation` 等 Issuer 命令。

建议额外执行：

```bash
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo build -p rcaster-app --bins --release --all-features --locked
```

### 3.2 V3 分组测试

| 测试组 | 命令 | 必测内容 | 当前交接状态 |
|---|---|---|---|
| 配置 | `cargo test -p rcaster-app --test pki_config` | 顶层 `pki`、edge 禁止 issuer、拒绝 `cluster.pki`、拒绝 `/etc` 可变材料、旧字段身份不一致 | 已通过 |
| CLI/PKI 生命周期 | `cargo test -p rcaster-app --test pki_cli` | `init`、`status`、root verify、离线签发下一代 Issuing CA、rotation install/finalize、自签 NTRIP 证书拒绝 | 已通过 |
| PKI 核心 | `cargo test -p rcaster-service --test pki_core` | 节点身份生成与验证、SAN/URI 身份不匹配拒绝、新密钥续期、签名 CRL | 已通过 |
| Bootstrap | `cargo test -p rcaster-service --test pki_bootstrap` | token 哈希存储、一次性使用、绑定 core、token 文件权限 | 已通过 |
| 证书材料 | `cargo test -p rcaster-service --test pki_material` | stage/activate/rollback 完整版本、拒绝危险 version ID、Unix 符号链接和 Windows 指针回退 | 已通过 |
| Enrollment | `cargo test -p rcaster-service --test pki_enrollment` | activation secret 只存哈希、审批/签发/激活顺序、过期拒绝、etcd revision CAS、Active Issuer 签发 | 已通过 |
| Issuer 选举 | `cargo test -p rcaster-service --test pki_issuer` | 同时只有一个 Active Issuer、lease 丢失后另一节点接管 | 已通过 |
| 吊销/CRL | `cargo test -p rcaster-service --test pki_revocation` | 吊销记录持久化、Issuer 生成并发布签名 CRL | 已通过 |
| CA 轮换 | `cargo test -p rcaster-service --test pki_rotation` | 禁止跳阶段、旧/新 CA 重叠、顺序转换和并发保护 | 已通过 |
| NTRIP TLS | `cargo test -p rcaster-service --test ntrip_tls_validation` | 公网信任链和 SAN 通过；自签链拒绝 | 已通过 |
| Admin/Public API | `cargo test -p rcaster-service --test admin_api --test public_api` | Admin HTTP/HTTPS 登录、Cookie/HSTS/Origin、PKI 路由、公网登录和隐私 | 已通过 |

“当前交接状态”只代表实现交接时本地已执行通过。正式 G1 必须在冻结候选上重新执行，不能直接引用旧输出。

## 4. V3 功能覆盖矩阵

| 功能 | 自动化覆盖 | 真实部署验收 |
|---|---|---|
| 单节点初始化 | PKI CLI、配置、材料切换 | 新机器从空目录建立首节点 |
| 三核心建群 | bootstrap token、Issuer 选举 | 三个公网 core 完成建群 |
| 核心节点 etcd 前签发 | bootstrap server、Enrollment | 在 etcd 尚未形成 quorum 时完成节点证书签发 |
| edge 自动申请 | Enrollment 状态机和 CAS | edge 公网提交申请并在 Admin 出现 |
| Admin 审批/拒绝 | Admin API、Join Request | 管理员从任意节点审批并审计 |
| activation secret | 只存哈希、一次性激活 | 重放和错误 secret 均被拒绝 |
| 单节点单证书复用 | 身份验证、Relay/etcd TLS | 同一节点证书用于 etcd、Coordinator、Relay、Admin、Renewal |
| Active Issuer 故障切换 | lease 选举 | kill 当前 Issuer 后另一 core 接管签发 |
| 90 天证书/30 天续期 | 续期与材料切换 | 定时、重启、强制续期和失败回滚 |
| 断线/重启/证书恢复 | 材料切换、启动 Enrollment 逻辑 | 原证书复用、本地身份丢失、申请/激活中断、离线过期、吊销后重连 |
| 吊销/CRL | 吊销和签名 CRL | 多节点 CRL 收敛和拒绝被吊销证书 |
| CA 轮换 | 状态机、离线签发、CLI | 三核心完成一次全流程轮换 |
| NTRIP TLS | 公网链、自签拒绝 | 真实接收机验证公网证书 |
| Admin HTTP/HTTPS | Cookie/HSTS/Origin/CSRF | 普通浏览器无客户端证书登录 |
| 任意节点管理 | Admin 路由 | 每个 core/edge 均能进入管理页并执行相同授权范围操作 |
| 边缘构建隔离 | `--no-default-features` | edge 二进制确认无 Issuer/CA 命令和私钥 |

## 5. G2：真实部署验收场景

以下 P0 场景必须在隔离验收环境执行。任何 P0 失败都禁止上线。

### PKI-001：首核心初始化

- 在空环境执行 `pki init --profile ha3`。
- 校验 Root CA、Issuing CA、节点证书、trust bundle、root pin 和 service token 文件。
- 执行 `pki status` 和 `pki root verify`。
- 确认 Root CA 私钥只出现在指定导出目录，随后安全转移到离线介质并从服务器删除。
- 证据：命令输出、文件权限、fingerprint、离线介质交接记录。

### PKI-002：三个初始 bootstrap token

- 为 core-a、core-b、core-c 各生成一次性 bootstrap token。
- 校验 token 文件权限和唯一性。
- 使用错误 caster ID、过期 token、重复 token 发起申请。
- 预期：正确 core 可签发；错误、过期和重放申请失败。

### PKI-003：etcd 形成 quorum 前的核心签发

- 在 etcd 尚未建立 quorum 时启动 `pki bootstrap-server`。
- core-b、core-c 通过公网 Enrollment 获取各自节点证书和 service token。
- 使用各节点自己的证书启动 etcd client/peer TLS。
- 预期：三个节点无需共享私钥即可形成 quorum；证书 URI SAN 的 cluster/caster 身份正确。

### PKI-004：etcd 与 RCaster 共用节点证书

- 使用 `pki etcd-flags` 生成 etcd 证书参数。
- 校验 etcd、Coordinator client、Relay server、Admin HTTPS 和 Renewal 均使用同一节点证书身份。
- 预期：不存在 `etcd-client.crt`、`coordinator.crt`、`relay.crt`、`admin-client.crt` 等 V3 额外身份证书。

### PKI-005：Active Issuer 唯一性

- 三个 core 启动后读取 `/rcaster/<cluster_id>/pki/issuer`。
- 确认只有一个有效 lease，其他 core 为 standby。
- 观察 lease 续约。
- 预期：任何时刻只能有一个节点执行签发。

### PKI-006：edge 无 token、无证书申请

- edge 只安装公开 trust bundle、root pin、Enrollment URL 和本地配置。
- 启动后发起申请。
- 预期：Admin 显示 pending 申请，包含 caster ID、role、SAN、CSR 公钥 fingerprint 和来源 IP；edge 尚未获得可用证书。

### PKI-007：审批前隔离

- 保持申请为 pending。
- 尝试让 edge 连接 etcd、Coordinator 或 Relay。
- 预期：全部失败；edge 不产生 source、session 或 Relay 数据流量。

### PKI-008：管理员审批与激活

- 管理员从非当前 Issuer 节点登录并审批。
- Active Issuer 签发证书；edge 使用 activation secret 拉取并激活。
- 校验 service token、证书链、SAN、serial 和 `pki status`。
- 预期：edge 在审批后可连接集群，但错误 secret 或重复激活均失败。

### PKI-009：管理员拒绝和申请过期

- 分别拒绝一个申请并等待另一个申请超过 `pending_ttl_s`。
- 预期：状态为 rejected/expired；不能继续审批、签发或激活；审计记录完整。

### PKI-010：管理员 HTTP/HTTPS 登录

- 使用浏览器分别访问 Admin HTTP 和 Admin HTTPS。
- 不安装任何浏览器客户端证书，只使用管理员用户名和密码。
- 校验登录、刷新、WebSocket、退出和 CSRF。
- 预期：两种 scheme 都能正常维持 session；HTTP 不发 HSTS，TLS 发 HSTS；cookie 名称按 scheme 区分。

### PKI-011：从任意节点管理

- 从 core-a、core-b、core-c 和 edge 的管理入口分别登录。
- 审批一条测试申请、查看 CRL 和读取 rotation 状态。
- 预期：授权管理员可执行相同操作；边缘节点不因本地无 CA 私钥而失去管理能力。

### PKI-012：普通用户和 NTRIP 用户

- 公网用户登录、获取 monitor ticket、连接 WebSocket。
- NTRIP 用户用用户名密码连接明文或 TLS 监听器。
- 预期：不要求浏览器客户端证书或 NTRIP 客户端证书。

### PKI-013：跨节点 Relay

- 源站连接 core-b，客户端连接 edge-1。
- 验证 edge-1 通过 mTLS Relay 从 core-b 拉取数据。
- 预期：Relay 身份来自节点证书；数据连续；无额外 Relay 证书。

### PKI-014：证书续期

- 使用测试 CA 生成接近 30 天续期窗口的节点证书，或执行 `pki renew --force`。
- 验证 `CURRENT` 原子切换、新私钥、新 serial、RCaster TLS 热加载和连接恢复。
- etcd 若通过 `LoadCredential` 启动，按 runbook 逐节点滚动重启 etcd。
- 预期：无证书/私钥混读，失败时回滚到旧版本；旧证书在重叠窗口内仍可使用。

### PKI-015：Issuer 故障切换

- 在签发过程中停止当前 Active Issuer。
- 等待 etcd lease 过期，让另一个 core 接管。
- 提交新的 edge 申请并审批。
- 预期：新 Issuer 完成签发，generation 和 trust bundle 保持一致；旧 Issuer 恢复后不会同时签发。

### PKI-016：吊销和 CRL

- Admin 吊销一个测试节点。
- 等待 Revocation 记录、签名 CRL 和本地 `client.crl` 收敛。
- 尝试用被吊销证书建立 Renewal/Relay 连接。
- 预期：新连接被拒绝；CRL 和审计可追踪。
- 附加检查：记录当前实现不会主动关闭所有已存在的 Relay/会话，因此验收必须验证新连接拒绝和重连拒绝，并把“立即踢掉全部活动连接”列为后续能力边界。

### PKI-017：Issuing CA 轮换

按顺序执行：

1. Admin 或 API `prepare`。
2. 在离线机用 Root CA 执行 `pki offline sign-issuing`。
3. 通过 Admin 导入新 Issuing CA 公开证书。
4. 通过离线安全介质把新 Issuing CA 私钥分发到三个 core。
5. 每台 core 执行 `pki rotation install`。
6. 发布同时包含旧/新 CA 的 trust bundle。
7. 激活新 generation。
8. 进入 drain 并保持旧 CA 重叠窗口。
9. 逐节点执行 `pki renew --force`，确认节点改用新 generation。
10. 执行 `pki rotation finalize`，保留 Root CA、移除旧 Issuing CA。

预期：

- 全程没有节点失去信任。
- 新旧 CA 重叠期间 Enrollment、Renewal 和 Relay 正常。
- 网页、etcd 和日志中看不到 CA 私钥。
- 当前实现只编排轮换状态，批量强制重签节点不是自动完成项；必须逐节点执行并留存证据。
- 一旦进入 Issuing/Draining 阶段，应完成收尾，不能依赖 abort 回退。

### PKI-018：NTRIP TLS 公网证书

- 从公网 CA 申请覆盖实际域名或 IP SAN 的证书。
- 执行 `pki ntrip import`，或在 Admin HTTPS 页面导入证书链和私钥。
- 使用真实 NTRIP 接收机连接 TLS 监听器并拉取数据。
- 预期：接收机无需关闭校验即可连接；数据量和 RTCM 帧持续增长。

### PKI-019：NTRIP TLS 拒绝用例

逐项尝试：

- 自签证书。
- 内部 CA 签发证书。
- 证书与私钥不匹配。
- SAN 不包含客户端实际使用的域名或 IP。
- 过期证书。
- 公网证书链不完整。

预期：全部在校验或握手阶段拒绝，不能覆盖上一份可用公网证书。

### PKI-020：edge 构建隔离

```bash
cargo build -p rcaster-app --no-default-features
target/debug/rcaster pki --help
```

预期：

- edge 构建不显示 `init`、`bootstrap-server`、`offline` 和 `rotation`。
- 二进制所在目录和配置目录没有 CA 私钥。
- `pki enroll`、`renew`、`status`、`ntrip import`、`root verify`、`etcd-flags` 仍可用。

### PKI-021：密钥和数据泄漏检查

- 检查 Git 跟踪文件、发布包、etcd value、审计日志、journal、错误响应和 HTTP API。
- 搜索 PEM 私钥标签、service token、bootstrap token、activation secret 和管理员密码。
- 检查私钥权限为 `0600`，所有节点证书目录不存在多版本混读。
- 预期：私钥不进入 etcd、Git、普通日志或网页响应；etcd 只保存证书、指纹、状态和一次性 secret 哈希。

### PKI-022：重启与灾备

- 重启每个 core 和 edge。
- 在保留 `CURRENT` 和 etcd 数据的前提下恢复一个节点。
- 丢失本地节点证书时重新走 Enrollment 审批。
- 预期：正常重启保持 ready；重新入群必须重新审批；旧证书按吊销/替换流程处理。

### 5.1 断线、重启与证书恢复专项

以下场景必须逐个执行。记录每次操作前后的 `caster_id`、证书 serial、
fingerprint、`CURRENT` 版本、Enrollment 请求 ID、CRL 版本和 ready 状态。

### PKI-023：有效证书短暂断线后恢复

- 节点处于 ACTIVE，本地节点证书仍有效。
- 断开 edge 到 Enrollment、Renewal、etcd、Coordinator 和 Relay 的公网路径
  5–10 分钟；NTRIP 客户端和源站连接会按超时规则断开。
- 恢复网络。
- 预期：
  - 节点继续使用原证书 serial/fingerprint；
  - 不生成新的 Enrollment 请求；
  - 不需要管理员重新审批；
  - 客户端和源站重新连接后节点恢复 ready；
  - 断线期间没有产生“自动续签成功”或“证书已恢复”的误导性审计。

### PKI-024：正常重启保留本地身份

- 在 `CURRENT`、证书、私钥和 trust bundle 完整的前提下执行
  `systemctl restart rcaster.service`。
- 同时执行一次操作系统重启。
- 预期：
  - `CURRENT` 指向的证书版本不变；
  - 不需要 Enrollment 或管理员审批；
  - etcd、Coordinator、Relay、Admin 和 Renewal 使用同一张证书恢复；
  - 业务连接按客户端重连规则恢复，不声称 NTRIP TCP 会话无缝迁移。

### PKI-025：本地证书目录丢失后重新入群

- 停止 edge，保留服务配置、trust bundle 和 Root pin。
- 备份后移走整个 `/var/lib/rcaster/pki/node/`，模拟重装系统、磁盘损坏或
  身份目录误删。
- 重新启动服务，或在启动前执行：

  ```bash
  rcaster pki enroll --config /etc/rcaster/caster.json
  ```

- 预期：
  - 原节点私钥不能从 etcd、Issuer 或 Admin 下载恢复；
  - edge 生成新私钥和新 CSR；
  - Admin 出现新的 pending 请求；
  - 管理员审批后获得新证书和新 serial；
  - 原证书状态按“替换”流程吊销或等待到期；
  - 新证书激活前节点不能连接 etcd、Coordinator 或 Relay。

### PKI-026：申请提交后、审批前断线

- 新建一个 edge 身份并向 Enrollment 提交申请。
- 在 Admin 尚未审批时断开 edge 网络，并终止 `pki enroll` 或
  `rcaster serve` 进程。
- 恢复网络后重新发起 Enrollment。
- 预期：
  - 旧请求保持 pending 或按 TTL 过期；
  - 旧 activation secret 不能再次使用；
  - 新进程生成新 CSR、新 activation secret 和新 request ID；
  - 管理员不能通过批准旧请求把证书交付给已经丢失 secret 的进程；
  - 审计中能区分两个请求，不能把旧请求误标为成功入群。

### PKI-027：管理员批准后、激活前断线

- 提交 edge 申请，并让管理员批准。
- 在 edge 拉取证书或调用 `/activate` 之前断开网络并终止进程。
- 恢复后重新申请。
- 预期：
  - 旧 activation secret 已丢失，旧请求不能被新进程接管；
  - 如果 Active Issuer 已生成旧证书，该 serial 必须进入吊销或明确失效
    流程，不能继续视为可用节点；
  - Admin 清理或保留旧请求时必须显示正确终态；
  - 新请求重新审批并签发；
  - 不允许复用旧私钥、旧 CSR 或旧 activation secret。

### PKI-028：离线超过证书有效期

- 使用测试 CA 生成一张较短有效期的 edge 证书，或通过测试时钟进入到期后
  场景。
- 在证书过期前断开 edge；保持离线直到证书过期。
- 恢复网络并尝试正常 Renewal。
- 预期：
  - 过期证书不能通过 Renewal mTLS；
  - 节点不得误报 ready；
  - 当前实现不会自动把“已有但已过期”的身份转成 Enrollment，因此必须
    由管理员审批新申请；
  - 重新 Enrollment 后生成新私钥、新证书和新 serial；
  - 监控和审计明确记录“过期后重新入群”，不能伪装成普通续期。

### PKI-029：吊销期间离线，恢复后重连

- edge 在线取得有效证书后离线。
- 管理员在 edge 离线期间吊销该节点。
- 等签名 CRL 同步到 core 和 edge 缓存路径。
- edge 恢复网络，尝试 Renewal、Relay 和 etcd 连接。
- 预期：
  - 被吊销证书的所有新连接被拒绝；
  - edge 不能通过自动重试恢复成 ACTIVE；
  - 只有管理员重新审批的新 Enrollment 才能恢复服务；
  - 旧 serial 和 CRL 记录永久保留到审计保留期。

### PKI-030：永久下线后旧节点误启动

- 将一个测试 edge 从 DNS/LB 摘除并执行正式吊销。
- 模拟运维误操作，用旧磁盘或旧镜像重新启动该节点。
- 预期：
  - 旧节点不能进入 ready，不能建立 source/session/Relay；
  - CRL 校验拒绝旧证书；
  - 告警包含 caster ID、serial 和来源；
  - 不因心跳恢复而自动清除吊销或重新批准。

### PKI-031：激活成功后本地落盘或激活请求失败

- 让 Enrollment 返回已签发证书，但模拟以下任一故障：
  - 本地磁盘写入失败；
  - 新版本目录不完整；
  - `/activate` 请求超时；
  - 激活响应在网络中断后丢失。
- 预期：
  - 新证书先完整写入临时版本；
  - 激活确认成功后才切换 `CURRENT`；
  - 激活失败时恢复上一份可用版本；
  - 不能留下证书与私钥不匹配、半新半旧或指向不存在目录的 `CURRENT`；
  - 若旧版本可用，节点继续使用旧证书；首次入群则保持未激活。

### PKI-032：`CURRENT` 损坏或证书材料不完整

- 分别模拟：
  - `CURRENT` 符号链接指向不存在目录；
  - 缺少 `node.key`；
  - 证书与私钥不匹配；
  - `CURRENT` 同时混入两个版本文件；
  - trust bundle 无法解析。
- 预期：
  - 启动失败并给出明确错误，不能降级到未验证材料；
  - 不自动生成新身份覆盖故障证据；
  - 保留损坏目录用于排查；
  - 管理员确认后通过受控 Enrollment 或备份恢复。

### PKI-033：同一 `caster_id` 重复申请

- 在 `caster_id=edge-01` 已 ACTIVE 的情况下，用另一台机器或新私钥再次
  提交 `edge-01` 的 Enrollment。
- 预期：
  - Admin 显示身份冲突和两个不同的公钥 fingerprint；
  - 默认不能同时存在两个 ACTIVE 的 `edge-01`；
  - 管理员必须选择拒绝，或执行显式“替换”；
  - 替换时旧证书 serial 进入吊销/CRL，旧节点不能继续建立新连接；
  - 新节点只有完成审批、签发和激活后才进入 ACTIVE。

### PKI-034：控制面短时不可用但本地证书有效

- 保持 edge 本地证书有效，临时停止全部 Active Issuer，或断开 edge 到
  etcd/Coordinator 的路径。
- 恢复 etcd、Coordinator 和 Issuer。
- 预期：
  - 节点不会因为 Issuer 短暂不可用而删除本地证书；
  - readiness 在依赖不健康时变为 false；
  - 依赖恢复后使用原证书重新连接；
  - 不生成重复 Enrollment；
  - 如果此时正好进入续期窗口，逐次重试 Renewal，且失败不覆盖旧材料。

### 5.2 断线恢复验收通过标准

- 原证书有效时：断线恢复不重签、不重复审批。
- 本地身份丢失时：只能通过新 Enrollment 获得新私钥和新证书，不能恢复
  etcd 中的旧私钥。
- 申请中断时：旧 activation secret 不能续用；新进程必须创建新请求。
- 证书过期时：不允许用过期证书续期，也不能静默恢复成 ready。
- 证书吊销时：任何重试都不能恢复旧证书。
- 永久退役时：必须主动吊销，不能只依赖关机或断网。
- 所有恢复路径必须保留旧 `CURRENT` 或明确标记失效，不能产生证书与私钥
  混用的半成品。

## 6. G3：外部兼容和安全验收

必须完成：

- 至少一种真实商用/常用 NTRIP 接收机或软件通过 NTRIP TLS 拉流。
- 真实公网域名或 IP 场景验证 Public HTTPS 和 NTRIP TLS 证书链。
- 浏览器分别从公网和内网访问 Admin HTTP/HTTPS。
- 管理员、API Token、service token 的权限边界测试。
- 三核心中任一节点故障时 etcd quorum、Issuer takeover 和 Relay 行为测试。
- 公网 edge 网络断开、恢复、重复申请和重装流程测试。
- 操作系统重启后 systemd、`LoadCredential`、文件权限和端口监听检查。
- 证据中不包含真实密码、私钥、token 或完整内部拓扑。

## 7. 上线前必过的安全与运维检查

- [ ] Root CA 私钥已离机，服务器上的临时副本已删除并记录交接。
- [ ] 三个 core 的 Issuing CA 私钥权限、备份和访问人已登记。
- [ ] edge 节点没有 CA 私钥、Issuer 命令或可写 CA 目录。
- [ ] `service_token` 只在受控本地文件，未进入 etcd/Git/日志。
- [ ] 管理员密码和 API Token 已更换示例值。
- [ ] Admin HTTP 仅在明确接受明文风险时启用；公网建议 HTTPS。
- [ ] Public HTTPS 和 NTRIP TLS 使用公网可信证书；自签/内部 CA 不可用于 NTRIP TLS。
- [ ] 节点证书、Issuing CA、Root CA、公网证书的到期告警已配置。
- [ ] 续期、吊销、CRL 同步和 CA 轮换 runbook 已演练。
- [ ] etcd 的 `LoadCredential`、服务用户、RBAC 和证书续期后滚动重启步骤已确认。
- [ ] 监控能显示证书到期时间、Issuer active、enrollment pending 和 CRL 更新时间。
- [ ] 回滚包、旧 trust bundle 和回滚命令可用。
- [ ] soak、V3 部署验收和外部兼容证据已归档到同一记录。

## 8. 回滚与停止条件

出现以下任一情况立即停止 V3 推广：

- 任意节点无法证明自己的 cluster/caster 身份。
- 同一时刻出现两个可写 Active Issuer。
- 节点证书续期后出现证书/私钥不匹配或连接中断无法恢复。
- 被吊销证书仍能建立新的 Renewal/Relay 连接。
- CA 轮换期间节点失去信任，或旧 CA 被过早删除。
- NTRIP TLS 接受自签、内部 CA、错误 SAN 或错误私钥。
- 私钥、Root key、service token 或 activation secret 出现在 etcd、Git、日志、网页响应或证据包。
- 公网 edge 申请无法审批，或审批后仍不能完成 etcd 自检。

回滚原则：

1. 停止继续扩容和新节点审批。
2. 保留当前 `CURRENT`、旧证书版本、trust bundle、CRL 和 etcd 状态。
3. 不删除任何证书或审计证据。
4. 仅在完成离线备份后，按 runbook 切回上一稳定版本。
5. 记录故障时间、影响节点、证书 generation/fingerprint 和恢复步骤。

## 9. 当前已知边界

以下项目不得在验收报告中写成“已完成生产验证”：

1. V3 已在真实三核心和两个 edge 上完成大部分内部 PKI 验收，但公网控制面
   端口当前不可用，且尚未在真实接收机上完成 NTRIP TLS 正向验证。
2. CA 轮换 API 负责状态编排，批量强制节点重签仍需逐节点执行 `pki renew --force`。
3. etcd 不直接读取 RCaster CRL；etcd RBAC/凭据吊销仍需运维流程配合。
4. `LoadCredential` systemd 配置和 etcd 独立服务用户仍需操作员落地，当前没有自动安装器。
5. Admin 吊销写入吊销状态和 CRL，但不会保证立即关闭所有已存在 Relay/会话。
6. Admin 导入 NTRIP 证书后，现有 TLS reload 轮询负责生效；验收需要测量实际生效时间。
7. `pki init` 会把 Root CA 私钥写到操作员指定的导出目录，必须人工转移到离线介质并删除服务器副本。
8. 公网 Admin、Public、WebSocket 和 Enrollment 已统一通过 Nginx 443 验收；
   Relay、Renewal 和 etcd 仍按要求只对集群节点开放，不能改为公网直连。
9. 真实公网 NTRIP TLS 接收机验证仍待完成。
10. 生产 DNS/LB、OCSP、滚动升级下的证书切换和灾备仍未完成外部验收。
11. 当前没有“本地已有证书但已过期时自动转回 Enrollment”的兜底；必须先由
    管理员审批新申请或补实现后再变更该行为。
12. Enrollment 的 activation secret 只存在于当前进程；申请或激活阶段断线、
    退出后不能恢复旧 secret，必须生成新请求。
13. 当前没有自动退役/自动吊销状态机。永久下线节点必须由管理员主动吊销，
    不能只依靠关机、断网或 etcd 心跳消失。

## 10. 最终判定

V3 只有同时满足以下条件，才可以标记为“可上线”：

- G0 soak 收口通过。
- G1 在冻结 V3 候选上全量通过。
- 第 5 节全部 P0 场景通过。
- G3 真实公网接收机和浏览器兼容通过。
- 数据泄漏检查、回滚演练和值班交接完成。
- 所有未处置问题均有明确风险接受人和截止时间。

未满足以上条件时，项目状态只能写“V3 代码已实施，待部署验收”，不能写“生产可用”。
