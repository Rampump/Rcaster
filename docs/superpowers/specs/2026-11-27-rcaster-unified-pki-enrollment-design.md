# RCaster 统一 PKI、节点入群与 NTRIP TLS 设计（v3 修订稿）

- 状态：已实施，待部署验收
- 版本：3.0.0（基于 2026-11-27 的 v2 评审修订）
- 日期：2026-11-27
- 代码基线：`963feeb`（工作区含未提交的 docs 变更）
- 适用版本：Rust 版 RCaster
- 设计范围：节点统一身份、核心节点建群、边缘节点自动入群、管理员认证与前端 TLS 模式、NTRIP TLS 证书导入、续期、CA 轮换、吊销
- 实施状态：已完成代码实施，workspace 测试通过
- 发布状态：未提交、未推送、未部署；不得标记为生产可用
- 验收入口：[`V3 测试与上线验收清单`](../../rcaster-v3-pki-acceptance-checklist.md)

> **上线门禁：** 当前冻结的 72 小时 soak 已完成并通过 G0，可以开始 V3 部署验收；V3 的三核心、公网边缘节点、真实 NTRIP TLS、续期、吊销、Issuer failover 和 CA 轮换验收全部通过前，不上线。

---

## 0. 修订说明：v1 评审结论与本次改动

本次修订基于对当前代码库的逐项核对，而不是只对 v1 文档做文字润色。v1 的总体方向正确，但有 **4 个会导致无法落地或直接出故障的硬冲突**，以及 **8 个关键流程缺口**。

### 0.1 v1 与现有代码的硬冲突（P0，不改则功能不成立）

| # | 冲突 | 代码位置 | 后果 | 本次修订 |
|---|---|---|---|---|
| C1 | v1 要求「管理员不要求客户端证书」，但集群模式下 Admin 监听强制 mTLS | `crates/rcaster-app/src/main.rs:701`、`:744-806`、`crates/rcaster-service/src/admin.rs:212-260` | 管理员浏览器必须装客户端证书，与需求直接矛盾 | Admin 使用密码登录；HTTPS 监听只校验服务器证书，不校验浏览器客户端证书 |
| C2 | v1 要求「允许 HTTP 管理端」，但配置校验强制 Admin 必须有 TLS | `crates/rcaster-app/src/config.rs:524-531`、`:559-561`；`main.rs:446-476` | `admin_bind` 不配 TLS 直接启动失败 | 新增 `admin_plain_bind` / `public_plain_bind` 双监听模型，保留旧字段语义 |
| C3 | 登录 Cookie 硬编码 `Secure`，HTTP 下浏览器会直接丢弃会话 | `admin.rs:421`、`:689`；`public.rs:490-492`、`:528-530`、`:609`、`:862` | HTTP 模式「能登录、立刻掉线」，属功能性故障 | Cookie 属性按连接是否 TLS 动态生成 |
| C4 | HSTS 与 WebSocket Origin 硬编码只认 HTTPS | `admin.rs:4103`、`:4123`；`public.rs:1372`、`:1416`；`web_security.rs:8` | HTTP 下浏览器被 HSTS 锁死；HTTP 下 WS 全部被拒 | HSTS 仅 TLS 响应发送；Origin 校验接受当前 scheme |

### 0.2 v1 的流程缺口（P1，会导致实施中返工）

| # | 缺口 | 本次修订 |
|---|---|---|
| G1 | 边缘节点轮询取证书无认证，知道 `request_id` 即可拿走证书和 activation token | 改为「节点自选 activation secret，服务端只存哈希」，轮询必须出示 secret（§9.4） |
| G2 | Issuing CA 轮换把「离线 Root 签名」混在一条在线流程里，管理员点一下就「完成轮换」是不可能的 | 拆成 prepare → offline sign → import(仅公开证书) → activate 四段状态机（§12） |
| G3 | 假设核心节点必须是 etcd Raft member，但 etcd 在 RCaster 之外部署（`compose.yaml`、`deploy/` 无 etcd unit） | `core` 定义为 RCaster 角色，只要求是 etcd client；etcd 成员可同机可独立（§8.1） |
| G4 | 只定义了「3 核心」，单机与 1→3 扩容无路径 | 新增 `single` / `ha3` / `expand` 三种建群模板（§8） |
| G5 | 没有节点退役、重装、换硬件流程；`REVOKED` 被当成退役用 | 新增 `RETIRED` / `ORPHAN` 状态与退役流程（§10、§16） |
| G6 | 续期阈值表自相矛盾（30 天续期成功后，14/7/1 天告警永远不会触发） | 改为「30 天续期 + 失败后 14/7/1 天告警阶梯」（§11） |
| G7 | 未说明节点证书写入目录在 `ProtectSystem=strict` 下不可写 | 身份目录迁到 `/var/lib/rcaster/pki`（`StateDirectory` 已放行），`/etc` 只读（§21.2） |
| G8 | NTRIP TLS 未说明「公网链校验」在依赖里怎么实现 | 明确用 `webpki-roots`（已在依赖树中）+ rustls 校验器，给出 10 条校验的可执行顺序（§7.4） |

### 0.3 本次新增的决策（ADR）

| 编号 | 决策 | 理由 |
|---|---|---|
| ADR-1 | 每节点 **1 张** 内部证书，全集群 **至多 1 张** 公网证书，共 `N+1` 张叶子证书 | 直接满足「证书直接复用，不要生成一堆」；任何第二张同用途证书视为配置错误并被拒绝 |
| ADR-2 | 内部 CA 拆 Root（离线）/ Issuing（在线，仅 core） | 保留 v1 正确结论，但补上「私钥分发只走离线介质」的完整操作序列 |
| ADR-3 | Issuing CA 私钥固定为三个核心节点三副本 | 与已确认方案一致；删除 `sealed` 分支，减少处理密钥解封、冷备和另一套故障流程的复杂度 |
| ADR-4 | Enrollment 用独立端口 + 明确 `with_no_client_auth` | 未入群节点没有证书，不能走 Admin 的 mTLS 监听 |
| ADR-5 | NTRIP TLS 私钥默认 **不** 经集群分发 | 减少私钥扩散面；分发改为可选项，默认走配置管理/本地文件 |
| ADR-6 | 管理端 HTTP 采用「双监听」而非「同端口协议探测」 | 同端口 HTTP/HTTPS 混跑需要首字节嗅探，错误面大、难以测试；双监听可完全复用现有 accept 循环 |
| ADR-7 | `pki` 始终位于配置顶层；集群连接参数继续放在 `cluster` | 消除单机、三核心和边缘节点示例中的配置位置分裂 |
| ADR-8 | `CURRENT` 是原子切换的目录符号链接 | etcd、updater 和 RCaster 都能通过固定路径读到同一版本材料，不会读到半新半旧文件 |
| ADR-9 | NTRIP TLS 公网链校验不可关闭 | 满足接收机兼容要求，不再保留生产环境自签绕过 |
| ADR-10 | 外部 etcd 通过 systemd `LoadCredential` 读取节点私钥 | 源私钥继续保持 `0600 rcaster:rcaster`，etcd 在启动时由 systemd 注入独立临时凭据 |

### 0.4 v2 评审结论与 v3 修正

v2 的方向可以保留，但存在 4 个会直接导致启动或续期失败的问题，以及 4 个流程缺口。v3 已全部修正：

| v2 问题 | v3 修正 |
|---|---|
| 双监听示例使用相同端口，配置无法启动 | Admin HTTP/HTTPS、Public HTTP/HTTPS 使用不同端口；校验通配地址与具体地址的端口重叠 |
| `CURRENT` 同时被写成文本指针和目录路径 | 统一为原子替换的目录符号链接，稳定路径为 `CURRENT/node.crt` 等 |
| `/etc` 只读，但证书导入、trust bundle 和 CA 材料需要在线更新 | 所有可变 PKI 材料迁移到 `/var/lib/rcaster/pki`，`/etc` 只保留配置和公开 pin |
| `0600 rcaster` 私钥无法被独立 etcd 用户读取 | systemd `LoadCredential` 为 etcd 注入临时的同证书凭据；容器或无 systemd 环境使用受控副本 |
| `pki` 配置位置在顶层与 `cluster` 之间不一致 | 统一为顶层 `pki` |
| NTRIP TLS 允许关闭公网信任校验 | 删除运行时绕过，自签和内部 CA 证书在所有构建模式下都拒绝 |
| “管理员从任意节点登录”没有定义 PKI 命令转发 | 增加任意节点管理请求路由和 Active Issuer 内部 mTLS 接口 |
| `ISSUED` 被错误描述为无法连接 etcd | 明确 `ISSUED` 已能完成 etcd 自检，但未 `ACTIVE` 前不能参与 Coordinator/Relay 数据路由 |

v3 同时删除了两项不必要的复杂度：

- 删除 `sealed` Issuing CA 模式，固定为三个 core 节点三副本。
- 删除管理员浏览器客户端证书的 `optional` / `required` 模式。管理员认证只使用用户名和密码；节点间仍使用 mTLS。

### 0.5 实施落地补充

代码实施阶段在 v3 设计基础上确定了以下具体落地细节：

- 每集群额外生成一个 `service_token_file`，仅保存在本地受保护文件；边缘节点通过 Enrollment HTTPS 自动取得，不进入 etcd。
- 初始三核心使用独立 bootstrap token 文件，第一台核心可运行 `rcaster pki bootstrap-server` 完成 etcd 建群前的本地签发。
- 节点续期使用独立 `pki.renew.bind` 与 `pki.renew.urls`，服务端强制 mTLS 和 CRL，CLI 支持 `pki renew --force`。
- 吊销记录写入 etcd，Active Issuer 生成签名 CRL 并同步到本地 `client.crl`。
- Issuing CA 轮换使用 etcd 持久化状态机，并提供：
  - `pki offline sign-issuing`
  - `pki rotation install`
  - `pki rotation finalize`
- 边缘构建使用 Cargo `--no-default-features`，不编译 `pki init`、`bootstrap-server`、`offline`、`rotation` 等 Issuer 命令。

---

## 1. 代码审计：证书相关现状盘点

### 1.1 已经具备的能力（可直接复用，避免重复造轮子）

| 能力 | 位置 | 复用方式 |
|---|---|---|
| 可重载 TLS 服务端配置（含多 CA、多 CRL、OCSP） | `tls_reload.rs:126-373`、`877-945` | 节点证书续期后自动热加载；多 CA 并存天然支持 CA 轮换重叠期 |
| 私钥权限强校验（group/other 可读即拒绝） | `tls_reload.rs:852-875` | PKI 材料加载统一走该校验 |
| 原子替换失败时保留旧配置 | `tls_reload.rs:1040-1053` | 续期写坏的证书不会导致断服 |
| etcd 客户端 TLS 凭据热重载（按指纹变化） | `etcd_reload.rs:98-142` | 节点证书续期后 etcd 客户端自动切换，无需重启 |
| mTLS 客户端/服务端（Coordinator、Relay、Admin） | `coordinator_grpc.rs:242-262`、`relay_grpc.rs:64-80` | 统一身份只需换 PEM 来源 |
| 服务令牌 + 集群 ID 访问策略 | `coordinator_grpc.rs:129-208` | 与证书身份叠加，不冲突 |
| 管理员密码登录、Argon2、限流、会话、CSRF、API Token | `admin_auth.rs` | PKI 页面复用同一套鉴权 |
| 审计 JSONL（request_id/actor/ip/action/target/result） | `audit.rs:25-35` | PKI 操作写入同一审计流 |
| 证书过期分级告警（30/14/7/0 天） | `tls_reload.rs:457-494` | 续期告警阶梯与之对齐 |
| CRL 客户端校验 | `tls_reload.rs:907-932` | 吊销落地的主要机制 |

### 1.2 关键缺陷与风险（按严重度）

| 级别 | 发现 | 位置 | 影响 |
|---|---|---|---|
| P0 | 集群模式 Admin 强制客户端证书 | `main.rs:701`、`admin.rs:212` | 与「管理员不用浏览器证书」冲突 |
| P0 | `admin_bind`/`public_bind` 必须有 TLS | `config.rs:524`、`:559` | 与「前端不强制 HTTPS」冲突 |
| P0 | Cookie 恒为 `Secure` | `admin.rs:421`、`public.rs:490` 等 6 处 | HTTP 登录不可用 |
| P0 | HSTS 恒发送 | `admin.rs:4103`、`public.rs:1372` | HTTP 被浏览器强制升级，页面打不开 |
| P1 | WS Origin 只接受 `https://host` | `web_security.rs:8` | HTTP 模式实时监控全挂 |
| P1 | 全局单一 `server_name` 同时用于 Coordinator 与 Relay | `config.rs:295`、`relay_grpc.rs:72`、`relay.rs:213` | 依赖通配符 SAN 才能连通，等于放弃「按节点身份校验」，任何持证节点可冒充任意 relay 目标 |
| P1 | gRPC 服务端不读取对端证书身份 | `coordinator_mtls_server.rs:145-188` | 「URI SAN 绑定 cluster/role/caster」在设计里写了但代码没有落点 |
| P1 | 身份目录若放 `/etc/rcaster/pki` 则不可写 | `deploy/systemd/rcaster.service:22`（`ReadWritePaths` 仅 `/var/lib/rcaster`、`/var/log/rcaster`）、`:27`（`ProtectSystem=strict`） | 自动续期写入失败，续期功能整体失效 |
| P1 | 会话默认拿到全部 scope，Token 白名单不含 PKI scope | `admin_auth.rs:537-545`、`:374-388` | 新增 `cluster:pki` 后 API Token 无法授予；「最小权限」形同虚设 |
| P2 | 健康指标只上报公网监听证书过期 | `health.rs:97`、`admin.rs:2658` | 节点证书过期在监控上看不见 |
| P2 | 无「已加载 CA 指纹」上报 | — | 无法判断 trust bundle 是否全集群收敛，CA 轮换只能盲等 |
| P2 | 无 etcd 写入的私钥防呆 | — | 需要在数据层加断言，防止未来误写 |
| P2 | `tls_certificate` 被 NTRIP TLS / Public / Standalone Admin 三处共用，但无「必须公网可信」校验 | `main.rs:446-476`、`:919-931` | 自签证书可直接用于 NTRIP TLS，接收机验证失败 |

### 1.3 与部署现实的偏差

- etcd 是**外部依赖**（`compose.yaml` 单节点、部署指南 §6.3 要求 3 成员），RCaster 不管理 etcd 生命周期。v1 第 13.4 节「用节点证书启动 etcd」只有操作员配合才成立，因此本次设计提供 `rcaster pki etcd-flags` 渲染命令，把「生成材料」与「启动 etcd」解耦。
- `rcaster-updater` 是独立 systemd 单元（`Conflicts=rcaster-updater.service`），有自己的 `etcd_tls` 配置。节点证书续期后必须让它指向同一份 `CURRENT` 符号链接，否则升级进程会先掉线。
- 部署指南已经用「内部通配符 SAN + 统一 `server_name`」规避多名字问题，这恰好证明 P1 的「身份绑定缺失」是现实存在的妥协，本次设计要把它纠正为「按目标主机名校验 + URI SAN 绑定」。

---

## 2. 目标与非目标

### 2.1 目标

1. 每台节点只有 **一组** 内部身份材料，被 etcd、Coordinator、Relay、Enrollment、Admin 全部复用。
2. 全集群最多 **一张** 公网证书，被 NTRIP TLS 和公网 HTTPS 复用；Cluster 管理 HTTPS 复用节点内部证书。
3. Root CA 私钥离线；Issuing CA 私钥只在 core 节点本地文件存在，分发只走本地/加密离线介质。
4. 管理员可以在网页完成：审批、拒绝、吊销、续期、CA 轮换的**编排**；永远不能读取、导出、下载任何 CA 私钥。
5. 管理员与普通用户只用用户名密码登录，不要求浏览器客户端证书，不强制 HTTPS。
6. NTRIP TLS 只接受公网可信证书，接受后端/管理员导入，拒绝自签与内部 CA。
7. 首个集群有可照抄的完整配置与命令序列；后续节点加入集群零 token、管理员一键批准后自动取得证书。
8. 私钥不进入 etcd、Git、普通日志、普通备份、管理 API 响应。

### 2.2 非目标

- 不集成 Vault / KMS / HSM。
- 不依赖系统 OpenSSL 与 shell 证书脚本（离线签名也用 `rcaster` 自身子命令）。
- 不用浏览器客户端证书做管理员认证。
- 不把内部 CA 或内部节点证书用于 NTRIP TLS。
- 不改变 NTRIP 协议认证语义，不重构数据面。
- 不实现跨集群联邦、不实现多 Root CA 信任合并。

---

## 3. 安全边界（不可协商）

1. 管理员可触发 CA 轮换、审批、续期、吊销，但**任何 API 都不返回私钥**，包括 base64、PEM、加密包、备份包。
2. Root CA 私钥只在两处出现：离线介质、执行离线签名的机器内存/临时文件。集群节点上不存在。
3. Issuing CA 私钥只通过本地文件或加密离线介质进入三个 core 节点，源文件权限 `0600`，属主为 RCaster 服务账户。
4. 任何 core 节点被完全攻破，视为该代 Issuing CA 泄漏，必须走紧急轮换。
5. 边缘节点永不持有 CA 私钥，构建产物中不包含 Issuer 子命令。
6. NTRIP TLS 私钥不经普通 HTTP 传输；默认不经集群分发。
7. `PENDING` 状态的节点无法连接 etcd、Coordinator、Relay（因为它还没有证书）。
8. 私钥材料目录权限必须是 `0700`，源私钥文件 `0600`，且必须位于 `/var/lib/rcaster` 内。
9. etcd 由独立用户运行时，只能通过 systemd `LoadCredential` 或受控凭据副本读取同一张节点证书，不能放宽 RCaster 源私钥权限。
10. 管理员浏览器客户端证书在 v3 中不受支持；管理员登录只使用用户名和密码。
11. NTRIP TLS 公网信任校验不存在运行时关闭开关。

---

## 4. 证书体系

### 4.1 信任域

| 域 | 内容 | 用途 | 客户端是否需预置 |
|---|---|---|---|
| 内部 PKI | Root CA → Issuing CA → 节点叶证书 | etcd、Coordinator、Relay、Enrollment、Admin HTTPS | 安装包内置 Root CA 公钥 + 指纹 pin |
| 公网 TLS | 公网 CA → 单张多 SAN 证书 | NTRIP TLS、Public HTTPS | 接收机/浏览器自带根 |

两个域严格隔离：内部签发器拒绝为公网域名签发；NTRIP 导入校验拒绝内部 CA 链。

Cluster 模式的 `admin_bind` 复用本节点内部节点证书。管理员设备如果不信任内部 Root CA，可以不使用 HTTPS，或在前方使用 VPN/反向代理。反向代理的公网证书不属于 RCaster 节点身份。

### 4.2 证书清单（ADR-1）

| 类型 | 数量 | 有效期 | 私钥位置 |
|---|---:|---:|---|
| Root CA | 1 / 集群 | 20 年 | 仅离线介质 |
| Issuing CA | 1 / 代 | 2 年（1 年轮换） | 三个 core 节点本地各一份 |
| 节点叶证书 | 1 / 节点 | 90 天 | 节点本地 `0600` |
| 公网证书 | 0 或 1 / 集群 | 由公网 CA 决定 | 各节点本地文件（同内容） |

**硬性约束**：`N` 个节点 + 至多 1 张公网证书。配置校验阶段若发现「同一用途出现第二张不同证书」，启动失败并给出明确错误。这条是本设计对「不要生成一堆证书」的代码级保证。

### 4.3 节点证书内容

| 字段 | 值 | 校验方 |
|---|---|---|
| Subject CN | `rcaster/<cluster-id>/<caster-id>` | 人读 |
| DNS SAN | 该节点所有可达主机名（含 enrollment 端点名） | TLS 客户端（按目标主机名） |
| IP SAN | 所有监听 IP、内网 IP、已确认公网 IP | TLS 客户端（按目标 IP） |
| URI SAN | `spiffe://rcaster/<cluster-id>/<role>/<caster-id>` | RCaster 服务端策略 |
| Key Usage | `digitalSignature` | rustls |
| EKU | `serverAuth`、`clientAuth` | rustls |
| Basic Constraints | `CA=false` | rustls |
| Serial | 128 位随机正整数 | CRL |
| 签名算法 | ECDSA P-256 + SHA-256 | — |
| `not_before` | 签发时间 − 5 分钟（容忍时钟漂移） | rustls |
| 扩展 | `1.3.6.1.4.1.<pen>.1` = `{cluster,role,caster_id,generation}`（便于审计，非必需） | 自定义 |

**私钥格式**：PKCS#8 DER/PEM，ECDSA P-256。与 ring/rustls 零适配成本。

### 4.4 身份校验（必须落到代码，不只是文档）

服务端在 mTLS 握手中除链校验外，还必须：

1. 解析对端叶证书 URI SAN，取出 `cluster_id`、`role`、`caster_id`。
2. `cluster_id` 必须等于本地配置，否则拒绝（`UNAUTHENTICATED`）。
3. Admin 浏览器不走节点 mTLS，管理员身份由用户名、密码和会话校验。
4. 其余服务按访问矩阵校验 `role`：

| 服务 | 允许的调用方 role |
|---|---|
| etcd（client 认证） | core、edge |
| Coordinator（admission） | core、edge |
| Relay（拉流） | core、edge |
| Enrollment（提交申请） | 无证书（独立监听，见 §9.3） |
| Admin PKI 内部转发 | core、edge；同时必须携带有效管理员会话和高风险操作授权 |
| PKI 签发（Issuer 间） | 仅 core |

5. `caster_id` 与请求中声明的 owner 一致；Relay 拉流时必须校验 `caster_id == route.owner_caster_id`。
6. 证书未过期、未在 CRL 中。

实现落点：tonic 侧从 `TlsStream` 取 peer 证书（`tonic::transport::server::TlsConnectInfo`），封装成 `PeerIdentity` 注入 request extensions；`AdmissionAccessPolicy::authorize` 增加证书维度校验，保留现有 service token 作为第二因子（双因子，不替换）。

### 4.5 为什么不再用「统一 `server_name`」

现状：`coordinator_tls.server_name` 一个值同时用于 Coordinator 和所有 Relay 目标，配合通配符证书才能连通。副作用是任何持证节点都能通过任意目标的名字校验，节点身份形同虚设。

修订后：

- 连接 Coordinator：校验名 = `coordinator_endpoint` 的 host。
- 连接 Relay：校验名 = `relay_endpoint` 的 host（来自 etcd 路由，属于目标节点自己声明）。
- `server_name` 字段保留为**可选覆盖**，仅在「目标用 IP 但证书只有 DNS 名」这类特殊场景使用，使用时打印告警。
- 校验名与实际路由 host 不一致时，额外校验 `caster_id`，防止路由被恶意节点伪造。

---

## 5. CA 私钥生命周期

### 5.1 Root CA

生成（仅一次，在 core-01）：

1. `rcaster pki init --profile ha3` 交互式收集 cluster_id、core 列表、SAN，生成 Root CA 密钥对。
2. 操作员先挂载一个已加密的离线介质（LUKS、VeraCrypt、BitLocker 或同等机制）。
3. 将 Root CA 私钥和公开证书导出到介质目录：`rcaster pki root export --out /media/encrypted/root-ca`。
4. 导出目录包含 `root-ca.key`、`root-ca.crt` 和 `metadata.json`，不引入 RCaster 私有加密文件格式。
5. 回读校验：`rcaster pki root verify /media/encrypted/root-ca` 必须输出与内存一致的 SPKI 指纹。
6. 校验通过后擦除内存并删除服务器上的 Root 私钥临时文件。
7. 打印 Root CA 指纹，写入安装包 `pin-root.txt`。

离线介质必须启用磁盘级或容器级加密。RCaster 不再实现私有加密容器，也不保存口令。Root CA 私钥本身使用标准 PKCS#8 PEM/DER。

Root CA 只在两种操作中使用：签发 Issuing CA、吊销 Issuing CA。全部通过离线子命令完成，二进制不发起任何网络请求：

```bash
rcaster pki offline sign-issuing \
  --root-key /media/encrypted/root-ca/root-ca.key \
  --root-cert /media/encrypted/root-ca/root-ca.crt \
  --csr /media/encrypted/issuing-ca-2/issuing-ca-2.csr \
  --generation 2 \
  --out /media/encrypted/issuing-ca-2/issuing-ca-2.crt
```

### 5.2 Issuing CA 私钥副本

Issuing CA 私钥固定保存在三个核心节点，不提供 `sealed` 模式：

- 三个节点各保存同一代 Issuing CA 私钥。
- Active Issuer 故障后，其它核心节点可直接参与 lease 选举。
- 分发只通过加密离线介质完成。
- 不通过 etcd、管理网页或自动网络同步传送 CA 私钥。

配置：

```json
"issuer": {
  "enabled": true,
  "certificate_file": "/var/lib/rcaster/pki/issuing-ca/1.crt",
  "key_file": "/var/lib/rcaster/pki/issuing-ca/1.key",
  "generation": 1
}
```

### 5.3 节点私钥

- 在节点本地生成（`ring` ECDSA P-256），不离开节点。
- 续期重新生成密钥对，不复用旧私钥（前向安全）。
- 材料写入 `/var/lib/rcaster/pki/node/versions/...`，`fsync` 后再原子切换 `CURRENT` 符号链接（§9.6）。
- etcd 使用 systemd `LoadCredential` 读取同一张节点证书，不移除源私钥的 `0600` 权限（§8.2）。

### 5.4 NTRIP TLS 私钥

- 来源：公网 CA 或证书服务商。
- 导入通道：管理员 HTTPS 页面（仅在 `admin` 为 HTTPS 时）、`rcaster pki ntrip import` 本地命令、配置管理工具投放。
- 存储：`/var/lib/rcaster/pki/public/private-key.pem`，每节点本地 `0600`，同一份内容。
- 默认不经集群分发（ADR-5）。

---

## 6. 管理员与前端 TLS 模式

### 6.1 认证方式（不变的部分）

用户名 + Argon2 密码 + 失败限流 + 服务端会话 + CSRF + `auth_version` 检查 + 可选 TOTP。管理员**不需要**浏览器客户端证书，也不需要导入内部 CA。

### 6.2 双监听模型（ADR-6）

v1 用 `tls_mode = off|optional|required` 表达，但现有代码是「一个 bind = 一个 TLS accept 循环」，同端口混跑需要首字节嗅探，成本和风险都不划算。改为：

| 字段 | 语义 |
|---|---|
| `admin_bind` | HTTPS 监听（保留旧字段，语义不变） |
| `admin_plain_bind` | 新增，HTTP 监听 |

Admin HTTPS 只使用服务器证书验证站点身份，不校验浏览器客户端证书。管理员身份完全由用户名、密码、会话、登录限流、CSRF 和可选 TOTP 决定。

组合语义：

| 配置 | 效果 |
|---|---|
| 只配 `admin_bind` | 纯 HTTPS（兼容现状） |
| 只配 `admin_plain_bind` | 纯 HTTP（用户要求的「不强制 HTTPS」） |
| 都配 | HTTP + HTTPS 双入口 |
| 都不配 | 无管理端 |

`public_bind` / `public_plain_bind` 同理。

**推荐端口**：`admin_plain_bind` 使用 `5758`，`admin_bind` 使用 `5759`。两个监听必须使用不同端口；`0.0.0.0:5758` 与 `127.0.0.1:5758` 也算冲突。文档与安装向导必须显式提示明文风险。

### 6.3 适配矩阵（实现时必须逐项覆盖）

| 项 | HTTPS | HTTP |
|---|---|---|
| Cookie `Secure` | 加 | **不加** |
| Cookie `HttpOnly` / `SameSite=Strict` | 加 | 加 |
| HSTS 响应头 | 发 | **不发** |
| WS Origin 校验 | 接受 `https://<host>` | 接受 `http://<host>` |
| 混合内容/绝对 URL | 相对路径 | 相对路径 |
| 审计 `scheme` 字段 | `https` | `http` |
| 状态页风险横幅 | 无 | 「明文管理连接」 |

补充细节：

- `SameSite=Strict` 在 http 与 https 之间被视为跨站，双入口下若用户在 http 登录后跳到 https，会话会丢。做法：登录后不自动跳转；双入口各自使用独立 Cookie 名（`rcaster_admin_session` / `rcaster_admin_session_tls`）。
- Cookie 名按入口区分后，退出登录需同时清理两个名字。
- HTTP 模式下 `Secure` 缺失会被浏览器接受，但 HTTP 与 HTTPS 同名 Cookie 会互相覆盖，这正是必须区分命名的原因。

### 6.4 明文风险补偿（必须随文档交付）

HTTP 管理端意味着密码、会话、PKI 审批操作全部明文过网。强制要求：

1. 首次启动若存在 `admin_plain_bind` 且绑定非环回地址，日志打印 `WARN plaintext admin listener exposed on <bind>`。
2. 管理页顶部常驻黄色横幅，链接到风险说明。
3. 高风险 PKI 操作（轮换、吊销、导入）在 HTTP 下要求二次确认 + 输入用户名，并在审计中标记 `insecure_transport: true`。
4. 文档给出三种补偿方案：内网/专线、VPN、反代 TLS 终结（此时 `admin_plain_bind` 只听 `127.0.0.1`，由反代加 HTTPS）。
5. 提供 `admin_trusted_proxies` + `X-Forwarded-Proto` 支持，让反代场景能正确生成 `Secure` Cookie 与 HSTS。

### 6.5 任意节点管理请求路由

管理员可以从任意节点登录，账户、会话和 auth version 继续通过 etcd 共享。

- 只读状态、审批、拒绝、退役和吊销请求可以在接收节点校验会话后写入 etcd。
- 需要 Issuing CA 本地私钥的操作必须转发给 Active Issuer。
- 转发使用节点 mTLS，目标接口只接受已经获得管理员授权的请求。
- 边缘节点没有 CA 私钥，只充当管理入口和转发节点。
- 转发请求必须携带原始 `session_id`、`reauth_grant`、actor 和来源 caster ID。
- Active Issuer 再次校验管理员会话、scope 和 mTLS 调用方身份。
- 审计记录 `via_caster_id` 和 `issuer_caster_id`。

内部 mTLS 接口建议使用：

```text
POST /cluster/v1/pki/issuer/rotate/prepare
POST /cluster/v1/pki/issuer/rotate/publish
POST /cluster/v1/pki/issuer/rotate/activate
POST /cluster/v1/pki/issuer/rotate/finalize
POST /cluster/v1/pki/issuer/ntrip-tls/distribute
```

这些内部路径接受 `role=core` 和 `role=edge` 的 mTLS 调用方，但只有 Active Issuer 会执行本地 CA 操作。管理员从边缘节点发起时，由该边缘节点通过 mTLS 转交给 Active Issuer；被攻破的边缘节点可能看到管理员明文密码和会话，这是允许 HTTP 与任意节点登录的已知风险，必须记录审计告警。

---

## 7. NTRIP TLS 证书

### 7.1 约束

- 必须能被他方接收机（Trimble/Leica/Septentrio/华测等）验证 → 必须公网可信链。
- 自签证书一律拒绝：接收机不会安装你的内部根，握手必然失败，且失败现场在客户侧，排查成本极高。
- 不要求 NTRIP 客户端证书。

### 7.2 配置（复用现有字段，不新增第二套）

```json
{
  "tls_bind": "0.0.0.0:2102",
  "tls_certificate": "/var/lib/rcaster/pki/public/fullchain.pem",
  "tls_private_key": "/var/lib/rcaster/pki/public/private-key.pem",
  "tls_expected_names": ["ntrip.example.com", "caster.example.net"]
}
```

`tls_certificate` 同时被 NTRIP TLS、`public_bind` 和没有内部节点身份的 Standalone `admin_bind` 使用。Cluster 模式 `admin_bind` 优先使用本节点内部节点证书，避免再维护一套 Admin 证书。

NTRIP TLS 的公网链校验不可关闭，不存在 `tls_require_public_trust=false` 的生产配置。自签证书、内部 CA 证书和无法验证到公网根的证书链一律拒绝导入和启动。自动化测试可以使用编译期测试信任根，测试根不得出现在发布构建中。

### 7.3 导入接口

| 通道 | 允许 | 条件 |
|---|---|---|
| `POST /admin/v1/pki/ntrip-tls/import` | 管理员网页上传 PEM | 仅 HTTPS 入口；要求 `cluster:pki` scope + 二次认证；`Content-Type: application/x-pem-bundle` |
| `rcaster pki ntrip import --cert --key` | 本地命令 | 读取文件、校验、原子落盘 |
| 配置管理投放 | 运维直接放文件 | 启动时校验 |

禁止：HTTP 上传私钥、从网页下载私钥、从 etcd 读私钥、用内部 CA 签发 NTRIP 证书。

上传响应只返回：`fingerprint`、`san`、`not_after`、`key_match: true`。不回显任何私钥片段。

### 7.4 导入校验（10 条，按顺序短路）

1. 解析 PEM：叶证书 + 可选中间链 + 私钥（PKCS#8 / SEC1 / PKCS#1 均接受）。
2. 私钥与叶证书公钥匹配（SPKI 比对）。
3. 叶证书 `not_before ≤ now+300s` 且 `not_after > now + 7 天`（拒绝即将过期，避免导入完立刻告警）。
4. Basic Constraints 存在且 `CA=false`。
5. EKU 含 `serverAuth`。
6. 非自签：`issuer != subject`，且用自身公钥验证签名失败（自签会成功 → 拒绝）。
7. 链验证到公网根：用 `webpki-roots` 构建 `RootCertStore`，`rustls::client::WebPkiServerVerifier` 对叶+中间链做 `verify_server_cert`（`ServerName` 取每个 `expected_names`）。
8. 拒绝内部 CA 链：叶/中间证书的 issuer 不得落在内部 trust bundle 内，SPKI 不得等于内部 Root/Issuing CA。
9. SAN 覆盖全部 `tls_expected_names`（DNS 或 IP 精确匹配，不接受只有 CN 的老式证书）。
10. 私钥文件权限 `0600`（Web 上传路径由服务端以 `0600` 创建到 `/var/lib/rcaster/pki/public`）。

依赖说明：`webpki-roots` 已在 `Cargo.lock`（ureq 的传递依赖，见 `Cargo.lock:2144`），提升为直接依赖即可，不引入新的下载与审计成本。

### 7.5 分发策略（ADR-5）

| 模式 | 行为 | 建议 |
|---|---|---|
| `local`（默认） | 各节点本地文件，由配置管理/镜像投放 | 生产默认 |
| `mtls` | 管理员导入后，经已 ACTIVE 节点的 mTLS 通道下发到目标节点 | 仅在节点数多、运维通道受限时启用 |

`mtls` 模式约束：

- 只在目标节点 `ACTIVE` 时下发。
- 私钥包只在内存与目标节点磁盘存在，etcd 只存 `fingerprint`/`san`/`not_after`/`distribution_state`。
- 分发使用独立的短时令牌，绑定目标 `caster_id` 与证书指纹，5 分钟失效。
- 审计记录 `pki.ntrip_tls.distribute`，含发起人、目标、指纹。

### 7.6 接收机兼容性决策树

```text
客户端用域名连接？
├── 是 → 证书 SAN 必须含该域名 → 可用 NTRIP TLS
└── 否（用 IP）
    ├── 公网 CA 已签发该 IP（极少）→ 可用
    └── 未签发 → 只能走明文 NTRIP（2101），不要用自签凑合
```

文档必须写清：**用 IP 直连 + TLS 是常见错误配置**。RCaster 同时保留明文端口，正是为此场景准备。

---

## 8. 首次建群

### 8.1 角色定义（G3）

`core` 是 **RCaster 角色**，不是 etcd 成员身份。要求：

- 运行 `rcaster serve`，且 `pki.role = "core"`。
- 是 etcd 的 TLS 客户端（有节点证书）。
- 持有本地 Issuing CA 私钥。
- 参与 `issuer/active` lease 选举。

etcd 成员可以与之同机，也可以独立部署。部署指南 §6.3 的三成员 etcd 与「三 core」是两件事，文档不再混用。RCaster 提供参数渲染，让操作员两处使用同一份材料：

```bash
rcaster pki etcd-flags --identity-dir /var/lib/rcaster/pki/node \
  --trust-bundle /var/lib/rcaster/pki/trust/trust-bundle.pem
```

输出：

```text
--cert-file=/var/lib/rcaster/pki/node/CURRENT/node.crt
--key-file=/var/lib/rcaster/pki/node/CURRENT/node.key
--client-cert-auth
--trusted-ca-file=/var/lib/rcaster/pki/trust/trust-bundle.pem
--peer-cert-file=...
```

`CURRENT` 是从固定名称到 `versions/<id>` 的原子符号链接。路径始终是 `CURRENT/node.crt` 和 `CURRENT/node.key`，不会使用“单行文本指针文件”。

外部 etcd 不直接以 `etcd` 用户读取 `rcaster` 的 `0600` 私钥。systemd 部署通过 `LoadCredential` 注入：

```ini
[Service]
LoadCredential=node.crt:/var/lib/rcaster/pki/node/CURRENT/node.crt
LoadCredential=node.key:/var/lib/rcaster/pki/node/CURRENT/node.key
ExecStart=/usr/bin/etcd ... \
  --cert-file=%d/node.crt \
  --key-file=%d/node.key
```

systemd 由 root 读取源文件，并在 `/run/credentials/<unit>` 为 etcd 创建服务用户可读的临时凭据。源私钥继续保持 `0600 rcaster:rcaster`。

如果 etcd 以容器或其它非 systemd 方式运行，安装器必须把同一张节点证书和私钥复制到 etcd 专用凭据目录，权限 `0640 root:etcd`，且每次续期后原子更新。这是同一张证书材料的受控副本，不生成新证书。

RCaster 的 etcd client 会检测凭据变化并热重连；外部 etcd server 本身不会热加载服务器证书。使用 `LoadCredential` 时，`systemctl reload` 不会刷新凭据副本，必须对 etcd 成员执行滚动重启。节点应逐个重启并等待 etcd 集群恢复健康后再处理下一个成员。

### 8.2 目录布局（G7）

```text
/etc/rcaster/                     # 只读（ProtectSystem=strict）
  caster.json
  pki/
    pin-root.txt                  # sha256:<root SPKI 指纹>
/var/lib/rcaster/                 # StateDirectory，可写
  pki/
    node/
      CURRENT -> versions/2026-11-27T10-00-00Z-1a2b3c4d
      versions/2026-11-27T10-00-00Z-1a2b3c4d/
        node.key node.crt node-chain.pem meta.json
    trust/
      trust-bundle.pem            # root + 当前代 + 轮换期旧代
    issuing-ca/
      1.crt                       # 公开证书
      1.key                       # 三个 core 各一份，0600
      pending/2.csr               # 轮换待签 CSR
    public/                       # 全集群唯一公网证书
      fullchain.pem
      private-key.pem
    crl/
      client.crl                  # 由 etcd 同步器原子写入，随后触发 TLS reload
```

关键点：

- 所有需要在线更新的 PKI 材料必须位于 `/var/lib/rcaster`。
- `/etc/rcaster` 只保留不可变配置和 Root CA 公开 pin。
- 管理员网页导入 NTRIP TLS 证书、发布 trust bundle、处理 CA 轮换时都写入 `/var/lib/rcaster/pki`。
- `rcaster.service` 的 `ProtectSystem=strict` 允许写 `/var/lib/rcaster` 和 `/var/log/rcaster`。

### 8.3 模板 A：单节点建群（`single`）

适合大多数首次部署，后续可扩容到 3 core。

```bash
sudo rcaster pki init \
  --profile single \
  --cluster-id prod \
  --caster-id node-01 \
  --hostname caster.example.com \
  --ip 203.0.113.10 \
  --ip 10.0.0.10 \
  --root-export /media/encrypted/root-ca \
  --public-cert /var/lib/rcaster/pki/public/fullchain.pem \
  --public-key /var/lib/rcaster/pki/public/private-key.pem
```

生成：

- Root CA（仅存于加密离线介质）
- Issuing CA generation 1（`/var/lib/rcaster/pki/issuing-ca/1.*`）
- 节点身份 `/var/lib/rcaster/pki/node/versions/...`
- trust bundle `/var/lib/rcaster/pki/trust/trust-bundle.pem`
- 待安装的 `pin-root.txt` 公开物
- 一份可直接用的 `caster.json` 骨架（`--print-config` 输出）

`pki init` 以一次性管理员权限执行并设置文件属主。安装器负责把 Root CA 公开 pin 安装到只读的 `/etc/rcaster/pki/pin-root.txt`；生成的私钥和可变材料落到 `/var/lib/rcaster/pki`。

随后校验：

```bash
rcaster pki status
# cluster_id=prod  role=core  issuer=active(local)
# node cert: serial=... uri=spiffe://rcaster/prod/core/node-01
#   not_after=2027-02-25  san=dns:caster.example.com,ip:203.0.113.10,ip:10.0.0.10
# trust bundle: root(1) issuing-ca(1)  loaded=true
# public cert: ntrip.example.com  not_after=...  key_match=true  public_trust=true
```

完整配置（单节点，最贴近用户实际场景：域名/IP 直接暴露、管理员密码登录、不要求 HTTPS）：

```json
{
  "bind": "0.0.0.0:2101",
  "tls_bind": "0.0.0.0:2102",
  "tls_certificate": "/var/lib/rcaster/pki/public/fullchain.pem",
  "tls_private_key": "/var/lib/rcaster/pki/public/private-key.pem",
  "tls_expected_names": ["caster.example.com", "203.0.113.10"],
  "admin_plain_bind": "0.0.0.0:5758",
  "public_plain_bind": "0.0.0.0:8443",
  "health_bind": "127.0.0.1:9100",
  "account_db": "/var/lib/rcaster/accounts.redb",
  "audit_log": "/var/log/rcaster/audit.jsonl",
  "pki": {
    "role": "core",
    "cluster_id": "prod",
    "caster_id": "node-01",
    "identity_dir": "/var/lib/rcaster/pki/node",
    "trust_bundle": "/var/lib/rcaster/pki/trust/trust-bundle.pem",
    "root_pin_file": "/etc/rcaster/pki/pin-root.txt",
    "issuer": {
      "enabled": true,
      "generation": 1,
      "certificate_file": "/var/lib/rcaster/pki/issuing-ca/1.crt",
      "key_file": "/var/lib/rcaster/pki/issuing-ca/1.key"
    }
  }
}
```

注意：单节点不需要 `cluster` 段（无 etcd）。此时 PKI 运行在 **standalone-issuer 模式**：签发不走 etcd，直接在本地完成，申请记录写本地 redb，管理页照常可用。这一点 v1 完全没覆盖，而它是最常见的部署形态。

### 8.4 模板 B：三核心建群（`ha3`）

#### 步骤 1：core-01 初始化

```bash
sudo rcaster pki init \
  --profile ha3 \
  --cluster-id prod \
  --caster-id core-01 \
  --hostname core-01.cluster.internal \
  --ip 10.0.0.11 \
  --root-export /media/encrypted/root-ca \
  --bootstrap-core core-02 \
  --bootstrap-core core-03
```

产出（除模板 A 的内容外）：

- `core-02`、`core-03` 的一次性 bootstrap token（打印一次，不落盘、不入日志；`--token-out /run/secrets/...` 可写入内存文件系统）。

Bootstrap token 规格：256 位随机、绑定 `cluster_id` + 目标 `caster_id` + `role=core`、默认 30 分钟、一次性、etcd 只存 SHA-256。

#### 步骤 2：core-02/03 申请

```bash
sudo -u rcaster rcaster pki enroll \
  --cluster-id prod \
  --caster-id core-02 \
  --hostname core-02.cluster.internal \
  --ip 10.0.0.12 \
  --enrollment-url https://core-01.cluster.internal:7443 \
  --root-pin-file /opt/rcaster-install/pin-root.txt \
  --bootstrap-token-file /run/secrets/rcaster-bootstrap-token
```

命令内部：生成密钥 → 生成 CSR → 建立 TLS（用 pin 校验服务端）→ 提交 token+CSR → 拿证书 → 原子落盘 → 删除 token 文件 → 自检（链、SAN、私钥匹配、URI SAN）。

#### 步骤 3：Issuing CA 私钥分发

```bash
# core-01 上导出到已加密介质（不含 Root，只含 Issuing CA）
sudo -u rcaster rcaster pki issuing export \
  --out /media/encrypted/issuing-ca-1
```

```bash
# core-02、core-03 上导入
sudo -u rcaster rcaster pki issuing import \
  --in /media/encrypted/issuing-ca-1
# 自动校验：证书与私钥匹配、CA=true、keyCertSign、generation 与 etcd 记录一致
# 自动落盘：/var/lib/rcaster/pki/issuing-ca/1.{crt,key}
# 私钥权限 0600，属主 rcaster
```

三台执行 `rcaster pki status`，`issuing-ca fingerprint` 必须完全一致。

#### 步骤 4：启动 etcd（操作员侧）

用 `rcaster pki etcd-flags` 渲染参数，三节点逐一启动，组成初始 Raft 集群。RCaster 不代管 etcd 生命周期，只在文档与命令中提供材料。

#### 步骤 5：启动 RCaster

```bash
sudo systemctl start rcaster
sudo -u rcaster rcaster pki status --cluster
# 期望输出：
# issuer/active = core-01 (lease 15s, keepalive 5s)
# core-02: issuer candidate=yes key=present generation=1
# core-03: issuer candidate=yes key=present generation=1
# nodes: core-01 ACTIVE, core-02 ACTIVE, core-03 ACTIVE
# trust bundle: consistent across 3/3
```

#### 步骤 6：建群验收清单

| 检查项 | 命令 | 期望 |
|---|---|---|
| etcd 成员健康 | `etcdctl endpoint health --cluster` | 3/3 healthy |
| 节点证书仅一张 | `ls /var/lib/rcaster/pki/node/CURRENT` | 只有 `node.crt`/`node.key`/`node-chain.pem` |
| Active Issuer 唯一 | `pki status` | 恰 1 个 active |
| Root 私钥不在机器上 | `pki status` + `find /etc/rcaster /var/lib/rcaster -name '*root*.key'` | `root_private_key_present=false`，文件列表为空 |
| Bootstrap token 失效 | `pki token list` | 空 |
| 管理员可登录 | 浏览器 | 用户名密码即可，无需证书 |
| 公网证书校验 | `pki ntrip status` | `public_trust=true` |

### 8.5 模板 C：从单节点扩到三核心（`expand`）

`rcaster pki expand --add-core core-02 --add-core core-03`：把现有 `single` 集群的 Root 指纹、Issuing CA 证书、trust bundle 导出为离线包，按模板 B 步骤 2-4 执行。要点：

- 现有节点补配 `cluster` 段（etcd 端点、cluster_id）。
- 现有节点证书 **不重签**（SAN 已覆盖自身），避免扩容期中断。
- `issuer/active` 从「本地模式」切换到「lease 模式」，切换窗口内不允许新签发（≤15 秒）。

---

## 9. 后续节点自动入群

### 9.1 边缘节点初始配置（无 token、无证书）

```json
{
  "bind": "0.0.0.0:2101",
  "tls_bind": "0.0.0.0:2102",
  "tls_certificate": "/var/lib/rcaster/pki/public/fullchain.pem",
  "tls_private_key": "/var/lib/rcaster/pki/public/private-key.pem",
  "admin_plain_bind": "127.0.0.1:5758",
  "account_db": "/var/lib/rcaster/accounts.redb",
  "cluster": {
    "etcd_endpoints": [
      "https://core-01.cluster.internal:2379",
      "https://core-02.cluster.internal:2379",
      "https://core-03.cluster.internal:2379"
    ],
    "relay_endpoint": "edge-01.cluster.internal:12102"
  },
  "pki": {
    "role": "edge",
    "cluster_id": "prod",
    "caster_id": "edge-01",
    "hostnames": ["edge-01.cluster.internal"],
    "ips": ["10.0.1.21"],
    "identity_dir": "/var/lib/rcaster/pki/node",
    "trust_bundle": "/var/lib/rcaster/pki/trust/trust-bundle.pem",
    "root_pin_file": "/etc/rcaster/pki/pin-root.txt",
    "enrollment_urls": [
      "https://core-01.cluster.internal:7443",
      "https://core-02.cluster.internal:7443",
      "https://core-03.cluster.internal:7443"
    ],
    "issuer": { "enabled": false }
  }
}
```

安装包只需包含 `internal-root.pem` 与 `pin-root.txt`（公开物）。安装器把公开根证书写入 `/var/lib/rcaster/pki/trust/trust-bundle.pem`，把 pin 安装到 `/etc/rcaster/pki/pin-root.txt`。安装包不包含任何 token、节点证书、节点私钥或 CA 私钥。

### 9.2 入群时序

```text
edge                              core (任意)
 |                                   |
 |-- 1. 生成密钥对 + CSR ------------>|  （本地，不上传私钥）
 |   附带：cluster_id, caster_id,
 |         hostnames, ips, version,
 |         activation_secret_hash,
 |         signature(私钥签 canonical payload)
 |                                   |
 |<-- 2. 202 {request_id, expires_at} |
 |                                   |-- 3. etcd 写 PENDING
 |                                   |
 |                            [管理员在管理页审批]
 |                                   |
 |-- 4. GET .../{id} + Header ------->|  校验 activation secret 哈希
 |                                   |-- 5. 仍为 APPROVED？
 |                                   |-- 6. Issuer 用 CSR 公钥签发
 |<-- 7. {certificate, chain, -------|
 |        trust_bundle, serial}      |
 |                                   |
 |-- 8. 原子落盘 + mTLS 自检 ------->|  连接 etcd + 节点身份探针
 |-- 9. POST .../{id}/activate ----->|  校验自检通过，置 ACTIVE
```

### 9.3 Enrollment 服务（ADR-4）

- 独立监听：`pki.enrollment.bind = 0.0.0.0:7443`，**只配 `with_no_client_auth`**。未入群节点没有证书，若复用 Admin 的 mTLS 监听会永远握手失败。
- 服务端证书 = 节点证书（同一张），因此 enrollment 端点的主机名/IP **必须在节点证书 SAN 内**。这是 `pki init` 必须显式收集 `enrollment hostnames` 的原因（v1 遗漏）。
- 客户端校验：安装包 `internal-root.pem` + `pin-root.txt`。启动时先校验 root 证书 SPKI 指纹与 pin 一致，再用于链校验；pin 不匹配直接拒绝启动（防止安装包被换根）。
- 仅在 core 节点启用。edge 节点 `enrollment.bind` 配置了也拒绝监听。

限流（防刷）：

| 维度 | 限制 |
|---|---|
| 单 IP | 5 次/分钟，超限 429 |
| 单 cluster | 100 PENDING 上限 |
| 单 caster_id | 同时 1 个 PENDING，重复提交合并返回同一 `request_id` |
| 请求体 | ≤ 64 KiB |
| CSR | 必须 P-256、签名有效、不含未知关键扩展 |

### 9.4 认证模型（G1，相对 v1 的关键修正）

v1 的问题：`GET /requests/{id}` 直接返回证书 + activation token，任何知道 `request_id` 的人都能截走。

修订后有三个独立凭据，缺一不可：

| 凭据 | 生成方 | 存储 | 作用 |
|---|---|---|---|
| CSR 私钥签名 | 节点 | 节点本地 | 证明「提交者持有这把私钥」 |
| `activation_secret`（256 位） | 节点 | 节点本地 + 服务端只存 SHA-256 | 证明「轮询者就是申请者」 |
| `request_id` | 服务端 | etcd | 定位申请 |

流程：

1. 节点生成 `activation_secret`，提交 `sha256(secret)`。
2. 轮询时 `GET /cluster/v1/enrollment/requests/{id}` 带 `X-Rcaster-Activation: <secret>`；服务端比对哈希，失败返回 403 并计数（5 次失败锁定申请）。
3. 证书返回后 secret 立即标记 `consumed`，写入 etcd 后不可再次使用（重放返回 409）。
4. 激活成功后 secret 作废；后续续期改用 mTLS。

这样即使 `request_id` 泄漏、即使管理端日志泄漏，也无法取走证书。

### 9.5 审批界面必须展示的信息

| 字段 | 用途 |
|---|---|
| caster_id | 与现场核对 |
| 公钥指纹（前 16 位 + 完整值可复制） | 与节点控制台打印的短指纹比对 |
| 主机名 / 公网 IP / 内网 IP | 确认来源 |
| 软件版本 | 识别异常版本 |
| 首次出现时间 / 提交次数 | 识别「先到先得」抢占 |
| 是否已存在同 caster_id 的 ACTIVE 证书 | 存在则默认禁止批准，需勾选「强制替换」并填写原因 |
| 冲突告警 | 同 caster_id 有多个 PENDING 时高亮 |

边缘节点控制台在申请时打印同样的短指纹（SHA-256 前 16 位，分组显示），管理员肉眼比对。这是首次身份确认的唯一安全边界，不得自动批准。

### 9.6 落盘与原子切换

```text
1. 写 /var/lib/rcaster/pki/node/versions/<ts>-<fp8>/{node.key,node.crt,node-chain.pem,meta.json}
2. fsync 每个文件 + fsync 目录
3. 创建临时符号链接 CURRENT.next -> versions/<ts>-<fp8>
4. 用 rename 原子替换 CURRENT，使 CURRENT 始终指向一个完整版本目录
5. 触发 ReloadableTlsConfig::reload_now()，失败则把 CURRENT 原子切回旧版本并告警
6. 24 小时后清理旧版本目录
```

读端始终通过固定路径 `CURRENT/node.crt`、`CURRENT/node.key` 打开文件；符号链接切换后只会解析到一个完整版本目录，不会读到混合版本。etcd 和 updater 也使用同一路径。v1/v2 的“单行文本指针文件”不能用于 `CURRENT/node.crt` 拼接路径。

### 9.7 失败与重试

| 场景 | 行为 |
|---|---|
| 管理员拒绝 | 停止轮询，`REJECTED`；控制台提示重新申请需要新的 secret |
| 申请超时（30 分钟） | 状态 `EXPIRED`，节点退避 5 分钟后重新申请（新 secret、新 request_id） |
| Issuer 不可用 | 保持 `APPROVED`，节点按 2/4/8/16/30 秒退避轮询，最长 10 分钟 |
| 证书落盘失败 | 保留旧状态（首次入群则无状态），30 秒重试，3 次后停止并报告 |
| mTLS 自检失败 | 不调用 activate，上报失败原因（链/时间/URI SAN），把已签发证书加入 CRL 后重新申请 |
| 激活后 etcd 不可达 | 保持 ACTIVE，本地证书继续使用；不主动清除 |

### 9.8 节点重装、换硬件、克隆

- **重装同 ID**：`caster_id` 不变 → 新申请会与旧的 ACTIVE 冲突 → 管理员选择「替换」，旧证书序列号自动进 CRL，历史审计保留。
- **换硬件**：同上，不新建 caster_id（避免证书数量膨胀）。
- **克隆镜像**：镜像里若带 `identity_dir`，会导致两台节点同证书。启动时必须检测 `caster_id` 与证书 URI SAN 一致，且向 etcd 注册时发现同 `caster_id` 不同实例 → 拒绝启动并告警。这条防呆必须有。

### 9.9 可选：批量预授权（补充 v1 的空白）

对批量上架（一次 50 台），人工逐台审批不现实。提供可选路径：

```bash
rcaster pki enroll-token create --count 50 --role edge --ttl 24h
```

生成的 token 与 core bootstrap token 同机制，但绑定 `role=edge` 且不绑定具体 `caster_id`（首次使用即锁定）。安全等级低于人工审批，文档必须标注：仅在受控分发通道（镜像内注入、内网 PXE）下使用。默认关闭。

---

## 10. 节点退役与吊销

v1 把退役和吊销混为一谈，实际是两个动作：

| 动作 | 语义 | 证书处理 | 可逆 |
|---|---|---|---|
| 退役 `RETIRED` | 计划下线、换机 | 保留在 CRL 直到过期；节点从路由/配额移除 | 否 |
| 吊销 `REVOKED` | 泄漏、失窃、违规 | 立即进 CRL；立即断开连接；禁用 etcd 用户 | 否 |

退役流程：

1. 管理员标记 `retire` → 节点进入 drain（不再接新连接，现有连接保留 ≤ 5 分钟）。
2. 节点下线后，证书进 CRL，状态 `RETIRED`。
3. 保留审计与证书记录至过期后 90 天，用于追溯。
4. 若该节点是 core，需先释放或迁移 Issuer lease，并确认其它两个 core 已具备同一代 CA 私钥。

---

## 11. 自动续期

### 11.1 阈值（修正 v1 的自相矛盾）

| 剩余时间 | 行为 |
|---|---|
| 45 天 | 正常 |
| **30 天** | 开始自动续期（带 0-60 分钟随机抖动，避免全集群同时续期） |
| 14 天 | 续期**未成功** → 警告 |
| 7 天 | 续期未成功 → 严重告警（PagerDuty 级） |
| 1 天 | 续期未成功 → 阻止非必要配置变更，管理页红色横幅 |
| 0 | 服务不可用，必须人工介入（重新申请） |

即 14/7/1 天是「续期失败后的升级阶梯」，不是独立触发点。现有 `tls_reload.rs:457-494` 的分级正好是 30/14/7/0，与之对齐，无需改阈值常量，只需把语义写清。

### 11.2 流程

1. 生成新密钥对 + CSR（本地）。
2. 用当前有效证书发起 mTLS 续期 `POST /cluster/v1/pki/renew`。
3. Issuer 校验：旧证书有效、URI SAN 的 `caster_id` 一致、节点 `ACTIVE`、未吊销、同 `caster_id` 无更新证书。
4. 签发 90 天新证书。
5. 按 §9.6 原子落盘。
6. etcd 客户端自动检测指纹变化并重连（`etcd_reload.rs`）。
7. Coordinator/Relay/Admin 监听 reload（10 秒轮询）。
8. 自检通过后记录 `renewed_at`，不立即删除旧版本（保留 24 小时以便回滚）。

### 11.3 证书已过期

不能自动续期（没有可用身份），必须重新走 §9 入群流程，管理员审批。因此 30 天续期 + 14/7/1 告警阶梯必须真正可用，否则会退化成人工事故。

---

## 12. Issuing CA 轮换（G2，四段式）

v1 的第 16 节把「离线 Root 签名」写进在线流程，管理员点一下「完成轮换」在物理上不可能。改为显式状态机，管理页展示为一组带状态的步骤。

### 12.1 状态机

```text
IDLE
  |
  | 管理员点「准备轮换」
  v
PREPARED        （Issuer 生成新 CA 密钥对 + CSR，私钥留在 Active Issuer 本地，标记 staged）
  |
  | 操作员下载 CSR → 离线机 Root 签名 → 得新 CA 证书
  v
SIGNED          （管理员上传新 CA 公开证书；本地校验公钥与 staged 私钥匹配）
  |
  | 私钥经加密离线介质分发到其他 core
  v
DISTRIBUTED
  |
  | 管理员点「发布信任」
  v
TRUST_PUBLISHED （trust bundle = root + old + new，等待所有节点 ack）
  |
  | 全节点 ack 完成
  v
ISSUING         （Active Issuer 切到新 generation，新签发全部用新 CA）
  |
  | 分批重签节点证书完成
  v
DRAINING        （旧 CA 仅保留在 trust bundle，≥30 天）
  |
  | 管理员点「完成轮换」
  v
IDLE（旧 CA 进 CRL，从 trust bundle 移除）
```

### 12.2 API（与状态一一对应）

```text
POST /admin/v1/pki/issuing-ca/rotate/prepare     → 返回 CSR、待办清单
GET  /admin/v1/pki/issuing-ca/rotate/state       → 当前阶段、进度、每节点 ack
POST /admin/v1/pki/issuing-ca/rotate/import      → 只接受公开证书 PEM
POST /admin/v1/pki/issuing-ca/rotate/publish     → 发 trust bundle
POST /admin/v1/pki/issuing-ca/rotate/activate    → 切换 generation
POST /admin/v1/pki/issuing-ca/rotate/finalize    → 移除旧 CA + 吊销
POST /admin/v1/pki/issuing-ca/rotate/abort       → 任意阶段回滚（除 FINALIZE 后）
```

关键约束：

- `import` 只接受**证书**。若上传内容包含私钥（检测 PEM 标签 `PRIVATE KEY`），立即拒绝并审计 `pki.ca.private_key_rejected`。
- `prepare` 生成的私钥**不出现在任何 API 响应**。管理页只显示「私钥已在本节点生成，指纹 xxx」。
- 其他 core 的私钥分发只能走加密离线介质，`import` API 不接受私钥。
- `publish` 后若 30 分钟内未全部 ack，自动告警；超 24 小时未 ack 则阻塞 `activate`。

### 12.3 私钥分发操作序列

```bash
# 1) active issuer 导出 staged 私钥（走离线介质）
sudo -u rcaster rcaster pki issuing export --staged --out /media/encrypted/issuing-2

# 2) 另两台 core 导入
sudo -u rcaster rcaster pki issuing import --in /media/encrypted/issuing-2

# 3) 各自核对指纹
sudo -u rcaster rcaster pki issuing status
# generation=2 staged=yes key=present cert=1-2.crt fingerprint=sha256:...
```

### 12.4 信任重叠的代码基础

`tls_reload.rs:877-932` 已经支持：

- 多个 CA 证书（`pem_slice_iter` + `RootCertStore`）。
- 多个 CRL（`with_crls`）。

所以「新旧 CA 并存」不需要改 TLS 层，只需保证：

1. `trust-bundle.pem` 按「root → 新 CA → 旧 CA」顺序写入。
2. 客户端与服务端的 `RootCertStore` 都从同一文件加载（目前已如此）。
3. CRL 同时带两代 CA 签名的 CRL 文件。

### 12.5 分批重签策略

- 每批 ≤ 10% 节点，间隔 ≥ 5 分钟。
- 每批后检查 `pki status --cluster`：`all_nodes_chain_valid=true`。
- 单节点重签失败自动跳过并告警，不阻塞整批。
- 重签与自动续期共用同一套落盘逻辑，不新增代码路径。

---

## 13. 吊销与 CRL

### 13.1 吊销动作

管理员吊销时原子完成：

1. 节点状态 `REVOKED`。
2. 序列号写入 `revocations/<serial>`。
3. 重新生成 CRL（Issuing CA 签名）并发布。
4. 断开该节点在 Coordinator/Relay 的现有连接（按 `caster_id` 广播命令）。
5. 禁用 etcd 对应用户（若启用了按节点 RBAC）。
6. 审计 `pki.node.revoke`，含操作人、原因、指纹、序列号。

### 13.2 CRL 分发链

```text
Issuer 生成 CRL
  → etcd /pki/crl（DER + PEM，附 crl_number / this_update / next_update）
  → 各节点 watch 到变更
  → 写 /var/lib/rcaster/pki/crl/client.crl（原子）
  → ReloadableTlsConfig::reload_now()
  → 握手时 WebPkiClientVerifier 检查（tls_reload.rs:914-925）
```

现有实现只支持「本地 CRL 文件」（`admin_client_crl` / `relay_client_crl`），本次需要新增「etcd → 本地文件」的同步器，并复用现有 reload。这是 v1 完全没写的衔接点。

刷新周期：CRL 每 6 小时重签一次（`next_update` = this_update + 24h），保证 `next_update` 永不过期；节点每 10 分钟拉取一次（由 watch + 兜底轮询）。

### 13.3 etcd 的吊销边界（保持 v1 的诚实结论）

etcd 只支持 `client-cert-auth` + `trusted-ca-file`，不读 RCaster 的 CRL。因此：

1. RCaster 服务立即拒绝被吊销证书（可靠）。
2. etcd 侧靠「按节点用户名 + RBAC，吊销时禁用」实现（需验证 etcd 3.6 行为）。
3. 若无法可靠禁用，靠 90 天短有效期 + 严重泄漏时轮换 Issuing CA 兜底。
4. 正式实施前必须用目标 etcd 版本做一次实测，把结果写进 runbook；未实测不得声称「吊销即时生效」。

---

## 14. 配置模型（完整）

### 14.1 新增配置段

```json
{
  "pki": {
    "role": "core",
    "cluster_id": "prod",
    "caster_id": "core-01",
    "identity_dir": "/var/lib/rcaster/pki/node",
    "trust_bundle": "/var/lib/rcaster/pki/trust/trust-bundle.pem",
    "root_pin_file": "/etc/rcaster/pki/pin-root.txt",
    "hostnames": ["core-01.cluster.internal"],
    "ips": ["10.0.0.11"],
    "issuer": {
      "enabled": true,
      "generation": 1,
      "certificate_file": "/var/lib/rcaster/pki/issuing-ca/1.crt",
      "key_file": "/var/lib/rcaster/pki/issuing-ca/1.key"
    },
    "enrollment": {
      "bind": "0.0.0.0:7443",
      "urls": ["https://core-01.cluster.internal:7443"],
      "require_approval": true,
      "pending_ttl_s": 1800
    },
    "renew": { "lead_days": 30, "jitter_s": 3600 }
  },
  "admin_bind": "0.0.0.0:5759",
  "admin_plain_bind": "127.0.0.1:5758",
  "admin_trusted_proxies": ["10.0.0.0/8"],
  "public_bind": "0.0.0.0:8444",
  "public_plain_bind": "0.0.0.0:8443",
  "tls_expected_names": ["caster.example.com"]
}
```

### 14.2 校验规则（启动即失败，不允许「警告后继续」）

| 规则 | 错误 |
|---|---|
| `pki.role=edge` 且 `issuer.enabled=true` | `InvalidCluster`: edge must not enable issuer |
| `pki.role=edge` 且 `issuer.key_file` 存在 | 同上（防配置误拷贝） |
| `admin_plain_bind` 与 `admin_bind` 端口相同，包括 `0.0.0.0` 与具体地址重叠 | `InvalidBind` |
| `public_plain_bind` 与 `public_bind` 端口相同，包括 `0.0.0.0` 与具体地址重叠 | `InvalidBind` |
| Cluster `admin_bind` 存在但没有可用节点证书 | `IncompleteTls` |
| Standalone `admin_bind` 存在但没有 `tls_certificate`/`tls_private_key` | `IncompleteTls` |
| `pki.identity_dir` 位于 `/etc` 下 | `InsecureIdentityDir`（不可写，续期必失败） |
| `pki.trust_bundle`、Issuing CA 或公网证书路径位于 `/etc` | `InsecurePkiStatePath`（运行时不可写） |
| `identity_dir` 权限含 group/other | `InsecurePrivateKey` |
| `pki.issuer.key_file` 权限非 `0600` | `InsecurePrivateKey` |
| NTRIP TLS 证书自签或由内部 CA 签发 | `UntrustedNtripCertificate` |
| 节点证书 SAN 不覆盖 `hostnames`/`ips` | `CertificateSanMismatch` |
| 节点证书 URI SAN 的 cluster/caster 与配置不一致 | `CertificateIdentityMismatch` |
| 出现第二张同用途公网证书 | `DuplicateCertificateMaterial` |
| `cluster.pki` 出现于配置 | `InvalidConfig`: pki must be top-level |
| 旧 `cluster.cluster_id`/`caster_id` 同时存在且与 `pki` 不一致 | `CertificateIdentityMismatch` |

绑定冲突校验不能只比较字符串。同一地址族中，以下情况都视为端口冲突：

```text
0.0.0.0:5758 与 0.0.0.0:5758
0.0.0.0:5758 与 127.0.0.1:5758
[::]:5758    与 [::1]:5758
```

校验器必须在启动监听前完成检查，避免只启动了 HTTP 而 HTTPS 监听失败，形成半启动状态。

### 14.3 与旧配置的兼容

| 旧字段 | 新语义 | 迁移 |
|---|---|---|
| `tls_certificate` / `tls_private_key` | 公网证书（NTRIP + Public + Standalone Admin） | 保留，新增校验 |
| `admin_bind` | HTTPS 管理监听 | 保留 |
| `cluster.coordinator_tls` | 被 `pki` 取代 | 保留一个版本，两者同时存在时以 `pki` 为准并告警 |
| `cluster.etcd_tls` | 同上 | 同上 |
| `admin_client_crl` / `relay_client_crl` | 由 etcd CRL 同步器写入，路径不变 | 保留 |

---

## 15. etcd 数据模型

```text
/rcaster/<cluster-id>/pki/
  root/certificate                    公开
  root/fingerprint
  issuing-ca/<gen>/certificate        公开
  issuing-ca/<gen>/fingerprint
  issuing-ca/<gen>/not_before|not_after
  issuing-ca/<gen>/state              active | draining | revoked
  trust-bundle                        公开（PEM，root + 各代）
  issuer/active                       选举键（见 §15.2）

  join-requests/<id>/metadata         {caster_id,role,hostnames,ips,version,created_at,expires_at,attempts,source_ip}
  join-requests/<id>/csr              公开
  join-requests/<id>/public-key-fingerprint
  join-requests/<id>/activation-hash  SHA-256（不是明文）
  join-requests/<id>/state            PENDING|APPROVED|ISSUED|ACTIVE|REJECTED|EXPIRED

  nodes/<caster-id>/certificate       公开
  nodes/<caster-id>/certificate-fingerprint
  nodes/<caster-id>/serial
  nodes/<caster-id>/state             ACTIVE|RETIRED|REVOKED|ORPHAN
  nodes/<caster-id>/issued-at|expires-at
  nodes/<caster-id>/loaded-trust-bundle  节点上报的已加载 CA 指纹集合（轮换 ack）

  revocations/<serial>                {reason, revoked_at, operator}
  crl                                 DER + 元数据

  ntrip-tls/current                   {fingerprint,san,not_after,distribution}
  ntrip-tls/history/<fingerprint>
```

禁止写入（有测试断言）：

- 任何 `PRIVATE KEY` 字节
- bootstrap / activation token 明文
- 管理员密码明文

实现建议：`AccountDirectory::etcd_put` 外层加 `assert_no_private_key(&value)`，命中即 panic（测试期）/ 拒绝并告警（生产期）。这是防止未来误写的最低成本手段。

### 15.1 选举键

```json
{
  "caster_id": "core-01",
  "node_certificate_fingerprint": "sha256:...",
  "ca_generation": 1,
  "lease_id": 123456,
  "elected_at_unix_ms": 0
}
```

Lease TTL 15 秒，keepalive 5 秒。只允许 `role=core` 且本地持有有效 Issuing CA 私钥的节点参与。

### 15.2 签发事务

1. 读申请，确认 `APPROVED`。
2. 校验 CSR 公钥指纹 == 记录、`caster_id`/`role`/`cluster_id` 一致。
3. 确认本地仍持 lease 且 `ca_generation` 未变。
4. 用 Issuing CA 签发（SAN 由**审批记录**决定，不信任 CSR 里自带的 SAN）。
5. etcd txn：申请仍 `APPROVED` + `issuer/active` 仍指向本节点 + generation 未变。
6. 成功写证书与指纹；失败丢弃证书，不交付。

第 4 步「SAN 取自审批记录」是重要安全点：CSR 里的 SAN 不可信，否则申请人可以给自己签 `*.example.com`。

---

## 16. 状态模型

```text
PENDING ──approve──> APPROVED ──issue──> ISSUED ──activate──> ACTIVE
   │                    │                  │                   │
   ├──reject──> REJECTED│                  │                   ├──revoke──> REVOKED
   └──timeout─> EXPIRED └──timeout─> EXPIRED                   └──retire──> RETIRED

ACTIVE ──(节点消失 > 7 天)──> ORPHAN ──(重新出现 + 审批)──> ACTIVE
                                └──revoke──> REVOKED
```

| 状态 | 含义 | 是否可连集群 |
|---|---|---|
| `PENDING` | 已提交，待审批 | 否 |
| `APPROVED` | 已批准，待签发 | 否 |
| `ISSUED` | 已签发，待激活 | 可连接 etcd 做自检；Coordinator/Relay 只接受身份探针，不允许数据路由 |
| `ACTIVE` | 已激活 | 是 |
| `RETIRED` | 计划退役 | 否（已进 CRL） |
| `REVOKED` | 吊销 | 否 |
| `ORPHAN` | ACTIVE 但 7 天无心跳 | 视证书有效性，路由剔除 |
| `REJECTED` / `EXPIRED` | 终止态 | 否 |

超时（修正 v1 的「最短有效期」笔误）：

| 状态 | 停留上限 | 超时动作 |
|---|---|---|
| `PENDING` | 30 分钟 | `EXPIRED` |
| `APPROVED` | 10 分钟 | 回 `PENDING`（需重新批准） |
| `ISSUED` | 10 分钟 | `EXPIRED`，已签发证书序列号加入 CRL，需重签 |

---

## 17. API 草案

### 17.1 Enrollment（无客户端证书，必须 HTTPS）

```text
POST /cluster/v1/enrollment/requests
  body: {cluster_id, caster_id, role, csr_pem, hostnames[], ips[], version,
         activation_hash, signature}
  → 202 {request_id, expires_at, poll_after_s}

GET  /cluster/v1/enrollment/requests/<id>
  header: X-Rcaster-Activation: <secret>
  → 200 {state, certificate_pem?, chain_pem?, trust_bundle_pem?, serial?}
  → 403 secret 不匹配
  → 409 secret 已消费

POST /cluster/v1/enrollment/requests/<id>/activate
  （mTLS，使用刚拿到的证书）
  → 200 {state:"ACTIVE"}
```

### 17.2 续期（mTLS）

```text
POST /cluster/v1/pki/renew
  body: {csr_pem}
  mTLS 身份必须与旧证书 caster_id 一致
  → 200 {certificate_pem, chain_pem}
```

### 17.3 Admin PKI

```text
GET  /admin/v1/pki/status
GET  /admin/v1/pki/join-requests
POST /admin/v1/pki/join-requests/<id>/approve     body:{force?, reason?}
POST /admin/v1/pki/join-requests/<id>/reject      body:{reason}
GET  /admin/v1/pki/nodes
POST /admin/v1/pki/nodes/<id>/revoke              body:{reason}
POST /admin/v1/pki/nodes/<id>/retire
POST /admin/v1/pki/nodes/<id>/renew
GET  /admin/v1/pki/trust-bundle                   公开物，可下载
GET  /admin/v1/pki/issuing-ca/<gen>/certificate    公开物，可下载
GET  /admin/v1/pki/crl                            公开物，可下载

POST /admin/v1/pki/issuing-ca/rotate/{prepare|import|publish|activate|finalize|abort}
POST /admin/v1/pki/ntrip-tls/import               仅 HTTPS + 二次认证
GET  /admin/v1/pki/ntrip-tls/status

POST /admin/v1/auth/reauth                        高风险操作前置
```

**永不存在的接口**（返回 404 并审计）：

```text
GET  /admin/v1/pki/**/private-key
GET  /admin/v1/pki/**/key
POST /admin/v1/pki/issuing-ca/import-key
GET  /admin/v1/pki/backup
```

约束：

- 所有 Admin 接口允许用户名密码会话。
- 管理员接口不要求浏览器客户端证书。
- CA 写操作要求 `cluster:pki`；轮换要求 `cluster:pki_rotate` + 5 分钟内二次认证。
- 私钥导入接口**不存在**（只有证书导入）。

### 17.4 二次认证

`POST /admin/v1/auth/reauth` 校验当前密码，签发一个绑定 `session_id` 的 5 分钟 `reauth_grant`。高风险接口要求 `X-Rcaster-Reauth: <grant>`。实现复用现有 `verify_password` 与 session 表，不新增存储。

---

## 18. 权限与审计

### 18.1 Scope（同步修改 `admin_auth.rs`）

现有 `default_admin_scopes`（`admin_auth.rs:537-545`）给会话签发全部 scope，`create_api_token` 白名单（`:374-388`）只允许 5 个。新增：

| Scope | 能力 |
|---|---|
| `cluster:pki` | 审批、吊销、退役、续期、NTRIP 证书导入 |
| `cluster:pki_rotate` | CA 轮换各阶段 |

必须同时修改 `create_api_token` 白名单，否则 API Token 永远无法执行 PKI 操作（自动化脚本会立刻踩到）。

建议顺带引入「管理员分级」：`admin`（全权）与 `pki_operator`（仅 `cluster:pki`，不能轮换）。否则「最小权限」只是文案。

### 18.2 审计事件

| action | 关键字段 |
|---|---|
| `pki.join.approve` / `.reject` | request_id, caster_id, fingerprint, operator, reason |
| `pki.node.revoke` / `.retire` | caster_id, serial, fingerprint, reason |
| `pki.ca.rotate.*` | generation, 阶段, 操作人, 结果 |
| `pki.ca.private_key_rejected` | 来源 IP, 内容摘要（不含明文） |
| `pki.ntrip_tls.import` | fingerprint, san, not_after, operator |
| `pki.ntrip_tls.distribute` | 目标 caster_id, 指纹 |
| `pki.trust_bundle.publish` | CA 指纹集合 |
| `admin.plaintext_request` | 高风险操作且 scheme=http 时附加 |
| `pki.private_key.denied` | 任何尝试读私钥的请求 |

现有 `AuditEvent` 结构（`audit.rs:25-35`）已够用，`details` 放上述字段即可，无需改结构。

---

## 19. 可观测性

在现有指标（`health.rs`）基础上新增：

```text
rcaster_pki_node_certificate_expiry_seconds{role,caster_id}
rcaster_pki_issuing_ca_expiry_seconds{generation}
rcaster_pki_root_ca_expiry_seconds
rcaster_pki_issuer_active{generation}
rcaster_pki_issuer_lease_expires_seconds
rcaster_pki_enrollment_pending
rcaster_pki_enrollment_failures_total{reason}
rcaster_pki_certificates_issued_total
rcaster_pki_certificates_renewed_total{result}
rcaster_pki_certificates_revoked_total
rcaster_pki_trust_bundle_ca_count
rcaster_pki_trust_bundle_converged       0/1（全节点 ack 一致）
rcaster_ntrip_tls_reload_success
rcaster_ntrip_tls_certificate_expiry_seconds
rcaster_ntrip_tls_public_trust            0/1
rcaster_admin_plaintext_requests_total
```

关键新增：`trust_bundle_ca_count` 与 `converged`。没有它，CA 轮换只能靠人肉确认「三台都加载了」。

告警规则补入 `deploy/prometheus/rcaster-alerts.yml`：节点证书 <14 天、Issuing CA <30 天、`issuer_active==0` 持续 60 秒、`converged==0` 持续 30 分钟。

---

## 20. 安全不变量（代码 + 测试共同保证）

1. 私钥不写 etcd（写入层断言）。
2. 私钥不进入 Git（`.gitignore` + CI 扫描 `BEGIN .*PRIVATE KEY`）。
3. 私钥不进入日志（日志只允许指纹/序列号/ID）。
4. 任何 Admin API 不返回私钥（接口不存在 + 路由级断言测试）。
5. `PENDING`/`APPROVED` 节点没有证书，无法连接 etcd/Coordinator/Relay；`ISSUED` 节点可以连接 etcd 和身份探针，但未 `ACTIVE` 前不能承载 Coordinator/Relay 数据路由。
6. edge 构建不含 Issuer 子命令（`#[cfg(feature="issuer")]` + 制品检查）。
7. edge 不加载 CA 私钥（启动时若发现 key 文件存在即拒绝）。
8. NTRIP TLS 拒绝自签与内部 CA。
9. 节点证书绑定 cluster/role/caster（URI SAN，服务端强制校验）。
10. Relay 连接校验目标 `caster_id`（防路由伪造）。
11. 续期期间服务不中断（`CURRENT` 符号链接 + 双版本目录 + reload 失败回滚）。
12. CA 轮换保留重叠信任窗口，且以节点 ack 为推进条件。
13. HTTP 管理端不下发 HSTS、不设 Secure Cookie。
14. 明文管理端的高风险操作必须二次认证并标记审计。

### 20.1 必须有回归测试

| 测试 | 断言 |
|---|---|
| 双监听端口重叠 | `0.0.0.0`、具体 IPv4、`[::]` 和具体 IPv6 的重叠均在启动前被拒绝 |
| `CURRENT` 符号链接 | 并发切换时所有读端只看到完整旧版本或完整新版本 |
| `CURRENT` 回滚 | TLS reload 失败后符号链接恢复旧版本，旧材料仍可用 |
| systemd 只读 `/etc` | 在 `ProtectSystem=strict` 等效环境下完成续期、trust bundle 发布和 NTRIP TLS 导入 |
| etcd 凭据读取 | 源私钥保持 `0600 rcaster:rcaster`，etcd 通过 `LoadCredential` 成功完成 mTLS |
| 顶层 `pki` | `cluster.pki` 被拒绝；所有示例配置使用同一位置 |
| 管理员无客户端证书 | HTTP 和 HTTPS 都能只凭用户名密码建立会话 |
| HTTP Cookie/HSTS/WS | HTTP 使用非 Secure Cookie、不发 HSTS、WS Origin 接受当前 scheme |
| 任意节点 PKI 命令 | 边缘节点可转发 CA 操作，Active Issuer 完成签名，边缘节点本地不加载 CA 私钥 |
| `ISSUED` 状态 | 节点可通过 etcd 自检，但未 `ACTIVE` 前无法获得 Coordinator/Relay 数据路由 |
| NTRIP TLS 拒绝列表 | 自签、内部 CA、错误 SAN、私钥不匹配、过期证书全部被拒绝 |
| 私钥防写 | etcd 写入层拒绝任何 `PRIVATE KEY` 内容和明文 token |

---

## 21. 实施计划

### 21.1 阶段划分（每阶段可独立合并）

| 阶段 | 内容 | 验收 |
|---|---|---|
| **P0 地基** | `pki` 配置段与校验、`CertificateMaterialManager`（读/校验/原子切换）、`rcaster pki init/status`、目录布局迁到 `/var/lib/rcaster` | 单节点可初始化并启动；`status` 输出完整；`/etc` 只读下续期写入成功 |
| **P1 管理端 TLS 与登录** | 独立端口双监听、只做 HTTPS 服务器认证、Cookie/HSTS/Origin 按 scheme 适配、任意节点 PKI 请求路由 | 纯 HTTP 可登录、可开实时监控、Cookie 不掉；HTTPS 仍正常；边缘节点可把 CA 操作转给 Active Issuer |
| **P2 建群** | `single` 与 `ha3` 模板、bootstrap token、Enrollment 服务（独立端口、no client auth）、Issuer lease | 三核心建群脚本一次通过；Active Issuer 唯一；kill 一台后 ≤15 秒恢复签发 |
| **P3 自动入群** | Enrollment Client、activation secret、审批页、节点状态机 | 空配置 edge 启动 → 申请 → 批准 → 自动 ACTIVE；审批前无法连 etcd |
| **P4 续期与吊销** | 续期流程、告警阶梯、CRL etcd→本地同步、退役/ORPHAN | 30 天自动续期不断服；吊销后 ≤10 分钟握手被拒 |
| **P5 CA 轮换** | 四段式状态机、离线签名子命令、ack 收敛指标 | 完整轮换一次，全程无节点失去信任 |
| **P6 NTRIP TLS** | 公网链校验、导入接口、`webpki-roots`、拒绝自签 | 自签/内部 CA/不匹配私钥全部被拒；公网证书可用 |
| **P7 收敛** | 旧配置迁移、文档、runbook、etcd 吊销实测 | 现网手册按新流程重写 |

### 21.2 依赖调整

```toml
# 运行时依赖
rcgen = { version = "0.13.2", features = ["pem", "x509-parser"] }   # 从 dev 提到 runtime
webpki-roots = "0.26"                                               # 已在 lock 中（ureq 传递依赖）
zeroize = "1"                                                       # 内存擦除
# 已有：ring / x509-cert 0.3.1 / der 0.8 / x509-parser 0.16 / argon2 / sha2 / rand
```

说明：`x509-cert` 的 `builder` 特性可作为 rcgen 的替代，但需要额外启用 `signature` 并自行处理签名与扩展组装；`rcgen` 已在测试中使用、API 成熟、支持 `CertificateSigningRequestParams::from_der` 与 `SanType::URI`，推荐 rcgen 作为主路径，`x509-cert` 仅用于解析与 OCSP。

### 21.3 systemd 调整

```ini
# deploy/systemd/rcaster.service
[Service]
ReadWritePaths=-/var/lib/rcaster /var/log/rcaster
# 已允许 /var/lib/rcaster，无需新增路径

# deploy/systemd/etcd.service
[Service]
LoadCredential=node.crt:/var/lib/rcaster/pki/node/CURRENT/node.crt
LoadCredential=node.key:/var/lib/rcaster/pki/node/CURRENT/node.key
```

etcd 自身通过 `%d/node.crt` 和 `%d/node.key` 读取 systemd 注入的临时凭据。若 etcd 以容器方式运行，安装器使用 `/var/lib/rcaster/pki/etcd/` 下的 `0640 root:etcd` 受控副本，并定义续期后的原子更新步骤。

`rcaster-updater.service` 的 `etcd_tls` 三个路径改为指向 `.../node/CURRENT/`，与主服务共用同一份身份。

---

## 22. 迁移方案（现网）

1. **准备**：选定 cluster_id，生成公网证书，确认所有节点的 hostname/IP 清单。
2. **初始化 CA**：`pki init --import-existing`（已有内部 CA 时导入；无则新建）。
3. **为现网节点签发**：逐个节点本地生成密钥、提交 CSR、管理员批准、落盘到新目录。
4. **双写期**：`pki` 与旧 `coordinator_tls`/`etcd_tls` 同时配置，`pki` 优先但保留旧连接可用。
5. **切换**：确认所有节点 `ACTIVE`、`trust_bundle_converged=1` 后，移除旧配置。
6. **清理**：删除旧证书文件，更新 runbook。

约束：迁移期间不得同时存在两个 Active Issuer（`single → ha3` 扩容时尤其注意）。

---

## 23. 验收标准

1. 单节点：`pki init` 一条命令产出可启动配置；HTTP 管理端可登录、可看实时监控。
2. 三核心：bootstrap token 建群一次成功，任一核心故障后 ≤15 秒恢复签发。
3. 空配置 edge 启动后自动申请；管理员批准后 1 分钟内 `ACTIVE`；审批前无法连接 etcd/Coordinator/Relay。
4. 每节点恰 1 张内部证书；全集群恰 0 或 1 张公网证书。
5. 管理员浏览器不装任何证书即可登录（HTTP 与 HTTPS 均可）。
6. 任何 API 都无法取得 CA 私钥或节点私钥（含 base64/加密包/备份）。
7. NTRIP TLS 拒绝自签、内部 CA、私钥不匹配、SAN 不覆盖；公网证书可被外部接收机验证。
8. 节点证书 30 天自动续期，续期期间无连接中断（含 etcd 客户端）。
9. Issuing CA 轮换走完四段，全程无节点失去信任，旧 CA 30 天后才移除。
10. 吊销后 ≤10 分钟 RCaster 服务拒绝该证书；CRL 分发路径可观测。
11. etcd 吊销行为有实测记录与 runbook。
12. 明文管理端的高风险操作有二次认证与审计标记。
13. 所有示例配置使用顶层 `pki`；`cluster.pki` 被启动校验拒绝。
14. Admin/Public 的 HTTP 与 HTTPS 监听不存在任何端口重叠。
15. etcd 在独立服务用户下可通过 `LoadCredential` 完成 mTLS；续期后按 runbook 逐节点滚动重启。

---

## 24. 剩余风险与需要拍板的问题

| # | 风险/待定 | 建议 |
|---|---|---|
| R1 | 三副本 Issuing CA 私钥，任一核心节点被攻破即全代泄漏 | 接受该可用性/安全折中；核心节点必须物理隔离、磁盘加密、最小化登录权限；泄漏时紧急轮换 CA |
| R2 | 管理员审批是 edge 首次入群的唯一安全边界 | 提供短指纹比对 + 冲突告警；批量场景用预授权 token |
| R3 | HTTP 管理端 = 明文密码 | 默认绑环回；文档给 VPN/反代方案；高风险操作标记审计 |
| R4 | etcd 不认 CRL，吊销做不到 100% 即时 | 实测 + 短有效期 + 严重时轮换 CA，三重兜底 |
| R5 | 单张公网证书被 NTRIP TLS 和 Public HTTPS 共用，一旦泄漏影响面大 | 这是「不要一堆证书」的代价；提供 `tls_private_key` 独立路径以便轮换时零停机 |
| R6 | 节点证书 SAN 需预先知道所有访问名（含未来 IP） | `pki renew --add-san` 支持无中断追加；文档要求在扩容前先更新 SAN |
| R7 | RCaster etcd client 可热重载，但外部 etcd server 不热加载服务器证书 | runbook 明确区分两者；使用 `LoadCredential` 时 renewal 后必须逐节点滚动重启 etcd |
| R8 | etcd 以其它用户运行时无权读取 `rcaster` 源私钥 | 使用 systemd `LoadCredential`；容器部署使用受控 `0640` 凭据副本 |

---

## 25. 参考

- etcd Transport security: https://etcd.io/docs/v3.6/op-guide/security/
- etcd Authentication/RBAC: https://etcd.io/docs/v3.6/op-guide/authentication/
- rustls: https://docs.rs/rustls/
- rcgen（`CertificateSigningRequestParams` / `SanType::URI`）: https://docs.rs/rcgen/0.13.2/
- webpki-roots: https://docs.rs/webpki-roots/
- SPIFFE ID 规范: https://github.com/spiffe/spiffe/blob/main/standards/SPIFFE-ID.md
- 项目内相关文档：`docs/rcaster-deployment-guide.md`、`deploy/systemd/rcaster.service`、`docs/runbooks/ntrip-compatibility-matrix.md`

---

## 附录 A：v1 → v2 差异速查

| 主题 | v1 | v2 |
|---|---|---|
| Admin TLS | `tls_mode: off/optional/required` | 独立端口双监听 `admin_bind` + `admin_plain_bind`，只做服务器证书认证 |
| 身份目录 | `/etc/rcaster/pki/node` | `/var/lib/rcaster/pki/node`（systemd 可写） |
| 申请认证 | 服务端发 activation token，无认证轮询 | 节点自选 secret，服务端存哈希，轮询必须出示 |
| CA 轮换 | 一条在线流程 | 四段式状态机 + 离线签名子命令 |
| core 定义 | etcd Raft member | RCaster 角色（etcd client 即可） |
| 建群模板 | 仅三核心 | single / ha3 / expand |
| 续期阈值 | 30 天续期 + 14/7/1 天告警并列 | 30 天续期，14/7/1 为失败升级阶梯 |
| 节点状态 | 无退役/失联 | 新增 RETIRED / ORPHAN |
| NTRIP TLS 私钥分发 | 默认 mTLS 分发 | 默认本地投放，mTLS 可选 |
| 公网证书 | 独立 `ntrip_tls` 段 | 复用 `tls_certificate`，强制单张 |
| 身份校验 | 文档要求，无落点 | 明确 URI SAN + 目标主机名 + caster_id 校验与代码落点 |

### 附录 A.1：v2 → v3 差异速查

| 主题 | v2 | v3 |
|---|---|---|
| 配置位置 | 顶层 `pki` 与 `cluster.pki` 混用 | 统一为顶层 `pki` |
| 双监听端口 | 示例端口冲突 | HTTP/HTTPS 使用不同端口；校验通配地址重叠 |
| `CURRENT` | 文本指针文件与目录路径矛盾 | 原子切换的目录符号链接 |
| 可变 PKI 路径 | `/etc` 与 `/var/lib` 混用 | 全部可变材料位于 `/var/lib/rcaster/pki` |
| etcd 私钥读取 | 未解决 rcaster/etcd 用户权限冲突 | systemd `LoadCredential`；容器用受控凭据副本 |
| Issuing CA 副本 | `hot` / `sealed` 两种模式 | 只保留三核心 `hot` 三副本 |
| Admin mTLS | `disabled` / `optional` / `required` | 不支持浏览器客户端证书 |
| NTRIP 公网验证 | 可显式关闭 | 不可关闭，自签一律拒绝 |
| 任意节点管理 | 只定义监听，没有转发流程 | 增加边缘节点到 Active Issuer 的 mTLS 命令路由 |
| `ISSUED` 状态 | 声称 etcd 侧未授权 | 可连接 etcd 做自检，未 `ACTIVE` 前禁止数据路由 |
| CA 离线备份 | 自定义 RCKR 加密容器 | 使用标准 PKCS#8 文件 + 加密离线介质 |

---

## 附录 B：错误码

| Code | 场景 |
|---|---|
| `PKI_CSR_INVALID` | CSR 解析/签名失败 |
| `PKI_ACTIVATION_INVALID` | secret 不匹配 |
| `PKI_ACTIVATION_CONSUMED` | secret 已用 |
| `PKI_REQUEST_EXPIRED` | 申请超时 |
| `PKI_NOT_APPROVED` | 未批准即取证书 |
| `PKI_ISSUER_UNAVAILABLE` | 无 Active Issuer |
| `PKI_LEASE_LOST` | 签发中失去 lease |
| `PKI_CA_GENERATION_MISMATCH` | 代次不一致 |
| `PKI_CERT_CHAIN_INVALID` | 证书链/时间/SAN 校验失败 |
| `PKI_PRIVATE_KEY_FORBIDDEN` | 任何私钥读写请求 |
| `NTRIP_CERT_SELF_SIGNED` | 自签证书 |
| `NTRIP_CERT_INTERNAL_CA` | 内部 CA 签发 |
| `NTRIP_CERT_KEY_MISMATCH` | 私钥与证书不匹配 |
| `NTRIP_CERT_SAN_MISSING` | SAN 未覆盖期望名 |
| `NTRIP_CERT_UNTRUSTED` | 无法验证到公网根 |

---

`[PKI 统一身份与节点入群设计方案 v2]`
