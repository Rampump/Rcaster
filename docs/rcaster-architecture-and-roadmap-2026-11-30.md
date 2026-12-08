# Rcaster 整体架构设计与长期发展规划（2026-12 → 2028-11）

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.0（Proposed） |
| 编制日期 | 2026-11-30 |
| 架构基线 | Rcaster @ `3f751d4`，叠加 2026-11-29 集群容量与故障恢复证据 |
| 适用范围 | Rcaster 服务端、CLI、Web 门户、部署与运维体系 |
| 读者 | 产品/技术负责人、后端与前端工程师、SRE、安全负责人 |
| 文档定位 | **演进式设计**：不推倒重来，基于已固化决策定义下一阶段架构边界与取舍 |

---

## 0. 如何阅读本文档

本文回答三个问题：

1. **系统现在处于什么状态**（第 1–2 章）：以可核对的事实和已固化决策为基线，不重复既有文档。
2. **下一阶段要解决什么架构问题**（第 3–4 章）：从质量属性场景出发，给出目标架构、限界上下文与关键机制设计。
3. **怎么分阶段落地、如何验收**（第 5–9 章）：ADR、技术取舍、24 个月路线图、SLO、治理与风险登记册。

本文中的所有数字与结论均来自仓库现有文档或代码（见附录 A）。**事实（Fact）、判断（Judgment）、建议（Proposal）分别标注**，不把推断当作已验证结论。

> 架构师立场：本方案刻意不追求"最优架构"，只追求**团队能维护、演进可回滚、每条约束都有证据**的架构。任何新抽象都必须在这份文档里说明它替代了什么、代价是什么。

---

## 1. 执行摘要

### 1.1 核心判断

Rcaster 已经越过"功能完备期"，进入**生产验收与规模化前夜**。当前主要矛盾不是缺功能，而是三件事：

| 矛盾 | 表现 | 证据 |
|---|---|---|
| **数据面吞吐上限** | Hub 全局 `Mutex<HashMap>` 在每包路径持锁，配合 `DataProfile` 克隆，把单节点容量钉在保守 10,000 订阅者 | 审计 P2-28；18,000 为实验室峰值，非生产承诺 |
| **控制面单点与收敛确定性** | Coordinator 单 owner 提供 993/s 准入能力，但 failover 窗口 1–5 s；lease 丢失后旧会话/源的收敛仍有 P0-2 残余风险 | Admission spike 方案 C；2026-11-28 全量代码审计 |
| **信任与运维完成度** | G3（真实公网 CA 接收机验证）、G4（上线批准）未完成；CA 轮换仍逐节点人工强制重签；95 条路由手写分发、双会话、standalone 大量 503 | V3 PKI 验收清单；API 清单 |

### 1.2 架构主张

> **保持"模块化单体 + 显式分层"，用受控的分片与 fencing 提升上限，用证据驱动门禁推进演进；不做微服务化重写，不做etcd 数据面化，不做全量数据复制。**

三条主线：

- **稳（0–3 个月）**：关闭 G3/G4，收敛审计残留，冻结文档状态，建立 SLO 基线。
- **强（3–9 个月）**：数据面 Hub 分片、控制面 owner 热备与分片预案、可靠性 fencing token、端到端可观测性。
- **广（9–24 个月）**：管理面平台化、区域联邦（目录联邦 + 按需 Relay），在业务确需时再谈多租户边界。

### 1.3 明确的非目标（沿用并强化）

继承 `rust-rewrite-plan.md` 的非目标，并补充本规划边界：

- 不把 etcd 当差分数据路径或高频消息队列；**不增加每包 etcd 流量**。
- 不做 NTRIP 客户端挂载点与 owner 强绑定。
- 不做计费、多租户（除非业务方正式立项，见 §4.6）。
- 不做 on-demand 外部上游拉流。
- 不为"以后可能扩容"提前部署空集群；Standalone → Cluster 是单向、按需升级。
- 不引入 Node 前端构建链；不引入新的通用消息中间件作为数据面组件。
- **不在 12 个月内把单体拆成微服务**（理由见 ADR-001）。

---

## 2. 现状架构与约束

### 2.1 系统上下文（C4 Level 1）

```mermaid
flowchart LR
    GNSS["GNSS 基站<br/>RTCM / BINEX / CMR / NMEA"]
    CLIENT["NTRIP 客户端<br/>RTK 接收机 / 测绘终端"]
    ADMIN["运维与管理员<br/>Web 门户 / CLI"]
    OPS["监控系统<br/>Prometheus / 告警"]

    subgraph RC["Rcaster 区域集群"]
        CORE["Core 节点 ×3<br/>etcd quorum / Coordinator / Issuer"]
        EDGE["Edge 节点 ×N<br/>数据面接入 / Relay"]
        WEB["Admin + Public Web<br/>统一门户（Nginx 同源）"]
    end

    GNSS -->|"NTRIP Source"| EDGE
    GNSS --> CORE
    EDGE -->|"NTRIP Client"| CLIENT
    CORE --> CLIENT
    EDGE <-->|"mTLS gRPC Relay"| CORE
    ADMIN --> WEB
    WEB <--> CORE
    OPS --> CORE
    OPS --> EDGE
```

### 2.2 容器与模块视图（C4 Level 2）

```mermaid
flowchart TB
    subgraph CLIENTLAYER["接入层"]
        NTRIP["NTRIP Listener<br/>明文 TCP / 公网 TLS"]
        WEBIN["HTTP 监听器 ×5<br/>Admin / Public / Health / Enrollment"]
    end

    subgraph DATA["数据面（内存态，不落盘）"]
        HUB["Hub<br/>mountpoint → 订阅者广播"]
        NEAR["NEAR 虚拟源<br/>GGA 就近选源"]
        RELAY["Relay Manager<br/>跨节点按需 mTLS 流"]
    end

    subgraph CONTROL["控制面"]
        ADM["Admission<br/>session / IP / CIDR 配额"]
        COORD["Admission Coordinator<br/>批量单写者"]
        CLAIM["Source Claim<br/>generation + fencing"]
        RT["Cluster Runtime<br/>lease / watch / recovery"]
    end

    subgraph TRUST["信任面"]
        PKI["统一 PKI<br/>Root 离线 / Issuing 在线 / CRL"]
        AUTH["账户 / Token / CSRF / Origin"]
    end

    subgraph OPSP["运维面"]
        UP["签名升级 / A-B slot / 回滚"]
        BK["etcd 与 redb 备份 / 恢复"]
        OBS["Health / Metrics / Audit"]
    end

    CORE["rcaster-core<br/>协议 / 格式 / 模型 / FenceGuard"]
    ETCD[("etcd<br/>控制面与路由状态")]
    REDB[("redb<br/>Standalone 本地状态")]

    CLIENTLAYER --> DATA
    DATA --> CORE
    ADM --> COORD
    COORD --> ETCD
    CLAIM --> ETCD
    RT <--> ETCD
    RT -.-> REDB
    TRUST --> CLIENTLAYER
    TRUST --> CONTROL
    OPSP --> CONTROL
    OPSP --> DATA
```

**关键边界（必须保持）**：原始 RTCM/BINEX/CMR 数据只存在于 Source Owner 节点内存；其他节点仅在有订阅者时按需建立 Relay。这条边界是整个架构的成本模型基础，任何"把数据放到 etcd / 消息队列"的提议都应默认拒绝。

### 2.3 已固化的架构决策（不要轻易推翻）

| 决策 | 结论 | 关键理由 | 证据 |
|---|---|---|---|
| Admission 实现 | 方案 C：单 owner 批量合并（batch=16, window=5ms） | A/B 在热点用户与 NAT IP 场景被单 record CAS 串行化（102–141/s）；C 达到 993/s、p99 19–24 ms | `2026-11-22-etcd-admission-spike.md` |
| 差分数据存储 | 仅内存 + 按需 Relay，不写 etcd | 避免高频数据进入共识层；成本与延迟可控 | README §系统架构 |
| 源站所有权 | claim + generation + connection_id + runtime_epoch 多重 fencing | 防止旧源/旧节点继续发布 | `source_claim.rs` |
| RTKLIB 集成 | 受监督子进程 worker + 可选 FFI，C 源码不 vendored | 隔离 native 风险，纯 Rust 解码为主路径 | `2026-11-22-rtklib-isolation-spike.md` |
| PKI 体系 | Root 离线 / Issuing 在线仅 core / 每节点一证 / 独立 Enrollment 端口 / 双监听 | 推翻 v1 的浏览器客户端证书与强制 TLS 等 4 项冲突 | `2026-11-27-rcaster-unified-pki-enrollment-design.md` ADR-1~10 |
| 统一门户 | 不合并两套 JS 应用，iframe 嵌入 Admin，必须经 Nginx 同源 | 避免重写 6000+ 行 Admin 前端，保留既有 CSRF/session 安全 | `2026-11-28-unified-web-portal-design.md` |
| Watch 健康 | 18 s progress + 30 s idle timeout | 12,000 档 EOF 抖动修复，不改写原容量结论 | `etcd_watch.rs:11-12` |
| 运维状态 | 保留在 etcd；节点健康在内存；不增加每包 etcd 流量 | 控制面与数据面隔离 | `2026-11-24-operational-completeness.md` |

### 2.4 容量与质量基线（事实）

| 维度 | 已验证数值 | 性质 |
|---|---|---|
| 订阅者规模 | 18,000 成功（724,098,286 B），RSS 459 MiB，CPU 40.6% | 实验室峰值，2 vCPU / 2 GiB core |
| 生产保守基线 | 10,000 订阅者 / 2C2G core | 官方建议 |
| 连接硬上限 | `max_connections=3000`（3100 尝试 → 峰值 3000，超出即释放） | 配置默认 |
| 默认订阅上限 | `max_subscribers=2500`，`accept_rate=1000/s`，lease 30 s | 配置默认 |
| 准入吞吐 | 热点用户 993.47/s、NAT IP 993.64/s、p99 19–24 ms（本地） | Spike 环境，非生产 SLO |
| 跨地域准入 | 20 ms RTT → p99 76 ms；250 ms RTT → p99 556 ms | 仿真，需真实链路复测 |
| 故障恢复 | etcd 单成员停机，quorum 仍在，1 源 + 4 订阅未中断 | 五节点验收 |
| 稳定性 | 72 h soak 四组全部退出码 0、零重启；最长 259,200 s | G0 通过 |
| 备份 | etcd 每 15 min 快照、保留 672 份（7 天），RPO ≤15 min | 设计值，需演练验证 RTO |
| API 面 | 95 条路由（Admin 76 / Public 13 / Health 3 / 入网 3），86 条 JSON | 手写顺序匹配 |

### 2.5 当前约束清单

- **技术约束**：Rust 2024 / MSRV 1.88；`rcaster-service/src` 约 39k 行（`admin.rs` 6145 行、`ntrip_server.rs` 2505 行、`cluster_runtime.rs` 2360 行）；原生 HTML/CSS/JS 内嵌，无 Node 构建链。
- **协议约束**：NTRIP 1/2 兼容、RTCM3 语义解析为主，RTCM2/BINEX/CMR 仅 framing/校验。
- **运维约束**：目标是中小型地区网络，部署形态为 3 core + N edge，系统管理员数量有限。
- **验收约束**：G0 已过，G1/G2 内部通过，G3/G4 未完成；部分计划文档状态与 11-29 实际结果不一致，存在状态漂移。
- **不可回退约束**：CT 与 API 行为已被 E2E 工具链覆盖，任何分发器/路由重构必须保持 95 条路由的外部契约。

---

## 3. 架构问题诊断

### 3.1 质量属性场景（Quality Attribute Scenarios）

| 属性 | 刺激 | 期望响应 | 当前状态 | 优先级 |
|---|---|---|---|---|
| 可扩展性 | 单 core 从 10k 增至 20k 订阅者 | 线性资源增长，p99 不劣化 | 18k 时系统可用内存仅剩 202 MiB；20k 因 TCP 缓冲风险停止测试 | 高 |
| 数据面性能 | 高频 RTCM3 包 fan-out 到 1000 订阅者 | 每包路径无全局互斥、无大对象克隆 | Hub 全局 `Mutex<HashMap>`；每 16 KB 块 clone `DataProfile` | 高 |
| 可用性 | Coordinator owner 节点故障 | 新 owner 在 SLO 内接管，旧 owner 指令失效 | 选举退避 1–5 s + jitter；旧 owner 指令无 epoch 校验 | 高 |
| 可靠性 | Caster lease 丢失 | 旧 lease 会话与源立即收敛，不出现双源 | P0-2 部分修复：有 unhealthy 广播，但无完整 `cancel_all()` + epoch fencing | 高 |
| 一致性 | 跨节点并发准入 | 配额不超限、generation 单调递增 | 方案 C 已解决吞吐；跨 RTT 延迟未生产验证 | 中 |
| 可运维性 | 新增/修改一个管理 API | 局部改动、可测试、不顺序敏感 | 95 条 `if path ==` 链式匹配；全量快照每请求构建 | 中 |
| 安全 | 节点证书到期/吊销 | 自动续期，吊销快速生效 | CRL 30 天；吊销不保证立即关闭既有 Relay/会话；CA 轮换人工 | 高 |
| 可演进性 | 文档与代码状态一致性 | 决策可追溯、状态可验证 | 多份 11-24 文档仍写 "pending/未部署"，与 11-29 结果冲突 | 中 |

### 3.2 风险根因分析

```mermaid
flowchart TD
    A["规模天花板"] --> A1["Hub 全局锁"]
    A --> A2["每包 DataProfile clone"]
    A --> A3["每请求全量 STR 快照"]
    B["可用性缺口"] --> B1["Coordinator 单 owner"]
    B --> B2["lease 丢失收敛无 fencing token"]
    B --> B3["升级锁 keepalive 不读响应"]
    C["运维复杂度"] --> C1["95 路由手写分发"]
    C --> C2["双会话 / 双 CSRF"]
    C --> C3["standalone 下 503 但 UI 可见"]
    D["信任面未完成"] --> D1["G3 公网接收机未验证"]
    D --> D2["CA 轮换人工强制重签"]
    D --> D3["吊销不即时生效"]
```

**根因归类**：

1. **共享可变状态过粗**（A1/A2/A3）：锁粒度和对象生命周期没有按 mountpoint 切分。
2. **失效语义依赖检测而非证明**（B2/D3）：系统能"发现"旧状态，但不能"证明"某条指令已过期。
3. **边界未在类型/路由层表达**（C1/C2/C3）：外部契约靠约定而非结构保证。

---

## 4. 目标架构

### 4.1 架构原则（带取舍）

| 原则 | 含义 | 我们放弃什么 |
|---|---|---|
| P1 数据面/控制面严格分离 | 每包决策只用内存与本地状态；etcd 只承载控制面 | 放弃跨节点实时一致性视图与全局历史回放 |
| P2 单写者 + 批量合并 | 冲突域内保持确定性，避免分布式锁串行化 | 放弃写路径的水平线性扩展（用分片而非去掉单写者） |
| P3 Fencing 优先于检测 | 每个特权操作携带可比较的 epoch/generation，旧 token 一律拒绝 | 放弃"检测后再补偿"的简单实现 |
| P4 渐进演进而非重写 | 保持 crate 边界与外部契约，按阶段替换热点 | 放弃架构纯净度与一次性重构快感 |
| P5 证据驱动承诺 | 每个容量/SLO 数字绑定测试证据与测试条件 | 放弃营销式的大数字宣传 |
| P6 可逆性优先 | 新机制必须可开关、可回滚、可与旧机制并存 | 放弃"一步到位"的简洁 |
| P7 安全默认 | mTLS、最小权限、离线 Root、不给私钥的 API | 放弃部分部署便利性 |

### 4.2 限界上下文与模块边界（DDD 视角）

| 限界上下文 | 责任 | 核心不变量 | 当前代码落点 | 目标边界 |
|---|---|---|---|---|
| 协议适配 | NTRIP 请求/响应、帧切分、格式识别 | 帧完整性与 CRC；不解释业务语义 | `rcaster-core::{ntrip, protocol}` | 保持纯函数化，不依赖 `service` |
| 数据分发 | mountpoint 订阅、fan-out、慢订阅者隔离、NEAR | 单挂载点单活动源；慢消费者不影响他人 | `hub.rs`、`near.rs`、`relay.rs` | **引入 shard 边界**，按 mountpoint 分片 |
| 准入治理 | 用户/IP/CIDR 配额、源准入、revision 绑定 | 配额不超限；旧 revision 不生效 | `admission.rs`、`coordinator_admission.rs` | 保持单写者；增加 epoch 校验与分片预案 |
| 集群协调 | lease、watch、source route、故障恢复 | generation 单调；lease 失效即停流 | `cluster_runtime.rs`、`source_claim.rs` | 增加 `owner_epoch` 作为跨上下文契约 |
| 身份与信任 | 账户、Token、PKI、证书生命周期 | 私钥不出节点；PENDING 节点无法入网 | `account_*.rs`、`pki_*.rs`、`admin_auth.rs` | 收敛为统一凭证语义，缩减双会话 |
| 运维控制 | 升级、备份、审计、健康检查 | 升级签名有效；A/B 可回滚 | `upgrade.rs`、`backup.rs`、`audit.rs` | 与配置版本化打通 |
| 可观测性 | 指标、告警、日志、追踪 | 指标不成为数据面瓶颈 | `health.rs`、`etcd_watch_metrics.rs` | 补齐 RED/USE 与 SLO 看板 |

**上下文映射关系**：

- 协议适配 → 数据分发：**Conformist**（上游是协议标准，下游不做转换）。
- 准入治理 ↔ 集群协调：**共享内核**（共享 `FenceGuard`、`owner_epoch`、generation 类型定义）。
- 身份与信任 → 所有上下文：**Open Host Service**（mTLS + service token + scope）。
- 运维控制 → 集群协调：**Anti-Corruption Layer**（升级/备份命令翻译为 etcd 事务，不直接暴露 etcd 细节）。

### 4.3 关键机制设计

#### 4.3.1 数据面：Hub 分片与零拷贝 fan-out

**问题**：全局 `Mutex<HashMap<String, SourceState>>` 让不同 mountpoint 互相阻塞，且每 16 KB 块 clone `DataProfile`。

**建议方案（ADR-003）**：

```mermaid
flowchart LR
    PKG["RTCM 包"] --> ROUTE{"mountpoint → shard"}
    ROUTE --> S0["Shard 0<br/>RwLock + 订阅者集合"]
    ROUTE --> S1["Shard 1"]
    ROUTE --> SN["Shard N"]
    S0 --> FAN["Arc<[u8]> / Arc<DataProfile><br/>引用计数广播"]
    S1 --> FAN
    SN --> FAN
    FAN --> SUB["订阅者<br/>各自有界队列"]
    FAN --> SLOW["慢消费者<br/>隔离/丢弃/断连"]
```

设计要点：

1. **分片键 = mountpoint**，固定 N 个 shard（初始 N=CPU 核数，配置项，默认 8）。跨分片操作只有 STR 快照聚合，走独立的最终一致缓存，不进入每包路径。
2. 订阅者集合用 `RwLock<HashMap<ConnId, Subscriber>>`，发布路径只持读锁；增删订阅持写锁。
3. 数据负载用 `Arc<[u8]>` / `Arc<DataProfile>` 共享，消除每订阅者大对象克隆。
4. 慢消费者判定已有阈值（10 s / 60 s / 0.8 / 0.1 / 2 Mbps，见 `hub.rs`），保留策略，但把计数从全局锁移到 shard 本地。
5. 分片数量可运行时配置但**启动时固定**，避免热迁移复杂度。

**取舍**：放弃"全局一致订阅视图"与简单实现；获得按 mountpoint 隔离的故障域和近线性扩展。**不承诺**立刻达到 20k，目标是把 18k 时的内存/CPU 余量从 202 MiB 提升到可安全运营的水平，具体上限由复验确定。

#### 4.3.2 控制面：单写者热备 + 分片预案

**问题**：Coordinator owner 故障退避 1–5 s；跨地域 RTT 下 p99 达 556 ms（仿真）。

**阶段化方案**：

- **近期（阶段 0–1）**：保持单 owner，增加 standby 预热连接与配置缓存；缩短 owner liveness 检测（当前 200 ms）后的切换路径；把 batch_size/window 从固定 16/5 ms 改为按队列深度自适应（上限受 p99 约束）。
- **中期（阶段 1–2）**：引入 `owner_epoch`（etcd 单调计数器），所有准入响应携带 epoch；Caster 侧拒绝 epoch 小于本地已知值的响应。这同时解决 P0-2 的旧 owner 指令问题。
- **远期（阶段 2–3，按需）**：按 `hash(user_id/ip)` 分成 K 个写域，每域一个 owner。仅当实测单 owner 成为瓶颈（持续 > 70% CPU 或准入 p99 超 SLO）才启动。

**取舍**：分片会显著提高选主、监控与恢复复杂度，并可能引入跨分片配额漂移；因此**默认不分片**，把它作为有触发条件的升级路径，而非目标状态。

#### 4.3.3 可靠性：Fencing Token 契约

**问题**：lease 丢失后，旧 owner 可能仍持有会话/源状态；P0-2 仅部分修复。

**建议契约**：

| Token | 产生者 | 消费者 | 语义 |
|---|---|---|---|
| `caster_lease_id` | etcd lease | 所有控制面操作 | 节点存活证明，lease 失效即无效 |
| `runtime_epoch` | 进程启动 | source claim / relay / 升级 | 区分进程重启前后的状态 |
| `source_generation` | Coordinator Txn | hub / relay / NEAR | 单调递增，旧 generation 一律拒绝 |
| `owner_epoch`（新增） | Coordinator 选主 Txn | 所有准入客户端 | 单调递增，旧 owner 响应一律拒绝 |
| `connection_id` | 源连接建立 | claim/activate/release | 防止旧连接释放新源 |

**收敛流程（lease 丢失）**：

```mermaid
sequenceDiagram
    participant E as etcd
    participant C as Cluster Runtime
    participant H as Hub / Relay
    participant N as 新 Owner

    E-->>C: keepalive 失败
    C->>E: TTL 窗口内重试同一 lease
    E-->>C: 确认 lease 失效
    C->>H: 广播 unhealthy + 旧 lease_id/epoch
    H->>H: cancel_all(旧 lease) / close_sources(旧 generation)
    C->>E: 申请新 lease + owner_epoch++
    N->>E: 重新 claim / 恢复路由
```

**验收条件**：故障注入测试中，旧 owner 的延迟响应到达 Caster 时必须被拒绝，且不产生配额双计或双源。

#### 4.3.4 多区域扩展：目录联邦 + 按需 Relay

**目标形态**（阶段 3，业务驱动）：

```mermaid
flowchart LR
    REG1["区域 A 集群<br/>源站 + 本地订阅者"]
    REG2["区域 B 集群<br/>源站 + 本地订阅者"]
    DIR["全局目录服务<br/>STR 聚合 / 源健康 / 区域亲和"]
    GSLB["GSLB / GeoDNS<br/>就近接入"]

    REG1 -->|"区域摘要"| DIR
    REG2 -->|"区域摘要"| DIR
    GSLB --> REG1
    GSLB --> REG2
    REG1 <-->|"仅订阅时建立<br/>跨区 mTLS Relay"| REG2
```

**设计约束**：

- 全局目录只传播**元数据**（STR、位置、健康、容量），不传播差分数据。
- 跨区域 Relay 仅在没有本地源时建立，带显式成本上限（带宽、并发、RTT）与熔断。
- 区域间不共享 etcd quorum；配额在区域内闭环，全局目录不参与准入事务。
- NEAR 查询优先本地源，跨区域作为最后手段并受策略开关控制。

**取舍**：放弃"全局统一配额"和"任意节点访问任意源的低延迟"；获得故障域隔离与可控的跨区带宽成本。这是与现有"数据不复制"原则一致的自然延伸。

#### 4.3.5 可观测性：从指标到 SLO

- **黄金信号**：饱和度（订阅数 / 连接数 / 每 shard 队列深度）、延迟（准入 p99、数据面端到端 p99）、流量（bytes/s、包/s）、错误（429、fence 拒绝、Watch 恢复次数）。
- **SLO 对象**：准入成功率、数据新鲜度、控制面可用性、升级成功率。
- **追踪**：为一次准入请求贯穿 `Caster → Coordinator → etcd` 的 trace id；Relay 打开链路单独打点。
- **反模式禁止**：指标采集不在每包路径上做跨 etcd 网络调用；审计/事件查询必须分页（当前固定 50 条无分页）。

### 4.4 数据架构

| 数据类型 | 存储 | 一致性 | 保留 | 备注 |
|---|---|---|---|---|
| 差分数据包 | 内存（Source Owner） | 无跨节点复制 | 不保留 | 不可持久化到 etcd |
| 账户 / 挂载点 / 配置 | etcd（Cluster）/ redb（Standalone） | 线性一致 + revision | 快照 15 min / 7 天 | 变更需 revision 绑定准入 |
| 会话 / IP 配额 | etcd `online/` | Coordinator 事务 | lease 到期即失效 | 每包不访问 |
| 源 claim / generation | etcd `runtime/` | CAS + generation 单调 | generation 永不删除 | 恢复时不得低于历史最大值 |
| 审计 / 事件 | 当前内存 + Web 查询 | 最终一致 | 待定义 | 阶段 1 补分页与保留策略 |
| 指标 / 健康 | Prometheus + 内存 | 最终一致 | 按 Prometheus 配置 | 不写 etcd |

**迁移规则**：Standalone → Cluster 是单向升级路径；Cluster → Standalone 需要显式数据导出/导入工具，不作为常规回滚手段。

### 4.5 安全架构演进

- 保持 ADR-1~10：Root 离线、Issuing 仅 core、每节点一证、Enrollment 独立端口、API 不返回私钥。
- 阶段 0 完成 G3：真实公网 CA 的 NTRIP TLS 握手与持续拉流验证；DNS/LB/OCSP/端口放行纳入验收。
- 阶段 1 补齐：证书轮换批量编排（替代逐节点 `pki renew --force`）、吊销时主动关闭既有 Relay/会话。
- 阶段 2 收敛：双登录/双 CSRF 统一为单一身份语义（保留 admin scope 校验，不弱化后端权限）。

### 4.6 多租户边界（条件性）

当前明确不做多租户与计费。若业务立项，建议采用**租户 = 独立 cluster_id + 共享物理集群**的软隔离模型，而不是在现有数据结构里加 `tenant_id` 字段：

- 优点：复用现有 cluster 作用域与 PKI 边界，避免把租户字段渗透到 95 条路由和所有 etcd key。
- 代价：租户级配额与审计需要新增聚合层；跨租户共享源需要显式授权。
- 触发条件：业务方确认 ≥3 个付费租户且要求账号/账单隔离。未触发前只保留 `cluster_id` 这一隔离原语，不做租户 API。

---

## 5. 架构决策记录（ADR）

### ADR-001: 保持模块化单体，不做微服务拆分

- **状态**：Accepted（2026-11-30）
- **背景**：`rcaster-service` 约 39k 行，单体体积大；常见建议是拆成 admission / hub / web / pki 四个服务。
- **决策**：保持 Rust workspace 内的模块化单体；通过 crate 边界、模块契约和 ADR 约束边界，而非进程边界。
- **备选**：① 微服务拆分；② 保持现状且不加任何约束。
- **取舍**：放弃独立部署与语言异构；获得零跨进程延迟、共享内存数据面、单一构建/升级链路。团队规模与领域边界尚不足以摊销微服务运维成本。
- **后果**：`admin.rs`（6145 行）仍需继续模块化；新增功能必须落在既有上下文边界内。
- **验证**：每阶段审查 crate 依赖方向，禁止 `rcaster-core` 反向依赖 `service`。

### ADR-002: 继续以单 owner 批量合并作为配额权威

- **状态**：Accepted（沿用并强化）
- **背景**：etcd 锁方案与 per-user CAS 方案在热点用户/NAT IP 场景被串行化。
- **决策**：保持 Coordinator 单 owner + 批量事务；改进热备与自适应批量，分片仅在触发条件下启用。
- **备选**：① 回到 etcd 锁；② 直接采用分片多 owner。
- **取舍**：放弃写路径线性扩展；获得跨节点配额的确定性与已验证的 993/s 吞吐。分片带来的跨分片漂移风险大于当前收益。
- **验证**：准入 p99 与热点用户吞吐纳入 SLO 看板；触发阈值见 §4.3.2。

### ADR-003: Hub 按 mountpoint 分片，数据用引用计数共享

- **状态**：Proposed
- **背景**：全局锁与大对象克隆是数据面主要上限。
- **决策**：引入固定数量 shard，按 mountpoint 路由；负载用 `Arc` 共享；STR 快照走独立缓存。
- **备选**：① 无锁数据结构（crossbeam/arc-swap）；② 按订阅者分组而非按 mountpoint。
- **取舍**：放弃全局一致快照与实现简洁；获得故障域隔离和低风险改造。选择 RwLock + Arc 而非无锁，是因为后者在 39k 行代码库中的正确性验证成本过高。
- **验证**：基准对比 10k/18k 档的 CPU、RSS、p99；必须保持 95 条 API 契约不变。

### ADR-004: 跨区域采用目录联邦 + 按需 Relay

- **状态**：Proposed（阶段 3 条件性）
- **背景**：多区域部署需求尚未确认，但架构应预留扩展路径。
- **决策**：区域间只同步元数据；差分数据按需跨区拉取；区域间不共享 etcd quorum。
- **备选**：① 全局 etcd 集群 + 数据复制；② 中心化数据中继。
- **取舍**：放弃全局一致与低延迟任意访问；获得故障域隔离与带宽成本可控。
- **验证**：跨区 Relay 的带宽/延迟上限与熔断策略必须有压测数据。

### ADR-005: 管理面保持原生前端 + iframe 过渡

- **状态**：Accepted（阶段性）
- **背景**：Admin 6145 行 Rust + 原生 JS，Public 1829 行；统一门户已用 iframe 收敛。
- **决策**：12 个月内不引入 React/Vue；优先修 API scope UI、分页、standalone 503 与双会话。
- **备选**：① 迁移到 SPA；② 保持完全独立两个门户。
- **取舍**：放弃前端工程化红利；保留现有 CSRF/session 安全和无 Node 构建链的部署约束。
- **验证**：前端 UX 审计 P0/P1 清零；E2E 全绿。

### ADR-006: 用 fencing token 修复 lease 失效收敛

- **状态**：Proposed
- **背景**：P0-2 部分修复，旧 lease 会话/源缺少可比较的过期证明。
- **决策**：新增 `owner_epoch` 并贯穿准入响应与 Caster 校验；lease 失效路径执行显式 `cancel_all` / `close_sources`。
- **备选**：① 仅延长 lease TTL 降低发生概率；② 每次操作前查询 etcd 确认 owner。
- **取舍**：放弃简单性；获得可证明的失效语义。延长 TTL 只能降低概率，查询 etcd 会把每包/每请求成本推高。
- **验证**：故障注入测试必须覆盖"旧 owner 延迟响应到达"场景。

### ADR-007: 容量承诺以证据绑定，生产基线 10k/2C2G

- **状态**：Accepted
- **背景**：18k 为实验室数据，12k 档曾因 Watch 抖动失败 1 例。
- **决策**：对外承诺 10k/节点；12k–15k 需目标环境复验；18k 仅作实验记录。Watch 修复后必须重跑完整档位。
- **备选**：① 直接以 18k 作为卖点；② 不给任何数字。
- **取舍**：放弃激进营销口径；获得可复现、可追责的容量声明。
- **验证**：每次发布附容量证据链接与测试条件。

### ADR-008: 文档状态以最新证据为准并强制同步

- **状态**：Accepted
- **背景**：`2026-11-24` 计划与报告仍写 pending/未部署，与 11-27/11-29 结果冲突。
- **决策**：文档头部必须标注状态与证据日期；冲突时以 `docs/工作日记.md`、验收清单与提交历史为准；阶段 0 完成状态同步。
- **备选**：① 保留历史文档原样；② 全部重写。
- **取舍**：放弃历史文档的原始时间切片纯粹性；获得可信任的单一事实来源。

---

## 6. 技术选型与取舍矩阵

| 关注点 | 候选 | 选择 | 放弃理由 | 可逆性 |
|---|---|---|---|---|
| 服务拆分 | 单体 / 微服务 | 模块化单体 | 团队规模小、数据面共享内存、微服务增加运维面 | 高（模块边界先行） |
| 共享状态 | etcd / redb / Redis / Postgres | etcd + redb（双模式） | 新增中间件会增加部署与故障域；Postgres 不解决共识问题 | 中 |
| 数据面分发 | 全局锁 / 分片 RwLock / 无锁 | 分片 RwLock + Arc | 无锁正确性验证成本高；全局锁已到上限 | 高（开关式灰度） |
| 准入协调 | etcd 锁 / per-user CAS / 批量 owner | 批量 owner（方案 C） | 已有实测数据支持 | 中（分片为后续路径） |
| 消息中间件 | etcd Watch / NATS / Kafka | etcd Watch | 不引入新组件；Watch 抖动已修复 | 低（涉及部署形态） |
| 前端 | 原生 JS+iframe / React/Vue SPA | 原生 JS+iframe | 无 Node 构建链、保留安全语义 | 中 |
| 可观测性 | Prometheus / OTLP 全链路 | Prometheus + 局部 trace | 全链路改造成本高，先覆盖准入与 Relay | 高 |
| 多租户 | cluster_id 隔离 / tenant_id 字段 | cluster_id（条件性） | 字段方案会渗透全部 key 与路由 | 中 |

---

## 7. 24 个月演进路线图

```mermaid
gantt
    title Rcaster 架构演进路线（2026-12 → 2028-11）
    dateFormat YYYY-MM-DD
    axisFormat %Y-%m
    section 阶段0 稳定化
    G3/G4 验收与发布冻结      :a0, 2026-12-01, 2027-03-01
    section 阶段1 容量与韧性
    Hub 分片与准入热备        :a1, 2027-03-01, 2027-09-01
    section 阶段2 平台化
    管理面收敛与 SLO 体系     :a2, 2027-09-01, 2028-03-01
    section 阶段3 区域联邦
    全局目录与跨区 Relay      :a3, 2028-03-01, 2028-12-01
```

### 阶段 0：稳定化与验收（2026-12 → 2027-02，3 个月）

| 项 | 内容 |
|---|---|
| 目标 | 关闭 G3/G4；消除 P0/P1 残留；建立 SLO 基线；统一文档状态 |
| 工作包 | ① 真实公网 CA 的 NTRIP TLS 与持续拉流、DNS/LB/OCSP/端口验收；② P0-2 lease 收敛 + owner_epoch 设计落地；③ 升级锁 keepalive 消费响应、Relay stream 空闲超时；④ Watch 修复后重跑 12k/15k/18k 容量档；⑤ 文档状态同步与发布冻结；⑥ API Token scope UI、分页、standalone UI 收敛 |
| 退出条件 | G3/G4 签字；审计 P0/P1 清零或有签署的例外；容量复验报告归档；95 条路由契约 E2E 全绿 |
| 主要风险 | 公网接收机兼容性不可控；文档同步与代码冻结冲突 |

### 阶段 1：容量与韧性（2027-03 → 2027-08，6 个月）

| 项 | 内容 |
|---|---|
| 目标 | 单节点生产容量从 10k 提升至有证据的 15k（暂定目标，以复验为准）；控制面 failover 进入 SLO |
| 工作包 | ① Hub 分片与 Arc 共享（ADR-003，灰度开关）；② STR 快照缓存与分页；③ Coordinator 自适应批量 + standby 热备；④ owner_epoch 全链路；⑤ RED/USE 指标与 SLO 看板；⑥ 证书批量轮换与吊销即时收敛 |
| 退出条件 | 10k/15k 双档压测通过且内存余量 ≥ 30%；故障注入覆盖旧 owner 响应；SLO 看板上线并运行 30 天 |
| 主要风险 | 分片后跨 mountpoint 操作语义变化；灰度开关导致双路径维护成本 |

### 阶段 2：平台化收敛（2027-09 → 2028-02，6 个月）

| 项 | 内容 |
|---|---|
| 目标 | 管理面从"可用"到"可运营"；降低新增功能成本 |
| 工作包 | ① 路由分发器结构化重构（保持 95 条外部契约）；② 双会话/双 CSRF 收敛为统一身份语义；③ 配置版本化与变更审计；④ 备份恢复 RTO 演练与自动化；⑤ 若触发多租户条件，引入 cluster_id 租户模型（ADR 另立） |
| 退出条件 | 新增 API 的标准成本可测量；恢复演练 RTO 达标；前端 UX 审计清零 |
| 主要风险 | 路由重构的外部契约回归；身份语义收敛影响既有客户端 |

### 阶段 3：区域联邦（2028-03 → 2028-11，9 个月）

| 项 | 内容 |
|---|---|
| 目标 | 支持多区域独立部署与就近接入，跨区带宽成本可控 |
| 工作包 | ① 全局目录服务（STR 聚合 + 健康 + 容量）；② 跨区域 Relay 成本上限与熔断；③ GSLB/GeoDNS 接入；④ 区域级配额闭环与区域亲和 NEAR；⑤ 多区域故障演练 |
| 退出条件 | 两区域实测：本区域故障不影响另一区域；跨区 Relay 有明确带宽/延迟 SLO；无全局 etcd quorum 依赖 |
| 主要风险 | 跨区链路质量不可控；目录一致性延迟导致错误选源 |

### 阶段依赖关系

```
阶段 0 ──> 阶段 1 ──> 阶段 2 ──> 阶段 3
  │           │           │
  └── 未完成不得进入 1    └── 多租户为条件分支，不阻塞阶段 3
```

---

## 8. 质量属性目标与验收

### 8.1 SLO 草案（目标值，需阶段 0 基线校准）

| SLO | 目标 | 测量方法 | 当前证据 |
|---|---|---|---|
| 单节点生产容量 | 10,000 订阅者 / 2C2G core | 容量压测 + 30 天运行 | 已验证 |
| 单节点扩展目标 | 15,000 订阅者，内存余量 ≥30% | 目标环境压测 | 未验证（Watch 修复后待复验） |
| 准入成功率 | ≥ 99.9%（不含客户端违规） | Coordinator 指标 | 本地 spike 993/s |
| 准入延迟 p99 | ≤ 50 ms（同区域） | 端到端 trace | 19–24 ms（本地） |
| 数据新鲜度 | 端到端 p99 ≤ 1 s（同区域） | 时间戳采样 | 72 h soak 稳定 |
| 控制面可用性 | 99.9%/月 | etcd + Coordinator 探测 | 单成员故障已验证 |
| 备份 RPO | ≤ 15 min | 快照间隔 | 设计值 15 min |
| 恢复 RTO | ≤ 30 min（待演练校准） | 恢复演练 | 未验证 |
| 升级回滚 | ≤ 5 min | A/B slot 演练 | 机制已实现 |

### 8.2 测试与门禁策略

- **Gate 0（已过）**：72 h soak、四组零重启。
- **Gate 1（部分）**：G1/G2 内部通过；G3/G4 待完成。
- **架构守护测试**：crate 依赖方向、`rcaster-core` 无 `service` 依赖、每包路径无 etcd 调用（通过代码扫描或 tracing 断言）。
- **回归门禁**：95 条 API 契约 E2E、NTRIP 兼容性矩阵、NEAR 55/55 真实数据集。
- **性能门禁**：任何数据面改动必须跑 10k 档基准并对比基线，不允许仅凭局部 benchmark 合入。

---

## 9. 治理与团队协作

### 9.1 决策与变更流程

1. 新横切决策必须写 ADR（本文模板），包含 Status / Context / Decision / Alternatives / Consequences / Verification。
2. ADR 状态流转：`Proposed → Accepted → Deprecated / Superseded by ADR-XXX`。
3. 涉及数据面每包路径、etcd key 空间、证书信任链的改动，必须至少一名架构评审人签字。
4. 文档与代码同 PR：功能 PR 必须更新对应 runbook / API 清单 / 状态标注。

### 9.2 模块职责建议

| 角色 | 负责边界 |
|---|---|
| 协议/数据面 owner | `rcaster-core`、`hub.rs`、`ntrip_server.rs`、`relay.rs`、`near.rs` |
| 控制面 owner | `cluster_runtime.rs`、`admission*.rs`、`source_claim.rs`、etcd key 空间 |
| 信任与运维 owner | `pki_*.rs`、`upgrade.rs`、`backup.rs`、部署基线 |
| 前端/门户 owner | `admin.rs`、`public.rs`、统一门户、E2E |
| SRE | SLO 看板、告警、容量复验、恢复演练 |

> 在团队规模较小的现实下，一人可兼多角色，但**边界必须明确**，否则 P0-2 这类跨上下文问题无人认领。

### 9.3 技术债管理

- 每阶段预留 20% 工时处理审计残留与文档同步。
- 技术债条目必须绑定可验证的关闭条件（测试、指标、报告），不写"待优化"。
- ADR-008 要求：任何状态变更必须在同一 PR 内同步文档，否则视为未完成。

---

## 10. 风险登记册

| ID | 风险 | 影响 | 概率 | 缓解措施 | 触发条件 |
|---|---|---|---|---|---|
| R1 | Hub 分片引入跨 mountpoint 语义回归 | 数据面错误分发 | 中 | 灰度开关 + 95 路由 E2E + 10k 基准 | 分片上线前 |
| R2 | Coordinator 单 owner 仍是瓶颈 | 准入 p99 上升 | 中 | 监控 CPU/p99，达阈值启动分片预案（ADR-002） | 持续 >70% CPU 或 p99 超 SLO |
| R3 | 旧 lease 指令导致双源/双计 | 数据一致性事故 | 中 | owner_epoch fencing + 故障注入 | P0-2 未关闭前 |
| R4 | 公网接收机与 CA 链不兼容 | G3 无法通过 | 中 | 提前采集真实接收机样本、兼容性矩阵 | 阶段 0 |
| R5 | 跨区域链路质量差 | 跨区 Relay 体验差 | 高 | 成本上限、熔断、区域亲和优先 | 阶段 3 立项前 |
| R6 | 路由重构破坏外部契约 | 管理端/客户端回归 | 中 | 契约测试先行、分阶段替换 | 阶段 2 |
| R7 | 文档状态漂移导致错误决策 | 重复实现或误判完成度 | 高 | ADR-008 + 阶段 0 同步 + PR 门禁 | 持续 |
| R8 | 容量数字被误用为生产承诺 | 过度售卖与事故 | 中 | ADR-007，所有材料标注测试条件 | 持续 |
| R9 | 多租户提前立项 | 架构被 tenant_id 渗透 | 低 | 保持 cluster_id 隔离原语，条件触发 | 业务方提出 ≥3 租户 |
| R10 | 团队规模不足以维护双路径 | 灰度开关长期不收敛 | 中 | 每阶段设定强制收敛日期 | 阶段 1 结束 |

---

## 附录 A：事实来源清单

| 主题 | 文件 |
|---|---|
| 系统定位、能力、双模式、已知边界 | `README.md` |
| 原始目标与非目标、etcd key/lease/fencing | `rust-rewrite-plan.md` |
| Admission A/B/C 基准与取舍 | `docs/superpowers/reports/2026-11-22-etcd-admission-spike.md` |
| RTKLIB 隔离结论 | `docs/superpowers/reports/2026-11-22-rtklib-isolation-spike.md` |
| PKI ADR-1~10 与安全边界 | `docs/superpowers/specs/2026-11-27-rcaster-unified-pki-enrollment-design.md` |
| 统一门户设计 | `docs/superpowers/specs/2026-11-28-unified-web-portal-design.md` |
| 全量代码审计（2 P0 / 15 P1 / 52 P2） | `docs/superpowers/reports/2026-11-28-full-code-audit.md` |
| API 路由清单与门户交互问题 | `docs/api/backend-api-inventory-2026-11-28.md` |
| G0–G4 门禁与已知边界 | `docs/rcaster-v3-pki-acceptance-checklist.md` |
| 集群容量与故障恢复证据 | `docs/deployment-evidence/2026-11-29/README.md` 及 `docs/deployment-evidence/2026-11-29/cluster-capacity-20261129-132759/SUMMARY.md` |
| 开发/验收时间线 | `docs/工作日记.md` |
| 生产部署基线 | `docs/rcaster-production-deployment.md` |
| 模块实现细节 | `crates/rcaster-core/src`、`crates/rcaster-service/src`、`crates/rcaster-app/src` |

## 附录 B：术语表

| 术语 | 含义 |
|---|---|
| Caster | NTRIP 服务端节点 |
| Source / Mountpoint | 差分数据源 / 逻辑挂载点 |
| Generation | 源代数，单调递增，用于 fencing |
| Fencing | 阻止过期持有者继续操作的机制 |
| Lease | etcd 租约，节点存活证明 |
| Coordinator | 跨节点准入批量决策的单写者 |
| Relay | 有订阅时按需建立的跨节点 mTLS 数据流 |
| NEAR | 基于 GGA 位置就近选源的虚拟挂载点 |
| STR | Sourcetable 记录 |
| Issuing / Root CA | 在线签发 CA / 离线根 CA |
| G0–G4 | V3 PKI 与生产发布门禁阶段 |

## 附录 C：与现有文档的关系

- 本文是**架构层总纲**，不替代 `rust-rewrite-plan.md`（原始详细设计）、`docs/rcaster-production-deployment.md`（部署基线）、`docs/runbooks/rcaster.md`（故障处置）。
- 本文的 ADR 是**新增决策层**；PKI 的 ADR-1~10 仍以原设计文档为准，本文不重复定义。
- 冲突处理顺序：验收清单/部署证据 > 工作日记 > 计划文档状态标注 > 历史方案说明。
