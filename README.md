<div align="center">

# Rcaster

**Rust 实现的集群化 NTRIP Caster**

面向中小型地区的 RTK 差分数据分发、源站治理与多节点集群部署

[ 2RTK.com](https://2rtk.com) ·
[快速开始](#快速开始) ·
[系统架构](#系统架构) ·
[生产部署](docs/rcaster-production-deployment.md)

<sub>Product brand: 2RTK.com · Software: Rcaster</sub>

</div>

---

## 什么是 Rcaster

Rcaster 是一个使用 Rust 编写的高可用 NTRIP Caster，用于接收 GNSS 基站上传的
RTCM、BINEX、CMR 和 NMEA 数据，并将差分改正数据低延迟地转发给终端用户。

它不是只负责“把 TCP 连接接起来”的简单转发器。Rcaster 围绕区域级 RTK 服务设计，
提供源站准入、用户和 IP 配额、跨节点配额协调、源站 fencing、NEAR 虚拟源、
跨节点 Relay、管理门户、公网地图、统一节点 PKI、审计和签名滚动升级。

**主要场景：** 中小型地区的 RTK 物理网络、区域 Caster 服务、多节点边缘部署

## Rcaster

| | Rcaster 的做法 |
|---|---|
| 单机快速部署 | Standalone 模式使用本地 redb，不依赖 etcd |
| 多节点共同服务 | Cluster 模式通过 etcd 共享账户、配置、配额和源站路由 |
| 避免同一挂载点双源 | Source claim、generation 和 connection fencing |
| 跨节点访问同一源 | 按需建立 mTLS gRPC Relay，未使用时自动释放 |
| 终端请求最近基站 | NEAR 根据 GGA 位置和源站健康状态自动选源 |
| 统一节点身份 | Rust PKI、mTLS、自动续期、吊销和 CA 轮换 |
| 可视化运维 | 内置管理端、公网地图、实时监控、健康检查和 Prometheus 指标 |
| 低延迟数据面 | Rust + Tokio，有界广播通道，慢订阅者隔离 |

## 核心能力

### NTRIP 与数据面

- 支持 NTRIP 1/2 source、client、sourcetable 和 keep-alive。
- 支持 RTCM2、RTCM3、BINEX、CMR/CMR+ 和 NMEA framing 与校验。
- RTCM3 支持 MSM、1005/1006 基站点位和 1033 接收机信息解析。
- 支持明文 TCP 与公网可信 TLS 证书的 NTRIP TLS。
- 每个 mountpoint 同时只有一个活动源。
- 有界 fan-out、慢订阅者限流和断连保护。
- 数据包、码率、CRC、有效帧、数据新鲜度和历史趋势指标。

### 源站治理与配额

- 支持 `observe` 和 `enforce` 两种源站准入模式。
- 可校验格式、MSM 版本、有效帧数、纠偏数据、CRC 和未知字节比例。
- 支持用户 session、用户名、IP 和 CIDR 配额。
- 源站连接与客户端 IP 配额分开统计。
- 支持源站冷却、黑名单、连接断开和管理端批量操作。
- 账户、配置和挂载点 revision 与准入事务绑定，避免旧状态继续生效。

### 集群与高可用

- etcd 保存共享账户、挂载点、配置、session、source route 和运行状态。
- Config、account、blacklist、source 和 session 使用 Watch 收敛。
- Admission Coordinator 合并并发请求，统一计算跨节点用户/IP 配额。
- Caster lease、source generation 和 connection ID 组成 fencing 边界。
- 节点失去 lease 后停止接收新连接并释放现有数据流。
- 支持本地 Coordinator 和独立 mTLS gRPC Coordinator。
- 支持跨节点 Relay、容量上限、空闲回收和故障退避。

### NEAR 虚拟源

- 默认合成挂载点为 `AUTO_NEAR`，可在集群配置中统一修改。
- 根据客户端 GGA 位置选择最近的可用 RTCM3 源。
- 过滤无位置、无纠偏数据或格式不兼容的源。
- 支持日期变更线、HDOP、位置跳变和 hysteresis。
- 切换前先建立新订阅，避免客户端进入无数据死路。
- 对 GGA 输入速率和查询并发进行限制。

### Web、安全与运维

- 管理端提供账户、挂载点、源站、会话、配置、升级、PKI 和审计管理。
- 公网端提供站点地图、STR 目录、登录、实时卫星图和码率历史。
- 管理端支持 HTTP/HTTPS、CSRF、API Token 和 WebSocket Origin 校验。
- 内部服务使用统一节点证书、mTLS、service token 和 CRL。
- 节点证书支持自动续期、吊销和离线 Root CA 轮换。
- 支持 readiness、liveness、Prometheus 指标和告警规则。
- 支持签名升级、审批、A/B slot、健康检查和回滚。

## 系统架构

```mermaid
flowchart LR
    S["NTRIP Sources<br/>RTCM / BINEX / CMR / NMEA"]

    subgraph Cluster["Rcaster Cluster"]
        E[("etcd")]
        C["Admission Coordinator"]
        A["Caster A<br/>Source Owner"]
        B["Caster B<br/>Edge / Relay"]
        D["Caster C<br/>Edge / Relay"]
        W["Admin / Public Web"]
    end

    Q["NTRIP Clients"]

    S --> A
    A <--> E
    B <--> E
    D <--> E
    C <--> E
    A -->|"mTLS gRPC Relay"| B
    A -->|"mTLS gRPC Relay"| D
    B --> Q
    D --> Q
    W --> E
```

集群只共享控制面和路由状态。原始差分数据保留在 Source Owner 节点内存中，
不会写入 etcd，也不会默认复制到所有 Caster。其他节点仅在存在订阅者时，
通过内部 mTLS Relay 按需读取。

## 两种部署模式

| | Standalone | Cluster |
|---|---|---|
| 适用场景 | 单机、开发、设备联调、小型服务 | 区域多节点、高可用、水平扩展 |
| 共享状态 | 本地 redb | etcd |
| 配额协调 | 单进程 | Admission Coordinator + etcd |
| 源站故障切换 | 由源站重新连接 | Source claim + generation fencing |
| 跨节点 Relay | 不需要 | 支持 |
| 节点身份 | 可选 | 统一 PKI + mTLS |
| 推荐生产拓扑 | 单节点或主备 | 3 个 core + 多个 edge |

对于中小型地区服务，推荐使用 3 个 core 节点承载 etcd、Coordinator 和 Issuer，
根据覆盖范围与接入量部署多个 edge Caster；公网 HTTP 入口可由 Nginx 或
同等反向代理统一收敛。

## 快速开始

### 环境要求

- Rust 1.88 或更高版本
- Cargo
- Linux、macOS 或 Windows

默认构建使用项目内置的 protoc 二进制，不要求系统预装 `protoc`。

### 构建

```bash
git clone https://github.com/Rampump/Rcaster.git
cd Rcaster
cargo build --release --locked
```

### 运行 Standalone 示例

```bash
target/release/rcaster import-accounts \
  --database ./accounts.redb \
  --input examples/standalone.accounts.json

target/release/rcaster serve \
  --config examples/standalone.caster.json
```

本地 NTRIP listener 默认位于 `127.0.0.1:2101`。示例账户仅用于开发：

- 管理员：`admin` / `admin123`
- 普通用户：`owner` / `change-me`
- NTRIP1 示例挂载点：`C63`

**部署前必须替换所有示例密码、账户、证书和测试配置。**

### 构建全部功能

```bash
RTKLIB_SOURCE_DIR=/path/to/RTKLIB \
  cargo build --release --locked --all-features
```

### Cluster 部署

1. 使用 `rcaster pki init --profile ha3` 初始化离线 Root CA 和节点身份。
2. 为 core 节点签发身份证书并建立三成员 etcd quorum。
3. 发布共享 Caster Config，启动 Admission Coordinator。
4. 启动 core Caster，确认 lease、Watch、PKI 和 readiness。
5. 启动 edge 节点，通过 Enrollment 审批后加入集群。
6. 验证源站 claim、跨节点 Relay、配额、证书续期和告警。

完整的当前生产拓扑、端口、etcd mTLS、统一 PKI、Nginx 和 edge 入群步骤见
[Rcaster 生产部署基线](docs/rcaster-production-deployment.md)。故障处置步骤见
[Rcaster 运维手册](docs/runbooks/rcaster.md)。

## 构建与测试

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

带 etcd 的集成测试：

```bash
RCASTER_ETCD_ENDPOINT=http://127.0.0.1:2379 \
  cargo test --workspace --locked
```

带 RTKLIB 的全功能测试：

```bash
RTKLIB_SOURCE_DIR=/path/to/RTKLIB \
  cargo test --workspace --all-features --locked
```

数据面压测示例：

```bash
cargo run -p rcaster-service --example data_plane_soak --locked -- \
  --sources 10 --subscribers 1000 --duration-s 60 --rate-kib 1
```

## 仓库结构

| 路径 | 作用 |
|---|---|
| `crates/rcaster-core` | NTRIP 协议、账户模型、格式 demux、STR 和 fencing |
| `crates/rcaster-service` | 数据面、集群、Relay、Web、PKI、健康检查和升级 |
| `crates/rcaster-app` | 主程序、配置、备份和运维命令行 |
| `crates/rcaster-rtklib` | 可选 RTKLIB 隔离 worker |
| `proto/` | Admission 与 Relay gRPC 协议 |
| `examples/` | Standalone、Cluster 和示例账户 |
| `deploy/` | systemd、sysusers 和 Prometheus 资源 |
| `docs/runbooks/` | 运维、兼容性和地图配置 |
| `tools/` | Web E2E、NEAR 验证和辅助工具 |

## 项目状态

Rcaster 已覆盖核心协议、并发准入、故障恢复、集群 fencing、Web 门户和统一 PKI，
并完成 72 小时数据面 soak。生产上线前仍应在目标网络、DNS/LB、真实接收机和
目标集群上完成部署验收，不应直接使用仓库中的示例凭据或测试证书。

在 2 vCPU / 2 GiB core 上使用真实 RTCM 数据验证到 18,000 个同时在线订阅者；
生产保守基线为单节点 10,000 订阅者。容量和故障恢复记录见
[2026-11-29 集群测试](docs/deployment-evidence/2026-11-29/README.md)。

已知边界：

- TCP/TLS 连接不会在节点故障时无缝迁移，NTRIP 客户端需要重连。
- 原始差分数据不写入 etcd，不提供跨节点的历史数据回放。
- RTCM2、BINEX 和 CMR 当前以 framing/校验为主，完整语义解析以 RTCM3 为主。
- RTKLIB FFI 是可选能力，需要本地 native source。
- 管理端和公网端使用原生 HTML/CSS/JavaScript，不依赖独立 Node 构建链。

## 文档

- [生产部署基线](docs/rcaster-production-deployment.md)
- [生产端口与防火墙](docs/rcaster-production-port-plan.md)
- [V3 PKI 验收清单](docs/rcaster-v3-pki-acceptance-checklist.md)
- [运维与故障处置手册](docs/runbooks/rcaster.md)
- [NTRIP 兼容性矩阵](docs/runbooks/ntrip-compatibility-matrix.md)
- [公网地图瓦片配置](docs/runbooks/public-map-tiles.md)
- [Web E2E 测试说明](tools/web-e2e/README.md)
- [NEAR 真实数据验证说明](tools/near-e2e/README.md)
- [Prometheus 告警规则](deploy/prometheus/rcaster-alerts.yml)

---

<div align="center">

**Rcaster** · Rust NTRIP Caster for regional RTK networks

[2RTK.com](https://2rtk.com)

</div>
