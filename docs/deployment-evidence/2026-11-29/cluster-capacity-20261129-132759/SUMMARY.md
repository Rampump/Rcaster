# Rcaster 集群容量与故障恢复测试

- 测试时间：2026-11-29 13:27–14:07 CST
- 集群：`production`
- 节点：`core-a`、`core-b`、`core-c`、`edge-01`、`edge-win`
- Core 规格：2 vCPU / 2 GB RAM，无 Swap
- 数据源：本机 COM3，USB-SERIAL CH340，460800 bps 8N1，真实 RTCM 3.3
- 测试目标：真实 RTCM 扇出、订阅者容量、IP 配额、etcd 故障恢复和资源拐点

## 结论

本轮已验证 **18,000 个真实 NTRIP 订阅者同时在线并持续接收 RTCM 数据**。
`core-a` 在 18,000 订阅者时：

- `rcaster_subscribers=18000`
- `rcaster_connections=18001`（包含 1 个源站上传连接）
- Rcaster 进程 RSS 峰值约 **459 MiB**
- systemd cgroup `MemoryCurrent` 约 **530 MiB**
- Rcaster CPU 峰值约 **40.6%**
- 系统可用内存最低约 **202 MiB**
- readiness 在有效负载期间保持为 1

18,000 是本轮安全验证的最高值，不代表理论极限。继续到 20,000 会进一步压缩
约 200 MiB 的系统余量，存在 OOM 和内核 TCP 缓冲耗尽风险，因此按预设安全线停止。

面向生产建议：

- **保守容量：每台 2C2G core 10,000 订阅者**，保留约 500 MiB 内存和明显 CPU 余量。
- **较高容量：12,000–15,000 订阅者**，需要联调压测、内核缓冲调优和实时告警。
- **18,000 仅作为实验室峰值**，不建议直接作为生产承诺。
- 超过单节点容量时应增加 edge/core 节点，而不是继续压缩内存余量。

## 阶梯订阅者测试

所有订阅连接从 `core-a` 本机回环地址建立，并按不同 `127.0.0.x` 源地址分摊，
避免测试被默认单 IP 配额 16 提前截断。每个连接都通过真实 `MPCOREA` 挂载点
接收 COM3 上传的 RTCM 数据。

| 订阅者 | 成功 | 拒绝 | 失败 | 接收数据 | 结果 |
|---:|---:|---:|---:|---:|---|
| 1,000 | 1,000 | 0 | 0 | 55,290,502 B | 通过 |
| 2,000 | 2,000 | 0 | 0 | 34,389,987 B | 通过 |
| 4,000 | 4,000 | 0 | 0 | 64,987,722 B | 通过 |
| 6,000 | 6,000 | 0 | 0 | 91,232,800 B | 通过 |
| 8,000 | 8,000 | 0 | 0 | 109,126,445 B | 通过 |
| 10,000 | 10,000 | 0 | 0 | 239,758,530 B | 通过 |
| 12,000 | 11,999 | 1 | 0 | 445,880,555 B | 资源通过，1 次 Watch 抖动导致 EOF |
| 15,000 | 15,000 | 0 | 0 | 579,250,921 B | 通过 |
| 18,000 | 18,000 | 0 | 0 | 724,098,286 B | 通过，接近安全上限 |

机器可读结果：

- `subscriber-1000.json`
- `subscriber-2000.json`
- `subscriber-4000.json`
- `subscriber-6000.json`
- `subscriber-8000.json`
- `subscriber-10000.json`
- `subscriber-12000-round2.json`
- `subscriber-15000-round2.json`
- `subscriber-18000.json`

## 资源峰值

| 订阅者 | Rcaster CPU 峰值 | RSS 峰值 | 可用内存最低值 | load1 峰值 |
|---:|---:|---:|---:|---:|
| 2,000 | 5.8% | 69 MiB | 866 MiB | 0.08 |
| 4,000 | 11.3% | 118 MiB | 781 MiB | 0.27 |
| 6,000 | 18.9% | 166 MiB | 685 MiB | 0.24 |
| 8,000 | 14.7% | 216 MiB | 600 MiB | 0.20 |
| 10,000 | 17.9% | 260 MiB | 494 MiB | 0.35 |
| 12,000 | 24.3% | 327 MiB | 427 MiB | 0.54 |
| 15,000 | 35.6% | 394 MiB | 317 MiB | 2.74 |
| 18,000 | 40.6% | 459 MiB | 202 MiB | 2.56 |

原始逐秒采样位于 `samples/`。

## 连接上限与配额

### Listener 硬上限

默认 `max_connections=3000` 时，从 core-a 发起 3,100 个原始 TCP 连接：

- 客户端建立 TCP 连接：3,100/3,100
- 服务端 `rcaster_connections` 峰值：3,000
- 超过上限的连接被服务端立即释放
- 过程 CPU 峰值约 2.8%，RSS 约 148 MiB

证据：`tcp-connection-capacity.json`、`samples/core-a-raw3000.jsonl`

### Edge 到 Core 的单 IP 配额

edge-01 直接向 core-a 发起 24 个真实订阅连接：

- 成功：16
- `HTTP/1.1 429 Too Many Requests`：8
- 接收：134,208 B

说明 core-a 对 edge 来源 IP 的默认 16 session 配额生效。

证据：`edge-to-core-ip-quota.json`

## 跨节点 Relay

COM3 数据仅上传到 core-a 的 `MPCOREA`。随后分别从五个节点订阅同一个远端源：

| 订阅入口 | 接收字节 | 结果 |
|---|---:|---|
| core-a | 12,732 | 本地源 |
| core-b | 12,593 | Relay 通过 |
| core-c | 12,793 | Relay 通过 |
| edge-01 | 11,922 | Relay 通过 |
| edge-win | 12,708 | Relay 通过 |

证据：`relay-final.json`

## etcd 单成员故障恢复

测试期间停止 `core-c` 的 etcd，保留另外两个成员形成 quorum：

- core-a、core-b etcd endpoint 保持 healthy。
- core-a readiness 保持 1。
- 1 个源站和 4 个真实订阅连接保持在线，没有中断。
- 4 个订阅连接累计继续接收 120,952 B。
- 重启 core-c etcd 后，三个成员重新全部 healthy。

证据：

- `etcd-core-c-stop.txt`
- `etcd-core-c-down-check.txt`
- `etcd-core-c-start.txt`
- `etcd-core-c-recovered-check.txt`
- `etcd-member-failover-load.json`

## 发现的异常

### config Watch 周期性 unhealthy

测试前观察到 core 的 config dependency 在 0/1 间抖动，watch recoveries
计数快速增长。1000 订阅者测试的约 193 个采样中，core-a 有 1 次 readiness=0，
其他空闲节点也出现 4–7 次 readiness=0。

12,000 档中有 1 个连接在建立时收到 EOF，重试 10 次后失败；其余 11,999 个正常。
这与 config Watch 的瞬时 unhealthy 时间窗口一致。资源容量不是该次失败的原因。

后续修复已为 etcd Watch 增加主动 progress 请求：空闲时每 18 秒请求一次，
连续 30 秒没有任何响应才判定失活。新增的 35 秒空闲回归测试和 etcd 分区恢复测试
均已通过。本文件保留原始测试数据，因此没有把 12,000 档改写为全成功；修复后尚未
重新执行 18,000 档完整压测，不能把本地自动化通过等同于已重新完成容量验收。

## 测试后恢复

- 共享配置与 core-a 本地 listener 配置已恢复。
- 临时 quota、Hub 上限和 listener 上限已移除。
- 共享配置最终 generation：8。
- 各节点订阅者、连接、源站 session 均回到 0。
- 三台 etcd 成员全部 healthy。
- Windows edge 已停止，恢复测试前状态。
- COM3 测试源已停止。
- 证据目录不记录管理员密码、NTRIP 密码、Token 或私钥。

最终状态证据：

- `final-state-core-a.txt`
- `final-state-core-b.txt`
- `final-state-core-c.txt`
- `final-state-edge-01.txt`
- `final-etcd-health.txt`
- `final-edge-win.json`

## RTKLIB 说明

真实 COM3 RTCM 数据已通过 Rcaster 数据面、准入、STR 和跨节点 Relay 验证。
RTKLIB 全功能构建和 workspace all-features 测试由 GitHub Linux CI
（run `46228271104`）运行并通过。
Core 主机当前未安装 Rust 工具链和 RTKLIB source，因此没有在 core 主机原地执行
`cargo test --all-features`。
