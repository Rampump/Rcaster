# Rcaster 生产部署基线

状态：当前生产方案
更新日期：2026-11-29
适用范围：Rcaster 0.1.1 及之后版本的 V3 统一节点 PKI 集群

本文是 Rcaster 面向生产环境的主部署入口。端口以
[`rcaster-production-port-plan.md`](rcaster-production-port-plan.md) 为准，
PKI 验收范围以
[`rcaster-v3-pki-acceptance-checklist.md`](rcaster-v3-pki-acceptance-checklist.md)
为准。旧版手工多证书方案只用于兼容已有部署，不再作为新集群默认流程。

## 1. 推荐拓扑

面向中小型地区，推荐从以下拓扑开始：

```text
                     管理浏览器 / 公网用户
                              |
                 https://<节点域名>/ (443)
                              |
              +---------------+---------------+
              |               |               |
           core-a          core-b          core-c
       Rcaster + etcd   Rcaster + etcd   Rcaster + etcd
       Coordinator      Coordinator      Coordinator
       Active Issuer    standby          standby
              |               |               |
              +--------- etcd quorum ---------+
                              |
                    mTLS Relay / Admission
                              |
                 +------------+------------+
                 |                         |
              edge-01                   edge-02
           NTRIP + Web                NTRIP + Web
```

角色约定：

- 三个 core 节点组成 etcd quorum，同时运行 Rcaster 和 Admission Coordinator。
- 三个 core 都持有同一代次的 Issuing CA，但同一时刻只有一个 Active Issuer。
- edge 不持有 Issuing CA 私钥，通过 Enrollment 审批获得自己的节点证书。
- 每个节点只有一张内部节点证书，用于 etcd、Coordinator、Relay、Enrollment 和 Renewal。
- 管理员、公网用户和 NTRIP 用户都只使用用户名和密码，不使用客户端证书。
- 原始 RTCM/BINEX/CMR 数据只经过内存和 Relay，不写入 etcd。

单机或设备联调使用 Standalone 模式，不需要 etcd 和 Coordinator。不要为了
“以后可能扩容”提前部署空集群；需要多节点共享账户、配额和源站路由时再切到 Cluster。

## 2. 生产端口

公网节点只保留一个 Web 入口和一个 NTRIP 入口：

| 端口 | 范围 | 用途 |
|---:|---|---|
| `80/tcp` | 公网，可选 | HTTP 跳转和 ACME HTTP-01 |
| `443/tcp` | 公网 | 统一门户、Admin、Public API、WebSocket、Enrollment |
| `2102/tcp` | NTRIP 客户端 | NTRIP TLS，推荐生产使用 |
| `2101/tcp` | NTRIP 客户端，可选 | 明文 NTRIP，仅旧设备需要时开放 |
| `22/tcp` | 管理员固定 IP | SSH |

集群内部端口：

| 端口 | 来源 | 用途 |
|---:|---|---|
| `2379/tcp` | core 和已批准 edge IP | etcd Client API |
| `2380/tcp` | 仅其他 core | etcd Peer |
| `5757/tcp` | core 和已批准 edge IP | Admission Coordinator mTLS |
| `12102/tcp` | core 和已批准 edge IP | Relay mTLS |
| `7444/tcp` | core 和已批准 edge IP | 节点证书 Renewal mTLS |

本机回环端口：

| 端口 | 配置项 | 用途 |
|---:|---|---|
| `8443/tcp` | `public_plain_bind` | Public 后端 |
| `5758/tcp` | `admin_plain_bind` | Admin 后端 |
| `7443/tcp` | `pki.enrollment.bind` | core Enrollment 后端 |
| `9100/tcp` | `health_bind` | readiness、liveness 和 metrics |

Nginx 终止公网 HTTPS 后，将请求转发到这些回环端口。不要把 `5758`、
`5759`、`8443`、`8444`、`7443`、`7444`、`9100` 或 `12102` 直接暴露到
`0.0.0.0/0`。

## 3. 构建发布包

core 使用默认 features：

```bash
cargo build -p rcaster-app --release --locked
```

edge 不包含 CA 签发和轮换命令：

```bash
cargo build -p rcaster-app --release --locked --no-default-features
```

目标系统 glibc 低于构建机时，使用 Zig 交叉构建。例如 Debian 12 目标：

```bash
cargo zigbuild -p rcaster-app --release --locked \
  --target x86_64-unknown-linux-gnu.2.36

cargo zigbuild -p rcaster-app --release --locked --no-default-features \
  --target x86_64-unknown-linux-gnu.2.36
```

发布前验证：

```bash
sha256sum target/.../rcaster
target/.../rcaster --help
target/.../rcaster pki --help
```

edge 二进制必须看不到 `init`、`bootstrap-server`、`offline` 和
`rotation` 命令。

## 4. 目录与权限

```text
/opt/rcaster/rcaster

/etc/rcaster/
  caster.json
  pki/pin-root.txt

/var/lib/rcaster/pki/
  node/CURRENT/node.crt
  node/CURRENT/node.key
  node/CURRENT/node-chain.pem
  trust/trust-bundle.pem
  issuing-ca/<generation>.crt
  issuing-ca/<generation>.key
  service-token
  public/fullchain.pem
  public/private-key.pem
  crl/client.crl
```

要求：

- 服务用户为 `rcaster`，私钥和 `service-token` 权限为 `0600`。
- 可变 PKI 材料位于 `/var/lib/rcaster/pki`，不要放在受保护的 `/etc`。
- Root CA 私钥只保存在加密离线介质，签发后从服务器删除临时副本。
- Issuing CA 私钥只分发到 core，不进入 etcd、Git、网页响应或普通日志。
- edge 只安装 Root pin、trust bundle 和自己的节点身份。

## 5. 首次建群顺序

### 5.1 初始化 Root CA 和 core-a 身份

在 core-a 执行一次：

```bash
sudo install -d -m 0750 -o rcaster -g rcaster /var/lib/rcaster/pki
sudo install -d -m 0700 -o root -g root /root/rcaster-root-export

sudo /opt/rcaster/rcaster pki init \
  --profile ha3 \
  --cluster-id production \
  --caster-id core-a \
  --hostname core-a.example.com \
  --ip 203.0.113.10 \
  --root-export /root/rcaster-root-export \
  --state-dir /var/lib/rcaster/pki \
  --pin-out /etc/rcaster/pki/pin-root.txt \
  --config-out /etc/rcaster/core-a.json \
  --bootstrap-core core-a \
  --bootstrap-core core-b \
  --bootstrap-core core-c \
  --bootstrap-token-out /root/rcaster-bootstrap-tokens
```

完成后把 Root CA 私钥转移到离线介质，并删除服务器上的临时副本。三个
bootstrap token 必须分别交给 core-a、core-b、core-c，不能复用。

### 5.2 etcd quorum 前签发 core 身份

etcd Client/Peer 使用 mTLS，因此 core-b/core-c 必须先取得节点证书。可临时
启动 core-a 的 bootstrap Enrollment：

```bash
sudo -u rcaster /opt/rcaster/rcaster pki bootstrap-server \
  --config /etc/rcaster/core-a.json \
  --bind 0.0.0.0:7443
```

core-b/core-c 分别提交自己的 CSR：

```bash
sudo -u rcaster /opt/rcaster/rcaster pki enroll \
  --config /etc/rcaster/core-b.json
```

确认 `pki status` 为 `ACTIVE` 后停止 bootstrap server。正式 Enrollment 随后
由 core 的 Nginx `443` 入口提供。

### 5.3 启动三成员 etcd

使用仓库中的
[`etcd-rcaster.service.example`](../deploy/systemd/etcd-rcaster.service.example)
作为基线，替换节点名、地址和初始集群。systemd 通过 `LoadCredential` 注入节点证书：

```ini
LoadCredential=node.crt:/var/lib/rcaster/pki/node/CURRENT/node.crt
LoadCredential=node.key:/var/lib/rcaster/pki/node/CURRENT/node.key
LoadCredential=trust-bundle.pem:/var/lib/rcaster/pki/trust/trust-bundle.pem
```

etcd 使用 `https://` Client/Peer URL，并启用 `client-cert-auth` 和
`peer-client-cert-auth`。三台重复执行：

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now etcd
sudo etcdctl endpoint health --cluster \
  --endpoints=https://core-a.example.com:2379,https://core-b.example.com:2379,https://core-c.example.com:2379 \
  --cacert=/var/lib/rcaster/pki/trust/trust-bundle.pem \
  --cert=/var/lib/rcaster/pki/node/CURRENT/node.crt \
  --key=/var/lib/rcaster/pki/node/CURRENT/node.key
```

三个 endpoint 全部 healthy 后才能启动 Caster 集群。

### 5.4 启动 Admission Coordinator

三个 core 都运行同一个 coordinator，通过 etcd lease 选出一个 leader，其余
进程保持 standby。使用
[`rcaster-coordinator-start.sh`](../deploy/scripts/rcaster-coordinator-start.sh)
和
[`rcaster-coordinator.service.example`](../deploy/systemd/rcaster-coordinator.service.example)。

Coordinator 同时要求：

- etcd mTLS；
- `5757` 服务端 mTLS；
- 与本节点 Caster 相同的 service token；
- 节点证书 SAN 覆盖客户端实际连接的域名或 IP。

不要只在一台 core 部署 Coordinator。单实例会重新引入准入单点故障。

### 5.5 启动 core Caster

`pki init` 生成的配置必须根据实际入口调整。以下是 Nginx 统一 `443`
入口下的核心字段：

```json
{
  "bind": "0.0.0.0:2101",
  "admin_plain_bind": "127.0.0.1:5758",
  "public_plain_bind": "127.0.0.1:8443",
  "health_bind": "127.0.0.1:9100",
  "http_proxy": {
    "trusted_cidrs": ["127.0.0.1/32", "::1/128"]
  },
  "pki": {
    "role": "core",
    "cluster_id": "production",
    "caster_id": "core-a",
    "identity_dir": "/var/lib/rcaster/pki/node",
    "trust_bundle": "/var/lib/rcaster/pki/trust/trust-bundle.pem",
    "root_pin_file": "/etc/rcaster/pki/pin-root.txt",
    "service_token_file": "/var/lib/rcaster/pki/service-token",
    "hostnames": ["core-a.example.com"],
    "ips": ["203.0.113.10"],
    "issuer": {
      "enabled": true,
      "generation": 1,
      "certificate_file": "/var/lib/rcaster/pki/issuing-ca/1.crt",
      "key_file": "/var/lib/rcaster/pki/issuing-ca/1.key"
    },
    "enrollment": {
      "bind": "127.0.0.1:7443",
      "urls": [
        "https://core-a.example.com",
        "https://core-b.example.com",
        "https://core-c.example.com"
      ],
      "require_approval": true,
      "pending_ttl_s": 1800
    },
    "renew": {
      "bind": "0.0.0.0:7444",
      "urls": [
        "https://core-a.example.com:7444",
        "https://core-b.example.com:7444",
        "https://core-c.example.com:7444"
      ],
      "lead_days": 30,
      "jitter_s": 3600
    }
  },
  "cluster": {
    "etcd_endpoints": [
      "https://core-a.example.com:2379",
      "https://core-b.example.com:2379",
      "https://core-c.example.com:2379"
    ],
    "cluster_id": "production",
    "caster_id": "core-a",
    "runtime_epoch": "core-a-2026-11-29",
    "relay_endpoint": "core-a.example.com:12102",
    "relay_bind": "0.0.0.0:12102",
    "coordinator_endpoints": [
      "https://core-a.example.com:5757",
      "https://core-b.example.com:5757",
      "https://core-c.example.com:5757"
    ]
  }
}
```

注意：

- `pki` 必须在配置顶层，不能写在 `cluster.pki`。
- `enrollment.bind` 只监听本机，由 Nginx 从 `443` 转发。
- `admin_bind`、`public_bind`、`tls_bind` 等可选入口按需配置；未使用就不要开启。
- `runtime_epoch` 在节点重装时更换，用来隔离旧的 source claim。
- `coordinator_endpoint` 与 `coordinator_endpoints` 不能同时出现。
- core-b/core-c 只有 `caster_id`、地址、证书 SAN 和 `runtime_epoch` 不同；
  Issuing CA 私钥按轮换方案部署，但只有 Active Issuer 执行在线签发。

启动后检查：

```bash
sudo systemctl enable --now rcaster
curl -fsS http://127.0.0.1:9100/health/live
curl -fsS http://127.0.0.1:9100/health/ready
```

## 6. edge 入群

edge 只安装公开信任材料和自己的配置：

```bash
sudo install -d -m 0750 -o rcaster -g rcaster \
  /var/lib/rcaster/pki/trust
sudo install -m 0644 trust-bundle.pem \
  /var/lib/rcaster/pki/trust/trust-bundle.pem
sudo install -m 0644 pin-root.txt \
  /etc/rcaster/pki/pin-root.txt
```

edge 配置保留与 core 相同的集群端点，但不配置 `issuer.enabled=true`：

```json
{
  "pki": {
    "role": "edge",
    "cluster_id": "production",
    "caster_id": "edge-01",
    "hostnames": ["edge-01.example.com"],
    "ips": ["198.51.100.20"],
    "issuer": { "enabled": false },
    "enrollment": {
      "urls": [
        "https://core-a.example.com",
        "https://core-b.example.com",
        "https://core-c.example.com"
      ],
      "require_approval": true,
      "pending_ttl_s": 1800
    }
  }
}
```

提交申请：

```bash
sudo -u rcaster /opt/rcaster/rcaster pki enroll \
  --config /etc/rcaster/caster.json
```

管理员必须核对 `caster_id`、角色、SAN、CSR 指纹和来源地址后再批准。审批
前 edge 不得连接 etcd、Coordinator 或 Relay；activation secret 是一次性的。

## 7. Nginx 与 WebSocket

公网证书方案可从
[`rcaster.conf.example`](../deploy/nginx/rcaster.conf.example)
开始。若使用内部节点证书作为统一 HTTPS 入口，则参考
[`rcaster-443-internal-ca.conf.example`](../deploy/nginx/rcaster-443-internal-ca.conf.example)。

路由：

```text
/                         -> 127.0.0.1:8443
/app.js                   -> 127.0.0.1:8443
/api/v1/*                 -> 127.0.0.1:8443
/admin/*                  -> 127.0.0.1:5758
/cluster/v1/enrollment/*  -> https://127.0.0.1:7443  (仅 core)
```

必须保留 WebSocket 的 `Upgrade`、`Connection` 和
`X-Forwarded-Proto` 头，并把读写超时设置为一小时以上。Enrollment 代理需要
再次验证 core 节点证书，可从
[`rcaster-enrollment-core.conf.example`](../deploy/nginx/rcaster-enrollment-core.conf.example)
引入。

## 8. NTRIP TLS

NTRIP TLS 只接受公网可信证书。自签证书和内部节点证书不能替代公网证书。

导入：

```bash
sudo -u rcaster /opt/rcaster/rcaster pki ntrip import \
  --certificate fullchain.pem \
  --private-key private-key.pem \
  --expected-name caster.example.com \
  --certificate-out /var/lib/rcaster/pki/public/fullchain.pem \
  --private-key-out /var/lib/rcaster/pki/public/private-key.pem
```

配置：

```json
{
  "tls_bind": "0.0.0.0:2102",
  "tls_certificate": "/var/lib/rcaster/pki/public/fullchain.pem",
  "tls_private_key": "/var/lib/rcaster/pki/public/private-key.pem",
  "tls_expected_names": ["caster.example.com"]
}
```

证书 SAN 必须覆盖接收机实际连接的域名或 IP。失败导入不能覆盖上一份可用证书。

## 9. 上线验收

至少完成以下检查：

1. 三个 etcd endpoint 在 mTLS 下全部 healthy，`member list` 为 3。
2. 所有 core/edge 的 `pki status` 为 `ACTIVE`，Root pin 和 Issuer generation 正确。
3. 每个节点 `health/live` 和 `health/ready` 正常。
4. `rcaster_cluster_dependency_healthy` 的 lease、config、blacklist、sources 和 accounts 都为 1。
5. 从任一节点创建账户和挂载点，五个节点均能收敛。
6. 源站上传后，从其他节点订阅同一挂载点，确认 Relay 数据连续。
7. 停止一个 etcd 成员，quorum 和 readiness 保持；恢复后成员重新健康。
8. 停止当前 Coordinator leader，15 秒 TTL 内出现新 leader。
9. 使用真实 NTRIP 接收机验证 NTRIP TLS 证书链和持续数据。
10. 审批、拒绝、续期、吊销、CRL 和 CA 轮换按验收清单逐项留证。

常用检查：

```bash
systemctl status etcd rcaster rcaster-coordinator nginx rcaster-firewall
ss -ltnp
journalctl -u rcaster -u rcaster-coordinator -u etcd --since "15 min ago"
```

## 10. 容量参考

2026-11-29 在 2 vCPU / 2 GiB 的单 core 上使用真实 COM3 RTCM 数据完成阶梯测试：

- 10,000 订阅者：全部成功，建议作为保守生产容量。
- 12,000～15,000：需要内核缓冲调优、持续压测和实时告警。
- 18,000：实验室峰值，全部连接成功，但系统余量已明显缩小，不作为生产承诺。

详细数据和限制见
[`deployment-evidence/2026-11-29/README.md`](deployment-evidence/2026-11-29/README.md)。

## 11. 已知边界

- NTRIP 的 TCP/TLS 会话不会在主节点故障时无缝迁移，客户端需要重连。
- 原始差分数据不写入 etcd，不提供跨节点历史回放。
- etcd 不会热加载续期后的证书；普通叶证书续期需要逐台重启 etcd，跨越
  CA 最终信任边界则必须三台同时进入维护窗口。
- 吊销后保证新连接和重连被拒绝，但不保证立即关闭所有已建立的数据流。
- Root CA、Issuing CA、service token、activation token 和生产用户密码不得进入 Git。
- 测试证据中明确标注为随机生成、一次性和不可用于生产的测试密码可以保留。
