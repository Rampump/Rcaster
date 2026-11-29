# RCaster 新手部署指南

本文面向第一次部署 RCaster 的读者，目标是回答四个问题：

1. 需要几台机器？
2. 每台机器负责什么？
3. 每台机器应该配置什么？
4. V3 内部 PKI、Admin HTTP/HTTPS、NTRIP TLS 和 etcd mTLS 怎么准备？

本文使用占位地址和占位域名，例如 `caster-a.example.com`、`relay-a.cluster.internal`。部署时必须替换成自己的真实域名、证书和随机密钥，不要把真实私钥、密码或内部拓扑提交到 Git。

> 当前生产部署请优先使用
> [`rcaster-production-deployment.md`](rcaster-production-deployment.md)。
> 本文保留为新旧配置字段、证书数量选择和常见错误参考；如果两处描述冲突，
> 以后者中的端口、绑定地址和节点证书流程为准。

> V3 已改变证书组织方式。当前部署请先阅读下面的“V3 当前推荐部署流程”；本文后半部分保留的是旧版手工多证书流程，只用于兼容既有部署，不再作为新集群的默认方案。

> 正式生产端口、云安全组、edge/core 入站和出站规则以
> [`rcaster-production-port-plan.md`](rcaster-production-port-plan.md) 为准。
> soak 测试端口已停用，不得用于生产部署。

## 目录

- [V3 当前推荐部署流程](#v3-当前推荐部署流程)
- [0. 最少需要多少证书](#0-最少需要多少证书)
- [1. 先选部署方式](#1-先选部署方式)
- [2. 集群中每台机器做什么](#2-集群中每台机器做什么)
- [3. 推荐三节点入门集群](#3-推荐三节点入门集群)
- [4. 端口规划](#4-端口规划)
- [5. 单机模式从零部署](#5-单机模式从零部署)
- [6. 集群模式从零部署](#6-集群模式从零部署)
- [7. HTTPS 与证书配置总表](#7-https-与证书配置总表)
- [8. 公网证书怎么配置](#8-公网证书怎么配置)
- [9. 内部 CA 和 mTLS 怎么生成](#9-内部-ca-和-mtls-怎么生成)
- [10. etcd TLS 配置](#10-etcd-tls-配置)
- [11. OCSP 与 CRL](#11-ocsp-与-crl)
- [12. 防火墙配置](#12-防火墙配置)
- [13. 账户和挂载点配置建议](#13-账户和挂载点配置建议)
- [14. 启动后的验证清单](#14-启动后的验证清单)
- [15. 备份](#15-备份)
- [16. 常见错误](#16-常见错误)
- [17. 生产上线前必须替换](#17-生产上线前必须替换)
- [18. 最小验收顺序](#18-最小验收顺序)

## V3 当前推荐部署流程

本节是 V3 的当前部署入口。V3 的核心原则是：

1. 每个节点只有一张内部节点证书，etcd、Coordinator、Relay、Admin、Enrollment 和 Renewal 全部复用。
2. 管理员、公网用户和 NTRIP 用户都不需要客户端证书。
3. Admin 和 Public 都可以直接监听 HTTP；需要 HTTPS 时再配置服务器证书。
4. NTRIP TLS 只允许公网可信证书，自签证书和内部 CA 证书会被拒绝。
5. 外部 edge 可以走公网，但必须通过一次性 bootstrap 或管理员审批获得内部节点证书。

完整发布门禁和测试场景见
[`rcaster-v3-pki-acceptance-checklist.md`](rcaster-v3-pki-acceptance-checklist.md)。

### V3.1 证书到底需要哪些

| 场景 | 内部节点证书 | 公网证书 | 管理员客户端证书 | NTRIP 客户端证书 |
|---|---:|---:|---:|---:|
| 单机，只跑明文 NTRIP + Admin HTTP | 0 | 0 | 0 | 0 |
| 单机，使用 Admin HTTPS/Public HTTPS | 0 | 1 张公网可信服务器证书 | 0 | 0 |
| 多节点集群，Admin/Public 使用 HTTP | 每节点 1 张 | 0 | 0 | 0 |
| 多节点集群，使用 NTRIP TLS | 每节点 1 张 | 1 张覆盖 NTRIP 入口的公网证书 | 0 | 0 |
| 多节点集群，使用 Public HTTPS | 每节点 1 张 | 可与 NTRIP TLS 共用 1 张公网证书 | 0 | 0 |

内部资产还包括：

- 1 个 Root CA 证书和 1 个离线 Root CA 私钥。
- 每个 core 节点一份 Issuing CA 证书和私钥副本；只有 Active Issuer 执行在线签发。
- Root CA 私钥不常驻服务器；Issuing CA 私钥不进入 etcd、Git、普通日志或网页响应。

### V3.2 正式生产端口

完整矩阵见
[`rcaster-production-port-plan.md`](rcaster-production-port-plan.md)。生产最小值：

| 范围 | 端口 | 用途 |
|---|---|---|
| 公网节点 | `80/tcp` | HTTP 跳转和 ACME，可选 |
| 公网节点 | `443/tcp` | 统一门户、Admin、Public API、Enrollment |
| 公网节点 | `2102/tcp` | NTRIP TLS |
| 公网节点 | `2101/tcp` | 明文 NTRIP，仅旧设备需要时启用 |
| 任意节点本机 | `8443/tcp` | Public 后端，只监听 `127.0.0.1` |
| 任意节点本机 | `5758/tcp` | Admin 后端，只监听 `127.0.0.1` |
| 任意节点本机 | `7443/tcp` | core Enrollment 后端，只监听 `127.0.0.1` |
| 任意节点本机 | `9100/tcp` | health 和 metrics，只监听 `127.0.0.1` |
| core 内部 | `2379/tcp` | etcd Client |
| core 内部 | `2380/tcp` | etcd Peer |
| core 内部 | `5757/tcp` | Coordinator |
| core/edge 内部 | `12102/tcp` | Relay |
| core 内部 | `7444/tcp` | Renewal mTLS |

正式生产不再使用 soak 的端口偏移方案。`5759` 和 `8444` 在统一 Nginx
入口模式下不需要开放；`7443` 通过 core 的 `443` 反向代理。

Renewal 当前必须直连 mTLS，只对 core 和已批准 edge IP 开放 `7444`。

### V3.3 目录与文件

```text
/etc/rcaster/
  caster.json                         # 节点配置
  pki/pin-root.txt                    # Root CA SPKI pin，公开文件

/var/lib/rcaster/pki/
  node/CURRENT -> node/<version>/     # Unix 原子切换目录
  node/<version>/node.crt             # 节点证书
  node/<version>/node.key             # 节点私钥，0600
  node/<version>/node-chain.pem       # 节点证书链
  trust/trust-bundle.pem              # 内部信任链
  issuing-ca/<generation>.crt         # core 节点 Issuing CA 证书
  issuing-ca/<generation>.key         # core 节点 Issuing CA 私钥，0600
  service-token                       # 集群 service token，0600
  public/fullchain.pem                # 可选公网证书链
  public/private-key.pem              # 可选公网私钥，0600
  crl/client.crl                      # 同步的 CRL
  bootstrap-tokens.json               # 仅核心建群阶段使用
```

可变 PKI 材料必须位于 `/var/lib/rcaster/pki`，不要放在 `/etc`；systemd 的 `ProtectSystem=strict` 会使 `/etc` 不可写。

### V3.4 首次三核心建群

> 针对一套已经固定的真实四机拓扑（3 core + 1 edge、Coordinator 5757、Relay 12102），完整可执行步骤见
> [`docs/runbooks/cluster-bootstrap-4node.md`](runbooks/cluster-bootstrap-4node.md)：其中包含初始节点生成 CA、
> 一次性激活码（AC）的分发与 30 分钟有效期、etcd 组 quorum、edge 审批入群和建群验收清单。

假设三个 core 节点是 `core-a`、`core-b`、`core-c`，它们可以是 etcd 同机节点，也可以是独立 etcd 的客户端。`core` 是 RCaster 角色，不等于必须亲自运行 etcd。

先在 core-a 执行：

```bash
sudo install -d -m 0750 -o rcaster -g rcaster /var/lib/rcaster/pki
sudo install -d -m 0700 /root/rcaster-root-export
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

sudo chown -R rcaster:rcaster /var/lib/rcaster/pki
```

注意：

- `--hostname` 和 `--ip` 要覆盖 edge 访问 Enrollment、Admin HTTPS 和其它内部服务时实际使用的名称。
- `--root-export` 只是临时导出目录。执行完成后把 Root CA 私钥转移到加密离线介质，再从服务器删除本地副本。
- bootstrap token 是一次性的，分别交给 core-a、core-b、core-c；不要复用同一个 token。
- 不要把 `/root/rcaster-root-export`、token 文件或私钥放进 Git。

在 etcd 形成 quorum 前，core-a 可以临时启动 bootstrap Enrollment：

```bash
sudo -u rcaster /opt/rcaster/rcaster pki bootstrap-server \
  --config /etc/rcaster/core-a.json \
  --bind 0.0.0.0:7443
```

core-b/core-c 使用各自的 token 和公开 Root pin 完成首次申请：

```bash
sudo -u rcaster /opt/rcaster/rcaster pki enroll \
  --config /etc/rcaster/core-b.json
```

bootstrap server 只用于建群过渡。etcd quorum 建立后应停止它，改由正常 core 的 Enrollment 服务处理 edge 申请。

### V3.5 core 节点配置要点

core 节点的 `pki` 必须位于配置顶层：

```json
{
  "bind": "0.0.0.0:2101",
  "admin_plain_bind": "0.0.0.0:5758",
  "admin_bind": "0.0.0.0:5759",
  "public_plain_bind": "0.0.0.0:8443",
  "public_bind": "0.0.0.0:8444",
  "health_bind": "0.0.0.0:9100",
  "tls_certificate": "/var/lib/rcaster/pki/public/fullchain.pem",
  "tls_private_key": "/var/lib/rcaster/pki/public/private-key.pem",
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
      "bind": "0.0.0.0:7443",
      "urls": ["https://core-a.example.com:7443"],
      "require_approval": true,
      "pending_ttl_s": 1800
    },
    "renew": {
      "bind": "0.0.0.0:7444",
      "urls": ["https://core-a.example.com:7444"],
      "lead_days": 30,
      "jitter_s": 3600
    }
  }
}
```

注意事项：

- `pki` 必须在顶层；写成 `cluster.pki` 会被拒绝。
- Issuing CA 私钥只放 core，不放 edge。
- 三个 core 都应持有同一代次的 Issuing CA 私钥副本，但当前 Active Issuer 仍只有一个。
- Admin HTTPS 在 cluster 模式使用节点证书，不要求另有 `admin-client.crt`。
- Admin HTTP 不发送 HSTS；Admin HTTPS 发送 HSTS；cookie 属性按 scheme 生成。

### V3.6 edge 节点配置与审批

edge 节点只安装公开材料：

```json
{
  "bind": "0.0.0.0:2101",
  "admin_plain_bind": "0.0.0.0:5758",
  "public_plain_bind": "0.0.0.0:8443",
  "health_bind": "0.0.0.0:9100",
  "pki": {
    "role": "edge",
    "cluster_id": "production",
    "caster_id": "edge-01",
    "identity_dir": "/var/lib/rcaster/pki/node",
    "trust_bundle": "/var/lib/rcaster/pki/trust/trust-bundle.pem",
    "root_pin_file": "/etc/rcaster/pki/pin-root.txt",
    "service_token_file": "/var/lib/rcaster/pki/service-token",
    "hostnames": ["edge-01.example.com"],
    "ips": ["198.51.100.20"],
    "issuer": {"enabled": false},
    "enrollment": {
      "urls": ["https://core-a.example.com:7443"],
      "require_approval": true,
      "pending_ttl_s": 1800
    },
    "renew": {
      "urls": ["https://core-a.example.com:7444"],
      "lead_days": 30,
      "jitter_s": 3600
    }
  }
}
```

edge 不应配置：

- bootstrap token。
- Issuing CA 证书或私钥。
- `issuer.enabled=true`。
- 浏览器客户端证书。

首次启动 edge 时，可以执行：

```bash
sudo -u rcaster /opt/rcaster/rcaster pki enroll \
  --config /etc/rcaster/edge-01.json
```

进程会生成 ECDSA P-256 私钥和 CSR、提交申请并等待管理员批准。管理员在任意节点的 Admin 页面中看到 pending 申请后点击 Approve；Active Issuer 签发证书，edge 使用 activation secret 拉取并激活。

如果直接启动 `rcaster serve`，且本地身份目录为空，程序也会尝试自动走同一 Enrollment 流程。验收时必须确认：

- 审批前不能连接 etcd、Coordinator 或 Relay。
- 申请被拒绝后不会得到证书。
- activation secret 只能使用一次。
- edge 节点本地没有 CA 私钥。

### V3.7 管理员登录

管理员从任意节点访问：

```text
http://<节点>:5758/admin/
https://<节点>:5759/admin/
```

只使用 `admin` 用户名和密码，不要求浏览器客户端证书。管理员可以在页面上：

- 查看 pending enrollment。
- Approve/Reject 新节点。
- 吊销节点证书和查看 CRL。
- 导入 NTRIP TLS 公网证书。
- 开始和推进 Issuing CA 轮换。

私钥导入接口只接受 HTTPS；任何情况下都不能从网页导出 CA 私钥。

### V3.8 NTRIP TLS 与 Public HTTPS

如果只使用明文 NTRIP：

```json
{
  "bind": "0.0.0.0:2101"
}
```

如果使用 NTRIP TLS，必须准备公网可信证书。CLI 导入示例：

```bash
sudo -u rcaster /opt/rcaster/rcaster pki ntrip import \
  --certificate /tmp/fullchain.pem \
  --private-key /tmp/private-key.pem \
  --expected-name caster.example.com \
  --expected-name 203.0.113.10 \
  --certificate-out /var/lib/rcaster/pki/public/fullchain.pem \
  --private-key-out /var/lib/rcaster/pki/public/private-key.pem
```

然后配置：

```json
{
  "tls_bind": "0.0.0.0:2102",
  "tls_certificate": "/var/lib/rcaster/pki/public/fullchain.pem",
  "tls_private_key": "/var/lib/rcaster/pki/public/private-key.pem",
  "tls_expected_names": ["caster.example.com", "203.0.113.10"]
}
```

要求：

- 证书必须由接收机信任的公网 CA 签发。
- 证书 SAN 必须覆盖客户端实际连接使用的域名或 IP。
- 证书链必须完整。
- 私钥必须与证书匹配且没有过期。
- 自签证书和内部 PKI 证书不能用于 NTRIP TLS。

### V3.9 续期、吊销和 CA 轮换

节点证书默认 90 天，客户端每 6 小时检查一次，进入到期前 30 天窗口后自动续期：

```bash
sudo -u rcaster /opt/rcaster/rcaster pki renew \
  --config /etc/rcaster/core-a.json

sudo -u rcaster /opt/rcaster/rcaster pki renew \
  --config /etc/rcaster/core-a.json --force
```

续期成功后，`CURRENT` 指向完整的新版本目录。RCaster 的 TLS 监听器会重新加载证书；etcd 不会热加载启动时读取的证书，因此 etcd 也必须重启后才能使用新版本。

普通续期且 CA 信任边界不变时，可以逐节点滚动重启 etcd，并始终保持
至少两个成员健康。只要同时更换了 Issuing CA 或 trust bundle，就必须按
本节后面的“跨 CA 信任边界重启”执行，普通滚动重启不适用。

管理员吊销节点后，Active Issuer 生成签名 CRL，节点同步到 `/var/lib/rcaster/pki/crl/client.crl`。当前实现保证新连接和重连按 CRL 拒绝，但不保证立即关闭所有已经建立的 Relay/会话；上线前必须把这个行为写入值班说明。

Issuing CA 轮换必须按状态顺序执行：

```text
prepare
  -> pki offline sign-issuing
  -> Admin import public certificate
  -> distribute new private key to cores
  -> pki rotation install
  -> publish trust bundle
  -> activate
  -> drain
  -> pki renew --force per node
  -> finalize
```

Root CA 私钥必须始终在离线环境；网页只能触发状态和上传公开证书，不能上传或导出 CA 私钥。

轮换期间还有三个硬性要求：

1. Active Issuer 发布的 CRL 必须同时包含当前重叠信任中每个有效 Issuing CA
   签名的 CRL。不能只发布新 CA 的 CRL，否则旧证书续期时会得到
   `UnknownCA`。
2. 所有节点完成新 generation 重签后，再进入最终信任切换。切换前确认
   每个节点的 `pki status`、serial 和 issuer 都指向新 generation。
3. 最终只保留新 Issuing CA 证书、新 Issuing CA 私钥和 Root CA。旧
   Issuing CA 证书与私钥应先确认不再需要，再从所有 core 删除。

#### 跨 CA 信任边界重启

当 etcd 和 RCaster 复用同一张节点证书时，不能把“逐台滚动重启 etcd”
当作最终信任切换步骤，原因如下：

- etcd 不在运行时热加载 server/peer 证书。
- 仍在旧 trust bundle 上的成员不会信任已经切换到新 CA 的成员。
- 仍在重叠 trust bundle 上的成员与新 CA 成员可以共存，但最终 trust
  bundle 不包含旧 CA，因此不能在一台成员已经使用最终信任时继续滚动。

推荐执行顺序：

1. 在三个 core 上安装新 Issuing CA、节点新证书所需材料和“新旧 CA 重叠”
   trust bundle。
2. 确认三个 core 的节点证书都已经由新 Issuing CA 签发。
3. 同时停止三个 etcd 成员。此步骤有短暂控制面停机，必须进入维护窗口。
4. 同时启动三个成员，仍使用重叠 trust bundle 和新节点证书。
5. 确认 `endpoint health --cluster` 三个成员健康、member list 为 3。
6. 把三个成员切换到最终 trust bundle。
7. 再次同时停止并启动三个 etcd 成员，确认最终 trust 下仍有 quorum。
8. 重启 Coordinator。Coordinator 在启动时加载节点证书，不能假设进程会
   自动跟随 `CURRENT` 变化。
9. 重启所有 RCaster 进程并确认 health live/ready。
10. 在每个 core 执行 `pki rotation finalize`，再确认 `pki status`、
    CRL、Relay 和 etcd 均正常。

如果验收环境不能在维护窗口内同时重启三成员，应改为让 etcd 使用独立于
RCaster 节点证书的 etcd 专用证书轮换方案，并为该方案单独完成验收；
不能把“旧 CA 和新 CA 混合滚动”当成无条件安全的操作。

### V3.10 etcd 配置

查看 etcd 参数：

```bash
sudo -u rcaster /opt/rcaster/rcaster pki etcd-flags
```

默认会输出：

```text
--cert-file=/var/lib/rcaster/pki/node/CURRENT/node.crt
--key-file=/var/lib/rcaster/pki/node/CURRENT/node.key
--client-cert-auth
--trusted-ca-file=/var/lib/rcaster/pki/trust/trust-bundle.pem
--peer-cert-file=/var/lib/rcaster/pki/node/CURRENT/node.crt
--peer-key-file=/var/lib/rcaster/pki/node/CURRENT/node.key
--peer-client-cert-auth
--peer-trusted-ca-file=/var/lib/rcaster/pki/trust/trust-bundle.pem
```

如果 etcd 运行在独立服务用户下，不能让它直接读取 `rcaster` 的私钥。建议在 etcd systemd unit 中使用 `LoadCredential`，由 systemd 注入临时凭据：

```ini
LoadCredential=node.crt:/var/lib/rcaster/pki/node/CURRENT/node.crt
LoadCredential=node.key:/var/lib/rcaster/pki/node/CURRENT/node.key
LoadCredential=node-chain.pem:/var/lib/rcaster/pki/node/CURRENT/node-chain.pem
```

etcd 命令使用 `%d/node.crt`、`%d/node.key`。etcd 自身的 RBAC 和用户凭据吊销不由 RCaster CRL 自动完成，必须纳入运维配置。

### V3.11 edge 构建

edge 默认不需要 Issuer 命令。构建不带默认 issuer feature 的二进制：

```bash
cargo build -p rcaster-app --no-default-features --release
```

构建后的 edge 二进制不应提供 `pki init`、`pki bootstrap-server`、`pki offline` 或 `pki rotation`；它仍应提供 `enroll`、`renew`、`status`、`ntrip import`、`root verify` 和 `etcd-flags`。

### V3.12 完全不使用公网 TLS 证书

如果 NTRIP 继续使用明文协议，Admin 和 Public 也只使用 HTTP，那么不需要申请任何公网证书：

```json
{
  "bind": "0.0.0.0:2101",
  "admin_plain_bind": "0.0.0.0:5758",
  "public_plain_bind": "0.0.0.0:8443"
}
```

注意：

- 多节点集群仍会自动使用内部节点证书做 etcd/Coordinator/Relay mTLS；这里说的“不使证书”是**不使用公网 TLS 证书**。
- Standalone 模式如果不配置 `pki`、`tls_bind`、`admin_bind`、`public_bind`，可以完全不使用证书。
- 管理端和公网用户都只使用用户名/密码，不需要客户端证书。
- NTRIP 用户名、密码和差分数据会以明文传输；Admin 密码和 session 也会经过明文 HTTP。
- 只应在可信内网、VPN、专线，或操作员明确接受风险时使用。NTRIP TLS 不能使用自签证书替代公网证书。

如果后续要启用 NTRIP TLS，再单独导入一张公网可信证书；内部节点证书不需要重建。

### V3.13 V3 上线门禁

V3 的代码测试通过不等于生产可用。72 小时 soak 已于 2026-11-27 完成并通过
G0；上线顺序必须是：

1. 冻结 V3 发布候选，重新执行本地自动化测试。
2. 在隔离环境完成三核心、公网 edge、审批、续期、吊销、CA 轮换和 Relay 验收。
3. 从真实公网地址验证 Admin、Enrollment、Renewal、Public 和 Relay 端口；
   TCP SYN 成功不等于 HTTP/TLS 可用，必须完成业务请求。
4. 用真实 NTRIP 接收机验证公网 TLS 证书。
5. 完成密钥泄漏检查、回滚演练和值班交接。
6. 所有 P0 场景通过后才允许上线。

具体的逐项测试、证据和停止条件见
[`rcaster-v3-pki-acceptance-checklist.md`](rcaster-v3-pki-acceptance-checklist.md)。

### V3.14 集群级 NEAR 名称

NEAR 是只读虚拟挂载点。默认名称是 `AUTO_NEAR`，名称保存在 etcd 中的共享
Caster Config，不要求每台机器分别修改配置文件。

管理端操作：

1. 从任意节点登录 Admin。
2. 在 “NEAR virtual mountpoint” 中填写名称并保存。
3. 保存会递增共享配置 generation，其他节点通过 etcd Watch 采用同一名称。
4. 五台节点的新 STR 表和新建 NEAR 连接会使用新名称；文件里的
   `near.mountpoint` 只作为 standalone 或共享配置暂不可用时的回退值。

API：

```http
GET /admin/v1/near/mountpoint
PUT /admin/v1/near/mountpoint
Content-Type: application/json

{"mountpoint":"AUTO_NEAR"}
```

约束：

- 名称遵循普通挂载点字符规则，不能与现有普通 Mountpoint 重名。
- NEAR 不能作为源站上传目标。
- 新增或修改 NEAR 名称不会创建账户库 Mountpoint。
- 普通用户从任意节点登录 NTRIP 时使用正常用户名密码，不需要客户端证书。

### V3.15 单域名统一门户与 Nginx

HTTPS 示例见
[`deploy/nginx/rcaster.conf.example`](../deploy/nginx/rcaster.conf.example)；
不需要 HTTPS 时使用
[`deploy/nginx/rcaster-http.conf.example`](../deploy/nginx/rcaster-http.conf.example)。

Public 监听器在 `/` 提供统一门户：匿名用户直接看到 OSM 地图和在线站点，
点击 Login 后按角色显示左侧导航。管理员额外显示管理页面，普通 Web 用户
只显示地图、站点和监控。

每个节点运行相同 Nginx 路由：

```text
/            -> 127.0.0.1:8443 Public
/app.js      -> 127.0.0.1:8443 Public
/api/v1/*    -> 127.0.0.1:8443 Public
/admin/*     -> 127.0.0.1:5758 Admin
```

Nginx 终止公网 TLS，RCaster 的 Public/Admin 明文监听器只绑定
`127.0.0.1`。Nginx 使用受信任的 `X-Forwarded-For` 向这两个 HTTP 上游发送
真实客户端 IP；RCaster 配置：

```json
{
  "admin_plain_bind": "127.0.0.1:5758",
  "public_plain_bind": "127.0.0.1:8443",
  "http_proxy": {
    "trusted_cidrs": ["127.0.0.1/32", "::1/128"]
  }
}
```

`http_proxy` 只用于浏览器 HTTP 和管理监听器。NTRIP 的
`2101/2102` 不经过这份 Nginx 配置，仍直接连接各节点；如果 NTRIP 前面另有
L4 代理，再单独使用 `proxy_protocol.trusted_l4_cidrs`。

多节点有两种接入方式：

1. 每个节点一个子域名，例如 `core-a.example.com`、`core-b.example.com`，
   每个节点运行同一份 Nginx 配置。
2. 一个共享域名放在健康检查负载均衡后面，`/api/v1/*` 和管理页面可转发到
   任一健康节点。集群模式的管理和普通 Web session 都在 etcd，不要求请求
   固定落在同一节点。

WebSocket 必须保留 `Upgrade`/`Connection` 头，并将读写超时设为一小时或更长。
Nginx 代理后不要把 RCaster 的 Admin/Public 明文端口重新暴露到公网，否则客户端
可以绕过 Nginx 伪造来源环境。

如果节点原本已经用 `8443` 直接提供页面，可以让 Nginx 接管公网 `8443`，
把 RCaster Public 后端改到仅本机监听的 `18443`。对应配置见
[`deploy/nginx/rcaster-soak.conf.example`](../deploy/nginx/rcaster-soak.conf.example)，
带备份和失败回滚的节点更新脚本见
[`deploy/scripts/apply-soak-node-update.sh`](../deploy/scripts/apply-soak-node-update.sh)。

---

> 以下内容从“0. 最少需要多少证书”开始，是旧版手工证书和兼容部署说明。它可以帮助理解历史文件，但不应作为 V3 新集群的操作依据；遇到冲突时，以本节和 V3 测试清单为准。

## 0. 最少需要多少证书

先不要默认“所有部署都要一整套证书”。证书数量取决于你启用了什么功能。

### 方案 A：0 张证书，只跑明文 NTRIP

适合：

- 内网、VPN、专线或本机测试。
- 只需要 NTRIP 源站上传和客户端订阅。
- 不需要管理网页。
- 不需要公网 HTTPS。
- 不需要跨节点 Relay。

需要关闭或不配置：

```text
tls_bind
admin_bind
public_bind
cluster
```

最简单的 Standalone 配置：

```json
{
  "bind": "0.0.0.0:2101",
  "health_bind": "127.0.0.1:9100",
  "account_db": "/var/lib/rcaster/accounts.redb",
  "client_auth_required": true,
  "client_auth_require_tls": false,
  "source_auth_require_tls": false,
  "head_timeout_ms": 10000,
  "content_length_max_bytes": 1048576,
  "subscriber_buffer_events": 64,
  "session_limits": {
    "default_max_sessions": 3,
    "default_max_ip_sessions": 16,
    "per_username": {},
    "per_ip": {}
  }
}
```

这个方案的特点：

- 不需要任何证书。
- 不需要 etcd。
- 不需要 Coordinator。
- 不需要 Relay。
- 可以通过 health listener 看存活和指标。
- 账户通过离线导入或重新导入维护。
- 不提供 `/admin/` 和公网 `/` 网页。

安全注意：

- 用户名、密码和差分数据会以明文经过网络。
- 必须在防火墙、VPN、专线或可信内网中使用。
- 不要把 `2101` 直接暴露到公网。

### 方案 B：1 张服务器证书，Standalone + 网页

这是大多数单机部署最推荐的复杂度。

只需要：

- 1 张服务器证书。
- 1 个私钥。
- 不需要客户端证书。
- 不需要内部 CA。
- 不需要 etcd。
- 不需要 Coordinator。
- 不需要 Relay。

同一张证书可用于：

- NTRIP TLS。
- 公网 HTTPS。
- Standalone 管理 HTTPS。

配置：

```json
{
  "bind": "127.0.0.1:2101",
  "tls_bind": "0.0.0.0:2102",
  "admin_bind": "127.0.0.1:5758",
  "public_bind": "0.0.0.0:8443",
  "health_bind": "127.0.0.1:9100",
  "account_db": "/var/lib/rcaster/accounts.redb",
  "tls_certificate": "/etc/rcaster/pki/server.crt",
  "tls_private_key": "/etc/rcaster/pki/server.key",
  "client_auth_required": true,
  "client_auth_require_tls": true,
  "source_auth_require_tls": true,
  "head_timeout_ms": 10000,
  "content_length_max_bytes": 1048576,
  "subscriber_buffer_events": 64
}
```

注意：

- Standalone 管理端只要求服务器证书，不要求客户端证书。
- 浏览器访问管理端时，只需信任这张服务器证书。
- 如果使用自签名证书，浏览器会提示不安全；生产建议使用可信 CA。

如果只有内网域名，也可以：

- 使用企业内部 CA 签发一张服务器证书。
- 让运维电脑信任该内部 CA。
- 仍然不需要客户端证书。

### 方案 C：多证书，三节点以上 Cluster

只有启用以下能力时，才需要完整内部 PKI：

- 多 Caster 共享账户和配额。
- Cluster Admin mTLS。
- Caster-to-Caster Relay。
- Coordinator mTLS。
- etcd client TLS。
- 自动升级。

证书多的原因是职责不同：

| 证书/密钥 | 作用 |
|---|---|
| 公网服务器证书 | NTRIP TLS 和 Public HTTPS |
| 内部 CA | 签发内部节点、Coordinator、Relay、etcd 证书 |
| Caster 节点证书 | Coordinator 客户端、Admin 服务端、Relay 服务端 |
| etcd client 证书 | Caster 访问 etcd |
| etcd peer 证书 | etcd 节点之间通信 |
| 管理员客户端证书 | 访问 Cluster Admin |
| 可选 CRL | 撤销管理员或 Relay 客户端证书 |

可以简化的测试方式：

- 使用一张内部通配符服务器证书，同时包含 `serverAuth,clientAuth`。
- 所有测试节点暂时共用同一对证书。
- 使用同一个内部 CA 签 etcd、Coordinator、Relay 和管理员客户端证书。
- 只用于测试，不用于生产。

不建议生产共用的原因：

- 某个节点私钥泄漏后，无法单独吊销该节点。
- 无法按节点轮换密钥。
- 审计时无法区分具体节点身份。
- 一个证书配置错误会影响多个服务。

### 方案 D：应用层不用 TLS，用 VPN 保护

如果服务器都位于：

- WireGuard。
- IPsec。
- 专线。
- 云厂商私有网络。
- Tailscale/ZeroTier 等受控网络。

那么内部 etcd、Coordinator 和 Relay 可以不启用应用层 TLS，由 VPN/私有网络提供传输保护。

但要注意：

- Public HTTPS 仍然需要服务器证书。
- Cluster Admin 当前仍要求 `coordinator_tls`，因此不能在 Cluster 模式下完全省掉内部证书。
- Relay listener 当前也要求 `coordinator_tls`。
- 最省的“无证书集群”只适合实验室，并且无法使用跨节点 Relay 和 Cluster Admin。

### 推荐选择

| 需求 | 推荐方案 | 证书数量 |
|---|---|---:|
| 内网测试、无网页 | A | 0 |
| 单机生产、有管理页和公网页 | B | 1 张服务器证书 |
| 两台以上、需要跨节点 Relay/配额 | C | 完整内部 PKI |
| 内部网络强隔离 | D 的内部传输 + B 的公网入口 | 内部可减少，公网仍需 1 张 |

对绝大多数单机场景，方案 B 已经够用。不要为了“看起来更安全”先上三节点、etcd、Relay 和一整套 mTLS。

### 完整三节点部署需要多少证书

假设完整拓扑为：

- 3 台 Caster。
- 3 个 etcd member。
- 1 个 Admission Coordinator。
- 启用 Cluster Admin 和跨节点 Relay。
- 2 台管理员电脑。

推荐证书清单：

| 证书/身份 | 数量 | 用途 | 能否复用 |
|---|---:|---|---|
| 公网服务器证书 | 1 或 3 | NTRIP TLS、Public HTTPS | 如果使用通配符或同一入口域名，可 1 张复用于 3 台 Caster；如果每台使用独立域名，建议每台 1 张 |
| 内部 CA 证书 | 1 | 签发内部服务和管理员客户端证书 | CA 不直接用于业务连接 |
| Coordinator 证书 | 1 | Coordinator mTLS 服务端，也可同时作为 etcd client | 可复用同一套内部证书，但推荐 Coordinator 独立身份 |
| Caster 节点内部证书 | 3 | 连接 Coordinator、Cluster Admin 服务端、Relay 服务端、etcd client | 不推荐多个 Caster 共用同一个私钥 |
| etcd member 证书 | 3 | etcd client/peer/server TLS | 每个 etcd member 一套，可与 etcd client 身份区分 |
| 管理员客户端证书 | 每台管理员设备 1 张 | 浏览器访问 Cluster Admin | 不建议多个管理员共用 |
| NTRIP 客户端证书 | 0 | NTRIP 客户端仍使用用户名/密码 | 不需要为普通 NTRIP 客户端签发证书 |
| OCSP/CRL | 可选 | 证书状态检查与吊销 | 由 CA 生成，不算独立身份证书 |

因此：

- 使用 1 张公网通配符证书、2 台管理员电脑时，推荐约为：
  - 1 张公网服务器证书。
  - 1 张内部 CA 证书。
  - 1 张 Coordinator 证书。
  - 3 张 Caster 节点内部证书。
  - 3 张 etcd member 证书。
  - 2 张管理员客户端证书。
  - 合计 **10 套身份证书 + 1 个内部 CA**。
- 如果三台 Caster 使用三个独立公网域名并各自签发证书：
  - 再增加 2 张公网服务器证书。
  - 合计 **12 套身份证书 + 1 个内部 CA**。

如果管理员只有 1 台电脑，就减少 1 张客户端证书。

这些证书不是“每个用户一张”，而是：

- 服务身份证书。
- 节点身份证书。
- 管理员设备身份证书。

普通 NTRIP 用户、测量仪器、车辆和无人机仍然只使用账号密码。

### 证书从哪里来

#### 公网服务器证书

推荐来源：

- Let's Encrypt。
- 云厂商证书服务。
- 企业公共 CA。
- 商业 CA。

适用域名：

- `ntrip.example.com`
- `caster-a.example.com`
- `caster-b.example.com`

如果有：

- 统一的公网入口域名。
- 负载均衡。
- 通配符 DNS。

则一张通配符证书可以覆盖多个 Caster。

Let's Encrypt 通配符证书通常使用 DNS-01 challenge，需要有 DNS API 或手工 DNS 验证能力。

不要把公网 CA 客户端证书用于内部 mTLS。公共 CA 通常只签发服务器证书。

#### 内部 CA 和内部服务证书

推荐来源：

- 企业 AD Certificate Services。
- HashiCorp Vault PKI。
- Smallstep `step-ca`。
- EJBCA。
- 云厂商私有 CA。
- OpenSSL 自建 CA，仅建议测试或受控内网。

内部 CA 负责签发：

- Caster 节点证书。
- Coordinator 证书。
- Relay 证书。
- etcd member 证书。
- etcd client 证书。
- 管理员客户端证书。

内部证书需要：

```text
serverAuth
clientAuth
```

至少：

- 服务器证书包含 `serverAuth`。
- Coordinator/Relay/etcd client 证书包含 `clientAuth`。
- 如果一套证书同时承担两种角色，就同时包含两者。

#### etcd 证书

etcd 证书通常由内部 CA 或私有 PKI 签发。

每个 etcd member 推荐：

- 唯一证书。
- SAN 包含自己的 `etcd-a.cluster.internal`、`etcd-b.cluster.internal` 等。
- SAN 包含 peer IP 或 peer DNS。
- `extendedKeyUsage=serverAuth,clientAuth`。

不要从公网域名 CA 申请 etcd 内部证书，除非企业内部 PKI 已统一管理。

#### 管理员客户端证书

管理员客户端证书应由内部 CA 或私有 PKI 签发：

- `extendedKeyUsage=clientAuth`。
- 每个管理员设备一张。
- 导出为 PKCS#12 供浏览器导入。
- 离职或设备丢失时吊销并更新 CRL。

#### NTRIP 用户证书

RCaster 当前不使用 NTRIP 客户端证书。

NTRIP 客户端使用：

- 用户名。
- 密码。
- TLS 服务器证书校验。

因此普通客户端没有“每人一张证书”的要求。

### 公网证书和内部证书不要混用

推荐分成两个信任域：

```text
公网信任域
  ├─ Let's Encrypt / 公网 CA
  └─ caster-a.example.com
     caster-b.example.com

内部信任域
  ├─ Internal CA
  ├─ Caster node certificates
  ├─ Coordinator certificate
  ├─ Relay certificates
  ├─ etcd certificates
  └─ Admin client certificates
```

这样：

- 公网浏览器只信任公网 CA。
- 集群内部只信任内部 CA。
- 公网 CA 私钥不需要进入服务器。
- 内部 CA 不会因为公网证书续期而改变。

## 1. 先选部署方式

### 1.1 单机模式

适合：

- 第一次体验。
- 单台服务器。
- 少量源站和客户端。
- 不需要跨节点高可用。

需要：

- 1 台 Linux 服务器。
- 1 个 RCaster 进程。
- 1 个本地 redb 账户库。
- 1 份 HTTPS/NTRIP TLS 证书。

不需要 etcd。

### 1.2 集群模式

适合：

- 多台 Caster 共同服务。
- 用户、源站、配额和配置需要跨节点共享。
- 某个客户端连接的节点不是源站 Owner 时，需要自动 Relay。
- etcd 可以接受 3 或 5 个成员。

新手建议先使用：

- 3 台节点。
- 每台同时运行 etcd 和 Caster。
- 其中 1 台额外运行 Admission Coordinator。
- 所有 Caster 使用同一套内部 CA。
- 公网流量通过域名或负载均衡分配到 Caster 节点。

## 2. 集群中每台机器做什么

| 角色 | 建议数量 | 作用 | 是否转发放大流量 |
|---|---:|---|---|
| etcd | 3 或 5 | 保存配置、账户、session、source route、lease 和升级状态 | 否 |
| Caster | 至少 1，生产建议 2+ | 接收 NTRIP 源站和客户端，维护本地 Hub | 是 |
| Coordinator | 1 个活动实例 | 统一计算用户/IP/source 配额 | 否 |
| Relay Endpoint | 每台 Caster 一个 | Owner 节点向其它 Caster 提供内部数据流 | 是 |
| Admin HTTPS | 每个 Caster 可启用 | 管理页面和管理 API | 否 |
| Public HTTPS | 每个 Caster 可启用 | 公网目录、地图和监控 | 否 |
| Health/Metrics | 每个 Caster 可启用 | readiness、liveness 和 Prometheus | 否 |
| Updater | 需要自动升级时每节点一个 | 下载、切换 A/B slot、重启和健康检查 | 否 |

### 一个 Caster 节点可以同时承担多个角色

例如 `caster-a` 可以同时：

- 接收本地源站。
- 接收客户端。
- 为本地没有的源建立 Relay。
- 提供管理端。
- 提供公网端。
- 暴露 health/metrics。

因此，“Caster 节点”“Relay 节点”“管理节点”通常不是四台不同机器，而是同一台 Caster 上的不同功能。

## 3. 推荐三节点入门集群

假设有三台服务器：

| 节点 | Caster ID | 地址示例 | 额外角色 |
|---|---|---|---|
| A | `caster-a` | `10.10.0.11` | etcd member、Caster、Coordinator |
| B | `caster-b` | `10.10.0.12` | etcd member、Caster |
| C | `caster-c` | `10.10.0.13` | etcd member、Caster |

域名示例：

| 域名 | 用途 |
|---|---|
| `caster-a.example.com` | 公网 NTRIP/HTTPS |
| `caster-b.example.com` | 公网 NTRIP/HTTPS |
| `caster-c.example.com` | 公网 NTRIP/HTTPS |
| `etcd-a.cluster.internal` | etcd member A |
| `etcd-b.cluster.internal` | etcd member B |
| `etcd-c.cluster.internal` | etcd member C |
| `coordinator.cluster.internal` | Coordinator，指向节点 A 或内部 LB |
| `relay-a.cluster.internal` | Caster A Relay |
| `relay-b.cluster.internal` | Caster B Relay |
| `relay-c.cluster.internal` | Caster C Relay |

## 4. 端口规划

### 4.1 公网或受保护入口

| 端口 | 协议 | 是否公网 | 用途 |
|---:|---|---|---|
| 2102 | TLS/TCP | 可以 | NTRIP TLS |
| 8443 | HTTPS | 可以 | 公网网页和公开 API |
| 443 | HTTPS | 可选 | 通过反向代理或负载均衡提供公网网页 |

### 4.2 仅本机或受保护管理网

> 旧版说明：V3 的 Admin HTTP/HTTPS 端口和监听方式见前面的 V3 端口表；管理员浏览器不需要客户端证书。

| 端口 | 协议 | 建议监听 | 用途 |
|---:|---|---|---|
| 2101 | TCP | `127.0.0.1:2101` | 旧 NTRIP 明文兼容；生产不建议公网开放 |
| 5758 | HTTPS/mTLS | `127.0.0.1:5758` 或私网 | 管理页面和 API |
| 9100 | HTTP | 私网或 localhost | health、readiness、metrics |

### 4.3 仅内部集群网络

| 端口 | 协议 | 用途 |
|---:|---|---|
| 2379 | HTTPS | etcd client API |
| 2380 | HTTPS | etcd peer |
| 5757 | gRPC/mTLS | Admission Coordinator |
| 12102 | gRPC/mTLS | Caster Relay |

不要把 `2379/2380/5757/12102/5758` 直接暴露到公网。

## 5. 单机模式从零部署

### 5.1 安装系统依赖

以 Debian/Ubuntu 为例：

```bash
sudo apt update
sudo apt install -y curl ca-certificates
```

自行安装：

- Rust 1.88+，仅源码构建需要。
- `protoc`，仅源码构建需要。
- etcd，仅集群模式需要。

V3 内部 PKI 使用 Rust `rcgen + rustls + x509-parser`，不需要安装 OpenSSL。只有操作员选择外部工具手工管理证书时，才额外安装 `openssl`。

### 5.2 创建系统用户和目录

```bash
sudo useradd \
  --system \
  --home-dir /var/lib/rcaster \
  --create-home \
  --shell /usr/sbin/nologin \
  rcaster

sudo install -d -m 0750 -o root -g rcaster /etc/rcaster
sudo install -d -m 0750 -o rcaster -g rcaster /var/lib/rcaster
sudo install -d -m 0750 -o rcaster -g rcaster /var/log/rcaster
```

### 5.3 安装 RCaster

从源码构建：

```bash
git clone <YOUR_REPOSITORY_URL> rcaster
cd rcaster
cargo build --release --locked
sudo install -m 0755 target/release/rcaster /opt/rcaster/rcaster
```

如果机器没有 `protoc`：

```bash
export PROTOC=/absolute/path/to/protoc
cargo build --release --locked
```

### 5.4 准备 public/NTRIP TLS 证书

单机模式下，下面三类入口可以共用同一个证书：

- NTRIP TLS。
- 公网 HTTPS。
- 单机管理 HTTPS。

证书必须包含客户端实际访问的域名，例如：

```text
DNS:caster.example.com
DNS:admin.example.com
```

如果通过 `https://203.0.113.10:8443/` 直接访问，证书还需包含 IP SAN：

```text
IP:203.0.113.10
```

推荐使用真实域名和可信 CA，不要在生产使用自签名证书。

部署文件：

```text
/etc/rcaster/pki/server.crt
/etc/rcaster/pki/server.key
/etc/rcaster/pki/ca.crt
```

权限：

```bash
sudo chown root:rcaster /etc/rcaster/pki/server.crt /etc/rcaster/pki/ca.crt
sudo chmod 0644 /etc/rcaster/pki/server.crt /etc/rcaster/pki/ca.crt
sudo chown rcaster:rcaster /etc/rcaster/pki/server.key
sudo chmod 0600 /etc/rcaster/pki/server.key
```

RCaster 会拒绝 group/other 可读的私钥。

### 5.5 生成管理员密码哈希

不要把明文密码放进 JSON。

```bash
read -r -s -p "Password: " PASSWORD
printf '%s\n' "$PASSWORD" | /opt/rcaster/rcaster hash-password
unset PASSWORD
```

将输出写入账户 JSON 的 `password_hash`。

仓库的本地开发示例默认管理员是 `admin` / `admin123`；该密码只用于示例和
隔离测试，生产环境必须重新生成 Argon2 哈希并替换。

### 5.6 创建账户 JSON

示例结构：

```json
{
  "users": [
    {
      "schema_version": 1,
      "mod_revision": 1,
      "user_id": "admin-id",
      "username": "admin",
      "password_hash": "<ARGON2_HASH>",
      "auth_version": 1,
      "enabled": true,
      "ntrip_enabled": true,
      "web_enabled": true,
      "role": "admin",
      "created_at": "2026-01-01T00:00:00Z",
      "updated_at": "2026-01-01T00:00:00Z"
    }
  ],
  "mountpoints": [
    {
      "schema_version": 1,
      "mod_revision": 1,
      "mountpoint": "BASE01",
      "owner_user_id": "admin-id",
      "enabled": true,
      "ntrip1_upload_password_hash": "<ARGON2_HASH>",
      "advertise": true,
      "region": "region-a",
      "latitude": 31.2000000,
      "longitude": 121.4000000,
      "coverage_radius_m": 30000,
      "str_fields": null,
      "source_expectation": null,
      "created_at": "2026-01-01T00:00:00Z",
      "updated_at": "2026-01-01T00:00:00Z"
    }
  ]
}
```

管理员账号必须：

- `role=admin`。
- `enabled=true`。
- `web_enabled=true`。

如果要通过 NTRIP 用户认证，还应设置 `ntrip_enabled=true`。

### 5.7 导入账户库

```bash
sudo -u rcaster /opt/rcaster/rcaster import-accounts \
  --database /var/lib/rcaster/accounts.redb \
  --input /etc/rcaster/accounts.json
```

导入后可以删除临时 `accounts.json`，或放在权限为 `0600` 的备份目录。

### 5.8 创建 Standalone 配置

`/etc/rcaster/caster.json`：

```json
{
  "bind": "127.0.0.1:2101",
  "tls_bind": "0.0.0.0:2102",
  "admin_bind": "127.0.0.1:5758",
  "public_bind": "0.0.0.0:8443",
  "health_bind": "0.0.0.0:9100",
  "health_metrics_token": "<LONG_RANDOM_METRICS_TOKEN>",
  "account_db": "/var/lib/rcaster/accounts.redb",
  "audit_log": "/var/log/rcaster/audit.jsonl",
  "history_db": "/var/lib/rcaster/history.redb",
  "standalone_backup_dir": "/var/lib/rcaster/backups",
  "standalone_backup_interval_s": 3600,
  "standalone_backup_retention": 168,
  "tls_certificate": "/etc/rcaster/pki/server.crt",
  "tls_private_key": "/etc/rcaster/pki/server.key",
  "head_timeout_ms": 10000,
  "content_length_max_bytes": 1048576,
  "subscriber_buffer_events": 64,
  "client_auth_required": true,
  "client_auth_require_tls": true,
  "source_auth_require_tls": true,
  "max_sources": 500,
  "max_validating_sources": 64,
  "max_connections": 20000,
  "accept_rate_per_second": 2000,
  "max_subscribers": 2500,
  "max_subscribers_per_source": 2000,
  "session_limits": {
    "default_max_sessions": 3,
    "default_max_ip_sessions": 16,
    "per_username": {},
    "per_ip": {}
  },
  "public_map_tiles": {
    "url_template": "https://tile.example.com/{z}/{x}/{y}.png",
    "attribution": "Map data attribution",
    "min_zoom": 0,
    "max_zoom": 19,
    "coordinate_system": "wgs84"
  }
}
```

说明：

- `bind=127.0.0.1:2101` 只保留本机兼容入口。
- 公网 NTRIP 使用 `tls_bind=0.0.0.0:2102`。
- 管理端默认只监听本机，通过 SSH 隧道访问。
- `public_bind` 使用同一个 `server.crt/server.key`。
- `health_bind` 对外开放时必须设置 `health_metrics_token`。

配置文件权限：

```bash
sudo chown rcaster:rcaster /etc/rcaster/caster.json
sudo chmod 0600 /etc/rcaster/caster.json
```

### 5.9 安装 systemd 服务

仓库自带：

```text
deploy/systemd/rcaster.service
deploy/sysusers/rcaster.conf
```

可以复制到系统目录：

```bash
sudo install -m 0644 deploy/systemd/rcaster.service /etc/systemd/system/rcaster.service
sudo systemctl daemon-reload
sudo systemctl enable --now rcaster.service
```

检查：

```bash
sudo systemctl status rcaster.service
sudo journalctl -u rcaster.service -n 100 --no-pager
curl http://127.0.0.1:9100/health/live
curl http://127.0.0.1:9100/health/ready
```

如果 `health_bind` 设置为 `0.0.0.0`：

```bash
curl \
  -H "Authorization: Bearer <METRICS_TOKEN>" \
  http://127.0.0.1:9100/metrics
```

### 5.10 访问管理端

如果 `admin_bind=127.0.0.1:5758`：

```bash
ssh -N -L 15758:127.0.0.1:5758 user@caster.example.com
```

浏览器打开：

```text
https://127.0.0.1:15758/admin/
```

管理员浏览器只需要校验服务器证书，不需要客户端证书。

### 5.11 验证 NTRIP TLS

```bash
openssl s_client \
  -connect caster.example.com:2102 \
  -servername caster.example.com \
  -CAfile /etc/rcaster/pki/ca.crt
```

应看到：

- TLS 握手成功。
- 证书 subject/SAN 与 `caster.example.com` 匹配。
- 证书链受信任。

## 6. 集群模式从零部署

以下以 3 台节点为例。

### 6.1 所有节点共同准备

每台节点都要：

1. 安装 RCaster。
2. 创建 `rcaster` 用户。
3. 准备 `/etc/rcaster`、`/var/lib/rcaster`、`/var/log/rcaster`。
4. 配置 NTP。
5. 准备 public/NTRIP TLS 证书。
6. 准备内部 CA 和节点 mTLS 证书。
7. 导入相同初始账户库。
8. 安装 systemd 服务。

三台节点使用：

- 相同 `cluster_id`。
- 不同 `caster_id`。
- 不同 `runtime_epoch`。
- 不同 `relay_endpoint`。
- 相同 etcd endpoint 集合。
- 相同 `coordinator_endpoint`。

### 6.2 节点角色配置矩阵

| 配置项 | 节点 A | 节点 B | 节点 C |
|---|---|---|---|
| `cluster_id` | `production` | `production` | `production` |
| `caster_id` | `caster-a` | `caster-b` | `caster-c` |
| `runtime_epoch` | 每次启动唯一 | 每次启动唯一 | 每次启动唯一 |
| `relay_endpoint` | `relay-a.cluster.internal:12102` | `relay-b.cluster.internal:12102` | `relay-c.cluster.internal:12102` |
| `relay_bind` | `0.0.0.0:12102` | `0.0.0.0:12102` | `0.0.0.0:12102` |
| Coordinator 服务 | 运行 | 不运行 | 不运行 |
| `coordinator_endpoint` | `https://coordinator.cluster.internal:5757` | 同左 | 同左 |
| etcd | member | member | member |
| Caster | 运行 | 运行 | 运行 |
| Admin | 可选 | 可选 | 可选 |
| Public | 可选 | 可选 | 可选 |

### 6.3 先部署 3 个 etcd 成员

生产必须使用奇数成员：

- 3 个成员可容忍 1 个故障。
- 5 个成员可容忍 2 个故障。
- 不要用 2 个成员期待高可用。

etcd 必须启用：

- client TLS。
- peer TLS。
- 独立数据目录。
- 定期快照备份。

每个 Caster 的 etcd 客户端证书应来自同一个内部 CA。

`etcd_tls.domain_name` 必须匹配 etcd 证书 SAN。若使用：

```text
etcd-a.cluster.internal
etcd-b.cluster.internal
etcd-c.cluster.internal
```

可以给证书配置：

```text
DNS:*.cluster.internal
```

并设置：

```json
{
  "domain_name": "etcd-a.cluster.internal"
}
```

如果每个 endpoint 使用不同证书名，又希望配置里只有一个固定 `domain_name`，最省事的是使用统一内部通配符证书，或给每个 etcd 证书都加入同一个 SAN 名称。

### 6.4 首次导入账户

在 etcd 为空时，第一个启动的 Caster 会尝试用本地 `account_db` 初始化集群账户。

推荐：

- 先在每台节点准备相同的初始 `accounts.redb`。
- 或至少让第一个启动的节点拥有正确初始账户。
- 后续用户和挂载点通过管理端写入 etcd。

导入命令：

```bash
sudo -u rcaster /opt/rcaster/rcaster import-accounts \
  --database /var/lib/rcaster/accounts.redb \
  --input /etc/rcaster/accounts.json
```

### 6.5 提前写入最小 Caster Config

首次启动前，etcd 中需要存在：

```text
/rcaster/<cluster_id>/config/caster
```

最小示例：

```json
{
  "schema_version": 1,
  "generation": 1
}
```

使用 `etcdctl` 写入：

```bash
etcdctl \
  --endpoints=https://etcd-a.cluster.internal:2379 \
  --cacert=/etc/rcaster/pki/internal-ca.crt \
  --cert=/etc/rcaster/pki/etcd-client.crt \
  --key=/etc/rcaster/pki/etcd-client.key \
  put /rcaster/production/config/caster \
  '{"schema_version":1,"generation":1}'
```

后续在管理端修改配置时，generation 必须递增。

### 6.6 启动 Admission Coordinator

Coordinator 推荐单独用 systemd 管理。

无 TLS 仅适合本机实验：

```bash
/opt/rcaster/rcaster coordinator \
  --etcd-endpoint https://etcd-a.cluster.internal:2379 \
  --cluster-id production \
  --bind 0.0.0.0:5757 \
  --etcd-ca /etc/rcaster/pki/internal-ca.crt \
  --etcd-certificate /etc/rcaster/pki/etcd-client.crt \
  --etcd-private-key /etc/rcaster/pki/etcd-client.key \
  --etcd-domain etcd-a.cluster.internal \
  --tls-certificate /etc/rcaster/pki/coordinator.crt \
  --tls-private-key /etc/rcaster/pki/coordinator.key \
  --client-ca /etc/rcaster/pki/internal-ca.crt \
  --service-token "$RCASTER_SERVICE_TOKEN"
```

注意：

- `--tls-*`、`--client-ca`、`--service-token` 必须同时配置。
- etcd 四个 TLS 参数也必须同时配置。
- 私钥必须是 `0600`。
- `RCASTER_SERVICE_TOKEN` 应从权限为 `0600` 的环境文件读取，不要硬编码到 Git。

建议 systemd 使用：

```ini
EnvironmentFile=/etc/rcaster/coordinator.env
ExecStart=/opt/rcaster/rcaster coordinator ...
```

环境文件示例：

```text
RCASTER_SERVICE_TOKEN=<LONG_RANDOM_TOKEN>
```

当前设计不是自动“复制 Coordinator 到所有节点”。如果 Coordinator 主机故障，已建立的数据流不依赖 Coordinator，但新的 admission 会不可用。生产部署应监控 Coordinator，并为它准备经过测试的故障切换方案。

### 6.7 创建内部 mTLS 证书

集群管理端、Coordinator 客户端和 Relay 会使用 `cluster.coordinator_tls`。

`coordinator_tls` 包含：

- CA 证书。
- Caster 节点证书。
- Caster 节点私钥。
- `server_name`。
- `service_token`。
- 可选 OCSP。

这里的节点证书通常会同时用于：

- 连接 Coordinator 的客户端证书。
- Cluster Admin 的服务器证书。
- Relay 的服务器证书。

因此证书最好同时包含：

```text
extendedKeyUsage=serverAuth,clientAuth
```

`server_name` 必须匹配所有 Coordinator 和 Relay 服务器的证书 SAN。最稳妥的内部方案是：

1. 建立内部 CA。
2. 为内部服务使用统一的内部域名。
3. 所有内部服务证书包含同一个通配符 SAN，例如：

```text
DNS:*.cluster.internal
```

4. 配置：

```json
{
  "server_name": "coordinator.cluster.internal"
}
```

使用统一 SAN 的原因是同一个 `server_name` 会被 Coordinator 和 Relay 客户端共同使用，避免每个节点配置不同名字后互相验证失败。

### 6.8 节点 A 配置模板

`/etc/rcaster/caster.json`：

```json
{
  "bind": "127.0.0.1:2101",
  "tls_bind": "0.0.0.0:2102",
  "admin_bind": "127.0.0.1:5758",
  "public_bind": "0.0.0.0:8443",
  "health_bind": "0.0.0.0:9100",
  "health_metrics_token": "<LONG_RANDOM_METRICS_TOKEN>",
  "account_db": "/var/lib/rcaster/accounts.redb",
  "audit_log": "/var/log/rcaster/audit.jsonl",
  "history_db": "/var/lib/rcaster/history.redb",
  "tls_certificate": "/etc/rcaster/pki/server-a.crt",
  "tls_private_key": "/etc/rcaster/pki/server-a.key",
  "client_auth_required": true,
  "client_auth_require_tls": true,
  "source_auth_require_tls": true,
  "head_timeout_ms": 10000,
  "content_length_max_bytes": 1048576,
  "subscriber_buffer_events": 64,
  "cluster": {
    "etcd_endpoints": [
      "https://etcd-a.cluster.internal:2379",
      "https://etcd-b.cluster.internal:2379",
      "https://etcd-c.cluster.internal:2379"
    ],
    "cluster_id": "production",
    "caster_id": "caster-a",
    "runtime_epoch": "boot-20260101T000000Z-a",
    "relay_endpoint": "relay-a.cluster.internal:12102",
    "relay_bind": "0.0.0.0:12102",
    "coordinator_endpoint": "https://coordinator.cluster.internal:5757",
    "lease_ttl_s": 30,
    "coordinator_tls": {
      "ca_certificate": "/etc/rcaster/pki/internal-ca.crt",
      "certificate": "/etc/rcaster/pki/node-a-cluster.crt",
      "private_key": "/etc/rcaster/pki/node-a-cluster.key",
      "server_name": "coordinator.cluster.internal",
      "service_token": "<SHARED_SERVICE_TOKEN>"
    },
    "etcd_tls": {
      "ca_certificate": "/etc/rcaster/pki/internal-ca.crt",
      "certificate": "/etc/rcaster/pki/node-a-etcd.crt",
      "private_key": "/etc/rcaster/pki/node-a-etcd.key",
      "domain_name": "etcd-a.cluster.internal"
    }
  }
}
```

### 6.9 节点 B/C 只改这些字段

节点 B：

```text
caster_id       = caster-b
runtime_epoch   = 每次启动唯一
relay_endpoint  = relay-b.cluster.internal:12102
node certificate = node-b-cluster.crt/key
etcd certificate = node-b-etcd.crt/key
```

节点 C：

```text
caster_id       = caster-c
runtime_epoch   = 每次启动唯一
relay_endpoint  = relay-c.cluster.internal:12102
node certificate = node-c-cluster.crt/key
etcd certificate = node-c-etcd.crt/key
```

其它核心字段保持一致：

- `cluster_id`
- etcd endpoints
- `coordinator_endpoint`
- `service_token`
- `lease_ttl_s`
- `internal-ca.crt`

### 6.10 启动顺序

推荐顺序：

1. 时间同步。
2. etcd 三个成员。
3. 写入 Caster Config。
4. 导入初始账户。
5. 启动 Coordinator。
6. 启动节点 A。
7. 验证节点 A ready。
8. 启动节点 B。
9. 启动节点 C。
10. 验证跨节点 source、session 和 Relay。
11. 最后接入公网负载均衡或 DNS 流量。

不要同时启动所有节点后再排查第一个配置错误。先让一个 Caster ready，可以显著降低排错难度。

## 7. HTTPS 与证书配置总表

> 旧版说明：该表包含手工多证书时代的 Admin mTLS 配置。V3 当前以“每节点一张内部证书 + 可选一张公网证书”为准，管理员不使用客户端证书。

| 配置字段 | 证书谁来校验 | 是否需要客户端证书 | 用途 |
|---|---|---:|---|
| `tls_certificate` / `tls_private_key` | NTRIP 客户端、公网浏览器 | 否 | NTRIP TLS 和 Public HTTPS |
| `admin_client_crl` | Cluster Admin 服务端 | 是 | 管理端客户端 CRL |
| `relay_client_crl` | Relay 服务端 | 是 | Relay 客户端 CRL |
| `cluster.coordinator_tls` | Coordinator、Admin、Relay | 是 | 集群 mTLS |
| `cluster.etcd_tls` | etcd 服务端 | 是 | etcd client TLS |
| `tls_ocsp_response` | 客户端 | 否 | 静态 OCSP staple |
| `tls_ocsp_responder` | 客户端 | 否 | 在线 OCSP 刷新 |
| `coordinator_tls.server_ocsp_response` | 客户端 | 否 | Admin/Relay 静态 OCSP |
| `coordinator_tls.server_ocsp_responder` | 客户端 | 否 | Admin/Relay 在线 OCSP |

## 8. 公网证书怎么配置

### 8.1 推荐方式：可信 CA

优先使用：

- Let's Encrypt。
- 企业公共 CA。
- 企业统一 TLS 证书平台。

不要手工在客户端跳过证书错误。

### 8.2 需要哪些 SAN

证书 SAN 必须覆盖用户实际访问的域名：

```text
master.example.com
caster-a.example.com
caster-b.example.com
```

如果多个 Caster 共用同一个域名并由负载均衡分发：

```text
ntrip.example.com
```

每个 Caster 证书都可以只包含这个公共域名，因为客户端看到的是入口域名。

### 8.3 NTRIP TLS 与 Public HTTPS

两者共用：

```json
{
  "tls_certificate": "/etc/rcaster/pki/server.crt",
  "tls_private_key": "/etc/rcaster/pki/server.key"
}
```

启动后：

- `tls_bind` 提供 NTRIP TLS。
- `public_bind` 提供 HTTPS。

### 8.4 Let's Encrypt 自动续期

certbot 常见文件：

```text
/etc/letsencrypt/live/caster.example.com/fullchain.pem
/etc/letsencrypt/live/caster.example.com/privkey.pem
```

RCaster 以 `rcaster` 用户运行，不能直接依赖 root-only 私钥。

推荐使用部署脚本把新证书复制到固定位置：

1. 写入临时文件。
2. 设置 `fullchain` 为 `0644`。
3. 设置 private key 为 `rcaster:rcaster 0600`。
4. 原子 rename 替换正式文件。
5. 保留旧文件直到新文件验证成功。

示例流程：

```bash
sudo install -o root -g rcaster -m 0644 \
  /etc/letsencrypt/live/caster.example.com/fullchain.pem \
  /etc/rcaster/pki/server.crt.next

sudo install -o rcaster -g rcaster -m 0600 \
  /etc/letsencrypt/live/caster.example.com/privkey.pem \
  /etc/rcaster/pki/server.key.next

sudo mv /etc/rcaster/pki/server.crt.next /etc/rcaster/pki/server.crt
sudo mv /etc/rcaster/pki/server.key.next /etc/rcaster/pki/server.key
```

RCaster 每 10 秒检查文件变化：

- 新文件有效：替换新连接的 TLS 配置。
- 新文件无效：继续使用上一份有效配置并记录错误。
- 已有连接不重写，只影响新连接。

### 8.5 验证证书

```bash
openssl x509 \
  -in /etc/rcaster/pki/server.crt \
  -noout \
  -subject \
  -issuer \
  -dates \
  -ext subjectAltName
```

TLS 握手：

```bash
openssl s_client \
  -connect caster.example.com:2102 \
  -servername caster.example.com \
  -CAfile /etc/rcaster/pki/ca.crt
```

HTTPS：

```bash
curl --fail \
  --cacert /etc/rcaster/pki/ca.crt \
  https://caster.example.com:8443/
```

## 9. 内部 CA 和 mTLS 怎么生成

以下仅用于内部集群测试或企业内部 CA。生产应使用组织 CA/HSM 或受控签发流程。

### 9.1 创建内部 CA

```bash
sudo install -d -m 0700 -o root -g root /root/rcaster-ca
cd /root/rcaster-ca

openssl genpkey \
  -algorithm RSA \
  -pkeyopt rsa_keygen_bits:4096 \
  -out internal-ca.key

openssl req \
  -x509 \
  -new \
  -sha256 \
  -days 3650 \
  -key internal-ca.key \
  -subj "/CN=RCaster Internal CA" \
  -out internal-ca.crt
```

### 9.2 节点证书扩展

`node-a.ext`：

```ini
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=DNS:*.cluster.internal,DNS:caster-a.example.com
```

### 9.3 签发节点证书

```bash
openssl genpkey \
  -algorithm RSA \
  -pkeyopt rsa_keygen_bits:3072 \
  -out node-a.key

openssl req \
  -new \
  -key node-a.key \
  -subj "/CN=caster-a" \
  -out node-a.csr

openssl x509 \
  -req \
  -in node-a.csr \
  -CA internal-ca.crt \
  -CAkey internal-ca.key \
  -CAcreateserial \
  -days 825 \
  -sha256 \
  -extfile node-a.ext \
  -out node-a.crt
```

节点 B/C 使用相同的通配符 SAN，或者把实际需要的服务名都加入 SAN。

### 9.4 管理员客户端证书

> V3 已取消管理员浏览器客户端证书。本节仅保留为旧部署兼容资料，不应在新部署中执行。

旧实现如果使用 Cluster Admin mTLS，浏览器需要客户端证书：

`admin.ext`：

```ini
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth
subjectAltName=email:admin@example.com
```

签发：

```bash
openssl genpkey \
  -algorithm RSA \
  -pkeyopt rsa_keygen_bits:3072 \
  -out admin.key

openssl req \
  -new \
  -key admin.key \
  -subj "/CN=admin-user" \
  -out admin.csr

openssl x509 \
  -req \
  -in admin.csr \
  -CA internal-ca.crt \
  -CAkey internal-ca.key \
  -CAcreateserial \
  -days 365 \
  -sha256 \
  -extfile admin.ext \
  -out admin.crt

openssl pkcs12 \
  -export \
  -inkey admin.key \
  -in admin.crt \
  -certfile internal-ca.crt \
  -out admin.p12
```

浏览器导入 `admin.p12` 后，才能通过 Cluster Admin 的 mTLS 校验。

### 9.5 文件权限

```bash
sudo install -d -m 0750 -o root -g rcaster /etc/rcaster/pki

sudo install -o root -g rcaster -m 0644 internal-ca.crt /etc/rcaster/pki/internal-ca.crt
sudo install -o rcaster -g rcaster -m 0600 node-a.key /etc/rcaster/pki/node-a-cluster.key
sudo install -o root -g rcaster -m 0644 node-a.crt /etc/rcaster/pki/node-a-cluster.crt
```

所有私钥必须是 `0600`，owner 必须是实际运行 RCaster 的用户。

## 10. etcd TLS 配置

etcd 至少需要：

- `ca_certificate`
- `certificate`
- `private_key`
- `domain_name`

示例：

```json
{
  "etcd_endpoints": [
    "https://etcd-a.cluster.internal:2379",
    "https://etcd-b.cluster.internal:2379",
    "https://etcd-c.cluster.internal:2379"
  ],
  "etcd_tls": {
    "ca_certificate": "/etc/rcaster/pki/internal-ca.crt",
    "certificate": "/etc/rcaster/pki/node-a-etcd.crt",
    "private_key": "/etc/rcaster/pki/node-a-etcd.key",
    "domain_name": "etcd-a.cluster.internal"
  }
}
```

验证：

```bash
curl \
  --cacert /etc/rcaster/pki/internal-ca.crt \
  --cert /etc/rcaster/pki/node-a-etcd.crt \
  --key /etc/rcaster/pki/node-a-etcd.key \
  https://etcd-a.cluster.internal:2379/health
```

## 11. OCSP 与 CRL

### 11.1 静态 OCSP

```json
{
  "tls_ocsp_response": "/etc/rcaster/pki/server.ocsp.der"
}
```

适合：

- CA 能定期提供 OCSP response 文件。
- 希望节点不直接访问 OCSP responder。

### 11.2 在线 OCSP responder

```json
{
  "tls_ocsp_responder": {
    "url": "http://ocsp.example.internal",
    "refresh_interval_s": 3600
  }
}
```

RCaster 会在后台刷新，不阻塞 NTRIP 数据面。

### 11.3 CRL

Cluster Admin：

```json
{
  "admin_client_crl": "/etc/rcaster/pki/admin-client.crl"
}
```

Relay：

```json
{
  "relay_client_crl": "/etc/rcaster/pki/relay-client.crl"
}
```

CRL 文件和 CA 文件应定期原子替换。

## 12. 防火墙配置

> 旧版说明：V3 使用 `admin_plain_bind` 和 `admin_bind` 区分 Admin HTTP/HTTPS，且管理员不需要客户端证书。端口和暴露范围以本页前面的 V3 端口表为准。

以下是逻辑规则，具体命令取决于防火墙软件。

| 来源 | 目标 | 端口 | 说明 |
|---|---|---:|---|
| 公网 | Caster | 2102 | NTRIP TLS |
| 公网 | Caster | 8443 | Public HTTPS |
| 运维网 | Caster | 5758 | Admin HTTPS/mTLS |
| 监控网 | Caster | 9100 | health/metrics |
| Caster A/B/C | etcd | 2379 | etcd client |
| etcd A/B/C | etcd | 2380 | peer |
| Caster A/B/C | Coordinator | 5757 | admission mTLS |
| Caster A/B/C | Caster A/B/C | 12102 | relay mTLS |

默认不要开放：

- 公网 2379/2380。
- 公网 5757。
- 公网 5758。
- 公网 12102。
- 公网明文 2101。

## 13. 账户和挂载点配置建议

### 管理员

- `role=admin`
- `web_enabled=true`
- 使用独立强密码
- 不用于普通 NTRIP 客户端

### 源站用户

- `enabled=true`
- `ntrip_enabled=true`
- 只为需要上传的 mountpoint 授权

### 普通客户端用户

- `enabled=true`
- `ntrip_enabled=true`
- 根据业务设置 per-user session quota

### Mountpoint

- `enabled=true`
- 只有需要公开展示时设置 `advertise=true`
- 配置正确经纬度、覆盖半径和 STR 元数据
- NTRIP1 上传密码单独设置
- 使用 `source_expectation` 限定格式和 MSM 版本

## 14. 启动后的验证清单

### 单节点

- `/health/live` 返回成功。
- `/health/ready` 返回成功。
- 管理端可以登录。
- 公网目录可以打开。
- 管理员账号为 `role=admin`。
- NTRIP TLS 证书校验成功。
- 一个测试源站可以 `ACTIVE`。
- 一个测试客户端可以收到字节。
- 断开源站后订阅者连接关闭。
- `/metrics` 有 active source 和 connection 数据。

### 集群

- 三个 etcd 成员健康。
- 每个 Caster 使用不同 `caster_id`。
- 每个 Caster 的 `lease` health 为 true。
- 每个 Caster 的 config/blacklist/source/account Watch 为 true。
- 任意节点都能看到同一用户和 mountpoint。
- 源站只在一个节点成为 Owner。
- 其它节点客户端订阅时建立 Relay。
- 跨节点用户配额不会超卖。
- 节点失去 etcd 后 readiness 变为 false。
- 用户禁用后，其连接从所在节点断开。
- `rcaster pki status --config ...` 能验证节点证书、身份 SAN 和 trust bundle。
- 三个 core 中只有一个 Active Issuer。
- 未审批的 edge 不能连接 etcd、Coordinator 或 Relay。
- Admin HTTP/HTTPS 都能仅凭管理员用户名密码登录，不要求浏览器客户端证书。
- 节点证书和公网证书的到期指标正常。

## 15. 备份

### Standalone

开启：

```json
{
  "standalone_backup_dir": "/var/lib/rcaster/backups",
  "standalone_backup_interval_s": 3600,
  "standalone_backup_retention": 168
}
```

手动备份：

```bash
/opt/rcaster/rcaster backup-standalone \
  --database /var/lib/rcaster/accounts.redb \
  --config /etc/rcaster/caster.json \
  --output-dir /var/lib/rcaster/backups/manual-$(date +%Y%m%dT%H%M%SZ)
```

### Cluster

使用仓库中的：

- `rcaster-etcd-backup.service`
- `rcaster-etcd-backup.timer`

备份必须：

- 使用 etcd client TLS。
- 写入私有目录。
- 不覆盖已有快照。
- 定期在隔离环境做恢复演练。

## 16. 常见错误

> 旧版说明：以下错误文本和证书路径来自手工多证书部署。V3 应优先检查 `pki status`、`admin_plain_bind`/`admin_bind`、Enrollment、Renewal 和 trust bundle。

### `private key file permissions allow group or other access`

私钥权限过宽。

```bash
chown rcaster:rcaster /path/to/key
chmod 0600 /path/to/key
```

### `standalone admin API requires tls_certificate`

启用了 `admin_bind`，但没有配置：

```json
{
  "tls_certificate": "...",
  "tls_private_key": "..."
}
```

### `public API requires tls_certificate`

启用了 `public_bind`，但没有 top-level TLS 证书。

### `relay listener requires coordinator_tls`

启用了 `cluster.relay_bind`，但没有配置 `cluster.coordinator_tls`。

### `admin API requires coordinator_tls`

Cluster 模式启用了 `admin_bind`，但缺少 `cluster.coordinator_tls`。

### Coordinator 连接失败

检查：

- `coordinator_endpoint` 是否可从 Caster 访问。
- Coordinator 证书 SAN 是否匹配 `server_name`。
- `service_token` 是否一致。
- CA 是否一致。
- 私钥权限是否正确。

### Relay 连接失败

检查：

- `relay_endpoint` 是否是其它节点可访问的地址。
- 12102 防火墙。
- `server_name` 是否匹配 Relay 证书。
- 所有节点是否使用同一内部 CA。
- Relay service token 是否一致。

### 公网 HTTPS 正常，但管理端无法访问

管理端和公网端证书来源可能不同：

- Public 使用 top-level `tls_certificate`。
- Standalone Admin HTTPS 使用 top-level `tls_certificate`。
- Cluster Admin HTTPS 使用该节点的 V3 节点证书。
- V3 管理员不需要浏览器客户端证书；检查用户名/密码、session、CSRF、监听端口和证书 SAN。

### readiness=false

先看：

```bash
curl http://127.0.0.1:9100/health/ready
curl -H "Authorization: Bearer <METRICS_TOKEN>" \
  http://127.0.0.1:9100/metrics
```

重点指标：

```text
rcaster_cluster_dependency_healthy{kind="lease"}
rcaster_cluster_dependency_healthy{kind="config"}
rcaster_cluster_dependency_healthy{kind="blacklist"}
rcaster_cluster_dependency_healthy{kind="sources"}
rcaster_cluster_dependency_healthy{kind="accounts"}
```

### 源站在一个节点上线，另一个节点看不到

检查：

- source Watch 健康。
- `/rcaster/<cluster_id>/runtime/sources/` 是否有 ACTIVE route。
- 两个 Caster 的 `cluster_id` 是否一致。
- 两个 Caster 是否连接同一个 etcd 集群。
- 防火墙是否允许 Relay 12102。
- `relay_endpoint` 是否填写了内部可达地址，而不是 `127.0.0.1`。

## 17. 生产上线前必须替换

- 所有示例密码。
- 所有 `<PLACEHOLDER>`。
- 自签名或内部 CA 签发的 NTRIP TLS/Public HTTPS 公网证书。
- 示例域名。
- 示例 metrics token。
- 示例 service token。
- 默认文件权限。
- 默认端口和防火墙规则。
- 示例 Root/Issuing CA、节点证书和 bootstrap token。

## 18. 最小验收顺序

1. 单节点 Standalone 跑通。
2. `pki init`、`pki status` 和 Root CA 离线保存通过。
3. Admin HTTP 和 HTTPS 均可在无客户端证书时登录。
4. 一个源站和一个客户端跑通。
5. 三个 core 在 etcd quorum 前完成证书签发，随后形成 etcd。
6. 公网 edge 申请、管理员审批和一次性激活通过。
7. 第二个 Caster、跨节点 Relay 和任意节点管理通过。
8. 续期、吊销/CRL、Issuer failover 和一次完整 CA 轮换通过。
9. 真实 NTRIP TLS 接收机验证通过。
10. 最后接入公网 DNS/LB。

V3 的完整测试项和上线判定以
[`rcaster-v3-pki-acceptance-checklist.md`](rcaster-v3-pki-acceptance-checklist.md)为准。

不要跳过前 4 步直接搭集群。绝大多数部署问题都会在单节点阶段提前暴露。
