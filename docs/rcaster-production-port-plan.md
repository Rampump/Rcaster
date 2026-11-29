# RCaster 正式生产端口与防火墙方案

状态：正式生产基线
日期：2026-11-28
适用范围：RCaster V3、core/edge 多节点、Nginx 统一门户

本文是正式生产部署的端口依据。此前 soak 使用的 `18443`、`32379`、
`42379`、`52379`、`32101`、`42101`、`52101`、`62101` 等端口不再用于生产。

## 1. 最终结论

生产环境只保留一个 Web 入口和一个 NTRIP 入口：

```text
用户 -> https://<节点域名>/
用户 -> <节点域名或IP>:2102
```

其中：

- `443` 同时承载统一门户、Public API、Admin、WebSocket 和 Enrollment。
- `2102` 承载 NTRIP TLS。
- 如果设备确实不支持 NTRIP TLS，才额外开放 `2101` 明文 NTRIP。
- `80` 只用于跳转 HTTPS和 ACME HTTP-01 验证。
- Admin、Public 后端、health 和 Enrollment 后端只监听本机。
- etcd、Coordinator、Relay 和 Renewal 只对集群节点开放。

禁止继续使用 soak 端口偏移方案。

## 2. 每台公网节点需要开放的端口

适用于所有需要被用户或 NTRIP 客户端直接访问的 core/edge 节点。

| 端口 | 协议 | 用途 | 来源 |
|---:|---|---|---|
| `80/tcp` | HTTP | 跳转 HTTPS；ACME 验证 | 公网 |
| `443/tcp` | HTTPS | 统一门户、Public API、Admin、WebSocket、Enrollment | 公网 |
| `2102/tcp` | NTRIP TLS | 生产 NTRIP 入口 | 公网或客户端白名单 |
| `2101/tcp` | NTRIP | 仅在接收机不支持 TLS 时启用 | 公网或客户端白名单 |
| `22/tcp` | SSH | 运维 | 仅管理员固定 IP |

最小推荐：

```text
80, 443, 2102, 22
```

如果使用 DNS-01 证书、已有负载均衡或 Cloudflare，可不开放 `80`。

如果所有接收机都支持 TLS，不要开放 `2101`。

## 3. 每台节点的本机后端端口

以下端口只监听 `127.0.0.1`，不得加入云安全组：

| 端口 | 配置项 | 用途 |
|---:|---|---|
| `8443/tcp` | `public_plain_bind` | RCaster 统一门户后端 |
| `5758/tcp` | `admin_plain_bind` | RCaster Admin 后端 |
| `9100/tcp` | `health_bind` | `/health/live`、`/health/ready`、`/metrics` |
| `7443/tcp` | `pki.enrollment.bind` | core 的 Enrollment 后端，由 Nginx 转发 |

对应配置：

```json
{
  "public_plain_bind": "127.0.0.1:8443",
  "admin_plain_bind": "127.0.0.1:5758",
  "health_bind": "127.0.0.1:9100",
  "http_proxy": {
    "trusted_cidrs": ["127.0.0.1/32", "::1/128"]
  }
}
```

不再需要公网开放的 `5759` 和 `8444`。Nginx 使用 `443` 终止 HTTPS，
RCaster 后端只提供本机 HTTP。

## 4. 边缘节点需要开放的端口

### 入站

| 端口 | 来源 | 用途 |
|---:|---|---|
| `80/tcp` | 公网 | HTTP 跳转和证书验证，可选 |
| `443/tcp` | 公网 | 该节点的网页、API 和 Admin |
| `2102/tcp` | NTRIP 客户端 | TLS NTRIP |
| `2101/tcp` | NTRIP 客户端 | 明文 NTRIP，可选 |
| `12102/tcp` | core 和已批准 edge IP | Relay mTLS |
| `22/tcp` | 管理员 IP | SSH |

边缘节点入站不需要：

```text
2379, 2380, 5757, 7443, 7444, 5758, 5759, 8443, 8444, 9100
```

### 出站

| 目标端口 | 目标 | 用途 |
|---:|---|---|
| `443/tcp` | core 节点 | Enrollment 和后续管理 API |
| `2379/tcp` | core etcd | shared config、accounts、session |
| `5757/tcp` | Coordinator | 源站和用户准入 |
| `7444/tcp` | core Renewal | 节点证书续期 mTLS |
| `12102/tcp` | core/其他 relay | 数据面 Relay |
| `2101/2102/tcp` | 上游数据源或目标 caster | NTRIP 数据交换 |

如果云端安全组不方便配置出站，至少保证默认允许上述目标端口。

## 5. 内部 core 节点需要开放的端口

### 公网入站

| 端口 | 来源 | 用途 |
|---:|---|---|
| `80/tcp` | 公网 | HTTP 跳转和证书验证，可选 |
| `443/tcp` | 公网 | 统一门户、Admin、Public API、Enrollment |
| `2102/tcp` | NTRIP 客户端 | TLS NTRIP |
| `2101/tcp` | NTRIP 客户端 | 明文 NTRIP，可选 |
| `22/tcp` | 管理员 IP | SSH |

### 集群安全组入站

| 端口 | 来源 | 用途 |
|---:|---|---|
| `2379/tcp` | 仅 core 和已批准 edge IP | etcd Client API |
| `2380/tcp` | 仅其他 core IP | etcd Peer |
| `5757/tcp` | 仅 core 和 edge IP | Coordinator gRPC/mTLS |
| `12102/tcp` | 仅 core 和 edge IP | Relay gRPC/mTLS |
| `7444/tcp` | 仅 core 和 edge IP | 节点证书 Renewal mTLS |

`7443/tcp` Enrollment 只监听 `127.0.0.1:7443`，由 core 的 Nginx
`443` 转发，不加入集群或公网安全组。

如果 Coordinator 只部署在 core-a，`5757` 只需在 core-a 开放。

如果只有部分节点运行 Relay，`12102` 只需在运行 Relay 的节点开放。

## 6. Nginx 路径复用

### 所有节点

```text
https://<节点>/
  -> 127.0.0.1:8443

https://<节点>/api/v1/*
  -> 127.0.0.1:8443

https://<节点>/admin/*
  -> 127.0.0.1:5758
```

### core 节点额外路径

```text
https://<core>/cluster/v1/enrollment/*
  -> https://127.0.0.1:7443
```

Nginx 必须使用内部 trust bundle 验证 Enrollment 后端证书，并限制请求体大小。
可直接引用
[`deploy/nginx/rcaster-enrollment-core.conf.example`](../deploy/nginx/rcaster-enrollment-core.conf.example)。
core 节点内部证书的 hostname/SAN 必须覆盖该节点的公网 `server_name`，
这样 Nginx 才能启用 `proxy_ssl_verify on`。

### Renewal

当前 RCaster 的 Renewal 必须直接读取客户端节点证书：

```text
POST /cluster/v1/pki/renew
```

因此生产基线保留：

```text
edge -> core:7444/tcp
```

`7444` 只允许 core 和已批准 edge IP，不能对公网任意地址开放。

若以后要求连 `7444` 也合并进 `443`，必须先实现并测试：

- Nginx 客户端证书验证。
- 将客户端证书安全转发给 RCaster。
- RCaster 只信任受信 Nginx 来源。
- 证书链、集群 ID、节点 ID、SAN、有效期和 CRL 全部重新验证。

在完成这些改动前，不要用普通 `proxy_pass` 合并 Renewal。

## 7. 云安全组配置示例

### 所有公网节点

| 类型 | 协议 | 端口 | 来源 | 说明 |
|---|---|---|---|---|
| 入站 | TCP | `80` | `0.0.0.0/0` | 可选 |
| 入站 | TCP | `443` | `0.0.0.0/0` | 必须 |
| 入站 | TCP | `2102` | 客户端 CIDR | 推荐 |
| 入站 | TCP | `2101` | 客户端 CIDR | 可选 |
| 入站 | TCP | `22` | 管理员固定 IP | 必须限制 |

### core 节点额外规则

| 类型 | 协议 | 端口 | 来源 | 说明 |
|---|---|---|---|---|
| 入站 | TCP | `2379` | core/edge 节点 IP | etcd |
| 入站 | TCP | `2380` | core 节点 IP | etcd peer |
| 入站 | TCP | `5757` | core/edge 节点 IP | Coordinator |
| 入站 | TCP | `12102` | core/edge 节点 IP | Relay |
| 入站 | TCP | `7444` | core/edge 节点 IP | Renewal |

### edge 节点额外规则

| 类型 | 协议 | 端口 | 来源 | 说明 |
|---|---|---|---|---|
| 入站 | TCP | `12102` | core 和其他 edge IP | Relay |

## 8. 严禁公网开放

以下端口不得直接加入 `0.0.0.0/0`：

```text
2379, 2380, 5757, 7443, 7444, 5758, 5759, 8443, 8444, 9100, 12102
```

`7443`、`5758`、`8443`、`9100` 默认只监听本机。

## 9. 端口数量

### 推荐且启用 NTRIP TLS

普通用户可见：

```text
80, 443, 2102
```

### 推荐且只使用明文 NTRIP

```text
80, 443, 2101
```

### 不需要 HTTPS 或 HTTP 跳转

```text
443, 2102
```

### 集群内部额外端口

根据角色只对节点 IP 开放：

```text
2379, 2380, 5757, 12102, 7444
```

### 本机端口

```text
8443, 5758, 7443, 9100
```

## 10. 上线前检查

每台节点：

```bash
ss -ltnp
```

预期只看到：

```text
0.0.0.0:443       nginx
0.0.0.0:2102      rcaster
127.0.0.1:8443    rcaster
127.0.0.1:5758    rcaster
127.0.0.1:9100    rcaster
```

core 额外看到：

```text
0.0.0.0:2379      etcd
0.0.0.0:2380      etcd
0.0.0.0:5757      coordinator
0.0.0.0:12102     rcaster
0.0.0.0:7444      rcaster
127.0.0.1:7443    rcaster
```

edge 额外看到：

```text
0.0.0.0:12102     rcaster
```

不应再看到：

```text
18443
32379
42379
52379
32101
42101
52101
62101
```
