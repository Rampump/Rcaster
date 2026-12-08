# 四机集群建群运行手册（3 core + 1 edge，初始节点生成 CA）

本手册对应一套**已经确定的真实拓扑**，不是通用示例。所有命令在目标机上以 root 执行，`rcaster` 假定安装在 `/opt/rcaster/rcaster`。

## 0. 拓扑与角色

| 机器 | 内网 | 角色 | 监听 |
|---|---|---|---|
| 101.33.212.76 | 10.0.0.9 | etcd member + core（初始节点 / Issuer） | NTRIP 2101、Admin 5758/5759、Coordinator 5757、Relay 12102、Enrollment 7443、Renew 7444、Health 9100 |
| 139.199.14.2 | 10.0.4.4 | etcd member + core | 同上 |
| 134.175.139.223 | 10.0.24.4 | etcd member + core | 同上 |
| 43.142.126.162 | — | edge | NTRIP 2101、Admin 5758、Health 9100 |

命名固定为 `core-a` / `core-b` / `core-c` / `edge-01`，`cluster_id` 取 `production`。

两个拓扑层面的注意点：

- **三台 core 都监听 5757，持租约者胜出。** 三台各跑一个 `rcaster coordinator`，通过 etcd 上的 `/rcaster/<cluster_id>/runtime/admission-coordinator/owner` 抢租约：抢到的提供准入，抢不到的进 standby 并持续重新竞选。standby 对 gRPC 直接回 `UNAVAILABLE`，serve 侧按 `coordinator_endpoints` 轮换到真正的 leader，所以任意一台 core 挂掉都不会让准入整体不可用，租约到期后新的 leader 会在一个 TTL 周期内接管。
- **etcd 用的是内网地址。** 安全组必须放通 2379/2380 的**内网**互通；把公网 IP 写进 `etcd_endpoints` 会在跨可用区时抖动。

## 1. 顺序（这一条决定成败）

```text
第 0 步  四台都装好二进制、服务账号与 systemd 单元（不启动）
第 1 步  core-a 生成 CA（只做一次）
第 2 步  三台 core 组成 etcd quorum（与 RCaster 无关，可独立完成）
第 3 步  core-a 启动 rcaster → Enrollment 自动可用
第 4 步  core-b / core-c 审批入群
第 5 步  edge-01 审批入群
第 6 步  验收
```

**不要**在 etcd 还没建好 quorum 时就去跑 `pki enroll`：Enrollment 的数据面在 etcd 里，quorum 没成时它必然失败。`pki init` 附带的一次性激活码（AC）只在「必须先入群、etcd 后建」这一种倒序场景下才有用，而且只有 30 分钟有效期——本拓扑不需要走那条路。

## 1.1 第 0 步：四台都装包（先装不启动）

这一步四台完全一样，做完之后才进入 CA 与 etcd 的差异化操作。

```bash
# 服务账号（unit 里的 User=rcaster）
useradd --system --home /var/lib/rcaster --shell /usr/sbin/nologin rcaster || true

# 二进制与目录
install -d -m 0755 -o root -g root /opt/rcaster
install -m 0755 rcaster /opt/rcaster/rcaster
install -d -m 0750 -o rcaster -g rcaster /var/lib/rcaster /var/lib/rcaster/pki /var/log/rcaster
install -d -m 0700 -o root -g root /etc/rcaster /etc/rcaster/pki

# 自检：这个二进制能否在本机跑起来
/opt/rcaster/rcaster --help
```

`--help` 必须打出 `serve` / `coordinator` / `pki` 三个子命令。如果报 `GLIBC_2.xx not found`，说明二进制是在更高版本的系统上编的——本手册的产物是 `-target x86_64-linux-gnu.2.36`，Debian 12/13 都能跑。

systemd 单元用仓库里的 `deploy/systemd/rcaster.service`，**只需改一行**：`ExecStart` 里的配置路径要和后面实际生成的文件名一致（本手册用 `/etc/rcaster/caster.json`，若按 `pki init --config-out /etc/rcaster/core-a.json` 生成，就要么改 unit、要么把文件放成 `caster.json`）。三台 core 还要再加一句 `After=etcd.service`，保证 etcd 先起：

```bash
install -m 0644 rcaster.service /etc/systemd/system/rcaster.service
# core 上加前面依赖
sed -i 's/^After=network-online.target/After=network-online.target etcd.service/' \
  /etc/systemd/system/rcaster.service
systemctl daemon-reload
# 注意：这里只 enable，不 start
systemctl enable rcaster
```

**不要**在这一步 `start`：core-a 还没有 CA、三台都还没有 `cluster` 段，起来只会反复重启。


## 2. 初始节点（core-a）生成 CA —— 只做一次

CA 只在第一台机器生成。重复执行 `pki init` 会换掉 Root CA，等于废掉整个集群的信任根。

### 2.1 目录与账号

```bash
useradd --system --home /var/lib/rcaster --shell /usr/sbin/nologin rcaster || true
install -d -m 0750 -o rcaster -g rcaster /var/lib/rcaster/pki
install -d -m 0700 -o root -g root /var/log/rcaster /etc/rcaster /etc/rcaster/pki
install -d -m 0700 -o root -g root /root/rcaster-root-export
```

### 2.2 生成 Root CA + Issuing CA(gen1) + core-a 自己的节点证书

```bash
/opt/rcaster/rcaster pki init \
  --profile ha3 \
  --cluster-id production \
  --caster-id core-a \
  --hostname 101.33.212.76 \
  --ip 10.0.0.9 \
  --root-export /root/rcaster-root-export \
  --state-dir /var/lib/rcaster/pki \
  --pin-out /etc/rcaster/pki/pin-root.txt \
  --config-out /etc/rcaster/core-a.json
```

产物与处置：

| 产物 | 路径 | 处置 |
|---|---|---|
| Root CA 私钥 | `/root/rcaster-root-export/root-ca.key` | **转离线后从服务器删除**，永不联网 |
| Root CA 证书 | `/root/rcaster-root-export/root-ca.crt` | 公开材料，可分发 |
| Issuing CA gen1 | `/var/lib/rcaster/pki/issuing-ca/1.crt`、`1.key` | 只在 core，`0600`，不进网页、不进 Git |
| 信任链 | `/var/lib/rcaster/pki/trust/trust-bundle.pem` | 分发给所有节点 |
| Root 指纹 pin | `/etc/rcaster/pki/pin-root.txt` | 装机时人工核对，防假 Enrollment |
| 节点身份 | `/var/lib/rcaster/pki/node/` | core-a 的 mTLS 证书 |
| 服务令牌 | `/var/lib/rcaster/pki/service-token` | 只给本机 core 用 |

### 2.3 Root CA 离线化

```bash
gpg --symmetric --cipher-algo AES256 -o /mnt/offline/root-ca.key.gpg /root/rcaster-root-export/root-ca.key
sha256sum /mnt/offline/root-ca.key.gpg > /mnt/offline/root-ca.key.gpg.sha256
sync && umount /mnt/offline
shred -u /root/rcaster-root-export/root-ca.key
```

`root-ca.crt` 与 `metadata.json`（含 Root 指纹）不是秘密，保留可随时核对。

## 3. 三台 core 组成 etcd quorum

先去三台机器上装 etcd（版本用 3.7.4，二进制单文件，无依赖）：

```bash
# core-a 上已经下好的包，直接分发给另外两台
scp /tmp/etcd-v3.7.4-linux-amd64.tar.gz core-b:/tmp/
scp /tmp/etcd-v3.7.4-linux-amd64.tar.gz core-c:/tmp/

# 三台都执行
cd /tmp && tar xzf etcd-v3.7.4-linux-amd64.tar.gz
install -m 0755 etcd-v3.7.4-linux-amd64/etcd     /usr/local/bin/etcd
install -m 0755 etcd-v3.7.4-linux-amd64/etcdctl  /usr/local/bin/etcdctl
useradd --system --home /var/lib/etcd --shell /usr/sbin/nologin etcd || true
install -d -m 0700 -o etcd -g etcd /var/lib/etcd
/usr/local/bin/etcd --version | head -1
```

`--version` 要打出 `etcd Version: 3.7.4`。若包是从网上下载的，先 `sha256sum -c` 校验官方 `SHA256SUMS` 再用。

每台机器上启动 etcd，替换 `ETCD_NAME` 与 `ETCD_IP`：core-a=`10.0.0.9`，core-b=`10.0.4.4`，core-c=`10.0.24.4`。

```bash
ETCD_NAME=core-a
ETCD_IP=10.0.0.9
/usr/local/bin/etcd \
  --name "$ETCD_NAME" \
  --data-dir /var/lib/etcd \
  --listen-client-urls "http://${ETCD_IP}:2379,http://127.0.0.1:2379" \
  --advertise-client-urls "http://${ETCD_IP}:2379" \
  --listen-peer-urls "http://${ETCD_IP}:2380" \
  --initial-advertise-peer-urls "http://${ETCD_IP}:2380" \
  --initial-cluster "core-a=http://10.0.0.9:2380,core-b=http://10.0.4.4:2380,core-c=http://10.0.24.4:2380" \
  --initial-cluster-state new \
  --initial-cluster-token rcaster-production
```

这三个参数一旦建过数据就**不能再改**：`--initial-cluster-token` 变了等于另一套集群，`--initial-cluster-state new` 只在首次建群用（重启沿用旧 `data-dir` 时不要带它）。所以第一次就把它写成 systemd 单元，而不是留在 shell 里：

```bash
cat >/etc/systemd/system/etcd.service <<'UNIT'
[Unit]
Description=etcd
After=network-online.target
Wants=network-online.target

[Service]
Type=notify
User=etcd
Group=etcd
ExecStart=/usr/local/bin/etcd \
  --name core-a \
  --data-dir /var/lib/etcd \
  --listen-client-urls http://10.0.0.9:2379,http://127.0.0.1:2379 \
  --advertise-client-urls http://10.0.0.9:2379 \
  --listen-peer-urls http://10.0.0.9:2380 \
  --initial-advertise-peer-urls http://10.0.0.9:2380 \
  --initial-cluster core-a=http://10.0.0.9:2380,core-b=http://10.0.4.4:2380,core-c=http://10.0.24.4:2380 \
  --initial-cluster-state new \
  --initial-cluster-token rcaster-production
Restart=on-failure
RestartSec=2
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload && systemctl enable --now etcd
```

验收：

```bash
ETCDCTL_API=3 etcdctl \
  --endpoints=http://10.0.0.9:2379,http://10.0.4.4:2379,http://10.0.24.4:2379 \
  endpoint health
```

三行都必须 `healthy: true`。没全绿不要进入下一步。

## 4. core-a 配置：补上集群段并启动

`pki init --config-out` 生成的配置**不含 `cluster` 段**，必须手工补，否则只是单机。

**只补 `cluster` 这一节，`pki` 段保持 `pki init` 生成的原样。** 生成的 `pki` 段里有 `identity_dir` / `trust_bundle` / `root_pin_file` / `service_token_file`，以及最关键的：

```json
"issuer": {
  "enabled": true,
  "generation": 1,
  "certificate_file": "/var/lib/rcaster/pki/issuing-ca/1.crt",
  "key_file": "/var/lib/rcaster/pki/issuing-ca/1.key"
}
```

`issuer.enabled` 的**默认值是 `false`**。如果照着手抄一份精简的 `pki` 段（只写 role/cluster_id/caster_id/hostnames/ips），Issuer 就被静默关掉了 —— 表现为 core-b 提交入群申请后一直 `PENDING`，管理员点批准也没人签发。所以这里只能用「在生成文件上追加」的方式改，不要整段替换。

要追加的内容（合并进 `pki init` 生成的那个 JSON 的顶层）：

```json
"cluster": {
  "etcd_endpoints": ["http://10.0.0.9:2379", "http://10.0.4.4:2379", "http://10.0.24.4:2379"],
  "cluster_id": "production",
  "caster_id": "core-a",
  "runtime_epoch": "core-a-2026-11-28",
  "relay_endpoint": "10.0.0.9:12102",
  "relay_bind": "0.0.0.0:12102",
  "coordinator_endpoints": ["http://10.0.0.9:5757", "http://10.0.4.4:5757", "http://10.0.24.4:5757"]
}
```

同时确认这几个绑定项存在（生成的骨架已含前三项，`admin_bind` / `health_bind` 按需补）：

```json
"bind": "0.0.0.0:2101",
"admin_plain_bind": "0.0.0.0:5758",
"admin_bind": "0.0.0.0:5759",
"public_plain_bind": "0.0.0.0:8443",
"health_bind": "0.0.0.0:9100",
"account_db": "/var/lib/rcaster/accounts.redb",
"audit_log": "/var/log/rcaster/audit.jsonl"
```

改完先做静态校验，别直接起服务：

```bash
/opt/rcaster/rcaster pki status --config /etc/rcaster/core-a.json
```

能打印 `state=ACTIVE` 就说明配置能被解析、身份目录能读到；若报 `configuration does not contain pki`，说明 `pki` 段被写到了 `cluster` 里面。

要点：

- `pki` 必须在**顶层**，写进 `cluster.pki` 会被拒绝。
- `relay_endpoint` 用内网地址；`relay_bind` 决定监听。三台 core 都开 12102。
- `hostnames` / `ips` 必须覆盖其他节点访问本机 Enrollment 时实际用的名字；只写公网 IP 就不要再配域名，否则 SAN 不覆盖、mTLS 自检失败。
- `runtime_epoch` 每次重装都换新值，它是防止旧 epoch 残留 claim 的 fencing 标记。
- `coordinator_endpoints` 列全三台的 5757。serve 启动时连第一个能连上的，调用失败（standby / 超时 / 连接断）就按列表轮换，并把可用的那台记为后续默认目标。
- `coordinator_endpoint`（单值）仍然可用，适合单 coordinator 或临时拓扑；和 `coordinator_endpoints` **不能同时配**，配置校验会直接拒绝。
- edge 也用同一份三台列表，这样 core-a 挂掉时 edge 不会卡在死地址上。

下发集群配置（唯一配置源）：

```bash
ETCDCTL_API=3 etcdctl --endpoints=http://10.0.0.9:2379 put /rcaster/production/config/caster '{
  "schema_version": 1,
  "generation": 1,
  "client_auth_required": false,
  "source_auth_required": true
}'
```

字段以 `rcaster-service/src/config.rs` 的 `CasterConfig` 为准，缺省按默认值补，`schema_version` 必须是 `1`。

启动：

```bash
systemctl enable --now rcaster
journalctl -u rcaster -f
```

看到 `listening on 0.0.0.0:2101` 且 `curl -s localhost:9100/health/ready` 返回 `ready`，说明集群运行时、租约与 watcher 都正常。

健康端点是 `/health/live`、`/health/ready`、`/metrics` 三个，**没有 `/healthz`**（访问 `/healthz` 会返回 `not found`，别误判成服务没起来）。

### 4.1 coordinator 三台同跑

三台 core 各起一份，单元文件只有 `--bind` 的 IP 不同：

```bash
cat >/etc/systemd/system/rcaster-coordinator.service <<'UNIT'
[Unit]
Description=RCaster Coordinator (etcd lease failover)
After=network-online.target etcd.service
Wants=network-online.target

[Service]
Type=simple
User=rcaster
Group=rcaster
ExecStart=/opt/rcaster/rcaster coordinator \
  --etcd-endpoint http://10.0.0.9:2379 \
  --cluster-id production \
  --bind 10.0.0.9:5757
Restart=always
RestartSec=2
ProtectSystem=strict
ProtectHome=true
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload && systemctl enable --now rcaster-coordinator
```

要点：

- `--bind` 写**内网 IP**，不要 `0.0.0.0`，避免把 5757 暴露到公网。
- 三台要么都不开 `--tls-*`，要么三台参数完全一致；否则客户端握手会一半成功一半失败。
- **抢不到租约时进程不会退出**，日志里会周期性出现竞选重试，这是正常的热备状态。
- 停掉当前 leader（`systemctl stop rcaster-coordinator`），另一台应在 15 秒 TTL 内接管，serve 侧不需要重启。

验证：

```bash
# 三台都应该在监听 5757
for host in 10.0.0.9 10.0.4.4 10.0.24.4; do
  printf '%s -> ' "$host"
  timeout 3 bash -c "</dev/tcp/$host/5757" 2>/dev/null && echo listening || echo down
done
# leader 的唯一标记：etcd 里的 owner key 存在
ETCDCTL_API=3 etcdctl --endpoints=http://10.0.0.9:2379 \
  get /rcaster/production/runtime/admission-coordinator/owner
```

## 5. core-b / core-c 审批入群

core-b / core-c 与 core-a 的差异只有四处：

1. `cluster.caster_id`、`runtime_epoch`、`pki.caster_id` 换成自己的；
2. `pki.hostnames` / `pki.ips` 换成自己的（其他节点访问本机时实际用的名字）；
3. **`pki.issuer.enabled` 改成 `false`**（或者整段删掉 `issuer`，默认就是关闭）。Issuing CA 私钥只在 core-a，其余 core 不签证书；
4. `pki.enrollment.urls` 指向三个 core 的 7443（可以列多个，按顺序尝试）。

`pki` 的最小形态如下，其余字段走默认值（`identity_dir` / `trust_bundle` / `root_pin_file` / `service_token_file` 的默认路径与 core-a 一致）：

```json
"pki": {
  "role": "core",
  "cluster_id": "production",
  "caster_id": "core-b",
  "hostnames": ["139.199.14.2"],
  "ips": ["10.0.4.4"],
  "issuer": { "enabled": false },
  "enrollment": {
    "urls": ["https://101.33.212.76:7443", "https://139.199.14.2:7443", "https://134.175.139.223:7443"],
    "require_approval": true
  }
}
```

先把公开材料拷过去：

```bash
scp core-a:/var/lib/rcaster/pki/trust/trust-bundle.pem core-b:/var/lib/rcaster/pki/trust/
scp core-a:/etc/rcaster/pki/pin-root.txt        core-b:/etc/rcaster/pki/
```

注意：`/etc/rcaster/pki` 和 `/var/lib/rcaster/pki/trust` 要先 `install -d` 建好并给对属主，否则 `scp` 会以 root 身份落盘成 `root:root 0644`，之后 `sudo -u rcaster` 写不进去。

然后申请：

```bash
sudo -u rcaster /opt/rcaster/rcaster pki enroll --config /etc/rcaster/core-b.json
```

`enroll` 会给出 `request_id` 与短指纹。管理员在 `PKI → 入群申请` 里核对短指纹（必须人工比对，这是防中间人的唯一环节）并批准，Issuer 签发后节点侧继续 `enroll`（或等后台轮询）落到 `ACTIVE`：

```bash
sudo -u rcaster /opt/rcaster/rcaster pki status --config /etc/rcaster/core-b.json
```

`state=ACTIVE`、`not_after` 在 30 天以外即为通过。两台都通过后再启动 RCaster：

```bash
systemctl enable --now rcaster
```

## 6. edge-01 入群

edge 不生成 CA、不持有 Issuing CA 私钥，只装公开材料：

```bash
install -d -m 0750 -o rcaster -g rcaster /var/lib/rcaster/pki/trust
scp core-a:/var/lib/rcaster/pki/trust/trust-bundle.pem /var/lib/rcaster/pki/trust/
scp core-a:/etc/rcaster/pki/pin-root.txt /etc/rcaster/pki/
```

```json
{
  "bind": "0.0.0.0:2101",
  "admin_plain_bind": "0.0.0.0:5758",
  "health_bind": "0.0.0.0:9100",
  "account_db": "/var/lib/rcaster/accounts.redb",
  "audit_log": "/var/log/rcaster/audit.jsonl",
  "cluster": {
    "etcd_endpoints": ["http://10.0.0.9:2379", "http://10.0.4.4:2379", "http://10.0.24.4:2379"],
    "cluster_id": "production",
    "caster_id": "edge-01",
    "runtime_epoch": "edge-01-2026-11-28",
    "relay_endpoint": "10.0.24.4:12102",
    "coordinator_endpoints": ["http://10.0.0.9:5757", "http://10.0.4.4:5757", "http://10.0.24.4:5757"]
  },
  "pki": {
    "role": "edge",
    "cluster_id": "production",
    "caster_id": "edge-01",
    "hostnames": ["43.142.126.162"],
    "ips": [],
    "enrollment": {
      "urls": ["https://101.33.212.76:7443", "https://139.199.14.2:7443", "https://134.175.139.223:7443"],
      "require_approval": true
    }
  }
}
```

```bash
sudo -u rcaster /opt/rcaster/rcaster pki enroll --config /etc/rcaster/edge-01.json
```

edge 走审批制（没有 `bootstrap_token_file`）：拿到 `request_id` → 管理员核对短指纹批准 → Issuer 签发 → `ACTIVE`。

## 7. 建群验收清单

逐项确认，任一项不过都不算完成：

1. `etcdctl endpoint health` 三台全 `true`。
2. 四台 `rcaster pki status` 全为 `ACTIVE`，`not_after` 都在预期区间。
3. 四台节点证书的签发者都是同一个 Issuing CA(gen1)，Root 指纹与 `pin-root.txt` 一致。
4. 管理员页 `PKI → 节点` 恰好 4 条，无重复 `caster_id`。
5. 三台 core 的 `curl -s localhost:9100/health/ready` 都返回 `ready`，`/metrics` 里 `rcaster_cluster_dependency_healthy` 的四类依赖（lease / config / blacklist / sources）全为 `1`。单机模式下这四个值恒为 `1`，只有在 `cluster` 段存在时才代表真实依赖。
6. 从 edge 推一路 RTCM，另起客户端从另一台 core 订阅同一挂载点，数据贯通（证明 Relay 12102 通）。
7. 断开 core-a 的 etcd 30 秒再恢复：三台应在 1 个 TTL 周期内自愈，且没有同一挂载点双源推送。
8. 管理员用密码从 5758（HTTP）登录，可审批/吊销；确认任何接口都取不到私钥。
9. 停掉当前 leader 的 `rcaster-coordinator`：另一台应在 15 秒内接管（etcd 里的 owner token 换人），期间新客户端仍能准入，serve 侧不需要重启。

## 8. 常见坑

| 现象 | 原因 | 处置 |
|---|---|---|
| `pki enroll` 报 token 无效 | 用了 `pki init` 的激活码，且已超 30 分钟或已消费 | 本拓扑不需要激活码；等 etcd quorum 建好走审批制 |
| mTLS 自检失败、名称不匹配 | 配置的 `hostnames`/`ips` 与实际访问名不一致 | 改配置后重新签发该节点证书 |
| core-b/c 一直 `watches unavailable` | etcd 连的是公网 IP，或 2379 未在内网放通 | 统一走 `10.0.x.x` |
| edge 订阅成功但无数据 | `relay_endpoint` 用了公网地址，或 12102 未放通 | 内网地址 + 安全组放通 12102 |
| 管理员登录后立刻掉线 | HTTPS(5759) 与 HTTP(5758) 混用同一浏览器标签，Cookie 名不同 | 两种入口分开用 |
| 启动即 `thread 'main' has overflowed its stack` | 旧版本在 Windows 上主线程栈 1 MB，集群启动深层 async 调用溢出 | 升级二进制（主线程已改为 16 MB 栈） |
