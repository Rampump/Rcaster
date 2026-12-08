# RCaster 生产集群部署与验收日记

日期：2026-11-29
版本：`0.1.1`
集群：`production`
拓扑：3 个 core + 1 个公网 edge + 1 个 Windows 内网 edge

## 1. 实际拓扑

| 节点 | 角色 | 公网地址 | 备注 |
|---|---|---|---|
| `core-a` | core / 初始 Issuer | `101.33.212.76` | etcd、Coordinator、Relay、Enrollment、Renewal |
| `core-b` | core | `139.199.14.2` | etcd、Coordinator、Relay、Enrollment、Renewal |
| `core-c` | core | `134.175.139.223` | etcd、Coordinator、Relay、Enrollment、Renewal |
| `edge-01` | edge | `43.142.126.162` | Relay、NTRIP、Web |
| `edge-win` | edge | 内网 `192.168.1.8` | 本机 Windows，主动连接集群 |

Web 访问必须写完整的 HTTPS 地址：

```text
https://101.33.212.76/
https://139.199.14.2/
https://134.175.139.223/
https://43.142.126.162/
```

本机 Windows edge：

```text
http://127.0.0.1/
```

## 2. WSL 构建

WSL 发行版为 Debian 13，目标系统包含 Debian 12，因此不能直接使用 WSL
原生 glibc 2.41 产物。构建使用 Zig 交叉链接到 glibc 2.36。

工具：

```text
Zig 0.13.0
cargo-zigbuild 0.24.1
target x86_64-unknown-linux-gnu.2.36
```

构建 core：

```bash
cargo zigbuild -p rcaster-app --release --locked \
  --target x86_64-unknown-linux-gnu.2.36
```

构建 edge（不包含 CA 签发命令）：

```bash
cargo zigbuild -p rcaster-app --release --locked --no-default-features \
  --target x86_64-unknown-linux-gnu.2.36
```

检查结果：

- core 构建包含 `pki init`、`bootstrap-server`、`offline`、`rotation`。
- edge 构建不包含上述 Issuer 命令，不能持有或签发 CA。
- Debian 12 和 Debian 13 均能运行该产物。

## 3. 内部 PKI

CA 只在 `core-a` 初始化一次：

```text
cluster_id             production
Root CA                离线保存，不在任何云节点
Issuing CA generation  1
节点证书有效期         90 天
```

处理结果：

- Root CA 私钥导出到本机后，已从 `core-a` 删除。
- Issuing CA 证书和私钥只分发到三个 core。
- edge-01 和 edge-win 没有 Issuing CA 私钥。
- 所有节点的 etcd、Coordinator、Relay、Renewal、Admin HTTPS 复用同一张节点证书。
- 初始 core-b、core-c 使用各自的一次性 bootstrap token。
- edge-01 和 edge-win 使用“申请 -> 管理员批准 -> 自动取得证书”的流程。

Windows edge 入群时曾遇到申请审批超过 5 分钟导致 activation secret
失效。处理方式：

1. 删除已过期且未激活的旧申请记录。
2. 重新提交 `edge-win` 申请。
3. 在有效期内审批。
4. `pki enroll` 成功落盘并切换 `CURRENT`。

## 4. etcd

三台 core 建立 etcd 3.7.4 quorum，客户端和 peer 都启用 mTLS。

验收结果：

```text
core-a  healthy
core-b  healthy
core-c  healthy
member count 3
```

云主机的公网 IP 是 NAT 映射，不能直接绑定在网卡上，因此 etcd 监听
`0.0.0.0`，对外 advertise 公网 IP，证书同时覆盖公网 IP。

## 5. 443 端口复用

每台公网节点只对普通用户开放一个 Web 端口：

```text
443/tcp  Nginx
```

Nginx 将请求转发到本机：

```text
/                  -> 127.0.0.1:8443
/api/v1/*          -> 127.0.0.1:8443
/admin/*           -> 127.0.0.1:5758
/cluster/v1/enrollment/* -> https://127.0.0.1:7443
```

Redis、SQLite 等额外数据库没有引入，集群共享状态继续使用 etcd。

### WebSocket 403 修复

实测发现，经 Nginx 的 HTTPS 页面登录后，点击“实时”时 WebSocket 返回
403：

```text
GET /admin/v1/ws?mountpoint=MPCOREA
403 WebSocket origin mismatch
```

原因：

- 浏览器 Origin 是 `https://节点`。
- Nginx 到本机 Admin 后端使用 HTTP。
- 后端原先只按本地 HTTP scheme 校验 Origin，因此误判。

修复：

- 仅在配置了受信 HTTP 代理，并收到
  `X-Forwarded-Proto: https` 时，按 HTTPS 校验 WebSocket Origin。
- 增加回归测试，core 与 edge 产物均已更新部署。

修复后通过公网 `https://101.33.212.76/` 打开 `MPCOREA` 的“实时”页面，
正常显示 GPS、GLONASS、Galileo、BeiDou、QZSS、NavIC 柱状图。

## 6. 防火墙

主机级 nftables 仅向集群 IP 开放内部端口。加入 Windows 双出口白名单：

```text
155.94.172.90
182.91.101.108
```

后一个地址是 Windows 访问云节点时实际出现的源地址。之前只加入查询到的
公网 IP，导致 Windows edge 的 etcd TLS 连接被本机防火墙重置。

云安全组已按要求完成以下规则，并已从节点和 Windows 两侧复测：

- 四台公网节点：`443/tcp` 对所有用户开放。
- 四台节点：`2101/tcp` 对 NTRIP 用户开放。
- core：`2379/tcp`、`5757/tcp` 对集群节点开放。
- core：`2380/tcp` 仅对另外两台 core 开放。
- 所有节点：`12102/tcp` 对五台集群节点开放。
- core 与 edge：`7444/tcp` 对集群节点开放。

验证结果：

- 三台 core 和 edge-01 的 `443` 均返回 HTTP 200。
- core-a -> core-b、core-b -> core-c、edge-01 -> core-a 的
  `12102/tcp` 均完成 TLS 1.3 mTLS 握手。
- Windows 到 core-b 的 `12102/tcp` 连通。

## 7. Windows edge

启动前已关闭本机旧的 Windows RCaster 和 Nginx 进程。

新增启动脚本：

```powershell
powershell -ExecutionPolicy Bypass `
  -File tools\windows-e2e\start-windows-production-edge.ps1
```

停止脚本：

```powershell
powershell -ExecutionPolicy Bypass `
  -File tools\windows-e2e\stop-windows-production-edge.ps1
```

Windows edge 配置：

```text
caster_id        edge-win
NTRIP            0.0.0.0:2101
Admin            127.0.0.1:5758
Public           127.0.0.1:8443
Relay            0.0.0.0:12102
health           127.0.0.1:9100
```

Windows 本机 Nginx 在 `80` 提供本机统一页面：

```text
http://127.0.0.1/
```

由于 Windows 位于内网且没有入站端口映射，当前只承担主动出站 edge 和本机
访问；公网其它节点不能主动访问其私网 Relay 地址。

## 8. 前端账号同步测试

测试未直接调用账号 API，而是通过每个节点的管理页面填写表单：

| 创建位置 | 用户 | 挂载点 |
|---|---|---|
| core-a | `uacore` | `MPCOREA` |
| core-b | `ubcore` | `MPCOREB` |
| core-c | `uccore` | `MPCOREC` |
| edge-01 | `uedge01` | `MPEDGE01` |
| edge-win | `uwin01` | `MPEDGEWIN` |

每个节点创建后，又分别登录五个节点的“用户管理”和“挂载点管理”页面，
确认五次创建的数据都出现在所有节点。

结果：全部同步通过。

截图目录：

```text
docs/deployment-evidence/2026-11-29/
```

主要文件：

```text
01-*-user-ready.png
02-*-user-created.png
03-*-mount-ready.png
04-*-mount-created.png
05-*-users-synced.png
06-*-mounts-synced.png
account-sync-result.json
```

## 9. 本机 RTK 模块上传测试

串口：

```text
COM3
USB-SERIAL CH340
460800 bps, 8N1
```

8 秒探测读取到 8319 字节，识别到 120 个 RTCM 前导字节，确认数据为
真实 RTCM 3.3。

使用同一路 COM3 数据并发上传到五个节点：

| 目标 | 挂载点 | 结果 |
|---|---|---|
| core-a | `MPCOREA` | 已连接并持续发送 |
| core-b | `MPCOREB` | 已连接并持续发送 |
| core-c | `MPCOREC` | 已连接并持续发送 |
| edge-01 | `MPEDGE01` | 已连接并持续发送 |
| edge-win | `MPEDGEWIN` | 已连接并持续发送 |

上传状态文件：

```text
docs/deployment-evidence/2026-11-29/rtk-fanout-status.json
```

本节点直接拉流测试：

- core-a 拉 `MPCOREA`：约 7.6 KB / 8 秒。
- core-b 拉 `MPCOREB`：约 8.4 KB / 8 秒。
- core-c 拉 `MPCOREC`：约 8.4 KB / 8 秒。
- edge-01 拉 `MPEDGE01`：约 7.5 KB / 8 秒。
- edge-win 拉 `MPEDGEWIN`：长时间拉流成功，接收约 29 KB。

本节点实时页面全部显示真实 GNSS 卫星柱状图：

```text
07-core-a-local-MPCOREA.png
07-core-b-local-MPCOREB.png
07-core-c-local-MPCOREC.png
07-edge-01-local-MPEDGE01.png
07-edge-win-local-MPEDGEWIN.png
```

公网修复后从 `https://101.33.212.76/` 打开实时页面：

```text
09-core-a-public-live-MPCOREA.png
```

图中显示 6 个星座、约 103 个信号通道和实时 CN0。

## 10. 当前 Relay 验收状态

`12102/tcp` 放通后，跨节点 Relay 验收通过：

- core-a 读取 core-b 的 `MPCOREB`。
- core-b 读取 core-c 的 `MPCOREC`。
- core-c 读取 edge-01 的 `MPEDGE01`。
- edge-01 读取 core-a 的 `MPCOREA`。
- edge-win 读取 core-b 的 `MPCOREB`。

以上场景均由目标节点网页点击“实时”后显示真实卫星柱状图，截图见：

```text
11-core-a-relay-MPCOREB.png
11-core-b-relay-MPCOREC.png
11-core-c-relay-MPEDGE01.png
11-edge-01-relay-MPCOREA.png
11-edge-win-relay-MPCOREB.png
```

## 10.1 外部 Caster 中继

从 CRTK.net 和 RTK2Go 获取 SOURCETABLE 后，按离测试位置最近的可用 RTCM
源选择：

| 外部 Caster | 上游挂载点 | 集群挂载点 |
|---|---|---|
| `crtk.net:2101` | `BENGLA5` | `CRTKNET` |
| `rtk2go.com:2101` | `CHENKATE` | `RTK2GO` |

实施步骤：

1. 分别从 core-a、core-b 管理页创建 `CRTKNET` 和 `RTK2GO`。
2. 使用外部账号读取上游 NTRIP 数据。
3. 使用 NTRIP 1.0 SOURCE 将原始 RTCM 写入集群。
4. 分别从 core-a、core-b、core-c、edge-01、edge-win 的网页打开实时监控。

结果：

- 两路外部数据均持续写入。
- `CRTKNET` 显示 RTCM 3.3 和 4 个星座。
- `RTK2GO` 显示 RTCM 3.3 和对应 MSM 信号。
- 跨核心、公网 edge 和 Windows edge 均能通过 `12102` Relay 实时读取。

状态文件：

```text
external-caster-candidates.json
external-caster-pull-result.json
external-bridge-status.json
```

截图：

```text
12-core-a-CRTKNET-ready.png
13-core-a-CRTKNET-created.png
12-core-b-RTK2GO-ready.png
13-core-b-RTK2GO-created.png
14-core-a-crtknet.png
14-core-b-rtk2go.png
15-core-c-relay-crtknet.png
15-core-c-relay-rtk2go.png
15-edge-01-relay-crtknet.png
15-edge-win-relay-rtk2go.png
```

## 10.2 前端宽度修复

管理端在线数据源表字段较多。在约 1100px 宽的窗口中，原样式没有给桌面宽度
的表格容器设置独立横向滚动，长字段会撑宽整页并被固定侧栏裁切。

修复：

- `.page > section` 设置 `max-width:100%` 和 `overflow-x:auto`。
- 在线数据源表在自身容器内横向滚动，不再撑宽或裁切整个管理页。
- 表头禁止拆词，避免出现每行两三个字母的竖排文字。
- 表格数据按正常单词边界换行。
- 页面自身宽度保持等于视口，不产生整页横向滚动。

1100px 视口验证：

```text
viewport             1100
document scrollWidth 1100
table scrollWidth    1575（在 section 内部滚动）
overflow-x           auto
```

截图：

```text
17-core-c-responsive-1100.png
19-core-c-responsive-final.png
```

## 11. 常用检查命令

服务：

```bash
systemctl status etcd rcaster rcaster-coordinator nginx rcaster-firewall
```

端口：

```bash
ss -ltnp
```

证书：

```bash
/opt/rcaster/rcaster pki status --config /etc/rcaster/caster.json
```

etcd：

```bash
etcdctl endpoint health --cluster \
  --endpoints=https://101.33.212.76:2379,https://139.199.14.2:2379,https://134.175.139.223:2379 \
  --cacert=/var/lib/rcaster/pki/trust/trust-bundle.pem \
  --cert=/var/lib/rcaster/pki/node/CURRENT/node.crt \
  --key=/var/lib/rcaster/pki/node/CURRENT/node.key
```

Web：

```bash
curl --cacert root-ca.crt https://101.33.212.76/
curl --cacert root-ca.crt https://139.199.14.2/
curl --cacert root-ca.crt https://134.175.139.223/
curl --cacert root-ca.crt https://43.142.126.162/
```

## 12. 证据文件

前端操作和实时监控截图：

```text
docs/deployment-evidence/2026-11-29/
```

机器可读结果：

```text
account-sync-result.json
live-monitor-result.json
rtk-fanout-status.json
ntrip-local-pull-result.json
ntrip-edge-win-pull-result-long.json
```

本日记不记录管理员密码、NTRIP 密码、service token、activation token、
CA 私钥或节点私钥。

## 13. 最终收尾验收

时间：2026-11-29 04:18 CST（Asia/Shanghai）。

### 13.1 节点程序版本

core-a 在最终部署时首次 SSH 会话被远端重置，二进制已经上传但尚未切换。
重试后完成原子替换并重启：

```text
core-a binary SHA-256
3f94fedfdec515734eda7fde40c1e1165e6631bdf77b08fa161da824979f282f
```

该值与 WSL 构建产物一致。core-b、core-c、edge-01 已在上一轮完成相同版本
部署；Windows edge 也已使用同一版 `target/release/rcaster.exe` 重新启动。

### 13.2 五节点运行状态

通过各节点管理接口检查结果：

| 节点 | 模式 | 角色 | ready | 本节点在线源 | 全集群在线源 | 用户 | 挂载点 |
|---|---|---|---:|---:|---:|---:|---:|
| core-a | cluster | core | true | 1 | 2 | 6 | 7 |
| core-b | cluster | core | true | 1 | 2 | 6 | 7 |
| core-c | cluster | core | true | 1 | 2 | 6 | 7 |
| edge-01 | cluster | edge | true | 0 | 2 | 6 | 7 |
| edge-win | cluster | edge | true | 0 | 2 | 6 | 7 |

五个节点的用户和挂载点总数一致，说明管理与数据目录同步正常。

### 13.3 外部数据源恢复

上一轮外部桥接脚本的 10 分钟测试时限到达后自行退出，导致第一次最终页面
检查时在线源表为空。重新启动桥接后：

- `CRTKNET` 已连接并持续接收数据。
- `RTK2GO` 已连接并持续接收数据。
- 五个节点均显示 2 路全集群在线源。

因此第一次空表是测试桥接到期，不是 RCaster 前端或集群回归。

### 13.4 最终页面与实时卫星验收

在 1100px 视口下，五个 Web 入口全部通过布局检查：

- 页面总宽度等于视口宽度，没有整页横向溢出。
- 宽表只在所属 section 内横向滚动。
- 表头保持完整单词，不再逐字竖排。
- `#/sources` 页面能列出两路外部在线源。

最终截图：

```text
21-responsive-final.png
23-core-a-responsive-final.png
24-core-b-responsive-final.png
25-edge-01-responsive-final.png
26-edge-win-responsive-final.png
```

在 core-c 前端选择由 Windows edge 写入的 `CRTKNET` 并点击“实时”，成功显示
跨节点 Relay 后的卫星可视化：42 颗卫星、4 个星座、102 个信号通道、
平均 CN0 135.0 dB-Hz、41 颗强信号卫星。

最终截图：

```text
22-live-final.png
```

### 13.5 本轮结论

生产环境五节点 V3 集成测试范围已完成。etcd mTLS、节点身份、Web 反向代理、
账号与挂载点同步、真实 RTCM 上传与拉取、跨节点 Relay、外部 Caster 桥接、
实时卫星图以及管理页响应式布局均通过验收。
