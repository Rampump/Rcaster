# RCaster V3 部署与真实硬件验收结果

- 日期：2026-11-28 CST
- 测试基线：Git HEAD `963feeb` 上的未提交 V3 工作区
- 结论：**核心集群、内部 PKI、公网端口映射入口和真实 RTK 五节点 Relay 已通过；生产公网 NTRIP TLS 证书验收仍待完成**
- Git：未提交、未推送

## 1. 测试拓扑

| 角色 | 数量 | 运行内容 |
|---|---:|---|
| core | 3 | RCaster、etcd；其中一个节点运行 Coordinator |
| 公网 edge | 1 | RCaster edge 构建 |
| 本机 edge | 1 | WSL 中的 RCaster edge 构建 |

实际地址、密码、token、activation secret 和私钥不进入本报告。

## 2. 核心 PKI 与集群结果

通过项：

- 三个 etcd 成员在最终信任链下健康并保持 quorum。
- 五台节点 live/ready 正常，五个节点证书均通过 `pki status`。
- Active Issuer 唯一，generation 为 2；停止当前 Issuer 后 standby 接管。
- 初始三 core 可在 etcd quorum 前通过 bootstrap token 获证。
- edge pending、管理员拒绝、审批、activation secret 和 activation 完成流程通过。
- 重复 `caster_id` 返回 `409 IDENTITY_CONFLICT`。
- Admin HTTP/HTTPS 都只使用用户名密码，不需要浏览器客户端证书。
- 五节点 CRL 收敛到 generation 2；被吊销证书的 Renewal 和 Relay 新连接被拒绝。
- 完成 Issuing CA generation 2 轮换、最终信任切换和旧 CA 清理。
- 自签或内部 CA 的 NTRIP TLS 证书导入被拒绝。

## 3. 公网入口验证

当前云安全组只放行 NTRIP 常用端口。默认控制面端口
`5758/5759/7443/7444/8443` 的请求会被远端重置；临时把对应服务映射到已放行
的 `2101` 后，以下路径均从真实公网客户端通过：

- Admin HTTPS 页面和密码登录。
- Public 页面和公网用户密码登录。
- edge 公网 Enrollment、管理员审批和激活。
- 公网 mTLS Renewal，强制续期后 serial/fingerprint 更新。
- 公网 mTLS Relay。

Cloudflare 普通 HTTP Tunnel 可代理本机 Admin 页面并登录，但 NTRIP1
`SOURCETABLE` 不符合其 HTTP 解析；NTRIP2 流也没有稳定通过。因此普通
Cloudflare HTTP 代理不能替代 NTRIP 数据入口，生产应直接开放 NTRIP 端口，
或使用 Spectrum/命名 TCP 隧道并单独验收。

## 4. 真实 COM3 五挂载点全交叉测试

使用本机 `USB-SERIAL CH340 (COM3)`，460800 baud，运行 Windows RTKLIB
`str2str` 读取真实 RTCM3。创建 1 个测试用户和 5 个未绑定节点的集群共享
挂载点 `FIELD001`–`FIELD005`，分别从三个 core、公网 edge 和本机 edge
上传。

```text
COM3 460800
  -> Windows RTKLIB str2str
  -> 5 个 NTRIP2 源入口
  -> etcd SourceRecord / 全节点共享 STR
  -> 节点间 mTLS Relay
  -> 其余四个节点的 RTKLIB 订阅者
```

结果：

| 检查项 | 结果 |
|---|---|
| 5 个源同时 ACTIVE | 通过 |
| 每个挂载点到其余 4 个节点 | 20/20 通过 |
| 每条连接收到的 RTCM3 帧 | 96–144 |
| RTCM3 类型 | `1005、1074、1084、1094、1114、1124、1134` |
| CRC 错帧 | 0 |
| 五个节点本地 STR | 均包含全部 5 个挂载点 |
| etcd SourceRecord | 5 条，caster、generation、relay endpoint 和格式正确 |
| etcd 三成员 | 全部健康 |

本机 edge 通过受限 SSH 反向入口注册 Relay 地址，并使用证书中已有的 DNS
SAN 完成 mTLS。该入口只用于隔离测试环境，不是产品默认网络配置。

### 4.2 CRTK STR 导入与五节点 NEAR 空间模型

本次从 CRTK.NET 实时拉取 STR 表：

- RTCM3 记录：1,289 条。
- 从欧洲区域选取 20 个站点写入本机集群账户。
- 通过真实 COM3 抓取的 RTCM3 epoch，把每个站点的 1005 坐标重写为 CRTK
  STR 坐标，并从本机 node 发布为有效源。
- 三个 core、公网 edge 和本机 edge 均启用 `NEAR` 虚拟挂载点。

验证结果：

| 检查项 | 结果 |
|---|---|
| 五节点均广告 `NEAR` | 通过 |
| 普通 NTRIP 用户密码认证 | 通过 |
| 20 个 CRTK 候选进入跨节点模型 | 通过 |
| 五个节点最近站查询 | 55/55 通过 |
| 返回的 RTCM3 1005 station ID | 全部与离线 Haversine 最近站一致 |

测试发现并修复：

1. `NEAR` 是虚拟挂载点，账户库中没有同名 Mountpoint；客户端鉴权曾把
   “挂载点不存在”当作 401。现在 NEAR 单独验证启用且允许 NTRIP 的用户，
   仍要求正确用户名和密码。
2. 明文传输授权包装层未转发虚拟挂载点认证，导致即使直接鉴权已修复，
   实际服务仍返回 401。现在包装层按同样规则转发认证。

### 4.3 集群级 NEAR 名称

默认名称为 `AUTO_NEAR`。名称保存在 etcd 共享 Caster Config，所有节点的
NTRIP STR、NEAR 路由和管理接口读取同一个值。

实测：

1. 从本机 edge 管理 API 将名称改为 `GLOBAL_TEST_NEAR`。
2. 三个 core、公网 edge 和本机 edge 均只广告一条 `STR;GLOBAL_TEST_NEAR;`。
3. 从 core-b 管理 API 将名称恢复为 `AUTO_NEAR`。
4. 五个节点均恢复为一条 `STR;AUTO_NEAR;`，旧 `NEAR` 和临时名称均为 0。
5. 新名称下 NEAR 上传被拒绝；新增独立回归测试覆盖该路径。

## 5. 本次发现并修复的缺陷

1. edge 构建错误显示 Issuer 命令，现按 Cargo feature 生成帮助。
2. standby core/edge 无法获取已签名 CRL，现从 etcd 启动加载并周期同步。
3. 跨节点 Relay 使用错误 SNI，现由目标地址生成 caller 侧名称。
4. 证书续期后 TLS 监视不可变版本路径，现使用稳定的 `CURRENT` 路径。
5. 重复 `caster_id` 可错误审批，现返回 `409 IDENTITY_CONFLICT`。
6. CA 重叠期 CRL 只包含新 CA，现发布每个有效 Issuing CA 的 CRL bundle。
7. 错误输出隐藏嵌套原因，现打印完整 cause chain。
8. CA 轮换后的节点链包含旧 Issuing CA，原 `pki status` 按位置验证失败；
   现按实际 issuer 匹配签名，并增加旧 CA 链与同 issuer 不同密钥回归测试。
9. Relay TLS 错误只显示 `relay endpoint unavailable`，现保留 tonic 底层
   transport 错误，成功定位到旧缓存 Relay 地址和证书名称问题。
10. NEAR 虚拟挂载点在启用客户端认证的集群中无法登录，现按用户账户独立鉴权，
    并让明文传输授权包装层正确转发。

## 6. 发布门禁

已执行：

```bash
cargo fmt --all -- --check
cargo check -p rcaster-app --no-default-features
node --check crates/rcaster-service/src/admin_app.js
node --check crates/rcaster-service/src/public_app.js
RCASTER_ETCD_ENDPOINT=http://127.0.0.1:2379 \
  cargo test --workspace -- --test-threads=1
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
```

全部通过。外部工具或真实公网 NTRIP TLS 证书依赖的已声明 ignored 测试不计入
通过项。

## 7. 发布判定

- G0：通过。
- G1：通过。
- G2：隔离环境五节点、内部 PKI、公网端口映射和全交叉 Relay 通过；生产端口规划仍需实施。
- G3：部分通过；真实 COM3/RTKLIB 和内部 mTLS 已完成，真实公网 CA NTRIP TLS 尚未完成。
- G4：未开始。

上线前仍需完成：生产端口放行或反向代理方案、真实公网 CA NTRIP TLS
接收机验证、正式 DNS/LB、回滚演练和值班交接。
