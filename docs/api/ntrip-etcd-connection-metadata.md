# NTRIP 连接元数据键

RCaster 会把已通过认证的 NTRIP 用户和基准站上传连接写入 etcd。记录使用 Caster 运行时的租约，连接释放或租约失效时自动删除。

## 键结构

```text
/rcaster/<cluster_id>/online/users/<user_id>/sessions/<session_id>
/rcaster/<cluster_id>/online/ips/<ip>/client-sessions/<session_id>
/rcaster/<cluster_id>/online/ips/<ip>/source-sessions/<session_id>
/rcaster/<cluster_id>/online/mountpoints/<mountpoint>/sessions/<session_id>
```

| 键 | 内容 |
|---|---|
| `online/users/...` | 用户会话；普通 NTRIP 客户端和基准站 Source 都会写入 |
| `online/ips/.../client-sessions/...` | 按客户端 IP 查询 NTRIP 订阅会话 |
| `online/ips/.../source-sessions/...` | 按上传 IP 查询基准站 Source 会话 |
| `online/mountpoints/...` | 按挂载点查询关联的客户端或 Source 会话 |

## 会话字段

```json
{
  "schema_version": 1,
  "session_id": "s_...",
  "session_type": "source",
  "user_id": "ntrip1:C63",
  "mountpoint": "C63",
  "caster_id": "core-a",
  "runtime_epoch": "epoch_...",
  "client_ip": "203.0.113.9",
  "ntrip_version": "1",
  "software": "2RTK Ntrip Server 3.1.3",
  "started_at": "1760000000",
  "user_auth_version": 0,
  "user_mod_revision": 0,
  "mountpoint_mod_revision": 42
}
```

- `client_ip`：Source 和普通 NTRIP 客户端都会记录。
- `software`：NTRIP 请求的 `User-Agent`，最多保留 256 个字符；设备未发送时为空。
- `started_at`：连接建立时间，Unix 秒。
- NTRIP 1.0 Source 使用 `user_id=ntrip1:<mountpoint>`。管理页面显示所属用户时，从挂载点配置的 `owner_user_id` 查询；未指定所有者时显示 `admin`。
- 记录不包含 NTRIP 密码、上传密码、密码哈希或差分数据。

## 查询示例

```bash
etcdctl get --prefix "/rcaster/<cluster_id>/online/mountpoints/C63/"
etcdctl get --prefix "/rcaster/<cluster_id>/online/ips/203.0.113.9/"
etcdctl get --prefix "/rcaster/<cluster_id>/online/users/"
```

旧连接没有新增的 Source IP 或索引键；重新连接后会自动写入。
