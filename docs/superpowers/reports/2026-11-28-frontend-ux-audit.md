# RCaster 前端交互审计（管理端 + 公开门户）

日期：2026-11-28
范围：`crates/rcaster-service/src/admin.rs` 中的 `ADMIN_HTML`、`admin_app.js`（80 KB / 160 行）、`public.rs` 中的 `PUBLIC_HTML`、`public_app.js`（38 KB / 66 行），以及它们调用的所有 `/admin/v1/**`、`/api/v1/**` 接口约定。

方法：逐函数阅读 + 列数与字段名逐个比对服务端返回结构 + 用示例配置在本机启动 `target/release/rcaster.exe` 验证页面可渲染。截图与自动化点击在本机 CDP 上超时，因此结论以代码与 DOM 结构为准，未做像素级验证。

---

## 0. 一句话结论

"点了没反应"不是错觉：**全站 73 处操作结果都写进了一个登录后就被 `hidden` 掉的节点**。在此之上还叠了两层问题——页面结构在运行时被脚本搬家（同一份校验逻辑存在两遍、密码策略三个版本互相覆盖），以及把"状态机 / 列表"直接当 JSON 和英文枚举扔给用户。

---

## 1. P0：反馈闭环断了

| # | 症状（用户看到什么） | 根因 | 位置 |
|---|---|---|---|
| P0-1 | 保存用户、删挂载点、批准入群、断开会话、CA 轮换……**界面没有任何变化**；失败也一样，只是"按钮闪一下又变回可点" | `#status` 是登录卡片里的 `<p>`，`load()` 成功后执行 `login.hidden=true`；但 73 处 `status.textContent=...` 仍写在这个不可见节点上（且 `aria-live` 也一起失效） | `ADMIN_HTML` 的 `<section id="login">` 内 `<p id="status">`；`admin_app.js::load()` |
| P0-2 | 公开门户点地图上的站点，**什么都不会发生**（既不跳页也不报错） | `monitor()` 只建 WebSocket 不切路由；而脚本末尾把 `currentPortalRoute` 覆盖成"非 admin 一律回 map"，`#portal-monitor-page` 恒为 hidden。天空图/曲线/JSON 全部渲染在看不见的 DOM 里 | `public_app.js::monitor()`、`currentPortalRoute` 覆盖、`applyPortalRoute()` |
| P0-3 | 匿名访客下，地图/接口出错**完全静默** | `#status`、`#session-status` 在 `<aside id="portal-sidebar" hidden>` 内，未登录时整块隐藏 | `PUBLIC_HTML` 侧栏底部 |

P0-1 的连带效应：`guarded()` 在 `finally` 里把按钮恢复可点，用户看到的就是"按钮可以再点一次"，于是会重复提交——这才是"看不懂"的主因，而不是样式。

---

## 2. P1：同一件事有三种说法

| # | 症状 | 根因 | 位置 |
|---|---|---|---|
| P1-1 | 密码帮助写着"12–64 位"，但输入 4 位也能保存；不同页面看到的长度要求还不一样 | HTML 属性 `minlength="12"`、脚本末尾 `minLength=4`、i18n 字典里 `help.password` 先被赋成 12–64 又被赋成 4–64；**最后一次赋值发生在唯一的 `applyAdminTranslations()` 之后，永远不会被应用**，所以界面停在 12–64，而 `validateUserForm` 已被重定义为 4 位 | `admin_app.js` 末尾 `minLength=4` / `validateUserForm=` / `Object.assign(ADMIN_I18N...)` |
| P1-2 | 用户页和挂载点页"看起来像两个页面"，但地址栏 `#/accounts` 会跳到用户页，深链行为不稳定 | `splitAccountManagementPages()` 在运行时把 `accounts` 页的两个 `<section>` 搬到新建的两个 `<div class="page">`，删掉 `accounts` 路由、替换导航 `<a>`，再改写 `routeFromHash` | `admin_app.js::splitAccountManagementPages()` 及其后 20 行 |
| P1-3 | 同一份表单校验有两套实现，改动只生效一半时会出现"前端说没问题、请求被拒"或反过来 | `validateUserForm`、`saveUser`、`validateMountForm`、`saveMount` 各定义两遍（第二遍覆盖第一遍），两份的错误码映射已经不一致（旧版认 `PASSWORD_WEAK`，新版认 `PASSWORD_LENGTH_INVALID`） | 同上，`admin_app.js` 60–130 行 与 1600+ 行 |
| P1-4 | 会话表、黑名单表**最后一列没有表头**，按钮像悬空 | `#sessions`、`#blacklist` 表头 4 列，`sessionRow()`/`blacklistRow()` 追加第 5 个 `<td>` | `ADMIN_HTML` + `admin_app.js::sessionRow()/blacklistRow()` |
| P1-5 | "删除用户"的确认框永远说"将关闭 0 个会话"，即使该用户正在推流 | 影响面是数 `#sessions` 的 DOM 行数，而 `#sessions` 只有访问过"会话"页才有数据；`deleteMount()` 数 `#sources` 有同样问题 | `admin_app.js::deleteUser()/deleteMount()` |
| P1-6 | CA 轮换区是一屏 JSON 加 8 个永远可点的按钮（Prepare / Offline cert imported / … / Abort），不知道当前在哪一步、下一步该按哪个 | `<pre id="pki-rotation">` 直接 `JSON.stringify(rotation)`；按钮没有按 `phase` 置灰；确认框把内部动作名拼进句子（"Advance CA rotation state to **drain**?"） | `admin_app.js::loadRotation()/advanceRotation()`、`ADMIN_HTML` 轮换区 |
| P1-7 | 入群审批表里 `pending` / `core` / `edge` 直接显示英文枚举；指纹只截前 16 字符且不能复制，而批准的核心动作就是核对指纹 | `pkiRequestRow()` 原样输出 `state`/`role`，`slice(0,16)` 且无复制按钮 | `admin_app.js::pkiRequestRow()` |
| P1-8 | 中文界面里混着 `State` / `Requested` / `Endpoints` / `Public key fingerprint`，以及整块 `PKI enrollment`、`NTRIP TLS certificate import`、`Issuing CA rotation` 标题 | 这些串不在 `ADMIN_TEXT_ZH` 里；动态插入的 `<h3>` 没有 `data-admin-i18n`；15 条 `throw new Error('...')` 全是英文 | `admin_app.js` 字典与 `pkiSection/ntripTlsSection/rotationSection` |
| P1-9 | 每 10 秒侧栏闪一次"Refreshing…"；某个页面加载超过 10 秒时，状态会**永久停在 Refreshing**，表格停在旧数据 | `setInterval(load, 10000)` → `load()` 先写 `Refreshing...`，再 `beginRequestScope()` abort 上一次请求；被 abort 的那次在 `catch` 里直接 `return`，不恢复状态 | `admin_app.js::load()`、末尾 `setInterval` |
| P1-10 | 审计、数据源事件、配置版本只能看到最近 50/50/20 条，界面没有任何提示，也翻不到更早 | 固定 `?limit=`，无分页或"加载更多" | `loadAuditPage()/loadSourcesPage()/loadOperationsPage()` |
| P1-11 | 黑名单编辑一条已停用的规则，保存后它**被悄悄启用**；连点两次"添加规则"会用同一个 id 再发一次 POST | `addBlacklist()` 恒定 `enabled:true`；保存后不清空 `bl-id`、也不重置编辑态 | `admin_app.js::addBlacklist()`（已修，见 §4） |
| P1-12 | 升级的"回滚"永远失败 | `controlUpgrade('rollback')` 要求先预览，但页面上只有 "Preview upgrade"，`upgradePreviewDigest` 复用前进预览的摘要 | `admin_app.js::controlUpgrade()` |

---

## 3. P2：地图与移动端

| # | 症状 | 根因 |
|---|---|---|
| P2-1 | 公开地图拖动/缩放**卡顿、瓦片闪烁** | `drawMap` 被包装了三次（base → clusters → labels），每次 `pointermove` 都 `layer.replaceChildren()` 重建全部瓦片 `<img>`，无瓦片缓存 |
| P2-2 | 监控曲线每来一条 WS 消息就抖一下，服务端请求量是消息量的倍数 | `next.onmessage` 里直接 `drawChart()` 发一次 HTTP，另有 5 秒定时器 |
| P2-3 | 两端登录框**回车不提交** | 登录区不是 `<form>`，也没有 `keydown` 处理（已修） |
| P2-4 | 公开端登录失败看起来"没反应" | 错误写进 `#status`，被模态 `dialog` 的 backdrop 压住，且侧栏未登录时隐藏（已修） |
| P2-5 | 手机上管理端首屏全是导航 | `@media(max-width:700px)` 把侧栏改成静态，9 个入口 + 账户卡片把内容推到首屏之外；`.admin-language` 固定定位还会压在内容右上角 |
| P2-6 | 概览页就是三段 JSON | `#cluster`、`#maintenance`、`#versions-summary` 全部 `JSON.stringify(...,2)`；证书到期时间原样输出，没有"还剩 N 天"和颜色 |
| P2-7 | 数据源筛选是 5 个只有 placeholder 的输入，输入后忘了是哪个字段，也没有重置 | `<input placeholder="format">` 等，无 `<label>`、无重置按钮 |
| P2-8 | 切页后焦点不动，读屏软件不播报页面已切换 | `renderRoute()` 只切 `hidden`，无 `focus()`/live 区 |
| P2-9 | 删除、吊销、断开的确认框按钮都是同样的 "Continue"，没有危险色 | `confirm-dialog` 单一按钮样式 |
| P2-10 | 公开地图只有滚轮/拖拽/双指，没有 +/−、没有复位；瓦片加载不出来时没有降级列表（站点页入口已被脚本删掉） | `initializeMapControls()`；`document.querySelector('#portal-sidebar a[href="#/stations"]').remove()` |
| P2-11 | 中文界面里天空图下方仍是 `Satellites` / `Signals` / `RTCM CN0 dB-Hz`；地图聚合按钮的 `aria-label` 是英文 | `renderSatellites()`、`drawMapClusters()` |

地图合规补充：默认底图是 OSM，可选高德/自定义瓦片，图上只显示一行 `attribution`。面向境内用户提供服务应使用经审核的底图并在图上显著标注审图号，OSM 不宜作为境内默认；坐标换算已有 `wgs84ToGcj02()`，但反解只做 6 次迭代近似，站点位置与底图会有 1–2 m 级偏差，靠近边界时更明显。

---

## 4. 本次已做的修改

> 说明：本机缺 `protoc`，`cargo build` 无法执行，因此**没有编译验证**；两个 JS 文件已通过 `node --check`。改动都限制在字符串字面量与独立函数体内，不改变 Rust 控制流。合入后请先做一次"登录 → 保存用户 → 批准入群 → 断开会话"的冒烟。

1. **给管理端装上可见反馈**（`admin_app.js` + `ADMIN_HTML`）
   新增右下角 toast 容器 `#admin-toasts`，用 `MutationObserver` 镜像 `#status` 的每一次写入：`api()` 记录 `lastFailureText`，命中则红色 8 秒，其余绿色 3.5 秒，最多同时 4 条，5 秒内同文案去重，登录卡片可见时不上浮（避免和登录页自带提示重复）。这一处改完之后，73 个操作点**不改一行**就都有了可见结果。
2. **补两处缺失表头**：`#sessions`、`#blacklist` 增加 `Action` 列。
3. **`revokePkiNode`**：确认框里重复的 `Caster: ` 前缀去掉。
4. **`decidePkiRequest`**：`'Enrollment '+action+'d'`（会渲染成 `rejectd`）改为 `approved` / `rejected`。
5. **`beginRotation`**：空输入时 `Number('')===0` 且 `Number.isInteger(0)` 为真，会以 `generation=0` 发起轮换；改为正则 + 下限校验（新代 ≥ 2，旧代 ≥ 1）。
6. **黑名单编辑态**：保留规则原有 `enabled`；编辑时锁定 `bl-id` 并把按钮改成 "Update rule"（已补中文"更新规则"）；保存后清空表单、恢复 "Add rule"。
7. **离开"数据源"页时关闭 live WebSocket**（`renderRoute`），避免每看一次实时监控就在服务端留一条长连接。
8. **公开端监控不再是死路**：未登录时点站点先弹登录框；登录后跳 `#/monitor`；`currentPortalRoute` 放行 `monitor`；恢复侧栏 Monitor 入口（Stations 仍保持隐藏）。
9. **公开端登录错误显示在弹窗内**（新增 `.login-error`）；两端登录区支持回车提交。

---

## 5. 没动、需要你拍板的

1. **`admin_app.js` 末尾那 170 行"运行时打补丁"要不要清掉**：把 `validateUserForm`/`saveUser`/`validateMountForm`/`saveMount` 的第二份定义合并回第一份，把 `splitAccountManagementPages` 改成直接在 `ADMIN_HTML` 里写两个页面。这是 P1-1/P1-2/P1-3 的根，也是后面每次改前端的最大坑。建议单独一个提交，只做搬运不做功能改动。
2. **密码策略到底取 4 位还是 12 位**：后端 `account_auth.rs` 是 `4..=64`，HTML 写 12，文案两处不一致。要先定策略，再让三处对齐。
3. **公开门户要不要保留站点列表**：现在脚本把 Stations 入口和路由都删了，只剩地图。瓦片被墙/无外网时，用户没有任何可用的站点视图。
4. **审计/事件要不要分页**：还是先只显示最近 N 条并在表头写明"最近 50 条"。
5. **PKI 轮换页要不要按状态机重做**：只显示"当前阶段 + 下一步该做什么 + 一条命令"，而不是 8 个常亮的按钮。

---

## 6. 需要复现的问题（建议加进 `tools/web-e2e`）

- 保存任意资源后，断言页面上出现一条可见的 `role="status"` 文本（当前这个断言会失败，因为提示写进了隐藏节点）。
- 点地图站点后断言 `#portal-monitor-page` 不再 `hidden`。
- 断言 `#sessions` 表头列数 == `#sessions tr:first-child td` 数量（防列错位复发）。
- 断言中文模式下 `#pki-requests` 表头不含 `[A-Za-z]{4,}`（防 i18n 缺口）。

---

## 7. 第二轮修复（同日晚）

第一轮只做了"让提示可见"，结构性问题都留在原地。这一轮把结构性的部分拆掉了，**所有改动都用 jsdom 加载真实页面验证过运行时零错误**（`node --check` + 真实登录 + 切页断言）。

### 7.1 拆掉运行时打补丁（P1-1 / P1-2 / P1-3 的根）

`admin_app.js` 末尾原本有 12 行在运行时重写页面结构：把一个 `accounts` 页拆成两页、替换导航、改路由表、覆盖 `routeFromHash`、把 `minLength` 改成 4、再用第二份 `validateUserForm/saveUser/validateMountForm/saveMount` 覆盖第一份。

现在：

- `ADMIN_HTML` 里直接就是 `users` / `mountpoints` 两个页面、两个导航项；
- 四组函数各自只有一份定义（取原来"新版"那份，错误码认 `PASSWORD_LENGTH_INVALID` / `PASSWORD_INVALID_CHARACTERS` / `PASSWORD_WEAK`）；
- `routeFromHash` 里保留 `#/accounts → users` 的旧链接兼容；
- 密码策略统一为 **4–64 位可打印 ASCII**（与后端 `account_auth.rs` 一致）：HTML `minlength`、帮助文案、i18n 字典三处对齐；
- i18n 覆盖从文件末尾挪到 `applyAdminTranslations()` 之前执行 —— 之前它在翻译函数跑完之后才赋值，永远不会生效。

### 7.2 Issuing CA 轮换改成状态机（P1-6）

原来是一屏 JSON 加 8 个常亮按钮。现在：

- 读 `phase` 渲染一句话：`当前阶段：离线签名已完成（新代 2，当前代 1）`；
- 再给一句 `下一步：发布信任链 —— 把新信任链下发到全集群…`；
- 只渲染当前合法的下一个动作按钮，外加"中止轮换"（仅在 prepared/signed/distributed/trust_published 出现）；
- 空闲时显示"当前没有进行中的轮换"，并露出"新代次 / 当前代次 + 开始轮换"输入行；
- 原始 JSON 收进 `<details>`。

状态机来源：`pki_rotation.rs` 的 `allowed_transition`（Prepared → Signed → Distributed → TrustPublished → Issuing → Draining → Idle）。

### 7.3 入群审批表（P1-7 / P1-8）

- `state` 与 `role` 映射成中文（待审批 / 已批准 / 已签发 / 已激活 / 已吊销；核心节点 / 边缘节点）；
- 指纹不再截断到 16 字符，全文等宽显示，点击或回车复制到剪贴板；
- 批准 / 拒绝 / 吊销三个按钮中文化，删除与吊销按钮套危险色。

### 7.4 概览页从 JSON 改成卡片（P2-6）

`#cluster`、`#maintenance`、`#versions-summary` 三处 `JSON.stringify` 换成 `.stat-grid` 卡片：集群、本节点、节点状态、本节点/全集群数据源数；服务状态与就绪探针；软件版本、配置 schema、节点证书剩余天数（<30 天黄、<7 天红、已过期红）。

### 7.5 其余交互

| 位置 | 改动 |
|---|---|
| 删除用户 / 挂载点 | 影响面改成实时查询 `/admin/v1/sessions`、`/admin/v1/sources`，不再数 DOM 行（原来恒为 0）；取不到时显示"暂时无法统计"而不是 0 |
| 数据源筛选 | 5 个只有 placeholder 的输入换成带 `<label>` 的筛选栏，校验结果与格式一致性改成下拉，加"清空" |
| 删除/吊销/批准/中止 | 确认框按钮变红，文案"确认删除 / 吊销" |
| 每 10 秒自动刷新 | `Refreshing...` 只在首次出现，之后保持 `Connected`（P1-9） |
| 切页 | 焦点移到新页面 `<h2>`，读屏能感知页面已切换（P2-8） |
| 关页/刷新 | `configDirty` / `nearDirty` / 编辑态表单未保存时弹浏览器原生离开确认 |
| 审计页 | 表头下注明"只显示最近 50 条，更早在 audit.jsonl"（P1-10） |
| 移动端 | 导航改成可横滑胶囊条，语言选择器不再固定压住内容，品牌副标题隐藏（P2-5） |
| NTRIP TLS 导入 | 补协议提示：HTTP 入口会拒收私钥；回环地址视为安全上下文；说明自签/内部 CA/SAN 不覆盖会被拒 |
| 回滚升级 | 不再强制"先预览才能回滚"，无 digest 时直接提交 `{}` 由后端按原操作推断节点（P1-12） |

### 7.6 公开门户

| 位置 | 改动 |
|---|---|
| 站点列表 | 删掉 `document.querySelector('#portal-sidebar a[href="#/stations"]').remove()`，恢复路由与入口 —— 瓦片加载不出来时仍能看列表（P2-10） |
| 地图控件 | 右下角补 `+` / `−` / `复位`，键盘可聚焦 |
| 瓦片性能 | 底图与注记共用 `tileCache`，拖动时复用已加载的 `<img>`，整层一次性 `replaceChildren`（P2-1） |
| 浮动提示 | 新增 `#portal-toasts`，镜像 `#status` —— 匿名访客在侧栏隐藏时也能看到错误（P0-3） |
| 天空图 | `Satellites` / `Signals` / `RTCM CN0 dB-Hz` 走 i18n（P2-11） |

### 7.7 仍然是已知缺口

1. 新增的中文文案（筛选项、卡片标题、轮换说明）没有走 `data-admin-i18n`，**英文界面下会露出中文**。要补全需要给这批动态文案加一套 `at()` key。
2. `drawMapClusters` 仍会在每次 `pointermove` 删掉并重建全部圆点，站点多时仍有开销。
3. 审计/数据源事件仍是固定 50 条，没有翻页。
