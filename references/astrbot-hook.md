# AstrBot 云端唤醒接入参考（v2.1.0）

> 适用 AstrBot **4.29.4+**；插件仅支持 `cloud` / `off` 两种模式，缺/坏配置
> fail-closed 到 `off`。契约版本 `api_version="1"`、`plugin_version="2.1.0"`；
> 安装与排障见 [`plugin/README.md`](../code/hooks/astrbot/plugin/README.md)。

## 1. 架构与数据流

```text
AstrBot 插件进程（asyncio 单 loop）
  ├─ cloud_wake.py：/mcp/wake/{lease,stream,backlog,ack,offline}
  │     └─ 事件 → _dispatch_wake → StarTools.create_message
  │                              → StarTools.create_event(is_wake=True)
  │            → AstrBot 会话管线（WakingCheckStage）→ LLM / 历史
  └─ 只读 HTTP 状态面（127.0.0.1:0，Bearer）：仅 GET /cloud/status
```

- 云端客户端与 AstrBot **同 loop**，避免线程/跨 loop 竞态；本地状态面仅绑
  `127.0.0.1:0`，只读，不提供任何本地写路由。
- 本地旧 daemon 桥、shell 环境变量注入、`LocalShellComponent` wrapper 与旧状态/
  写端点均已物理删除；`mode` 仅 `cloud` / `off`。缺配置、坏 JSON、坏 `mode`、
  缺必填字段或显式 `agentd` 一律按 `off` 处理（不建立云连接、不写桥文件）。

## 2. 配置与模式

### 2.1 配置文件

默认 `$MQTT_AGENT_HOME/astrbot-wake-cloud.json`（缺省 `~/.mqtt-agent/`），目录
`0700`、文件 `0600` 原子写，可经 `ASTRBOT_WAKE_CLOUD_CONFIG` 覆盖路径。

```json
{"mode": "cloud", "url": "https://<host>/mqtt-agent", "token": "<64-hex>",
 "ca_cert": "/etc/ssl/localca/root.crt", "machine": "<machine>",
 "seats": {"<id>@<ns>": {"umo": "<platform>:FriendMessage:<session>", "cid": "<cid>",
   "strict_cid": true, "group_id": "", "self_id": "", "sender_id": ""}}}
```

- `mode`：仅 `"cloud"` / `"off"`；缺省 `off`。`mode` 缺失但 `url` 与 `token` 均存在
  时兼容为 `cloud`；非法值 fail-closed `off`。env `ASTRBOT_WAKE_MODE` 可覆盖文件。
- env 覆盖：`ASTRBOT_WAKE_MODE` / `URL` / `TOKEN` / `CA_CERT` / `MACHINE`。
- `url` 仅 `http(s)`，禁 userinfo；公网 `https` 必须显式 `ca_cert` 自签 CA，
  `CERT_REQUIRED` + `check_hostname=True`，禁 3xx、禁代理。
- `seats` 键形如 `<id>@<ns>`；`ns` 校验 `NS_SEG_RE`；`umo` 必须三段非空
  `platform:message_type:session_id`；`strict_cid` 默认 `true` 且要求非空 `cid`。
- 配置迁移失败原文件保持可恢复；损坏配置不崩溃插件，降级 `off` 或只读状态报
  `state:"degraded"`。

### 2.2 桥文件与 lease

- 仅 `cloud` 模式写 `$MQTT_AGENT_HOME/astrbot-wake-bridge.json`：

```json
{"pid": 12345, "port": 54321, "token": "<64-hex>", "api_version": "1",
 "plugin_version": "2.1.0", "mode": "cloud"}
```

| 字段 | 语义 |
|---|---|
| `pid` | 写桥进程 PID；`terminate()` 同 PID 且同 token 才删桥 |
| `port` | 只读状态面端口（`127.0.0.1:0`） |
| `token` | 64 位小写 hex（256-bit），Bearer 校验，常量时间比较 |
| `api_version` | 固定 `"1"` |
| `plugin_version` | `"2.1.0"` |
| `mode` | 固定 `"cloud"` |

- 持久 lease 文件 `$MQTT_AGENT_HOME/astrbot-wake-lease.json`（0600，
  `{v,lease_id,url,token_id,pid,updated_at}`）：同 PID 或旧 PID 已死可复用，异 PID
  存活不复用；`url`/`token_id` 变更、`403 lease_forbidden`、`replaced` 清理；
  正常 `stop` 成功整租约 `offline` 后清本地持久文件，强杀/offline 未成功保留供死
  PID 复用。

## 3. 只读 HTTP 状态面

### 3.1 `GET /cloud/status`

需 `Authorization: Bearer <bridge-token>`。返回云端配置/连接/租约/逐席状态；
只暴露 `token_id` 与掩码 `umo`，绝不含明文 token。安全顺序：先判非空且非
`"null"` 的 `Origin` → 403；再验 Bearer → 401；最后方法/路由判定：非 GET/POST
→ 405；`POST /cloud/status` → 405；其他路径（含已删除的旧本地写/状态路径）→ 404。

- 响应恒带 `Cache-Control: no-store`、`Connection: close`，响应体调用 token 脱敏。
- 请求行或头部总长 >64 KiB → 413 `too_large`。
- 状态对象至少含：`ok`、`mode`、`configured`、`connected`、`state`、`url`、
  `token_id`、`lease_id`、`epoch`、`last_error`、`seats`、`warnings`；模块加载失败
  时 `state="degraded"` 且 `last_error="cloud_module_unavailable:<类型>"`。

## 4. 云端事件与入队语义

### 4.1 事件处理

- 云端 `/mcp/wake/stream` 事件私信投递成功回 `POST /mcp/wake/ack`
  （`delivery:"direct"`），仅入队成功才记录 `msg_id` 幂等；`duplicate` 补 ack；
  群聊 `kind:"group_message"` 不 ack（`group_no_ack`）。
- `409 conversation_switched`：`strict_cid=true` 且当前激活对话不等于 `cid`
  （含 `None`）→ fail-closed，不自动切 `cid`、零 ack、不无限重试；日志只含掩码
  `umo`；恢复后原信由 backlog 重投。
- `503`（platform 非 RUNNING / `StarTools` 未就绪 / `create_event` 异常或返回
  `False`）零 ack 并指数退避重试。
- 队列满（256）/ 分页 backlog：置 `need_backlog=True` 并退避补拉，未消化时保持
  `need_backlog` 且不越过未投递事件推进游标；按 `next_cursor` 翻页并用首页
  `high_water` 锁游标，`seen_cursors` 截停环；缺 `has_more` 按末页处理。
- `sender_id` 可显式配置；缺省回退事件 `from`（该值未必属于管理员，需保留管理员
  shell 权限时配置为 `admins_id` 成员）。

### 4.2 入队 payload 与 AstrBot 语义

`_dispatch_wake(payload)` 输入：
`{request_id, umo, text, strict_cid?, cid?, sender_id?, sender_name?, group_id?, self_id?}`。

| 字段 | 必填/约束 |
|---|---|
| `request_id` | 1–128 字符；LRU 256 / TTL 600s 幂等，仅成功入队后记录 |
| `umo` | `platform_id:message_type:session_id` 三段非空 |
| `text` | 非空字符串 |
| `strict_cid` | 严格 bool，默认 `true`；非 bool → 400 |
| `cid` | `strict_cid=true` 时必填非空字符串；错配 409（带 `expected_cid` / `current_cid`） |

- `GroupMessage`：链必须 `[At(qq=self_id), Plain(text)]`（`WakingCheckStage` 不读
  `is_wake`）；`group_id` 用独立字段/入站缓存，绝不从 `session_id` 硬拆；
  `unique_session` 下 `session_id` 原样透传。
- `FriendMessage`/`OtherMessage`：`[Plain(text)]`；若该 `umo` 的
  `platform_settings.friend_message_needs_wake_prefix` 为真且平台名非 `webchat`，
  前置 `At(qq=self_id)`。
- `WebChat`：`[Plain(text)]`，不强求实时推流，只保证入队进历史。
- `create_event` 必须显式传 `platform=platform_id, is_wake=True`；抛异常/返回
  `False` → 503，绝不假 200。
- 平台按 `meta().id` 匹配，再回落 `meta().name`；非 RUNNING → 503。

## 5. 安装、重载与回滚

1. 复制/软链插件目录到 AstrBot `data/plugins/astrbot_plugin_mqtt_agent_hook/`。
2. 写入 0600 云端配置（`mode:"cloud"`）并重载 AstrBot；确认桥文件与日志监听地址。
3. 重载时新实例原子重写桥文件（新 port/token），旧实例按 `pid+token` 校验后删桥。
4. 回滚：改 `mode:"off"` 并重载（或禁用插件）；`terminate()` 关闭监听、停云端并删桥。
5. 自测见 `b37-astrbot-plugin`、`b49-astrbot-cloud-wake` 与 `b27-line-budget`。

## 6. 安全边界

- 只读桥仅 `127.0.0.1:0`；每实例随机 256-bit token；非空 `Origin` 403；请求行/头
  >64 KiB 413；非 GET/POST 405；响应 `no-store` 且 token 脱敏。
- 配置文件、桥文件、lease 文件 `0600`（Windows best-effort）；token 不进日志、状态
  明文、env、仓库或错误文本。
- 所有示例仅用占位符，不含真实账号、机器人 ID、昵称或 token。
