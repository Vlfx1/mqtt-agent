# astrbot_plugin_mqtt_agent_hook —— AstrBot 云端唤醒插件（v2.1.0）

> 版本 **2.1.0**｜插件名 `astrbot_plugin_mqtt_agent_hook`｜仅依赖 Python stdlib 与
> AstrBot 运行时 API（零新增第三方包）。

本插件在 AstrBot 进程内运行纯 stdlib asyncio 云端唤醒客户端，直连
`/mcp/wake/{lease,stream,backlog,ack,offline}`，通过官方
`StarTools.create_message` / `create_event(is_wake=True)` 把云端事件非阻塞入队到
指定会话。本地只保留仅绑定 `127.0.0.1:0` 的**只读**状态端点 `GET /cloud/status`
（Bearer + 非空 Origin 403 + `no-store`，响应与日志双 Token 脱敏）；旧本地写路由、
旧 daemon wrapper 与相关环境变量注入均已物理删除。

完整协议、状态码与实现约束见
[`references/astrbot-hook.md`](../../../../references/astrbot-hook.md)。

---

## 一、安装

1. 把本目录复制或软链到 AstrBot 插件目录
   `data/plugins/astrbot_plugin_mqtt_agent_hook/`（相对 AstrBot 数据根）。
2. 写入 `$MQTT_AGENT_HOME/astrbot-wake-cloud.json`（缺省 `~/.mqtt-agent/`，
   目录 `0700`、文件 `0600` 原子写），或用 `agentc wake setup` 生成；字段见第三节。
3. 重载 AstrBot（WebUI 插件管理「重载」或重启进程）。
4. 仅当 `mode: "cloud"` 时生成只读状态桥文件
   `$MQTT_AGENT_HOME/astrbot-wake-bridge.json`，并在日志打印监听地址；`mode: "off"`
   时无监听、无桥文件、无云连接。

## 二、运行前提

| 项 | 要求 |
|---|---|
| AstrBot | **4.29.4+**（`StarTools` 基线） |
| 模式 | 仅 `cloud` 或 `off`；缺配置/坏 JSON/坏 `mode`/已退役 `agentd` 均 fail-closed 到 `off` |
| 凭据 | 64-hex 静态机器 Token；只落 `0600` 配置/桥文件，不进日志/状态明文 |

- 插件不注入 shell 环境变量，也不修改 `LocalShellComponent`；AstrBot 会话 shell 与
  插件唤醒链路解耦。
- 插件不依赖、不修改任何私人插件（`inject` / `bgwake`）。

---

## 三、云端配置

默认 `$MQTT_AGENT_HOME/astrbot-wake-cloud.json`（缺省 `~/.mqtt-agent/`），目录
`0700`、文件 `0600` 原子写；env 可覆盖 `ASTRBOT_WAKE_MODE/URL/TOKEN/CA_CERT/MACHINE`
与 `ASTRBOT_WAKE_CLOUD_CONFIG`。`mode` 仅允许 `cloud` / `off`；缺 `mode` 但
`url`+`token` 齐备时按 `cloud` 兼容；其他缺省/非法一律 `off`。

```json
{"mode": "cloud", "url": "https://<host>/mqtt-agent", "token": "<64-hex>",
 "ca_cert": "/etc/ssl/localca/root.crt", "machine": "<machine>",
 "seats": {"<seat_id>@<space_id>": {"umo": "<platform>:FriendMessage:<session>", "cid": "<cid>",
   "strict_cid": true, "group_id": "", "self_id": "", "sender_id": "",
   "space_name": "<可选展示名>", "seat_name": "<可选展示名>"}}}
```

- `seats` 键恒为不可变 `seat_id@space_id`；可选 `space_name`/`seat_name` 仅作展示缓存
  （允许中文/大写，含空白/控制字符等脏值在加载时静默丢弃，不阻断启动、不改写路由键）。
  收到 `lease`/`renew`/`ready` 四元组（`{id, ns, seat_name, space_name, state}`）或
  cursorless `event: renamed` 帧时，仅凭不可变键静默刷新内存与磁盘缓存名（原子写、0600、
  保留未知顶层与条目字段），不断流、不重置状态、不推进 SSE `last_event_id`；带
  `event_id`/`kind` 的畸形 `renamed` 帧直接忽略。`GET /cloud/status` 的每个席位条目附带
  `space_name`/`seat_name` 便于展示，键仍为不可变 `seat_id@space_id`。

- `url` 仅支持 `http(s)`；同机测试可 `http://127.0.0.1:<port>/mqtt-agent`；
  公网 `https://` 必须显式 `ca_cert` 自签 CA，保持 `CERT_REQUIRED` +
  `check_hostname=True`，禁 3xx、禁代理、拒 URL userinfo。
- 切换顺序：先确认没有旧进程活跃租约，再写配置并重载 AstrBot；回滚将 `mode` 改回
  `off` 并重载即可（`off` 时不连云端、不写桥）。
- 持久 lease 文件 `$MQTT_AGENT_HOME/astrbot-wake-lease.json`（0600，`{v,lease_id,
  url,token_id,pid,updated_at}`）：同 PID/旧 PID 已死可复用，异 PID 存活不复用；
  `replaced`/`403 lease_forbidden`/`url` 或 `token_id` 变更会清理。
- `strict_cid=true` 时 `409 conversation_switched` fail-closed：不自动切 `cid`、零
  ack、暂停退避，日志用掩码 `umo`；更新配置 `cid` 后重载，或显式 `strict_cid=false`。
- `503`（platform 离线 / StarTools 未就绪 / 入队异常）零 ack 并指数退避；仅入队成功
  记 `msg_id` 幂等后再发 `/mcp/wake/ack`（`delivery="direct"`，duplicate 补 ack）。

---

## 四、只读状态桥文件与 HTTP 面

- 桥文件默认 `$MQTT_AGENT_HOME/astrbot-wake-bridge.json`，字段：
  `pid`、`port`、`token`（64 位小写 hex）、`api_version`（`"1"`）、
  `plugin_version`（`"2.1.0"`）、`mode`（`"cloud"`）。
- 桥只监听 `127.0.0.1:0` 随机端口；目录 `0700`、文件 `0600`（Windows best-effort）；
  新实例重载原子重写桥文件，旧实例 `terminate()` 仅在磁盘 `pid+token` 均匹配本实例时删桥。
- **唯一路由**：`GET /cloud/status`（Bearer 鉴权，`no-store`）。其他方法/路径：
  非 GET/POST → `405 method_not_allowed`；`POST /cloud/status` → `405`；未匹配路径
  （含旧本地写路径与旧状态路径）→ `404 not_found`，无 409 占位分支。
- 安全顺序：非空且非 `"null"` 的 `Origin` → `403`；Bearer 缺失/错 → `401`；请求行/
  请求头 >64 KiB → `413`；响应体 token 脱敏且绝不回显明文 token。

---

## 五、排障

| 现象 | 原因与处置 |
|---|---|
| 无监听、无桥文件、日志 `mode=off` | 配置缺失/坏 JSON/坏 mode/`mode:"off"`；按第三节修正后重载 |
| `401` | 桥文件过期或 Bearer 不匹配；重载插件重写桥，核对桥文件 |
| `403` | 非空 Origin；检查代理/浏览器/中间件，应直连 `127.0.0.1` |
| `/cloud/status` 报 `state:"degraded"` | `cloud_wake.py` 加载失败或云端未连上；看 `last_error` 与 AstrBot 日志 |
| `409 conversation_switched` | 当前 `umo` 激活对话与配置 `cid` 不一致；更新 `cid` 后重载，勿轻易关 `strict_cid` |
| `503 unavailable` / `missing_group_meta` | 平台非 RUNNING / `StarTools` 异常 / 群聊缺独立 `group_id`/`self_id`；预热入站缓存或补齐配置 |

---

## 六、自测

```bash
python tests/selftest_matrix.py \
    --case-exact b37-astrbot-plugin,b49-astrbot-cloud-wake,b27-line-budget \
    --jobs 1 --port 19720
```

`b37-astrbot-plugin` 在临时目录生成最小 `astrbot` stub 运行时，加载真实插件并覆盖
2.1.0 只读状态面、旧路由 404、配置 fail-closed、Friend/Group/WebChat 入队、群聊
`At(self_id)`、`strict_cid`、幂等与同 PID 删桥；`b49-astrbot-cloud-wake` 覆盖云端
租约/SSE/TLS/backlog/ack/offline/墓碑自愈与真红变异。

---

## 七、安全边界

- 只读桥仅绑 `127.0.0.1:0`；每实例随机 256-bit token，常量时间比较；非空 `Origin`
  → 403；请求行/头 >64 KiB → 413；非 GET/POST → 405；响应 `no-store` 且脱敏。
- 配置/桥/lease 文件 `0600`，token 绝不出现在日志、状态明文、仓库或错误响应。
- 所有示例仅用占位符（`<id>`、`<ns>`、`<host>`、`<cid>`），不含真实账号或 token。
