# zcode-mqtt-wake —— ZCode 官方 Extension Host 云端唤醒插件（v0.9.0）

本插件在 ZCode 4.x 的官方 Extension Host（全 App 常驻进程）里运行：通过
`/mcp/wake/*` 云端租约与 SSE 长连接接收唤醒事件，按席位 `IdleGate` 调用官方
`ctx.sessions.sendToSession` 投递，并回 `ack`。本地只保留仅绑定 `127.0.0.1` 的
**管理/只读**回环 HTTP 端点（`/health`、`/cloud/*`，Bearer 鉴权），不再包含
任何跨进程本地写路由或旧 `agentd` 常驻链。不逆向、不碰私有命名管道、不读写
`grants.json`。

> 能力来源：ZCode Extension Host API `1.4.0`（`sessions.sendToSession` 自 `1.3.0`
> 起提供）。要求 ZCode 桌面 **4.1.2 及以上**。

---

## 一、安装

1. 把 `code/hooks/zcode/plugin/` 放到本机绝对路径（例如 `<repo>\code\hooks\zcode\plugin`）。
2. 在用户级 `~/.zcode/cli/config.json` 的 `plugins.dirs` 加入该绝对路径（必须是绝对路径；
   Windows JSON 中反斜杠转义，或用 `/`）。
3. 重启 ZCode，在 **Settings → Extensions** 确认插件出现。
4. 按提示授权 `sessions.write`（授权记录由 ZCode 写 `~/.zcode/v2/extensions/grants.json`，
   本插件不读不写）。
5. 激活后生成桥描述文件 `%USERPROFILE%\.mqtt-agent\zcode-wake-bridge.json`
   （POSIX `$HOME/.mqtt-agent/`），含 `port`/`token`/`pid`/`api_version`/`target`；
   含敏感 token，权限按 `0600` best-effort，**不要提交或外传**。

---

## 二、云端模式

- **配置**：默认 `%USERPROFILE%\.mqtt-agent\zcode-wake-cloud.json`（POSIX 同目录），
  `0600` 原子写，结构 `{version:1, url, token(64hex), machine, seats:{"id@ns":{sessionId,waitIdle,waitIdleTimeoutS,space_name?,seat_name?}}}`；
  `seats` 键恒为不可变 `seat_id@space_id`，`space_name`/`seat_name` 仅作可选展示缓存，
  由 `lease`/`renew`/`ready` 四元组与 cursorless `event: renamed` 静默刷新并原子回写（保留未知键）。
  可用 `agentc wake setup/bind/unbind/status/agy-sync --target zcode` 辅助管理。
- **行为**：启动后 `POST /mcp/wake/lease` 注册租约并心跳续租；按租约开
  `GET /mcp/wake/stream` SSE 长连，断线指数退避 + `Last-Event-ID` 续传；
  `ready.resync_required` 时按 `GET /mcp/wake/backlog` 补收并 `msg_id` 去重；
  每席独立 `IdleGate`（2s poll / 2s settle / direct 2s / queued 30s / 300s 超时 /
  unknown 降级），投递成功回 `POST /mcp/wake/ack`。401 进入 `auth_error` 降级不刷屏；
  `lease_lost` 单席隔离；`deactivate()` 立即 abort SSE + 清 timer 并尽力异步发 `offline`。
- **无感自动切绑**：`hooks/hooks.json` 的 `PostToolUse` 匹配 v2 4 工具中的 3 个常规
  `bus_*` 工具（`bus_brief`/`bus_send`/`bus_query`，显式排除 `bus_doctor`），调用
  `hooks/post-tool.mjs` 以零 stdout、恒 exit 0、≤150ms fail-open 向本地桥提交
  `POST /cloud/bind {auto:true, sessionId, agent, tool}`。`/cloud/bind auto:true`
  硬门 `force:true` → 400；同席已绑定且非 stale/conflict 幂等 200；变更 202 入队并
  逐席串行异步执行，旧会话运行中/未知不抢占；同席活跃租约内仅写盘 0 云请求。
- **启动期验活**：有界探测 seats；仅 trusted-scope `forbidden` 经短重试标记
  `leaseState:"stale"` + `staleReason:"session_not_found"`，不申请租约不删盘；
  `connect()`/`renewLease()` 过滤 `conflict`/`stale` 席位。
- **冲突自愈**：同机 `0600` 持久化 `zcode-wake-lease.json`（`{v, lease_id, url,
  token_id, pid, updated_at}`）；旧 PID 存活不复用；403、`replaced` 或 unbind 到 0 席
  清理；独立 60s 非 `force` 冲突探针复用当前 lease，401 立即停探。
- **后台会话自动拉活**：首次 `sendToSession` 为 `rejected/none` 且原因为
  `proto.sessionNotFound`/`proto.sessionNotResident` 等可恢复态时，按 FIFO 串行调用
  `ctx.sessions.openSession` 并复用原 `requestId` 重投一次；按席+会话冷却退避；
  `MQTT_AGENT_ZCODE_AUTO_REVIVE=0` 可动态关闭；`/cloud/status` 的 `diag.revive`
  暴露计数。

---

## 三、本地回环管理端点（全部要求 Bearer）

请求头 `Authorization: Bearer <bridge.token>`。任何带非空且非 `"null"` 的
`Origin` 返回 `403`；请求体上限 2MB（`413`）；不返回任何 CORS 头。

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/health` | 存活/版本探针 `{"ok":true,"pid":...,"api_version":"1"}` |
| GET | `/cloud/status` | 云端配置/连接/租约/逐席 gate 状态（只给 `token_id`，绝不明文 token；stale 附 `staleReason`） |
| POST | `/cloud/config` | `{url, token?, machine?}` 校验并原子落盘 + 热重连；非回环 `http://` 附 `warnings:["insecure_http_url"]` |
| POST | `/cloud/bind` | 手动 `{seat, sessionId, force?, waitIdle?, waitIdleTimeoutS?}`；自动 `{auto:true, seat?/agent?, sessionId, tool?}` |
| POST | `/cloud/unbind` | `{seat}` 移除映射并通知云端 `offline` |

旧本地跨进程写路由已随 v2.0.0 物理删除，未匹配路径统一 `404 not_found`（无 409
占位分支）。错误统一 `{"ok":false,"code":"<code>","message":"..."}`，HTTP 状态按
校验/冲突/内部错误映射；响应与日志双 Token（bridge/cloud）全脱敏。

---

## 四、单插件内附 Remote MCP 代理

- `.zcode-plugin/plugin.json` 的 `"mcpServers": "./.mcp.json"` 指向同目录 `.mcp.json`；
  server 键为 `bus`，命令 `node ${CLAUDE_PLUGIN_ROOT}/bin/mcp-proxy.mjs`。
- ZCode 自动加插件命名空间，模型可见工具为
  `mcp__plugin_zcode-mqtt-wake_bus__bus_brief` 等 **4 个 v2 工具**
  （`bus_brief`/`bus_send`/`bus_query`/`bus_doctor`）。
- 代理每请求热读 `zcode-wake-cloud.json`（可用 `--cloud-config` 覆盖），复用
  `url` + 64-hex token 向 `<url>/mcp` 透传 JSON-RPC（JSON 与 SSE 均支持），token
  轮换后下次调用生效。
- 失败态：缺/坏配置 `cloud_not_configured`；不可达 `cloud_unreachable`；非 200
  `cloud_http_<status>`；stdout 仅输出 MCP JSON-RPC 行，所有出站串联脱敏 token。
- 建议升级后重启 ZCode，并调用一次 `bus_brief` 确认工具可用与自动切绑生效，再移除
  旧的独立 `mqtt-agent` MCP 配置。

---

## 五、安全边界

- 桥只监听 `127.0.0.1` 随机端口；token 每次激活随机 256-bit，进程退出/停用失效；
  桥文件仅写本机用户目录，`0600` best-effort（Windows 依赖用户 ACL）。
- 扩展进程与其它已启用扩展共享同一进程；token 只防本机其它进程误用，不构成跨扩展边界。
- 绝不把 token、`~/.zcode/cli/config.json`、环境变量整包打印或落盘。
- 不手改 `grants.json`，不要把插件放进 `BUNDLE_MANIFEST` / Docker 镜像。

---

## 六、排障

| 现象 | 原因与处置 |
|---|---|
| `cloud_not_configured` | `zcode-wake-cloud.json` 不存在或字段非法；用 `agentc wake setup --target zcode` 生成或修正后重启 |
| `unauthorized` / `auth_error` | 云端 token 失效或缺失；更新 64hex 机器 token 并重建配置 |
| `lease_conflict` / `lease_forbidden` | 同席位被他机/旧进程占用；检查持久 lease 与旧进程，等待 60s 探针或显式 unbind 后重绑 |
| `staleReason:"session_not_found"` | 绑定的 ZCode 会话已删除/移出可信域；重新调用工具触发 auto-bind 或手动 `/cloud/bind` |
| `not-granted` | 尚未授权 `sessions.write`；去 Settings → Extensions 授权 |
| `404 not_found` | 访问了已退役本地路由；仅使用 `/health` 与 `/cloud/*` 管理端点 |

回退：在 ZCode Settings 禁用本插件，或删除 `zcode-wake-cloud.json` 后重启；MQTT
队列中的信不会丢，恢复后由租约/backlog 补投。

---

## 七、开发与自测

```bash
node --test code/hooks/zcode/plugin/test/*.test.mjs
node --test tests/conformance/v2/wake_v2_verify.mjs
```

覆盖：127.0.0.1 监听、256-bit token、401/403(Origin)/413/400、`/health` 与
`/cloud/*` 管理端点、旧本地路由 404 物理删除、云端配置 0600/脱敏/`IdleGate` 合并/
多席隔离/断线续传/backlog/resync/租约冲突自愈/自动切绑/SSE UTF-8 字节上限，以及
单插件 MCP 代理（initialize/ping/JSON+SSE 透传/热读 token 轮换/缺配置/递归脱敏）。
