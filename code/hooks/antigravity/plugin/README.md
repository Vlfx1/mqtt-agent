# mqtt-agent Antigravity 单插件（v1.17.0）

批 47 T1（路线二）：把 Antigravity 的「App 级常驻 Stdio MCP」与「插件根 `hooks.json`」
双底座收敛为单一插件，旧 `agentd --hook antigravity` 常驻链已随 v2.0.0 物理退役：

- **正面**：Stdio MCP JSON-RPC 代理（`initialize` / `notifications/initialized` /
  `tools/list` / `tools/call` / `ping`）→ 透传云端 `<url>/mcp` 全部 4 工具
  （Streamable HTTP，Bearer 鉴权，兼容 JSON 与 SSE 响应体，零明文 Token 泄露）。
- **背面**：独立云端唤醒客户端（`antigravity-wake-cloud.json` + 独立 `lease_id`）：
  `POST /mcp/wake/lease` → `GET /mcp/wake/stream` SSE → 逐席 `IdleGate` →
  `agentapi send-message` 直推目标会话 → `POST /mcp/wake/ack`；断线 `Last-Event-ID`
  + `backlog` 补收去重。
- **无感自动切绑**：插件根 `hooks.json` 挂 `PostToolUse`（3 个 v2 常规 `bus_*` 工具白名单，
  排除 `bus_doctor`）/ `PreInvocation`（上报 `running` + 节流同步凭据）/ `Stop`
  （上报 `idle`）；hook 恒输出 `{}`、恒 exit 0、HTTP ≤150ms fail-open。
- **超长正文安全指针**：Windows UTF-16 30000 单元 `list2cmdline` 等价 argv 预算；若单条
  argv 经转义后仍超 `SAFE_LINE_UNITS=30000`，**绝不 spawn 超长命令行、不落盘**，改发极简
  安全指针提示（含 32 位 `msg_id` 与带接收席位 `agent="<ns>/<seat>"` 的
  `bus_query(agent="<ns>/<seat>", scope="messages"|"group", ...)` 精确指引，不含正文切片），
  由 agent 按 `msg_id` 回查完整正文。
- **零第三方依赖**：纯 Node stdlib（`node:http/https/crypto/fs/...`）。

---

## 一、安装

1. **前置**：本机有 `node`（PATH 可命中；建议 Node ≥ 18，本机实测 v24）。插件随仓库位于
   `code/hooks/antigravity/plugin/`，安装点默认 `~/.gemini/config/plugins/mqtt-agent/`
   （可整目录复制，或 Windows `mklink /J` 目录联接）。

2. **目录内容**：

   ```text
   plugin.json            # 清单（name/version 1.17.0；lib/config.mjs 动态读取单源）
   mcp_config.json        # stdio: node ${PLUGIN_ROOT}/bin/server.mjs
   hooks.json             # 插件根（Antigravity 原生插件要求，非 hooks/hooks.json）
   bin/server.mjs         # 入口：bridge + cloud wake + stdio MCP 代理
   hooks/hook-handler.mjs # post-tool / pre-invocation / stop
   lib/{config,seats,idle_gate,cloud_sse,mcp_proxy,agentapi,bridge}.mjs
   test/antigravity_plugin.test.mjs
   ```

   ⚠️ 若宿主不展开 `mcp_config.json` 的 `${PLUGIN_ROOT}`，把 `args` 改为绝对路径
   `<安装目录>/bin/server.mjs` 即可。

3. **配置云端凭据**（`~/.mqtt-agent/antigravity-wake-cloud.json`，0600 原子写；
   **绝不与 ZCode 的 `zcode-wake-cloud.json` 共用**，同席两 lease 会 409 互斥）：

   ```json
   {
     "version": 1,
     "url": "https://<host>/mqtt-agent",
     "token": "<64hex 机器 Token>",
     "machine": "<机器名>",
     "seats": {
       "zcode-coord@mqtt-agent": {
         "conversationId": "<Antigravity conversationId>",
         "waitIdle": true,
         "waitIdleTimeoutS": 300
       }
     }
   }
   ```

   批 47 起 `agentc wake setup --target antigravity` 会写入本文件（T2 提供）；
   也可手工写入（`seats` 初始可为 `{}`，由自动切绑按需增补）。`seats[seat]` 兼容
   `sessionId` 别名入参，落盘归一化为 `conversationId`。键恒为不可变 `seat_id@space_id`；
   可选 `space_name`/`seat_name` 仅作展示缓存，由 `lease`/`renew`/`ready` 四元组与
   cursorless `event: renamed` 静默刷新并原子回写（保留未知键）。

4. **重启 Antigravity**：插件根 `hooks.json` 与 `mcp_config.json` 在启动时加载。
   确认桥文件已出现：`~/.mqtt-agent/antigravity-wake-bridge.json`
   （`{port, token, pid, started_at, api_version, target:"antigravity"}`，含 token，勿外传）。

---

## 二、凭据自适应（D-1=A）

`agentapi` 需要 `ANTIGRAVITY_LS_ADDRESS` / `ANTIGRAVITY_CSRF_TOKEN`（以及
`ANTIGRAVITY_AGENTAPI_EXE` 或 PATH 可命中的 `agentapi`）。插件按两段自适应：

1. **env 继承**：`bin/server.mjs` 启动时若 `process.env` 同时含上述三项，
   `credentialsSource="env"`，全自动；
2. **内存注册**：若 Stdio 进程未继承 env，`PreInvocation` hook 在检测到自身 env 含
   `ANTIGRAVITY_LS_ADDRESS`/`ANTIGRAVITY_CSRF_TOKEN` 时（60s 节流）`POST /cloud/credentials`
   把凭据送进常驻进程**内存**；或由会话 shell 执行 `agentc wake agy-sync`（T2）走同端点。
   **CSRF 只驻内存，绝不落盘、不进日志/status**。

`credentialsReady` / `credentialsSource`（`env|hook|sync|none`）见 `/cloud/status`。

---

## 三、本地回环桥（127.0.0.1:0，Bearer + Origin 403 + 2MB 413 + 全脱敏）

请求头 `Authorization: Bearer <bridge.token>`；任何非空且非 `"null"` 的 `Origin`
返回 403；请求体 >2MB 返回 413。

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/health` | `{ok,pid,api_version,target,version}` |
| GET | `/cloud/status` | 配置/连接/lease/逐席 `leaseState`（`active\|conflict\|pending\|stale`）+ `gateState`/`pendingCount` + `credentialsReady`/`credentialsSource`/`warnings` |
| POST | `/cloud/config` | `{url, token?, machine?}`；非回环 `http://` 响应附 `warnings:["insecure_http_url"]` |
| POST | `/cloud/bind` | 手动：`{seat, conversationId\|sessionId, waitIdle?, waitIdleTimeoutS?, force?}`；自动：`{auto:true, agent\|seat, conversationId\|sessionId, tool?}` |
| POST | `/cloud/unbind` | `{seat}`（通知云端 offline + 写盘移除） |
| POST | `/cloud/credentials` | `{lsAddress, csrfToken, agentapiExe?, source?:"hook"\|"sync"}`（仅内存） |
| POST | `/cloud/activity` | `{conversationId, state:"running"\|"idle"}`（内存忙闲表，180s 自动衰减 idle） |

### 自动切绑（`auto:true`）硬规则

- `force:true` **硬拒**：`400 {"ok":false,"error":"auto_force_forbidden"}`；
- 席位解析：优先 `seat` / 含 `@` 的 `agent`；裸 `id` 仅在本地 `seats` 唯一同 `id` 键时
  采用，否则 `200 {"ok":true,"skipped":true,"reason":"ambiguous_or_unknown_agent"}`；
- 同会话幂等：该席已绑定同一 `conversationId` 且非 `stale`/`conflict` ⇒
  `200 {"ok":true,"unchanged":true}`（**0 云请求**）；
- 变更入队：`202 {"ok":true,"queued":true,"seat":"..."}`，后台逐席串行：
  1. **D-2 防误抢**：旧会话内存忙闲表为 `running`（180s 内）⇒ 跳过；否则若凭据就绪调
     `agentapi get-conversation-metadata` 验活（`not_found` 放行，`ok` 且非 running 放行，
     `unreachable` 回退忙闲表）；
  2. 保留既有 `waitIdle`/`waitIdleTimeoutS`，仅更新 `conversationId`，清 `stale`；
  3. 若该席已在当前有效租约（`leaseState==="active"`）⇒ 原子写盘 + 热更新 gate，
     **0 云请求**；
  4. 否则 `POST /mcp/wake/lease`（**全量非 stale 非 conflict 活跃席位 + 本席位**，
     `force` 恒 false）；成功才写盘；`409` 标 `conflict` 不脏写盘。

### 批 48 冲突自愈与持久 lease（v1.9.0 起，R-3/D-4=B）

- 独立 0600 `antigravity-wake-lease.json`（`{v:1, lease_id, url, token_id, pid, updated_at}`）：
  启动仅在 32hex + url/token_id 匹配且旧 `pid` 已退出时复用；`pid` 存活放弃复用；`403
  lease_forbidden`、url/token_id 变更、`replaced`（带 expected 防误删新进程）、`unbind` 到
  0 席清理；正常退出保留供快速重启续租；
- 独立 60s 低频非 `force` `conflict` 探针（`lib/conflict_probe.mjs`）：全席/部分席均带
  「活跃非 stale 席 + 目标 conflict 席」，复用当前 `lease_id` 防服务端剪席；401 立即停探转
  `auth_error`；`replaced` 清持久 `lease_id`、全席标 `conflict` 不算旧 id 互踢；`expired`/
  `shutdown *` 重置非 stale 为 `pending`；
- `stale` 路径贯通：`markStale`/`clearStale`、`useConfig` 变更会话清 stale、`bind`/重绑清
  stale、`applyLease` 加 `!staleReasons.has(key)` 守卫永不复活；`configEpoch` 闭合
  `runAutoBind`/`bindManual` 异步期间被变更/`unbind` 覆盖复活的竞态。

---

## 四、hook（`hooks.json`，插件根）

- `PostToolUse`：`matcher: "call_mcp_tool|.*bus_(brief|send|query)"`，
  `command: "node ./hooks/hook-handler.mjs post-tool"`（兼容 `call_mcp_tool` 的
  `args.ServerName/ToolName/Arguments.agent` 与直出工具名两种形态；`bus_doctor` 永不触发）；
- `PreInvocation`：上报 `running` + 节流（60s）同步 env 凭据；
- `Stop`：上报 `idle`；
- 所有 hook：`stdout` 恒 `{}`、exit 0、HTTP 超时 150ms、任何异常 fail-open。
- 宿主机 `command` 在 Windows 走 `cmd /c`，cwd=插件目录；`PLUGIN_ROOT` 只作为环境变量
  注入而不做命令字符串替换（官方 `hooks.md:135-140`），因此用相对路径。

---

## 五、安全与故障态

- 64hex 机器 Token、`ANTIGRAVITY_CSRF_TOKEN`、`ANTIGRAVITY_LS_ADDRESS` 绝不出现在
  stdout/日志/状态接口/仓库/落盘文件（`/cloud/status` 只显 `token_id`）；
- 自动切绑与云端租约**永不携带 `force:true`**（跨机 409 硬保护）；同机旧会话忙时
  不抢占；
- Windows 投递直接 `spawn(exe, ["agentapi", "send-message", "--title=mqtt-agent", convId, content],
  {shell:false, env})`，**绝不走 `agentapi.bat`**（cmd 展开 `%VAR%` 破坏字节保真）；
- 故障态：bridge 未起/网络抖动/409/agentapi 失败均 fail-open（工具调用不受阻；
  `last_error` 脱敏可观测；`IdleGate` 指数退避重试）。

---

## 六、自测

```bash
node --test code/hooks/antigravity/plugin/test/*.test.mjs
# 矩阵格（W2 登记前可直跑；端口段 18910）：
python tests/selftest_matrix.py --case b47-antigravity-plugin-wake --port 18910 --allow-dirty
```

测试相关环境变量（仅测试/高级）：`ANTIGRAVITY_WAKE_HOME`（覆盖 `~/.mqtt-agent` 状态目录）、
`ANTIGRAVITY_WAKE_BRIDGE_FILE`（hook 读桥文件覆盖）、`ANTIGRAVITY_WAKE_OPTIONS`（JSON
时序覆盖）、`ANTIGRAVITY_AGENTAPI_CWD`（stub agentapi 子进程 cwd）、`ANTIGRAVITY_WAKE_DEBUG=1`
（stderr 脱敏诊断）。服务端 CLI 另支持 `--cloud-config` / `--bridge-file` / `--data-dir` / `--options`。
