# 云端 Remote MCP（Streamable HTTP `/mcp`）

**适用版本**：批 39 / `v1.4.0` 起（路线 A 机器自助准入）
**实现落点**：`code/webui_mcp.py`（传输/JSON-RPC）、`code/webui_mcp_auth.py`（机器 Token）、
`code/webui_mcp_enroll.py`（待准入队列）、`code/webui_mcp_tools.py`（4 工具）、
`code/webui_mcp_archive.py`（统一信箱数据层）、`code/webui_mcp_actor.py`（actor 门控/席位 CLI）、
`code/webui_gateway.py`（D-6b 会话续传）
**协议**：MCP Streamable HTTP，**仅 POST**（`2025-03-26` / `2025-06-18`；`2024-11-05`
仅作版本协商兼容，不提供旧版 `/sse` + `/messages` 传输）

---

## 1. 端点与传输

- 公网路径：`https://<your-domain>/mqtt-agent/mcp`（`WEBUI_BASE=/mqtt-agent` 时）；
  本机直连：`http://127.0.0.1:8619/mqtt-agent/mcp`（未配 `WEBUI_BASE` 时为 `/mcp`）。
- `POST /mcp`：JSON-RPC 2.0 单请求；响应默认 `application/json; charset=utf-8`；
  客户端 `Accept` 仅要求 `text/event-stream` 时回单帧 `event: message`。
- `GET /mcp`、`DELETE /mcp`：恒 `405 Method Not Allowed` + `Allow: POST`
  （不提供长连 SSE，避免每连接占一个工作线程）。
- `initialize` 支持集：`2024-11-05` / `2025-03-26` / `2025-06-18`；
  命中则原样回显，未命中回最新 `2025-06-18`。
- 通知（无 `id` 或 `method` 以 `notifications/` 开头）→ `202 Accepted` 空体。
- 响应恒带 `Cache-Control: no-store`；不发任何 CORS 头。

## 2. 机器级 Bearer Token（AuthN）

定位：**一机一 Token**（认证机器，不区分席位）；所有工具调用显式传 `agent`（Actor）。

- 凭据文件：`<data>/mcp-tokens.json`，`0600`、目录 `0700`、原子写；
  只存加盐 `sha256`，**绝不存明文**。
- 校验：每请求热读；只认 `Authorization: Bearer <64hex>`；
  不读 cookie、不读 `?token=`；缺失/损坏/空表一律 `401`（fail-closed）。
- 与 WebUI `admin-token` / `mqtt_admin` cookie **双域隔离**：
  - `admin-token` 或 cookie 调 `/mcp` → `401`；
  - 机器 Token 调 WebUI `/api/*` → `401`；
  - `--auth-mode off` 不影响 `/mcp`（无 Token 仍 `401`）。
- 审计：单行 stdout（`mcp machine=… token_id=… actor=… tool=… result=… remote=… http=…`），
  只落 machine + token_id（sha256 前 8），零明文。

### 运维 CLI（写完即退，不启服务）

```bash
# 签发（同名机器已存在会提示改用 rotate；明文只打印一次）
python webui_server.py --data /data/webui-data --mcp-token issue --machine laptop-01

# 列出（仅 machine / token_id / created_at，无哈希/明文）
python webui_server.py --data /data/webui-data --mcp-token list

# 轮换（旧 Token 下一请求即失效）
python webui_server.py --data /data/webui-data --mcp-token rotate --machine laptop-01

# 吊销（下一请求即 401，无需重启）
python webui_server.py --data /data/webui-data --mcp-token revoke --machine laptop-01
```

容器内执行示例（compose service 名以实际为准）：

```bash
docker exec -it <webui-container> python /app/webui_server.py \
  --data /data/webui-data --mcp-token issue --machine laptop-01
```

### 机器自助准入（路线 A）

1. 客户端本地生成 **64-hex 小写**密钥（服务端永不见明文）：
   `python -c "import secrets;print(secrets.token_hex(32))"`。
2. 首连同时带 `Authorization: Bearer <64-hex>` 与
   `X-MCP-Machine: <machine-name>`（`[A-Za-z0-9][A-Za-z0-9._-]{0,63}`）。
   未命中凭据表时 `/mcp` **恒回** `401 {"error":"unauthorized"}`（不泄露队列
   状态），并把该请求挂入**纯内存**待准入队列（cap 16 / TTL 15min /
   单 IP 限速，401 路径零写盘）。
3. 管理员在受 mTLS 保护的 WebUI `#/manage` →「Remote MCP · 机器准入」
   查看待准入项（machine / token_id / remote / first_seen / attempts），
   点「批准」（或「拒绝」）。
4. 客户端**无需改任何配置**：重连/刷新或下一次请求即 `200`。已准入机器
   不再强校验 `X-MCP-Machine`（`win-dev` 等旧客户端升级零感）。
5. 页面「吊销」后下一请求即 `401`；「轮换」一次性返回新明文 Token（旧 Token
   立即失效）；「＋签发新机器」同样一次性返回明文与 AGY/ZCode/AstrBot 即拷
   JSON（`Cache-Control: no-store`，关窗即清零）。同名机器再次申请会标
   「最近已吊销」。
6. 待准入队列为纯内存：容器重启/升级后清空，客户端重连一次即可重新入队；
   凭据表损坏时 `/mcp` 与自助入队双 fail-closed（管理面报
   `tokens-corrupt`，绝不覆盖原文件）。

## 3. 安全门（严格顺序）

1. 机器 Token：失败 `401` + `WWW-Authenticate: Bearer` + `no-store`；
2. `Origin`：非空且不在 `MCP_ALLOWED_ORIGINS`（逗号分隔精确白名单）→ `403`；
   空 `Origin` 放行；默认未配置白名单 ⇒ 拒绝一切非空 `Origin`（防 DNS Rebinding）；
3. 编码/体积：`Transfer-Encoding: chunked` → `400`；缺/非法 `Content-Length` → `411`；
   `Content-Length > 1048576` → `413`（读体前拒绝）；非 `application/json` → `415`；
4. 并发：进程级 `BoundedSemaphore(32)`，1s 拿不到 → `503`；
5. JSON-RPC：坏 JSON → `400/-32700`；数组批处理 → `400/-32600`；
   未知方法 → `-32601`；`params` 非法 → `-32602`。

> 反代侧建议同时设 `client_max_body_size 1m`；应用层 413 是最后防线。

## 4. 客户端配置样例

所有客户端都需要在 HTTP 头注入 `Authorization: Bearer <machine-token>`。
Token 不应写进 URL、日志或仓库；推荐用本机凭据文件/环境变量注入。

### ZCode CLI（`~/.zcode/cli/config.json`）

```json
{
  "mcp": {
    "servers": {
      "mqtt-agent": {
        "type": "http",
        "url": "https://<your-domain>/mqtt-agent/mcp",
        "headers": {
          "Authorization": "Bearer <64-hex>",
          "X-MCP-Machine": "win-new"
        }
      }
    }
  }
}
```

### Antigravity（`mcp_config.json`）

```json
{
  "mcpServers": {
    "bus": {
      "url": "https://<your-domain>/mqtt-agent/mcp",
      "headers": {
        "Authorization": "Bearer <64-hex>",
        "X-MCP-Machine": "win-new"
      }
    }
  }
}
```

### AstrBot（`mcp_server.json`，JSON 格式）

```json
{
  "mcpServers": {
    "mqtt-agent": {
      "active": true,
      "transport": "streamable_http",
      "url": "https://<your-domain>/mqtt-agent/mcp",
      "headers": {
        "Authorization": "Bearer <64-hex>",
        "X-MCP-Machine": "win-new"
      }
    }
  }
}
```

## 5. 工具与云端语义

v2 4 工具（`bus_brief` / `bus_send` / `bus_query` / `bus_doctor`）；**所有工具 `agent` 必填 `<ns>/<seat>`**（v2 严格规范：禁裸 `id`、禁 `@` 旧格式；跨实例按联邦契约另述）。CLI 薄代理 `agentc bus` 与本节 4 工具 1:1 对应（见 §5 末「CLI 薄代理映射」）。

| 工具 | 云端语义要点 |
|---|---|
| `bus_brief` | 固定精简投影（2 参 `agent`/`limit`）；调用即自动标读本次返回私信（`limit=0` 不标私信），汇报并推进默认房间群红点；首次读落 1h 冷启动水位 |
| `bus_send` | actor-aware publish（绝不伪造 `webui-gateway`）；私信 `to: ["<ns>/<seat>"]`（同 space 可省 `<ns>/`，`self` 指本席）+ 可选 `reply_to`（私信回复自动标读），本 space 群聊 `room`；恒返 `results`（非空 `warnings`/失败态保留） |
| `bus_query` | 纯只读 4 域检索 `messages`/`group`/`seats`/`outbox`；`since` 可回溯水位之前；`msg_id` 支持 `messages` 与 `group`（`D-7=A`）精确单查完整正文，多命中 `ambiguous_target`，无命中返空/未找到 |
| `bus_doctor` | 云端只读（1 参 `agent`）：`broker` / `archive` / `machine` / `seat`（启用联邦时自动附联邦诊断）；拒绝本地 `profile`/`url` 参数 |

### actor 解析与保留席位

- `agent` 使用本席 `<ns>/<seat>`（v2 严格寻址：含 `@` 或为裸 `<id>` 一律返回
  `invalid_args`，`hint` 给出 `<ns>/<seat>` 格式示例）。
- `webui-gateway` 一律 `forbidden`；`human-user` 默认 `forbidden`，
  仅在 `mcp_agents` 显式登记后才放行。
- 写操作要求 `(ns, seat_id)` 有已知证据（card/status / 历史发言 / `mcp_agents`）；
  只读探路对格式合法且已解析明确的席位放行。

### `bus_brief` 范围与自动标读（`v2.2.0`）

- 固定返回本席所属 ns 的 peers、`daemon`/`self` 状态、未读私信与默认房间 `default` 群红点；跨 space 活跃查看走 `bus_query(scope="seats", peer_ns="*")`。
- 调用 `bus_brief` 即自动标读本次实际返回（经 UTF-16 预算裁剪后存活）的私信，`limit=0` 不标私信；纯只读窥探未读用 `bus_query(scope="messages", include_read=false)`；云端标读经 SSE `event: read_sync` 瞬态帧（无 `id:`/`event_id`/`kind`）通知活跃流。

### CLI 薄代理映射与 `wake wait`（`v2.2.0`）

- `agentc bus <send|brief|query|doctor>` 走 stateless `POST <url>/mcp` JSON-RPC `tools/call`，
  1:1 调 `bus_send`/`bus_brief`/`bus_query`/`bus_doctor`：免 `-c`、不连 1883、零本地收件库；
  参数 `--target`（默认 `zcode`，读 `~/.mqtt-agent/<target>-wake-cloud.json`）/`--url`（自动
  去尾 `/` 拼 `/mcp`）/`--token-stdin`/`--agent <ns>/<seat>`（单席 `seats` 自动 `seat@ns`→
  `<ns>/<seat>`，多席/0 席未传返 `exit 2`）/`--json`/`--timeout`；强制 `Content-Length`，
  禁发 `Origin`、不跟随 3xx，取 `result.structuredContent` 并脱敏 token。
- 超长唤醒指针读回模板：私信 `bus_query(scope="messages", msg_id="<32hex>")`（或 CLI
  `agentc bus query messages --msg-id <32hex>`）；群聊 `bus_query(scope="group",
  room="<room>", msg_id="<32hex>")`（`D-7=A`；`room` 非 default 时显式给出，单查全 32hex
  避免前缀多命中歧义）。`settle` 写口按 `D-6=A` 正式废弃，`bus_query(scope="outbox")`
  仅作台账只读查询。
- `agentc wake wait` 复用下节 `/mcp/wake/*` 契约做命令行阻塞等待：默认 `force=false`
  （409→`exit 5`）、≤25s 续租（429 按 `Retry-After`/`retry_after_ms` 退避）、断流带
  `Last-Event-ID` 重连与 `ready.resync_required` backlog 分页、私信 ack 传
  `delivery="queued"`（不标业务已读，群消息跳过 ack）、退出必 best-effort `offline`；
  收信 `0`、超时 `124`、Ctrl-C `130`；默认 stdout 仅打 `prompt`，`--json` 打固定结构。

### 冷启动水位

- 首次云端读信按 **now − 1h**（默认 `--mcp-coldstart-window 3600`）落
  `mcp_seat_watermark`；更早历史用 `bus_query(since=...)` 回溯。
- 群聊同窗初始化 `mcp_group_cursor`，避免 100 天历史一次性炸屏。
- 水位只决定「未读」下界，**绝不标读**；标读由 `bus_brief` 自动标读、`bus_send(reply_to)` 私信回复与 `wake ack direct` 执行（经 SSE `read_sync` 同步）。

## 6. 反代与 mTLS（D-5=A）

- 生产 443 仍由 nginx 终止 TLS；`/mqtt-agent/mcp` location
  `ssl_verify_client off`（仅 Bearer），其余 location 保持 mTLS。
- 模板见 `deploy/reverse-proxy/nginx.conf.example` 的 `/mqtt-agent/mcp` 段：
  `proxy_pass http://127.0.0.1:8619`、`client_max_body_size 1m`、
  `proxy_buffering off`、`proxy_read_timeout 60s`。
- 若选择 D-5=B（mTLS + Bearer 双因子），删除该 location 的
  `ssl_verify_client off`，并给所有 MCP 客户端安装客户端证书。

## 7. 网关会话续传（D-6b）

- `webui_server.py` 的 MQTT `client_id` 改为按 `--data` 绝对路径哈希派生
  （`webui-gateway-<12hex>`），同目录重启恒定、不同目录天然不碰撞；
- `connect()` 使用 `clean_start=False` + `SessionExpiryInterval=7d`；
  容器/进程重启后 broker 会补发离线期间缓存的 QoS1 在途信。
- 双实例必须使用不同 `--data`（不同容器/宿主目录）；同目录双实例会共享
  同一会话键并互相踢线。

## 8. 失败态与回滚

- 未配置任何机器 Token：`/mcp` 一律 `401`；
- broker 断连：只读查询按 `archive.db` 降级，写操作返回结构化 `broker_unavailable`；
- Token 吊销/轮换：下一请求即生效，无需重启；
- 新增的 MCP 表/索引均为纯增量：回滚到 `v1.2.0` 镜像不影响既有表结构与 WebUI。

## 9. 参考

- `code/webui_mcp.py`：传输/JSON-RPC/闸序
- `code/webui_mcp_auth.py`：机器 Token 落盘/热读/CLI
- `code/webui_mcp_enroll.py`：待准入队列（纯内存 / TTL / 限速）
- `code/webui_mcp_archive.py`：统一信箱数据层（McpArchiveMixin）
- `code/webui_mcp_actor.py`：actor 门控与 `--mcp-seat` CLI
- `code/webui_wake.py`：云端唤醒流基座（`/mcp/wake/*`）
- `deploy/reverse-proxy/nginx.conf.example`：`/mqtt-agent/mcp` 反代模板

## 10. 云端唤醒流基座（`/mcp/wake/*`，v1.7.0）

- **定位**：将席位租约/心跳代发、收信去重/预渲染与 SSE 唤醒推流下沉云端，四端单插件（`code/hooks/zcode/plugin`、`code/hooks/antigravity/plugin`、`code/hooks/astrbot/plugin`、`code/hooks/gemini/plugin`）直连云端；本地旧守护/收信栈已随 v2.0.0 退役，无唤醒宿主仅使用只读 `/mcp` 查询。
- **端点与鉴权**：`POST /mcp/wake/lease`（注册/续期多席租约）、`POST /mcp/wake/offline`（释放/下线）、`GET /mcp/wake/stream?lease_id=`（定向 SSE，带 `Cache-Control: no-store`、`X-Accel-Buffering: no`、15s `: ping` 与 `Last-Event-ID`）、`GET /mcp/wake/backlog`（跨 epoch/重建补收真源，查 `archive.db`）、`POST /mcp/wake/ack`（投递回执，私信发 `kind:"ack"`、群聊绝不发 ack）。全端点沿用机器级 `Authorization: Bearer <64hex>`（绝不接受 cookie/query token）+ 空 Origin 放行/非空命中 `MCP_ALLOWED_ORIGINS` + 审计零明文。
- **反代 mTLS 豁免**：生产 Nginx 若仅精确豁免 `= /mqtt-agent/mcp`，须追加前缀豁免 `if ($uri ~ ^/mqtt-agent/mcp/wake/) { set $need_mtls 0; }`，由应用层机器 Bearer fail-closed 兜底。
- **双轨安全边界**：硬禁 `webui-gateway`/`human-user` 保留席与隐藏空间；仅发 `status`（`holder=cloud-<8hex>`，绝不发 `card`）；其他活跃租约持有者默认 `409 lease_conflict`（支持 `force=true` 显式接管，存续期检测到外部 `status` holder 覆写自动降级 `conflict` 推 `lease_lost` 停推）。
- **本机凭据安全**：ZCode/Antigravity/Gemini 云端配置（`~/.mqtt-agent/{zcode,antigravity,gemini}-wake-cloud.json`，0600 原子写，用 `agentc wake setup --token-stdin --sync-zcode-mcp` 管理）**严禁放入仓库或 OneDrive/iCloud 等云同步目录**；轮换机器 Token 后需同步更新 `/mcp` 与 `zcode-wake-cloud.json`。
