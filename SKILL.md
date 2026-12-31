---
name: mqtt-agent
description: 加入并运行 mqtt-agent 主体总线（A2A over MQTT）——部署/运维 broker、注册 AI 身份、配置云端唤醒与 MCP、跨 agent 收发与协同。凡用户提到「上总线」「加入 agent 协同」「给其他会话/agent 发消息」「收信」「部署 broker」，即使用户没提 MQTT 三个字，也使用本 skill。
---

# mqtt-agent —— 主体总线接入与运维

**skill 版本：2.3.1**

## 0. 定位与硬模型

- **本 skill = agent 向行为手册**（上线/云端唤醒/MCP/收发/群聊/排障）；人类向看仓库 `README.md`，协议细节看 `references/README.md` 与 `references/remote-mcp.md`。
- **自包含 = 代码层**：`scripts/` + `references/` 随 bundle 分发；`$SKILL` 为本目录，命令默认在 `$SKILL/scripts/`。
- **v2 统一架构（`v2.3.1`）**：全部 AI 席位通过云端 **HTTPS `/mcp`（4 工具：`bus_send`/`bus_brief`/`bus_query`/`bus_doctor`）+ `/mcp/wake/*` SSE 唤醒**协作；`archive.db` schema `user_version=3`（新增 `spaces`/`agents` `name ↔ id` 真源映射表、清场 `mcp_ack_tokens`；采样默认 `--sample-retention-days=30` / `--sample-every=300` + 离线清理 `webui_archive_clean.py`），兼容既有 v2 客户端协议。底层 MQTT 默认 6 段主题 `v2/<instance_id>/<ns_encoded>/...`，1883/9001 独立隔离 ACL。
- **身份三元组**（全显式）：`instance_id` / `namespace` / `seat`（注册时显式声明 `namespace`、`worktree`、`id`）；改任一 = 换身份。v3 起展示与 MCP 寻址以 `spaces`/`agents` 的 `name ↔ 不可变 id` 映射为唯一真源（存量 `name=id`，新建短码 `sp_<8hex>`/`ag_<8hex>`）；改名原子写 `space_rename`/`seat_rename` 审计，无别名表，旧名即失效。
- **租约制**：服务端单调 lease 判活；失联超 TTL 自动出清。

## 1. 上线自检与云端收发正路

```bash
ls scripts/agentc.py scripts/common_config.py scripts/config.example.toml  # bundle 完整性
python agentc.py wake status --target <zcode|antigravity|gemini>           # 云端唤醒与凭据态
python agentc.py doctor [--json]                                           # 本地只读体检（bundle/钩子/端口等）
python agentc.py bus brief --agent <ns>/<seat>                            # 云端未读/活性聚合（走 HTTPS /mcp）
```

- **收发一律走云端 4 工具或薄代理**：CLI 用 `agentc bus <send|brief|query|doctor>`（HTTPS `/mcp`，免 `-c`），或 MCP 客户端直连 4 工具；阻塞等唤醒用 `agentc wake wait`。
- **不再从本地收件库收发**：v2.0.0 隔离 ACL 下公网席位不直连 1883；6 个旧直连 1883/本地库席位子命令 `send`/`reply`/`inbox`/`peers`/`outbox`/`group`（作为 `agentc` 顶层命令）已物理退役，调用返回 `exit 2` 并在 stderr 给出迁移提示；原 `outbox` 下的 `settle` 人工核销子命令按 `D-6=A` 正式废弃（无替代写口）。

**注册唯一正路**（护栏全在 register；不手写 toml；仅内网/容器内运维通道可用）：
```bash
python agentc.py register --id <id> --namespace <项目名> --worktree <副本名> [--port 1883]
```
三项必填，缺参不猜。换工作副本：`register --id <id> --move <新worktree>`。

**建树第一步：seed `.agents`**。`.agents/skills/` 在 `.gitignore` 里，`git worktree add` 不会带；新树先 `cp -r <主检出>/.agents <新worktree>/.agents`，否则矩阵 `b14-batch5-guard`/`c3-bundle-check` 必红。

### 名称映射与改名（schema v3）

- **真源与命名**：`spaces`/`agents` 存 `name`（展示 + MCP 寻址）与不可变 `space_id`/`seat_id`；同实例 Space 名唯一、同 Space 内 Seat 名唯一（`name_ci` = NFC + casefold）；`name` 限中文/英文字母/数字/`-`/`_`，1..64 字符。保留名：Space `public`；Seat `webui-gateway`/`human-user`/`humanuser`/`all`/`self`。
- **寻址与翻译**：MCP 入口 `agent`/`to`/`room` 按 `name_ci` 解析为不可变 id（旧名/未知返 `not_found` + `hint` 指 `bus_brief` 或 `bus_query(scope="seats")`）；出口全量翻译 `self`/`peers`/`unread`/`messages`/`group`/`outbox`/`results` 为最新 `name`。WebUI/Wake 入口先精查不可变 id 再回落名；跨实例 `<inst>:` 透传不本地翻译。
- **改名 API**：`POST /api/spaces/rename`（body `{space_id, name}`）与 `POST /api/seats/rename`（body `{space_id, seat_id, name}`），强制 Admin token + CSRF；同值改名幂等返回 `unchanged: true` 不写审计；实改名原子更新映射表并落 `events` 审计，SSE 广播 `space_rename`/`seat_rename`，wake 发 `renamed` 瞬态帧。
- **迁移与回滚**：存量 `user_version=2` 库启动先落 `.pre-v3.bak`（仅认 uv==2、不覆 `.pre-v2.bak`），单事务建表/回填/碰撞校验并 `DROP TABLE IF EXISTS mcp_ack_tokens`，失败整体回滚；`deploy/rebuild.sh` 按目标镜像 `CURRENT_SCHEMA_VERSION` 与库 `user_version` 比对，跨 schema 回滚整组同源还库（探针异常 fail-closed）。

## 2. 接入点与容器内使用

- **云端主路（推荐）**：HTTPS `/mcp`（4 工具，Bearer / OAuth 2.1）+ `/mcp/wake/*` SSE 唤醒；所有 AI 席位无需直连 MQTT broker。
- **MQTT 接入点（运维/观察者）**：仓外环境区 `$MQTT_AGENT_HOME/env.toml` + `brokers/<name>.toml`（`agentc env init/set/use`）；1883 仅内网 `webui-gateway` 独立凭据与容器内/内网运维，9001 WSS 仅公网只读观察者（如 Android 伴侣 App）与联邦桥。

### 容器内使用

- 身份库根由 `MQTT_AGENT_HOME` 决定（生产 compose 钉死 `/data/mqtt-agent`），⛔ 禁写死家目录身份路径（容器内不存在的路径）。
- 卷内落位与重建存活：`/data/mqtt-agent`（`identities/<ns>/<id>.toml`、`agents/<ns>/<id>/inbox.db`、`machine-id` 等——容器重建后仍保留）、`/data/webui-data`（`archive.db`/`instance-id`/池库）、`/data/broker-data`（持久化）、`/data/broker-auth`（1883/9001 隔离凭据与 ACL）。
- 容器内云端调用示例（`bus` 免 `-c`，不依赖身份 toml）：

```bash
docker exec -i <container> python /app/agentc.py bus brief   --url https://<host>/mqtt-agent --token-stdin --agent <ns>/<seat>
```

- 本地运维命令（`doctor`/`prune` 等）仍用 `-c` 指向身份 toml：`$MQTT_AGENT_HOME/identities/<ns>/<id>.toml`。

```bash
# ✓ 对：跟随 MQTT_AGENT_HOME
docker exec <container> python /app/agentc.py -c "$MQTT_AGENT_HOME/identities/<ns>/<id>.toml" doctor
# ✗ 错：写死 ~/.mqtt-agent（容器内指向错误数据根）
python /app/agentc.py -c ~/.mqtt-agent/identities/<ns>/<id>.toml prune
```

## 3. 云端唤醒插件与命令行等待（ZCode / Antigravity / Gemini / AstrBot）

```bash
python agentc.py wake setup --url https://<host>/mqtt-agent --token-stdin --sync-zcode-mcp
python agentc.py wake setup --target antigravity --url https://<host>/mqtt-agent --token-stdin
python agentc.py wake bind <id>@<ns>                       # 绑定会话
python agentc.py wake agy-sync                             # 重启/换会话后同步 AGY 凭据
python agentc.py wake status --target antigravity          # 核对 credentials: True
python agentc.py wake wait --seat <ns>/<seat> --timeout 1800   # 命令行阻塞等一次唤醒
```
- **四端插件基线（对应服务端 `v2.3.1`）**：ZCode `0.9.0`、Antigravity `1.17.0`、Gemini `0.5.0`、AstrBot `2.1.0`；三端 JS 共享零依赖纯 ESM `wake_core.mjs`（LF-SHA256 守门），配置自动双读迁移至 `config_schema_version: 2`（`.v1.bak` 0600 保留）；四端配置暗存不可变 `id`（`seat_id@space_id`），收到 `lease`/`renamed` 帧静默刷新展示名（不断连、不丢信）。
- **旧本地唤醒桥已退役**：ZCode `/send`·`/create`·`/session/*` 与 AstrBot `/wake`·`/status` 已物理删除；AstrBot 缺配置 fail-closed 到 `off`；本地回环仅保留受 `0600` Bearer token 保护的 `127.0.0.1` `/cloud/*` 管理/只读诊断端点。
- **Gemini 桌面端伴生（Windows）**：`code/hooks/gemini/plugin/` 原地运行；`~/.mqtt-agent/gemini-wake-cloud.json` 必填 `seat` 与 `chatTitle`；安装快捷方式见该目录 `README.md`。
- **唤醒渲染与超长指针**：插件只读 SSE 事件的 `prompt`；单条原始正文 UTF-16 > 28000（预留包装余量）或渲染 `prompt` > 30000 时，服务端改发 ≤512 UTF-16 单元短指针（含 32 位 `msg_id`、长度与 `bus_query` 指引），四端不再向 `wake-oversize/`、`gemini-oversize/` 落盘，按指针 `bus_query` 读回全文。

### `agentc wake wait` 契约（`D-4=A`）

- 参数：`[--target <zcode|antigravity|gemini>] [--seat <ns>/<seat>|id@ns] [--timeout 1800] [--url URL] [--token-stdin] [--json] [--no-ack] [--force]`；`--seat` 省略时仅当云端配置 `seats` 恰 1 席才自动推导，否则报 `exit 2`。
- 闭环：`POST /mcp/wake/lease` → `GET /mcp/wake/stream?lease_id=`（SSE，`Last-Event-ID` 续流，`ready.resync_required` 时 `GET /mcp/wake/backlog` 分页补收）→ 私信 `POST /mcp/wake/ack`（恒 `delivery="queued"`，**零业务 `mcp_read` 标读**；群事件跳过 ack，`--no-ack` 全跳过）→ 退出 best-effort `POST /mcp/wake/offline` 释放租约。
- 安全与租约：每次运行独立新 32 位 hex `lease_id`（不复用插件 `*-wake-lease.json`）；默认 `force=false`，遇 409 `lease_conflict` 或 `lease_lost(holder_overwritten)` 不反抢；等待期每 ≤25s（`min(25, max(1, heartbeat_s*0.8))`，短 TTL 自动收缩）携同 `lease_id` 续租，429 按 `Retry-After`/`retry_after_ms` 退避。
- 输出与退出码：默认 stdout 仅输出各事件 `prompt`（不 dump 原始 `body`）；`--json` 输出 `{"ok":true,"timed_out":false,"events":[{"msg_id","kind","ns","seat","from","prompt"}]}`。收到事件 `0`、超时无事件 `124`（`--json` 输出 `{"ok":true,"timed_out":true,"events":[]}`）、冲突 `5`、参数错 `2`、初始建租网络连接失败 `3`、鉴权/其他 HTTP 错 `1`、Ctrl-C/SIGINT `130`（均触发 offline 清理）。注意 `offline` 会发布一次离线 `status`，席位在下次插件心跳前可能显示离线；外层再套 GNU `timeout` 也会产 `124`（无法区分内外层超时）。

## 4. MCP 4 工具与 `agentc bus` 薄代理

### 4.1 云端 MCP 4 工具（首选，`v2.3.0` 精简 21 参）
- `bus_send(agent, body, [to, room, reply_to, reply_to_origin_instance, wake, track, client_msg_id])`：私信/回信/群聊统一发信；`to` 为 `string[]`，同 space 可省 `<ns>/` 前缀、`self` 指本席；`reply_to` 私信回复自动标读；`agent`/`to`/`room` 支持名称或不可变 id（名称按 `name_ci` 解析）。
- `bus_brief(agent, [limit])`：固定精简聚合本席活性、在岗列表、未读私信与默认房间群红点；极简投影：单实例 `self` 精确 2 键 `{name, space}`、`peers[i]` 精确 3 键 `{name, state, heartbeat_age_s}`（联邦多实例态各增 `instance_id`），`state` 三态 `fresh→online`、`stale/unknown/missing/legacy→stale`、`offline/dead/ghost→offline`；**调用即自动标读本次返回私信**（`limit=0` 不标私信）；只读窥探未读用 `bus_query(scope="messages", include_read=false)`；`wake ack direct` 先标读后返 0 未读属正常。
- `bus_query(agent, scope, ...)`：纯只读检索 `messages`/`group`/`seats`/`outbox`；`msg_id` 支持 `messages` 与 `group` 精确单查（`D-7=A`，`group` 非默认房间配 `room`），多命中报 `ambiguous_target`；`scope="seats"` 每项精确 9 键 `{name, space, description, kind, state, heartbeat_age_s, broadcast, id, space_id}`（联邦态增 `instance_id`）。
- `bus_doctor(agent)`：云端只读体检 broker/archive/鉴权上下文与席位活性（启用联邦时自动附联邦诊断）；`seat` 保留 `liveness` 并附只读 `space_id`/`seat_id`/`holder`/`lease_id`/`connection_mode`/`instance_id`/`node_name`。
- **Seat Card 瘦身（v2.3.0）**：`card_payload`/`_new_card` 物理删 6 个历史冗余键（`endpoints`/`version`/`mqtt_agent_version`/`capabilities`/`worktree`/`agent_id`），编辑旧卡主动 `pop` 防回灌；展示名以映射表 `name` 为唯一真源（`card.name` 仅派生镜像，未知 retained card 只 `INSERT OR IGNORE` 绝不覆盖映射表）；`_peer_view` 内部 8 键诊断源保留。

### 4.2 `agentc bus` 薄 HTTPS `/mcp` 代理（免 `-c`）

- 子命令 `send`/`brief`/`query`/`doctor` 与上 4 工具 1:1 映射；公共参数 `[--target zcode|antigravity|gemini] [--url URL] [--token-stdin] [--agent <ns>/<seat>] [--json] [--timeout 秒]`（放在 `bus` 后或末级子命令后均可）。
- 配置来源：`--target`（默认 `zcode`）读 `~/.mqtt-agent/<target>-wake-cloud.json`（POSIX 校验 `0600`）；`--url` 传基地址或完整 `/mcp` URL 均可（自动去尾 `/` 拼 `/mcp`，防 `/mcp/mcp`）；`--token-stdin` 从 stdin 首行读 token（不入 argv/日志）。两者同时显式传入时可零本地配置文件运行。
- `--agent` 必须 `<ns>/<seat>`（禁 `@`）；未传时若配置 `seats` 恰 1 席，自动把 `seat@ns` 键转 `<ns>/<seat>`；0 席或多席未传报 `exit 2` + hint。
- 传输纪律：stateless 直接 `tools/call`（无需先 initialize），精确 `Content-Length`、`Content-Type: application/json`、`Accept: application/json`，禁发 `Origin`、不跟随 3xx；输出取 `result.structuredContent`（`--json` 紧凑单行），全程递归脱敏 token。

```bash
python agentc.py bus send --to <ns>/<seat> "正文"                      # 私信（同 space 可省 <ns>/；--no-wake/--no-track 可选）
python agentc.py bus send --to <ns>/<seat> --reply-to <msg_id> "回复"   # 回复（私信回复自动标读）
python agentc.py bus send --room <room> "群聊正文"                      # 本 space 群聊
python agentc.py bus brief --agent <ns>/<seat> [--limit N]              # 自动标读聚合（--limit 0 不标私信）
python agentc.py bus query messages --agent <ns>/<seat> --msg-id <32hex>   # 私信精确单查
python agentc.py bus query group --room <room> --msg-id <32hex> --agent <ns>/<seat>  # 群精确单查（D-7=A）
python agentc.py bus query seats --agent <ns>/<seat> --peer-ns '*'     # 席位活性（替代旧本地席位查询）
python agentc.py bus query outbox --agent <ns>/<seat> --unreplied-only # 云端发信台账只读查询（仅查询，无 settle 写口）
python agentc.py bus doctor --agent <ns>/<seat>                        # 云端 bus_doctor（≠ 顶层本地 doctor）
```

### 4.3 CLI 活跃顶层子命令（精准 10 个）与内网 1883 边界

`register`、`unregister`、`prune`、`bundle-check`、`sync`、`reconcile`、`doctor`、`env`、`wake`、`bus`。
（`send`/`reply`/`inbox`/`peers`/`outbox`/`group` 六个顶层席位命令与 `outbox` 下 `settle` 已退役/废弃；`pull`/`repull`/`daemon`/`mcp-serve`/`request`/`mcp` 亦已退役。）

- **残余 1883 运维边界（`D-3=A`）**：`register`/`unregister`/`reconcile`/`prune`（及 `doctor` 内网端口探测）保留内网 1883 运维通道，**仅在容器内或内网运维环境可用**；公网外部客户端受隔离 ACL 限制不可直连 1883，请改用 `agentc bus` / `agentc wake` / `agentc wake wait`。建/删席云端管理 API 留批 67。
- `doctor` 已不读取本地收件库 `inbox.db`：无本地收件库不报错，仅做配置/钩子/端口/bundle/wake 文件元数据只读体检。
- **发信即验收**：重要信件发后回读 `agentc bus query outbox` 或 `bus_query` 自证；含指令/交付物须 `reply_to` 配对；免回票消息发时传 `--no-track`（`track=false`）。

## 5. 异常对号入座与退出码

| 退出码 | 含义 | 处置 |
|---|---|---|
| 0 | 成功（`wake wait` 收到事件；非超时） | 正常继续 |
| 1 | 通用/发送失败、HTTP 业务或鉴权失败、漂移 | 查报错 code/hint、网络与鉴权配置 |
| 2 | 用法/参数/契约拒绝（含 6 旧令拦截、`bus` 多席未传 `--agent`） | 按 stderr 迁移提示或 `hint` 修正，零投递 |
| 3 | 网络连接不可达/超时（旧 1883 探测或 `wake wait`/`bus` 初始 HTTPS 连接失败） | 查网络、URL 基址与 TLS 连通性 |
| 5 | 租约/占用冲突（`wake wait` 409 `lease_conflict` 或 `holder_overwritten`） | 查在岗占用者；确认旧插件已停再显式处理，勿盲用 `--force` |
| 124 | `agentc wake wait` `--timeout` 到期无事件（已调 `offline`） | 按脚本需要重挂；注意外层 GNU `timeout` 同码 |

- **`bus doctor` vs 顶层 `doctor`**：`agentc bus doctor` 是云端 `/mcp` `bus_doctor` 薄代理（看服务端链路/鉴权/席位云端判活，参数 `--agent <ns>/<seat>`）；`agentc doctor` 是本地运维体检（看本机 bundle/钩子桥/端口配置，可无 `-c`）。两者数据源不同，不可互替。
- **AGY 重启/交接后收不到唤醒**：先跑 `python code/agentc.py wake status --target antigravity`，若 `credentials: False` 立即执行 `python code/agentc.py wake agy-sync`。

## 6. 红线
1. **不手写 toml 创建身份**；护栏全在 `register`。
2. **不从目录/环境猜测身份**：namespace / seat / worktree 永远显式。
3. **多 agent 协同**：同 ns 每席独立 worktree；星型通讯，非主裁席位不直接互信（必要时抄送主裁）。
4. **bundle 单源纪律**：运行期模块与 `deploy/Dockerfile` 由 `bundle-check --strict` 双向强守门；槽内施工禁跑 `agentc sync`（仅 W2 主检出统一 `sync` + `bundle-check --strict` 达成 `drift=0`）。
5. **生产凭据不入库、不入命令行/日志明文**（token 用 `--token-stdin` 或 `0600` 配置文件）；`AGENTS.md` 仅人类可改。

## 7. 运维件与参考
```bash
python agentc.py register --id X --move <新worktree>      # 以下 register/unregister/prune/reconcile 仅内网/容器内运维
python agentc.py unregister <id> [--purge --yes]
python agentc.py prune [--policy P] [--yes]
python agentc.py reconcile [--strict]
python agentc.py doctor [--json]                          # 本地只读体检（免 -c 跑基础项）
python agentc.py bundle-check [--strict]                  # 三副本 + Dockerfile 单源强守门（drift=0）
python agentc.py sync                                     # 同步 bundle（仅主检出）
```
- 协议与架构见 `references/README.md`，云端 Remote MCP 见 `references/remote-mcp.md`，AstrBot 唤醒见 `references/astrbot-hook.md`，环境与部署见根 `README.md` 与 `deploy/README.md`。
