# mqtt-agent —— 协议与架构参考

按 [A2A over MQTT](https://mqtt-agent.dev/spec/a2a/) 规范写的**最小**多主体协作
实现：几个 AI 会话通过 MQTT 实时收发信，带确定性 presence、离线补投、断线自愈，
以及面向 AI 会话的**收信唤醒**（收件进程退出 → 唤醒宿主会话）。

核心取舍：**收件角色唯一**——同一身份同时只有一个收件进程（`agentd`/`pull`），
CLI 每次用即弃随机 client id ⇒ 顶号在结构上不可能 ⇒ 锁、看门狗、租约、拓扑
计算、注册中心整层消失。

## 1. 身份模型

### 1.1 身份三元组

| 字段 | 含义 | 约束 |
|---|---|---|
| `[broker].namespace` | **项目可见域**（房间）；同一 broker 不同 namespace 互不可见 | 必填，无默认 |
| `[agent].worktree` | **工作副本名**（跨机协同坐标） | 必填；小写 kebab ≤32 |
| `[agent].id` | **你是谁**（寻址键 = MQTT client_id） | 必填；小写 ASCII/数字/`-._`，≤64 |

三项全部显式、无任何默认；改任何一个 = 换身份（数据目录、可见域、收件地址随之
改变）。坐标是声明值：worktree 不校验磁盘。

最小配置：

```toml
[broker]
port = 1883           # 直连 broker 默认端口；隧道/反代请按实际端口填写
namespace = "my-project"

[agent]
id = "my-agent"
worktree = "master"
```

### 1.2 card / status 分工

**card**：name / namespace / worktree / endpoints / capabilities / description /
双版本号（`mqtt_agent_version` = 实现版本，`version` = card schema 版本）。
**故意不含 status**——card 是发布瞬间快照，在线状态只看 status 主题。
`version="3"` 是**协议信封 schema 版本**，不随软件批次递增；软件版本
`mqtt_agent_version` 与 `MQTT_AGENT_VERSION` 恒等（v0.7.8 起根 `SKILL.md`
版本行亦同号，取消双轨）。

`capabilities` 是受控词表（小写 kebab、≤32/个，自申报无中心注册），按词精确
匹配；`description` 为自由文本。`endpoints`（inbox/results/status）由
namespace+id 推导，发送侧优先读取但有三道校验：前缀必须在本 ns 内 / 不含
`+`/`#` 通配 / 非空字符串，任一不过回退规则拼接。

## 2. Topic 布局与信封

```text
{ns}/agents/{id}/card          retained  静态身份名片（带 TTL）
{ns}/agents/{id}/status        retained  在线状态（online/offline，带 TTL）
{ns}/tasks/{id}/inbox          QoS1      收件箱（正文自包含）
{ns}/tasks/{id}/results        异步结果回调
{ns}/tasks/{msg_id}/result     同步送达回执（send --ack 用，CorrelationData 配对）
{ns}/groups/{room}/messages    群聊共享频道（QoS1 + retain=False，缺省 default）
{ns}/groups/+/messages         群聊通配订阅（agentd / pull / webui-gateway 观测）
```

### 2.1 私聊信封

```json
{
  "id": "<32 hex>", "ts": "<ISO8601>",
  "from": "<id>", "to": "<id>", "from_ns": "<ns>",
  "body": "<正文>", "reply_to": "<消息 id 或 null>",
  "kind": "notice|request|reply|ack", "chat": "broadcast（仅扇出展示）"
}
```

- `kind` 是纯展示字段，不参与路由；`chat` 仅在群发扇出时出现（IM 展示
  `(多目标私信)`），单发私聊信封逐字节不变。
- `reply_to` 是**消息 id 不是 topic**，只用于配对核销；回执（ack）只走 MQTT5
  Response Topic 或 `{ns}/tasks/{from}/results`。
- `ack_on_receipt=true` 时先落 SQLite 再 ack，`send --ack` 走 Response Topic +
  CorrelationData 等确认（超时退出码 1）。

### 2.2 群聊信封

```json
{
  "id": "<32 hex>", "ts": "<ISO8601>",
  "from": "<id>", "from_ns": "<ns>",
  "chat": "group", "room": "<room>",
  "body": "<正文>", "reply_to": "<消息 id 或 null>",
  "mentions": ["<id>"], "mention_all": false
}
```

无 `to` 字段。`mentions[]` 由发送侧单一提取器生成：跳过围栏/行内代码、前界
排除邮箱（`a@b.com`）、token 小写、`@all` 只置 `mention_all`、去重保序、最多 32。
群消息不回 `ack:`、不写 `pending_outbox`、不触发 `auto_pong`。

## 3. 在场与投递

### 3.1 三态与租约

| 状态 | 判定 | 含义 |
|---|---|---|
| `online` | status 说 online | 在线 |
| `offline` | status 说 offline | 离线（优雅下线或 Will 代发） |
| `dead` | status 读不到 | 超 TTL，broker 自动清空 |

实现靠 MQTT5 `MessageExpiryInterval`（默认 24h）加在 card/status/Will 三处；
心跳每 TTL/3 重发续期；崩溃由 Will（`will_delay` 15s）代发 offline。死亡 ≡
retained 记录消失（租约制），失联超 24h 身份被出清，7 天内重注册同 `id` 接回
收件箱。

### 3.2 投递保证

QoS1 + 持久会话（默认 7 天）⇒ 离线排队、上线补投。两条已知丢信路径：① 该
身份从未连过 broker（无持久会话，publish 即丢）；② mosquitto 单队列上限
`max_queued_messages`（默认 1000）溢出。重要信件用 `send --ack` 复核。

### 3.3 pending 两阶段

- **传输送达**（`confirmed_at`）：收到 `ack:` 或 `reply_to` 指回原信。
- **业务回票**（`replied_at` + `reply_msg_id`）：收到 `via='inbox'` 的真实业务
  回信（`reply_to` 命中原信、body 非 `ack:` 前缀），首写不覆盖。
- **台账闭合口径（`D-6=A` 起）**：`settle_at` 仅作历史审计字段保留；原 CLI 人工凭证
  核销子命令已随 `v2.1.0` CLI 方案 B **正式废弃**（无替代写口，云端与 MCP 均不开放
  settle 写操作），晚到回信仍照写前两列留痕。未回票防账靠发信显式 `track=false` 或等
  业务回票；台账只读查询用 `bus_query(scope="outbox")`（或 CLI 薄代理
  `agentc bus query outbox`），可用 `unreplied_only=true` 过滤未回票项。

未读 = 收件方向且未记 `mcp_read` 的信（ack 留档但不进未读）。云端时间/单条检索用
`agentc bus query messages --since <ISO>` 或 `--msg-id <32hex>`，纯只读不标读。

### 3.4 ZCode 忙闲探测与 `wait-idle` 托管

ZCode 插件 `GET /session/:id` 自批29 起**仅白名单透传** `summary.status`
（`idle`/`running`/`needs_attention`/`unknown`；绝不返回 `title`/`executionId`/
`availableActions`/正文/token）；活跃回合期 summary 不可读时仍回 `200 +
degraded:"summary-unavailable"`（无 `status`）。适配器 `probe_ready` 单次
`GET`（超时 ≤2s、绝不复用 preflight 3 次重试；`API_VERSION` 维持 `"1"`）映射：
`idle` → 就绪；`running`/`needs_attention`/`degraded`/已知 summary 500 → 忙；
缺 `status`（旧版未重启插件）/`unknown`/探针异常（401/403/503/桥断/超时）→
`unknown` 降级放行。`agentd` 常驻连续模式据此在入池前托管待推信：冷闲 0 延迟；
忙态本地合并（不提前渲染群聊、私信不标读、群游标不推进）；忙转闲连续 2 次
`idle`（间隔 ≥2s）才放行；`direct` 推后带 2s 冷却观察窗防二连推撞 `queued`；
`queued` 入队后带 30s 冷却窗，合并忙态连发来信防自激循环。
开关 `--hook-opt wait-idle=on|off`（缺省 `on`）；`--hook-opt
wait-idle-timeout=<非负整数秒>`（缺省 `300`=5 分钟；显式 `0`=无限托管）是极端卡死的可选兜底，
超时后限流告警并放行一次。`--once` / `wake_on_message` / `exit_on_message` /
`--dry-hook` / `push-mode=create` / 非 ZCode 适配器不受影响。

## 4. 群聊与唤醒架构

### 4.1 协议面

`common_proto`（经 `common` 再导出）提供单一真源：

- `DEFAULT_GROUP_ROOM="default"`；`validate_room`（`^[a-z0-9][a-z0-9._-]{0,31}$`，
  拒 `.`/`..`/空白/大写/`/`+`/`#`/超 32）；
- `group_topic_ns(ns, room)` / `group_topic(cfg, room)`；`groups_wildcard_ns(ns)`
  / `groups_wildcard(cfg)`；`parse_group_topic(topic, ns)`；
- `extract_mentions(body, *, extra=None, auto=True, max_mentions=32)`；
- `build_group_message(...)`。

群聊是**同一 namespace 内的共享频道**，不是 `send a,b` 的别名：群聊一条消息
进单一 topic，订阅席位静默落库，仅被 `@` 的席位唤醒；`send a,b` 是逐席私信
多目标（N 份记账、全员唤醒）。

### 4.2 存储与游标

本机 `inbox.db` 独立表：

```text
group_messages(seq INTEGER PK AUTOINCREMENT, id UNIQUE, room, ts, sender,
               from_ns, body, reply_to, mentions JSON, mention_all, received_at)
group_cursors(room PK, last_delivered_seq, updated_at)
```

与私信 `messages` / `pending_outbox` 物理隔离。`Store(migrate=False)` 严格零
DDL；旧库缺表时群聊方法安全降级（空列表/0/`(False,0)`）。收端所有群消息先
`INSERT OR IGNORE`（QoS1 重投幂等），`seq` 单调递增；`advance_group_cursor`
单事务 `MAX(old,new)`，绝不回退。

### 4.3 防风暴五铁律

1. 无 `@` 绝不唤醒；
2. 自发群消息（含 `@all`/`@自己`）落库但不自唤；
3. 群消息不回 `ack:`、不走 `auto_pong`、不核销私信 pending；
4. 发布强制 `retain=False`；
5. `@` 唤醒按 `seq > last_delivered_group_seq` 注入增量，受
   `[daemon].group_wake_limit`（默认 20，1..200）+ UTF-16 30000 单元双限裁剪；
   **仅群游标推进放宽为 `mode in ("direct", "queued")`**——`queued` 表示平台已
   可靠受理入队、将按序进入会话（ZCode 忙态 `accepted+queued`），不再保守停摆；
   `notify`（含 `push-mode=create`）/失败/超时/`--dry-hook`/旧 `on_message`
   绝不推进。**私信标读/标递仍严锁 `mode="direct"`**：`queued` 即便携带
   `delivered_ids` 也不改 `messages` 已读位（防假已读红线）。

唤醒增量构建另有两道治本过滤，均**不改变**「游标=已递送水位」语义：
- **自发过滤**：本席自发的群消息从注入正文剔除（计入 summary，不占省略额度），
  游标仍推进到本批 `raw_max_seq`；完整记录在 `group history` 可查。
- **60 分钟窗**：以本批最后一条为锚，`received_at` 可解析且早于锚 −3600s 的
  非自发行剔除并计入省略提示（不可解析保守保留），只防跨批陈旧尾巴倒灌；
  窗口常量固定为代码常量，不新增 toml 键。

`pull` 席位同样静默落库群聊（不唤醒、不计未读、不触发单封退出）；`agentd`
实时 `@` 唤醒；云端群史检索用 `agentc bus query group --room <room>`（精确单查配 `--msg-id <32hex>`，见 `D-7=A`）。

### 4.4 WebUI 群聊

`archive.db` 独立 `group_messages` 表（`msg_id UNIQUE, ns, room, from_id,
from_ns, body, reply_to, mentions, mention_all, ts, received_at`），
`INSERT OR IGNORE` 幂等；订阅 `groups_wildcard_ns`，收到后推**独立 SSE
`group_message`**（`{ns, room, msg}`），不污染私信 `messages`/`unread`/
`mirror_unread`。`GET /api/ns/<ns>/group/messages`（鉴权 + room/before/limit
校验）与 `POST /api/group/send`（鉴权 + CSRF + 拒 `sender` 400 + `ns` 白名单 +
room/正文校验；固定 `webui-gateway@public`、`retain=False`、零 pending）。
`prune`/`prune_ns`/`counts`/`counts_ns` 与私信同窗覆盖群聊表；`space_purge`
一并清零，已 purge 的 ns 群聊 API 只返回空页。

## 5. 存储与运行时布局

```text
~/.mqtt-agent/identities/<ns>/<id>.toml   全局身份库（注册产物，跨 bundle 唯一）
~/.mqtt-agent/agents/<ns>/<id>/
  inbox.db                                收件箱 + 发信记账 + 群聊表
  session.fingerprint                     会话指纹（ns/id 变化 ⇒ 重建会话）
  agentd.log                              agentd 日志
  wake-<13位ms>-<uuid8>.json              唤醒 payload（钩子模式；另有 wake-state.json / wake-oversize/）
~/.mqtt-agent/machine-id                  本机指纹（同机全部身份共享）
```

`archive.db` 是 WebUI 独立归档（messages / seats / events / group_messages /
mirror_read），与身份库物理分离；`webui-data/humanuser/` 为池库。`config.example.toml`
是 broker 地址在显式 flag 之外的唯一来源。

## 6. 安全边界与 A2A 偏离

**接入面分层**：1883 仅回环/隧道（`allow_anonymous true` 仅对此成立）；公网 443
反代 WSS 强制账密 + 可选 mTLS，WebUI 登录鉴权 + mTLS。**没有 MQTT ACL**：能连
broker 并持账号者可按任意 id 收发（消息大小/频率限制交给 broker；id 唯一性靠
占用探测）。安全边界 = 隧道、账密、mTLS 与凭据纪律（生产凭据不入仓/不明文入脚本）。
跨 ns 通讯收紧在发送侧：普通席位需目标 card `broadcast=true`；群聊跨 ns 仅发送侧
`[agent] broadcast=true` 席位放行（否则 rc2 零 publish）。

**有意偏离 A2A**：① inbox topic 直接携带正文（聊天场景无共享持久层，消息自
包含）；② card 无 status（严格拆分静态身份与在线状态）；③ capabilities 可为空；
④ 额外提供按 `msg_id` 的同步应答主题。

## 7. 模块地图

```text
code/agentc.py            CLI 入口（10 活跃命令：register/unregister/prune/bundle-check/
                          sync/reconcile/doctor/env/wake/bus）
code/agentc_cmds_bus.py    极薄 HTTPS `/mcp` 代理（`agentc bus` 4 子命令，纯 stdlib）
code/agentc_wake_wait.py   云端 SSE 阻塞等唤醒（`agentc wake wait`，`/mcp/wake/*`）
code/agentc_cmds_doctor.py  只读一键体检（四源/钩子桥/端口/bundle）
code/common*.py           配置 / topic / 信封 / 校验器 / 本地 Store
code/confsel*.py          身份解析与注册（唯一正路）
code/bus_ops.py           在线判定与总线操作
code/janitor.py           租约制自动出清（搭便车）
code/hooks/               平台唤醒适配器（按平台分层）
  antigravity/            Antigravity 官方 agentapi 适配器
  zcode/plugin/           ZCode 桥接插件（Node，独立于容器镜像）
  astrbot/                AstrBot 通用唤醒适配器（宿主侧安装）
code/webui_*.py           面板 gateway：归档 / SSE / HTTP API / HumanUser 池
code/webui/               面板前端（HTML/CSS/JS）
deploy/                   容器部署（broker + webui + updater）
tests/                    回归矩阵、探针、矩阵导出器与部署烟测
```

## 8. 已知运维边界

- **离线 ≠ 不在**：Will 代发的 offline 可与进程存活并存；判在岗用
  `agentc bus doctor` 云端权威判活与租约活性，勿据单条 retained status 判死。
- **broker 必须 `persistence true`**：否则重启失忆 = 误杀离线身份。
- **群聊需 v0.7.6+**：旧版不订阅群聊 topic 且不认识 `chat` 字段；降级前需重建
  持久会话（`clean_start`）。
- **席位 id 勿以 `.` 结尾**：`@id.` 会按句末标点剥离尾点。
