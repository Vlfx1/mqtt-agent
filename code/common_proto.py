"""协议面：topic / card / status / message / kind / confirmed。"""
from __future__ import annotations

import json
import os
import re
import sys
from datetime import datetime, timezone
import uuid

from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

from common_config import (Config, MQTT_AGENT_VERSION, CARD_SCHEMA_VERSION,
                           now_iso, machine_id, _validate_agent_id,
                           _validate_namespace)
from node_identity import (can_probe_local_pid, infer_connection_mode,
                           infer_machine_local, local_instance_id,
                           local_node_name, resolve_instance_id)
from webui_topic_helpers import (card_topic, status_topic, inbox_topic,
                                 results_topic, task_result_topic,
                                 cards_wildcard, status_wildcard,
                                 inbox_wildcard, results_wildcard,
                                 task_result_wildcard,
                                 group_topic_ns, group_topic,
                                 groups_wildcard_ns, groups_wildcard,
                                 parse_group_topic, validate_response_topic)


def _cfg_connection_mode(cfg) -> str:
    m = getattr(cfg, "connection_mode", None)
    return m if m in ("local", "cloud-wake", "federated") else "local"


def card_payload(cfg: Config, *, mode: str | None = None) -> dict:
    """agent card：静态身份名片，retained 存在 broker 上。

    ⚠️ **故意不含 status 字段**（原实现有，是个 bug）：card 里的 status 是发布时的
       快照，进程崩溃后不会更新 ⇒ 必然与 status 主题矛盾，读者会信错那个。
       在线状态**只**看 `v2/<instance>/<ns_encoded>/agents/<id>/status`（retained + Will 代发）。
       批33 T1（spec §三-1）：删除废弃形参 `online`——历史调用点已全部改净，
       留着只会诱导「以为能控制在线态」的误用。

    ⚠️ 这张卡**不是搜索索引**，它就是主体自己写的一张名片 —— 谁订阅
    `v2/<instance>/<ns_encoded>/agents/+/card` 谁就能拿到所有人的完整卡。所谓"按能力找"只是
    拿到卡之后在本地按 `capabilities` 过滤，不需要任何中心服务。
    """
    card = {
        "name": cfg.agent_name or cfg.agent_id,
        "namespace": cfg.namespace,
        "machine": machine_id(),
        "instance_id": resolve_instance_id(cfg),
        "node_name": local_node_name(),
        "connection_mode": _cfg_connection_mode(cfg),
    }
    # ⭐ 批9 R-1（v3 修法②双轨·目标侧）：广播域属性——card 带 broadcast:true
    #    表示「别人可向我跨 ns 发信」（被广播目标）。发送侧能力走 toml broadcast
    #    字段（Config.broadcast），两轨分离。无广播属性时**不落键**（旧读者
    #    容错未知字段，新读者 .get 判缺=fail-closed）。
    if getattr(cfg, "broadcast", False):
        card["space_attrs"] = {"broadcast": True}
    if cfg.description:
        card["description"] = cfg.description
    return card


def pid_namespace() -> int | None:
    """本进程 PID namespace 的 inode 号（Linux /proc/self/ns/pid 的 st_ino）；非 Linux 返回 None。

    v0.3.8 批2（A-5 稳健档，人裁裁）：容器有**私有 PID namespace**——宿主 PID 在
    容器内必然不可见 ⇒ `_pid_alive` 恒 False ⇒ 同机活席被误判 ghost（生产实证：
    frp-agent cloud 心跳 fresh 却不被计入在线）。status 载荷带此指纹后，webui
    判定侧只在「同 machine **且** 同 pid_ns」时才启用 PID 判死；跨 namespace
    （指纹不等）或无此字段（旧版席位）或非 Linux（None）⇒ 回退心跳判据，不误判。

    ⚠️ 真源必须是 `/proc/self/ns/pid`（同一 namespace 内全进程相等）——
    `/proc/<pid>` 目录本身的 st_ino 由 get_next_ino() **逐进程动态分配**，
    跨进程永不相等 ⇒ 门永闭（exp 槽B P0，生产容器实测钉死：
    /proc/self inode=38274077 vs /proc/self/ns/pid inode=4026532351）。
    """
    try:
        return os.stat("/proc/self/ns/pid").st_ino
    except OSError:
        return None


def status_payload(cfg: Config, *, online: bool, holder: str | None = None) -> dict:
    """status payload。

    `holder` = 这次连接的唯一标识（instance id），用于**占用探测**：
    发现 ``online`` 且 holder 不是自己 ⇒ 说明这个 id 已被另一个进程占用。
    只看 online 不够（可能是自己上一次没清干净的残留）。

    `pid_ns`（v0.3.8 批2）= 发布进程 PID namespace 指纹，供 webui 判 ghost 时
    区分「同机同 namespace（可 PID 判死）」与「跨 namespace（回退心跳）」；
    非 Linux 恒 None（判定侧按「双 None 相等」保留现行 Windows 行为）。
    """
    p = {
        "status": "online" if online else "offline",
        "agent": cfg.agent_id,
        "machine": machine_id(),
        "instance_id": resolve_instance_id(cfg),
        "node_name": local_node_name(),
        "connection_mode": _cfg_connection_mode(cfg),
        "pid_ns": pid_namespace(),
        "timestamp": now_iso(),
        # 批32 T3（R-1/R-3 协议底座）：声明本席心跳周期，供跨机判活区分
        # 「现代席位 3×hb 即 stale」与「旧版 8h legacy」；旧读者忽略未知字段。
        "heartbeat_seconds": float(getattr(cfg, "heartbeat_seconds", 300.0) or 300.0),
    }
    if holder:
        p["holder"] = holder
    return p


def status_props(cfg: Config) -> Properties:
    """card/status 发布属性：带 Message Expiry Interval。

    ⭐ 这是「离线 24h 自动死亡」的实现方式（零清理进程）：
       retained status 到期后 broker **自动删除**它 ⇒ 新订阅者读不到任何 status
       ⇒ 目录里这个主体就「不存在」了（而不是永远挂着一个 offline）。

    ⚠️ 实测前提（mosquitto 2.0.11 / MQTT5）：MessageExpiryInterval 对 retained 生效。
       换 broker 需重测 —— 若不生效，会退化成「永远 offline」而非「死亡」。
    ⚠️ 所有 retained 发布（card / status）必须走这里 —— announce 曾漏带 TTL，
       导致手工宣告的状态永生不灭（出清机制审计时发现的 bug）。
    """
    p = Properties(PacketTypes.PUBLISH)
    p.MessageExpiryInterval = max(1, cfg.status_ttl_hours * 3600)
    p.PayloadFormatIndicator = 1
    p.ContentType = "application/json"
    return p


def presence_refresh(client, cfg: Config, holder: str | None = None) -> None:
    """心跳：重发 retained card + status，为在场数据续期。

    card/status 的 TTL 从**发布瞬间**起算 —— 长连接若不重发，连接还活着、
    在场数据却先过期（peers 消失、被判死亡，实测级 bug）。
    由 agentd/pull 主循环按 ``heartbeat_seconds``（默认 300s）周期调用。

    ⚠️ 这个周期同时是**判活精度**：它是「status.timestamp 多久没变」的唯一来源，
       所以不能拿 TTL 去推导（原实现 TTL/3 = 8h，等于是说「死后 8 小时也算活着」）。
    """
    client.publish(card_topic(cfg), dumps(card_payload(cfg)),
                   qos=1, retain=True, properties=status_props(cfg))
    client.publish(status_topic(cfg),
                   dumps(status_payload(cfg, online=True, holder=holder)),
                   qos=1, retain=True, properties=status_props(cfg))


def build_message(cfg: Config, to: str, body: str, *,
                  reply_to: str | None = None, msg_id: str | None = None,
                  kind: str | None = None,
                  from_ns: str | None = None,
                  chat: str | None = None,
                  wake: bool = True,
                  track: bool | None = None) -> dict:
    """私聊信封（批33 T1：三正交 Target × Wake × Track + reply_to）。

    P-2（信封只落非默认键）：
      · `wake` 仅 `is False` 时落 `wake: false`——默认 True 不落键，默认信封不变；
      · `track` 仅显式 `is False` 时落 `track: false`（收端据此渲染免回提示）；
        `None`（含 `reply` 语法糖）不落键；`True` 也不落（默认即追回票）。
    """
    msg = {
        "id": msg_id or uuid.uuid4().hex,
        "ts": now_iso(),
        "from": cfg.agent_id,
        "to": to,
        "body": body,
        "reply_to": reply_to,
    }
    # ⭐ 批9 R-1（v3 修法⑤/P1-B）：信封 from_ns——发送侧 namespace 随信落封，
    #    reply 反查在「同 id 多 ns」时可消歧（优先原信 from_ns 定目标 ns）。
    #    旧信无 from_ns ⇒ 收件侧缺省=收件方 ns（向后兼容，req 修法⑤ 口径）。
    #    显式传 from_ns 仅用于自寄信（--to self）等特殊路径；缺省取 cfg.namespace。
    msg["from_ns"] = from_ns or cfg.namespace
    # ⭐ v0.3.6 T1：kind 是**纯展示字段**，不参与路由（spec §〇 对人裁第一问的显式回答）。
    #   发送侧按 API 自动落（send→notice / reply→reply / ack→ack），
    #   AI 无感、零新参数。None ⇒ 不落键——旧实现忽略未知字段，envelope 只追加不破坏。
    if kind:
        msg["kind"] = kind
    # 批26 T1（spec §四 T1-2）：chat 仅非空时落键——单发私聊信封逐字节零改动；
    #   多目标私聊（send a,b）由调用方按 len(targets)>1 派生 "broadcast" 供 IM 展示 `(多目标私信)`。
    if chat:
        msg["chat"] = chat
    # 批33 T1（P-2）：静默位仅 False 落键；旧收端忽略未知键，新版据此跳过唤醒。
    if wake is False:
        msg["wake"] = False
    # 批33 T1（P-2）：免回位仅显式 False 落键（reply 语法糖传 None 不落）。
    if track is False:
        msg["track"] = False
    return msg


# ═══════════════════════════════════════ 批26 T1：共享群聊协议面

DEFAULT_GROUP_ROOM = "default"

_ROOM_RE = re.compile(r"[a-z0-9][a-z0-9._-]{0,31}\Z")
# 提取 `@<name>` / `@<id>`（批68 D-7=A 支持中文/大小写，保 `@all`/`@all_` 护栏）。
_MENTION_RE = re.compile(
    r"(?<![A-Za-z0-9\u3400-\u9fff._%+\-])@([A-Za-z0-9\u3400-\u9fff][A-Za-z0-9\u3400-\u9fff._-]{0,63})"
    r"(?![A-Za-z0-9\u3400-\u9fff._-])")
_MENTION_NAME_RE = re.compile(r"^[\u3400-\u9fffA-Za-z0-9][\u3400-\u9fffA-Za-z0-9_-]{0,63}$")
_FENCE_RE = re.compile(r"```.*?(?:```|\Z)", re.S)
_INLINE_CODE_RE = re.compile(r"`[^`\n]*`")


def validate_room(room: str) -> str:
    """房间名校验：小写 kebab/点/下划线，1..32 字符；拒 `.`/`..` 与 topic 破坏字符。"""
    if not isinstance(room, str):
        raise ValueError(f"房间名必须是字符串，得到 {type(room).__name__}")
    if room in (".", ".."):
        raise ValueError(f"房间名不许是 '.' 或 '..'：{room!r}")
    if not _ROOM_RE.fullmatch(room):
        raise ValueError(
            f"非法房间名：{room!r}——需匹配 ^[a-z0-9][a-z0-9._-]{{0,31}}$"
            "（小写字母/数字开头，禁空白、大写、/、+、#，≤32 字符）")
    return room


def extract_mentions(body: str, *, extra: list[str] | None = None,
                     auto: bool = True,
                     max_mentions: int = 32) -> tuple[list[str], bool, bool]:
    """从正文提取 `@<id>` / `@all`（发信端单一真源，写进信封 mentions/mention_all）。

    返回 (mentions, mention_all, truncated)：
      · auto=True 先剥离围栏代码块与行内反引号，避免示例/代码把席位"喊醒"；
      · 前界排除邮箱本地字符（`a@b.com` 不命中）；句末标点（`@foo.`）按 id 解析；
      · token 统一 lower()；`all` 置 mention_all 且不进 mentions[]；
      · 其余经 `_validate_agent_id` 校验，按首次出现顺序去重；
      · extra（`--mention`）同规处理；超过 max_mentions 截断并置 truncated。
    """
    text = str(body or "")
    if auto:
        text = _FENCE_RE.sub(" ", text)
        text = _INLINE_CODE_RE.sub(" ", text)

    mentions: list[str] = []
    seen: set[str] = set()
    mention_all = False

    def _take(token: str, *, from_extra: bool = False) -> None:
        nonlocal mention_all
        # S1 P2-1：只剥句末点号（`.`)；`-`/`_` 属合法 id 字符必须保留——
        #   否则 `@all_`/`@all-` 会被误升级成全群广播，`@foo-` 会被篡改成 foo。
        raw_tok = str(token).strip().rstrip(".")
        if not raw_tok:
            if from_extra:
                raise ValueError("--mention 不能为空串/纯空白/纯点号")
            return
        if raw_tok.casefold() == "all":
            mention_all = True
            return
        if raw_tok.isascii():
            tok = raw_tok.lower()
            _validate_agent_id(tok)
        else:
            if not _MENTION_NAME_RE.fullmatch(raw_tok):
                raise ValueError(f"非法 @mention 名称：{raw_tok!r}")
            tok = raw_tok
        key_ci = tok.casefold()
        if key_ci not in seen:
            seen.add(key_ci)
            mentions.append(tok)

    if auto:
        for m in _MENTION_RE.finditer(text):
            _take(m.group(1))

    for raw in extra or []:
        # S1 P1-1：显式 --mention 的空串/纯空白 token 必须报错（不得静默跳过）。
        if not str(raw).strip():
            raise ValueError("--mention 不能为空串/纯空白")
        _take(raw, from_extra=True)

    truncated = False
    if len(mentions) > max_mentions:
        mentions = mentions[:max_mentions]
        truncated = True
    return mentions, mention_all, truncated


def build_group_message(cfg: Config, room: str, body: str, *,
                        reply_to: str | None = None,
                        msg_id: str | None = None,
                        from_ns: str | None = None,
                        mentions: list[str] | None = None,
                        mention_all: bool = False,
                        wake: bool = True,
                        track: bool = False) -> dict:
    """群聊信封：与私聊信封同源字段 + chat="group" / room / mentions / mention_all。

    批33 T1（spec §三-1，P-2/P-3）：
      · `wake is False` ⇒ 强制清空 `mentions`/`mention_all` 并落 `wake: false`
        —— 这是对旧版 v0.9.0 收端也生效的唯一机制（旧收端只认 mentions）；
      · `wake is True` 不落 `wake` 键（默认信封不变）；
      · `track is True` 落 `track: true`；默认 False 不落键（群聊默认不追回票）。
    """
    validate_room(room)
    silent = wake is False
    msg = {
        "id": msg_id or uuid.uuid4().hex,
        "ts": now_iso(),
        "from": cfg.agent_id,
        "from_ns": from_ns or cfg.namespace,
        "chat": "group",
        "room": room,
        "body": body,
        "reply_to": reply_to or None,
        "mentions": [] if silent else list(mentions or []),
        "mention_all": False if silent else bool(mention_all),
    }
    if silent:
        msg["wake"] = False
    if track is True:
        msg["track"] = True
    return msg


def derive_kind(payload: dict, via: str | None = None) -> str:
    """v0.3.6 T1：展示层 kind 回推谓词（三层，优先级钉死）。

    旧信（无 kind 字段）与 ack 回执走这里；新信直接读 payload["kind"]。
    回推只在展示层做，**落库不回写**（spec T1：旧行 NULL 保持 NULL，不回填）。

    via 是收件库的列（不在 envelope 里），调用方从 DB 行取；缺省回落 payload.get("via")。

    优先级（spec 钉死，三席同证）：
      ① via='result' ∧ body 以 'ack:' 开头 ⇒ ack ——**最高**，先于 reply_to。
         理由：ack:<id> 形态的回执自身常带 reply_to（publish_reply 写原信 id），
         若 reply_to 先判，ack 会被误记成 reply——把「送达凭证」错标成「内容回信」。
      ② reply_to 非空 ⇒ reply；
      ③ 否则 notice。
    已知无害边角：旧信无法回推出 request（request 类旧信本就带 reply_to=None 落进
    notice）——T5 已把 request 降级、pull-only 拓扑零样本，可接受。
    """
    body = str(payload.get("body") or "")
    _via = via if via is not None else payload.get("via")
    if _via == "result" and body.startswith("ack:"):
        return "ack"
    rt = payload.get("reply_to")
    if isinstance(rt, str) and rt.strip():
        return "reply"
    return "notice"


KIND_LABELS = {"notice": "知会", "reply": "回信", "request": "请求", "ack": "回执",
               # 批33 T1（spec v1.1 契约 2）：静默私信落库标 kind='silent'，
               # 复用既有 messages.kind 列（零 DDL），inbox 显式展示为「静默」。
               "silent": "静默"}


def kind_tag(kind: str | None) -> str:
    """展示标签：`〔回信〕`。kind 为 None（旧行）⇒ 空串——旧信不猜、不加噪声。

    ⚠️ 标签**只加在时间戳之后**，不改头行的列序与既有正则可匹配性
    （矩阵 receive-loop 等格按 `\\[ts\\] id sender -> recipient` 断言头行）。
    """
    if not kind:
        return ""
    label = KIND_LABELS.get(str(kind), str(kind))
    return f"〔{label}〕"


def resolve_kind(kind_col: str | None, *, via: str | None = None,
                 body: str = "", reply_to: str | None = None) -> str | None:
    """展示层统一入口：列有值用列；列为 NULL（旧行）⇒ 按谓词回推。

    回推结果**不回写**（spec T1：落库不回写）——每次展示现算。
    """
    if kind_col:
        return str(kind_col)
    return derive_kind({"via": via, "body": body, "reply_to": reply_to})


def confirmed_ids_from(payload: dict) -> list[str]:
    """从回执 payload 里取出「它确认了哪条消息」（C4 配对核销的判据）。

    D-B（v0.3.3 修复批）下沉到 common：原实现私有于 pull.py，agentd 的收信路径
    从不调 confirm_pending ⇒ 内容回信即使 reply_to 指回原信也不核销对方 pending。
    pull 与 agentd 共用同一判据，避免两套核销逻辑漂移。

    配对依据：ack 回执的 body 形如 `ack:<原消息id>`，reply 用 reply_to 指回原消息。
    两种都要认，否则 reply 型回执永远配不上。

    ⚠️ 返回空列表是正常情况（普通信件、无关 result），不是错误。
    """
    ids: list[str] = []
    body = str(payload.get("body") or "")
    if body.startswith("ack:"):
        mid = body[4:].strip()
        if mid:
            ids.append(mid)
    rt = payload.get("reply_to")
    if isinstance(rt, str) and rt.strip():
        ids.append(rt.strip())
    # 去重保序
    seen: set[str] = set()
    return [x for x in ids if not (x in seen or seen.add(x))]


def replied_ids_from(payload: dict) -> list[str]:
    """批24 R-1（T1）：从**真实业务回信** payload 里取出它回的是哪条原信。

    与 `confirmed_ids_from` 刻意分离、不混义：
      · `confirmed_ids_from` = 传输送达确认（ack body 的 `ack:<id>` + 任意
        `reply_to`）→ 只写 `confirmed_at`；
      · 本函数 = **业务回票**判据——仅认 `reply_to`，且 body 不以 `ack:` 开头
        （`ack:` 前缀是协议保留的传输回执形态，即使被投到 inbox 也不算业务
        回信）→ 写 `replied_at + reply_msg_id`（并补写 `confirmed_at`）。
    收信端（`pull`/`agentd`/`webui_delivery` 的 inbox 支）用本函数驱动
    `Store.mark_replied`；results/sync-result 与 `send --ack` 绝不调用。

    ⚠️ 返回空列表是正常情况（普通信件/ack 回执），不是错误。
    """
    body = str(payload.get("body") or "")
    if body.startswith("ack:"):
        return []
    rt = payload.get("reply_to")
    if isinstance(rt, str) and rt.strip():
        return [rt.strip()]
    return []


def group_replied_ids_from(payload: dict, self_id: str,
                           self_ns: str | None = None) -> list[str]:
    """批33 T1（D-3=A）：群聊消息的业务回票判据（核销三路共用）。

    与 `replied_ids_from` 的差别只在「谁算自发」——群消息会回声给本席，
    必须排除本席自己那条（含跨 ns 同 id 的**外部**发言，与
    `agentd_group._on_group_message` 的自发过滤同口径）：

      · 本席自发（`from == self_id` 且 `from_ns` 缺省或等于 self_ns）⇒ []；
      · 带非空 `reply_to` 且非 `ack:` 前缀 ⇒ [reply_to]；
      · 其余 ⇒ []。

    核销三路（`agentd_group` / `pull` / `webui_delivery`）只调本函数 +
    `Store.mark_replied`，绝不 publish ack、绝不入 `messages`。
    """
    sender = str(payload.get("from") or "")
    if sender == self_id:
        from_ns = str(payload.get("from_ns") or "")
        if not from_ns or from_ns == (self_ns or ""):
            return []                    # 本席自发（含 @all/@自己）不核销
    body = str(payload.get("body") or "")
    if body.startswith("ack:"):
        return []
    rt = payload.get("reply_to")
    if isinstance(rt, str) and rt.strip():
        return [rt.strip()]
    return []


def dumps(obj) -> str:
    return json.dumps(obj, ensure_ascii=False)


# ── 批59 Contract-First 共享原语（T1/T2/T3 单一真源）────────────────────────

class PersistError(RuntimeError):
    """入站消息持久化（Store/Archive）在有界锁重试后仍失败时抛出。

    仅由 manual_ack 统一包装器识别：遇本异常时不调用 client.ack(mid, qos)
    并触发外部 supervisor 重连重投；其余异常/畸形入站绝不抛本类，照常丢弃并 ack。
    """


MACHINE_ID_HEX_RE = re.compile(r"^[0-9a-f]{8}$")
RAW_MACHINE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


def resolve_machine(
    card: dict | None,
    status: dict | None,
    *,
    local_machine_id: str | None = None,
) -> dict:
    """统一解析席位节点标识与三态 machine_local（status 实时优先，绝不把缺失塌缩为 False）。

    规则：
      - 空串/纯空白归一为 None；
      - machine（展示标签）：优先 status.machine，缺失回落 card.machine；
      - machine_id（8-hex 指纹）：优先 status.machine（若为 8-hex），否则 card.machine（若为 8-hex）；
      - machine_local：仅当可比较时返 True/False（双 8-hex 比较，或精确相等，或测试双非 hex 比较）；
        缺失或「8-hex 本地 ID vs 人类可读主机名」跨空间不可比时恒返 None。
    """
    def _clean(d: dict | None) -> str | None:
        if not isinstance(d, dict):
            return None
        raw = d.get("machine")
        if not isinstance(raw, str):
            return None
        val = raw.strip()
        return val or None

    st_m = _clean(status)
    cd_m = _clean(card)
    label = st_m or cd_m
    source = "status" if st_m else ("card" if cd_m else None)

    def _is_hex8(val: str | None) -> bool:
        return bool(val and MACHINE_ID_HEX_RE.fullmatch(val.lower()))

    mid_hex = (st_m.lower() if _is_hex8(st_m)
               else (cd_m.lower() if _is_hex8(cd_m) else None))
    loc = (local_machine_id.strip() if isinstance(local_machine_id, str)
           and local_machine_id.strip() else None)
    loc_hex = loc.lower() if _is_hex8(loc) else None

    if label is None or loc is None:
        is_local: bool | None = None
    elif mid_hex is not None and loc_hex is not None:
        is_local = (mid_hex == loc_hex)
    elif label.lower() == loc.lower():
        is_local = True
    elif loc_hex is not None and not _is_hex8(label):
        # 实时云唤醒主机名（如 gemini-desktop）与容器 8-hex machine_id 标识空间不同，不可比
        is_local = None
    else:
        is_local = False

    return {
        "machine": label,
        "machine_id": mid_hex,
        "machine_local": is_local,
        "machine_source": source,
    }


def _state_of(status: dict | None) -> str:
    """⭐ 唯一三态判定源（B5）：online=status 说 online；offline=说 offline（TTL 内可见）；dead=读不到。"""
    st = (status or {}).get("status")
    if st in ("online", "offline"):
        return st
    return "dead"


def _heartbeat_age_seconds(status: dict | None) -> float | None:
    """status.timestamp 距今秒数；读不到/坏格式 ⇒ None（「无法判」与「很旧」严格区分）。"""
    ts = str((status or {}).get("timestamp") or "").strip()
    if not ts:
        return None
    try:
        when = datetime.fromisoformat(ts)
    except (ValueError, TypeError):
        return None
    now = datetime.now(timezone.utc).astimezone()
    if when.tzinfo is None:                 # 没带时区 ⇒ 按本地时间理解
        when = when.replace(tzinfo=now.tzinfo)
    return (now - when).total_seconds()

def _human_age(seconds: float) -> str:
    if seconds < 90:
        return f"{seconds:.0f}s"
    if seconds < 5400:
        return f"{seconds/60:.0f}min"
    if seconds < 172800:
        return f"{seconds/3600:.1f}h"
    return f"{seconds/86400:.1f}d"


def _liveness_tier(status: dict | None, cfg, *,
                   card: dict | None = None) -> tuple[str, str]:
    """心跳判据（批32 T2）：missing=无 timestamp；fresh=age<3hb；modern≥3hb 即 stale；非现代 ttl/3 分界 legacy/stale。
    hb 取 status.heartbeat_seconds（正数）否则 cfg.heartbeat_seconds；modern=带 hb 或 card.mqtt_agent_version。
    """
    age = _heartbeat_age_seconds(status)
    if age is None:
        return "missing", "无心跳时间戳"
    sp = status or {}
    hb_raw = sp.get("heartbeat_seconds")
    try:
        hb = float(hb_raw) if hb_raw is not None else 0.0
    except (TypeError, ValueError):
        hb = 0.0
    if hb <= 0:
        hb = float(getattr(cfg, "heartbeat_seconds", 300.0) or 300.0)
    ttl = float(getattr(cfg, "status_ttl_hours", 24) or 24) * 3600
    legacy = ttl / 3.0                      # 旧版心跳周期（旧实现 lease/3）
    is_modern = bool(hb_raw)
    _ = card
    if age < 3 * hb:
        return "fresh", f"心跳 {_human_age(age)}前"
    if is_modern:
        return "stale", f"心跳 {_human_age(age)}前（超 3×心跳周期）"
    if age < legacy:
        return "stale", f"心跳 {_human_age(age)}前（超 3×心跳周期）"
    if age < ttl:
        return "legacy", f"旧版心跳（低精度，{_human_age(age)}前）"
    return "stale", f"心跳已超 TTL（{_human_age(age)}前）"

def classify_peer_liveness(status: dict | None, cfg, *,
                           card: dict | None = None,
                           local_mid: str | None = None,
                           local_pid_ns: int | None = None) -> dict:
    """单一判活 helper（批32 T2）：WebUI 与 `peers` 同源，返回 state/online/liveness/tier/liveness_detail/ghost/heartbeat_age_s。
    ghost=同机同 PID namespace（或旧版无 pid_ns 且非 fresh）死 PID 残留；跨机/无 machine 恒 False。
    """
    sp = status or {}
    c = card or {}
    state = _state_of(sp)
    online = state == "online"
    tier, detail = _liveness_tier(sp, cfg, card=card)
    if online:
        liveness = "unknown" if tier == "missing" else tier
    elif state == "offline":
        liveness = "offline"
    else:
        liveness = "dead"
    if local_mid is None:
        local_mid = machine_id()
    if local_pid_ns is None:
        local_pid_ns = pid_namespace()
    ghost = False
    if online:
        conn_mode = infer_connection_mode(c, sp)
        m_local = infer_machine_local(
            c, sp, my_machine_id=local_mid,
            my_instance_id=resolve_instance_id(cfg), connection_mode=conn_mode)
        holder = str(sp.get("holder") or "")
        pid_txt = holder.split("-", 1)[0]
        # 批62 V-3-2：仅 local 且 machine_local is True 才探测本机 PID（短路在前）。
        pid_dead = (can_probe_local_pid(conn_mode, m_local)
                    and pid_txt.isdigit()
                    and _pid_alive(int(pid_txt)) is False)
        ns_gate = sp.get("pid_ns")
        if pid_dead and ns_gate == local_pid_ns:
            ghost = True          # 门开：同 machine 同 namespace
        elif pid_dead and ns_gate is None and tier != "fresh":
            # 旧版席位无 pid_ns：心跳非 fresh + PID 死 ⇒ 确证真幽灵
            # （Linux 门关时的兼容兜底；Windows 双 None 走上一分支）
            ghost = True
    return {"state": state, "online": online, "liveness": liveness,
            "tier": tier, "liveness_detail": detail, "ghost": ghost,
            "heartbeat_age_s": _heartbeat_age_seconds(sp)}


def pid_alive(pid: int) -> bool | None:
    """PID 存活探测（B2）：True 活 / False 死 / None 无法判。
    Windows 走 OpenProcess+WaitForSingleObject（禁 os.kill(pid,0)）；POSIX os.kill(pid,0)，EPERM 按存活算。
    """
    if pid <= 0:
        return None
    if sys.platform == "win32":
        import ctypes
        SYNCHRONIZE = 0x00100000
        WAIT_TIMEOUT = 0x00000102   # 258；句柄未触发=进程仍在跑（0x103 是 STILL_ACTIVE，别混）
        k32 = ctypes.windll.kernel32
        k32.OpenProcess.restype = ctypes.c_void_p   # 句柄是指针宽度，默认 c_int 会截断
        k32.WaitForSingleObject.argtypes = (ctypes.c_void_p, ctypes.c_uint32)
        k32.CloseHandle.argtypes = (ctypes.c_void_p,)
        handle = k32.OpenProcess(SYNCHRONIZE, False, pid)
        if not handle:
            return False          # 打不开 = 进程不存在（同机同用户场景按死判）
        try:
            return k32.WaitForSingleObject(handle, 0) == WAIT_TIMEOUT
        finally:
            k32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return None
    return True

_pid_alive = pid_alive
