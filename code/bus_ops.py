"""公共 bus 层（L1）：连接/扫描/liveness/roster/broker flags/pid 判活。

批12 R-5b：从 agentc/agentd 下沉，打断 confsel↔agentc、agentd↔agentc、pull↔agentc
三组函数内迟 import 循环；本模块不得 import confsel/agentd/pull/agentc 上层。
"""
from __future__ import annotations

from common_proto import (
    _heartbeat_age_seconds as _heartbeat_age_seconds,
    _human_age as _human_age,
    _liveness_tier as _liveness_tier,
    _pid_alive as _pid_alive,
    _state_of as _state_of,
    classify_peer_liveness as classify_peer_liveness,
    pid_alive as pid_alive,
)

import argparse
import sys
import time

import paho.mqtt.client as mqtt
from paho.mqtt.properties import Properties
from paho.mqtt.packettypes import PacketTypes

from common_config import (
    DEFAULT_HOST,
    DEFAULT_PORT,
    _validate_agent_id,
    iter_identities,
    load_config,
    machine_id,
    resolve_connection,
    slugify_for_path,
)
from common_proto import card_topic, inbox_topic, pid_namespace, status_topic
from bus_receiver import parse_object_payload, guard_message_callback
from node_identity import (can_probe_local_pid, infer_connection_mode,
                           infer_machine_local, resolve_instance_id)
from v2_addressing import validate_ns
from webui_topic_helpers import (any_ns_wildcard, parse_business_topic,
                                 wildcard_topic)

def _connect(cfg):
    """统一连接入口（批31 T2）：make_client + CONNACK 同步分类。

    鉴权/证书失败不再等 10s 超时：CONNACK 非 Success 立即断开并 rc3，
    stderr 带稳定 code（NET_UNREACHABLE/TLS_CERT_INVALID/AUTH_REJECTED）。
    """
    from mqtt_conn import connect_and_wait, make_client, redact_broker_display
    props = Properties(PacketTypes.CONNECT)
    props.SessionExpiryInterval = 0          # 临时会话，退出即清
    try:
        c = make_client(cfg, client_id=cfg.cli_client_id(),
                        protocol=mqtt.MQTTv5, reconnect_on_failure=False)
    except ValueError as exc:
        print(f"✗ broker 连接配置错误：{exc}", file=sys.stderr)
        raise SystemExit(3) from None
    res = connect_and_wait(c, cfg, keepalive=cfg.keepalive, clean_start=True,
                           properties=props, timeout=6.0)
    if not res.ok:
        # 新用户最常见的失败：配置文件没写 [broker]，端口用了默认 1883。
        print(f"✗ 连不上 broker（{res.code}）：{res.detail}", file=sys.stderr)
        if str(getattr(cfg, "broker_url", "") or "").strip():
            print(f"  当前连接源：{redact_broker_display(cfg)}", file=sys.stderr)
            print("  检查 url/TLS 证书/账密与环境区配置。", file=sys.stderr)
        else:
            print("  检查配置文件 [broker] 段：", file=sys.stderr)
            print(f'    host = "{cfg.host}"', file=sys.stderr)
            print(f"    port = {cfg.port}"
                  + ("   ← 这是默认值；走 SSH 隧道通常要改成隧道本地端口"
                     if cfg.port == 1883 else ""), file=sys.stderr)
            print("  确认 broker 在跑，或隧道已建立（ssh -N -L ...）。", file=sys.stderr)
        raise SystemExit(3) from None
    return c


def _wait_connected(c, timeout=10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if c.is_connected():
            return True
        time.sleep(0.05)
    return False


def _ghost_note(status: dict | None, cfg=None, card: dict | None = None) -> str:
    """三态化幽灵判定（C10-b，主裁裁定 841cdb23；C-1 引入 machine id 精确判定）。

    旧实现只有两态：holder PID 死 ⇒ 报幽灵。**两个方向都错**（均实测）：
      · 假阳性：跨机席位的 holder PID 在本机当然不存在 ⇒ 误报「幽灵」
      · 假阴性：本机 PID 恰好被复用 ⇒ 真幽灵静默放行（月前 timestamp 也不报）

    C-1 根治分流（基于 card/status 中的 machine id）：
      · 对方 machine == 本机 ⇒ 同机 ⇒ PID 判活完全可信（PID 不存在即幽灵残留告警）
      · 对方 machine ≠ 本机  ⇒ 跨机 ⇒ PID 信号降级为中性提示（不告警）
      · 对方无 machine 字段  ⇒ 兼容旧版，三态化降级提示（不断言死亡）

    ── 批20 T2（R-1）：补第二道 pid_ns 门（对齐 webui_delivery.py:464-478）──
    批20 预审实测坐实：本函数原是**单门**（只有 machine），与面板侧的双门
    是两个形态。生产实证（`common_proto.py:79-86`，v0.3.8 批2）：
    **容器有私有 PID namespace，宿主 PID 在容器内必然不可见 ⇒ `_pid_alive`
    恒 False ⇒ 同机同 machine 的活席（frp-agent cloud，心跳 fresh）被误判
    幽灵/离线**。⇒ 门②：同 machine **且** 同 pid_ns 才启用 PID 判死；
    旧版无 pid_ns 字段时走心跳兜底（非 fresh + PID 死 ⇒ 确证真幽灵）。
    Windows 双 None 相等 ⇒ 行为与改前逐字节相同（现行保留）。
    """
    sp = status or {}
    if sp.get("status") != "online":
        return ""
    notes: list[str] = []
    holder = str(sp.get("holder") or "")
    pid_txt = holder.split("-", 1)[0]
    local_mid = machine_id()
    # 门②所需：对方与本机的 PID namespace 指纹（非 Linux 恒 None ⇒ 双 None 相等）
    ns_gate = sp.get("pid_ns")
    local_ns = pid_namespace()

    if pid_txt.isdigit():
        conn_mode = infer_connection_mode(card, sp)
        m_local = infer_machine_local(
            card, sp, my_machine_id=local_mid,
            my_instance_id=resolve_instance_id(cfg), connection_mode=conn_mode)
        if can_probe_local_pid(conn_mode, m_local):
            alive = _pid_alive(int(pid_txt))
            if alive is False:
                if ns_gate is None:
                    if local_ns is None:
                        notes.append("⚠ 无人在收信：holder PID 在本机不存在（幽灵残留）")
                    elif cfg is not None and _liveness_tier(
                            sp, cfg, card=card)[0] != "fresh":
                        notes.append("⚠ 无人在收信：holder PID 在本机不存在"
                                     "（旧版无 pid_ns 且心跳非新鲜 ⇒ 确证幽灵）")
                elif ns_gate == local_ns:
                    notes.append("⚠ 无人在收信：holder PID 在本机不存在（幽灵残留）")
                else:
                    notes.append("同机不同 PID namespace（本地 PID 不可见属正常，不判死）")
        elif conn_mode != "local":
            notes.append(f"{conn_mode} 连接模式席位（非本地 local，跳过本机 PID 探测）")
        elif m_local is False:
            notes.append("跨机席位（本地无法判定 PID）")
        else:
            # machine_local=None：不调用本机 PID 探测、也不断言是幽灵。
            notes.append("机器标识不可比或缺失（不断言幽灵残留、亦不探测本机 PID）")
    if cfg is not None:
        tier, detail = _liveness_tier(sp, cfg, card=card)
        if tier in ("stale", "missing"):
            notes.append(f"⚠ {detail}")
    return ("  " + "；".join(notes)) if notes else ""


def _probe_peer(c, cfg, peer: str, settle: float = 1.2) -> dict:
    """读对方的 retained card 与 status，判定三态。

    返回 {"state": "online"|"offline"|"dead", "card": {...} | None}

    · online  = status 主题说 online
    · offline = status 主题说 offline（Will 或优雅下线写的；TTL 内仍可见）
    · dead    = status 与 card 都读不到（TTL 过期后 broker 已清空）
    """
    found: dict = {}
    orig = c.on_message
    try:
        _validate_agent_id(str(peer))
    except ValueError as exc:
        print(f"⚠ 探测目标 id 非法：{exc}", file=sys.stderr)
        return {"state": "dead", "card": None}
    target_card = card_topic(cfg, peer)
    target_status = status_topic(cfg, peer)

    def on_msg(client, userdata, m):
        if callable(orig):
            try:
                orig(client, userdata, m)
            except Exception as exc:  # noqa: BLE001 — 不得吞原回调/杀探测
                print(f"⚠ 原 on_message 回调异常：{exc}", file=sys.stderr)
        payload = parse_object_payload(
            m.payload, topic=m.topic,
            on_error=lambda s: print(f"⚠ {s}", file=sys.stderr))
        if payload is None:
            return
        if m.topic == target_card:
            found["card"] = payload
        elif m.topic == target_status:
            found["status"] = payload

    c.on_message = guard_message_callback(
        on_msg, lambda s: print(f"⚠ {s}", file=sys.stderr))
    try:
        c.subscribe(target_card, qos=1)
        c.subscribe(target_status, qos=1)
        deadline = time.monotonic() + settle
        while time.monotonic() < deadline:
            time.sleep(0.05)
    finally:
        c.on_message = orig
        # 探测完即退订：paho 订阅不随函数返回消失，残留订阅会让迟到的 retained
        # card/status 报文混入调用方随后在同连接上装的应答收集器（request 假成功）
        try:
            c.unsubscribe(target_card)
            c.unsubscribe(target_status)
        except Exception:
            pass

    # 有卡但没 status：status 已过期而 card 还在（两者 TTL 相同，正常应同时消失；
    # 出现这种情况多半是旧版本留下的卡）⇒ 与 status 缺失同判 dead（_state_of 统一口径）
    return {"state": _state_of(found.get("status")), "card": found.get("card")}


def _send_target_elsewhere(cfg, peer_id: str) -> bool:
    """B4：目标在本 ns 无 card，但在别的 ns 有——跨房间投递不存在，报错并返回 True。

    为什么需要这条：`_probe_peer` 只订阅本 ns 的 card/status，所以「别的项目里有
    这个 id」在本 ns 看来就是 dead；旧行为会静默发到本 ns 的 inbox topic，
    publish 成功、对方永远收不到（review B4 的「跨 namespace 发信黑洞」）。

    只在 dead 分支调用：对端在本 ns 有 card 时无需多扫一次。
    """
    cards, _ = _scan_spaces(cfg, settle=1.0)
    others = sorted(ns for (ns, who) in cards if who == peer_id and ns != cfg.namespace)
    if not others:
        return False
    where = "、".join(f"{ns}/{peer_id}" for ns in others)
    print(f"✗ 目标不在本项目 {cfg.namespace}：{peer_id} 存在于 {where}", file=sys.stderr)
    print("  （本 ns 没有该 id 的活跃名片；若你有残留 card，它也没有消费者）",
          file=sys.stderr)
    print("  ⇒ 没有跨房间投递：消息只在发信方 namespace 内寻址。",
          file=sys.stderr)
    print("  ⇒ 要联系对方，请让对端在本项目注册，或由本项目内席位代为转达。",
          file=sys.stderr)
    return True


def _resolve_inbox(cfg, peer_id: str, peer: dict | None) -> str | None:
    """从对方 card 取 endpoints.inbox：精确等于规则 inbox_topic 才接受，否则 None 回落。"""
    card = (peer or {}).get("card") or {}
    ep = (card.get("endpoints") or {}).get("inbox")
    if not isinstance(ep, str) or not ep.strip():
        return None
    ep = ep.strip()
    try:
        _validate_agent_id(str(peer_id))
    except ValueError:
        return None
    expected = inbox_topic(cfg, peer_id)
    if ep != expected:
        print(f"⚠ 对方 card 里的 endpoints.inbox 非规则 inbox 主题，已忽略：{ep}",
              file=sys.stderr)
        return None
    return expected


def print_project_roster(cards: dict, statuses: dict,
                         own_ns: str | None = None) -> None:
    """项目横幅：一次扫描结果的紧凑陈列表（stderr，不污染 stdout）。"""
    keys = set(cards) | set(statuses)
    if not keys:
        print("（broker 上没有现存项目/主体）", file=sys.stderr)
        return
    agg: dict = {}
    for (ns, who) in keys:
        e = agg.setdefault(ns, [0, 0])
        e[0] += 1
        if _state_of(statuses.get((ns, who))) == "online":
            e[1] += 1
    print("broker 现存项目：", file=sys.stderr)
    for ns in sorted(agg):
        total, online = agg[ns]
        mark = "  ← 我在这里" if ns == own_ns else ""
        print(f"  {ns}  {total} 个主体（{online} 在线）{mark}", file=sys.stderr)


def print_space_roster(cards: dict, statuses: dict,
                       own_ns: str | None = None) -> None:
    """批10 T4（R-4）：pull 挂起横幅专用精简指示——只报「有哪些 space」+
    「我在哪里」，不打 per-ns 席位数明细（人裁裁定：落盘收信场景去噪，
    运维明细面走 peers/reconcile）。stderr，不污染 stdout。"""
    keys = set(cards) | set(statuses)
    if not keys:
        print("（broker 上没有现存 space）", file=sys.stderr)
        return
    nss = sorted({ns for (ns, _who) in keys})
    print("broker 现存 space：", file=sys.stderr)
    for ns in nss:
        mark = "  ← 我在这里" if ns == own_ns else ""
        print(f"  {ns}{mark}", file=sys.stderr)


def _scan_spaces(cfg, settle: float) -> tuple[dict, dict]:
    """跨 space 全景扫描：返回 (cards, statuses)，键 = (namespace, agent_id)。

    一次连接、有界深度（1-3 级 namespace）的通配订阅，收齐 broker 上
    所有房间的 retained card/status。
    这是 `peers` 全景视图与「注册向导 space 列表」共用的探测原语。
    """
    cards: dict = {}
    statuses: dict = {}
    c = _connect(cfg)
    iid = resolve_instance_id(cfg)

    def on_msg(client, userdata, m):
        payload = parse_object_payload(
            m.payload, topic=m.topic,
            on_error=lambda s: print(f"⚠ {s}", file=sys.stderr))
        if payload is None:
            return
        parsed = parse_business_topic(m.topic)
        if parsed is None:
            return
        inst, ns, parts = parsed
        if inst != iid or parts[0] != "agents" or parts[2] not in ("card", "status"):
            return
        book = cards if parts[2] == "card" else statuses
        book[(ns, parts[1])] = payload

    c.on_message = guard_message_callback(
        on_msg, lambda s: print(f"⚠ {s}", file=sys.stderr))
    try:
        if not _wait_connected(c):
            print("连接失败", file=sys.stderr)
            raise SystemExit(3)
        c.subscribe(any_ns_wildcard(iid, "agents/+/card"), qos=1)
        c.subscribe(any_ns_wildcard(iid, "agents/+/status"), qos=1)
        deadline = time.monotonic() + settle
        while time.monotonic() < deadline:
            time.sleep(0.1)
    finally:
        c.loop_stop()
        c.disconnect()
    return cards, statuses


def _probe_namespace(cfg, namespace: str, settle: float = 1.5) -> dict:
    """一次连接收齐某个 namespace 下所有 agent 的 status。

    ⭐ 批量而非逐个：N 个配置各探一次 = N × 1.5s；批量只需 1 次。
    返回 {agent_id: status_payload}
    """
    found: dict[str, dict] = {}
    c = _connect(cfg)
    iid = resolve_instance_id(cfg)
    want_ns = validate_ns(namespace)

    def on_msg(client, userdata, m):
        payload = parse_object_payload(
            m.payload, topic=m.topic,
            on_error=lambda s: print(f"⚠ {s}", file=sys.stderr))
        if payload is None:
            return
        parsed = parse_business_topic(m.topic)
        if parsed is None:
            return
        inst, ns, parts = parsed
        if inst == iid and ns == want_ns and parts[0] == "agents" and parts[2] == "status":
            found[parts[1]] = payload

    c.on_message = guard_message_callback(
        on_msg, lambda s: print(f"⚠ {s}", file=sys.stderr))
    try:
        if not _wait_connected(c):
            return {}
        c.subscribe(wildcard_topic(iid, want_ns, "agents/+/status"), qos=1)
        time.sleep(settle)
    finally:
        c.loop_stop()
        c.disconnect()
    return found


def _known_bundle_agents_dirs() -> list:
    """找出「本机可能存有 legacy 身份的 agents/ 目录」——覆盖多 bundle 分家（C1）。

    为什么要扫多份：C8 之前身份随 bundle 存放，同一台机器上常见同时存在
    用户级 bundle（~/.zcode/skills/.../scripts/agents）与项目级 bundle
    （<repo>/.agents/skills/.../scripts/agents）。只扫自己那一份，本地视图
    （原 `list`，v0.3.7 起 `peers --local`）
    就会漏掉另一半——这正是 C1「两 bundle 身份库分家互不可见」的症状。

    探测方式：优先本脚本目录（分发态=scripts/；源码态=code/，此处 agents/
    不存在属预期——分支仅对分发态生效），再向上最多 6 层找
    `.agents/skills/*/scripts/agents`（项目级），外加用户级 skills 根下的同名结构。
    找不到就算了，不报错。
    """
    from pathlib import Path
    out: list[Path] = []
    here = Path(__file__).resolve().parent          # 分发态=scripts/；源码态=code/
    # 自己那份
    if (here / "agents").is_dir():
        out.append(here / "agents")
    # 项目级 bundle：向上找 .agents/skills/*/scripts
    for parent in list(here.parents)[:6]:
        base = parent / ".agents" / "skills"
        if base.is_dir():
            out += sorted(base.glob("*/scripts/agents"))
    # 用户级 bundle：~/.zcode/skills/*/scripts
    user_skills = Path.home() / ".zcode" / "skills"
    if user_skills.is_dir():
        out += sorted(user_skills.glob("*/scripts/agents"))
    seen, uniq = set(), []
    for d in out:
        rp = d.resolve()
        if d.is_dir() and rp not in seen:
            seen.add(rp)
            uniq.append(d)
    return uniq


def _probe_namespace_lenient(cfg, namespace: str, settle: float = 1.5,
                             *, down: list | None = None) -> dict:
    """v0.3.6 T6-c：`peers --local` 的宽松探测——broker 不可达不改变退出码。

    与 _probe_namespace 的区别只有两处：
      ① _connect 失败抛 SystemExit(3) 被这里吸收为「down 标记 + 空结果」⇒
         本地枚举照常出表（行标 missing），rc 0——spec 钉死的「最常见故障态
         不破零破坏承诺」：本地身份库视图不该被隧道断了绑架；
      ② 槽⑤ P3-4（主裁处置令）：**双段 stderr 去重为一段**——_connect 自带的
         「✗ 连不上 broker…」排障块在 lenient 路径下被吞进缓冲（探测失败的
         唯一呈报 = cmd_peers_local 尾部那行「探测失败」说明，契约文案）；
         且 down 非空后同 broker 不再重试（结果可预知，省 N×settle 等待）。
    """
    if down:
        return {}
    import contextlib
    import io
    try:
        buf = io.StringIO()
        with contextlib.redirect_stderr(buf):
            return _probe_namespace(cfg, namespace, settle)
    except SystemExit as exc:
        if exc.code == 3:
            if down is not None:
                down.append(namespace)
            return {}
        raise


def _add_broker_flags(p: argparse.ArgumentParser) -> None:
    """B1：给业务子命令挂地址 flag（工单 A 落地）+ 批31 T2 的 --url/--profile。

    语义：**flag 优先于 toml**；只给 --host 或 --port 时另一个回落 toml
    [broker]；--url / --profile 是「整源切换」（会清除另外两类连接源，不改 toml）。
    覆盖点在 main() 单点注入 cfg——所有命令都经 args.func(cfg, args) 消费同一个
    cfg，一处生效全路（pull 的连接/横幅/占用探测同理）。⚠️ 边界（主裁裁：
    本批不修）：flag 换 broker **不改变本地收件箱落点**——data_dir 只由 ns+id
    派生（common.resolve_home），跨 broker 共用同一 inbox.db 是已知形态。
    """
    p.add_argument("--host", default=None, metavar="HOST",
                   help="broker 地址（单次覆盖 toml [broker].host；缺省用 toml）")
    p.add_argument("--port", type=int, default=None, metavar="PORT",
                   help="broker 端口（单次覆盖 toml [broker].port；缺省用 toml）")
    p.add_argument("--url", default=None, metavar="URL",
                   help="broker URL（tcp:// / ws:// / wss://；与 --host/--port 互斥）")
    p.add_argument("--profile", default=None, metavar="NAME",
                   help="环境区 profile 名（整源切换；与 --host/--port/--url 互斥）")


def _apply_broker_flags(cfg, args) -> None:
    """main() 单点覆盖 + 跨层整源切换；无一给定则 toml 原样（零回归）。

    · --host/--port：清除 broker_url/broker_profile（回到 TCP 直配源）
    · --url：清除 host/port/profile，按 URL 重解析
    · --profile：清除 url/host/port，交给 resolve_connection 解析环境区
    """
    host = getattr(args, "host", None)
    port = getattr(args, "port", None)
    url = str(getattr(args, "url", None) or "").strip()
    profile = str(getattr(args, "profile", None) or "").strip()
    if url and (host is not None or port is not None):
        print("✗ --url 与 --host/--port 互斥（整源切换，不能混写）", file=sys.stderr)
        raise SystemExit(2)
    if profile and (url or host is not None or port is not None):
        print("✗ --profile 与 --url/--host/--port 互斥（整源切换，不能混写）",
              file=sys.stderr)
        raise SystemExit(2)
    if url:
        cfg.broker_url = url
        cfg.broker_profile = ""
        cfg.host, cfg.port = DEFAULT_HOST, DEFAULT_PORT
        cfg._broker_explicit_tcp = False
        cfg.broker_source = "cli"
    elif profile:
        cfg.broker_profile = profile
        cfg.broker_url = ""
        cfg.host, cfg.port = DEFAULT_HOST, DEFAULT_PORT
        cfg._broker_explicit_tcp = False
        cfg.broker_source = "cli"
    elif host is not None or port is not None:
        if host is not None:
            cfg.host = host
        if port is not None:
            cfg.port = port
        cfg.broker_url = ""
        cfg.broker_profile = ""
        cfg._broker_explicit_tcp = True
        cfg.broker_source = "cli"
    try:
        resolve_connection(cfg)
    except ValueError as exc:
        print(f"✗ 连接源解析失败：{exc}", file=sys.stderr)
        raise SystemExit(2) from None


def _config_paths(args) -> list:
    """收集要处理的身份配置：**全中心库** + 各 bundle 的 legacy 落点（R1 裁定 c 案）。

    C8 前这里按「一个目录」收集（--dir 或 -c 的父目录）；两级身份库下
    「一个目录」不再等于「一组身份」（同一目录下会有多个 ns 子目录），
    所以改为全库视角，用 --namespace 做过滤。--dir 已废弃。
    """
    from pathlib import Path

    ns_filter = getattr(args, "namespace", None)
    paths: list[Path] = []
    for p, _ns_slug, _who in iter_identities():
        if ns_filter:
            # 目录名是 slug（a2a_v1），要按原始 namespace 过滤就得读配置
            try:
                if load_config(str(p), mkdir=False,
                               resolve_broker=False).namespace != ns_filter:
                    continue
            except Exception:      # noqa: BLE001  无效配置也要能列出来（标 invalid）
                if slugify_for_path(ns_filter) != _ns_slug:
                    continue
        paths.append(p)
    legacy_found = 0
    for legacy in _known_bundle_agents_dirs():
        for p in sorted(legacy.glob("*.toml")):
            if p.name == "config.example.toml":
                continue
            if ns_filter:
                try:
                    if load_config(str(p), mkdir=False,
                               resolve_broker=False).namespace != ns_filter:
                        continue
                except Exception:  # noqa: BLE001
                    continue
            paths.append(p)
            legacy_found += 1
    if legacy_found:
        # v0.3.6 T6-a：legacy 从「兜底可用」改「发现即警告」——身份仍列入
        # （看得见才处置得了），但显式告知已退役、请 register 重建。
        # 与 confsel.discover/find_identity 同语义（三个枚举入口一致，不各说各话）。
        print(f"⚠ 发现 {legacy_found} 份 legacy 落点身份（bundle 的 agents/）："
              "legacy 已退役，不再自动可用——请 register 重建到全局身份库，"
              "或 unregister 清账。", file=sys.stderr)
    return sorted(set(paths))
