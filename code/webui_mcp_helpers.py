"""批 64 T2：WebUI MCP 工具层共享纯 helper（自 federation_router.py 拆出）。

只承载参数校验/错误映射/归档与审计上下文等无状态 helper；federation_router.py
保持零导入 `webui_mcp*`，本模块可单向依赖 actor/archive/router 核心。
"""
from __future__ import annotations

import json
import re

from datetime import datetime, timezone
from common_config import now_iso
from v2_contract import (ContractError, make_error_envelope,
                         make_mcp_tool_error)
from v2_addressing import AddressError, validate_ns, validate_room
from federation_config import DEFAULT_TRANSPORT_PRIORITY
from federation_router import FederationRouteError, FederationRouter
from webui_mcp_actor import _ToolErr
from webui_topic_helpers import local_instance_of
from webui_archive import McpStoreError

# ───────────────────────────── MCP 工具层共享纯 helper（自 webui_mcp_tools 抽离）
_DEFAULT_HINTS = {
    "invalid_args": "请检查参数类型、取值与必填项后重试（agent 为 <ns>/<seat>）",
    "semantic_conflict": "参数组合存在语义冲突，请按提示二选一后重试",
    "forbidden": "当前凭据/角色无此权限；请确认 space 可见性与 broadcast 登记",
    "not_found": "目标资源不存在或前缀未命中，请检查地址/msg_id 后重试",
    "ambiguous_target": "目标/前缀多命中，请提供更完整的消歧信息后重试",
    "invalid_ack_token": "bus_brief 调用即自动标读，无需传 ack_token",
    "unknown_tool": "未知工具；请使用 bus_send / bus_brief / bus_query / bus_doctor",
    "broker_unavailable": "MQTT broker 未连接或发布失败，请稍后重试",
    "internal_error": "服务端内部错误，请稍后重试",
}
_TOOL_LAYER_CODES = frozenset({
    "invalid_args", "semantic_conflict", "forbidden", "not_found",
    "ambiguous_target", "invalid_ack_token", "unknown_tool",
    "broker_unavailable", "internal_error",
})
_NODE_KEYS = ("instance_id", "node_name", "connection_mode", "machine_local")
_CLIENT_MSG_ID_RE = re.compile(r"[A-Za-z0-9._-]{1,128}\Z")


def _dumps(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def _tool_error(code: str, message: str, *, hint: str | None = None,
                details=None) -> tuple[dict, bool]:
    if code not in _TOOL_LAYER_CODES:
        code = "internal_error"
    return make_mcp_tool_error(code, message,
                               hint=hint or _DEFAULT_HINTS.get(code, ""),
                               details=details)


def _map_code(code: str) -> str:
    if code in _TOOL_LAYER_CODES:
        return code
    return {"ambiguous_msg_id": "ambiguous_target",
            "unknown_agent": "not_found", "invalid_agent": "invalid_args",
            "send_failed": "broker_unavailable", "reply_failed": "not_found",
            "csrf": "forbidden"}.get(code, "invalid_args")


def _map_store_code(code: str) -> str:
    if code in _TOOL_LAYER_CODES:
        return code
    return "ambiguous_target" if code == "ambiguous_msg_id" else "invalid_args"


def _store_tool_err(exc: McpStoreError) -> _ToolErr:
    code = _map_store_code(str(getattr(exc, "code", "invalid_args")))
    hint = getattr(exc, "hint", None)
    if not isinstance(hint, str) or not hint:
        hint = _store_hint(str(getattr(exc, "code", "")))
    details = getattr(exc, "details", None)
    if not isinstance(details, dict):
        cands = getattr(exc, "candidates", None)
        details = {"candidates": list(cands)} if cands is not None else {}
    extra = {k: v for k, v in details.items() if k != "hint"}
    if not hint and isinstance(details.get("hint"), str):
        hint = details["hint"]
    msg = getattr(exc, "message", None) or str(exc)
    return _ToolErr(code, str(msg), hint=hint, **extra)


def _store_hint(code: str) -> str:
    if code in ("ambiguous_msg_id", "ambiguous_target"):
        return "请给更长的 msg_id 前缀（8..32 位小写 hex）或完整 msg_id"
    if code == "invalid_ack_token":
        return _DEFAULT_HINTS["invalid_ack_token"]
    return _DEFAULT_HINTS["invalid_args"]


def _check_unknown(name: str, args: dict) -> None:
    if not isinstance(args, dict):
        raise _ToolErr("invalid_args", "arguments 必须是对象", hint="arguments 须为 JSON 对象")
    unknown = sorted(set(args) - set(_TOOL_PROPS[name]))
    if unknown:
        raise _ToolErr("invalid_args", f"未知参数：{unknown}",
                       hint=f"合法参数：{list(_TOOL_PROPS[name])}")


_TOOL_PROPS: dict[str, tuple[str, ...]] = {}


def set_tool_props(props: dict) -> None:
    """由 webui_mcp_tools 在导入时注入 4 工具属性键（防循环依赖）。"""
    _TOOL_PROPS.clear()
    _TOOL_PROPS.update({k: tuple(v) for k, v in props.items()})


def _bool(args: dict, key: str, default: bool) -> bool:
    v = args.get(key)
    if v is None:
        return default
    if not isinstance(v, bool):
        raise ContractError("invalid_args", f"`{key}` 必须是布尔值（收到 {type(v).__name__}）",
                            hint=f"{key} 只接受 true/false")
    return v


def _int(args: dict, key: str, default: int, lo: int, hi: int) -> int:
    v = args.get(key)
    if v is None:
        return default
    if isinstance(v, bool) or not isinstance(v, int) or not lo <= v <= hi:
        raise ContractError("invalid_args", f"`{key}` 必须是 {lo}..{hi} 的整数",
                            hint=f"{key} 取值范围 {lo}..{hi}")
    return v


def _room(raw) -> str:
    try:
        return validate_room("default" if raw is None else raw)
    except AddressError as exc:
        raise _ToolErr("invalid_args", f"非法 room：{exc.message}",
                       hint=exc.hint or "room 须匹配 ^[a-z0-9][a-z0-9._-]{0,31}$") from exc


def _target_ns(raw, *, default: str) -> str:
    if raw is None:
        return default
    try:
        return validate_ns(str(raw))
    except AddressError as exc:
        raise _ToolErr("invalid_args", f"非法 ns：{exc.message}", hint=exc.hint) from exc


def _peer_ns(raw):
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        raise _ToolErr("invalid_args", "peer_ns 必须是非空字符串",
                       hint="peer_ns 用 <ns> 或 `*` 表示全部可见 space")
    val = raw.strip()
    if val == "*":
        return val
    try:
        return validate_ns(val)
    except AddressError as exc:
        raise _ToolErr("invalid_args", f"非法 peer_ns：{exc.message}", hint=exc.hint) from exc


_SINCE_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SINCE_DT_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2})(:\d{2}(\.\d{1,6})?)?"
    r"(Z|[+-]\d{2}:\d{2})?$")
_SINCE_EXAMPLES = ("2026-12-03 / '2026-12-03 10:00' / "
                   "2026-12-03T10:00:00+08:00 / 2026-12-03T02:00:00Z")


def _parse_since_arg(raw: str) -> datetime:
    """`bus_query since` 严格时间解析 → UTC aware datetime（批66 自退役 inbox 模块内联解耦）。

    支持 ISO-8601（`T` 或空格分隔，可带 `Z`/`±HH:MM`）与纯日期 `YYYY-MM-DD`（本机时区零点）；
    无时区视为本机时区；非法/空串抛 ValueError。
    """
    s = str(raw or "").strip()
    if not s:
        raise ValueError("空串不是合法时间；合法示例：" + _SINCE_EXAMPLES)
    local_tz = datetime.now().astimezone().tzinfo
    if _SINCE_DATE_RE.fullmatch(s):
        try:
            d = datetime.strptime(s, "%Y-%m-%d")
        except ValueError:
            raise ValueError(
                "日期值非法（如月份/日期越界）；合法示例：" + _SINCE_EXAMPLES) from None
        return d.replace(tzinfo=local_tz).astimezone(timezone.utc)
    m = _SINCE_DT_RE.fullmatch(s)
    if not m:
        raise ValueError("不支持的格式；合法示例：" + _SINCE_EXAMPLES)
    date_s, hm, sec, _frac, off = m.groups()
    iso = f"{date_s}T{hm}{sec or ''}"
    if off == "Z":
        iso += "+00:00"
    elif off:
        iso += off
    try:
        dt = datetime.fromisoformat(iso)
    except ValueError:
        raise ValueError(
            "时间值非法（如月份/日期/时分越界）；合法示例：" + _SINCE_EXAMPLES) from None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=local_tz)
    return dt.astimezone(timezone.utc)


def _since_ts(raw):
    if raw is None:
        return None
    try:
        return _parse_since_arg(str(raw)).astimezone().isoformat(timespec="seconds")
    except ValueError as exc:
        raise _ToolErr("invalid_args", f"非法 since：{exc}",
                       hint="since 支持 ISO-8601 或相对量（如 30m / 2h）") from exc


def _node_fields(gw, ns: str, seat: str) -> dict:
    try:
        import webui_seat_view
        sv = webui_seat_view.seat_view(gw, ns, seat)
    except Exception:                         # noqa: BLE001 — T1 未合流/夹具桩
        return {}
    if not isinstance(sv, dict):
        return {}
    return {k: sv[k] for k in _NODE_KEYS if k in sv}


def _self_view(gw, ns: str, seat: str) -> dict:
    card = gw.archive.get_seat(ns, seat, "card") or {}
    out = {"id": seat, "namespace": ns, "worktree": card.get("worktree") or ""}
    out.update(_node_fields(gw, ns, seat))
    return out


def _seat_liveness(gw, ns: str, seat: str):
    from bus_ops import classify_peer_liveness
    card = gw.archive.get_seat(ns, seat, "card")
    status = gw.archive.get_seat(ns, seat, "status")
    from webui_topic_helpers import cfg_for
    cfg = cfg_for(gw, ns)
    v = classify_peer_liveness(status, cfg, card=card)
    age = v["heartbeat_age_s"]
    if age is not None:
        age = max(0, int(round(age)))
    online = bool(v["online"])
    state = ("online" if v["liveness"] == "fresh" else "stale") if online else "offline"
    return online, state, v["liveness_detail"], v["liveness"], age


def _overlay_compact_peers(peers: list, nodes: dict, actor_ns: str) -> list:
    out = []
    for p in peers:
        q = dict(p)
        key = (q.get("namespace") or actor_ns, q.get("id"))
        if key in nodes:
            q.update(nodes[key])
        out.append(q)
    return out


def _broker_ok(gw) -> bool:
    ev = getattr(gw, "connected", None)
    return bool(ev.is_set()) if hasattr(ev, "is_set") else bool(ev)


def _require_broker(gw) -> None:
    if not _broker_ok(gw):
        raise _ToolErr("broker_unavailable", "broker 未连接，写操作不可用",
                       hint=_DEFAULT_HINTS["broker_unavailable"])


def _publish(gw, topic: str, msg: dict) -> None:
    try:
        info = gw._client.publish(topic, _dumps(msg), qos=1)
        info.wait_for_publish(timeout=5)
    except Exception as exc:                  # noqa: BLE001
        raise _ToolErr("broker_unavailable", "publish 失败：broker 不可用",
                       hint=_DEFAULT_HINTS["broker_unavailable"]) from exc


def _sse_message(gw, msg: dict, ns: str, topic: str, via="inbox") -> None:
    hub = getattr(gw, "hub", None)
    if hub is None:
        return
    local = local_instance_of(gw)
    origin = str(msg.get("origin_instance") or local)
    hub.publish("message", {"instance_id": local, "origin_instance": origin,
        "ns": ns, "msg": {
        "msg_id": msg.get("id"), "ns": ns, "topic": topic, "via": via,
        "from": msg.get("from"), "to": msg.get("to"),
        "body": msg.get("body"), "reply_to": msg.get("reply_to"),
        "ts": msg.get("ts"), "received_at": now_iso(),
        "from_ns": msg.get("from_ns"), "origin_instance": origin}})


def _archive_private(gw, msg: dict, ns: str, topic: str) -> None:
    if gw.archive.add_message(msg, ns=ns, topic=topic, direction="inbox",
                              from_ns=msg.get("from_ns")):
        _sse_message(gw, msg, ns, topic)


def _archive_group(gw, msg: dict, ns: str, room: str) -> None:
    is_new, row = gw.archive.add_group_message(msg, ns=ns, room=room)
    hub = getattr(gw, "hub", None) if is_new else None
    if hub is not None and row is not None:
        local = local_instance_of(gw)
        origin = str(row.get("origin_instance")
                     or msg.get("origin_instance") or local)
        hub.publish("group_message", {"instance_id": local,
            "origin_instance": origin, "ns": ns, "room": room, "msg": row})


def emit_read_sync(gw, ns: str, seat: str, pairs) -> int:
    from webui_wake_read_sync import emit_read_sync as _emit
    return _emit(gw, ns, seat, pairs)


def _cloud_hint(gw) -> str | None:
    if not _broker_ok(gw):
        return "broker 未连接：只读结果来自归档库，写操作不可用"
    return None


def _fail_item(addr: dict, code: str, message: str, hint: str | None = None) -> dict:
    return {"to": addr, "ok": False,
            "error": make_error_envelope(code, message,
                                         hint=hint or _DEFAULT_HINTS.get(code, ""))}


def _flush_outbox(gw, rows: list) -> None:
    for row in rows:
        gw.archive.mcp_outbox_add(
            row["msg_id"], instance=row["instance"], ns=row["ns"],
            seat_id=row["seat_id"], recipient=row["recipient"],
            kind=row["kind"], room=row["room"], sent_at=row["sent_at"])


def first_result_msg_id(payload: dict) -> str:
    results = payload.get("results") if isinstance(payload, dict) else None
    if isinstance(results, list) and results:
        first = results[0] or {}
        if isinstance(first, dict) and first.get("msg_id"):
            return str(first["msg_id"])
    if isinstance(payload, dict):
        return str(payload.get("msg_id") or "")
    return ""


def _federation_config_of(gw):
    cfg = getattr(gw, "federation_config", None)
    if cfg is None:
        cfg = getattr(gw, "federation_cfg", None)
    if cfg is None:
        fed = getattr(gw, "federation", None)
        if fed is not None and not isinstance(fed, (str, bytes)):
            cfg = getattr(fed, "config", None) or getattr(fed, "cfg", None)
    if isinstance(cfg, dict):
        from federation_config import load_federation_config
        iid = (getattr(gw, "instance_id", None) or cfg.get("instance_id")
               or local_instance_of(gw))
        cfg = load_federation_config(cfg, local_instance_id=str(iid))
    return cfg


def _federation_bridge_of(gw):
    for name in ("federation_bridge", "fed_bridge"):
        obj = getattr(gw, name, None)
        if obj is not None:
            return obj
    fed = getattr(gw, "federation", None)
    if fed is not None and callable(getattr(fed, "forward_outbound", None)):
        return fed
    if fed is not None:
        b = getattr(fed, "bridge", None)
        if b is not None:
            return b
    return None


def _federation_router_of(gw, cfg):
    router = getattr(gw, "federation_router", None)
    if router is not None:
        return router
    fed = getattr(gw, "federation", None)
    if fed is not None and callable(getattr(fed, "select_transport", None)):
        return fed
    if cfg is not None and getattr(cfg, "enabled", False):
        return FederationRouter(cfg)
    return None


def _federation_enabled(gw) -> bool:
    cfg = _federation_config_of(gw)
    return bool(cfg is not None and getattr(cfg, "enabled", False))


def _instance_for(gw=None) -> str:
    """本实例 id：联邦配置 > gw.instance_id > actor.local_instance()。"""
    cfg = _federation_config_of(gw) if gw is not None else None
    if cfg is not None and getattr(cfg, "enabled", False):
        iid = getattr(cfg, "instance_id", "")
        if isinstance(iid, str) and iid:
            return iid
    iid = getattr(gw, "instance_id", None) if gw is not None else None
    if isinstance(iid, str) and iid:
        try:
            from v2_addressing import validate_instance_id
            return validate_instance_id(iid)
        except AddressError:
            pass
    from webui_mcp_actor import local_instance
    return local_instance()



def audit_context(args, payload) -> dict:
    """给 webui_mcp 审计层：规范 actor `<ns>/<seat>`、bus_send msg_id 与 target 摘要。"""
    actor = ""
    raw = args.get("agent") if isinstance(args, dict) else None
    if isinstance(raw, str) and raw.strip():
        try:
            from v2_addressing import parse_agent_arg
            from webui_mcp_actor import local_instance
            a = parse_agent_arg(raw.strip(), local_instance=local_instance())
            actor = f"{a.ns}/{a.seat}"
        except Exception:                    # noqa: BLE001 — 失败前传原始串
            actor = raw.strip()[:96]
    msg_id, target = "", ""
    if isinstance(payload, dict):
        if isinstance(payload.get("results"), list) and payload["results"]:
            r0 = next((x for x in payload["results"] if isinstance(x, dict) and x.get("msg_id")),
                      payload["results"][0])
            if isinstance(r0, dict):
                msg_id = str(r0.get("msg_id") or "")
                to = r0.get("to")
                if isinstance(to, dict) and to.get("seat"):
                    ns = to.get("ns", "")
                    seat = to.get("seat", "")
                    inst = to.get("instance")
                    target = f"{inst}:{ns}/{seat}" if inst and inst != "local" else f"{ns}/{seat}"
        if not msg_id and payload.get("msg_id"):
            msg_id = str(payload["msg_id"])
        if not msg_id and payload.get("replied_to"):
            msg_id = str(payload["replied_to"])
    if not target:
        rm = (payload.get("room") if isinstance(payload, dict) else None) or \
            (args.get("room") if isinstance(args, dict) else None)
        target = f"room:{rm}" if rm not in (None, "") else ""
    if not target and isinstance(args, dict) and isinstance(args.get("to"), list) and args["to"]:
        target = str(args["to"][0])
    return {"actor": actor[:96], "msg_id": msg_id[:40], "target": target[:96]}


# ───────────────────────── 批68：MCP name↔id 翻译与三层投影 helper
def _nm_available(gw) -> bool:
    arch = getattr(gw, "archive", None)
    fn = getattr(arch, "has_name_map_tables", None)
    if not callable(fn):
        return False
    try:
        return bool(fn())
    except Exception:                         # noqa: BLE001
        return False


def _disp_space(gw, space_id: str, origin_instance=None) -> str:
    sid = str(space_id or "")
    if not sid:
        return sid
    import webui_name_map as _nm
    loc = _instance_for(gw)
    if origin_instance is not None and not _nm.is_local_owner(origin_instance, loc):
        return sid
    if not _nm_available(gw):
        return sid
    try:
        return gw.archive.display_space(sid)
    except Exception:                         # noqa: BLE001
        return sid


def _disp_seat(gw, space_id: str, seat_id: str, origin_instance=None) -> str:
    aid = str(seat_id or "")
    if not aid:
        return aid
    import webui_name_map as _nm
    loc = _instance_for(gw)
    if origin_instance is not None and not _nm.is_local_owner(origin_instance, loc):
        return aid
    if not _nm_available(gw):
        return aid
    try:
        return gw.archive.display_seat(str(space_id or ""), aid)
    except Exception:                         # noqa: BLE001
        return aid


def local_resolved_addr(actor, ns: str, seat: str):
    """用已解析不可变 `(ns, seat)` 构造本机 _ResolvedAddr（不经小写 validate_ns）。"""
    from webui_mcp_actor import _ResolvedAddr
    inst = getattr(actor, "instance", None) or _instance_for(None)
    return _ResolvedAddr(str(inst), str(ns), str(seat))


def format_missing_card_warning(gw, ns: str, seat: str) -> str:
    """无 card 投递警告，用最新展示名拼装（缺名回落实 ID）。"""
    return f"{_disp_space(gw, ns)}/{_disp_seat(gw, ns, seat)} 无 card（投递无法保证）"


def query_self_view(gw, ns: str, seat: str) -> dict:
    """`bus_query` 的 self 视图：不可变 id/namespace + 最新展示 name/space。"""
    return {"id": seat, "namespace": ns, "name": _disp_seat(gw, ns, seat),
            "space": _disp_space(gw, ns)}


def resolve_peer_ns_arg(gw, raw):
    """`bus_query(scope=seats)` 的 `peer_ns`：支持 `*` 或 `name_ci` → `space_id`。"""
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        raise _ToolErr("invalid_args", "peer_ns 必须是非空字符串",
                       hint="peer_ns 用 <ns> 或 `*` 表示全部可见 space")
    val = raw.strip()
    if val == "*":
        return val
    if _nm_available(gw):
        import webui_name_map as _nm
        row = gw.archive.resolve_space(val, prefer_id=False)
        if row is None:
            raise _ToolErr("not_found", f"Space 不存在：{val}", hint=_nm.NOT_FOUND_HINT)
        return row["space_id"]
    return _peer_ns(val)


def tri_state_from_view(view: dict) -> str:
    """批68 三态真值表：fresh→online，stale/unknown/missing/legacy→stale，offline/dead/ghost→offline。"""
    if view.get("ghost") or view.get("state") in ("offline", "dead"):
        return "offline"
    if view.get("liveness") == "fresh" and view.get("state") == "online":
        return "online"
    if view.get("liveness") in ("stale", "unknown", "missing", "legacy"):
        return "stale"
    return "offline"


def translate_brief_payload(gw, ns: str, seat: str, payload: dict,
                            peers_raw: list, federated: bool) -> dict:
    """投影 `bus_brief`：单机 `self` 2 键、`peers[i]` 3 键；联邦态仅增 `instance_id`。"""
    loc = _instance_for(gw)
    sp_name = _disp_space(gw, ns)
    st_name = _disp_seat(gw, ns, seat)
    self_out = {"name": st_name, "space": sp_name}
    if federated:
        self_out["instance_id"] = loc
    payload["self"] = self_out
    raw_list = list(peers_raw or [])
    by_key = {(str(p.get("namespace") or ns), str(p.get("id") or "")): p
              for p in raw_list if isinstance(p, dict) and p.get("id")}
    new_peers = []
    for idx, p_item in enumerate(payload.get("peers") or []):
        p = p_item if isinstance(p_item, dict) else {}
        raw_p = None
        if "id" in p or "namespace" in p:
            key = (str(p.get("namespace") or ns),
                   str(p.get("id") or p.get("name") or ""))
            raw_p = by_key.get(key)
        if raw_p is None and idx < len(raw_list):
            raw_p = raw_list[idx]
        raw_p = raw_p if isinstance(raw_p, dict) else p
        p_ns = raw_p.get("namespace") or ns
        p_id = raw_p.get("id") or p.get("name") or ""
        one = {
            "name": _disp_seat(gw, p_ns, p_id),
            "state": tri_state_from_view(raw_p),
            "heartbeat_age_s": raw_p.get("heartbeat_age_s"),
        }
        if federated:
            one["instance_id"] = raw_p.get("instance_id") or loc
        new_peers.append(one)
    payload["peers"] = new_peers
    unread = payload.get("unread") or {}
    if isinstance(unread.get("items"), list):
        for it in unread["items"]:
            if not isinstance(it, dict):
                continue
            orig = it.get("origin_instance")
            f_ns = it.get("from_ns") or ns
            if it.get("sender"):
                it["sender"] = _disp_seat(gw, f_ns, it["sender"], origin_instance=orig)
            if "from_ns" in it and it["from_ns"]:
                it["from_ns"] = _disp_space(gw, it["from_ns"], origin_instance=orig)
    return payload


def project_query_seats(gw, ns: str, peers_raw: list, federated: bool) -> list[dict]:
    """`bus_query(scope=seats)` 精确 9 键投影（联邦态增 `instance_id`）；`broadcast` 纯布尔。"""
    loc = _instance_for(gw)
    mcp_bcast: dict[tuple[str, str], bool] = {}
    try:
        for r in gw.archive.mcp_agent_list():
            mcp_bcast[(r["ns"], r["seat_id"])] = bool(r["broadcast"])
    except Exception:                         # noqa: BLE001
        pass
    out = []
    for p in peers_raw:
        p_ns = str(p.get("namespace") or ns)
        p_id = str(p.get("id") or "")
        card = None
        try:
            card = gw.archive.get_seat(p_ns, p_id, "card")
        except Exception:                     # noqa: BLE001
            card = None
        card = card if isinstance(card, dict) else {}
        if (p_ns, p_id) in mcp_bcast:
            bcast = mcp_bcast[(p_ns, p_id)]
        else:
            bcast = bool((card.get("space_attrs") or {}).get("broadcast") is True)
        if p_id == "human-user":
            kind = "human"
        elif p_id == "webui-gateway":
            kind = "gateway"
        else:
            kind = str(card.get("kind") or "ai")
            if kind not in ("ai", "human", "gateway"):
                kind = "ai"
        one = {
            "name": _disp_seat(gw, p_ns, p_id),
            "space": _disp_space(gw, p_ns),
            "description": str(card.get("description") or ""),
            "kind": kind,
            "state": tri_state_from_view(p),
            "heartbeat_age_s": p.get("heartbeat_age_s"),
            "broadcast": bcast,
            "id": p_id,
            "space_id": p_ns,
        }
        if federated:
            one["instance_id"] = str(p.get("instance_id") or loc)
        out.append(one)
    return out


def translate_query_messages(gw, ns: str, items: list) -> list[dict]:
    out = []
    for it in items:
        q = dict(it)
        orig = q.get("origin_instance")
        f_ns = str(q.get("from_ns") or ns)
        if q.get("sender"):
            q["sender"] = _disp_seat(gw, f_ns, q["sender"], origin_instance=orig)
        if q.get("from_ns"):
            q["from_ns"] = _disp_space(gw, f_ns, origin_instance=orig)
        if q.get("to"):
            q["to"] = _disp_seat(gw, ns, q["to"])
        out.append(q)
    return out


def translate_query_group(gw, ns: str, items: list) -> list[dict]:
    out = []
    for it in items:
        q = dict(it)
        orig = q.get("origin_instance")
        f_ns = str(q.get("from_ns") or ns)
        if q.get("sender"):
            q["sender"] = _disp_seat(gw, f_ns, q["sender"], origin_instance=orig)
        if q.get("from_ns"):
            q["from_ns"] = _disp_space(gw, f_ns, origin_instance=orig)
        if isinstance(q.get("mentions"), list):
            q["mentions"] = [
                _disp_seat(gw, ns, m, origin_instance=orig) if isinstance(m, str) else m
                for m in q["mentions"]
            ]
        out.append(q)
    return out


def translate_query_outbox(gw, items: list) -> list[dict]:
    loc = _instance_for(gw)
    import webui_name_map as _nm
    out = []
    for it in items:
        r_inst = it.get("recipient_instance")
        r_ns = it.get("recipient_ns")
        r_seat = it.get("recipient_seat")
        rec = str(it.get("recipient") or "")
        if r_ns and r_seat and not rec.startswith("group:"):
            if r_inst and not _nm.is_local_owner(r_inst, loc):
                rec = f"{r_inst}:{r_ns}/{r_seat}"
            else:
                rec = f"{_disp_space(gw, r_ns)}/{_disp_seat(gw, r_ns, r_seat)}"
        elif rec and "/" in rec and not rec.startswith("group:") and ":" not in rec:
            sp_id, st_id = rec.rsplit("/", 1)
            rec = f"{_disp_space(gw, sp_id)}/{_disp_seat(gw, sp_id, st_id)}"
        out.append({
            "msg_id": it.get("msg_id"),
            "recipient": rec,
            "sent_at": it.get("sent_at"),
            "confirmed_at": it.get("confirmed_at"),
            "replied_at": it.get("replied_at"),
            "reply_msg_id": it.get("reply_msg_id"),
            "settle_at": it.get("settle_at"),
            "room": it.get("room"),
            "recipient_instance": r_inst,
        })
    return out


def translate_send_payload(gw, payload: dict) -> dict:
    """将 `bus_send` 出口 `results[].to` 翻译为最新 name（跨实例原样透传；兼容幂等缓存重放）。"""
    if not isinstance(payload, dict):
        return payload
    results = payload.get("results")
    if not isinstance(results, list):
        return payload
    loc = _instance_for(gw)
    import webui_name_map as _nm
    new_results = []
    for r in results:
        if not isinstance(r, dict) or not isinstance(r.get("to"), dict):
            new_results.append(r)
            continue
        to = dict(r["to"])
        inst = to.get("instance")
        ns = str(to.get("ns") or "")
        seat = str(to.get("seat") or "")
        if _nm.is_local_owner(inst, loc) and ns and seat:
            to["ns"] = _disp_space(gw, ns)
            to["seat"] = _disp_seat(gw, ns, seat)
        new_results.append(dict(r, to=to))
    return dict(payload, results=new_results)


def translate_doctor_payload(gw, ns: str, seat: str, out: dict) -> dict:
    """`bus_doctor` 保留 `seat.liveness`，补齐运维诊断字段与最新 `name`/`space`。"""
    sp_name = _disp_space(gw, ns)
    st_name = _disp_seat(gw, ns, seat)
    out["self"] = {"id": seat, "namespace": ns, "name": st_name, "space": sp_name}
    sv = {}
    try:
        import webui_seat_view
        cand = webui_seat_view.seat_view(gw, ns, seat)
        if isinstance(cand, dict):
            sv = cand
    except Exception:                         # noqa: BLE001
        sv = {}
    seat_sec = dict(out.get("seat") or {})
    lease_id = str(seat_sec.get("lease_id") or "")
    if not lease_id:
        hub = getattr(gw, "wake", None)
        owner = getattr(hub, "_seat_owner", None)
        if isinstance(owner, dict):
            lock = getattr(hub, "_lock", None)
            try:
                if lock is not None:
                    with lock:
                        lease_id = str(owner.get((ns, seat)) or "")
                else:
                    lease_id = str(owner.get((ns, seat)) or "")
            except Exception:                 # noqa: BLE001
                lease_id = ""
    seat_sec.update({
        "agent": f"{sp_name}/{st_name}",
        "space_id": ns,
        "seat_id": seat,
        "holder": sv.get("holder") or "",
        "lease_id": lease_id,
        "connection_mode": sv.get("connection_mode") or "",
        "instance_id": sv.get("instance_id") or _instance_for(gw),
        "node_name": sv.get("node_name") or "",
    })
    out["seat"] = seat_sec
    return out


__all__ = [
    "_DEFAULT_HINTS", "_TOOL_LAYER_CODES", "_NODE_KEYS", "_CLIENT_MSG_ID_RE",
    "_dumps", "_tool_error", "_map_code", "_map_store_code", "_store_tool_err",
    "_store_hint", "_check_unknown", "set_tool_props", "_bool", "_int", "_room",
    "_target_ns", "_peer_ns", "_since_ts", "_node_fields", "_self_view",
    "_seat_liveness", "_overlay_compact_peers", "_broker_ok", "_require_broker",
    "_publish", "_sse_message", "_archive_private", "_archive_group",
    "emit_read_sync", "_cloud_hint", "_fail_item", "_flush_outbox", "first_result_msg_id",
    "_federation_config_of", "_federation_bridge_of", "_federation_router_of",
    "_federation_enabled", "_instance_for", "audit_context",
    "local_resolved_addr", "format_missing_card_warning",
    "query_self_view", "resolve_peer_ns_arg", "tri_state_from_view", "translate_brief_payload",
    "project_query_seats", "translate_query_messages", "translate_query_group",
    "translate_query_outbox", "translate_send_payload", "translate_doctor_payload",
]
