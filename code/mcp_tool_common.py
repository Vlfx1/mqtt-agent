"""批 60 MCP 工具共享内核（批 67 净化）：裁剪/预算/peer 投影/固定精简 brief 流水线。

零旧栈倒挂：只依赖 stdlib + `common_proto`（严禁 `import v2_*`）；`ToolError` 在此单源定义。
"""
from __future__ import annotations

import hashlib
import json

from common_proto import classify_peer_liveness, resolve_machine

_UTF16_BUDGET = 30000


def _j(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


class ToolError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code, self.message = code, message


def _units(obj) -> int:
    return len(_j(obj).encode("utf-16-le")) // 2


def _fingerprint(items, group_items, room) -> str:
    payload = {"room": room,
               "private": [i["id"] for i in items],
               "group": [i["seq"] for i in group_items]}
    return hashlib.sha256(_j(payload).encode("utf-8")).hexdigest()[:16]


def _trim(result: dict, budget: int = _UTF16_BUDGET) -> bool:
    """按总 JSON UTF-16 单元裁剪；优先丢尾部 item，再截单条正文。"""
    truncated = False
    while _units(result) > budget:
        changed = False
        for key in ("group", "unread"):
            sec = result[key].get("items") or []
            if len(sec) > 1:
                sec.pop()
                result[key]["omitted"] = int(result[key].get("omitted") or 0) + 1
                truncated = changed = True
                break
        if changed:
            continue
        if len(result["peers"]) > 1:
            result["peers"].pop()
            truncated = True
            continue
        cands = (result["group"].get("items") or []) + (result["unread"].get("items") or [])
        if not cands:
            break
        over = _units(result) - budget
        body_item = max(cands, key=lambda x: len(str(x.get("body") or "")))
        body = str(body_item.get("body") or "")
        keep = max(0, len(body) - over - 2)
        if keep >= len(body):
            break
        body_item["body"] = body[:keep] + "…"
        truncated = True
    return truncated


def _int_arg(args, key: str, default: int, lo: int, hi: int) -> int:
    val = args.get(key, default)
    if isinstance(val, bool) or not isinstance(val, int) or not lo <= val <= hi:
        raise ToolError("invalid_args", f"{key} 必须是 {lo}..{hi} 的整数")
    return val


def _bool_arg(args, key: str, default: bool) -> bool:
    """严格 bool：显式传了就必须是 bool（`bool("false")` 为 True 会反转静默语义）。"""
    if key not in args or args.get(key) is None:
        return default
    v = args.get(key)
    if not isinstance(v, bool):
        raise ToolError("invalid_args",
                        f"`{key}` 必须是布尔值（收到 {type(v).__name__}）")
    return v


def _tri_state(view: dict) -> str:
    """批68 三态真值表：fresh→online，stale/unknown/missing/legacy→stale，offline/dead/ghost→offline。"""
    if view.get("ghost") or view.get("state") in ("offline", "dead"):
        return "offline"
    if view.get("liveness") == "fresh" and view.get("state") == "online":
        return "online"
    if view.get("liveness") in ("stale", "unknown", "missing", "legacy"):
        return "stale"
    return "offline"


def _compact_peer(view: dict, namespace: str) -> dict:
    """compact 模式的 peer 投影（批68）：严格 3 键 `{name, state, heartbeat_age_s}`。"""
    _ = namespace
    return {
        "name": view.get("name") or view["id"],
        "state": _tri_state(view),
        "heartbeat_age_s": view["heartbeat_age_s"],
    }


def _compact_unread(sec: dict, namespace: str) -> dict:
    """compact 模式的未读投影：省同 ns 的 from_ns 与空 reply_to，正文必留。"""
    items = []
    for it in sec["items"]:
        one = {"id": it["id"], "ts": it["ts"], "sender": it["sender"]}
        if it.get("from_ns") != namespace:
            one["from_ns"] = it.get("from_ns")
        if it.get("reply_to") is not None:
            one["reply_to"] = it["reply_to"]
        one["body"] = it["body"]
        items.append(one)
    return {"count": sec["count"], "omitted": sec["omitted"], "items": items}


def _compact_group(sec: dict) -> dict:
    """compact 模式的群项投影：空 mentions / false mention_all 省略。"""
    items = []
    for it in sec["items"]:
        one = {"seq": it["seq"], "id": it["id"], "ts": it["ts"],
               "sender": it["sender"], "from_ns": it["from_ns"]}
        if it.get("mentions"):
            one["mentions"] = it["mentions"]
        if it.get("mention_all"):
            one["mention_all"] = True
        one["body"] = it["body"]
        items.append(one)
    return {"room": sec["room"], "cursor": sec["cursor"],
            "omitted": sec["omitted"], "items": items}


def _peer_view(cfg, key, card, status) -> dict:
    """判活单一真源 + 实时节点 machine（status 优先），精确 8 键不变。"""
    v = classify_peer_liveness(status, cfg, card=card)
    age = v["heartbeat_age_s"]
    if age is not None:
        age = max(0, int(round(age)))
    return {"id": key[1], "namespace": key[0], "state": v["state"],
            "liveness": v["liveness"], "ghost": v["ghost"],
            "heartbeat_age_s": age,
            "machine": resolve_machine(card, status)["machine"] or "",
            "worktree": (card or {}).get("worktree") or ""}


def brief_payload(args=None, *, namespace, self_view, daemon_view, peers, unread,
                  group, broker_ok, hint, extra=None) -> dict:
    """固定精简投影流水线（投影→裁剪→指纹），本地/云端共用；不再签发/消费 ack_token。"""
    _ = args
    room = group["room"]
    self_compact = {
        "name": self_view.get("name") or self_view["id"],
        "space": self_view.get("space") or self_view["namespace"],
    }
    daemon_compact = {"state": daemon_view.get("state")}
    if daemon_view.get("source"):
        daemon_compact["source"] = daemon_view["source"]
    if daemon_view.get("state") != "online":
        daemon_compact["detail"] = daemon_view.get("detail")
    g_sec = {
        "room": room,
        "cursor": int(group["cursor"]),
        "omitted": int(group.get("omitted") or 0),
        "items": list(group.get("items") or []),
    }
    out = {
        "ok": True, "broker_ok": bool(broker_ok),
        "self": self_compact, "daemon": daemon_compact,
        "peers": [_compact_peer(p, namespace) for p in peers],
        "unread": _compact_unread(unread, namespace),
        "group": _compact_group(g_sec),
        "unread_fingerprint": "",
    }
    if hint:
        out["repair_hint"] = hint
    if extra:
        out.update(extra)
    truncated = _trim(out, _UTF16_BUDGET - 400)
    if truncated:
        out["truncated_utf16"] = True
    if _units(out) > _UTF16_BUDGET:
        if _trim(out, _UTF16_BUDGET - 50):
            out["truncated_utf16"] = True
    out["unread_fingerprint"] = _fingerprint(
        out["unread"].get("items") or [], out["group"].get("items") or [], room)
    for sec in (out["unread"], out["group"]):
        if not sec.get("items"):
            sec.pop("items", None)
        if int(sec.get("omitted") or 0) == 0:
            sec.pop("omitted", None)
    return out


__all__ = [
    "ToolError",
    "_UTF16_BUDGET",
    "_bool_arg",
    "_compact_group",
    "_compact_peer",
    "_compact_unread",
    "_fingerprint",
    "_int_arg",
    "_peer_view",
    "_trim",
    "_units",
    "brief_payload",
]
