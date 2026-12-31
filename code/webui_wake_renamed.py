"""批68 T1：WakeHub `renamed` 瞬态控制帧与租约席位展示名助手（D-4=A）。

契约（spec §三 T1）：
  · `renamed` 载荷仅含 `space_id`/`space_name`（席位改名时成对带 `seat_id`/`seat_name`），
    严禁含 `id`/`event_id`/`kind`；SSE 帧严禁写 `id:` 行（cursorless）。
  · 独立队列 `st.renamed_q`，绝不写入 `st.transient`（不占 `read_sync` 256 上限、
    不写 backlog、不推进游标）。
  · `/mcp/wake/lease` 席位输入同认 `seat_id@space_id` 与 `<space_name>/<seat_name>`
    （优先 `webui_name_map.resolve_seat(..., prefer_id=True)`，无表/未登记返回 None）。
"""
from __future__ import annotations

import collections
import json
from typing import Any

def _nonempty_str(val: Any) -> str:
    return val.strip() if isinstance(val, str) else ""


def build_renamed_payload(
    space_id: str,
    space_name: str,
    seat_id: str | None = None,
    seat_name: str | None = None,
) -> dict | None:
    """构造 `renamed` 载荷；必填缺失或席位字段不成对返回 None。"""
    sid, sname = _nonempty_str(space_id), _nonempty_str(space_name)
    if not sid or not sname:
        return None
    has_id, has_name = seat_id is not None, seat_name is not None
    if has_id != has_name:
        return None
    payload = {"space_id": sid, "space_name": sname}
    if has_id:
        aid, aname = _nonempty_str(seat_id), _nonempty_str(seat_name)
        if not aid or not aname:
            return None
        payload["seat_id"] = aid
        payload["seat_name"] = aname
    return payload


def format_renamed_sse(payload: dict) -> bytes:
    """格式化 cursorless `renamed` SSE 帧（严禁写 `id:` 行）。"""
    data = json.dumps(payload if isinstance(payload, dict) else {},
                      ensure_ascii=False, separators=(",", ":"))
    return f"event: renamed\ndata: {data}\n\n".encode("utf-8")


def enqueue_renamed(hub, space_id: str, payload: dict, *, seat_id: str | None = None) -> int:
    """持 `hub._cond` 将 `renamed` 载荷写入匹配活跃流的独立 `renamed_q`。"""
    sid = _nonempty_str(space_id)
    if hub is None or not sid or not isinstance(payload, dict):
        return 0
    cond = getattr(hub, "_cond", None)
    if cond is None:
        return 0
    n = 0
    with cond:
        for st in list(getattr(hub, "_streams", {}).values()):
            if st.closed or st.replaced or st.released:
                continue
            lease = hub._leases.get(getattr(st, "lease_id", None))
            if lease is None:
                continue
            seats = getattr(lease, "seats", None) or {}
            if seat_id is None:
                matched = any(
                    getattr(seat, "state", None) == "active"
                    and getattr(seat, "ns", None) == sid
                    for seat in seats.values()
                )
            else:
                seat = seats.get((sid, seat_id))
                matched = seat is not None and getattr(seat, "state", None) == "active"
            if not matched:
                continue
            dq = getattr(st, "renamed_q", None)
            if dq is None:
                st.renamed_q = collections.deque()
                dq = st.renamed_q
            dq.append(payload)
            n += 1
        if n > 0:
            cond.notify_all()
    return n


def publish_renamed(
    hub,
    space_id: str,
    space_name: str,
    *,
    seat_id: str | None = None,
    seat_name: str | None = None,
) -> int:
    """构造并扇出 `renamed` 帧到目标活跃 SSE 流。"""
    if hub is None:
        return 0
    payload = build_renamed_payload(
        space_id, space_name, seat_id=seat_id, seat_name=seat_name
    )
    if payload is None:
        return 0
    return enqueue_renamed(hub, payload["space_id"], payload, seat_id=seat_id)


def emit_renamed(
    gw,
    space_id: str,
    space_name: str,
    *,
    seat_id: str | None = None,
    seat_name: str | None = None,
) -> int:
    """业务层安全封装：仅推 `gw.wake`，异常吞掉返回 0，绝不阻塞主事务。"""
    hub = getattr(gw, "wake", None)
    if hub is None:
        return 0
    try:
        return publish_renamed(
            hub, space_id, space_name, seat_id=seat_id, seat_name=seat_name
        )
    except Exception:  # noqa: BLE001
        return 0


def _split_seat_input(raw: str) -> tuple[str, str] | None:
    s = str(raw or "").strip()
    if not s or any(ch.isspace() or ord(ch) < 32 for ch in s):
        return None
    if "@" in s:
        seat, ns = s.rsplit("@", 1)
        if "/" in seat:
            return None
    elif "/" in s:
        ns, seat = s.rsplit("/", 1)
    else:
        return None
    if (not ns or not seat or ns.startswith("/") or ns.endswith("/")
            or seat.startswith("/") or seat.endswith("/")
            or "@" in ns or "@" in seat):
        return None
    return ns, seat


def _arch_db(arch):
    db = getattr(arch, "db", None)
    if db is not None:
        return db
    return arch if callable(getattr(arch, "execute", None)) else None


def _arch_inst(gw, arch):
    import webui_name_map as nm
    return nm.normalize_owner_instance(
        getattr(arch, "instance_id", None) or getattr(gw, "instance_id", None))


def _arch_has_nm(arch) -> bool:
    fn = getattr(arch, "has_name_map_tables", None)
    if callable(fn):
        return bool(fn())
    db = _arch_db(arch)
    if db is None:
        return False
    import webui_name_map as nm
    lock = getattr(arch, "_lock", None)
    if lock is not None:
        with lock:
            return bool(nm.has_name_map_tables(db))
    return bool(nm.has_name_map_tables(db))


def _arch_call(gw, arch, method: str, *args, **kwargs):
    fn = getattr(arch, method, None)
    if callable(fn):
        return fn(*args, **kwargs)
    db = _arch_db(arch)
    if db is None:
        return None
    import webui_name_map as nm
    fn = getattr(nm, method, None)
    if not callable(fn):
        return None
    inst = _arch_inst(gw, arch)
    lock = getattr(arch, "_lock", None)

    def _go():
        return fn(db, inst, *args, **kwargs)

    if lock is not None:
        with lock:
            return _go()
    return _go()


def resolve_wake_seat_input(gw, raw: str) -> tuple[str, str] | None:
    """解析 `seat@space` / `space/seat` → 不可变 `(space_id, seat_id)`；查不到/无表返回 None。"""
    parsed = _split_seat_input(raw)
    if parsed is None:
        return None
    ns_ref, seat_ref = parsed
    arch = getattr(gw, "archive", None)
    if arch is None:
        return None
    try:
        if not _arch_has_nm(arch):
            return None
        row = _arch_call(gw, arch, "resolve_seat", ns_ref, seat_ref, prefer_id=True)
        if row is None:
            return None
        return str(row["space_id"]), str(row["seat_id"])
    except Exception:  # noqa: BLE001
        return None


def build_lease_seat_item(gw, ns: str, seat: str, state: str) -> dict:
    """返回租约席位项（最新展示名取自 `gw.archive`，异常/缺表回落 ns/seat）。"""
    ns_s, seat_s = str(ns or ""), str(seat or "")
    space_name, seat_name = ns_s, seat_s
    arch = getattr(gw, "archive", None)
    if arch is not None:
        try:
            if _arch_has_nm(arch):
                space_name = _arch_call(gw, arch, "display_space", ns_s) or ns_s
                seat_name = _arch_call(gw, arch, "display_seat", ns_s, seat_s) or seat_s
        except Exception:  # noqa: BLE001
            space_name, seat_name = ns_s, seat_s
    return {"id": seat_s, "ns": ns_s, "seat_name": seat_name,
            "space_name": space_name, "state": state}

def display_name_for(gw, local_instance: str, ns: str, seat: str | None = None,
                     origin=None) -> str:
    """按本机映射表返回展示名；跨实例 `origin` 绝不拿本地表乱翻。"""
    ns_s = str(ns or "")
    target = str(seat if seat is not None else ns_s)
    if origin is not None:
        try:
            import webui_name_map as nm
            if not nm.is_local_owner(origin, local_instance):
                return target
        except Exception:  # noqa: BLE001
            return target
    arch = getattr(gw, "archive", None)
    if arch is not None:
        try:
            if _arch_has_nm(arch):
                if seat is not None:
                    return _arch_call(gw, arch, "display_seat", ns_s, target) or target
                return _arch_call(gw, arch, "display_space", ns_s) or target
        except Exception:  # noqa: BLE001
            pass
    return target


def resolve_mention_seat(gw, ns: str, mention: str) -> str:
    """群 `@mention` 解析：同 Space 优先不可变 ID，其次 `name_ci` → `seat_id`。"""
    txt = str(mention or "").strip()
    if not txt:
        return txt
    arch = getattr(gw, "archive", None)
    if arch is not None:
        try:
            if _arch_has_nm(arch):
                row = _arch_call(gw, arch, "resolve_seat_in_space",
                                 str(ns), txt, prefer_id=True)
                if row is not None:
                    return str(row["seat_id"])
        except Exception:  # noqa: BLE001
            pass
    return txt


def build_prompt_names(gw, local_instance: str, ns: str, seat: str,
                       from_id: str, from_ns, origin=None) -> tuple[str, str, str, str | None]:
    """返回 `(space_name, seat_name, from_name, from_space_name)` 供 prompt 渲染。"""
    f_ns = str(from_ns or ns)
    sp_n = display_name_for(gw, local_instance, ns)
    st_n = display_name_for(gw, local_instance, ns, seat)
    fr_n = display_name_for(gw, local_instance, f_ns, from_id, origin)
    fr_sp = display_name_for(gw, local_instance, f_ns, None, origin) if from_ns else None
    return sp_n, st_n, fr_n, fr_sp


__all__ = [
    "build_lease_seat_item",
    "build_prompt_names",
    "build_renamed_payload",
    "display_name_for",
    "emit_renamed",
    "enqueue_renamed",
    "format_renamed_sse",
    "publish_renamed",
    "resolve_mention_seat",
    "resolve_wake_seat_input",
]
