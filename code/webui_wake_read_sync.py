"""批67 T1：SSE `read_sync` 瞬态控制帧纯函数与分发辅助（R-3 / D-4=A）。

契约（spec §三 T1 / P-3）：
  · `origin_instance` 归一与 SSE `message` 同式（空/`'local'` → `local_instance`）；
  · 载荷严格为 `{"ns", "seat", "items": [{"msg_id", "origin_instance"}, ...]}`，
    严禁含 `id`/`event_id`/`kind`；
  · 绝不写入 WakeHub backlog、绝不推进 SSE 游标；无活跃流/空列表静默跳过。
"""
from __future__ import annotations

from typing import Any, Iterable


def normalize_origin_instance(raw: Any, local_inst: str | None) -> str:
    """与 `_sse_message` 同式归一 `origin_instance`：空/`'local'` → `local_inst`。"""
    fallback = str(local_inst or "local").strip() or "local"
    val = str(raw or "").strip()
    if not val or val == "local":
        return fallback
    return val


def build_read_sync_payload(
    ns: str,
    seat: str,
    items: Iterable,
    *,
    local_instance: str = "local",
) -> dict | None:
    """构造无游标 `read_sync` 载荷（去重保序；无有效项返 None）。"""
    ns_s = str(ns or "").strip()
    seat_s = str(seat or "").strip()
    if not ns_s or not seat_s:
        return None
    norm: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for it in items or ():
        if isinstance(it, dict):
            mid = str(it.get("msg_id") or it.get("id") or "").strip()
            orig = normalize_origin_instance(it.get("origin_instance"), local_instance)
        elif isinstance(it, (tuple, list)) and len(it) == 2:
            mid = str(it[0] or "").strip()
            orig = normalize_origin_instance(it[1], local_instance)
        else:
            continue
        if not mid:
            continue
        key = (orig, mid)
        if key in seen:
            continue
        seen.add(key)
        norm.append({"msg_id": mid, "origin_instance": orig})
    if not norm:
        return None
    return {"ns": ns_s, "seat": seat_s, "items": norm}


def publish_read_sync(
    hub,
    ns: str,
    seat: str,
    pairs: Iterable,
    *,
    local_instance: str | None = None,
) -> int:
    """将 `read_sync` 瞬态帧推入目标 `(ns, seat)` 活跃 SSE 流的 `transient` 队列。"""
    if hub is None:
        return 0
    local_inst = str(local_instance or getattr(hub, "instance_id", None) or "local")
    payload = build_read_sync_payload(ns, seat, pairs, local_instance=local_inst)
    if payload is None:
        return 0
    fn = getattr(hub, "publish_transient", None)
    if not callable(fn):
        return 0
    return int(fn("read_sync", payload["ns"], payload["seat"], payload) or 0)


def emit_read_sync(gw, ns: str, seat: str, pairs: Iterable) -> int:
    """业务层安全封装：仅定向推 `gw.wake`（WakeHub），任何异常均不阻塞 DB 标读主路径。"""
    if not pairs:
        return 0
    hub = getattr(gw, "wake", None)
    if hub is None or not callable(getattr(hub, "publish_transient", None)):
        return 0
    local_inst = str(getattr(gw, "instance_id", None) or getattr(hub, "instance_id", None) or "local")
    if local_inst == "local":
        try:
            from webui_topic_helpers import local_instance_of
            local_inst = str(local_instance_of(gw) or "local")
        except Exception:                    # noqa: BLE001
            pass
    try:
        return publish_read_sync(hub, ns, seat, pairs, local_instance=local_inst)
    except Exception:                        # noqa: BLE001
        return 0


def enqueue_transient(hub, event: str, ns: str, seat: str, payload: dict) -> int:
    """持 `hub._cond` 按活跃态（流未关/未替/未释且 seat state==active）入队瞬态帧。"""
    n = 0
    for st in hub._streams.values():
        if st.closed or st.replaced or st.released:
            continue
        lease = hub._leases.get(st.lease_id)
        st_seat = lease.seats.get((ns, seat)) if lease is not None else None
        if st_seat is not None and st_seat.state == "active":
            st.transient.append((event, payload))
            n += 1
    if n:
        hub._cond.notify_all()
    return n


__all__ = [
    "build_read_sync_payload",
    "emit_read_sync",
    "enqueue_transient",
    "normalize_origin_instance",
    "publish_read_sync",
]
