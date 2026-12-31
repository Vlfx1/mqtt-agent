"""批59 T2：WebUI 席位视图/统计（自 webui_delivery.py 抽离，守 800 行预算）。

`seat_view` / `_seat_on` / `ns_stats` / `archive_stale_seats` 统一由本模块承载；
`webui_delivery.DeliveryMixin` 仅做委托；节点标识统一走 `common_proto.resolve_machine`。
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from common_config import machine_id, now_iso
from bus_ops import classify_peer_liveness
from common_proto import resolve_machine
from node_identity import local_instance_id, seat_node_fields
from webui_pool import GATEWAY_ID, HUMAN_ID, _cfg_template


def _seat_is_live(v: dict) -> bool:
    """批32 T2（D-2=A）单一在线口径：online + 非幽灵 + 心跳 fresh。"""
    return bool(v and v.get("online") and not v.get("ghost")
                and v.get("liveness") == "fresh")


def seat_view(gw, ns: str, seat_id: str, *, mcp_map=None) -> dict:
    card = gw.archive.get_seat(ns, seat_id, "card")
    st = gw.archive.get_seat(ns, seat_id, "status")
    t = _cfg_template(ns, gw.args.broker_host, gw.args.broker_port)
    local = machine_id()
    rm = resolve_machine(card, st, local_machine_id=local)
    # 批32 T2（D-2=A）：跨机不再一刀切 unknown；统一由 bus_ops 单一 helper
    # 算 tier/ghost（同机双门 + 跨机不判死红线都收在 helper 里）。
    cls = classify_peer_liveness(
        st, t, card=card, local_mid=local,
        local_pid_ns=getattr(gw, "_local_pid_ns", None))
    online = cls["online"]
    # seat_view 的历史契约：无 status 行 = offline（不是 dead）；peers 侧仍用
    # helper 的 dead。keep :571 旧映射，仅把 online 的 tier 路径统一。
    liveness = cls["liveness"] if online else "offline"
    detail = cls["liveness_detail"]
    ghost = cls["ghost"]
    holder = str((st or {}).get("holder") or "")
    kind = ("human" if seat_id == HUMAN_ID else
            "gateway" if seat_id == GATEWAY_ID else "ai")
    residual = gw._residual_seat(ns, seat_id)
    nf = seat_node_fields(card, st, my_machine_id=local,
                          my_instance_id=(getattr(gw, "instance_id", None)
                                          or local_instance_id()))
    # 批68 P-3：映射表 name 为唯一真源；card.name 仅派生镜像。
    arch = getattr(gw, "archive", None)
    disp_name = None
    disp_space = None
    if arch is not None and callable(getattr(arch, "has_name_map_tables", None)):
        try:
            if arch.has_name_map_tables():
                disp_name = arch.display_seat(ns, seat_id)
                disp_space = arch.display_space(ns)
        except Exception:                     # noqa: BLE001
            disp_name = disp_space = None
    if not disp_name:
        disp_name = (card or {}).get("name") or seat_id
    if not disp_space:
        disp_space = ns
    bcast = bool(((card or {}).get("space_attrs") or {}).get("broadcast") is True)
    if mcp_map is not None:
        row = mcp_map.get((str(ns), str(seat_id)))
        if row is not None:
            bcast = bool(row.get("broadcast")) if isinstance(row, dict) else bool(row)
    else:
        try:
            if arch is not None and callable(getattr(arch, "mcp_agent_list", None)):
                for row in arch.mcp_agent_list():
                    if row["ns"] == ns and row["seat_id"] == seat_id:
                        bcast = bool(row["broadcast"])
                        break
        except Exception:                     # noqa: BLE001
            pass
    return {"id": seat_id, "space_id": ns, "space": disp_space, "kind": kind,
            "residual": residual,
            "name": disp_name,
            "broadcast": bcast,
            "machine": rm["machine"], "machine_local": nf["machine_local"],
            "instance_id": nf["instance_id"], "node_name": nf["node_name"],
            "connection_mode": nf["connection_mode"],
            "online": online, "ghost": ghost,
            "liveness": liveness, "liveness_detail": detail,
            "description": (card or {}).get("description") or "",
            "status": (st or {}).get("status") if st else None,
            "heartbeat_age_s": cls["heartbeat_age_s"],
            "holder": holder or None,
            "card": card}


def message_name_fields(gw, ns: str, msg: dict, origin_instance=None) -> dict:
    """给消息副本补 sender_name/to_name/from_ns_name；远端 origin 原样透传。"""
    out = dict(msg or {})
    orig = origin_instance if origin_instance is not None else out.get("origin_instance")
    raw_sender, raw_to = out.get("from"), out.get("to")
    raw_from_ns = out.get("from_ns")
    if orig:
        try:
            import webui_name_map as _nm
            local = str(getattr(gw, "instance_id", None) or "local")
            if not _nm.is_local_owner(orig, local):
                out["sender_name"], out["to_name"] = raw_sender, raw_to
                out["from_ns_name"] = raw_from_ns
                return out
        except Exception:                     # noqa: BLE001
            pass
    arch = getattr(gw, "archive", None)
    has_nm = False
    fn = getattr(arch, "has_name_map_tables", None)
    if callable(fn):
        try:
            has_nm = bool(fn())
        except Exception:                     # noqa: BLE001
            has_nm = False
    def _seat(space, seat):
        if not seat or not has_nm:
            return seat
        try:
            return arch.display_seat(str(space or ""), str(seat)) or seat
        except Exception:                     # noqa: BLE001
            return seat
    def _space(space):
        if not space or not has_nm:
            return space
        try:
            return arch.display_space(str(space)) or space
        except Exception:                     # noqa: BLE001
            return space
    cur_ns = str(out.get("ns") or ns or "")
    out["sender_name"] = _seat(str(raw_from_ns or cur_ns), raw_sender)
    out["to_name"] = _seat(cur_ns, raw_to)
    out["from_ns_name"] = _space(raw_from_ns)
    return out


def _seat_on(gw, ns: str, seat_id: str) -> bool:
    """席位当前在线态（A-2 边沿检测的预读口）：`_seat_is_live` 单一口径。"""
    return _seat_is_live(gw.seat_view(ns, seat_id))


def ns_stats(gw, ns: str) -> dict:
    # 通用口径：seats_online/seats_total 全部 card 席位同权，仅排除 residual。
    online = total = 0
    for seat_id, kind, _p in gw.archive.list_seats(ns):
        if kind != "card":
            continue
        if gw._residual_seat(ns, seat_id):
            continue
        total += 1
        if _seat_is_live(gw.seat_view(ns, seat_id)):
            online += 1
    unread = 0
    mirror_unread = 0
    m = gw.pool.get(gw.public_ns)
    if m and ns == gw.public_ns:
        try:
            unread = m.store.count_unread()
        except Exception:
            pass
    if ns == gw.public_ns:
        try:
            mirror_unread = gw.archive.mirror_unread(ns)
        except Exception:
            pass
    arch = getattr(gw, "archive", None)
    disp_sp = ns
    if arch is not None and callable(getattr(arch, "has_name_map_tables", None)):
        try:
            if arch.has_name_map_tables():
                disp_sp = arch.display_space(ns)
        except Exception:
            disp_sp = ns
    return {"ns": ns, "space_id": ns, "name": disp_sp,
            "seats_online": online, "seats_total": total,
            "is_public": ns == gw.public_ns,
            "unread": unread, "mirror_unread": mirror_unread}


def archive_stale_seats(gw, max_age_days: float | None = None, *, is_live=None) -> int:
    """批40 T2（R-2b / D-3=A）：失联超阈值的席位软归档，返回本次归档席位数。"""
    days = float(getattr(gw.args, "seat_archive_days", 7.0)
                 if max_age_days is None else max_age_days)
    if days <= 0:
        return 0
    live = is_live or (lambda ns, seat_id: _seat_is_live(gw.seat_view(ns, seat_id)))
    before = (datetime.now(timezone.utc).astimezone()
              - timedelta(days=days)).isoformat(timespec="seconds")
    n = 0
    for ns, seat_id, last_upd in gw.archive.stale_seat_candidates(before):
        if ((ns == gw.public_ns and seat_id in (HUMAN_ID, GATEWAY_ID))
                or gw._residual_seat(ns, seat_id)):
            continue
        if live(ns, seat_id):
            continue
        if gw.archive.archive_seat(ns, seat_id, last_upd, now_iso()):
            gw._log_event("seat_archived", ns,
                          {"seat_id": seat_id, "last_updated_at": last_upd})
            n += 1
    return n
