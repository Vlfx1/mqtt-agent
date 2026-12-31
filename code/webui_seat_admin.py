"""批48 T1：WebUI 席位 ID 运维（/api/admin/seats* 与 /api/seats*）。
写路径闸序：401（api.py 全局）→ 403 CSRF → 参数校验 → 保留席保护 → 审计 → SSE；
名片编辑严格 4 字段白名单 merge；已归档拒 409；发布 retained card 成功后才落库。
"""
from __future__ import annotations
import json
from types import SimpleNamespace
from urllib.parse import parse_qs
from common_config import _validate_agent_id, _validate_namespace, now_iso
from common_proto import card_topic, dumps
from common_proto import card_payload
from webui_pool import GATEWAY_ID, HUMAN_ID
from webui_auth import log
import webui_name_map as _nm
from webui_wake_renamed import emit_renamed

_EDIT_KEYS = ("name", "description")
_DELETED_CARD_KEYS = ("endpoints", "version", "mqtt_agent_version",
                      "capabilities", "worktree", "agent_id")
_CAPS_MAX, _CAP_LEN, _NAME_LEN, _WORKTREE_LEN, _DESC_LEN = 32, 64, 64, 256, 512

def _bad(detail): return 400, {"error": "invalid-args", "detail": detail}

def _nm_error(exc):
    if exc.code == "conflict":
        return 409, {"error": "semantic_conflict", "detail": exc.message,
                     "details": {"reason": "name_conflict"}}
    if exc.code == "reserved_name":
        return 403, {"error": "reserved_name", "detail": exc.message}
    return exc.status, {"error": exc.code, "detail": exc.message}

def _validate_ns_id(ns_raw, id_raw):
    try:
        return ((_validate_namespace(str(ns_raw or "")),
                 _validate_agent_id(str(id_raw or ""))), None)
    except ValueError as exc:
        return None, _bad(str(exc))

def _reserved(seat_id): return _nm.is_reserved_seat_name(seat_id)

def _broker_connected(gw):
    conn = getattr(gw, "connected", None)
    try: return bool(conn is not None and conn.is_set())
    except Exception: return False

def _safe_view(gw, ns, seat_id):
    try:
        view = gw.seat_view(ns, seat_id)
        return view if isinstance(view, dict) else {}
    except Exception: return {}

def _seat_live(view):
    return bool(view and view.get("online") and not view.get("ghost")
                and view.get("liveness") == "fresh")

def safe_seat_kind(gw, ns, seat_id, view=None):
    v = view if isinstance(view, dict) else _safe_view(gw, ns, seat_id)
    kind = v.get("kind") if isinstance(v, dict) else None
    return kind if kind in ("ai", "human", "gateway") else "ai"

def safe_publish_seat(gw, payload):
    try:
        hub = getattr(gw, "hub", None)
        if hub is not None: hub.publish("seat", payload)
    except Exception: pass

def _visible_spaces(gw):
    lock = getattr(gw, "_hidden_lock", None)
    try:
        if lock is not None:
            with lock: hidden = set(getattr(gw, "_hidden_ns", set()) or ())
        else: hidden = set(getattr(gw, "_hidden_ns", set()) or ())
    except Exception: hidden = set()
    try:
        known = set(getattr(gw, "_known_ns", set()) or ()) | set(getattr(gw, "pool", {}) or ())
    except Exception: known = set()
    return sorted(n for n in known if n not in hidden)

def _load_card(gw, ns, seat_id):
    try: card = gw.archive.get_seat(ns, seat_id, "card")
    except Exception: return None
    return card if isinstance(card, dict) else None

def _card_summary(card, seat_id, disp_name=None):
    c = card if isinstance(card, dict) else {}
    return {"name": disp_name or c.get("name") or seat_id,
            "description": c.get("description") or "",
            "machine": c.get("machine")}

def _mcp_map(gw):
    try: rows = gw.archive.mcp_agent_list()
    except Exception: rows = []
    return {(str(r.get("ns")), str(r.get("seat_id"))): r
            for r in (rows or []) if isinstance(r, dict)}

def _mcp_row(gw, ns, seat_id):
    return _mcp_map(gw).get((str(ns), str(seat_id)))

def _seat_item(gw, ns, seat_id, *, archived=False, archived_at=None,
               card=None, online=None, mcp_map=None):
    view = {} if archived else _safe_view(gw, ns, seat_id)
    if online is None: online = False if archived else _seat_live(view)
    row = (mcp_map or {}).get((ns, seat_id))
    disp_name = view.get("name") if isinstance(view, dict) else None
    if not disp_name and hasattr(gw, "archive") and _has_nm(gw):
        try: disp_name = gw.archive.display_seat(ns, seat_id)
        except Exception: disp_name = None
    return {"ns": ns, "space_id": ns, "id": seat_id,
            "name": disp_name or seat_id,
            "kind": safe_seat_kind(gw, ns, seat_id, None if archived else view),
            "online": bool(online), "archived": bool(archived),
            "archived_at": archived_at, "card": _card_summary(card, seat_id, disp_name),
            "mcp_registered": row is not None,
            "mcp_broadcast": bool(row.get("broadcast")) if row else False,
            "reserved": _reserved(seat_id)}

def seat_admin_list(gw, qs):
    raw_ns = (qs.get("ns", [None])[0] if qs else None) or ""
    if raw_ns:
        try: raw_ns = _validate_namespace(str(raw_ns))
        except ValueError as exc: return _bad(str(exc))
    visible = _visible_spaces(gw)
    if raw_ns:
        targets = [raw_ns] if raw_ns in visible else []
        spaces = [raw_ns] if raw_ns in visible else []
    else:
        targets = visible
        spaces = list(visible)
    archive = getattr(gw, "archive", None)
    if archive is None: return 200, {"ok": True, "spaces": spaces, "seats": []}
    mcp = _mcp_map(gw)
    seats = []
    for ns in targets:
        active, archived = {}, {}
        try:
            for sid, kind, payload in archive.list_seats(ns):
                sid = str(sid)
                if kind == "card":
                    try: parsed = json.loads(payload)
                    except (TypeError, ValueError): parsed = None
                    active[sid] = parsed if isinstance(parsed, dict) else None
                else: active.setdefault(sid, None)
        except Exception: active = {}
        try:
            for sid, at in archive.list_archived_seats(ns):
                archived[str(sid)] = str(at or "")
        except Exception: archived = {}
        seen = set()
        for sid, card in active.items():
            seen.add(sid)
            seats.append(_seat_item(gw, ns, sid, card=card, mcp_map=mcp))
        for sid, at in archived.items():
            if sid in seen: continue
            seen.add(sid)
            seats.append(_seat_item(gw, ns, sid, archived=True, archived_at=at or None,
                                    card=_load_card(gw, ns, sid), online=False, mcp_map=mcp))
        for (rns, rid) in mcp:
            if rns != ns or rid in seen: continue
            seen.add(rid)
            seats.append(_seat_item(gw, ns, rid, card=_load_card(gw, ns, rid),
                                    online=False, mcp_map=mcp))
    seats.sort(key=lambda s: (s["ns"], bool(s["archived"]), s["id"]))
    return 200, {"ok": True, "spaces": spaces, "seats": seats}

def _parse_text(obj, key, maxlen):
    if key not in obj: return True, None
    v = obj[key]
    if not isinstance(v, str) or len(v) > maxlen:
        return False, f"{key} 必须是不超过 {maxlen} 字的字符串"
    return True, v

def _parse_caps(obj):
    if "capabilities" not in obj: return True, None
    caps = obj["capabilities"]
    if not isinstance(caps, list) or len(caps) > _CAPS_MAX:
        return False, f"capabilities 必须是不超过 {_CAPS_MAX} 项的字符串数组"
    out = []
    for item in caps:
        if not isinstance(item, str) or len(item) > _CAP_LEN:
            return False, f"capabilities 每项必须是不超过 {_CAP_LEN} 字的字符串"
        out.append(item)
    return True, out

def _parse_card_fields(obj, *, create):
    fields = {}
    for key, maxlen in (("name", _NAME_LEN), ("worktree", _WORKTREE_LEN),
                        ("description", _DESC_LEN)):
        ok, val = _parse_text(obj, key, maxlen)
        if not ok: return None, _bad(val)
        if val is not None: fields[key] = val
    ok, caps = _parse_caps(obj)
    if not ok: return None, _bad(caps)
    if caps is not None: fields["capabilities"] = caps
    if create:
        return {"name": fields.get("name") or "",
                "worktree": fields.get("worktree", ""),
                "capabilities": fields.get("capabilities", []),
                "description": fields.get("description", "")}, None
    return fields, None

def _has_nm(gw):
    arch = getattr(gw, "archive", None)
    fn = getattr(arch, "has_name_map_tables", None)
    try: return bool(callable(fn) and fn())
    except Exception: return False


def _strip_deleted_card_keys(card):
    for k in _DELETED_CARD_KEYS:
        card.pop(k, None)
    return card


def _new_card(ns, seat_id, fields, *, instance_id=None):
    cfg = SimpleNamespace(agent_id=seat_id, namespace=ns,
        instance_id=str(instance_id) if instance_id else "",
        agent_name=fields.get("name") or seat_id,
        worktree="", capabilities=[],
        description=fields.get("description") or "", broadcast=False, mode="pull")
    card = card_payload(cfg)
    card.pop("machine", None)
    _strip_deleted_card_keys(card)
    card["updated_at"] = now_iso()
    return card

def _publish_raw(gw, topic, payload):
    client = getattr(gw, "_client", None)
    if client is None: return False
    try:
        info = client.publish(topic, payload, qos=1, retain=True)
        if info is not None and hasattr(info, "wait_for_publish"):
            info.wait_for_publish(timeout=5)
        if info is not None and hasattr(info, "is_published"):
            try: return bool(info.is_published())
            except Exception: return True
        return True
    except Exception: return False

def _publish_card(gw, ns, seat_id, card):
    return _publish_raw(gw, card_topic(
        SimpleNamespace(namespace=ns, instance_id=getattr(gw, "instance_id", "")),
        seat_id), dumps(card).encode("utf-8"))

def _clear_card(gw, ns, seat_id):
    return _publish_raw(gw, card_topic(
        SimpleNamespace(namespace=ns, instance_id=getattr(gw, "instance_id", "")),
        seat_id), b"")

def _remove_card_db(gw, ns, seat_id):
    """仅删 seats 表的 card 行（回滚无旧 card 场景；保留 status）。"""
    arc = getattr(gw, "archive", None)
    db, lock = getattr(arc, "db", None), getattr(arc, "_lock", None)
    if db is None or lock is None: return False
    try:
        with lock:
            db.execute("DELETE FROM seats WHERE ns=? AND seat_id=? AND kind='card'",
                       (ns, seat_id))
            db.commit()
        return True
    except Exception: return False

def _restore_mcp(gw, ns, seat_id, old_row):
    try:
        if old_row is None:
            gw.archive.mcp_agent_revoke(ns, seat_id)
        else:
            gw.archive.mcp_agent_allow(ns, seat_id, broadcast=bool(old_row.get("broadcast")))
        return True
    except Exception: return False


def _agent_inst(gw, arc):
    return _nm.normalize_owner_instance(
        getattr(arc, "instance_id", None) or getattr(gw, "instance_id", None))


def _delete_agent_row(gw, ns, seat_id):
    """按属主 `instance_id` 精确删除新建的 agents 映射行（失败补偿）。"""
    arc = getattr(gw, "archive", None)
    db, lock = getattr(arc, "db", None), getattr(arc, "_lock", None)
    if db is None or lock is None: return False
    try:
        with lock:
            db.execute(
                "DELETE FROM agents WHERE instance_id=? AND space_id=? AND seat_id=?",
                (_agent_inst(gw, arc), ns, seat_id))
            db.commit()
        return True
    except Exception: return False


def _restore_agent_name(gw, ns, seat_id, old_name):
    """改名补偿：将 agents 表 name/name_ci 恢复为旧展示名。"""
    if not isinstance(old_name, str) or not old_name: return False
    arc = getattr(gw, "archive", None)
    db, lock = getattr(arc, "db", None), getattr(arc, "_lock", None)
    if db is None or lock is None: return False
    try:
        with lock:
            db.execute(
                "UPDATE agents SET name=?, name_ci=?, updated_at=?"
                " WHERE instance_id=? AND space_id=? AND seat_id=?",
                (old_name, _nm.normalize_name_ci(old_name), now_iso(),
                 _agent_inst(gw, arc), ns, seat_id))
            db.commit()
        return True
    except Exception: return False

def create_seat(gw, obj):
    if not isinstance(obj, dict): return 400, {"error": "bad-json"}
    use_nm = _has_nm(gw)
    raw_ns = str(obj.get("space_id") or obj.get("ns") or "").strip()
    raw_id = str(obj.get("id") or "").strip()
    fields, bad = _parse_card_fields(obj, create=True)
    if bad: return bad
    bcast_in = obj.get("broadcast") if "broadcast" in obj else obj.get("mcp_broadcast", False)
    mcp_allow = obj.get("mcp_allow", True if (use_nm and not raw_id) else False)
    if not isinstance(mcp_allow, bool): return _bad("mcp_allow 必须是布尔值")
    if not isinstance(bcast_in, bool): return _bad("mcp_broadcast 必须是布尔值")
    mcp_broadcast = bcast_in
    nm_row = None
    if use_nm and not raw_id:
        sp = gw.archive.resolve_space(raw_ns, prefer_id=True)
        if sp is None: return 404, {"error": "space_not_found"}
        ns = sp["space_id"]
        if ns not in _visible_spaces(gw): return 404, {"error": "space_not_found"}
        if not fields.get("name"): return _bad("name 必填")
        try: nm_row = gw.archive.create_seat(ns, fields["name"])
        except _nm.NameMapError as exc: return _nm_error(exc)
        seat_id = nm_row["seat_id"]
        fields["name"] = nm_row["name"]
    else:
        pair, bad = _validate_ns_id(raw_ns, raw_id)
        if bad: return bad
        ns, seat_id = pair
        if _reserved(seat_id): return 403, {"error": "reserved_seat"}
        if ns not in _visible_spaces(gw): return 404, {"error": "space_not_found"}
        if (gw.archive.seat_meta(ns, seat_id).get("exists")
                or _mcp_row(gw, ns, seat_id) is not None):
            return 409, {"error": "seat_exists"}
        if use_nm:
            try: nm_row = gw.archive.create_seat(ns, fields.get("name") or seat_id, seat_id=seat_id)
            except _nm.NameMapError as exc: return _nm_error(exc)
            fields["name"] = nm_row["name"]
    if not _broker_connected(gw):
        if nm_row is not None: _delete_agent_row(gw, ns, seat_id)
        return 503, {"error": "broker_disconnected"}
    card = _new_card(ns, seat_id, fields,
                     instance_id=getattr(gw, "instance_id", None))
    if not _publish_card(gw, ns, seat_id, card):
        if nm_row is not None: _delete_agent_row(gw, ns, seat_id)
        return 503, {"error": "publish_failed"}
    upserted = False
    try:
        gw.archive.upsert_seat(ns, seat_id, "card", dumps(card))
        upserted = True
        if mcp_allow:
            gw.archive.mcp_agent_allow(ns, seat_id, broadcast=mcp_broadcast)
    except Exception as exc:
        if upserted:
            try: gw.archive.delete_seats(ns, seat_id)
            except Exception as rexc:
                log(f"create_seat 回滚失败 {seat_id}@{ns}：db={type(rexc).__name__}")
        if nm_row is not None and not _delete_agent_row(gw, ns, seat_id):
            log(f"create_seat 回滚失败 {seat_id}@{ns}：delete_agent_row")
        if not _clear_card(gw, ns, seat_id):
            log(f"create_seat 回滚失败 {seat_id}@{ns}：clear_card")
        log(f"create_seat 写入失败 {seat_id}@{ns}：{type(exc).__name__}")
        return 500, {"error": "write-failed"}
    clear = getattr(gw, "_clear_seat_suppress", None)
    if callable(clear): clear(ns, seat_id)
    return 201, {"ok": True, "ns": ns, "space_id": ns, "id": seat_id,
                 "name": fields.get("name") or seat_id, "created": True,
                 "mcp_registered": bool(mcp_allow),
                 "mcp_broadcast": bool(mcp_allow and mcp_broadcast), "card": card}

def edit_seat(gw, ns_raw, seat_id_raw, obj):
    if not isinstance(obj, dict): return 400, {"error": "bad-json"}
    pair, bad = _validate_ns_id(ns_raw, seat_id_raw)
    if bad: return bad
    ns, seat_id = pair
    if _reserved(seat_id): return 403, {"error": "reserved_seat"}
    fields, bad = _parse_card_fields(obj, create=False)
    if bad: return bad
    has_mcp = "mcp_broadcast" in obj
    mcp_broadcast = obj.get("mcp_broadcast")
    if has_mcp and not isinstance(mcp_broadcast, bool):
        return _bad("mcp_broadcast 必须是布尔值")
    meta = gw.archive.seat_meta(ns, seat_id)
    if not meta.get("exists"): return 404, {"error": "seat_not_found"}
    if meta.get("archived"):
        return 409, {"error": "seat_archived"}
    old_card = _load_card(gw, ns, seat_id)
    had_card = isinstance(old_card, dict)
    base_card = old_card if had_card else _new_card(
        ns, seat_id, {}, instance_id=getattr(gw, "instance_id", None))
    new_card = dict(base_card)
    for key in _EDIT_KEYS:
        if key in fields: new_card[key] = fields[key]
    _strip_deleted_card_keys(new_card)
    new_card["updated_at"] = now_iso()
    renamed = None
    old_name = None
    if not _broker_connected(gw): return 503, {"error": "broker_disconnected"}
    if "name" in fields and _has_nm(gw):
        try:
            getter = getattr(gw.archive, "get_seat_by_id", None)
            old_row = getter(ns, seat_id) if callable(getter) else None
            old_name = (old_row or {}).get("name") if isinstance(old_row, dict) else None
            renamed = gw.archive.rename_seat(ns, seat_id, fields["name"], actor="admin")
            new_card["name"] = renamed["name"]
        except _nm.NameMapError as exc:
            return _nm_error(exc)
    old_mcp = _mcp_row(gw, ns, seat_id)
    card_bcast = bool((base_card.get("space_attrs") or {}).get("broadcast") is True)
    sync_mcp = bool(has_mcp and (old_mcp is not None
                                 or mcp_broadcast is True or card_bcast))
    if not _publish_card(gw, ns, seat_id, new_card):
        if renamed is not None:
            old_name = old_name or renamed.get("old_name")
            if not _restore_agent_name(gw, ns, seat_id, old_name):
                log(f"edit_seat 回滚失败 {seat_id}@{ns}：restore_name")
        return 503, {"error": "publish_failed"}
    card_upserted = False
    try:
        gw.archive.upsert_seat(ns, seat_id, "card", dumps(new_card))
        card_upserted = True
        if sync_mcp:
            gw.archive.mcp_agent_allow(ns, seat_id, broadcast=mcp_broadcast)
    except Exception as exc:
        if card_upserted:
            if had_card:
                try: gw.archive.upsert_seat(ns, seat_id, "card", dumps(old_card))
                except Exception as rexc:
                    log(f"edit_seat 回滚失败 {seat_id}@{ns}：db={type(rexc).__name__}")
            elif not _remove_card_db(gw, ns, seat_id):
                log(f"edit_seat 回滚失败 {seat_id}@{ns}：db=remove_card_db")
        if sync_mcp and not _restore_mcp(gw, ns, seat_id, old_mcp):
            log(f"edit_seat 回滚失败 {seat_id}@{ns}：mcp")
        if renamed is not None:
            old_name = old_name or renamed.get("old_name")
            if not _restore_agent_name(gw, ns, seat_id, old_name):
                log(f"edit_seat 回滚失败 {seat_id}@{ns}：restore_name")
        if had_card:
            if not _publish_card(gw, ns, seat_id, old_card):
                log(f"edit_seat 回滚失败 {seat_id}@{ns}：publish_card")
        elif not _clear_card(gw, ns, seat_id):
            log(f"edit_seat 回滚失败 {seat_id}@{ns}：clear_card")
        log(f"edit_seat 写入失败 {seat_id}@{ns}：{type(exc).__name__}")
        return 500, {"error": "write-failed"}
    row = _mcp_row(gw, ns, seat_id)
    resp = {"ok": True, "ns": ns, "id": seat_id, "edited": True, "card": new_card,
            "mcp_registered": row is not None,
            "mcp_broadcast": bool(row.get("broadcast")) if row else False}
    if _seat_live(_safe_view(gw, ns, seat_id)):
        resp["warning"] = "online_seat_heartbeat_overwrite"
    if renamed is not None:
        sp_name = gw.archive.display_space(ns)
        resp.update({"name": renamed["name"], "old_name": renamed["old_name"]})
        _emit_rename_sse(gw, "seat_rename",
                         {"space_id": ns, "space_name": sp_name,
                          "seat_id": seat_id, "seat_name": renamed["name"],
                          "old_name": renamed["old_name"]})
        emit_renamed(gw, ns, sp_name, seat_id=seat_id, seat_name=renamed["name"])
    return 200, resp


def _emit_rename_sse(gw, kind, payload):
    try:
        hub = getattr(gw, "hub", None)
        if hub is not None: hub.publish(kind, payload)
    except Exception: pass


def _require_admin_fail_closed(handler, gw):
    """改名端点强制 Admin token（fail-closed：auth 未启用同样拒绝，绝不放行）。"""
    gw_auth = getattr(gw, "_auth_ok", None)
    allowed = False
    if callable(gw_auth):
        try:
            allowed = bool(gw_auth(handler.headers))
        except Exception:
            allowed = False
    if allowed:
        return True
    handler._json(401, {"error": "admin_auth_required"})
    return False


def rename_space_api(gw, obj, actor="admin"):
    if not isinstance(obj, dict): return 400, {"error": "bad-json"}
    space_id = str(obj.get("space_id") or "").strip()
    new_name = obj.get("name")
    if not space_id: return _bad("space_id 必填")
    if not _has_nm(gw): return 503, {"error": "schema_v3_required"}
    try:
        res = gw.archive.rename_space(space_id, new_name, actor=actor)
    except _nm.NameMapError as exc:
        return _nm_error(exc)
    if res.get("unchanged"):
        return 200, {"ok": True, "space_id": res.get("space_id", space_id),
                     "old_name": res.get("old_name"), "name": res.get("name"),
                     "unchanged": True}
    _emit_rename_sse(gw, "space_rename", {
        "space_id": res["space_id"], "space_name": res["name"],
        "old_name": res["old_name"], "name": res["name"]})
    emit_renamed(gw, res["space_id"], res["name"])
    return 200, {"ok": True, "space_id": res["space_id"],
                 "old_name": res["old_name"], "name": res["name"]}


def rename_seat_api(gw, obj, actor="admin"):
    if not isinstance(obj, dict): return 400, {"error": "bad-json"}
    space_id = str(obj.get("space_id") or "").strip()
    seat_id = str(obj.get("seat_id") or "").strip()
    new_name = obj.get("name")
    if not space_id or not seat_id: return _bad("space_id 与 seat_id 必填")
    meta_fn = getattr(gw.archive, "seat_meta", None)
    if callable(meta_fn):
        try: meta = meta_fn(space_id, seat_id)
        except Exception: meta = {}
        if isinstance(meta, dict) and meta.get("archived"):
            return 409, {"error": "seat_archived"}
    if not _has_nm(gw): return 503, {"error": "schema_v3_required"}
    try:
        res = gw.archive.rename_seat(space_id, seat_id, new_name, actor=actor)
    except _nm.NameMapError as exc:
        return _nm_error(exc)
    if res.get("unchanged"):
        return 200, {"ok": True, "space_id": space_id, "seat_id": seat_id,
                     "old_name": res.get("old_name"), "name": res.get("name"),
                     "unchanged": True}
    card = _load_card(gw, space_id, seat_id)
    if isinstance(card, dict):
        card = _strip_deleted_card_keys(dict(card))
        card["name"] = res["name"]
        card["updated_at"] = now_iso()
        try:
            gw.archive.upsert_seat(space_id, seat_id, "card", dumps(card))
        except Exception: pass
        if _broker_connected(gw):
            _publish_card(gw, space_id, seat_id, card)
    sp_name = gw.archive.display_space(space_id)
    _emit_rename_sse(gw, "seat_rename", {
        "space_id": space_id, "space_name": sp_name,
        "seat_id": seat_id, "seat_name": res["name"],
        "old_name": res["old_name"], "name": res["name"]})
    emit_renamed(gw, space_id, sp_name, seat_id=seat_id, seat_name=res["name"])
    return 200, {"ok": True, "space_id": space_id, "seat_id": seat_id,
                 "old_name": res["old_name"], "name": res["name"]}

def mcp_seat_allow(gw, obj):
    if not isinstance(obj, dict): return 400, {"error": "bad-json"}
    pair, bad = _validate_ns_id(obj.get("ns"), obj.get("id"))
    if bad: return bad
    ns, seat_id = pair
    if seat_id == GATEWAY_ID: return 403, {"error": "reserved_seat"}
    broadcast = obj.get("broadcast", False)
    if not isinstance(broadcast, bool): return _bad("broadcast 必须是布尔值")
    try: gw.archive.mcp_agent_allow(ns, seat_id, broadcast=broadcast)
    except Exception: return 500, {"error": "write-failed"}
    return 200, {"ok": True, "ns": ns, "id": seat_id, "mcp_registered": True,
                 "mcp_broadcast": bool(broadcast)}

def mcp_seat_revoke(gw, ns_raw, seat_id_raw):
    pair, bad = _validate_ns_id(ns_raw, seat_id_raw)
    if bad: return bad
    ns, seat_id = pair
    if seat_id == GATEWAY_ID: return 403, {"error": "reserved_seat"}
    try: n = gw.archive.mcp_agent_revoke(ns, seat_id)
    except Exception: return 500, {"error": "write-failed"}
    return 200, {"ok": True, "ns": ns, "id": seat_id, "mcp_registered": False,
                 "mcp_broadcast": False, "revoked": bool(n), "removed": int(n)}

def _audit(gw, handler, kind, ns, seat_id, path, code, resp, **extra):
    if isinstance(resp, dict):
        for key in ("name", "old_name"):
            if resp.get(key) is not None:
                extra.setdefault(key, resp[key])
    try:
        gw._audit_manage(kind, ns, handler._remote(), path,
                         result="ok" if code < 400 else str(resp.get("error")),
                         http_status=code, seat_id=seat_id, **extra)
    except Exception: pass

def _route_create(handler, gw, path):
    obj, err = handler._read_json_checked()
    if err: handler._json(err[0], {"error": err[1]}); return
    if not isinstance(obj, dict): handler._json(400, {"error": "bad-json"}); return
    code, resp = create_seat(gw, obj)
    ns, sid = resp.get("ns") or resp.get("space_id"), resp.get("id")
    _audit(gw, handler, "seat_create", ns, sid, path, code, resp)
    if code < 400:
        safe_publish_seat(gw, {"ns": ns, "id": sid,
                               "kind": safe_seat_kind(gw, ns or "", sid or ""),
                               "created": True,
                               "mcp_registered": bool(resp.get("mcp_registered")),
                               "mcp_broadcast": bool(resp.get("mcp_broadcast"))})
    handler._json(code, resp)

def _route_edit(handler, gw, path, parsed, seat_id):
    obj, err = handler._read_json_checked()
    if err: handler._json(err[0], {"error": err[1]}); return
    if not isinstance(obj, dict): handler._json(400, {"error": "bad-json"}); return
    if "name" in obj and not _require_admin_fail_closed(handler, gw): return
    ns = (parse_qs(parsed.query).get("ns", [""])[0] or "")
    code, resp = edit_seat(gw, ns, seat_id, obj)
    _audit(gw, handler, "seat_edit", ns or None, seat_id, path, code, resp,
           mcp_broadcast=resp.get("mcp_broadcast"))
    if code < 400:
        safe_publish_seat(gw, {"ns": ns, "id": seat_id,
                               "kind": safe_seat_kind(gw, ns, seat_id), "edited": True,
                               "mcp_registered": bool(resp.get("mcp_registered")),
                               "mcp_broadcast": bool(resp.get("mcp_broadcast"))})
    handler._json(code, resp)

def _route_mcp_allow(handler, gw, path):
    obj, err = handler._read_json_checked()
    if err: handler._json(err[0], {"error": err[1]}); return
    if not isinstance(obj, dict): handler._json(400, {"error": "bad-json"}); return
    code, resp = mcp_seat_allow(gw, obj)
    ns, sid = str(obj.get("ns") or "") or None, str(obj.get("id") or "") or None
    _audit(gw, handler, "mcp_seat_allow", ns, sid, path, code, resp,
           broadcast=bool(resp.get("mcp_broadcast")))
    if code < 400:
        safe_publish_seat(gw, {"ns": ns, "id": sid,
                               "kind": safe_seat_kind(gw, ns or "", sid or ""),
                               "mcp_registered": True,
                               "mcp_broadcast": bool(resp.get("mcp_broadcast"))})
    handler._json(code, resp)

def handle_post(handler, gw, path, parsed, rseg):
    if path == "/api/spaces/rename":
        if not _require_admin_fail_closed(handler, gw): return True
        obj, err = handler._read_json_checked()
        if err: handler._json(err[0], {"error": err[1]}); return True
        code, resp = rename_space_api(gw, obj)
        _audit(gw, handler, "space_rename", resp.get("space_id"), None, path, code, resp)
        handler._json(code, resp); return True
    if path == "/api/seats/rename":
        if not _require_admin_fail_closed(handler, gw): return True
        obj, err = handler._read_json_checked()
        if err: handler._json(err[0], {"error": err[1]}); return True
        code, resp = rename_seat_api(gw, obj)
        _audit(gw, handler, "seat_rename", resp.get("space_id"), resp.get("seat_id"), path, code, resp)
        handler._json(code, resp); return True
    if path == "/api/seats":
        _route_create(handler, gw, path); return True
    if (len(rseg) == 4 and rseg[0] == "api" and rseg[1] == "seats"
            and rseg[3] == "edit"):
        _route_edit(handler, gw, path, parsed, rseg[2]); return True
    if path == "/api/admin/mcp/seats":
        _route_mcp_allow(handler, gw, path); return True
    return False

def handle_delete(handler, gw, parsed, qs, rseg):
    if not (len(rseg) == 5 and rseg[:4] == ["api", "admin", "mcp", "seats"]):
        return False
    handler._drain_body()
    ns = (qs.get("ns", [""])[0] or "")
    seat_id = rseg[4]
    code, resp = mcp_seat_revoke(gw, ns, seat_id)
    _audit(gw, handler, "mcp_seat_revoke", ns or None, seat_id, parsed.path, code, resp)
    if code < 400:
        safe_publish_seat(gw, {"ns": ns, "id": seat_id,
                               "kind": safe_seat_kind(gw, ns, seat_id),
                               "mcp_registered": False, "mcp_broadcast": False})
    handler._json(code, resp)
    return True
