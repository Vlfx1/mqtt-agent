"""批 49 T2：WakeHub 静默捎带 helper（spec §三 T2 / P-4）。

从 `webui_wake.py` 拆出，守住 `webui_wake.py ≤ 800` 行。职责：
  · 把 WakeHub 内存 `_silent_ids` 与 `archive.messages` 求交（分块参数化 SQL，
    严格限定 `(ns, to_id, direction='inbox')` + 未读 + 排除自发/当前主 mid）；
  · 按旧 `agentd_receiver.collect_silent` 对齐：60min 窗、≤20 条、30000 UTF-16
    预算、notice 文案；主唤醒消息正文优先保底，仅实际进 prompt 的静默 id 返回；
  · 有界 LRU（key=`(lease_id, ns, seat, msg_id)`）记录 bundled_silent_ids；
  · ack 结算（批50 D-2=A1）：仅 `delivery=="direct"` 才写 `archive.mcp_read`
    （主消息 + 实际进 prompt 的 bundled + 同租约同席更早 queued 已 ack 的主
    消息水位）；`queued` 只记 `_queued_acked` 有界 LRU、绝不标读（防假已读）；
  · `backlog_rows`（批50 自 `webui_wake.py` 迁入，守其 ≤770 行）。

纯 stdlib；不 import webui_wake（避免循环依赖）。
"""
from __future__ import annotations

import re
import time
from datetime import datetime, timezone

from wake_render import WAKE_BODY_POINTER_UNITS, is_wake_pointer, render_im_items

SILENT_MAX_AGE_S = 3600
SILENT_MAX_ITEMS = 20
SILENT_BUDGET_UNITS = 30000
SILENT_CHUNK = 500
BUNDLED_MAX = 4096
QUEUED_PER_SEAT, QUEUED_TOTAL = 256, 2048
_MSG_ID_RE = re.compile(r"[0-9a-f]{32}\Z")
_NOTICE = "（另有 {n} 条更早静默未读，按需 bus_query / bus_brief 查看）"


def utf16_units(text: str) -> int:
    return len(str(text or "").encode("utf-16-le")) // 2


def truncate_utf16(text: str, limit: int = SILENT_BUDGET_UNITS) -> str:
    text = str(text or "")
    if utf16_units(text) <= limit:
        return text
    suffix = "\n…（正文截断）"
    budget = max(0, limit - utf16_units(suffix))
    out, used = [], 0
    for ch in text:
        units = 2 if ord(ch) > 0xFFFF else 1
        if used + units > budget:
            break
        out.append(ch)
        used += units
    return "".join(out) + suffix


def _parse_ts(value) -> float | None:
    txt = str(value or "").strip()
    if not txt:
        return None
    try:
        dt = datetime.fromisoformat(txt.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.now(timezone.utc).astimezone().tzinfo)
        return dt.timestamp()
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def _notice_text(n: int) -> str:
    return _NOTICE.format(n=int(n)) if int(n) > 0 else ""


def _query_rows(gw, ns: str, seat: str, ids: list[str]):
    """分块参数化 join archive.messages；无 sqlite 句柄返回 []，异常向上抛。"""
    arch = getattr(gw, "archive", None)
    db, lock = getattr(arch, "db", None), getattr(arch, "_lock", None)
    if db is None or lock is None or not hasattr(db, "execute"):
        return []
    rows = []
    for i in range(0, len(ids), SILENT_CHUNK):
        chunk = ids[i:i + SILENT_CHUNK]
        ph = ",".join("?" * len(chunk))
        sql = ("SELECT msg_id, ts, from_id, from_ns, reply_to, body, received_at, origin_instance"
               " FROM messages WHERE ns=? AND to_id=? AND direction='inbox'"
               " AND msg_id IN (" + ph + ")"
               " AND NOT EXISTS (SELECT 1 FROM mcp_read r WHERE r.ns=messages.ns"
               " AND r.seat_id=messages.to_id AND r.msg_id=messages.msg_id)"
               " ORDER BY received_at ASC, rowid ASC")
        with lock:
            rows.extend(db.execute(sql, (ns, seat, *chunk)).fetchall())
    return rows


def backlog_rows(gw, ns, seat, since, limit, after=None):
    """批50 自 `webui_wake.py._backlog_rows` 迁入；批59 T2 增 keyset 游标。

    保留 `(ns, seat, direction IN ('inbox','send'))` 范围（含 WebUI 面板
    `webui-gateway` 消息）与 `mcp_read` 过滤；`after=(received_at, msg_id)`
    严格按 `(received_at ASC, msg_id ASC)` 稳定序推进，绝不用 OFFSET。
    """
    arch = getattr(gw, "archive", None)
    db, lock = getattr(arch, "db", None), getattr(arch, "_lock", None)
    if db is not None and lock is not None and hasattr(db, "execute"):
        try:
            q = ("SELECT msg_id, ts, from_id, from_ns, reply_to, body, received_at, origin_instance"
                 " FROM messages WHERE ns=? AND to_id=? AND direction IN ('inbox','send')")
            args: list = [ns, seat]
            if since:
                q += " AND received_at >= ?"
                args.append(since)
            if after:
                q += " AND (received_at > ? OR (received_at = ? AND msg_id > ?))"
                args += [after[0], after[0], after[1]]
            q += (
                    " AND NOT EXISTS (SELECT 1 FROM mcp_read r WHERE r.ns=messages.ns"
                    " AND r.seat_id=messages.to_id AND r.msg_id=messages.msg_id)"
                    " ORDER BY received_at ASC, msg_id ASC LIMIT ?")
            args.append(int(limit))
            with lock:
                rows = db.execute(q, tuple(args)).fetchall()
            return [{"id": r[0], "ts": r[1], "sender": r[2], "from_ns": r[3], "reply_to": r[4],
                     "body": r[5], "received_at": r[6], "origin_instance": r[7]} for r in rows]
        except Exception: pass
    try: rows, _total = arch.mcp_unread_private(ns, seat, since_ts=since or "", limit=limit); return list(rows)
    except Exception: return []


def select_silent(gw, ns: str, seat: str, silent_ids, current_mid: str,
                  *, anchor: float, limit: int = SILENT_BUDGET_UNITS):
    """返回 `(picked, omitted)`；picked 按 ts 升序，最多 20 条。

    `silent_ids` 为 WakeHub 全局集合，必须经 SQL 按 `(ns, seat, inbox, 未读)`
    再过滤；`current_mid` 永不入选。`limit` 仅用于 API 兼容，预算裁剪在
    `build_prompt` 按最终渲染文本执行。
    """
    if not silent_ids:
        return [], 0
    ids = []
    seen = set()
    for raw in silent_ids:
        mid = str(raw or "")
        if not _MSG_ID_RE.fullmatch(mid) or mid == current_mid or mid in seen:
            continue
        seen.add(mid)
        ids.append(mid)
    if not ids:
        return [], 0
    rows = _query_rows(gw, ns, seat, ids)
    picked, omitted = [], 0
    for row in rows:
        mid = str(row[0] or "")
        if not mid or mid == current_mid:
            continue
        sender, from_ns = str(row[2] or ""), row[3]
        if sender == seat and (not from_ns or from_ns == ns):
            continue
        recv = _parse_ts(row[6])
        age = None if recv is None else float(anchor) - recv
        if age is None or age > SILENT_MAX_AGE_S:
            omitted += 1
            continue
        if len(picked) >= SILENT_MAX_ITEMS:
            omitted += 1
            continue
        picked.append({"id": mid, "ts": row[1] or "", "from": sender,
                       "from_ns": from_ns, "reply_to": row[4],
                       "body": row[5] or "", "received_at": row[6],
                       "origin_instance": row[7] if len(row) > 7 else None,
                       "wake": False, "kind": "silent"})
    picked.sort(key=lambda m: _parse_ts(m.get("ts")) or 0.0)
    return picked, omitted


def _main_item(payload: dict) -> dict:
    return {"id": str(payload.get("id") or ""), "ts": payload.get("ts") or "",
            "from": payload.get("from") or "", "from_ns": payload.get("from_ns"),
            "body": payload.get("body") or "", "chat": payload.get("chat") or "",
            "kind": payload.get("kind"), "track": payload.get("track"),
            "wake": payload.get("wake")}


def _silent_item(row: dict) -> dict:
    return {"id": row["id"], "ts": row.get("ts") or "",
            "from": row.get("from") or "", "from_ns": row.get("from_ns"),
            "body": row.get("body") or "", "chat": "",
            "kind": "silent", "track": None, "wake": False}


def _disp_name_for(gw, ns: str, seat: str | None = None, origin=None) -> str:
    arch = getattr(gw, "archive", None)
    if arch is None or not callable(getattr(arch, "has_name_map_tables", None)):
        return str(seat if seat is not None else ns)
    try:
        if origin is not None:
            import webui_name_map as _nm
            loc = str(getattr(gw, "instance_id", None) or getattr(arch, "instance_id", None) or "local")
            if not _nm.is_local_owner(origin, loc):
                return str(seat if seat is not None else ns)
        if arch.has_name_map_tables():
            return arch.display_seat(ns, seat) if seat is not None else arch.display_space(ns)
    except Exception:
        pass
    return str(seat if seat is not None else ns)


def _translate_silent_rows(gw, ns: str, rows: list[dict]) -> list[dict]:
    out = []
    for r in rows:
        f_ns = str(r.get("from_ns") or ns)
        q = dict(r)
        q["from"] = _disp_name_for(gw, f_ns, str(r.get("from") or ""), r.get("origin_instance"))
        if r.get("from_ns"):
            q["from_ns"] = _disp_name_for(gw, f_ns, None, r.get("origin_instance"))
        out.append(q)
    return out


def _render_batch(ns: str, main_item: dict, rows: list[dict]) -> str:
    batch = [main_item] + [_silent_item(r) for r in rows]
    _items, text = render_im_items(batch, local_ns=ns)
    return str(text or "")


def _render_pointer_batch(ns: str, main_text: str, rows: list[dict]) -> str:
    _items, silent_text = render_im_items([_silent_item(r) for r in rows], local_ns=ns)
    return main_text + ("\n\n---\n\n" + silent_text if silent_text else "")


def build_prompt(gw, ns: str, seat: str, payload: dict, main_prompt: str,
                 silent_ids, *, limit: int = SILENT_BUDGET_UNITS,
                 now: float | None = None) -> tuple[str, list[str]]:
    """主消息优先的静默捎带渲染：返回 `(prompt_text, bundled_silent_ids)`。

    只有最终进入输出文本的静默 id 才返回；查询/渲染异常或主消息已占满预算时
    降级为 `(主消息 prompt, [])`，绝不挤掉主消息。主消息已是指针时不再用原
    body 重渲染（避免挤掉静默项），改为指针块 + 静默项合并预算。
    """
    main_text = str(main_prompt or "")
    main_pointer = (is_wake_pointer(main_text)
                    or utf16_units(payload.get("body")) > WAKE_BODY_POINTER_UNITS)
    if not main_pointer:
        main_text = truncate_utf16(main_text, limit)
    if not silent_ids or utf16_units(main_text) >= limit:
        return main_text, []
    wake_ts = _parse_ts(payload.get("ts"))
    now_ts = time.time() if now is None else float(now)
    anchor = min(now_ts, wake_ts) if wake_ts is not None else now_ts
    try:
        picked, omitted = select_silent(
            gw, ns, seat, silent_ids, str(payload.get("id") or ""),
            anchor=anchor, limit=limit)
    except Exception:  # noqa: BLE001 — 查询异常降级仅主消息
        return main_text, []
    if not picked:
        notice = _notice_text(omitted)
        if notice and utf16_units(notice) + 2 + utf16_units(main_text) <= limit:
            return notice + "\n\n" + main_text, []
        return main_text, []
    chosen = list(picked)
    omitted_total = omitted
    combined = ""
    try:
        disp_ns = _disp_name_for(gw, ns)
        disp_chosen = _translate_silent_rows(gw, ns, chosen)
        if main_pointer:
            while chosen:
                combined = _render_pointer_batch(disp_ns, main_text, disp_chosen)
                if utf16_units(combined) <= limit:
                    break
                chosen.pop(0)
                disp_chosen.pop(0)
                omitted_total += 1
        else:
            main_item = _main_item(payload)
            mf_ns = str(main_item.get("from_ns") or ns)
            main_item["from"] = _disp_name_for(gw, mf_ns, str(main_item.get("from") or ""), payload.get("origin_instance"))
            if main_item.get("from_ns"):
                main_item["from_ns"] = _disp_name_for(gw, mf_ns, None, payload.get("origin_instance"))
            while chosen:
                combined = _render_batch(disp_ns, main_item, disp_chosen)
                if utf16_units(combined) <= limit:
                    break
                chosen.pop(0)
                disp_chosen.pop(0)
                omitted_total += 1
    except Exception:  # noqa: BLE001 — 渲染异常降级仅主消息
        return main_text, []
    if not chosen:
        notice = _notice_text(omitted_total)
        if notice and utf16_units(notice) + 2 + utf16_units(main_text) <= limit:
            return notice + "\n\n" + main_text, []
        return main_text, []
    bundled = [m["id"] for m in chosen]
    notice = _notice_text(omitted_total)
    if notice:
        with_notice = notice + "\n\n" + combined
        if utf16_units(with_notice) <= limit:
            combined = with_notice
    return combined, bundled


def bundled_put(store, key, ids, cap: int = BUNDLED_MAX) -> None:
    if not ids:
        return
    store[key] = tuple(str(x) for x in ids)
    store.move_to_end(key)
    while len(store) > cap:
        store.popitem(last=False)


def bundled_get(store, key) -> list[str]:
    ids = store.get(key)
    return list(ids) if ids else []


def bundled_drop(store, key) -> None:
    store.pop(key, None)


def queued_put(store, key, mid: str, *, per_seat: int = QUEUED_PER_SEAT,
               total: int = QUEUED_TOTAL) -> None:
    """记一条 `queued` 已 ack 主消息，待同席后续 direct 水位闭合（调用方持 `hub._lock`）。

    按席上限 + 全局总量上限有界；超限先裁本席最老，再淘汰最老的席键。
    """
    lst = store.get(key)
    if lst is None:
        lst = []
        store[key] = lst
    else:
        store.move_to_end(key)
    if mid not in lst:
        lst.append(mid)
    while len(lst) > per_seat:
        lst.pop(0)
    while len(store) > 1 and sum(len(v) for v in store.values()) > total:
        store.popitem(last=False)


def queued_pop(store, key) -> list[str]:
    """弹出并清空该席的 queued 水位（调用方持 `hub._lock`）。"""
    return list(store.pop(key, None) or [])


def settle_ack(hub, gw, lease_id: str, ns: str, seat: str, msg_id: str,
               bundled, delivery: str) -> int:
    """`/mcp/wake/ack` 成功后的标读结算（批50 D-2=A1；调用方不持 `hub._lock`）。

    `direct`：幂等标读 ① 主消息 ② 实际进 prompt 的 bundled ③ 本租约同席更早
    `queued` 已 ack 的主消息（会话内 prompt FIFO：后者能 direct 即前者已消费）。
    `queued`：只记水位，**绝不**调用 `mcp_mark_read`（主消息与静默均不标读）。
    返回本次新置读条数；单条异常不阻断其余（安全侧失败 = 留未读）。
    """
    key = (lease_id, ns, seat)
    if delivery != "direct":
        with hub._lock:
            queued_put(hub._queued_acked, key, msg_id)
        return 0
    with hub._lock:
        earlier = queued_pop(hub._queued_acked, key)
    return mark_read(gw, ns, seat, [msg_id, *earlier, *bundled])


def mark_read(gw, ns: str, seat: str, ids) -> int:
    """对本席 inbox 的 msg_id 幂等标读；新标读项经 `emit_read_sync` 推 SSE。"""
    if not ids:
        return 0
    arch = getattr(gw, "archive", None)
    valid = [sid for sid in ids if isinstance(sid, str) and _MSG_ID_RE.fullmatch(sid)]
    if not valid:
        return 0
    newly: list[tuple[str, str]] = []
    batch_fn = getattr(arch, "mcp_mark_read_batch", None)
    if callable(batch_fn):
        try:
            newly = list(batch_fn(ns, seat, valid) or ())
        except Exception:  # noqa: BLE001 — 标读失败留未读，绝不阻断 ack
            return 0
        if newly:
            try:
                from webui_wake_read_sync import emit_read_sync
                emit_read_sync(gw, ns, seat, newly)
            except Exception:  # noqa: BLE001
                pass
        return len(newly)
    fn = getattr(arch, "mcp_mark_read", None)
    if not callable(fn):
        return 0
    marked = 0
    for sid in valid:
        try:
            if fn(ns, seat, sid):
                marked += 1
        except Exception:  # noqa: BLE001 — 标读失败留未读，绝不阻断 ack
            continue
    return marked


# ── 批 51 T2：WakeHub 离线租约短期墓碑（D-3=A；调用方持 hub._lock）──
TOMBSTONE_MAX = 256
TOMBSTONE_TTL_S = 60.0


def tombstone_put(store, lease_id: str, *, ttl: float = TOMBSTONE_TTL_S,
                  cap: int = TOMBSTONE_MAX, now: float | None = None) -> None:
    """记/刷新墓碑 `store[lease_id] = expires_monotonic`；超 cap 按 LRU 淘汰最老项。"""
    ttl = max(0.0, float(ttl))
    if ttl <= 0:
        return
    now = time.monotonic() if now is None else float(now)
    store.pop(lease_id, None)
    store[lease_id] = now + ttl
    while len(store) > max(1, int(cap)):
        store.popitem(last=False)


def tombstone_hit(store, lease_id: str, now: float | None = None) -> bool:
    """命中未过期墓碑返回 True；过期项顺手清除。"""
    exp = store.get(lease_id)
    if exp is None:
        return False
    now = time.monotonic() if now is None else float(now)
    if exp <= now:
        store.pop(lease_id, None)
        return False
    return True


def tombstone_prune(store, now: float | None = None) -> int:
    """清理全部过期墓碑，返回清理条数（`reap_expired` 每 tick 调用）。"""
    now = time.monotonic() if now is None else float(now)
    stale = [lid for lid, exp in store.items() if exp <= now]
    for lid in stale:
        store.pop(lid, None)
    return len(stale)
