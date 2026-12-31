"""批63 T3：离线 `@` 持久化补拉队列 CRUD + 续租审计聚合器。

表 DDL/迁移归 T1 `archive.db v2`；本模块只按 `spec §3.0.2` 冻结列读写，不建表、
不碰 `webui_archive.py`。表尚未存在（T3 槽内 T1 未合流/旧库只读场景）时安全降级为
空操作，W2 合流后由真实 `Archive` v2 表承载。所有访问复用 `archive.db` 与
`archive._lock`，不另开连接。
"""
from __future__ import annotations

import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone

OFFLINE_RETENTION_DAYS = 7
BODY_PREVIEW_MAX = 200
RENEW_AUDIT_WINDOW_S = 60.0

_COLS = ("instance_id", "ns", "seat_id", "origin_instance", "msg_id",
         "room_key", "room", "sender", "body_preview", "ts_ms",
         "created_at", "delivered_at")


def _now_dt(now=None):
    if now is None:
        return datetime.now(timezone.utc).astimezone()
    if isinstance(now, (int, float)):
        return datetime.fromtimestamp(float(now), tz=timezone.utc).astimezone()
    return now


def _iso(now=None):
    if isinstance(now, str):
        return now
    return _now_dt(now).isoformat(timespec="seconds")


def iso_to_ms(value) -> int:
    """把 ISO 时间串（或数字毫秒）归一为毫秒；失败返回 0。"""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return max(0, int(value))
    txt = str(value or "").strip()
    if not txt:
        return 0
    if txt.isdigit() and len(txt) <= 18:
        return max(0, int(txt))
    try:
        dt = datetime.fromisoformat(txt.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.now(timezone.utc).astimezone().tzinfo)
        return max(0, int(dt.timestamp() * 1000))
    except (ValueError, TypeError, OverflowError, OSError):
        return 0


def _conn(archive):
    return getattr(archive, "db", None), getattr(archive, "_lock", None)


def _commit(archive, db):
    fn = getattr(archive, "_commit", None)
    if callable(fn):
        fn()
    else:
        db.commit()


def enqueue(archive, *, instance_id: str, ns: str, seat_id: str,
            origin_instance: str, msg_id: str, room_key: str = "",
            room: str = "default", sender: str = "", body_preview: str = "",
            ts_ms: int = 0, created_at=None) -> bool:
    """写入一条离线提及；同 `(instance_id,ns,seat_id,origin_instance,msg_id)` 幂等。"""
    db, lock = _conn(archive)
    if db is None or lock is None:
        return False
    preview = str(body_preview or "")[:BODY_PREVIEW_MAX]
    try:
        ts = int(ts_ms or 0)
    except (TypeError, ValueError):
        ts = 0
    sql = ("INSERT OR IGNORE INTO wake_offline_mentions "
           "(instance_id, ns, seat_id, origin_instance, msg_id, room_key, room,"
           " sender, body_preview, ts_ms, created_at, delivered_at)"
           " VALUES (?,?,?,?,?,?,?,?,?,?,?,NULL)")
    args = (str(instance_id), str(ns), str(seat_id), str(origin_instance),
            str(msg_id), str(room_key or ""), str(room or "default"),
            str(sender or ""), preview, max(0, ts), _iso(created_at))
    with lock:
        try:
            cur = db.execute(sql, args)
            _commit(archive, db)
            return bool(cur.rowcount > 0)
        except sqlite3.OperationalError as exc:
            if "no such table: wake_offline_mentions" in str(exc).lower():
                return False
            raise


def _pending_sql(base_args: list, *, since, after, limit: int,
                 with_origin_col: bool, dedupe: bool) -> tuple[str, list]:
    q = ("SELECT w.instance_id, w.ns, w.seat_id, w.origin_instance, w.msg_id,"
         " w.room_key, w.room, w.sender, w.body_preview, w.ts_ms,"
         " w.created_at, w.delivered_at"
         " FROM wake_offline_mentions w"
         " WHERE w.instance_id=? AND w.ns=? AND w.seat_id=?"
         " AND w.delivered_at IS NULL")
    args = list(base_args)
    if since:
        q += " AND w.created_at >= ?"
        args.append(str(since))
    if dedupe:
        if with_origin_col:
            q += (" AND NOT EXISTS (SELECT 1 FROM mcp_read r WHERE r.ns=w.ns"
                  " AND r.seat_id=w.seat_id AND r.origin_instance=w.origin_instance"
                  " AND r.msg_id=w.msg_id)")
        else:
            q += (" AND NOT EXISTS (SELECT 1 FROM mcp_read r WHERE r.ns=w.ns"
                  " AND r.seat_id=w.seat_id AND r.msg_id=w.msg_id)")
    if after:
        recv, mid = str(after[0] or ""), str(after[1] or "")
        if len(after) >= 3:
            origin = str(after[2] or "")
            q += (" AND (w.created_at > ? OR (w.created_at = ? AND (w.msg_id > ?"
                  " OR (w.msg_id = ? AND w.origin_instance > ?))))")
            args.extend([recv, recv, mid, mid, origin])
        else:
            q += " AND (w.created_at > ? OR (w.created_at = ? AND w.msg_id > ?))"
            args.extend([recv, recv, mid])
    q += " ORDER BY w.created_at ASC, w.msg_id ASC, w.origin_instance ASC LIMIT ?"
    args.append(max(1, int(limit)))
    return q, args


def pending_rows(archive, *, instance_id: str, ns: str, seat_id: str,
                 limit: int = 50, after=None, since=None) -> list[dict]:
    """按 `(created_at,msg_id,origin_instance)` 稳定序取未投递离线提及。

    去重优先按 T1 v2 `mcp_read(ns,seat_id,origin_instance,msg_id)`；旧库无
    `origin_instance` 列时回退旧去重；缺 `mcp_read` 表时回退无去重查询。
    """
    db, lock = _conn(archive)
    if db is None or lock is None:
        return []
    base = [str(instance_id), str(ns), str(seat_id)]
    rows = None
    with lock:
        for with_origin, dedupe in ((True, True), (False, True), (False, False)):
            q, args = _pending_sql(base, since=since, after=after, limit=limit,
                                   with_origin_col=with_origin, dedupe=dedupe)
            try:
                rows = db.execute(q, tuple(args)).fetchall()
                break
            except sqlite3.OperationalError as exc:
                msg = str(exc).lower()
                if "no such table: wake_offline_mentions" in msg:
                    return []
                if with_origin and "no such column" in msg and "origin_instance" in msg:
                    continue
                if dedupe and "no such table: mcp_read" in msg:
                    continue
                raise
    return [dict(zip(_COLS, r)) for r in (rows or [])]


def mark_delivered(archive, rows, now=None) -> int:
    """把已由 `/mcp/wake/backlog` 交付的离线提及标记 `delivered_at`。"""
    db, lock = _conn(archive)
    if db is None or lock is None or not rows:
        return 0
    stamp = _iso(now)
    n = 0
    with lock:
        try:
            for row in rows:
                if isinstance(row, dict):
                    key = (row.get("instance_id"), row.get("ns"), row.get("seat_id"),
                           row.get("origin_instance"), row.get("msg_id"))
                else:
                    key = tuple(row[:5])
                cur = db.execute(
                    "UPDATE wake_offline_mentions SET delivered_at=?"
                    " WHERE instance_id=? AND ns=? AND seat_id=?"
                    " AND origin_instance=? AND msg_id=? AND delivered_at IS NULL",
                    (stamp, *key))
                n += max(0, int(cur.rowcount or 0))
            if n:
                _commit(archive, db)
        except sqlite3.OperationalError as exc:
            if "no such table: wake_offline_mentions" in str(exc).lower():
                return 0
            raise
    return n


def prune(archive, *, days: int = OFFLINE_RETENTION_DAYS, now=None) -> int:
    """删除超过保留期的离线提及（默认 7 天）；表缺失时返回 0。"""
    db, lock = _conn(archive)
    if db is None or lock is None:
        return 0
    cutoff = (_now_dt(now) - timedelta(days=max(1, int(days)))).isoformat(timespec="seconds")
    with lock:
        try:
            cur = db.execute(
                "DELETE FROM wake_offline_mentions WHERE created_at < ?", (cutoff,))
            _commit(archive, db)
            return max(0, int(cur.rowcount or 0))
        except sqlite3.OperationalError as exc:
            if "no such table: wake_offline_mentions" in str(exc).lower():
                return 0
            raise


def count_pending(archive, *, instance_id: str, ns: str, seat_id: str) -> int:
    db, lock = _conn(archive)
    if db is None or lock is None:
        return 0
    with lock:
        try:
            row = db.execute(
                "SELECT COUNT(*) FROM wake_offline_mentions WHERE instance_id=?"
                " AND ns=? AND seat_id=? AND delivered_at IS NULL",
                (str(instance_id), str(ns), str(seat_id))).fetchone()
            return int(row[0]) if row else 0
        except sqlite3.OperationalError as exc:
            if "no such table: wake_offline_mentions" in str(exc).lower():
                return 0
            raise


class RenewAuditAggregator:
    """60s 续租审计窗口聚合；flush 逐条成功再扣减、严守 deadline 且不丢计数。"""

    def __init__(self, emit_fn, clock, *, window_s: float = RENEW_AUDIT_WINDOW_S):
        self._emit = emit_fn
        self._clock = clock
        self.window_s = float(window_s)
        self._lock = threading.RLock()
        self._pending: dict[tuple[str, str], dict] = {}
        self._inflight: set[tuple[str, str]] = set()

    def record(self, auth, lease_id: str, actor: str, instance_id: str, now=None):
        now = self._clock() if now is None else float(now)
        key = (str(instance_id), str(lease_id))
        old = None
        emit_rec = None
        with self._lock:
            rec = self._pending.get(key)
            if rec is not None and now - rec["start"] > self.window_s:
                old = rec
                self._pending.pop(key, None)
                rec = None
            if rec is None:
                rec = {"start": now, "count": 0, "auth": dict(auth or {}),
                       "actor": str(actor or ""), "lease_id": str(lease_id),
                       "instance_id": str(instance_id)}
                self._pending[key] = rec
            rec["count"] += 1
            rec["auth"] = dict(auth or {})
            rec["actor"] = str(actor or "")
            if now - rec["start"] >= self.window_s:
                emit_rec = rec
                self._pending.pop(key, None)
        for item in (old, emit_rec):
            if item is not None:
                try:
                    self._emit(item)
                except Exception:
                    with self._lock:
                        cur = self._pending.get(key)
                        if cur is None:
                            self._pending[key] = item
                        else:
                            cur["count"] = int(cur.get("count") or 0) + int(item.get("count") or 0)

    def flush(self, now=None, *, all_pending: bool = False, deadline_s: float = 0.2) -> int:
        now = self._clock() if now is None else float(now)
        started = time.monotonic()
        limit = max(0.0, float(deadline_s))
        sent = 0
        while True:
            remaining = limit - (time.monotonic() - started)
            if remaining <= 0:
                break
            with self._lock:
                key = None
                rec = None
                for k, r in list(self._pending.items()):
                    if k in self._inflight:
                        continue
                    if all_pending or now - r["start"] >= self.window_s:
                        key, rec = k, r
                        break
                if rec is None:
                    break
                self._inflight.add(key)
                snap = {"start": rec["start"], "count": int(rec["count"]),
                        "auth": dict(rec.get("auth") or {}),
                        "actor": rec.get("actor", ""),
                        "lease_id": rec.get("lease_id", ""),
                        "instance_id": rec.get("instance_id", "")}
            done = threading.Event()
            failed = [False]

            def _work(key=key, snap=snap, rec=rec):
                ok = False
                try:
                    self._emit(snap)
                    ok = True
                except Exception:
                    failed[0] = True
                with self._lock:
                    if ok:
                        cur = self._pending.get(key)
                        if cur is rec:
                            rem = int(cur.get("count") or 0) - int(snap.get("count") or 0)
                            if rem <= 0:
                                self._pending.pop(key, None)
                            else:
                                cur["count"] = rem
                    self._inflight.discard(key)
                done.set()

            threading.Thread(target=_work, daemon=True).start()
            done.wait(remaining)
            if not done.is_set():
                break
            if failed[0]:
                break
            sent += 1
        return sent

    def pop_for_lease(self, lease_id: str) -> list[dict]:
        with self._lock:
            keys = [k for k in self._pending if k[1] == str(lease_id)]
            return [self._pending.pop(k) for k in keys]

    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending)
