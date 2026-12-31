"""批39 T2：云端 MCP 统一信箱数据层（从 webui_archive.py 拆出的 Mixin）。

边界（spec §三 T2 / 契约 B）：
  · `Archive(McpArchiveMixin)` 继承后对外方法名与签名 100% 不变；
  · 本模块只依赖 `self.db` / `self._lock`，绝不反向 import `webui_archive`；
  · `McpStoreError` 由 `webui_archive` re-export（工具层 import 路径零改）；
  · `mcp_read` 只记归属 `(ns, to_id=seat_id, direction='inbox')` 的私信，
    群消息/跨席/伪造 id 一律不落（批39 V-2-2 ②③）；
  · 批68（schema v3）：`mcp_ack_tokens` 已随 v3 迁移 `DROP TABLE IF EXISTS` 物理清场。
"""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timedelta, timezone

from common_config import now_iso
from common_proto import dumps
from msg_semantics import (ack_for_list, advance_vec, checked_msg_id_prefix,
                           outbox_settlement_action, prefix_bounds, validate_vec)
from webui_archive_migrate import MCP_V2_DDL
from v2_addressing import MSG_ID_RE
import webui_name_map as _name_map

_LOG = logging.getLogger(__name__)


class McpStoreError(ValueError):
    """云端 MCP 数据层业务错误（code 直接进工具层 error_code；可选 details 供工具层透传）。"""

    def __init__(self, code: str, message: str, *, details=None, hint: str | None = None):
        super().__init__(message)
        self.code, self.message = code, message
        self.details = details
        self.hint = hint


def _iso_before(seconds: float) -> str:
    """`now - seconds` 的定宽本地 ISO（与 now_iso 同写者同格式，可直接字典序比较）。"""
    return (datetime.now(timezone.utc).astimezone()
            - timedelta(seconds=float(seconds))).isoformat(timespec="seconds")


def _iso_after(seconds: float) -> str:
    return (datetime.now(timezone.utc).astimezone()
            + timedelta(seconds=float(seconds))).isoformat(timespec="seconds")


def _safe_ack_for(text) -> list[str]:
    try:
        return ack_for_list(json.loads(text or "[]"))
    except (TypeError, ValueError):
        return []


def _prefix_or_raise(raw) -> str:
    try:
        return checked_msg_id_prefix(raw)
    except ValueError as exc:
        raise McpStoreError("invalid_args", str(exc)) from exc


def _origin_sql_filter(origin_instance) -> tuple[str, tuple]:
    if origin_instance in (None, ""):
        return "", ()
    if not isinstance(origin_instance, str):
        raise McpStoreError("invalid_args", "origin_instance 必须是字符串")
    return " AND origin_instance=?", (origin_instance,)


class McpArchiveMixin:
    """6 张 MCP 表（4 既有 + 2 增量）与批 63/68 结构及 mcp_* 查询方法。"""

    _ACK_SQL = ("(CASE WHEN COALESCE(m.kind, '') != '' THEN m.kind <> 'ack'"
                " ELSE NOT (lower(m.body) GLOB 'ack:*' AND length(m.body)>=12"
                " AND substr(lower(m.body),5) NOT GLOB '*[^0-9a-f]*') END)")

    def _mcp_init_schema(self) -> None:
        """6 张 MCP 表（绝不改既有表语义）v2 结构 DDL（单一真源 `MCP_V2_DDL`）。"""
        for _ddl in MCP_V2_DDL.values():
            self.db.execute(_ddl)

    @staticmethod
    def _mcp_group_item(r) -> dict:
        try:
            mentions = json.loads(r[6] or "[]")
        except (TypeError, ValueError):
            mentions = []
        return {"seq": int(r[0]), "id": r[1], "ts": r[2], "sender": r[3] or "",
                "from_ns": r[4], "mention_all": bool(r[7]), "body": r[5] or "",
                "mentions": mentions if isinstance(mentions, list) else [],
                "origin_instance": r[8] if len(r) > 8 else "local"}

    def mcp_ensure_watermark(self, ns, seat_id, window_s):
        """首次原子落 now-window；非首次绝不重置。"""
        with self._lock:
            row = self.db.execute("SELECT since_ts FROM mcp_seat_watermark WHERE ns=? AND seat_id=?", (ns, seat_id)).fetchone()
            if row:
                return str(row[0]), False
            since = _iso_before(window_s)
            cur = self.db.execute("INSERT OR IGNORE INTO mcp_seat_watermark (ns, seat_id, since_ts, created_at) VALUES (?,?,?,?)", (ns, seat_id, since, now_iso()))
            self.db.commit()
        return since, cur.rowcount > 0

    def _group_rk(self, ns, room, room_key=None) -> str:
        return str(room_key) if room_key else f"{getattr(self, 'instance_id', None) or 'local'}:{ns}/{room}"

    def mcp_ensure_group_cursor(self, ns, seat_id, room, window_s, *, room_key=None):
        """首次把群游标钉在水位前 MAX(seq)；同 `(ns, seat_id, room)` 游标绑定单一 `room_key` 防异键混流。"""
        rk = self._group_rk(ns, room, room_key)
        with self._lock:
            row = self.db.execute("SELECT last_seq, room_key FROM mcp_group_cursor WHERE ns=? AND seat_id=? AND room=?", (ns, seat_id, room)).fetchone()
            if row:
                cur_rk = str(row[1] or "")
                if cur_rk and cur_rk != rk:
                    raise McpStoreError("semantic_conflict", f"群游标 room_key 不一致：{cur_rk} != {rk}")
                if not cur_rk:
                    self.db.execute("UPDATE mcp_group_cursor SET room_key=? WHERE ns=? AND seat_id=? AND room=?", (rk, ns, seat_id, room))
                    self.db.commit()
                return int(row[0]), False
            since = _iso_before(window_s)
            row = self.db.execute("SELECT COALESCE(MAX(seq),0) FROM group_messages WHERE ns=? AND room=? AND received_at < ? AND room_key IN (?, '')", (ns, room, since, rk)).fetchone()
            seq = int(row[0]) if row else 0
            vrows = self.db.execute("SELECT origin_instance, MAX(origin_seq) FROM group_messages WHERE ns=? AND room=? AND seq<=? AND room_key IN (?, '') GROUP BY origin_instance", (ns, room, seq, rk)).fetchall()
            vec = {str(r[0]): int(r[1] or 0) for r in vrows if int(r[1] or 0) > 0}
            cur = self.db.execute("INSERT OR IGNORE INTO mcp_group_cursor (ns, seat_id, room, last_seq, updated_at, room_key, vec_json) VALUES (?,?,?,?,?,?,?)", (ns, seat_id, room, seq, now_iso(), rk, dumps(vec)))
            self.db.commit()
        return seq, cur.rowcount > 0

    def mcp_unread_private(self, ns, seat_id, *, since_ts, limit):
        """私信未读：LIMIT + 独立 COUNT，绝不 load-all。"""
        where = (" FROM messages m WHERE m.ns=? AND m.to_id=? AND m.direction='inbox'"
                 " AND m.received_at >= ? AND NOT EXISTS (SELECT 1 FROM mcp_read r"
                 " WHERE r.ns=m.ns AND r.seat_id=m.to_id"
                 " AND r.origin_instance=m.origin_instance AND r.msg_id=m.msg_id) AND " + self._ACK_SQL)
        args = (ns, seat_id, since_ts)
        with self._lock:
            total = int(self.db.execute("SELECT COUNT(*)" + where, args).fetchone()[0])
            rows = self.db.execute("SELECT m.msg_id, m.ts, m.from_id, m.from_ns, m.reply_to, m.body, m.origin_instance" + where + " ORDER BY m.received_at, m.rowid LIMIT ?", args + (max(0, int(limit)),)).fetchall()
        return [{"id": r[0], "ts": r[1], "sender": r[2], "from_ns": r[3],
                 "reply_to": r[4], "body": r[5], "origin_instance": r[6]} for r in rows], total

    def mcp_list_private(self, ns, seat_id, *, since_ts, limit, include_read=True):
        """本席 inbox 历史（含 read 标记），最近优先。"""
        where = (" FROM messages m LEFT JOIN mcp_read r"
                 " ON r.ns=m.ns AND r.seat_id=m.to_id"
                 " AND r.origin_instance=m.origin_instance AND r.msg_id=m.msg_id"
                 " WHERE m.ns=? AND m.to_id=? AND m.direction='inbox' AND "
                 + self._ACK_SQL)
        args: list = [ns, seat_id]
        if since_ts:
            where += " AND m.received_at >= ?"
            args.append(since_ts)
        if not include_read:
            where += " AND r.msg_id IS NULL"
        sql = ("SELECT m.msg_id, m.ts, m.from_id, m.from_ns, m.reply_to, m.body,"
               " (r.msg_id IS NOT NULL), m.origin_instance" + where
               + " ORDER BY m.received_at DESC, m.rowid DESC LIMIT ?")
        with self._lock:
            rows = self.db.execute(sql, tuple(args) + (max(0, int(limit)),)).fetchall()
        return [{"id": r[0], "ts": r[1], "sender": r[2], "from_ns": r[3],
                 "reply_to": r[4], "body": r[5], "read": bool(r[6]), "origin_instance": r[7]} for r in rows]

    def mcp_get_private(self, ns, seat_id, msg_id):
        """本席 inbox 单查（半开区间索引前缀查）；跨席/不存在返 None，跨来源同 id 歧义报错。"""
        p = _prefix_or_raise(msg_id)
        if not p:
            return None
        lo, hi = prefix_bounds(p)
        hi_sql, hi_args = (" AND m.msg_id<?", (hi,)) if hi is not None else ("", ())
        where = (" FROM messages m WHERE m.ns=? AND m.to_id=? AND m.msg_id>=?" + hi_sql +
                 " AND m.direction='inbox' AND " + self._ACK_SQL)
        args = (ns, seat_id, lo) + hi_args
        sql = ("SELECT m.msg_id, m.origin_instance, m.ts, m.from_id, m.from_ns, m.reply_to, m.body,"
               " EXISTS(SELECT 1 FROM mcp_read r WHERE r.ns=m.ns AND r.seat_id=m.to_id"
               " AND r.origin_instance=m.origin_instance AND r.msg_id=m.msg_id)" + where
               + " ORDER BY m.msg_id, m.origin_instance LIMIT 11")
        with self._lock:
            rows = self.db.execute(sql, args).fetchall()
        r = self._mcp_pick([x for x in rows if str(x[0]).startswith(p)], p)
        if r is None:
            return None
        return {"id": r[0], "ts": r[2], "sender": r[3], "from_ns": r[4],
                "reply_to": r[5], "body": r[6], "read": bool(r[7]), "origin_instance": r[1]}

    def mcp_get_group(self, ns, msg_id, *, room=None):
        """群聊精确单查（idx_group_messages_ns_msgid）；前缀多命中报 ambiguous_target。"""
        p = _prefix_or_raise(msg_id)
        if not p: return None
        lo, hi = prefix_bounds(p)
        cond, args = " WHERE ns=? AND msg_id>=?", [ns, lo]
        if hi is not None: cond += " AND msg_id<?"; args.append(hi)
        if room: cond += " AND room=?"; args.append(str(room))
        sql = ("SELECT msg_id, origin_instance, seq, ts, from_id, from_ns, body, mentions,"
               " mention_all, room FROM group_messages" + cond
               + " ORDER BY msg_id, origin_instance LIMIT 11")
        with self._lock: rows = self.db.execute(sql, tuple(args)).fetchall()
        r = self._mcp_pick([x for x in rows if str(x[0]).startswith(p)], p)
        if r is None: return None
        return {**self._mcp_group_item((r[2], r[0], r[3], r[4], r[5], r[6], r[7], r[8], r[1])),
                "msg_id": r[0], "room": r[9]}

    def mcp_group_after_limited(self, ns, room, after_seq, limit):
        with self._lock:
            rows = self.db.execute("SELECT seq, msg_id, ts, from_id, from_ns, body, mentions, mention_all, origin_instance FROM group_messages WHERE ns=? AND room=? AND seq > ? ORDER BY seq ASC LIMIT ?", (ns, room, int(after_seq), max(0, int(limit)))).fetchall()
        return [self._mcp_group_item(r) for r in rows]

    def mcp_count_group_after(self, ns, room, after_seq):
        with self._lock:
            return int(self.db.execute("SELECT COUNT(*) FROM group_messages WHERE ns=? AND room=? AND seq > ?", (ns, room, int(after_seq))).fetchone()[0])

    def mcp_group_history(self, ns, room, *, limit, since_ts=None):
        cond, args = " WHERE ns=? AND room=?", [ns, room]
        if since_ts:
            cond += " AND received_at >= ?"; args.append(since_ts)
        with self._lock:
            total = int(self.db.execute("SELECT COUNT(*) FROM group_messages" + cond, tuple(args)).fetchone()[0])
            rows = self.db.execute("SELECT seq, msg_id, ts, from_id, from_ns, body, mentions, mention_all, origin_instance FROM group_messages" + cond + " ORDER BY seq DESC LIMIT ?", tuple(args) + (max(1, int(limit)),)).fetchall()
        return [self._mcp_group_item(r) for r in reversed(rows)], total

    def mcp_consume_group_unread(self, ns, seat_id, room="default", *,
                                 window_s=3600.0, room_key=None) -> tuple[int, int]:
        """同锁原子快照汇报默认房间群红点并推进 `last_seq + vec_json`（D-1=A）。"""
        rk, now = self._group_rk(ns, room, room_key), now_iso()
        with self._lock:
            row = self.db.execute("SELECT last_seq, vec_json, room_key FROM mcp_group_cursor WHERE ns=? AND seat_id=? AND room=?", (ns, seat_id, room)).fetchone()
            need_commit = False
            if row:
                cur_rk = str(row[2] or "")
                if cur_rk and cur_rk != rk:
                    raise McpStoreError("semantic_conflict", f"群游标 room_key 不一致：{cur_rk} != {rk}")
                cur_seq, cur_rk, need_commit = int(row[0] or 0), cur_rk or rk, not bool(cur_rk)
                try: cur_vec = validate_vec(json.loads(row[1] or "{}"))
                except (TypeError, ValueError): cur_vec = {}
            else:
                since = _iso_before(window_s)
                hw = self.db.execute("SELECT COALESCE(MAX(seq),0) FROM group_messages WHERE ns=? AND room=? AND received_at < ?", (ns, room, since)).fetchone()
                cur_seq, cur_rk, need_commit = (int(hw[0]) if hw else 0), rk, True
                vrows = self.db.execute("SELECT origin_instance, MAX(origin_seq) FROM group_messages WHERE ns=? AND room=? AND seq<=? GROUP BY origin_instance", (ns, room, cur_seq)).fetchall()
                cur_vec = {str(r[0]): int(r[1] or 0) for r in vrows if int(r[1] or 0) > 0}
                self.db.execute("INSERT OR IGNORE INTO mcp_group_cursor (ns, seat_id, room, last_seq, updated_at, room_key, vec_json) VALUES (?,?,?,?,?,?,?)", (ns, seat_id, room, cur_seq, now, cur_rk, dumps(cur_vec)))
            mx = self.db.execute("SELECT COALESCE(MAX(seq),0) FROM group_messages WHERE ns=? AND room=?", (ns, room)).fetchone()
            target_hw = int(mx[0]) if mx else 0
            unread = (int(self.db.execute("SELECT COUNT(*) FROM group_messages WHERE ns=? AND room=? AND seq>? AND seq<=?", (ns, room, cur_seq, target_hw)).fetchone()[0]) if target_hw > cur_seq else 0)
            if unread > 0:
                vrows = self.db.execute("SELECT origin_instance, MAX(origin_seq) FROM group_messages WHERE ns=? AND room=? AND seq<=? GROUP BY origin_instance", (ns, room, target_hw)).fetchall()
                new_vec = dict(cur_vec)
                for r in vrows:
                    if int(r[1] or 0) > 0: new_vec = advance_vec(new_vec, str(r[0]), int(r[1]))
                cur_seq = max(cur_seq, target_hw)
                self.db.execute("INSERT INTO mcp_group_cursor (ns, seat_id, room, last_seq, updated_at, room_key, vec_json) VALUES (?,?,?,?,?,?,?) ON CONFLICT(ns, seat_id, room) DO UPDATE SET last_seq=excluded.last_seq, updated_at=excluded.updated_at, room_key=excluded.room_key, vec_json=excluded.vec_json", (ns, seat_id, room, cur_seq, now, cur_rk, dumps(new_vec)))
                self.db.commit()
            elif need_commit:
                if row and not str(row[2] or ""):
                    self.db.execute("UPDATE mcp_group_cursor SET room_key=? WHERE ns=? AND seat_id=? AND room=?", (cur_rk, ns, seat_id, room))
                self.db.commit()
        return cur_seq, unread

    def mcp_mark_read(self, ns, seat_id, msg_id, *, origin_instance: str | None = None):
        """只标归属本席 inbox 的私信；群/跨席 id 返回 False。"""
        o_sql = " AND m.origin_instance=?" if origin_instance is not None else ""
        o_args = (str(origin_instance),) if origin_instance is not None else ()
        with self._lock:
            cur = self.db.execute("INSERT OR IGNORE INTO mcp_read (ns, seat_id, origin_instance, msg_id, read_at) SELECT ?, ?, m.origin_instance, m.msg_id, ? FROM messages m WHERE m.msg_id=? AND m.ns=? AND m.to_id=? AND m.direction='inbox'" + o_sql, (ns, seat_id, now_iso(), str(msg_id), ns, seat_id) + o_args)
            self.db.commit()
        return cur.rowcount > 0

    def mcp_mark_read_batch(self, ns, seat_id, items) -> list[tuple[str, str]]:
        """按 `(origin_instance, msg_id)` 成对批量标读；返回新标读 `[(msg_id, origin_instance)]`。"""
        pairs = [((str(it[0]) if it[0] is not None else None), str(it[1] or "").strip()) if isinstance(it, (tuple, list)) and len(it) == 2 else (None, str(it or "").strip()) for it in (items or ())]
        pairs = [(o, m) for o, m in pairs if m]
        if not pairs: return []
        now, newly = now_iso(), []
        with self._lock:
            for orig, mid in pairs:
                if orig is not None:
                    cur = self.db.execute("INSERT OR IGNORE INTO mcp_read (ns, seat_id, origin_instance, msg_id, read_at) SELECT ?, ?, m.origin_instance, m.msg_id, ? FROM messages m WHERE m.ns=? AND m.to_id=? AND m.direction='inbox' AND m.origin_instance=? AND m.msg_id=?", (ns, seat_id, now, ns, seat_id, orig, mid))
                    if cur.rowcount > 0: newly.append((mid, orig))
                else:
                    for (ro,) in self.db.execute("SELECT m.origin_instance FROM messages m WHERE m.ns=? AND m.to_id=? AND m.direction='inbox' AND m.msg_id=?", (ns, seat_id, mid)).fetchall():
                        cur = self.db.execute("INSERT OR IGNORE INTO mcp_read (ns, seat_id, origin_instance, msg_id, read_at) VALUES (?,?,?,?,?)", (ns, seat_id, str(ro), mid, now))
                        if cur.rowcount > 0: newly.append((mid, str(ro)))
            self.db.commit()
        return newly

    @staticmethod
    def _mcp_pick(rows, exact, *, origin_idx=1):
        """精确全 id 优先；按 `(origin_instance, msg_id)` 去重判唯一前缀，跨来源同 id 不折叠，多命中附候选。"""
        exact_rows = [r for r in rows if r[0] == exact]
        pool = exact_rows or rows
        by_key: dict = {}
        for r in pool:
            by_key.setdefault((str(r[origin_idx]), str(r[0])), r)
        items = list(by_key.items())
        if len(items) > 1:
            cands = [{"origin_instance": k[0], "msg_id": k[1]} for k, _ in items[:10]]
            msg = "消息前缀命中多条（跨来源请指定来源或更长前缀）：" + ", ".join(
                f"{c['origin_instance']}:{c['msg_id'][:12]}" for c in cands)
            raise McpStoreError("ambiguous_target", msg,
                                details={"candidates": cands, "prefix": str(exact)})
        return items[0][1] if items else None

    def mcp_lookup_private_prefix(self, ns, seat_id, prefix, *, origin_instance: str | None = None):
        p = _prefix_or_raise(prefix)
        if not p:
            return None
        lo, hi = prefix_bounds(p)
        hi_sql, hi_args = (" AND msg_id<?", (hi,)) if hi is not None else ("", ())
        o_sql, o_args = _origin_sql_filter(origin_instance)
        with self._lock:
            rows = self.db.execute("SELECT msg_id, origin_instance, ns, from_id, from_ns, to_id, reply_to, body FROM messages WHERE ns=? AND to_id=? AND msg_id>=?" + hi_sql + o_sql + " ORDER BY msg_id, origin_instance LIMIT 11", (ns, seat_id, lo) + hi_args + o_args).fetchall()
        r = self._mcp_pick([x for x in rows if str(x[0]).startswith(p)], p)
        return None if r is None else {"msg_id": r[0], "origin_instance": r[1], "ns": r[2],
                                       "from_id": r[3], "from_ns": r[4], "to_id": r[5],
                                       "reply_to": r[6], "body": r[7]}

    def mcp_lookup_group_prefix(self, ns, prefix, *, origin_instance: str | None = None):
        p = _prefix_or_raise(prefix)
        if not p:
            return None
        lo, hi = prefix_bounds(p)
        hi_sql, hi_args = (" AND msg_id<?", (hi,)) if hi is not None else ("", ())
        o_sql, o_args = _origin_sql_filter(origin_instance)
        with self._lock:
            rows = self.db.execute("SELECT msg_id, origin_instance, seq, ns, room, from_id, from_ns, body, reply_to, mentions, mention_all FROM group_messages WHERE ns=? AND msg_id>=?" + hi_sql + o_sql + " ORDER BY msg_id, origin_instance LIMIT 11", (ns, lo) + hi_args + o_args).fetchall()
        r = self._mcp_pick([x for x in rows if str(x[0]).startswith(p)], p)
        if r is None:
            return None
        try:
            mentions = json.loads(r[9] or "[]")
        except (TypeError, ValueError):
            mentions = []
        return {"seq": int(r[2]), "msg_id": r[0], "origin_instance": r[1],
                "ns": r[3], "room": r[4], "from_id": r[5], "from_ns": r[6],
                "body": r[7], "reply_to": r[8],
                "mentions": mentions if isinstance(mentions, list) else [],
                "mention_all": bool(r[10])}

    def mcp_agent_allow(self, ns, seat_id, broadcast=False):
        with self._lock:
            self.db.execute("INSERT INTO mcp_agents (ns, seat_id, broadcast, created_at) VALUES (?,?,?,?) ON CONFLICT(ns, seat_id) DO UPDATE SET broadcast=excluded.broadcast", (ns, seat_id, 1 if broadcast else 0, now_iso()))
            try:
                if _name_map.has_name_map_tables(self.db):
                    _name_map.ensure_seat_if_absent(
                        self.db, str(getattr(self, "instance_id", None) or "local"),
                        ns, seat_id, name=seat_id)
            except Exception as exc:  # noqa: BLE001 — 映射补登失败不得阻断授权写入
                _LOG.warning("mcp_agent_allow name_map ensure failed %s/%s: %s",
                             ns, seat_id, exc)
            self.db.commit()

    def mcp_agent_revoke(self, ns, seat_id):
        with self._lock:
            cur = self.db.execute("DELETE FROM mcp_agents WHERE ns=? AND seat_id=?", (ns, seat_id))
            self.db.commit()
        return int(cur.rowcount)

    def mcp_agent_list(self):
        with self._lock:
            rows = self.db.execute("SELECT ns, seat_id, broadcast, created_at FROM mcp_agents ORDER BY ns, seat_id").fetchall()
        return [{"ns": r[0], "seat_id": r[1], "broadcast": bool(r[2]), "created_at": r[3]} for r in rows]

    def mcp_known_ns(self):
        inst = str(getattr(self, "instance_id", None) or "local")
        with self._lock:
            rows = self.db.execute(
                "SELECT ns FROM seats UNION SELECT ns FROM mcp_agents"
                " UNION SELECT space_id FROM spaces WHERE instance_id=?", (inst,))
            return {r[0] for r in rows}

    def mcp_seat_candidates(self, seat_id):
        with self._lock:
            rows = self.db.execute("SELECT ns FROM seats WHERE seat_id=? UNION SELECT ns FROM mcp_agents WHERE seat_id=? LIMIT 64", (seat_id, seat_id)).fetchall()
            if not rows:
                rows = self.db.execute("SELECT ns FROM messages WHERE from_id=? OR to_id=? UNION SELECT ns FROM group_messages WHERE from_id=? LIMIT 64", (seat_id, seat_id, seat_id)).fetchall()
        return sorted({r[0] for r in rows})

    def mcp_seat_known(self, ns, seat_id):
        inst = str(getattr(self, "instance_id", None) or "local")
        with self._lock:
            row = self.db.execute(
                "SELECT 1 FROM agents WHERE instance_id=? AND space_id=? AND seat_id=?"
                " UNION ALL SELECT 1 FROM seats WHERE ns=? AND seat_id=?"
                " UNION ALL SELECT 1 FROM mcp_agents WHERE ns=? AND seat_id=?"
                " UNION ALL SELECT 1 FROM messages WHERE ns=? AND (from_id=? OR to_id=?)"
                " UNION ALL SELECT 1 FROM group_messages WHERE ns=? AND from_id=? LIMIT 1",
                (inst, ns, seat_id, ns, seat_id, ns, seat_id,
                 ns, seat_id, seat_id, ns, seat_id)).fetchone()
        return row is not None

    def mcp_abort(self):
        with self._lock: self.db.rollback()

    def mcp_group_cursor(self, ns, seat_id, room):
        with self._lock:
            row = self.db.execute("SELECT last_seq FROM mcp_group_cursor WHERE ns=? AND seat_id=? AND room=?", (ns, seat_id, room)).fetchone()
        return int(row[0]) if row else 0

    def mcp_peer_rows(self, ns, *, include_archived=False, limit=None, instance_id=None):
        """默认只回本实例活跃行；limit=每空间最多回多少个完整席位（不拆半行）。"""
        q = "SELECT seat_id, kind, payload FROM seats WHERE ns=? AND instance_id=?"
        inst = str(instance_id or getattr(self, "instance_id", None) or "local")
        if not include_archived:
            q += " AND archived_at IS NULL"
        cut = None
        if limit is not None:
            cut = int(limit)
            if cut < 0:
                raise McpStoreError("limit-negative", "limit 不得为负")
            q += " ORDER BY seat_id, kind"
        with self._lock:
            rows = self.db.execute(q, (ns, inst)).fetchall()
        if cut is not None:
            seats = sorted({r[0] for r in rows})[:cut]
            rows = [r for r in rows if r[0] in seats]
        return list(rows)

    # ── 批 62 D-10：mcp_outbox / mcp_idempotency 与纯 SELECT 读腿 ──
    def mcp_peek_watermark(self, ns, seat_id):
        """只读查看水位行（缺失返回 None）；bus_query 绝不建行。"""
        with self._lock:
            row = self.db.execute(
                "SELECT since_ts FROM mcp_seat_watermark WHERE ns=? AND seat_id=?",
                (ns, seat_id)).fetchone()
        return str(row[0]) if row else None

    def mcp_peek_group_cursor(self, ns, seat_id, room):
        """只读查看群游标（缺失返回 None）；bus_query 绝不建行。"""
        with self._lock:
            row = self.db.execute(
                "SELECT last_seq FROM mcp_group_cursor WHERE ns=? AND seat_id=? AND room=?",
                (ns, seat_id, room)).fetchone()
        return int(row[0]) if row else None

    def mcp_query_messages(self, ns, seat_id, *, since_ts, include_read, limit):
        """纯 SELECT 私信检索（含 read 标记与 inbox 方向），零写入。"""
        where = (" FROM messages m LEFT JOIN mcp_read r"
                 " ON r.ns=m.ns AND r.seat_id=m.to_id"
                 " AND r.origin_instance=m.origin_instance AND r.msg_id=m.msg_id"
                 " WHERE m.ns=? AND m.to_id=? AND m.direction='inbox' AND "
                 + self._ACK_SQL)
        args = [ns, seat_id]
        if since_ts:
            where += " AND m.received_at >= ?"
            args.append(since_ts)
        if not include_read:
            where += " AND r.msg_id IS NULL"
        with self._lock:
            total = int(self.db.execute(
                "SELECT COUNT(*)" + where, tuple(args)).fetchone()[0])
            rows = self.db.execute(
                "SELECT m.msg_id, m.ts, m.from_id, m.from_ns, m.reply_to, m.body,"
                " (r.msg_id IS NOT NULL), m.origin_instance" + where
                + " ORDER BY m.received_at DESC, m.rowid DESC LIMIT ?",
                tuple(args) + (max(0, int(limit)),)).fetchall()
        return [{"id": x[0], "ts": x[1], "sender": x[2], "from_ns": x[3],
                 "to": seat_id, "direction": "inbox", "reply_to": x[4],
                 "body": x[5], "read": bool(x[6]), "origin_instance": x[7]} for x in rows], total

    def mcp_outbox_add(self, msg_id, *, instance, ns, seat_id, recipient,
                       kind, room=None, sent_at, recipient_instance=None,
                       recipient_ns=None, recipient_seat=None):
        """发信台账落一行；正确解析 `<instance>:<ns>/<seat>` 目标三元组，无显式来源实例才落本实例。"""
        recip = str(recipient)
        is_grp = recip.startswith("group:") or (not recip and room is not None)
        rns, rseat = str(recipient_ns or ""), str(recipient_seat or "")
        r_inst = str(recipient_instance or "")
        room_v = (str(room) if room is not None else
                  (recip.split(":", 1)[1] if recip.startswith("group:") and ":" in recip else None))
        if not is_grp and "/" in recip:
            pns, _, pseat = recip.rpartition("/")
            if ":" in pns:
                pinst, _, pns = pns.partition(":")
                if pinst:
                    r_inst = pinst
            rns = rns or pns
            rseat = rseat or pseat
        r_inst = r_inst or str(instance or getattr(self, "instance_id", None) or "local")
        with self._lock:
            self.db.execute(
                "INSERT OR IGNORE INTO mcp_outbox (msg_id, instance, ns, seat_id,"
                " recipient, kind, room, sent_at, confirmed_at, replied_at,"
                " reply_msg_id, settle_at, created_at, recipient_instance,"
                " recipient_ns, recipient_seat) VALUES (?,?,?,?,?,?,?,?,NULL,NULL,NULL,NULL,?,?,?,?)",
                (str(msg_id), str(instance), ns, seat_id, recip,
                 str(kind), room_v, str(sent_at), now_iso(), r_inst, rns, rseat))
            self.db.commit()

    def mcp_outbox_mark_replied(self, orig_msg_id, reply_msg_id, *, instance=None):
        """收到 reply_to 时按 `(instance, msg_id)` 回填原发信台账 replied_at / reply_msg_id（首写不覆盖）。"""
        inst = str(instance or getattr(self, "instance_id", None) or "local")
        with self._lock:
            cur = self.db.execute(
                "UPDATE mcp_outbox SET replied_at=COALESCE(replied_at, ?),"
                " reply_msg_id=COALESCE(reply_msg_id, ?) WHERE instance=? AND msg_id=?",
                (now_iso(), str(reply_msg_id), inst, str(orig_msg_id)))
            self.db.commit()
        return cur.rowcount > 0

    def mcp_outbox_settle_inbound(self, payload) -> dict:
        """入站 ack/业务回信的三元组绑定核销（核对发送方三元组 == 原信目标三元组，防第三方冒充）。"""
        p = payload if isinstance(payload, dict) else {}
        cand: list[str] = []

        def _add(v):
            if isinstance(v, str) and MSG_ID_RE.fullmatch(v) and v not in cand:
                cand.append(v)

        _add(p.get("reply_to"))
        for x in ack_for_list(p.get("ack_for")):
            _add(x)
        kind = p.get("kind")
        body = str(p.get("body") or "")
        if kind in (None, "") and body.startswith("ack:"):
            b = body[4:].strip()
            if MSG_ID_RE.fullmatch(b):
                _add(b)
        if not cand:
            return {"confirmed": 0, "replied": 0}
        ph = ",".join("?" * len(cand))
        now = now_iso()
        cols = ("instance, msg_id, ns, seat_id, recipient, room, confirmed_at,"
                " replied_at, recipient_instance, recipient_ns, recipient_seat")
        with self._lock:
            try:
                rows = self.db.execute(f"SELECT {cols} FROM mcp_outbox WHERE msg_id IN ({ph})", tuple(cand)).fetchall()
                n_ack = n_reply = 0
                for r in rows:
                    row = dict(zip(cols.split(", "), r))
                    act = outbox_settlement_action(
                        p, row, local_instance=str(getattr(self, "instance_id", None) or "local"))
                    if act is None:
                        continue
                    if act[0] == "ack":
                        cur = self.db.execute("UPDATE mcp_outbox SET confirmed_at=COALESCE(confirmed_at, ?), ack_msg_id=COALESCE(ack_msg_id, ?) WHERE instance=? AND msg_id=?", (now, act[1], row["instance"], row["msg_id"]))
                        n_ack += max(0, int(cur.rowcount))
                    else:
                        cur = self.db.execute("UPDATE mcp_outbox SET confirmed_at=COALESCE(confirmed_at, ?), replied_at=COALESCE(replied_at, ?), reply_msg_id=COALESCE(reply_msg_id, ?) WHERE instance=? AND msg_id=?", (now, now, act[1], row["instance"], row["msg_id"]))
                        n_reply += max(0, int(cur.rowcount))
                self.db.commit()
            except Exception:
                if self.db.in_transaction:
                    self.db.rollback()
                raise
        return {"confirmed": n_ack, "replied": n_reply}

    def mcp_outbox_query(self, *, instance, ns, seat_id, room=None,
                         unreplied_only=False, since=None, limit=50):
        """纯 SELECT 查发信台账（bus_query scope=outbox）。"""
        where = " FROM mcp_outbox WHERE instance=? AND ns=? AND seat_id=?"
        args: list = [str(instance), ns, seat_id]
        if room is not None:
            where += " AND room=?"
            args.append(str(room))
        if unreplied_only:
            where += " AND replied_at IS NULL AND settle_at IS NULL"
        if since:
            where += " AND sent_at >= ?"
            args.append(str(since))
        with self._lock:
            total = int(self.db.execute(
                "SELECT COUNT(*)" + where, tuple(args)).fetchone()[0])
            rows = self.db.execute(
                "SELECT msg_id, recipient, sent_at, confirmed_at, replied_at,"
                " reply_msg_id, settle_at, recipient_instance, recipient_ns,"
                " recipient_seat, room" + where
                + " ORDER BY sent_at DESC, rowid DESC LIMIT ?",
                tuple(args) + (max(1, int(limit)),)).fetchall()
        return [{"msg_id": r[0], "recipient": r[1], "sent_at": r[2],
                 "confirmed_at": r[3], "replied_at": r[4],
                 "reply_msg_id": r[5], "settle_at": r[6],
                 "recipient_instance": r[7], "recipient_ns": r[8],
                 "recipient_seat": r[9], "room": r[10]} for r in rows], total

    def mcp_idempotency_get(self, *, instance, ns, seat_id, client_msg_id):
        """24h 幂等窗内取已完成首次 bus_send 结果（pending/过期/损坏返回 None，绝不返回空 `{}`）。"""
        with self._lock:
            row = self.db.execute(
                "SELECT result_json, expires_at, status FROM mcp_idempotency"
                " WHERE instance=? AND ns=? AND seat_id=? AND client_msg_id=?",
                (str(instance), ns, seat_id, str(client_msg_id))).fetchone()
        if not row or row[2] != "done" or str(row[1]) <= now_iso():
            return None
        try:
            val = json.loads(row[0])
        except (TypeError, ValueError):
            return None
        return val if isinstance(val, dict) else None

    def mcp_idempotency_put(self, *, instance, ns, seat_id, client_msg_id,
                            msg_id, result, ttl_s=86400.0):
        """持久化幂等键 → 首次发送结果（标记 `status='done'`；默认 24h）。"""
        now = now_iso()
        exp = _iso_after(ttl_s)
        with self._lock:
            self.db.execute(
                "INSERT INTO mcp_idempotency (instance, ns, seat_id, client_msg_id,"
                " msg_id, result_json, created_at, expires_at, status, updated_at)"
                " VALUES (?,?,?,?,?,?,?, ?, 'done', ?)"
                " ON CONFLICT(instance, ns, seat_id, client_msg_id) DO UPDATE SET"
                " msg_id=excluded.msg_id, result_json=excluded.result_json,"
                " created_at=excluded.created_at, expires_at=excluded.expires_at,"
                " status='done', updated_at=excluded.updated_at",
                (str(instance), ns, seat_id, str(client_msg_id), str(msg_id),
                 dumps(dict(result)), now, exp, time.time()))
            self.db.commit()

    def _mcp_idem_release_pending(self, key) -> None:
        """清理失败 `pending` 占位（释放路径尽力而为，不掩盖原始异常）。"""
        try:
            with self._lock:
                if self.db.in_transaction:
                    self.db.rollback()
                self.db.execute("BEGIN IMMEDIATE")
                try:
                    self.db.execute("DELETE FROM mcp_idempotency WHERE instance=? AND ns=? AND seat_id=? AND client_msg_id=? AND status='pending'", key)
                    self.db.commit()
                except BaseException:
                    if self.db.in_transaction:
                        self.db.rollback()
                    raise
        except Exception:
            pass

    def mcp_idempotency_run_once(
        self, instance: str, ns: str, seat_id: str, client_msg_id: str,
        produce_fn, *, ttl_s: float = 86400.0, wait_timeout_s: float = 10.0,
    ) -> dict:
        """`pending/done/release` 原子幂等运行原语：pending 用短 stale 租约防崩溃僵尸，done 用 `ttl_s`（默认 24h）。

        胜者锁外执行 `produce_fn` 并序列化/回写 `done`；`produce/dumps/UPDATE` 任一抛错立即删占位重抛；
        败者短轮询取一致结果、占位消失/租约过期重抢，超 `wait_timeout_s` 抛 `broker_unavailable`。
        """
        if float(wait_timeout_s) <= 0:
            raise ValueError("wait_timeout_s 必须为正数")
        lease_s = max(float(wait_timeout_s) * 3.0, 60.0)
        deadline = time.monotonic() + float(wait_timeout_s)
        key = (str(instance), str(ns), str(seat_id), str(client_msg_id))
        while True:
            won = False
            with self._lock:
                if self.db.in_transaction:
                    self.db.commit()
                self.db.execute("BEGIN IMMEDIATE")
                try:
                    self.db.execute("DELETE FROM mcp_idempotency WHERE instance=? AND ns=? AND seat_id=? AND client_msg_id=? AND expires_at <= ?", (*key, now_iso()))
                    cur = self.db.execute(
                        "INSERT OR IGNORE INTO mcp_idempotency"
                        " (instance, ns, seat_id, client_msg_id, msg_id, result_json,"
                        " created_at, expires_at, status, updated_at)"
                        " VALUES (?,?,?,?, '', '', ?, ?, 'pending', ?)",
                        (*key, now_iso(), _iso_after(lease_s), time.time()))
                    self.db.commit()
                    won = cur.rowcount == 1
                except BaseException:
                    if self.db.in_transaction:
                        self.db.rollback()
                    raise
            if won:
                try:
                    out_mid, result = produce_fn()
                    res_json = dumps(dict(result))
                    with self._lock:
                        if self.db.in_transaction:
                            self.db.commit()
                        self.db.execute("BEGIN IMMEDIATE")
                        self.db.execute("UPDATE mcp_idempotency SET status='done', msg_id=?, result_json=?, expires_at=?, updated_at=? WHERE instance=? AND ns=? AND seat_id=? AND client_msg_id=? AND status='pending'", (str(out_mid or ""), res_json, _iso_after(ttl_s), time.time(), *key))
                        self.db.commit()
                except BaseException:
                    self._mcp_idem_release_pending(key)
                    raise
                return result
            while time.monotonic() < deadline:
                with self._lock:
                    row = self.db.execute("SELECT status, result_json, expires_at FROM mcp_idempotency WHERE instance=? AND ns=? AND seat_id=? AND client_msg_id=?", key).fetchone()
                if row is None or str(row[2]) <= now_iso():
                    break
                if row[0] == "done":
                    try:
                        val = json.loads(row[1])
                    except (TypeError, ValueError) as exc:
                        raise McpStoreError("internal_error", "幂等结果解析失败") from exc
                    if isinstance(val, dict):
                        return val
                    raise McpStoreError("internal_error", "幂等结果非对象")
                time.sleep(min(0.03, max(0.005, deadline - time.monotonic())))
            if time.monotonic() >= deadline:
                raise McpStoreError("broker_unavailable", "idempotency in-flight timeout")

    # ── IN-08 §8.4 向量游标：按 origin 独立补拉 + 单调推进（零全表 SCAN）──
    def _fetch_by_vec_rows(self, room_key: str, vec: dict, limit: int, *,
                           ns=None, room=None) -> list[dict]:
        rk = str(room_key or "")
        v = validate_vec(vec)
        if ns is not None and room is not None and rk:
            rk_cond, rk_args = "room_key IN (?, '') AND ns=? AND room=?", (rk, ns, room)
        else:
            rk_cond, rk_args = "room_key=?", (rk,)
        orow = self.db.execute(f"SELECT DISTINCT origin_instance FROM group_messages WHERE {rk_cond}", rk_args).fetchall()
        origins = sorted({r[0] for r in orow} | set(v.keys()))
        out: list[dict] = []
        cap = max(1, min(int(limit), 5000))
        for o in origins:
            start = int(v.get(o, 0))
            rows = self.db.execute(
                "SELECT seq, msg_id, ns, room, origin_instance, origin_seq, ts_ms,"
                " from_id, from_ns, body, reply_to, mentions, mention_all, kind, ack_for"
                " FROM group_messages WHERE " + rk_cond +
                " AND origin_instance=? AND origin_seq>? ORDER BY origin_seq ASC LIMIT ?",
                (*rk_args, o, start, cap)).fetchall()
            for r in rows:
                try:
                    mentions = json.loads(r[11] or "[]")
                except (TypeError, ValueError):
                    mentions = []
                out.append({
                    "seq": int(r[0]), "msg_id": r[1], "id": r[1], "ns": r[2], "room": r[3],
                    "origin_instance": r[4], "origin_seq": int(r[5]), "ts_ms": int(r[6]),
                    "from": r[7], "from_ns": r[8], "body": r[9], "reply_to": r[10],
                    "mentions": mentions if isinstance(mentions, list) else [],
                    "mention_all": bool(r[12]), "kind": r[13] or "", "ack_for": _safe_ack_for(r[14]),
                })
        out.sort(key=lambda x: (x["origin_instance"], x["origin_seq"], x["msg_id"]))
        return out[:cap]

    def mcp_group_fetch_by_vec(self, room_key, vec, *, limit=500) -> list[dict]:
        """纯 SELECT 按 `vec` 逐 origin 补拉 `origin_seq > vec[origin]` 的该 `room_key` 消息（零写库）。"""
        with self._lock:
            return self._fetch_by_vec_rows(str(room_key or ""), vec, limit)

    def mcp_group_cursor_vec(self, ns, seat_id, room) -> dict:
        """只读读取 `(ns, seat_id, room)` 的向量游标 `vec_json`（无行/空返回 `{}`）。"""
        with self._lock:
            row = self.db.execute("SELECT vec_json FROM mcp_group_cursor WHERE ns=? AND seat_id=? AND room=?", (ns, seat_id, room)).fetchone()
        if not row or not row[0]:
            return {}
        try:
            return validate_vec(json.loads(row[0]))
        except (ValueError, TypeError):
            return {}

    def mcp_pull_group_vec(self, ns, seat_id, room, *, room_key=None,
                           limit=500, advance=True) -> tuple[list[dict], dict]:
        """按当前存储向量游标拉取增量；`advance=True` 时原子推进 `vec_json`（单调不回退）并返回 `(items, new_vec)`。"""
        now = now_iso()
        with self._lock:
            row = self.db.execute("SELECT last_seq, vec_json, room_key FROM mcp_group_cursor WHERE ns=? AND seat_id=? AND room=?", (ns, seat_id, room)).fetchone()
            bound_rk = str(row[2] or "") if row and row[2] else ""
            if bound_rk and room_key is not None and str(room_key) != bound_rk:
                raise McpStoreError("semantic_conflict", f"群游标已绑定 room_key={bound_rk}，拒绝混入 {room_key}")
            rk = bound_rk or self._group_rk(ns, room, room_key)
            old_ls = int(row[0]) if row else 0
            try:
                cur_vec = validate_vec(json.loads(row[1] or "{}")) if row else {}
            except (TypeError, ValueError):
                cur_vec = {}
            items = self._fetch_by_vec_rows(rk, cur_vec, limit, ns=ns, room=room)
            new_vec = dict(cur_vec)
            for it in items:
                new_vec = advance_vec(new_vec, it["origin_instance"], it["origin_seq"])
            if advance:
                new_ls = max([old_ls] + [int(it["seq"]) for it in items])
                self.db.execute("INSERT INTO mcp_group_cursor (ns, seat_id, room, last_seq, updated_at, room_key, vec_json) VALUES (?,?,?,?,?,?,?) ON CONFLICT(ns, seat_id, room) DO UPDATE SET last_seq=excluded.last_seq, updated_at=excluded.updated_at, room_key=excluded.room_key, vec_json=excluded.vec_json", (ns, seat_id, room, new_ls, now, rk, dumps(new_vec)))
                self.db.commit()
        return items, new_vec

    def _mcp_prune(self, before: str) -> None:
        """同窗清理 mcp_read/过期幂等（水位/cursor/登记/outbox 不删）。"""
        self.db.execute("DELETE FROM mcp_read WHERE read_at < ?", (before,))
        self.db.execute("DELETE FROM mcp_idempotency WHERE expires_at < ?", (before,))

    def _mcp_prune_ns(self, ns: str) -> int:
        n = 0
        for t in ("mcp_agents", "mcp_seat_watermark", "mcp_read",
                  "mcp_group_cursor", "mcp_outbox", "mcp_idempotency"):
            n += self.db.execute(f"DELETE FROM {t} WHERE ns=?", (ns,)).rowcount
        return n
