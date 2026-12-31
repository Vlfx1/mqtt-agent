"""批 60 T2：Archive 只读查询/分页 Mixin（自 webui_archive.py 拆出，守 ≤680L）。

边界：
  · 仅依赖 self.db / self._lock，绝不反向 import webui_archive；
  · 公开方法名/签名 100% 不变（Archive 继承后对外面零改）；
  · `msg_buckets`/`msg_buckets_by_ns` 留在 webui_archive.py（part3 静态锚）。
"""
from __future__ import annotations

import json


# 群消息查询/回包唯一列序（webui_archive.add_group_message 复用同一 SQL 片段）。
_GROUP_SELECT_COLS = (
    "seq", "msg_id", "ns", "room", "from_id", "from_ns", "body",
    "reply_to", "mentions", "mention_all", "ts", "received_at",
    "origin_instance", "room_key", "ts_ms",
)
_GROUP_SELECT_SQL = ", ".join(_GROUP_SELECT_COLS)


class ArchiveQueryMixin:
    """只读查询/分页/聚合段（Archive 的 query mixin）。"""

    def recent_events(self, limit: int = 10,
                      exclude_kinds: tuple | None = None) -> list[dict]:
        """R1（v0.3.0）：exclude_kinds 默认 None——不传参行为与旧签名逐字节
        等价（防未来第二个调用方静默继承排除，spec §0 task 措辞条钉死）。
        排除在 SQL 源头做：sample 每 60s 每 ns 一条，放 LIMIT 后过滤会把
        真事件挤出（13:36 test 信事故根因）。"""
        q = "SELECT id, at, kind, ns, detail FROM events"
        args: list = []
        if exclude_kinds:
            q += " WHERE kind NOT IN (" + ",".join("?" * len(exclude_kinds)) + ")"
            args += list(exclude_kinds)
        q += " ORDER BY id DESC LIMIT ?"
        args.append(limit)
        with self._lock:
            rows = self.db.execute(q, tuple(args)).fetchall()
        return [{"id": r[0], "at": r[1], "kind": r[2], "ns": r[3],
                 "detail": r[4]} for r in rows]

    def events_page(self, before: int | None, limit: int,
                    kind: str | None, ns: str | None,
                    *, anchor: int | None = None, offset: int = 0,
                    exclude: tuple | None = None) -> dict:
        """任务日志分页（批8 R-4）：anchor（缺省 max(id)）+ offset 钉住历史切片，exclude 源头过滤 kind。
        不带新参时 WHERE/LIMIT 与旧实现同形；total/anchor_used 为新增只读键。
        """
        limit = max(1, min(int(limit), 200))
        anchor_mode = anchor is not None or offset > 0 or bool(exclude)
        if offset < 0:
            offset = 0          # 路由层已 400；直调防御（SQLite 负 OFFSET 同 0）
        with self._lock:
            if anchor is None:
                row = self.db.execute("SELECT MAX(id) FROM events").fetchone()
                anchor = int(row[0]) if row and row[0] is not None else 0
            q = "SELECT id, at, kind, ns, detail FROM events"
            cond, args = [], []
            if anchor_mode:
                cond.append("id <= ?"); args.append(anchor)
                # 旧 before 游标与新分页混用时叠加（id < before 与 anchor 并存）
                if before is not None:
                    cond.append("id < ?"); args.append(before)
            elif before is not None:
                cond.append("id < ?"); args.append(before)
            if kind:
                cond.append("kind = ?"); args.append(kind)
            if ns:
                cond.append("ns = ?"); args.append(ns)
            if exclude:
                cond.append("kind NOT IN (" + ",".join("?" * len(exclude)) + ")")
                args.extend(exclude)
            where = (" WHERE " + " AND ".join(cond)) if cond else ""
            # total=同 WHERE 的 COUNT(*)（anchor/筛选变化时前端重算页数）。
            total = int(self.db.execute(
                "SELECT COUNT(*) FROM events" + where, tuple(args)).fetchone()[0])
            q += where + " ORDER BY id DESC LIMIT ?"
            qargs = args + [limit + 1]
            if anchor_mode:
                q += " OFFSET ?"
                qargs.append(offset)
            rows = self.db.execute(q, qargs).fetchall()
        has_more = len(rows) > limit
        rows = rows[:limit]
        return {"events": [{"id": r[0], "at": r[1], "kind": r[2], "ns": r[3],
                            "detail": r[4]} for r in rows],
                "next_before": rows[-1][0] if rows else before,
                "has_more": has_more,
                "total": total,
                "anchor_used": anchor}

    @staticmethod
    def _encode_msg_before(origin_instance: str, msg_id: str) -> str:
        return f"{origin_instance or 'local'}:{msg_id}"

    @staticmethod
    def _decode_msg_before(raw: str) -> tuple[str | None, str]:
        if isinstance(raw, str) and raw.count(":") == 1:
            origin, mid = raw.split(":", 1)
            if origin and mid:
                return origin, mid
        return None, str(raw)

    def messages_page(self, ns: str, before: str | None, limit: int,
                      *, origin_instance: str | None = None) -> dict:
        """received_at 排序（D10：本地收信时刻为口径，不用发送方 ts）。

        before = 上一页末行 `origin_instance:msg_id`（也兼容旧裸 msg_id）；
        严格全序 `(received_at DESC, origin_instance DESC, msg_id DESC)`，
        避免同毫秒跨实例抖动。可选 `origin_instance` 过滤（多实例视图/深链）。
        """
        limit = max(1, min(int(limit), 200))
        origin = str(origin_instance).strip() if origin_instance not in (None, "") else None
        cur = None
        if before:
            cur_origin, cur_mid = self._decode_msg_before(before)
            with self._lock:
                if cur_origin is not None:
                    row = self.db.execute(
                        "SELECT received_at, origin_instance, msg_id FROM messages"
                        " WHERE ns=? AND msg_id=? AND origin_instance=? LIMIT 1",
                        (ns, cur_mid, cur_origin)).fetchone()
                elif origin is not None:
                    row = self.db.execute(
                        "SELECT received_at, origin_instance, msg_id FROM messages"
                        " WHERE ns=? AND msg_id=? AND origin_instance=? LIMIT 1",
                        (ns, cur_mid, origin)).fetchone()
                else:
                    row = self.db.execute(
                        "SELECT received_at, origin_instance, msg_id FROM messages"
                        " WHERE ns=? AND msg_id=?"
                        " ORDER BY received_at DESC, origin_instance DESC LIMIT 1",
                        (ns, cur_mid)).fetchone()
            cur = tuple(row) if row else None
        q = "SELECT msg_id, ns, topic, direction, from_id, to_id, body," \
            " reply_to, ts, received_at, from_ns, origin_instance FROM messages WHERE ns=?"
        args: list = [ns]
        if origin is not None:
            q += " AND origin_instance=?"
            args.append(origin)
        if cur is not None:
            cur_ts, cur_origin2, cur_mid2 = cur
            q += (" AND (received_at < ? OR (received_at = ? AND"
                  " (origin_instance < ? OR (origin_instance = ? AND msg_id < ?))))")
            args += [cur_ts, cur_ts, cur_origin2, cur_origin2, cur_mid2]
        q += " ORDER BY received_at DESC, origin_instance DESC, msg_id DESC LIMIT ?"
        args.append(limit + 1)
        with self._lock:
            rows = self.db.execute(q, args).fetchall()
        has_more = len(rows) > limit
        rows = rows[:limit]
        cols = ("msg_id", "ns", "topic", "via", "from", "to", "body",
                "reply_to", "ts", "received_at", "from_ns", "origin_instance")
        msgs = [dict(zip(cols, r)) for r in rows]
        nxt = (self._encode_msg_before(msgs[-1].get("origin_instance") or "local",
                                       msgs[-1]["msg_id"]) if msgs else before)
        return {"messages": msgs, "next_before": nxt, "has_more": has_more}

    def _group_row(self, row) -> dict | None:
        """归档行 → API/SSE 契约 dict（from_id→from，mentions 解码为 list）。"""
        if row is None:
            return None
        d = dict(zip(_GROUP_SELECT_COLS, row))
        d["from"] = d.pop("from_id")
        try:
            mentions = json.loads(d.get("mentions") or "[]")
        except (TypeError, ValueError):
            mentions = []
        d["mentions"] = mentions if isinstance(mentions, list) else []
        d["mention_all"] = bool(d.get("mention_all"))
        return d

    @staticmethod
    def _encode_group_cursor(seq: int) -> str:
        return f"g1:{int(seq)}"

    @staticmethod
    def _decode_group_cursor(cursor: str) -> int:
        if not isinstance(cursor, str) or not cursor.startswith("g1:"):
            raise ValueError("bad_cursor")
        raw = cursor[3:]
        if not raw.isdigit():
            raise ValueError("bad_cursor")
        val = int(raw)
        if val <= 0:
            raise ValueError("bad_cursor")
        return val

    def group_messages_page(self, ns: str, *, room: str = "default",
                            before_seq: int | None = None, limit: int = 50,
                            cursor: str | None = None,
                            origin_instance: str | None = None) -> dict:
        """群聊游标分页：按 seq DESC 取窗，页内按 seq ASC 返回（前端顺序追加）。

        兼容旧 `before_seq` + `next_before`；新 `cursor` 为不透明字符串（内部
        基于稳定唯一 `seq`，避开 `ts_ms=0` 断层）。同传时 `cursor` 优先。
        非法 `cursor` 抛 ValueError（HTTP 映射 400，不 500）。
        """
        if not isinstance(limit, int) or isinstance(limit, bool):
            limit = 50
        limit = max(1, min(limit, 200))
        origin = str(origin_instance).strip() if origin_instance not in (None, "") else None
        cur_seq = None
        if cursor not in (None, ""):
            cur_seq = self._decode_group_cursor(cursor)
        elif (isinstance(before_seq, int) and not isinstance(before_seq, bool)
              and before_seq > 0):
            cur_seq = before_seq
        q = (f"SELECT {_GROUP_SELECT_SQL} FROM group_messages"
             " WHERE ns=? AND room=?")
        args: list = [ns, room]
        if origin is not None:
            q += " AND origin_instance=?"
            args.append(origin)
        if cur_seq is not None:
            q += " AND seq < ?"
            args.append(cur_seq)
        q += " ORDER BY seq DESC LIMIT ?"
        args.append(limit + 1)
        with self._lock:
            rows = self.db.execute(q, args).fetchall()
        has_more = len(rows) > limit
        rows = rows[:limit]
        msgs = [self._group_row(r) for r in rows]
        msgs.reverse()          # 页内升序
        return {"messages": msgs,
                "next_before": msgs[0]["seq"] if msgs else None,
                "next_cursor": (self._encode_group_cursor(msgs[0]["seq"])
                                if has_more and msgs else None),
                "has_more": has_more}

    def get_message(self, msg_id: str, *,
                    origin_instance: str | None = None) -> dict | None:
        """批9/批64：按 msg_id（可选 origin_instance 消歧）取归档行。"""
        with self._lock:
            if origin_instance is not None:
                row = self.db.execute(
                    "SELECT msg_id, ns, topic, direction, from_id, to_id, body,"
                    " reply_to, ts, received_at, from_ns, origin_instance"
                    " FROM messages WHERE msg_id=? AND origin_instance=?",
                    (msg_id, origin_instance)).fetchone()
            else:
                row = self.db.execute(
                    "SELECT msg_id, ns, topic, direction, from_id, to_id, body,"
                    " reply_to, ts, received_at, from_ns, origin_instance"
                    " FROM messages WHERE msg_id=?",
                    (msg_id,)).fetchone()
        if row is None:
            return None
        keys = ("msg_id", "ns", "topic", "direction", "from", "to", "body",
                "reply_to", "ts", "received_at", "from_ns", "origin_instance")
        return dict(zip(keys, row))

    def get_message_in_ns(self, ns: str, msg_id: str, *,
                          origin_instance: str | None = None) -> dict | None:
        """批53 T3：按 (ns, msg_id[, origin_instance]) 取单条；跨 Space 返回 None。"""
        q = ("SELECT msg_id, ns, topic, direction, from_id, to_id, body,"
             " reply_to, ts, received_at, from_ns, origin_instance FROM messages"
             " WHERE msg_id=? AND ns=?")
        args: list = [msg_id, ns]
        if origin_instance is not None:
            q += " AND origin_instance=?"
            args.append(origin_instance)
        with self._lock:
            row = self.db.execute(q, tuple(args)).fetchone()
        if row is None:
            return None
        return {"msg_id": row[0], "ns": row[1], "from": row[4], "to": row[5],
                "from_ns": row[10], "via": row[3], "body": row[6],
                "reply_to": row[7], "ts": row[8], "received_at": row[9],
                "origin_instance": row[11]}

    def routes_graph(self, ns: str, days: int, limit: int,
                     seat_ids: list[str] | None = None) -> dict:
        """批53 T3：路由星图窗口轻元数据（零 body 键）+ 全窗口真实席统计。"""
        from datetime import datetime, timedelta, timezone
        if days not in (7, 30):
            raise ValueError("days must be 7 or 30")
        if (not isinstance(limit, int) or isinstance(limit, bool)
                or not (1 <= limit <= 600)):
            raise ValueError("limit must be 1..600")
        cutoff = (datetime.now(timezone.utc).astimezone()
                  - timedelta(days=days)).isoformat(timespec="seconds")
        sids = list(dict.fromkeys(str(s) for s in (seat_ids or [])
                                  if s and "," not in str(s)))
        if not sids:
            return {"ns": ns, "days": days, "window_start": cutoff,
                    "limit": limit, "total_in_window": 0, "truncated": False,
                    "seat_stats": {}, "items": []}
        ph = ",".join("?" for _ in sids)
        where = ("ns=? AND received_at>=? AND direction IN ('send','inbox')"
                 " AND from_id!=to_id"
                 f" AND from_id IN ({ph}) AND to_id IN ({ph})")
        wparams = (ns, cutoff, *sids, *sids)
        cols = ("msg_id, from_id, to_id, direction, ts, received_at,"
                " substr(replace(replace(body, char(10), ' '), char(13), ' '), 1, 80)")
        base = f"SELECT {cols} FROM messages WHERE {where}"
        with self._lock:
            sent = dict(self.db.execute(
                f"SELECT from_id, COUNT(*) FROM messages WHERE {where}"
                " GROUP BY from_id", wparams).fetchall())
            recv = dict(self.db.execute(
                f"SELECT to_id, COUNT(*) FROM messages WHERE {where}"
                " GROUP BY to_id", wparams).fetchall())
            active_recv = [sid for sid in sids if recv.get(sid)]
            floor = 0
            if active_recv and len(active_recv) <= 60 and len(active_recv) <= limit:
                floor = min(120, max(1, limit // len(active_recv)))
            chosen: dict[str, tuple] = {}
            if floor:
                for sid in active_recv:
                    for r in self.db.execute(
                            base + " AND to_id=? ORDER BY received_at DESC,"
                            " msg_id DESC LIMIT ?", (*wparams, sid, floor)):
                        chosen.setdefault(r[0], r)
            for r in self.db.execute(
                    base + " ORDER BY received_at DESC, msg_id DESC LIMIT ?",
                    (*wparams, limit)):
                if len(chosen) >= limit:
                    break
                chosen.setdefault(r[0], r)
            items = []
            for r in sorted(chosen.values(),
                            key=lambda x: (x[5], x[0]), reverse=True)[:limit]:
                preview = " ".join(str(r[6] or "").split())[:80]
                items.append({"msg_id": r[0], "from": r[1], "to": r[2],
                              "ts": r[4], "received_at": r[5],
                              "via": r[3], "preview": preview})
            stats: dict[str, dict] = {}
            for seat, cnt in sent.items():
                stats.setdefault(str(seat), {"sent": 0, "received": 0})["sent"] = int(cnt)
            for seat, cnt in recv.items():
                stats.setdefault(str(seat), {"sent": 0, "received": 0})["received"] = int(cnt)
            for sid in sids:
                stats.setdefault(sid, {"sent": 0, "received": 0})
            for st in stats.values():
                st["total"] = st["sent"] + st["received"]
            total = sum(int(v) for v in sent.values())
        return {"ns": ns, "days": days, "window_start": cutoff, "limit": limit,
                "total_in_window": total, "truncated": total > len(items),
                "seat_stats": stats, "items": items}

    def counts(self) -> dict:
        with self._lock:
            return {
                "messages": self.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0],
                "seats": self.db.execute("SELECT COUNT(*) FROM seats").fetchone()[0],
                "events": self.db.execute("SELECT COUNT(*) FROM events").fetchone()[0],
                "group_messages": self.db.execute(
                    "SELECT COUNT(*) FROM group_messages").fetchone()[0],
            }

    def counts_ns(self, ns: str) -> dict:
        """v0.4.0 A-6b：单 ns 四表行数（purge 预检端点数据源）。

        批27 T2：补 `group_messages`——purge-preview 与 `space_purge` 的
        `deleted` 回执必须覆盖群聊，否则「删 space」会漏报/漏删群聊行。
        """
        with self._lock:
            return {
                "messages": self.db.execute(
                    "SELECT COUNT(*) FROM messages WHERE ns=?", (ns,)).fetchone()[0],
                "seats": self.db.execute(
                    "SELECT COUNT(*) FROM seats WHERE ns=?", (ns,)).fetchone()[0],
                "events": self.db.execute(
                    "SELECT COUNT(*) FROM events WHERE ns=?", (ns,)).fetchone()[0],
                "group_messages": self.db.execute(
                    "SELECT COUNT(*) FROM group_messages WHERE ns=?",
                    (ns,)).fetchone()[0],
            }

    def count_since(self, iso_ts: str) -> int:
        with self._lock:
            return self.db.execute(
                "SELECT COUNT(*) FROM messages WHERE received_at >= ?",
                (iso_ts,)).fetchone()[0]

    def msg_count_since(self, iso_ts: str) -> dict:
        """按 ns / 按 from 聚合窗口内消息（metrics 用）。"""
        with self._lock:
            by_ns = dict(self.db.execute(
                "SELECT ns, COUNT(*) FROM messages WHERE received_at >= ? GROUP BY ns",
                (iso_ts,)).fetchall())
            by_seat = dict(self.db.execute(
                "SELECT ns || '/' || from_id, COUNT(*) FROM messages WHERE received_at >= ?"
                " GROUP BY ns, from_id", (iso_ts,)).fetchall())
            rows = self.db.execute(
                "SELECT received_at FROM messages WHERE received_at >= ?"
                " ORDER BY received_at", (iso_ts,)).fetchall()
        return {"by_ns": by_ns, "by_seat": by_seat,
                "timeline": [r[0] for r in rows]}

    def samples_since(self, iso_ts: str) -> list[tuple]:
        with self._lock:
            return self.db.execute(
                "SELECT at, ns, detail FROM events WHERE kind='sample' AND at >= ?"
                " ORDER BY at", (iso_ts,)).fetchall()

    def latest_samples_since(self, iso_ts: str) -> list[dict]:
        """SQL 侧按 ns 取窗口内最新 1 条 sample（同 at 以最大 rowid 决胜）。"""
        sql = (
            "SELECT at, ns, detail, rowid FROM ("
            "  SELECT at, ns, detail, rowid,"
            "         ROW_NUMBER() OVER (PARTITION BY ns ORDER BY at DESC, rowid DESC) AS rn"
            "  FROM events"
            "  WHERE kind='sample' AND at >= ?"
            ") WHERE rn = 1 ORDER BY ns"
        )
        with self._lock:
            rows = self.db.execute(sql, (iso_ts,)).fetchall()
        return [{"at": r[0], "ns": r[1], "detail": r[2], "rowid": int(r[3])}
                for r in rows]

    def active_card_seat_counts(self, *, public_ns: str = "public",
                                gateway_id: str = "webui-gateway",
                                instance_id: str | None = None) -> dict[str, int]:
        """单次 GROUP BY 查询各 Space 当前非归档、非 residual 的 card 席位数。"""
        states = self.card_seat_state_counts(
            public_ns=public_ns, gateway_id=gateway_id, instance_id=instance_id)
        return {ns: pair[0] for ns, pair in states.items() if pair[0] > 0}

    def card_seat_state_counts(self, *, public_ns: str = "public",
                               gateway_id: str = "webui-gateway",
                               instance_id: str | None = None) -> dict[str, tuple[int, int]]:
        """单次 GROUP BY 查询各 ns 的 (active_cards, archived_cards)（排除 residual）。"""
        inst = (self._seat_inst(instance_id) if hasattr(self, "_seat_inst")
                else str(instance_id or getattr(self, "instance_id", None) or "local"))
        with self._lock:
            rows = self.db.execute(
                "SELECT ns,"
                "  SUM(CASE WHEN archived_at IS NULL THEN 1 ELSE 0 END),"
                "  SUM(CASE WHEN archived_at IS NOT NULL THEN 1 ELSE 0 END)"
                " FROM seats"
                " WHERE kind='card' AND instance_id=?"
                "   AND NOT (seat_id = ? AND ns != ?)"
                " GROUP BY ns",
                (inst, gateway_id, public_ns)).fetchall()
        return {str(r[0]): (int(r[1] or 0), int(r[2] or 0)) for r in rows}

    def latest_seat_removal_at(self, since_iso: str | None = None) -> dict[str, str]:
        """单次 GROUP BY 查询各 ns 最新的删席/归档事件时刻（传 since_iso 命中 idx_events_at）。"""
        with self._lock:
            if since_iso:
                rows = self.db.execute(
                    "SELECT ns, MAX(at) FROM events"
                    " WHERE at >= ? AND kind IN ('card_delete', 'seat_archive', 'seat_archived')"
                    "   AND ns IS NOT NULL"
                    " GROUP BY ns", (str(since_iso),)).fetchall()
            else:
                rows = self.db.execute(
                    "SELECT ns, MAX(at) FROM events"
                    " WHERE kind IN ('card_delete', 'seat_archive', 'seat_archived')"
                    "   AND ns IS NOT NULL"
                    " GROUP BY ns").fetchall()
        return {str(r[0]): str(r[1]) for r in rows if r[1]}
