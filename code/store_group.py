"""群聊存储面：group_messages/group_cursors + 留存清理（批26/批27）。"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone

from common_config import now_iso
from common_proto import DEFAULT_GROUP_ROOM, validate_room
from store_migrate import _is_missing_table


class GroupStoreMixin:
    # ── 批26 T1（R-1）：共享群聊独立存储（不碰 messages / pending_outbox） ──

    _GROUP_COLS = ("seq, id, room, ts, sender, from_ns, body, reply_to,"
                   " mentions, mention_all, received_at")

    @staticmethod
    def _group_row_to_dict(row: tuple) -> dict:
        mentions = []
        try:
            raw = json.loads(row[8]) if row[8] else []
            if isinstance(raw, list):
                mentions = [str(x) for x in raw]
        except (TypeError, ValueError):
            mentions = []
        return {
            "seq": int(row[0]),
            "id": str(row[1]),
            "room": str(row[2]),
            "ts": str(row[3]),
            "from": str(row[4]),
            "from_ns": row[5],
            "body": str(row[6]),
            "reply_to": row[7],
            "mentions": mentions,
            "mention_all": bool(row[9]),
            "received_at": str(row[10]),
        }

    def add_group_message(self, msg: dict, *,
                          room: str | None = None,
                          origin_instance: str | None = None) -> tuple[bool, int]:
        """`INSERT OR IGNORE` 落群聊消息（QoS1 重投幂等）。

        返回 `(is_new, seq)`：新插入用 lastrowid；已存在按 `id` 查既有 seq。
        表不存在（migrate=False / 旧库）⇒ `(False, 0)` 静默降级，不炸收信主链。
        """
        room_v = validate_room(
            room if room is not None
            else str(msg.get("room") or DEFAULT_GROUP_ROOM))
        # S1 P2-2：缺 id 不得随机造 uuid 入库（会破坏幂等/对账与 T3 archive 对齐）。
        mid = str(msg.get("id") or "").strip()
        if not mid:
            return False, 0
        mentions = msg.get("mentions") or []
        if not isinstance(mentions, list):
            mentions = []
        from common_store import run_write_unit   # 延迟导入防 common_store→store_group 循环
        composite = self._has_col("group_messages", "origin_instance")
        origin = (self._origin_for(origin_instance if origin_instance is not None
                                   else msg.get("origin_instance"))
                  if composite else "")
        with self._lock:
            def _go():
                if composite:
                    c = self.db.execute(
                        "INSERT OR IGNORE INTO group_messages"
                        " (origin_instance, id, room, ts, sender, from_ns, body, reply_to,"
                        " mentions, mention_all, received_at)"
                        " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (origin, mid, room_v, str(msg.get("ts") or ""),
                         str(msg.get("from") or "?"), msg.get("from_ns"),
                         str(msg.get("body") or ""), msg.get("reply_to"),
                         json.dumps(mentions, ensure_ascii=False),
                         1 if msg.get("mention_all") else 0, now_iso()))
                else:
                    c = self.db.execute(
                        "INSERT OR IGNORE INTO group_messages"
                        " (id, room, ts, sender, from_ns, body, reply_to,"
                        " mentions, mention_all, received_at)"
                        " VALUES (?,?,?,?,?,?,?,?,?,?)",
                        (mid, room_v, str(msg.get("ts") or ""),
                         str(msg.get("from") or "?"), msg.get("from_ns"),
                         str(msg.get("body") or ""), msg.get("reply_to"),
                         json.dumps(mentions, ensure_ascii=False),
                         1 if msg.get("mention_all") else 0, now_iso()))
                self.db.commit()
                return c
            try:
                cur = run_write_unit(_go, self.db)
                if cur.rowcount > 0:
                    return True, int(cur.lastrowid)
                if composite:
                    row = self.db.execute(
                        "SELECT seq FROM group_messages WHERE origin_instance = ? AND id = ?",
                        (origin, mid)).fetchone()
                else:
                    row = self.db.execute(
                        "SELECT seq FROM group_messages WHERE id = ?", (mid,)).fetchone()
                return False, int(row[0]) if row else 0
            except sqlite3.OperationalError as exc:
                if _is_missing_table(exc):
                    return False, 0
                raise

    def get_group_cursor(self, room: str = DEFAULT_GROUP_ROOM) -> int:
        """本席在该 room 的已呈递游标；无记录/旧库缺表 ⇒ 0。"""
        room = validate_room(room)
        with self._lock:
            try:
                row = self.db.execute(
                    "SELECT last_delivered_seq FROM group_cursors WHERE room = ?",
                    (room,)).fetchone()
            except sqlite3.OperationalError as exc:
                if _is_missing_table(exc):
                    return 0
                raise
            return int(row[0]) if row else 0

    def group_messages_after(self, room: str, after_seq: int,
                             origin_instance: str | None = None) -> list[dict]:
        """`seq > after_seq` 的增量（按 seq ASC；旧库缺表 ⇒ 空列表）。"""
        room = validate_room(room)
        with self._lock:
            try:
                ofilt, oargs = self._origin_filter("group_messages", origin_instance)
                rows = self.db.execute(
                    f"SELECT {self._GROUP_COLS} FROM group_messages"
                    " WHERE room = ? AND seq > ?" + ofilt + " ORDER BY seq ASC",
                    (room, int(after_seq), *oargs)).fetchall()
            except sqlite3.OperationalError as exc:
                if _is_missing_table(exc):
                    return []
                raise
        return [self._group_row_to_dict(r) for r in rows]

    def count_group_messages_after(self, room: str, after_seq: int,
                                   origin_instance: str | None = None) -> int:
        """`seq > after_seq` 的条数（只计数、不拉正文；旧库缺表 ⇒ 0）。

        批37 T3（V-2-1）：`bus_brief` 轻量查岗（`include_group=false`）用它保留
        `group.omitted` 语义，同时绝不把旧群正文读进内存/响应。
        """
        room = validate_room(room)
        with self._lock:
            try:
                ofilt, oargs = self._origin_filter("group_messages", origin_instance)
                row = self.db.execute(
                    "SELECT COUNT(*) FROM group_messages"
                    " WHERE room = ? AND seq > ?" + ofilt,
                    (room, int(after_seq), *oargs)).fetchone()
            except sqlite3.OperationalError as exc:
                if _is_missing_table(exc):
                    return 0
                raise
        return int(row[0]) if row else 0

    def advance_group_cursor(self, room: str, seq: int) -> int:
        """单事务 `MAX(old, new)` 单调推进（绝不回退）；返回最新游标。

        批60 V-1-4③：缺表不再假成功返 0，显式透传 `sqlite3.OperationalError`。
        """
        room = validate_room(room)
        seq = int(seq)
        with self._lock:
            self.db.execute(
                "INSERT INTO group_cursors (room, last_delivered_seq, updated_at)"
                " VALUES (?,?,?)"
                " ON CONFLICT(room) DO UPDATE SET"
                " last_delivered_seq = MAX(group_cursors.last_delivered_seq,"
                "                          excluded.last_delivered_seq),"
                " updated_at = excluded.updated_at",
                (room, max(0, seq), now_iso()))
            self.db.commit()
            row = self.db.execute(
                "SELECT last_delivered_seq FROM group_cursors WHERE room = ?",
                (room,)).fetchone()
            return int(row[0]) if row else 0

    def lookup_group_message(self, msg_id: str,
                             origin_instance: str | None = None) -> dict | None:
        """批33 T1：按 id 或唯一前缀反查群消息（reply 薄语法糖跨表反查用）。

        精确命中优先；否则按前缀匹配（>=8 位由调用方校验）。前缀命中多条 ⇒
        抛 ValueError（列候选）——歧义必须显式失败，不能猜一条回错房间。
        旧库缺表 ⇒ None 安全降级。
        """
        mid = str(msg_id or "").strip()
        if not mid:
            return None
        with self._lock:
            try:
                ofilt, oargs = self._origin_filter("group_messages", origin_instance)
                row = self.db.execute(
                    f"SELECT {self._GROUP_COLS} FROM group_messages WHERE id = ?" + ofilt,
                    (mid, *oargs)).fetchone()
                if row is not None:
                    return self._group_row_to_dict(row)
                from common_store import _escape_like
                rows = self.db.execute(
                    f"SELECT {self._GROUP_COLS} FROM group_messages"
                    " WHERE id LIKE ? || '%' ESCAPE '\\'" + ofilt +
                    " ORDER BY seq DESC LIMIT 10",
                    (_escape_like(mid), *oargs)).fetchall()
            except sqlite3.OperationalError as exc:
                if _is_missing_table(exc):
                    return None
                raise
        if not rows:
            return None
        if len(rows) > 1:
            cands = "、".join(str(r[1]) for r in rows[:5])
            raise ValueError(f"群消息 id 前缀歧义：{mid!r} 命中多条（{cands}…）"
                             "——请给更长前缀或全 id")
        return self._group_row_to_dict(rows[0])

    def group_history(self, room: str = DEFAULT_GROUP_ROOM, *,
                      limit: int = 50,
                      since: str | None = None,
                      origin_instance: str | None = None) -> tuple[list[dict], int]:
        """群聊历史：返回 `(最新 N 条按 seq ASC, 总命中数)`。

        `since` 按本机 `received_at` 精确时刻过滤（`julianday` 处理混排时区）；
        SQL `ORDER BY seq DESC LIMIT ?` 取最新 N 条后 reverse 为 seq ASC，另用
        `COUNT(*)` 求未截断 `total`。旧库缺表 ⇒ `([], 0)` 安全降级保留。
        """
        room = validate_room(room)
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError(f"--limit 必须为正整数，得到 {limit!r}")
        lower_iso = None
        if since is not None:
            try:
                lower = datetime.fromisoformat(
                    str(since).replace("Z", "+00:00").replace("z", "+00:00"))
            except ValueError as exc:
                raise ValueError(f"非法 --since 时间串：{since!r}") from exc
            if lower.tzinfo is None:
                lower = lower.replace(tzinfo=datetime.now().astimezone().tzinfo)
            lower_iso = lower.astimezone(timezone.utc).isoformat()
        where = " WHERE room = ?"
        params: list = [room]
        if lower_iso is not None:
            where += " AND julianday(received_at) >= julianday(?)"
            params.append(lower_iso)
        with self._lock:
            try:
                ofilt, oargs = self._origin_filter("group_messages", origin_instance)
                where += ofilt
                params.extend(oargs)
                total = int(self.db.execute(
                    f"SELECT COUNT(*) FROM group_messages{where}",
                    tuple(params)).fetchone()[0])
                rows = self.db.execute(
                    f"SELECT {self._GROUP_COLS} FROM group_messages{where}"
                    " ORDER BY seq DESC LIMIT ?",
                    tuple([*params, limit])).fetchall()
            except sqlite3.OperationalError as exc:
                if _is_missing_table(exc):
                    return [], 0
                raise
        rows.reverse()
        return [self._group_row_to_dict(r) for r in rows], total

    # ── 批27 T3（D-4）：群消息留存清理（条数/天数双限；0=关闭该维） ──

    def prune_group_messages(self, keep_days: int = 30,
                             keep_per_room: int = 1000,
                             origin_instance: str | None = None) -> int:
        """按 room 删除超条数/超天数旧群消息，返回删除行数。

        红线（spec P-4）：
          · 只 DELETE `group_messages`，**绝不 UPDATE/DELETE `group_cursors`**，
            也绝不碰 `sqlite_sequence`（seq 为 AUTOINCREMENT，删除不复用）。
          · `migrate=False` / 旧库缺表 ⇒ 返回 0（零 DDL，不建表）。
          · `keep_days=0` / `keep_per_room=0` 分别关闭该维。
        """
        for label, val in (("keep_days", keep_days),
                           ("keep_per_room", keep_per_room)):
            if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                raise ValueError(
                    f"{label} 必须是 ≥0 的整数（0=关闭），得到 {val!r}")
        deleted = 0
        with self._lock:
            try:
                ofilt, oargs = self._origin_filter("group_messages", origin_instance)
                rooms = [r[0] for r in self.db.execute(
                    "SELECT DISTINCT room FROM group_messages WHERE 1=1" + ofilt,
                    oargs).fetchall()]
                for room in rooms:
                    if keep_per_room > 0:
                        cur = self.db.execute(
                            "DELETE FROM group_messages WHERE room = ?" + ofilt +
                            " AND seq < COALESCE((SELECT seq FROM group_messages"
                            " WHERE room = ?" + ofilt +
                            " ORDER BY seq DESC LIMIT 1 OFFSET ?), 0)",
                            (room, *oargs, room, *oargs, keep_per_room - 1))
                        deleted += cur.rowcount
                    if keep_days > 0:
                        cutoff = (datetime.now().astimezone()
                                  - timedelta(days=keep_days)
                                  ).isoformat(timespec="seconds")
                        cur = self.db.execute(
                            "DELETE FROM group_messages"
                            " WHERE room = ?" + ofilt +
                            " AND julianday(received_at) < julianday(?)",
                            (room, *oargs, cutoff))
                        deleted += cur.rowcount
                self.db.commit()
                return deleted
            except sqlite3.OperationalError as exc:
                if _is_missing_table(exc):
                    return 0
                raise
