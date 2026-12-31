"""批69 R-8c：三层共享测试种子库（仅测试侧使用，不污染生产签名）。

- L1 `seed_*`：常规业务造数，优先走 `Archive`/`Store` 公开方法并同步 v3 `spaces`/`agents`
  映射；支持可选时间参数经内部 L2 回写。复用已打开实例连接或 `try/finally close()`。
- L2 `time_travel` / `raw_sql` / `lock_holder`：受控表/列白名单时间回写与显式原因 SQL、
  锁竞争夹具（仅锁竞争/只读错误/迁移脏数据测试使用，`reason` 必填非空）。
- L3 `legacy_archive_fixture`：裸 `sqlite3` 按真实历史 DDL 建 `uv=1|2` 库并写
  `PRAGMA user_version`，绝不经过 `Archive.__init__`（避免自动迁移升库与拍快照）。

模块导入期仅依赖 stdlib；`Archive`/`Store`/DDL 常量均惰性导入。
注意：`Archive._lock` 为非重入 Lock，凡调用 `Archive` 公开方法绝不再外套 `_lock`。
"""
from __future__ import annotations

import contextlib
import json
import re
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

__all__ = [
    "seed_space", "seed_agent", "seed_seat", "seed_event", "seed_message",
    "seed_group_message", "seed_mcp_read", "seed_mcp_agent",
    "seed_mcp_watermark", "seed_mcp_group_cursor",
    "time_travel", "raw_sql", "lock_holder", "legacy_archive_fixture",
]

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TABLES = frozenset({
    "messages", "group_messages", "seats", "spaces", "agents", "mirror_read",
    "events", "origin_seq_counters", "wake_offline_mentions", "mcp_agents",
    "mcp_seat_watermark", "mcp_read", "mcp_group_cursor", "mcp_outbox",
    "mcp_idempotency", "mcp_ack_tokens", "pending_outbox",
})
_TIME_COLS = frozenset({
    "received_at", "ts", "at", "updated_at", "created_at", "expires_at",
    "read_at", "sent_at", "confirmed_at", "replied_at", "settle_at",
    "archived_at", "delivered_at", "since_ts", "last_seq", "next_seq", "read",
})
_ACK_TOKENS_DDL = (
    "CREATE TABLE IF NOT EXISTS mcp_ack_tokens ("
    "token_hash TEXT PRIMARY KEY, ns TEXT NOT NULL, seat_id TEXT NOT NULL, "
    "private_ids TEXT NOT NULL, group_cursors TEXT NOT NULL, "
    "expires_at TEXT NOT NULL, created_at TEXT NOT NULL)"
)
# 与生产 v1→v2 迁移输入一致的历史 v1 核心 DDL（无 instance_id/origin_instance 等新列）。
_V1_CORE_DDL = (
    "CREATE TABLE messages (msg_id TEXT PRIMARY KEY, ns TEXT NOT NULL, topic TEXT NOT NULL,"
    " direction TEXT NOT NULL, from_id TEXT NOT NULL, to_id TEXT NOT NULL, body TEXT NOT NULL,"
    " reply_to TEXT, ts TEXT NOT NULL, received_at TEXT NOT NULL, from_ns TEXT)",
    "CREATE TABLE seats (ns TEXT NOT NULL, seat_id TEXT NOT NULL, kind TEXT NOT NULL,"
    " payload TEXT NOT NULL, updated_at TEXT NOT NULL, archived_at TEXT,"
    " PRIMARY KEY (ns, seat_id, kind))",
    "CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL,"
    " kind TEXT NOT NULL, ns TEXT, detail TEXT)",
    "CREATE TABLE group_messages (seq INTEGER PRIMARY KEY AUTOINCREMENT,"
    " msg_id TEXT UNIQUE NOT NULL, ns TEXT NOT NULL, room TEXT NOT NULL DEFAULT 'default',"
    " from_id TEXT NOT NULL, from_ns TEXT, body TEXT NOT NULL, reply_to TEXT,"
    " mentions TEXT NOT NULL DEFAULT '[]', mention_all INTEGER NOT NULL DEFAULT 0,"
    " ts TEXT NOT NULL, received_at TEXT NOT NULL)",
    "CREATE TABLE mirror_read (msg_id TEXT PRIMARY KEY, read_at TEXT NOT NULL)",
    "CREATE TABLE mcp_read (ns TEXT NOT NULL, seat_id TEXT NOT NULL, msg_id TEXT NOT NULL,"
    " read_at TEXT NOT NULL, PRIMARY KEY (ns, seat_id, msg_id))",
    "CREATE TABLE mcp_outbox (msg_id TEXT PRIMARY KEY, instance TEXT NOT NULL DEFAULT 'local',"
    " ns TEXT NOT NULL, seat_id TEXT NOT NULL, recipient TEXT NOT NULL, kind TEXT NOT NULL,"
    " room TEXT, sent_at TEXT NOT NULL, confirmed_at TEXT, replied_at TEXT, reply_msg_id TEXT,"
    " settle_at TEXT, created_at TEXT NOT NULL)",
    "CREATE TABLE mcp_idempotency (instance TEXT NOT NULL DEFAULT 'local', ns TEXT NOT NULL,"
    " seat_id TEXT NOT NULL, client_msg_id TEXT NOT NULL, msg_id TEXT NOT NULL,"
    " result_json TEXT NOT NULL, created_at TEXT NOT NULL, expires_at TEXT NOT NULL,"
    " PRIMARY KEY (instance, ns, seat_id, client_msg_id))",
    "CREATE TABLE mcp_group_cursor (ns TEXT NOT NULL, seat_id TEXT NOT NULL,"
    " room TEXT NOT NULL, last_seq INTEGER NOT NULL DEFAULT 0,"
    " updated_at TEXT NOT NULL, PRIMARY KEY (ns, seat_id, room))",
)

def _now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")

def _iso_before(seconds: float) -> str:
    dt = datetime.now(timezone.utc).astimezone() - timedelta(seconds=float(seconds))
    return dt.isoformat(timespec="seconds")

def _ci(text: str) -> str:
    import unicodedata
    return unicodedata.normalize("NFC", str(text)).casefold()

def _is_archive(target) -> bool:
    return hasattr(target, "add_event") and hasattr(target, "db")

@contextlib.contextmanager
def _conn(target, *, commit: bool = True):
    """产出 sqlite 连接；路径连接负责关闭，实例/连接不关闭调用方句柄。"""
    if isinstance(target, (str, Path)):
        con = sqlite3.connect(str(target), timeout=10.0)
        try:
            yield con
            if commit:
                con.commit()
        except BaseException:
            if con.in_transaction:
                con.rollback()
            raise
        finally:
            con.close()
        return
    if isinstance(target, sqlite3.Connection):
        try:
            yield target
            if commit and target.in_transaction:
                target.commit()
        except BaseException:
            if commit and target.in_transaction:
                target.rollback()
            raise
        return
    con = getattr(target, "db", None)
    lock = getattr(target, "_lock", None)
    if con is None:
        raise TypeError(f"db_seed 不支持的目标类型：{type(target)!r}")
    cm = lock if lock is not None else contextlib.nullcontext()
    with cm:
        try:
            yield con
            if commit:
                commit_fn = getattr(target, "_commit", None)
                if callable(commit_fn):
                    commit_fn()
                elif con.in_transaction:
                    con.commit()
        except BaseException:
            if con.in_transaction:
                con.rollback()
            raise

def _table_cols(con: sqlite3.Connection, table: str) -> set[str]:
    if not _IDENT_RE.match(table) or table not in _TABLES:
        raise ValueError(f"非法表名：{table!r}")
    return {str(r[1]) for r in con.execute(f'PRAGMA table_info("{table}")').fetchall()}

def _has_table(con: sqlite3.Connection, table: str) -> bool:
    return con.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone() is not None

def _insert_row(con: sqlite3.Connection, table: str, row: dict, *, or_ignore: bool = False):
    """按实际表列过滤 row 后参数化插入（自动兼容 v1/v2/v3 列差异）。"""
    cols = _table_cols(con, table)
    use = [(k, v) for k, v in row.items() if k in cols]
    if not use:
        raise ValueError(f"表 {table} 无可插入列（给定 {sorted(row)}）")
    names = ", ".join(f'"{k}"' for k, _ in use)
    marks = ", ".join("?" for _ in use)
    verb = "INSERT OR IGNORE" if or_ignore else "INSERT"
    return con.execute(f'{verb} INTO "{table}" ({names}) VALUES ({marks})', tuple(v for _, v in use))

def raw_sql(target, sql: str, params=(), *, reason: str, commit: bool = True):
    """L2 受控裸 SQL：必须显式给出非空 `reason`（仅限迁移/脏数据/锁与只读注入）。

    实例/`sqlite3.Connection` 目标返回游标；路径目标对查询返回行列表、写操作返回 rowcount。
    """
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("raw_sql 必须提供非空 reason（限定 legacy/dirty/lock/readonly）")
    if not isinstance(sql, str) or not sql.strip():
        raise ValueError("raw_sql 的 sql 不能为空")
    is_q = sql.lstrip().upper().startswith(("SELECT", "PRAGMA"))
    with _conn(target, commit=commit) as con:
        cur = con.execute(sql, tuple(params or ()))
        if isinstance(target, (str, Path)):
            return cur.fetchall() if is_q else cur.rowcount
        return cur

def time_travel(target, table: str, col: str, where_sql: str, params, ts_val) -> int:
    """L2 时间回写：严格表/列白名单 + 标识符正则 + 实表列校验 + 参数绑定。"""
    if not isinstance(table, str) or table not in _TABLES or not _IDENT_RE.match(table):
        raise ValueError(f"time_travel 表不在白名单：{table!r}")
    if not isinstance(col, str) or col not in _TIME_COLS or not _IDENT_RE.match(col):
        raise ValueError(f"time_travel 列不在白名单：{col!r}")
    if not isinstance(where_sql, str) or not where_sql.strip() or ";" in where_sql:
        raise ValueError(f"time_travel where_sql 非法：{where_sql!r}")
    p = tuple(params or ())
    with _conn(target) as con:
        actual = _table_cols(con, table)
        if col not in actual:
            raise ValueError(f"表 {table} 不存在列 {col}")
        cur = con.execute(f'UPDATE "{table}" SET "{col}"=? WHERE {where_sql}', (ts_val, *p))
        return int(cur.rowcount)

@contextlib.contextmanager
def lock_holder(db_path, *, reason: str, timeout: float = 5.0):
    """L2 独立连接持有写锁上下文（锁竞争测试专用）：进入 BEGIN IMMEDIATE，退出回滚关闭。"""
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("lock_holder 必须提供非空 reason")
    con = sqlite3.connect(str(db_path), timeout=float(timeout), isolation_level=None)
    try:
        con.execute("PRAGMA busy_timeout=5000")
        con.execute("BEGIN IMMEDIATE")
        yield con
    finally:
        try:
            if con.in_transaction:
                con.rollback()
        finally:
            con.close()

def seed_space(target, name: str, *, space_id: str | None = None,
               instance_id: str | None = None, allow_reserved: bool = False) -> dict:
    """L1 建 Space：Archive 走 `create_space`/`resolve_space`（幂等），返回含 `space_id`/`name` 字典。"""
    inst = str(instance_id or getattr(target, "instance_id", None) or "local")
    if _is_archive(target) and instance_id is None:
        if space_id:
            hit = target.get_space_by_id(space_id)
            if hit:
                return hit
        try:
            got = target.create_space(str(name), space_id=space_id, allow_reserved=allow_reserved)
            full = target.get_space_by_id(got["space_id"]) if got.get("space_id") else None
            return dict(full or got, space_id=got.get("space_id"), name=got.get("name", str(name)))
        except Exception as exc:
            from webui_name_map import NameMapError
            if not isinstance(exc, NameMapError) or getattr(exc, "code", None) != "conflict":
                raise
            hit = target.resolve_space(str(name), prefer_id=False)
            if isinstance(hit, dict) and hit.get("space_id"):
                return hit
            raise
    sid = space_id or f"sp_{uuid.uuid4().hex[:8]}"
    row = {"instance_id": inst, "space_id": sid, "name": str(name), "name_ci": _ci(name),
           "created_at": _now_iso(), "updated_at": _now_iso()}
    with _conn(target) as con:
        _insert_row(con, "spaces", row, or_ignore=True)
    return row

def seed_agent(target, space_id: str, name: str, *, seat_id: str | None = None,
               instance_id: str | None = None) -> dict:
    """L1 建 v3 `agents` 映射行（幂等）。"""
    inst = str(instance_id or getattr(target, "instance_id", None) or "local")
    if _is_archive(target) and instance_id is None:
        from webui_name_map import NameMapError
        try:
            got = target.create_seat(space_id, str(name), seat_id=seat_id)
            full = target.get_seat_by_id(space_id, got["seat_id"]) if got.get("seat_id") else None
            return dict(full or got)
        except NameMapError as exc:
            if getattr(exc, "code", None) != "conflict":
                raise
        hit = ((target.get_seat_by_id(space_id, seat_id) if seat_id else None)
               or target.resolve_seat_in_space(space_id, str(name)))
        if isinstance(hit, dict) and hit.get("seat_id"):
            return hit
        sid = seat_id or f"ag_{uuid.uuid4().hex[:8]}"
    row = {"instance_id": inst, "space_id": space_id, "seat_id": sid, "name": str(name),
           "name_ci": _ci(name), "created_at": _now_iso(), "updated_at": _now_iso()}
    with _conn(target) as con:
        _insert_row(con, "agents", row, or_ignore=True)
    return row

def seed_seat(target, ns: str, seat_id: str, *, kind: str = "card", name: str | None = None,
              payload=None, instance_id: str | None = None, archived_at: str | None = None,
              ts: str | None = None, sync_map: bool = True) -> dict:
    """L1 写 `seats` 卡/状态并默认同步 v3 `spaces`/`agents` 映射（`sync_map=False` 可造孤儿测试数据）。"""
    label = str(name or (payload.get("name") if isinstance(payload, dict) and payload.get("name") else seat_id))
    ptxt = payload if isinstance(payload, str) else json.dumps(
        payload if isinstance(payload, dict) else {"id": seat_id, "name": label},
        ensure_ascii=False)
    inst = str(instance_id or getattr(target, "instance_id", None) or "local")
    if _is_archive(target):
        target.upsert_seat(str(ns), str(seat_id), kind, ptxt, instance_id=inst)
        if sync_map:
            with _conn(target, commit=False) as con:
                has_nm = _has_table(con, "spaces") and _has_table(con, "agents")
            if has_nm:
                sid_sp = None
                hit = target.resolve_space(str(ns), prefer_id=True)
                if isinstance(hit, dict) and hit.get("space_id"):
                    sid_sp = str(hit["space_id"])
                elif str(ns).startswith("sp_"):
                    sid_sp = str(ns)
                    target.ensure_space_if_absent(sid_sp)
                else:
                    sid_sp = seed_space(target, str(ns))["space_id"]
                if instance_id is None:
                    target.ensure_space_if_absent(sid_sp)
                    target.ensure_seat_if_absent(sid_sp, str(seat_id), name=label)
                else:
                    ag = {"instance_id": inst, "space_id": sid_sp, "seat_id": str(seat_id),
                          "name": label, "name_ci": _ci(label),
                          "created_at": _now_iso(), "updated_at": _now_iso()}
                    with _conn(target) as con:
                        _insert_row(con, "agents", ag, or_ignore=True)
        if archived_at is not None:
            time_travel(target, "seats", "archived_at", "ns=? AND seat_id=? AND kind=? AND instance_id=?",
                        (ns, seat_id, kind, inst), archived_at)
        if ts is not None:
            time_travel(target, "seats", "updated_at", "ns=? AND seat_id=? AND kind=? AND instance_id=?",
                        (ns, seat_id, kind, inst), ts)
        return {"ns": str(ns), "seat_id": str(seat_id), "kind": kind, "name": label}
    row = {"ns": str(ns), "seat_id": str(seat_id), "kind": kind, "payload": ptxt,
           "updated_at": ts or _now_iso(), "archived_at": archived_at, "instance_id": inst}
    with _conn(target) as con:
        _insert_row(con, "seats", row, or_ignore=True)
    return row

def seed_event(target, kind: str, ns: str | None, detail, *, at: str | None = None,
               instance_id: str | None = None, origin_instance: str | None = None) -> int:
    """L1 写 `events` 行；`at` 可选经内部时间回写。返回 rowid（或新增行 id）。"""
    payload = detail if isinstance(detail, str) else json.dumps(detail, ensure_ascii=False)
    if _is_archive(target):
        rid = int(target.add_event(kind, ns, detail))
        if at is not None:
            time_travel(target, "events", "at", "id=?", (rid,), at)
        return rid
    row = {"at": at or _now_iso(), "kind": kind, "ns": ns, "detail": payload,
           "instance_id": instance_id or "local", "origin_instance": origin_instance or instance_id or "local"}
    with _conn(target) as con:
        cur = _insert_row(con, "events", row)
        return int(cur.lastrowid)

def seed_message(target, *, msg_id: str | None = None, ns: str = "ns1", topic: str | None = None,
                 direction: str = "inbox", from_id: str = "u", to_id: str = "v", body: str = "m",
                 ts: str | None = None, received_at: str | None = None, from_ns: str | None = None,
                 origin_instance: str | None = None, kind: str = "", reply_to=None,
                 ack_for=None, insert_ignore: bool = True) -> str:
    """L1 写归档私信；`received_at`/`ts` 可选回写。返回 `msg_id`。"""
    mid = str(msg_id or uuid.uuid4().hex)
    ts_txt = str(ts or _now_iso())
    rec_at = received_at if received_at is not None else ts
    inst = str(origin_instance or getattr(target, "instance_id", None) or "local")
    if _is_archive(target) and insert_ignore:
        m = {"id": mid, "from": from_id, "to": to_id, "body": body, "ts": ts_txt,
             "reply_to": reply_to, "kind": kind}
        if ack_for is not None:
            m["ack_for"] = ack_for
        target.add_message(m, ns=str(ns), topic=topic or f"{ns}/t", direction=direction,
                           from_ns=from_ns, origin_instance=inst)
        if rec_at is not None:
            time_travel(target, "messages", "received_at", "msg_id=? AND origin_instance=?",
                        (mid, inst), rec_at)
        return mid
    row = {"msg_id": mid, "id": mid, "ns": str(ns), "topic": topic or f"{ns}/t",
           "direction": direction, "from_id": from_id, "to_id": to_id, "body": body,
           "reply_to": reply_to, "ts": ts_txt, "received_at": rec_at or _now_iso(),
           "from_ns": from_ns, "origin_instance": inst, "kind": kind,
           "ack_for": json.dumps(ack_for) if isinstance(ack_for, list) else (ack_for or "[]")}
    with _conn(target) as con:
        _insert_row(con, "messages", row, or_ignore=insert_ignore)
    return mid

def seed_group_message(target, *, msg_id: str | None = None, ns: str = "ns1", room: str = "default",
                       from_id: str = "u", from_ns: str | None = None, body: str = "g",
                       reply_to=None, mentions=None, mention_all: int = 0, ts: str | None = None,
                       received_at: str | None = None, origin_instance: str | None = None,
                       room_key: str | None = None, ts_ms: int | None = None,
                       kind: str = "") -> str:
    """L1 写群消息（Archive 走 `add_group_message` 含发号/幂等），返回 `msg_id`。"""
    mid = str(msg_id or uuid.uuid4().hex)
    inst = str(origin_instance or getattr(target, "instance_id", None) or "local")
    rec_at = received_at if received_at is not None else ts
    if _is_archive(target):
        m = {"id": mid, "from": from_id, "body": body, "ts": str(ts or _now_iso()),
             "reply_to": reply_to, "mentions": list(mentions or []),
             "mention_all": int(mention_all), "from_ns": from_ns, "kind": kind}
        if ts_ms is not None:
            m["ts_ms"] = ts_ms
        target.add_group_message(m, ns=str(ns), room=str(room),
                                 origin_instance=inst, room_key=room_key)
        if rec_at is not None:
            time_travel(target, "group_messages", "received_at", "msg_id=? AND origin_instance=?",
                        (mid, inst), rec_at)
        return mid
    row = {"msg_id": mid, "ns": str(ns), "room": str(room), "from_id": from_id,
           "from_ns": from_ns, "body": body, "reply_to": reply_to,
           "mentions": json.dumps(list(mentions or []), ensure_ascii=False),
           "mention_all": int(mention_all), "ts": str(ts or _now_iso()),
           "received_at": rec_at or _now_iso(), "origin_instance": inst,
           "room_key": room_key if room_key is not None else f"{inst}:{ns}/{room}",
           "kind": kind, "ack_for": "[]"}
    with _conn(target) as con:
        _insert_row(con, "group_messages", row, or_ignore=True)
    return mid

def seed_mcp_read(target, ns: str, seat_id: str, msg_id: str, *,
                  origin_instance: str | None = None, read_at: str | None = None) -> bool:
    """L1 写 `mcp_read`：优先公开 `mcp_mark_read`（归属 inbox 私信），无源消息时显式补 `mcp_read` 行。"""
    ok = False
    if _is_archive(target):
        ok = bool(target.mcp_mark_read(ns, seat_id, msg_id, origin_instance=origin_instance))
    if not ok:
        row = {"ns": ns, "seat_id": seat_id, "msg_id": str(msg_id),
               "read_at": read_at or _now_iso(), "origin_instance": origin_instance or "local"}
        with _conn(target) as con:
            _insert_row(con, "mcp_read", row, or_ignore=True)
    elif read_at is not None:
        raw_sql(target, "UPDATE mcp_read SET read_at=? WHERE ns=? AND seat_id=? AND msg_id=?",
                (read_at, ns, seat_id, msg_id), reason="seed-mcp-read-at")
    return True

def seed_mcp_agent(target, ns: str, seat_id: str, *, broadcast: bool = False) -> None:
    """L1 授权 MCP Agent（Archive 走公开 `mcp_agent_allow`）。"""
    if _is_archive(target):
        target.mcp_agent_allow(ns, seat_id, broadcast=bool(broadcast))
        return
    with _conn(target) as con:
        _insert_row(con, "mcp_agents", {"ns": ns, "seat_id": seat_id,
                    "broadcast": 1 if broadcast else 0, "created_at": _now_iso()}, or_ignore=True)

def seed_mcp_watermark(target, ns: str, seat_id: str, *, window_s: float = 3600.0,
                       since_ts: str | None = None, created_at: str | None = None,
                       ts: str | None = None) -> None:
    """L1 写 `mcp_seat_watermark`（首次走公开 `mcp_ensure_watermark`，支持显式时间覆盖）。"""
    if _is_archive(target):
        target.mcp_ensure_watermark(ns, seat_id, window_s)
        if since_ts is not None:
            raw_sql(target, "UPDATE mcp_seat_watermark SET since_ts=? WHERE ns=? AND seat_id=?",
                    (since_ts, ns, seat_id), reason="seed-watermark-ts")
        cat = created_at or ts
        if cat is not None:
            time_travel(target, "mcp_seat_watermark", "created_at",
                        "ns=? AND seat_id=?", (ns, seat_id), cat)
        return
    with _conn(target) as con:
        _insert_row(con, "mcp_seat_watermark", {
            "ns": ns, "seat_id": seat_id, "since_ts": since_ts or _iso_before(window_s),
            "created_at": created_at or ts or _now_iso()}, or_ignore=True)

def seed_mcp_group_cursor(target, ns: str, seat_id: str, room: str = "default", *,
                          window_s: float = 3600.0, room_key: str | None = None,
                          last_seq: int | None = None, updated_at: str | None = None,
                          ts: str | None = None) -> None:
    """L1 写 `mcp_group_cursor`（首次走公开 `mcp_ensure_group_cursor`，支持游标位置/时间覆盖）。"""
    if _is_archive(target):
        target.mcp_ensure_group_cursor(ns, seat_id, room, window_s, room_key=room_key)
        if last_seq is not None:
            time_travel(target, "mcp_group_cursor", "last_seq",
                        "ns=? AND seat_id=? AND room=?", (ns, seat_id, room), int(last_seq))
        uat = updated_at or ts
        if uat is not None:
            time_travel(target, "mcp_group_cursor", "updated_at",
                        "ns=? AND seat_id=? AND room=?", (ns, seat_id, room), uat)
        return
    rk = room_key if room_key is not None else f"{getattr(target, 'instance_id', None) or 'local'}:{ns}/{room}"
    with _conn(target) as con:
        _insert_row(con, "mcp_group_cursor", {
            "ns": ns, "seat_id": seat_id, "room": room, "last_seq": int(last_seq or 0),
            "updated_at": updated_at or ts or _now_iso(), "room_key": rk, "vec_json": "{}"},
            or_ignore=True)

def legacy_archive_fixture(path, version: int = 2, *,
                           with_ack_tokens: bool = True,
                           include_indexes: bool = True,
                           user_version: int | None = None) -> Path:
    """L3 用裸 sqlite3 建真实 v1/v2 schema 库并写 `user_version`，绝不调用 `Archive`。"""
    if int(version) not in (1, 2):
        raise ValueError(f"legacy_archive_fixture 仅支持 version=1|2，实得 {version!r}")
    from webui_archive_migrate import MCP_V2_DDL, CORE_V2_DDL, V2_INDEX_DDLS, WAKE_OFFLINE_TABLE_DDL
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(p), timeout=10.0)
    try:
        if int(version) == 1:
            for ddl in _V1_CORE_DDL:
                con.execute(ddl)
            for name in ("mcp_agents", "mcp_seat_watermark"):
                con.execute(MCP_V2_DDL[name])
        else:
            for ddl in (*CORE_V2_DDL.values(), *MCP_V2_DDL.values(), WAKE_OFFLINE_TABLE_DDL):
                con.execute(ddl)
            if with_ack_tokens:
                con.execute(_ACK_TOKENS_DDL)
            if include_indexes:
                for ddl in V2_INDEX_DDLS:
                    con.execute(ddl)
        uv = int(user_version) if user_version is not None else int(version)
        con.execute(f"PRAGMA user_version = {uv}")
        con.commit()
    finally:
        con.close()
    return p
