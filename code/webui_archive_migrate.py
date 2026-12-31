"""批63 T1：`archive.db` v1→v2 快照与原子安全迁移（spec §3.0.2 / IN-06 §6.4）。

零反向 import `webui_archive`（防循环依赖）；所有 DDL 在单一 `BEGIN IMMEDIATE` 事务内执行，
失败整体 ROLLBACK 并由调用方关闭连接；迁移前用 SQLite `.backup` API 生成同目录 0600 独立快照
（`<db名>.pre-v2.bak`，对 `archive.db` 即 `archive.db.pre-v2.bak`）并只读校验 `integrity_check == "ok"`。
"""
from __future__ import annotations

import os
import secrets
import sqlite3
from pathlib import Path

from webui_archive_migrate_v3 import (
    SNAPSHOT_V3_SUFFIX, create_pre_v3_snapshot, migrate_archive_v3)

SNAPSHOT_SUFFIX = ".pre-v2.bak"

CORE_V2_DDL = {
    "messages": (
        "CREATE TABLE IF NOT EXISTS messages ("
        "msg_id TEXT NOT NULL, ns TEXT NOT NULL, topic TEXT NOT NULL,"
        " direction TEXT NOT NULL, from_id TEXT NOT NULL, to_id TEXT NOT NULL,"
        " body TEXT NOT NULL, reply_to TEXT, ts TEXT NOT NULL,"
        " received_at TEXT NOT NULL, from_ns TEXT,"
        " origin_instance TEXT NOT NULL DEFAULT 'local',"
        " kind TEXT NOT NULL DEFAULT '',"
        " ack_for TEXT NOT NULL DEFAULT '[]',"
        " PRIMARY KEY (origin_instance, msg_id))"
    ),
    "group_messages": (
        "CREATE TABLE IF NOT EXISTS group_messages ("
        "seq INTEGER PRIMARY KEY AUTOINCREMENT,"
        " msg_id TEXT NOT NULL, ns TEXT NOT NULL,"
        " room TEXT NOT NULL DEFAULT 'default', from_id TEXT NOT NULL,"
        " from_ns TEXT, body TEXT NOT NULL, reply_to TEXT,"
        " mentions TEXT NOT NULL DEFAULT '[]',"
        " mention_all INTEGER NOT NULL DEFAULT 0, ts TEXT NOT NULL,"
        " received_at TEXT NOT NULL,"
        " origin_instance TEXT NOT NULL DEFAULT 'local',"
        " room_key TEXT NOT NULL DEFAULT '',"
        " origin_seq INTEGER NOT NULL DEFAULT 0,"
        " ts_ms INTEGER NOT NULL DEFAULT 0,"
        " kind TEXT NOT NULL DEFAULT '',"
        " ack_for TEXT NOT NULL DEFAULT '[]',"
        " UNIQUE (origin_instance, msg_id))"
    ),
    "seats": (
        "CREATE TABLE IF NOT EXISTS seats ("
        "ns TEXT NOT NULL, seat_id TEXT NOT NULL, kind TEXT NOT NULL,"
        " payload TEXT NOT NULL, updated_at TEXT NOT NULL, archived_at TEXT,"
        " instance_id TEXT NOT NULL DEFAULT 'local',"
        " PRIMARY KEY (instance_id, ns, seat_id, kind))"
    ),
    "mirror_read": (
        "CREATE TABLE IF NOT EXISTS mirror_read ("
        "origin_instance TEXT NOT NULL DEFAULT 'local',"
        " msg_id TEXT NOT NULL, read_at TEXT NOT NULL,"
        " PRIMARY KEY (origin_instance, msg_id))"
    ),
    "events": (
        "CREATE TABLE IF NOT EXISTS events ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT,"
        " at TEXT NOT NULL, kind TEXT NOT NULL, ns TEXT, detail TEXT,"
        " instance_id TEXT NOT NULL DEFAULT 'local',"
        " origin_instance TEXT NOT NULL DEFAULT 'local')"
    ),
    "origin_seq_counters": (
        "CREATE TABLE IF NOT EXISTS origin_seq_counters ("
        "room_key TEXT NOT NULL, origin_instance TEXT NOT NULL,"
        " next_seq INTEGER NOT NULL, PRIMARY KEY (room_key, origin_instance))"
    ),
}

WAKE_OFFLINE_TABLE_DDL = (
    "CREATE TABLE IF NOT EXISTS wake_offline_mentions ("
    "instance_id TEXT NOT NULL, ns TEXT NOT NULL, seat_id TEXT NOT NULL,"
    " origin_instance TEXT NOT NULL, msg_id TEXT NOT NULL,"
    " room_key TEXT NOT NULL DEFAULT '', room TEXT NOT NULL DEFAULT 'default',"
    " sender TEXT NOT NULL DEFAULT '', body_preview TEXT NOT NULL DEFAULT '',"
    " ts_ms INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,"
    " delivered_at TEXT,"
    " PRIMARY KEY (instance_id, ns, seat_id, origin_instance, msg_id))"
)

WAKE_OFFLINE_INDEX_DDLS = (
    "CREATE INDEX IF NOT EXISTS idx_wake_offline_seat_ts"
    " ON wake_offline_mentions (instance_id, ns, seat_id, delivered_at, ts_ms)",
    "CREATE INDEX IF NOT EXISTS idx_wake_offline_created"
    " ON wake_offline_mentions (created_at)",
)

V2_INDEX_DDLS = (
    "CREATE INDEX IF NOT EXISTS idx_messages_ns_time ON messages(ns, received_at)",
    "CREATE INDEX IF NOT EXISTS idx_messages_ns_to ON messages(ns, to_id, received_at)",
    "CREATE INDEX IF NOT EXISTS idx_messages_received_at ON messages(received_at)",
    "CREATE INDEX IF NOT EXISTS idx_messages_msgid_bin ON messages(msg_id COLLATE BINARY)",
    "CREATE INDEX IF NOT EXISTS idx_messages_ns_to_msgid ON messages(ns, to_id, msg_id COLLATE BINARY)",
    "CREATE INDEX IF NOT EXISTS idx_archive_group_ns_room_seq ON group_messages(ns, room, seq)",
    "CREATE INDEX IF NOT EXISTS idx_group_messages_ns_room_seq ON group_messages(ns, room, seq)",
    "CREATE INDEX IF NOT EXISTS idx_group_messages_received_at ON group_messages(received_at)",
    "CREATE INDEX IF NOT EXISTS idx_group_messages_room_sort ON group_messages(room_key, ts_ms, origin_instance, msg_id)",
    "CREATE INDEX IF NOT EXISTS idx_group_messages_origin_seq ON group_messages(room_key, origin_instance, origin_seq)",
    "CREATE INDEX IF NOT EXISTS idx_group_messages_msgid_bin ON group_messages(msg_id COLLATE BINARY)",
    "CREATE INDEX IF NOT EXISTS idx_group_messages_ns_msgid ON group_messages(ns, msg_id COLLATE BINARY)",
    "CREATE INDEX IF NOT EXISTS idx_events_at ON events(at)",
    "CREATE INDEX IF NOT EXISTS idx_events_ns_id ON events(ns, id)",
    "CREATE INDEX IF NOT EXISTS idx_mcp_outbox_msgid ON mcp_outbox(msg_id COLLATE BINARY)",
    "CREATE INDEX IF NOT EXISTS idx_mcp_outbox_owner ON mcp_outbox(instance, ns, seat_id)",
    *WAKE_OFFLINE_INDEX_DDLS,
)
V2_INDEX_NAMES = tuple(ddl.split(" IF NOT EXISTS ", 1)[1].split(" ", 1)[0]
                       for ddl in V2_INDEX_DDLS)


def _ensure_v2_indexes(conn: sqlite3.Connection) -> None:
    for ddl in V2_INDEX_DDLS:
        conn.execute(ddl)

MCP_V2_DDL = {
    "mcp_agents": (
        "CREATE TABLE IF NOT EXISTS mcp_agents ("
        "ns TEXT NOT NULL, seat_id TEXT NOT NULL,"
        " broadcast INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,"
        " PRIMARY KEY (ns, seat_id))"
    ),
    "mcp_seat_watermark": (
        "CREATE TABLE IF NOT EXISTS mcp_seat_watermark ("
        "ns TEXT NOT NULL, seat_id TEXT NOT NULL, since_ts TEXT NOT NULL,"
        " created_at TEXT NOT NULL, PRIMARY KEY (ns, seat_id))"
    ),
    "mcp_read": (
        "CREATE TABLE IF NOT EXISTS mcp_read ("
        "ns TEXT NOT NULL, seat_id TEXT NOT NULL, msg_id TEXT NOT NULL,"
        " read_at TEXT NOT NULL, origin_instance TEXT NOT NULL DEFAULT 'local',"
        " PRIMARY KEY (ns, seat_id, origin_instance, msg_id))"
    ),
    "mcp_group_cursor": (
        "CREATE TABLE IF NOT EXISTS mcp_group_cursor ("
        "ns TEXT NOT NULL, seat_id TEXT NOT NULL, room TEXT NOT NULL,"
        " last_seq INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL,"
        " room_key TEXT NOT NULL DEFAULT '', vec_json TEXT NOT NULL DEFAULT '{}',"
        " PRIMARY KEY (ns, seat_id, room))"
    ),
    "mcp_outbox": (
        "CREATE TABLE IF NOT EXISTS mcp_outbox ("
        "msg_id TEXT NOT NULL, instance TEXT NOT NULL DEFAULT 'local',"
        " ns TEXT NOT NULL, seat_id TEXT NOT NULL, recipient TEXT NOT NULL,"
        " kind TEXT NOT NULL, room TEXT, sent_at TEXT NOT NULL,"
        " confirmed_at TEXT, replied_at TEXT, reply_msg_id TEXT,"
        " settle_at TEXT, created_at TEXT NOT NULL,"
        " recipient_instance TEXT NOT NULL DEFAULT 'local',"
        " recipient_ns TEXT NOT NULL DEFAULT '',"
        " recipient_seat TEXT NOT NULL DEFAULT '',"
        " ack_msg_id TEXT, PRIMARY KEY (instance, msg_id))"
    ),
    "mcp_idempotency": (
        "CREATE TABLE IF NOT EXISTS mcp_idempotency ("
        "instance TEXT NOT NULL DEFAULT 'local', ns TEXT NOT NULL,"
        " seat_id TEXT NOT NULL, client_msg_id TEXT NOT NULL,"
        " msg_id TEXT NOT NULL, result_json TEXT NOT NULL,"
        " created_at TEXT NOT NULL, expires_at TEXT NOT NULL,"
        " status TEXT NOT NULL DEFAULT 'done',"
        " updated_at REAL NOT NULL DEFAULT 0,"
        " PRIMARY KEY (instance, ns, seat_id, client_msg_id))"
    ),
}

ALL_V2_DDL = {**CORE_V2_DDL, **MCP_V2_DDL}

# 重建目标表的列顺序（与上方 CREATE TABLE 列序一致）与预期主键序
REBUILD_COLS: dict[str, tuple[str, ...]] = {
    "messages": ("msg_id", "ns", "topic", "direction", "from_id", "to_id", "body",
                 "reply_to", "ts", "received_at", "from_ns", "origin_instance", "kind", "ack_for"),
    "group_messages": ("seq", "msg_id", "ns", "room", "from_id", "from_ns", "body",
                       "reply_to", "mentions", "mention_all", "ts", "received_at",
                       "origin_instance", "room_key", "origin_seq", "ts_ms", "kind", "ack_for"),
    "seats": ("ns", "seat_id", "kind", "payload", "updated_at", "archived_at", "instance_id"),
    "mirror_read": ("origin_instance", "msg_id", "read_at"),
    "mcp_read": ("ns", "seat_id", "msg_id", "read_at", "origin_instance"),
    "mcp_group_cursor": ("ns", "seat_id", "room", "last_seq", "updated_at", "room_key", "vec_json"),
    "mcp_outbox": ("msg_id", "instance", "ns", "seat_id", "recipient", "kind", "room",
                   "sent_at", "confirmed_at", "replied_at", "reply_msg_id", "settle_at",
                   "created_at", "recipient_instance", "recipient_ns", "recipient_seat", "ack_msg_id"),
}

EXPECTED_PK: dict[str, tuple[str, ...]] = {
    "messages": ("origin_instance", "msg_id"),
    "group_messages": ("seq",),
    "seats": ("instance_id", "ns", "seat_id", "kind"),
    "mirror_read": ("origin_instance", "msg_id"),
    "mcp_read": ("ns", "seat_id", "origin_instance", "msg_id"),
    "mcp_group_cursor": ("ns", "seat_id", "room"),
    "mcp_outbox": ("instance", "msg_id"),
}

ADDITIVE_COLS: dict[str, dict[str, str]] = {
    "events": {"instance_id": "TEXT NOT NULL DEFAULT 'local'",
               "origin_instance": "TEXT NOT NULL DEFAULT 'local'"},
    "mcp_idempotency": {"status": "TEXT NOT NULL DEFAULT 'done'",
                       "updated_at": "REAL NOT NULL DEFAULT 0"},
}

# 迁移时旧表缺列的 SQL 填充默认值（覆盖全部可空旧列与全部新增列）
COL_SQL_DEFAULT: dict[str, str] = {
    "from_ns": "NULL", "archived_at": "NULL", "reply_to": "NULL", "room": "'default'",
    "room_key": "''", "mentions": "'[]'", "mention_all": "0", "origin_instance": "'local'",
    "instance_id": "'local'", "kind": "''", "ack_for": "'[]'", "origin_seq": "0", "ts_ms": "0",
    "last_seq": "0", "vec_json": "'{}'", "version": "2", "status": "'done'", "updated_at": "0",
    "recipient_instance": "'local'", "recipient_ns": "''", "recipient_seat": "''",
    "ack_msg_id": "NULL", "broadcast": "0",
}


def _rename_create_for_temp(ddl: str, temp_name: str) -> str:
    marker = "CREATE TABLE IF NOT EXISTS "
    assert ddl.startswith(marker), f"非预期建表 DDL 前缀：{ddl[:40]!r}"
    rest = ddl[len(marker):]
    _, _, tail = rest.partition(" ")
    return f"CREATE TABLE {temp_name} {tail}"


def _table_info(conn: sqlite3.Connection, table: str) -> tuple[list[str], tuple[str, ...]]:
    rows = conn.execute(f'PRAGMA table_info("{table}")').fetchall()
    cols = [r[1] for r in rows]
    pk = tuple(r[1] for r in sorted((r for r in rows if r[5]), key=lambda r: r[5]))
    return cols, pk


def _snapshot_v1_ok(path: Path) -> bool:
    """已存在快照须为可读一致且 `user_version < 2` 的纯 v1 库，才允许复用不覆盖。"""
    if not path.is_file():
        return False
    con = None
    try:
        con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0)
        ic = con.execute("PRAGMA integrity_check").fetchall()
        uv = int(con.execute("PRAGMA user_version").fetchone()[0])
        return ic == [("ok",)] and uv < 2
    except sqlite3.Error:
        return False
    finally:
        if con is not None:
            con.close()


def create_pre_v2_snapshot(db_path: Path, *, snapshot_path: Path | None = None,
                           overwrite: bool = False) -> Path:
    """用 SQLite `.backup` API 落独立 0600 一致性快照；已存在合法纯 v1 快照默认保留不覆盖。"""
    src_path = Path(db_path)
    snap_path = (Path(snapshot_path) if snapshot_path is not None
                 else src_path.with_name(src_path.name + SNAPSHOT_SUFFIX))
    if not overwrite and _snapshot_v1_ok(snap_path):
        os.chmod(snap_path, 0o600)
        return snap_path
    tmp = snap_path.with_name(f".{snap_path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp")
    src = dst = chk = None
    try:
        src = sqlite3.connect(src_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10.0)
        dst = sqlite3.connect(str(tmp), timeout=10.0)
        src.backup(dst)
        dst.execute("PRAGMA journal_mode=DELETE")
        dst.close()
        dst = None
        src.close()
        src = None
        os.chmod(tmp, 0o600)
        chk = sqlite3.connect(tmp.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0)
        ic = chk.execute("PRAGMA integrity_check").fetchall()
        uv_new = int(chk.execute("PRAGMA user_version").fetchone()[0])
        chk.close()
        chk = None
        if ic != [("ok",)] or uv_new >= 2:
            raise RuntimeError(f"迁移前快照非纯 v1 或 integrity 非 ok：{snap_path} uv={uv_new} {ic[:2]}")
        os.replace(tmp, snap_path)
        os.chmod(snap_path, 0o600)
        return snap_path
    finally:
        for con in (chk, dst, src):
            if con is not None:
                try:
                    con.close()
                except sqlite3.Error:
                    pass
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass


def _rebuild_select_exprs(t: str, cols: tuple[str, ...], old_cols: list[str],
                          inst_lit: str) -> list[str]:
    """重建表 SELECT 表达式：`inst` 真实回填 `origin_instance`/`instance_id`，空 `room_key` 回填规范键。"""
    origin_expr = (f"COALESCE(NULLIF(origin_instance, ''), {inst_lit})"
                   if "origin_instance" in old_cols else inst_lit)
    room_sql = (f"{origin_expr} || ':' || ns || '/' || COALESCE(NULLIF(room, ''), 'default')")
    out = []
    for c in cols:
        if c == "origin_instance":
            out.append(origin_expr)
        elif c == "instance_id" and t == "seats":
            out.append(f"COALESCE(NULLIF(instance_id, ''), {inst_lit})"
                       if "instance_id" in old_cols else inst_lit)
        elif c == "room_key" and t == "group_messages":
            out.append(f"CASE WHEN COALESCE(room_key, '') <> '' THEN room_key ELSE {room_sql} END"
                       if "room_key" in old_cols else room_sql)
        elif c in old_cols:
            out.append(c)
        else:
            out.append(COL_SQL_DEFAULT.get(c, "NULL"))
    return out


def _backfill_outbox_targets(conn: sqlite3.Connection,
                             target_instance: str | None = None) -> None:
    """迁移事务内补齐 `mcp_outbox` 群 `room` 与非群 `recipient_instance/ns/seat`（解析 `<inst>:<ns>/<seat>`）。"""
    conn.execute("UPDATE mcp_outbox SET room=substr(recipient, 7)"
                 " WHERE recipient LIKE 'group:%' AND (room IS NULL OR room='')")
    rows = conn.execute(
        "SELECT rowid, instance, recipient, recipient_instance, recipient_ns, recipient_seat"
        " FROM mcp_outbox").fetchall()
    target = str(target_instance or "local")
    for rowid, inst, recip, ri, rn, rs in rows:
        recip_s, inst_s = str(recip or ""), str(inst or "local")
        if recip_s.startswith("group:"):
            continue
        pns, pseat = recip_s, ""
        if "/" in recip_s:
            pns, _, pseat = recip_s.rpartition("/")
        pinst, real_ns = pns.partition(":")[0::2] if ":" in pns else ("", pns)
        ri_s = str(ri or "")
        if pinst and pinst != "local":
            t_i = pinst
        elif ri_s and ri_s != "local":
            t_i = ri_s
        elif target != "local":
            t_i = target
        elif inst_s != "local":
            t_i = inst_s
        else:
            t_i = "local"
        t_n = rn or real_ns
        t_s = rs or pseat
        if (t_i, str(t_n or ""), str(t_s or "")) != (ri_s, str(rn or ""), str(rs or "")):
            conn.execute(
                "UPDATE mcp_outbox SET recipient_instance=?, recipient_ns=?, recipient_seat=?"
                " WHERE rowid=?", (t_i, t_n, t_s, rowid))


def migrate_archive_v2(conn: sqlite3.Connection, db_path: Path, *,
                       instance_id: str = "local",
                       ensure_indexes=None,
                       snapshot_path: Path | None = None,
                       take_snapshot: bool = True,
                       in_transaction: bool = False) -> Path:
    """执行 `.backup` 快照 → 单事务建新表回填/增列 → 行数对账 → 原子换表/索引 → integrity_check。

    `take_snapshot=False`/`in_transaction=True` 供 `Archive.__init__` 在任何 DDL 前已落快照后把全部迁移纳入外层单事务；
    失败整体回滚（快照保留供恢复），本函数绝不改 `user_version`（由外层事务写戳）。
    """
    snap_path = (Path(snapshot_path) if snapshot_path is not None
                 else Path(db_path).with_name(Path(db_path).name + SNAPSHOT_SUFFIX))
    snap = (create_pre_v2_snapshot(db_path, snapshot_path=snap_path)
            if take_snapshot else snap_path)
    inst = str(instance_id or "local")
    inst_lit = "'" + inst.replace("'", "''") + "'"
    tables = list(dict.fromkeys(list(ALL_V2_DDL) + ["wake_offline_mentions"]))
    if not in_transaction:
        conn.execute("BEGIN IMMEDIATE")
    try:
        pre_counts = {t: int(conn.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0])
                      if _table_info(conn, t)[0] else 0 for t in tables}
        for ddl in list(ALL_V2_DDL.values()) + [WAKE_OFFLINE_TABLE_DDL]:
            conn.execute(ddl)
        for t, cols in REBUILD_COLS.items():
            old_cols, cur_pk = _table_info(conn, t)
            need_rebuild = (cur_pk != EXPECTED_PK[t]) or any(c not in old_cols for c in cols)
            if not need_rebuild:
                continue
            tmp_t = f"{t}__v2new"
            conn.execute(f'DROP TABLE IF EXISTS "{tmp_t}"')
            conn.execute(_rename_create_for_temp(ALL_V2_DDL[t], tmp_t))
            sel_exprs = _rebuild_select_exprs(t, cols, old_cols, inst_lit)
            col_list = ", ".join(f'"{c}"' for c in cols)
            expr_list = ", ".join(sel_exprs)
            conn.execute(
                f'INSERT INTO "{tmp_t}" ({col_list}) SELECT {expr_list} FROM "{t}"')
            cnt_old = int(conn.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0])
            cnt_new = int(conn.execute(f'SELECT COUNT(*) FROM "{tmp_t}"').fetchone()[0])
            if cnt_old != cnt_new:
                raise RuntimeError(f"迁移行数对账失败 {t}：{cnt_old} != {cnt_new}")
            conn.execute(f'DROP TABLE "{t}"')
            conn.execute(f'ALTER TABLE "{tmp_t}" RENAME TO "{t}"')
        for t, add_map in ADDITIVE_COLS.items():
            old_cols, _pk = _table_info(conn, t)
            for col, decl in add_map.items():
                if col not in old_cols:
                    conn.execute(f'ALTER TABLE "{t}" ADD COLUMN "{col}" {decl}')
        if inst != "local":
            conn.execute("UPDATE events SET instance_id=? WHERE instance_id='local'", (inst,))
            conn.execute("UPDATE events SET origin_instance=? WHERE origin_instance='local'", (inst,))
            conn.execute("UPDATE mcp_outbox SET instance=? WHERE instance='local'", (inst,))
            conn.execute("UPDATE mcp_idempotency SET instance=? WHERE instance='local'", (inst,))
        _backfill_outbox_targets(conn, target_instance=inst)
        for t in tables:
            post_n = int(conn.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0])
            if post_n != pre_counts[t]:
                raise RuntimeError(f"迁移后全表行数对账失败 {t}：{pre_counts[t]} != {post_n}")
        if ensure_indexes is not None:
            ensure_indexes(conn)
        ic = conn.execute("PRAGMA integrity_check").fetchall()
        if ic != [("ok",)]:
            raise RuntimeError(f"迁移后库内 integrity_check 非 ok：{ic[:3]}")
        if not in_transaction:
            conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
    return snap


# ── 批 65 T2：独立只读演练/校验/离线迁移 CLI ──────────────────────────────

_CLI_TABLES = tuple(dict.fromkeys(list(ALL_V2_DDL) + ["wake_offline_mentions"]))


def _is_wal_header(path: Path) -> bool:
    try:
        with open(path, "rb") as fh:
            hdr = fh.read(100)
        return len(hdr) >= 20 and hdr[18:20] == b"\x02\x02"
    except OSError:
        return False


def _open_readonly(db_path: Path):
    """只读打开：非 WAL 直接目标 `file:<path>?mode=ro`；WAL/含侧车先复制到临时目录，绝不触碰原 db/-wal/-shm。"""
    import shutil
    import tempfile
    p = Path(db_path)
    wal = Path(str(p) + "-wal")
    shm = Path(str(p) + "-shm")
    if _is_wal_header(p) or wal.exists() or shm.exists():
        tmp = Path(tempfile.mkdtemp(prefix="b65-migrate-ro-"))
        try:
            tdb = tmp / "db.sqlite"
            shutil.copyfile(p, tdb)
            for src, suffix in ((wal, "-wal"), (shm, "-shm")):
                if src.is_file():
                    shutil.copyfile(src, Path(str(tdb) + suffix))
            con = sqlite3.connect(tdb.resolve().as_uri() + "?mode=ro",
                                  uri=True, timeout=5.0)
            return con, tmp
        except BaseException:
            shutil.rmtree(tmp, ignore_errors=True)
            raise
    return sqlite3.connect(p.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0), None


def _read_summary(con: sqlite3.Connection, db_path: Path) -> dict:
    uv = int(con.execute("PRAGMA user_version").fetchone()[0])
    ic_rows = con.execute("PRAGMA integrity_check").fetchall()
    integrity = "ok" if ic_rows == [("ok",)] else "; ".join(str(r[0]) for r in ic_rows[:3])
    tabs = {r[0] for r in con.execute(
        "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    rows = {}
    for t in _CLI_TABLES:
        if t in tabs:
            rows[t] = int(con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0])
    return {"db": str(db_path), "user_version": uv, "integrity": integrity,
            "rows": rows, "tables": sorted(tabs)}


def _schema_v2_issues(con: sqlite3.Connection) -> list[str]:
    issues: list[str] = []
    for t, cols in REBUILD_COLS.items():
        old_cols, pk = _table_info(con, t)
        if not old_cols:
            issues.append(f"missing_table:{t}")
            continue
        if pk != EXPECTED_PK[t]:
            issues.append(f"pk_mismatch:{t}:{pk}")
        missing = [c for c in cols if c not in old_cols]
        if missing:
            issues.append(f"missing_columns:{t}:{','.join(missing)}")
    for t, add_map in ADDITIVE_COLS.items():
        old_cols, _pk = _table_info(con, t)
        if not old_cols:
            issues.append(f"missing_table:{t}")
        else:
            missing = [c for c in add_map if c not in old_cols]
            if missing:
                issues.append(f"missing_columns:{t}:{','.join(missing)}")
    old_cols, _pk = _table_info(con, "wake_offline_mentions")
    if not old_cols:
        issues.append("missing_table:wake_offline_mentions")
    idx_names = {r[0] for r in con.execute(
        "SELECT name FROM sqlite_master WHERE type='index'").fetchall()}
    for name in V2_INDEX_NAMES:
        if name not in idx_names:
            issues.append(f"missing_index:{name}")
    return issues


def _online_guard(db_path: Path) -> str | None:
    """在线占用保护：WAL/SHM 侧车存在，或无法取得 EXCLUSIVE 锁均判在线/占用。"""
    p = Path(db_path)
    for suffix, label in (("-wal", "wal"), ("-shm", "shm")):
        if Path(str(p) + suffix).exists():
            return f"{label}_sidecar_present"
    con = None
    try:
        con = sqlite3.connect(p.resolve().as_uri() + "?mode=rw", uri=True, timeout=0.2)
        con.execute("BEGIN EXCLUSIVE")
        con.rollback()
        return None
    except sqlite3.OperationalError as exc:
        return f"database_locked:{type(exc).__name__}"
    finally:
        if con is not None:
            try:
                con.close()
            except sqlite3.Error:
                pass


def _schema_v3_issues(con: sqlite3.Connection) -> list[str]:
    """批68：v3 目标库须有 spaces/agents 映射表且已清场 mcp_ack_tokens。"""
    tabs = {r[0] for r in con.execute(
        "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    issues = [f"missing_table:{t}" for t in ("spaces", "agents") if t not in tabs]
    if "mcp_ack_tokens" in tabs:
        issues.append("obsolete_table:mcp_ack_tokens")
    return issues


def _verify_idle(db_path: Path, instance_id: str | None = None) -> tuple[bool, dict]:
    con, tmp = _open_readonly(db_path)
    try:
        summary = _read_summary(con, db_path)
        issues = _schema_v2_issues(con) + _schema_v3_issues(con)
        if summary["integrity"] != "ok":
            issues.append("integrity_check_failed")
        if summary["user_version"] != 3:
            issues.append(f"user_version_not_3:{summary['user_version']}")
        summary["issues"] = issues
        summary["ok"] = not issues
        if instance_id is not None:
            summary["target_instance_id"] = instance_id
        return not issues, summary
    finally:
        con.close()
        if tmp is not None:
            import shutil
            shutil.rmtree(tmp, ignore_errors=True)


def _cli_dry_run(db_path: Path, instance_id: str | None) -> tuple[int, dict]:
    con, tmp = _open_readonly(db_path)
    try:
        summary = _read_summary(con, db_path)
        summary["issues"] = [] if summary["integrity"] == "ok" else ["integrity_check_failed"]
        summary["ok"] = summary["integrity"] == "ok" and summary["user_version"] <= 3
        summary["needs_migration"] = summary["user_version"] < 3
        snap_suf = SNAPSHOT_SUFFIX if summary["user_version"] < 2 else SNAPSHOT_V3_SUFFIX
        summary["snapshot"] = str(Path(db_path).with_name(Path(db_path).name + snap_suf))
        if instance_id is not None:
            summary["target_instance_id"] = instance_id
        if summary["user_version"] > 3:
            summary["issues"].append(f"user_version_too_high:{summary['user_version']}")
            summary["ok"] = False
        return (0 if summary["ok"] else 1), summary
    finally:
        con.close()
        if tmp is not None:
            import shutil
            shutil.rmtree(tmp, ignore_errors=True)


def _cli_migrate(db_path: Path, instance_id: str, offline_confirmed: bool) -> tuple[int, dict]:
    p = Path(db_path)
    result = {"mode": "migrate", "db": str(p), "instance_id": instance_id,
              "offline_confirmed": bool(offline_confirmed), "ok": False}
    if not offline_confirmed:
        why = _online_guard(p)
        if why:
            result.update({"error": "online_or_locked", "reason": why})
            return 2, result
    con, tmp = _open_readonly(p)
    try:
        pre = _read_summary(con, p)
    finally:
        con.close()
        if tmp is not None:
            import shutil
            shutil.rmtree(tmp, ignore_errors=True)
    result["pre"] = pre
    if pre["integrity"] != "ok":
        result["error"] = "integrity_check_failed"
        return 1, result
    if pre["user_version"] > 3:
        result["error"] = f"user_version_too_high:{pre['user_version']}"
        return 2, result
    if pre["user_version"] == 3:
        # uv=3 旧库也幂等补索引（例如批66新增 idx_events_ns_id）；不改行/不升版本。
        conn = None
        try:
            conn = sqlite3.connect(str(p), timeout=5.0)
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("BEGIN IMMEDIATE")
            _ensure_v2_indexes(conn)
            conn.commit()
        except Exception as exc:  # noqa: BLE001
            if conn is not None and conn.in_transaction:
                try:
                    conn.rollback()
                except sqlite3.Error:
                    pass
            result.update({"error": f"index_ensure_failed:{type(exc).__name__}:{exc}"})
            return 1, result
        finally:
            if conn is not None:
                conn.close()
        ok, summary = _verify_idle(p, instance_id)
        result.update({"post": summary, "snapshot_v3": str(p.with_name(
            p.name + SNAPSHOT_V3_SUFFIX)), "noop": True, "ok": ok,
            "error": None if ok else "verify_failed"})
        return (0 if ok else 1), result
    conn = None
    try:
        if pre["user_version"] == 2:
            # v2→v3：先拍 .pre-v3.bak（不覆 .pre-v2.bak）再单事务迁 v3
            result["snapshot_v3"] = str(create_pre_v3_snapshot(p))
            conn = sqlite3.connect(str(p), timeout=5.0)
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("BEGIN IMMEDIATE")
            _ensure_v2_indexes(conn)
            migrate_archive_v3(conn, instance_id=instance_id, data_dir=p.parent)
            conn.commit()
        else:
            result["snapshot"] = str(create_pre_v2_snapshot(p))
            conn = sqlite3.connect(str(p), timeout=5.0)
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("BEGIN IMMEDIATE")
            migrate_archive_v2(conn, p, instance_id=instance_id,
                               ensure_indexes=_ensure_v2_indexes,
                               take_snapshot=False, in_transaction=True)
            conn.execute("PRAGMA user_version = 2")
            conn.commit()
            # v1→v2 后串联 v2→v3：先拍 .pre-v3.bak（不覆 .pre-v2.bak）再单事务迁 v3
            result["snapshot_v3"] = str(create_pre_v3_snapshot(p))
            conn.execute("BEGIN IMMEDIATE")
            migrate_archive_v3(conn, instance_id=instance_id, data_dir=p.parent)
            conn.commit()
    except Exception as exc:  # noqa: BLE001
        if conn is not None and conn.in_transaction:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
        result.update({"error": f"migrate_failed:{type(exc).__name__}:{exc}"})
        return 1, result
    finally:
        if conn is not None:
            conn.close()
    ok, post = _verify_idle(p, instance_id)
    result["post"] = post
    row_diff = {t: (pre["rows"].get(t), post["rows"].get(t))
                for t in pre["rows"]
                if pre["rows"].get(t) != post["rows"].get(t)}
    result["row_diff"] = row_diff
    result["ok"] = bool(ok and not row_diff)
    if not result["ok"]:
        result["error"] = "post_verify_failed"
    return (0 if result["ok"] else 1), result


def main(argv: list[str] | None = None) -> int:
    import argparse
    import json
    ap = argparse.ArgumentParser(description="archive.db v3（v1→v2→v3）只读演练/校验/离线迁移 CLI")
    ap.add_argument("--db", required=True, help="archive.db 路径")
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true", help="只读演练（绝不写盘/建快照）")
    mode.add_argument("--verify-only", action="store_true", help="只读校验 v3 迁移结果")
    mode.add_argument("--migrate", action="store_true", help="执行离线迁移")
    ap.add_argument("--instance-id", default=None, help="迁移目标 instance_id")
    ap.add_argument("--offline-confirmed", action="store_true",
                    help="确认目标库已离线/无进程占用（覆盖在线保护）")
    args = ap.parse_args(argv)
    db = Path(args.db)
    if not db.is_file():
        print(json.dumps({"ok": False, "error": "db_not_found", "db": str(db)},
                         ensure_ascii=False))
        return 2
    inst = args.instance_id
    if inst is not None:
        from v2_addressing import validate_instance_id
        try:
            inst = validate_instance_id(str(inst))
        except ValueError as exc:
            print(json.dumps({"ok": False, "error": f"invalid_instance_id:{exc}"},
                             ensure_ascii=False))
            return 2
    if args.dry_run:
        rc, out = _cli_dry_run(db, inst)
        out["mode"] = "dry-run"
    elif args.verify_only:
        ok, out = _verify_idle(db, inst)
        out.update({"mode": "verify-only", "ok": ok})
        rc = 0 if ok else 1
    else:
        if not inst:
            print(json.dumps({"ok": False, "error": "instance_id_required"},
                             ensure_ascii=False))
            return 2
        rc, out = _cli_migrate(db, inst, bool(args.offline_confirmed))
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
