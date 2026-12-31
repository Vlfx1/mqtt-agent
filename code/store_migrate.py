"""存储迁移面：惰性列迁移/竞态吸收/WAL（Store(migrate=True) 专用）。

批60 R-1：7 份重复列迁移收敛为 `_apply_column_spec` 表驱动执行器，原 7 个
`_ensure_*` 函数名与 `(con, *, sleep, attempts)` 签名作薄兼容入口保留（至 v2.0.0）。
"""
from __future__ import annotations

import sqlite3
import time


def _ensure_busy_timeout(con) -> None:
    """真实 sqlite3 连接设置 busy_timeout=5000（连接级零文件写；stub 连接不额外发 SQL）。"""
    if isinstance(con, sqlite3.Connection):
        try:
            con.execute("PRAGMA busy_timeout=5000")
        except sqlite3.OperationalError:
            pass


def _is_missing_table(exc: sqlite3.OperationalError) -> bool:
    """旧库缺表（批25 及之前 / migrate=False）识别：只降级这一种，其余照抛。"""
    return "no such table" in str(exc).lower()


# 表驱动规格：(table, columns, col_type, error_fmt, post_sql, commit_after)
# post_sql 只在「本进程首次 ALTER 成功」后执行；duplicate 吸收分支绝不补跑（批16 D-4）。
_COL_SPECS = {
    "kind": (
        "messages", ("kind",), "TEXT",
        "kind 迁移在 {attempts} 次重试内未完成（并发对端异常）",
        (), False,
    ),
    "full_body": (
        "pending_outbox", ("full_body",), "TEXT",
        "full_body 迁移在 {attempts} 次重试内未完成（并发对端异常）",
        (), False,
    ),
    "from_ns": (
        "messages", ("from_ns",), "TEXT",
        "from_ns 迁移在 {attempts} 次重试内未完成（并发对端异常）",
        (), False,
    ),
    "delivered_at": (
        "messages", ("delivered_at",), "TEXT",
        "delivered_at 迁移在 {attempts} 次重试内未完成（并发对端异常）",
        ("UPDATE messages SET delivered_at = received_at"
         " WHERE read = 1 AND delivered_at IS NULL",), True,
    ),
    "explicit": (
        "pending_outbox", ("explicit",), "INTEGER",
        "explicit 迁移在 {attempts} 次重试内未完成（并发对端异常）",
        (), False,
    ),
    "settle_columns": (
        "pending_outbox", ("settle_at", "settle_evidence", "settle_source"), "TEXT",
        "settle 列迁移在 {attempts} 次重试内未完成（并发对端异常）",
        (), False,
    ),
    "pending_phase_columns": (
        "pending_outbox", ("replied_at", "reply_msg_id", "kind"), "TEXT",
        "两阶段列迁移（{col}）在 {attempts} 次重试内未完成（并发对端异常）",
        (), False,
    ),
}


def _apply_column_spec(con, *, table: str, columns: tuple[str, ...],
                       col_type: str = "TEXT", error_fmt: str = "",
                       post_sql: tuple[str, ...] = (), commit_after: bool = False,
                       sleep=time.sleep, attempts: int = 50) -> None:
    """表驱动列迁移执行器（幂等直返 / duplicate 吸收 / locked·busy 短等重试 / 其余原样抛）。

    注意：本函数名刻意不以 `_ensure_` 开头，避免 `b59` 对 `_ensure_*` 签名的扫描误计。
    """
    for col in columns:
        if col in {r[1] for r in con.execute(f"PRAGMA table_info({table})")}:
            continue
        last: Exception | None = None
        altered_first = False
        for _ in range(attempts):
            try:
                con.execute(f"ALTER TABLE {table} ADD COLUMN {col} {col_type}")
                altered_first = True
                break
            except sqlite3.OperationalError as exc:
                msg = str(exc).lower()
                if "duplicate column" in msg:
                    break
                if "locked" in msg or "busy" in msg:
                    last = exc
                    sleep(0.05)
                    continue
                raise
        else:
            raise sqlite3.OperationalError(
                error_fmt.format(col=col, attempts=attempts)) from last
        if altered_first and post_sql:
            for sql in post_sql:
                con.execute(sql)
            if commit_after:
                con.commit()


def _ensure_kind_column(con: sqlite3.Connection, *,
                        sleep=time.sleep, attempts: int = 50) -> None:
    """v0.3.6 T1：messages 补 kind 列（旧行保持 NULL 不回写）。"""
    t, cols, ct, fmt, ps, ca = _COL_SPECS["kind"]
    _apply_column_spec(con, table=t, columns=cols, col_type=ct, error_fmt=fmt,
                       post_sql=ps, commit_after=ca, sleep=sleep, attempts=attempts)


def _ensure_full_body_column(con: sqlite3.Connection, *,
                             sleep=time.sleep, attempts: int = 50) -> None:
    """F1 迁移：pending_outbox 补 full_body 列。"""
    t, cols, ct, fmt, ps, ca = _COL_SPECS["full_body"]
    _apply_column_spec(con, table=t, columns=cols, col_type=ct, error_fmt=fmt,
                       post_sql=ps, commit_after=ca, sleep=sleep, attempts=attempts)


def _ensure_from_ns_column(con: sqlite3.Connection, *,
                           sleep=time.sleep, attempts: int = 50) -> None:
    """批9 R-1：messages 补 from_ns 列（旧行 NULL 向后兼容）。"""
    t, cols, ct, fmt, ps, ca = _COL_SPECS["from_ns"]
    _apply_column_spec(con, table=t, columns=cols, col_type=ct, error_fmt=fmt,
                       post_sql=ps, commit_after=ca, sleep=sleep, attempts=attempts)


def _ensure_delivered_column(con: sqlite3.Connection, *,
                             sleep=time.sleep, attempts: int = 50) -> None:
    """批15 R-1：messages 补 delivered_at 列 + 仅首次迁移存量 backfill（duplicate 不补跑）。"""
    t, cols, ct, fmt, ps, ca = _COL_SPECS["delivered_at"]
    _apply_column_spec(con, table=t, columns=cols, col_type=ct, error_fmt=fmt,
                       post_sql=ps, commit_after=ca, sleep=sleep, attempts=attempts)


def _ensure_explicit_column(con: sqlite3.Connection, *,
                            sleep=time.sleep, attempts: int = 50) -> None:
    """批9 修复令③：pending_outbox 补 explicit 列（0/1，NULL 视作 0）。"""
    t, cols, ct, fmt, ps, ca = _COL_SPECS["explicit"]
    _apply_column_spec(con, table=t, columns=cols, col_type=ct, error_fmt=fmt,
                       post_sql=ps, commit_after=ca, sleep=sleep, attempts=attempts)


def _ensure_settle_columns(con: sqlite3.Connection, *,
                           sleep=time.sleep, attempts: int = 50) -> None:
    """凭证式核销：pending_outbox 补 settle_* 三列。"""
    t, cols, ct, fmt, ps, ca = _COL_SPECS["settle_columns"]
    _apply_column_spec(con, table=t, columns=cols, col_type=ct, error_fmt=fmt,
                       post_sql=ps, commit_after=ca, sleep=sleep, attempts=attempts)


def _ensure_pending_phase_columns(con: sqlite3.Connection, *,
                                  sleep=time.sleep, attempts: int = 50) -> None:
    """批24 R-1：pending_outbox 补两阶段三列（replied_at/reply_msg_id/kind）。"""
    t, cols, ct, fmt, ps, ca = _COL_SPECS["pending_phase_columns"]
    _apply_column_spec(con, table=t, columns=cols, col_type=ct, error_fmt=fmt,
                       post_sql=ps, commit_after=ca, sleep=sleep, attempts=attempts)


def _ensure_wal_journal_mode(con: sqlite3.Connection, *,
                             sleep=time.sleep, attempts: int = 50) -> None:
    """PRAGMA journal_mode=WAL 的并发锁护栏（幂等重设，locked/busy 短等重试）。"""
    _ensure_busy_timeout(con)
    last: Exception | None = None
    for _ in range(attempts):
        try:
            con.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError as exc:
            msg = str(exc).lower()
            if "locked" in msg or "busy" in msg:
                last = exc
                sleep(0.05)
                continue
            raise
    raise sqlite3.OperationalError(
        f"journal_mode=WAL 在 {attempts} 次重试内未完成（并发开库异常）") from last

# ── P2-3 复合键自动表重建迁移（仅 Store(migrate=True) 调用；migrate=False 零 DDL） ──

def _table_cols(con, table: str) -> list[str]:
    try:
        return [r[1] for r in con.execute(f"PRAGMA table_info({table})")]
    except Exception:
        return []


def _pk_cols(con, table: str) -> list[str]:
    try:
        rows = [r for r in con.execute(f"PRAGMA table_info({table})") if r[5]]
        return [r[1] for r in sorted(rows, key=lambda r: r[5])]
    except Exception:
        return []


def _has_unique_pair(con, table: str, pair: tuple[str, str]) -> bool:
    try:
        for idx in con.execute(f"PRAGMA index_list({table})").fetchall():
            if not idx[2]:
                continue
            cols = sorted(r[2] for r in con.execute(f"PRAGMA index_info({idx[1]})"))
            if cols == sorted(pair):
                return True
    except Exception:
        return False
    return False


def _rebuild_table(con, table: str, create_sql: str,
                   columns: list[tuple[str, str]]) -> None:
    new_name = f"{table}__v2_new"
    con.execute(f"DROP TABLE IF EXISTS {new_name}")
    con.execute(create_sql.format(new_name))
    old_cols = set(_table_cols(con, table))
    ins, sel = [], []
    for col, expr in columns:
        if col == "origin_instance":
            ins.append(col)
            sel.append(expr if "origin_instance" in old_cols else "'local'")
        elif col in old_cols:
            ins.append(col)
            sel.append(expr)
    con.execute(
        f"INSERT INTO {new_name} ({', '.join(ins)}) "
        f"SELECT {', '.join(sel)} FROM {table}"
    )
    con.execute(f"DROP TABLE {table}")
    con.execute(f"ALTER TABLE {new_name} RENAME TO {table}")


def _ensure_composite_keys(con) -> None:
    """旧单键 messages/pending_outbox/group_messages 自动重建为复合键表。

    幂等：已是 `(origin_instance, id/msg_id)` 表直接返回；旧行统一回填
    `origin_instance='local'`（原单键语义等价）。
    """
    msg_cols = _table_cols(con, "messages")
    pend_cols = _table_cols(con, "pending_outbox")
    grp_cols = _table_cols(con, "group_messages")
    need_msg = bool(msg_cols) and (
        "origin_instance" not in msg_cols
        or _pk_cols(con, "messages") != ["origin_instance", "id"])
    need_pend = bool(pend_cols) and (
        "origin_instance" not in pend_cols
        or _pk_cols(con, "pending_outbox") != ["origin_instance", "msg_id"])
    need_grp = bool(grp_cols) and (
        "origin_instance" not in grp_cols
        or not _has_unique_pair(con, "group_messages", ("origin_instance", "id")))
    if not (need_msg or need_pend or need_grp):
        return
    if getattr(con, "in_transaction", False):
        con.commit()
    con.execute("BEGIN IMMEDIATE")
    try:
        if need_msg:
            _rebuild_table(con, "messages", """CREATE TABLE {} (
                   origin_instance TEXT NOT NULL DEFAULT 'local',
                   id          TEXT NOT NULL,
                   ts          TEXT NOT NULL,
                   sender      TEXT NOT NULL,
                   recipient   TEXT,
                   body        TEXT NOT NULL,
                   reply_to    TEXT,
                   via         TEXT NOT NULL DEFAULT 'inbox',
                   received_at TEXT NOT NULL,
                   read        INTEGER NOT NULL DEFAULT 0,
                   kind        TEXT,
                   delivered_at TEXT,
                   from_ns     TEXT,
                   PRIMARY KEY (origin_instance, id)
               )""", [
                ("origin_instance", "COALESCE(NULLIF(origin_instance, ''), 'local')"),
                ("id", "id"), ("ts", "ts"), ("sender", "sender"),
                ("recipient", "recipient"), ("body", "body"), ("reply_to", "reply_to"),
                ("via", "via"), ("received_at", "received_at"), ("read", "read"),
                ("kind", "kind"), ("delivered_at", "delivered_at"), ("from_ns", "from_ns"),
            ])
        if need_pend:
            _rebuild_table(con, "pending_outbox", """CREATE TABLE {} (
                   origin_instance TEXT NOT NULL DEFAULT 'local',
                   msg_id       TEXT NOT NULL,
                   recipient    TEXT NOT NULL,
                   body_snippet TEXT,
                   sent_at      TEXT NOT NULL,
                   confirmed_at TEXT,
                   warned_at    TEXT,
                   full_body    TEXT,
                   explicit     INTEGER,
                   settle_at    TEXT,
                   settle_evidence TEXT,
                   settle_source TEXT,
                   replied_at   TEXT,
                   reply_msg_id TEXT,
                   kind         TEXT,
                   PRIMARY KEY (origin_instance, msg_id)
               )""", [
                ("origin_instance", "COALESCE(NULLIF(origin_instance, ''), 'local')"),
                ("msg_id", "msg_id"), ("recipient", "recipient"),
                ("body_snippet", "body_snippet"), ("sent_at", "sent_at"),
                ("confirmed_at", "confirmed_at"), ("warned_at", "warned_at"),
                ("full_body", "full_body"), ("explicit", "explicit"),
                ("settle_at", "settle_at"), ("settle_evidence", "settle_evidence"),
                ("settle_source", "settle_source"), ("replied_at", "replied_at"),
                ("reply_msg_id", "reply_msg_id"), ("kind", "kind"),
            ])
        if need_grp:
            _rebuild_table(con, "group_messages", """CREATE TABLE {} (
                   seq         INTEGER PRIMARY KEY AUTOINCREMENT,
                   origin_instance TEXT NOT NULL DEFAULT 'local',
                   id          TEXT NOT NULL,
                   room        TEXT NOT NULL DEFAULT 'default',
                   ts          TEXT NOT NULL,
                   sender      TEXT NOT NULL,
                   from_ns     TEXT,
                   body        TEXT NOT NULL,
                   reply_to    TEXT,
                   mentions    TEXT NOT NULL DEFAULT '[]',
                   mention_all INTEGER NOT NULL DEFAULT 0,
                   received_at TEXT NOT NULL,
                   UNIQUE (origin_instance, id)
               )""", [
                ("seq", "seq"),
                ("origin_instance", "COALESCE(NULLIF(origin_instance, ''), 'local')"),
                ("id", "id"), ("room", "room"), ("ts", "ts"), ("sender", "sender"),
                ("from_ns", "from_ns"), ("body", "body"), ("reply_to", "reply_to"),
                ("mentions", "mentions"), ("mention_all", "mention_all"),
                ("received_at", "received_at"),
            ])
            try:
                con.execute("DELETE FROM sqlite_sequence WHERE name='group_messages'")
                con.execute(
                    "INSERT INTO sqlite_sequence(name, seq) "
                    "SELECT 'group_messages', COALESCE(MAX(seq), 0) FROM group_messages")
            except Exception:
                pass
        con.commit()
    except Exception:
        con.rollback()
        raise
