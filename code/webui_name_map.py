"""批68 T1：Space / Agent `name ↔ id` 单真源映射模块（archive.db schema v3）。

契约（spec v1 §三 T1 / P-3 / D-1..D-8=A）：
  · `spaces`/`agents` 表 `name` 为唯一展示与 MCP 寻址真源；底层业务表继续以不可变 ID 为键。
  · `NAME_RE` 允许中文（`\u3400-\u9fff`）、ASCII 字母数字与安全连接符 `-`/`_`（首字符须中/英/数，1..64）。
  · `normalize_name_ci` 走 NFC + `casefold()`，判重完全不依赖 SQLite ASCII `lower()`。
  · `spaces` 同实例 `name_ci` 唯一；`agents` 同 `(instance_id, space_id)` 内 `name_ci` 唯一（`D-8=A`）。
  · 新建对象分配短 UID `sp_<8hex>` / `ag_<8hex>`（PK 撞码捕获 `IntegrityError` 重试 ≤5 次，严禁 `INSERT OR IGNORE` 吞撞码）。
  · 改名在单一事务内完成校验、`UPDATE` 与 `INSERT INTO events` 审计，无别名表/重定向历史。
  · 跨实例（`instance_id` 非本机）严禁拿本地映射表翻译。
"""
from __future__ import annotations

import json
import re
import secrets
import sqlite3
import unicodedata
from typing import Any

from common_config import now_iso

NAME_RE = re.compile(r"^[\u3400-\u9fffA-Za-z0-9][\u3400-\u9fffA-Za-z0-9_-]{0,63}$")
SHORT_SPACE_ID_RE = re.compile(r"^sp_[0-9a-f]{8}$")
SHORT_SEAT_ID_RE = re.compile(r"^ag_[0-9a-f]{8}$")

RESERVED_SPACE_NAMES = frozenset({"public"})
RESERVED_SEAT_NAMES = frozenset({"webui-gateway", "human-user", "humanuser", "all", "self"})
NOT_FOUND_HINT = '请调用 bus_brief 或 bus_query(scope="seats") 获取当前名称'

SPACES_TABLE_DDL = (
    "CREATE TABLE IF NOT EXISTS spaces ("
    "instance_id TEXT NOT NULL, space_id TEXT NOT NULL,"
    " name TEXT NOT NULL, name_ci TEXT NOT NULL,"
    " created_at TEXT NOT NULL, updated_at TEXT NOT NULL,"
    " PRIMARY KEY (instance_id, space_id),"
    " UNIQUE (instance_id, name_ci))"
)

AGENTS_TABLE_DDL = (
    "CREATE TABLE IF NOT EXISTS agents ("
    "instance_id TEXT NOT NULL, space_id TEXT NOT NULL, seat_id TEXT NOT NULL,"
    " name TEXT NOT NULL, name_ci TEXT NOT NULL,"
    " created_at TEXT NOT NULL, updated_at TEXT NOT NULL,"
    " PRIMARY KEY (instance_id, space_id, seat_id),"
    " UNIQUE (instance_id, space_id, name_ci))"
)

NAME_MAP_INDEX_DDLS = (
    "CREATE INDEX IF NOT EXISTS idx_spaces_inst_name_ci ON spaces (instance_id, name_ci)",
    "CREATE INDEX IF NOT EXISTS idx_agents_inst_space_name_ci ON agents (instance_id, space_id, name_ci)",
)


class NameMapError(ValueError):
    """名称映射域结构化错误（携带 HTTP status 与业务 code/hint）。"""

    def __init__(self, code: str, message: str, *, status: int = 400, hint: str | None = None):
        super().__init__(message)
        self.code = str(code)
        self.message = str(message)
        self.status = int(status)
        self.hint = hint


def normalize_owner_instance(raw: Any, fallback: str = "local") -> str:
    """将空串 / `'local'` 归一为本机属主 `instance_id`。"""
    fb = str(fallback or "local").strip() or "local"
    val = str(raw or "").strip()
    if not val or val == "local":
        return fb
    return val


def is_local_owner(raw_instance: Any, local_instance: str) -> bool:
    """判断记录归属实例是否等价于本机实例（空/`'local'` 视作本机）。"""
    local_norm = normalize_owner_instance(local_instance, "local")
    val = str(raw_instance or "").strip()
    return (not val) or val == "local" or val == local_norm


def normalize_name_ci(s: str) -> str:
    """Unicode NFC + casefold 大小写无关归一化（绝不依赖 SQLite `lower()`）。"""
    return unicodedata.normalize("NFC", str(s or "")).casefold()


def validate_name(name: Any) -> str:
    """校验通用 Space/Agent 展示名，返回 NFC 规范化原大小写串；非法抛 NameMapError(400)。"""
    if not isinstance(name, str):
        raise NameMapError("invalid_name", "名称必须为字符串", status=400)
    if name != name.strip():
        raise NameMapError("invalid_name", "名称首尾不得含空白字符", status=400)
    val = unicodedata.normalize("NFC", name)
    if not val or len(val) > 64 or not NAME_RE.match(val):
        raise NameMapError(
            "invalid_name",
            "名称仅允许中文、英文字母、数字及连接符 - / _，首字符须为中/英/数，长度 1..64",
            status=400,
        )
    return val


def is_reserved_space_name(name: str) -> bool:
    return normalize_name_ci(name) in RESERVED_SPACE_NAMES


def is_reserved_seat_name(name: str) -> bool:
    return normalize_name_ci(name) in RESERVED_SEAT_NAMES


def validate_space_name(name: Any, *, allow_reserved: bool = False) -> str:
    val = validate_name(name)
    if not allow_reserved and is_reserved_space_name(val):
        raise NameMapError("reserved_name", f"保留 Space 名称不可占用或修改：{val}", status=409)
    return val


def validate_seat_name(name: Any, *, allow_reserved: bool = False) -> str:
    val = validate_name(name)
    if not allow_reserved and is_reserved_seat_name(val):
        raise NameMapError("reserved_name", f"保留席位名称不可占用或修改：{val}", status=409)
    return val


def generate_space_id() -> str:
    return f"sp_{secrets.token_hex(4)}"


def generate_seat_id() -> str:
    return f"ag_{secrets.token_hex(4)}"


def has_name_map_tables(conn: sqlite3.Connection) -> bool:
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('spaces', 'agents')"
    ).fetchall()
    return {str(r[0]) for r in rows} == {"spaces", "agents"}


def _space_row_dict(row) -> dict[str, str]:
    return {
        "instance_id": str(row[0]),
        "space_id": str(row[1]),
        "name": str(row[2]),
        "name_ci": str(row[3]),
        "created_at": str(row[4]),
        "updated_at": str(row[5]),
    }


def _agent_row_dict(row) -> dict[str, str]:
    return {
        "instance_id": str(row[0]),
        "space_id": str(row[1]),
        "seat_id": str(row[2]),
        "name": str(row[3]),
        "name_ci": str(row[4]),
        "created_at": str(row[5]),
        "updated_at": str(row[6]),
    }


def _check_space_collision(
    conn: sqlite3.Connection,
    inst: str,
    name_ci: str,
    *,
    exclude_space_id: str | None = None,
) -> None:
    rows = conn.execute(
        "SELECT space_id, name, name_ci FROM spaces WHERE instance_id = ?", (inst,)
    ).fetchall()
    for sid, _nm, nci in rows:
        sid_s = str(sid)
        if exclude_space_id is not None and sid_s == exclude_space_id:
            continue
        if str(nci) == name_ci:
            raise NameMapError("conflict", f"Space 名称已存在：{name_ci}", status=409)
        if normalize_name_ci(sid_s) == name_ci:
            raise NameMapError("conflict", f"Space 名称与既有内部 ID 冲突：{sid_s}", status=409)


def _check_seat_collision(
    conn: sqlite3.Connection,
    inst: str,
    space_id: str,
    name_ci: str,
    *,
    exclude_seat_id: str | None = None,
) -> None:
    rows = conn.execute(
        "SELECT seat_id, name, name_ci FROM agents WHERE instance_id = ? AND space_id = ?",
        (inst, space_id),
    ).fetchall()
    for aid, _nm, nci in rows:
        aid_s = str(aid)
        if exclude_seat_id is not None and aid_s == exclude_seat_id:
            continue
        if str(nci) == name_ci:
            raise NameMapError("conflict", f"同 Space 下席位名称已存在：{name_ci}", status=409)
        if normalize_name_ci(aid_s) == name_ci:
            raise NameMapError("conflict", f"席位名称与同 Space 下既有内部 ID 冲突：{aid_s}", status=409)


def create_space(
    conn: sqlite3.Connection,
    instance_id: str,
    name: str,
    *,
    now: str | None = None,
    space_id: str | None = None,
    max_retries: int = 5,
    allow_reserved: bool = False,
) -> dict[str, str]:
    """新建 Space 映射记录；默认生成 `sp_<8hex>` 短 UID（PK 撞码重试 ≤5 次）。"""
    inst = normalize_owner_instance(instance_id)
    val = validate_space_name(name, allow_reserved=allow_reserved)
    nci = normalize_name_ci(val)
    ts = str(now or now_iso())
    own_tx = not conn.in_transaction
    if own_tx:
        conn.execute("BEGIN IMMEDIATE")
    try:
        _check_space_collision(conn, inst, nci)
        explicit = space_id is not None
        attempts = 1 if explicit else max(1, int(max_retries))
        last_exc: sqlite3.IntegrityError | None = None
        for _ in range(attempts):
            sid = str(space_id) if explicit else generate_space_id()
            if not explicit and normalize_name_ci(sid) == nci:
                continue
            try:
                conn.execute(
                    "INSERT INTO spaces(instance_id, space_id, name, name_ci, created_at, updated_at)"
                    " VALUES(?, ?, ?, ?, ?, ?)",
                    (inst, sid, val, nci, ts, ts),
                )
                row = {
                    "instance_id": inst,
                    "space_id": sid,
                    "name": val,
                    "name_ci": nci,
                    "created_at": ts,
                    "updated_at": ts,
                }
                if own_tx:
                    conn.commit()
                return row
            except sqlite3.IntegrityError as exc:
                last_exc = exc
                msg = str(exc).lower()
                if "name_ci" in msg:
                    raise NameMapError("conflict", f"Space 名称已存在：{val}", status=409) from exc
                if explicit:
                    raise NameMapError("conflict", f"Space ID 已存在：{sid}", status=409) from exc
        raise NameMapError("conflict", "生成唯一 Space ID 重试耗尽", status=409) from last_exc
    except Exception:
        if own_tx and conn.in_transaction:
            conn.rollback()
        raise


def create_seat(
    conn: sqlite3.Connection,
    instance_id: str,
    space_id: str,
    name: str,
    *,
    now: str | None = None,
    seat_id: str | None = None,
    max_retries: int = 5,
    allow_reserved: bool = False,
) -> dict[str, str]:
    """新建 Agent 映射记录（同 Space 内 `name_ci` 唯一）；默认生成 `ag_<8hex>` 短 UID。"""
    inst = normalize_owner_instance(instance_id)
    sid = str(space_id or "").strip()
    if not sid:
        raise NameMapError("not_found", "缺少所属 Space ID", status=404, hint=NOT_FOUND_HINT)
    if seat_id is not None and not allow_reserved and is_reserved_seat_name(str(seat_id)):
        raise NameMapError("reserved_name", f"保留席位 ID 不可占用：{seat_id}", status=409)
    val = validate_seat_name(name, allow_reserved=allow_reserved)
    nci = normalize_name_ci(val)
    ts = str(now or now_iso())
    own_tx = not conn.in_transaction
    if own_tx:
        conn.execute("BEGIN IMMEDIATE")
    try:
        sp = get_space_by_id(conn, inst, sid)
        if sp is None:
            raise NameMapError("not_found", f"Space 不存在：{sid}", status=404, hint=NOT_FOUND_HINT)
        _check_seat_collision(conn, inst, sid, nci)
        explicit = seat_id is not None
        attempts = 1 if explicit else max(1, int(max_retries))
        last_exc: sqlite3.IntegrityError | None = None
        for _ in range(attempts):
            aid = str(seat_id) if explicit else generate_seat_id()
            if not explicit and normalize_name_ci(aid) == nci:
                continue
            try:
                conn.execute(
                    "INSERT INTO agents(instance_id, space_id, seat_id, name, name_ci, created_at, updated_at)"
                    " VALUES(?, ?, ?, ?, ?, ?, ?)",
                    (inst, sid, aid, val, nci, ts, ts),
                )
                row = {
                    "instance_id": inst,
                    "space_id": sid,
                    "seat_id": aid,
                    "name": val,
                    "name_ci": nci,
                    "created_at": ts,
                    "updated_at": ts,
                }
                if own_tx:
                    conn.commit()
                return row
            except sqlite3.IntegrityError as exc:
                last_exc = exc
                msg = str(exc).lower()
                if "name_ci" in msg:
                    raise NameMapError("conflict", f"同 Space 下席位名称已存在：{val}", status=409) from exc
                if explicit:
                    raise NameMapError("conflict", f"席位 ID 已存在：{aid}", status=409) from exc
        raise NameMapError("conflict", "生成唯一席位 ID 重试耗尽", status=409) from last_exc
    except Exception:
        if own_tx and conn.in_transaction:
            conn.rollback()
        raise


def ensure_space_if_absent(
    conn: sqlite3.Connection,
    instance_id: str,
    space_id: str,
    *,
    name: str | None = None,
    now: str | None = None,
) -> bool:
    """幂等补登未知 Space（`INSERT OR IGNORE`，绝不覆盖既有映射表 `name`）。"""
    inst = normalize_owner_instance(instance_id)
    sid = str(space_id or "").strip()
    if not sid:
        return False
    nm = str(name if name is not None else sid).strip() or sid
    nci = normalize_name_ci(nm)
    ts = str(now or now_iso())
    cur = conn.execute(
        "INSERT OR IGNORE INTO spaces(instance_id, space_id, name, name_ci, created_at, updated_at)"
        " VALUES(?, ?, ?, ?, ?, ?)",
        (inst, sid, nm, nci, ts, ts),
    )
    return cur.rowcount > 0


def ensure_seat_if_absent(
    conn: sqlite3.Connection,
    instance_id: str,
    space_id: str,
    seat_id: str,
    *,
    name: str | None = None,
    now: str | None = None,
) -> bool:
    """幂等补登未知 Seat（`INSERT OR IGNORE`，绝不覆盖既有映射表 `name`）。"""
    inst = normalize_owner_instance(instance_id)
    sid = str(space_id or "").strip()
    aid = str(seat_id or "").strip()
    if not sid or not aid:
        return False
    ensure_space_if_absent(conn, inst, sid, now=now)
    nm = str(name if name is not None else aid).strip() or aid
    nci = normalize_name_ci(nm)
    ts = str(now or now_iso())
    cur = conn.execute(
        "INSERT OR IGNORE INTO agents(instance_id, space_id, seat_id, name, name_ci, created_at, updated_at)"
        " VALUES(?, ?, ?, ?, ?, ?, ?)",
        (inst, sid, aid, nm, nci, ts, ts),
    )
    return cur.rowcount > 0


def _append_rename_event(
    conn: sqlite3.Connection,
    inst: str,
    kind: str,
    ns: str,
    detail: dict[str, Any],
    ts: str,
) -> None:
    conn.execute(
        "INSERT INTO events(at, kind, ns, detail, instance_id, origin_instance)"
        " VALUES(?, ?, ?, ?, ?, ?)",
        (ts, kind, ns, json.dumps(detail, ensure_ascii=False, separators=(",", ":")), inst, inst),
    )


def rename_space(
    conn: sqlite3.Connection,
    instance_id: str,
    space_id: str,
    new_name: str,
    actor: str = "admin",
    *,
    now: str | None = None,
) -> dict[str, str]:
    """原子改名 Space 并写 `space_rename` 审计事件（若调用方未开事务则自开 `BEGIN IMMEDIATE`）。"""
    inst = normalize_owner_instance(instance_id)
    sid = str(space_id or "").strip()
    val = validate_space_name(new_name, allow_reserved=False)
    nci = normalize_name_ci(val)
    ts = str(now or now_iso())
    own_tx = not conn.in_transaction
    if own_tx:
        conn.execute("BEGIN IMMEDIATE")
    try:
        cur_row = get_space_by_id(conn, inst, sid)
        if cur_row is None:
            raise NameMapError("not_found", f"Space 不存在：{sid}", status=404, hint=NOT_FOUND_HINT)
        if is_reserved_space_name(cur_row["space_id"]) or is_reserved_space_name(cur_row["name"]):
            raise NameMapError("reserved_name", f"保留 Space 不可改名：{cur_row['name']}", status=409)
        old_name = cur_row["name"]
        if val == old_name:
            if own_tx:
                conn.commit()
            return {
                "instance_id": inst,
                "space_id": sid,
                "old_name": old_name,
                "name": val,
                "name_ci": nci,
                "updated_at": cur_row["updated_at"],
                "unchanged": True,
            }
        _check_space_collision(conn, inst, nci, exclude_space_id=sid)
        try:
            conn.execute(
                "UPDATE spaces SET name = ?, name_ci = ?, updated_at = ?"
                " WHERE instance_id = ? AND space_id = ?",
                (val, nci, ts, inst, sid),
            )
        except sqlite3.IntegrityError as exc:
            raise NameMapError("conflict", f"Space 名称冲突：{val}", status=409) from exc
        _append_rename_event(
            conn,
            inst,
            "space_rename",
            sid,
            {"space_id": sid, "old_name": old_name, "new_name": val, "actor": str(actor or "admin")},
            ts,
        )
        if own_tx:
            conn.commit()
        return {
            "instance_id": inst,
            "space_id": sid,
            "old_name": old_name,
            "name": val,
            "name_ci": nci,
            "updated_at": ts,
        }
    except Exception:
        if own_tx and conn.in_transaction:
            conn.rollback()
        raise


def rename_seat(
    conn: sqlite3.Connection,
    instance_id: str,
    space_id: str,
    seat_id: str,
    new_name: str,
    actor: str = "admin",
    *,
    now: str | None = None,
) -> dict[str, str]:
    """原子改名 Seat 并写 `seat_rename` 审计事件（若调用方未开事务则自开 `BEGIN IMMEDIATE`）。"""
    inst = normalize_owner_instance(instance_id)
    sid = str(space_id or "").strip()
    aid = str(seat_id or "").strip()
    val = validate_seat_name(new_name, allow_reserved=False)
    nci = normalize_name_ci(val)
    ts = str(now or now_iso())
    own_tx = not conn.in_transaction
    if own_tx:
        conn.execute("BEGIN IMMEDIATE")
    try:
        cur_row = get_seat_by_id(conn, inst, sid, aid)
        if cur_row is None:
            raise NameMapError("not_found", f"席位不存在：{sid}/{aid}", status=404, hint=NOT_FOUND_HINT)
        if is_reserved_seat_name(cur_row["seat_id"]) or is_reserved_seat_name(cur_row["name"]):
            raise NameMapError("reserved_name", f"保留席位不可改名：{cur_row['name']}", status=409)
        old_name = cur_row["name"]
        if val == old_name:
            if own_tx:
                conn.commit()
            return {
                "instance_id": inst,
                "space_id": sid,
                "seat_id": aid,
                "old_name": old_name,
                "name": val,
                "name_ci": nci,
                "updated_at": cur_row["updated_at"],
                "unchanged": True,
            }
        _check_seat_collision(conn, inst, sid, nci, exclude_seat_id=aid)
        try:
            conn.execute(
                "UPDATE agents SET name = ?, name_ci = ?, updated_at = ?"
                " WHERE instance_id = ? AND space_id = ? AND seat_id = ?",
                (val, nci, ts, inst, sid, aid),
            )
        except sqlite3.IntegrityError as exc:
            raise NameMapError("conflict", f"同 Space 下席位名称冲突：{val}", status=409) from exc
        _append_rename_event(
            conn,
            inst,
            "seat_rename",
            sid,
            {
                "space_id": sid,
                "seat_id": aid,
                "old_name": old_name,
                "new_name": val,
                "actor": str(actor or "admin"),
            },
            ts,
        )
        if own_tx:
            conn.commit()
        return {
            "instance_id": inst,
            "space_id": sid,
            "seat_id": aid,
            "old_name": old_name,
            "name": val,
            "name_ci": nci,
            "updated_at": ts,
        }
    except Exception:
        if own_tx and conn.in_transaction:
            conn.rollback()
        raise


def get_space_by_id(conn: sqlite3.Connection, instance_id: str, space_id: str) -> dict[str, str] | None:
    inst = normalize_owner_instance(instance_id)
    sid = str(space_id or "").strip()
    if not sid:
        return None
    row = conn.execute(
        "SELECT instance_id, space_id, name, name_ci, created_at, updated_at"
        " FROM spaces WHERE instance_id = ? AND space_id = ?",
        (inst, sid),
    ).fetchone()
    return _space_row_dict(row) if row else None


def get_seat_by_id(
    conn: sqlite3.Connection, instance_id: str, space_id: str, seat_id: str
) -> dict[str, str] | None:
    inst = normalize_owner_instance(instance_id)
    sid = str(space_id or "").strip()
    aid = str(seat_id or "").strip()
    if not sid or not aid:
        return None
    row = conn.execute(
        "SELECT instance_id, space_id, seat_id, name, name_ci, created_at, updated_at"
        " FROM agents WHERE instance_id = ? AND space_id = ? AND seat_id = ?",
        (inst, sid, aid),
    ).fetchone()
    return _agent_row_dict(row) if row else None


def resolve_space(
    conn: sqlite3.Connection, instance_id: str, ref: str, *, prefer_id: bool = False
) -> dict[str, str] | None:
    """解析 Space：`prefer_id=False`（MCP）仅按 `name_ci`；`prefer_id=True`（WebUI/Wake）先精查 `space_id` 再 `name_ci`。"""
    inst = normalize_owner_instance(instance_id)
    raw = str(ref or "").strip()
    if not raw:
        return None
    if prefer_id:
        by_id = get_space_by_id(conn, inst, raw)
        if by_id is not None:
            return by_id
    nci = normalize_name_ci(raw)
    row = conn.execute(
        "SELECT instance_id, space_id, name, name_ci, created_at, updated_at"
        " FROM spaces WHERE instance_id = ? AND name_ci = ?",
        (inst, nci),
    ).fetchone()
    return _space_row_dict(row) if row else None


def resolve_seat_in_space(
    conn: sqlite3.Connection,
    instance_id: str,
    space_id: str,
    seat_ref: str,
    *,
    prefer_id: bool = False,
) -> dict[str, str] | None:
    """在已知不可变 `space_id` 内解析席位。"""
    inst = normalize_owner_instance(instance_id)
    sid = str(space_id or "").strip()
    raw = str(seat_ref or "").strip()
    if not sid or not raw:
        return None
    if prefer_id:
        by_id = get_seat_by_id(conn, inst, sid, raw)
        if by_id is not None:
            return by_id
    nci = normalize_name_ci(raw)
    row = conn.execute(
        "SELECT instance_id, space_id, seat_id, name, name_ci, created_at, updated_at"
        " FROM agents WHERE instance_id = ? AND space_id = ? AND name_ci = ?",
        (inst, sid, nci),
    ).fetchone()
    return _agent_row_dict(row) if row else None


def resolve_seat(
    conn: sqlite3.Connection,
    instance_id: str,
    space_ref: str,
    seat_ref: str,
    *,
    prefer_id: bool = False,
) -> dict[str, str] | None:
    """同时解析 Space 与 Seat（MCP `prefer_id=False`，WebUI/Wake `prefer_id=True`）。"""
    sp = resolve_space(conn, instance_id, space_ref, prefer_id=prefer_id)
    if sp is None:
        return None
    return resolve_seat_in_space(conn, instance_id, sp["space_id"], seat_ref, prefer_id=prefer_id)


def display_space(conn: sqlite3.Connection, instance_id: str, space_id: str) -> str:
    row = get_space_by_id(conn, instance_id, space_id)
    return row["name"] if row is not None else str(space_id or "")


def display_seat(conn: sqlite3.Connection, instance_id: str, space_id: str, seat_id: str) -> str:
    row = get_seat_by_id(conn, instance_id, space_id, seat_id)
    return row["name"] if row is not None else str(seat_id or "")


def list_spaces(conn: sqlite3.Connection, instance_id: str) -> list[dict[str, str]]:
    inst = normalize_owner_instance(instance_id)
    rows = conn.execute(
        "SELECT instance_id, space_id, name, name_ci, created_at, updated_at"
        " FROM spaces WHERE instance_id = ? ORDER BY name_ci ASC, space_id ASC",
        (inst,),
    ).fetchall()
    return [_space_row_dict(r) for r in rows]


def list_agents(
    conn: sqlite3.Connection, instance_id: str, space_id: str | None = None
) -> list[dict[str, str]]:
    inst = normalize_owner_instance(instance_id)
    if space_id is not None:
        rows = conn.execute(
            "SELECT instance_id, space_id, seat_id, name, name_ci, created_at, updated_at"
            " FROM agents WHERE instance_id = ? AND space_id = ?"
            " ORDER BY name_ci ASC, seat_id ASC",
            (inst, str(space_id)),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT instance_id, space_id, seat_id, name, name_ci, created_at, updated_at"
            " FROM agents WHERE instance_id = ?"
            " ORDER BY space_id ASC, name_ci ASC, seat_id ASC",
            (inst,),
        ).fetchall()
    return [_agent_row_dict(r) for r in rows]


__all__ = [
    "AGENTS_TABLE_DDL",
    "NAME_MAP_INDEX_DDLS",
    "NAME_RE",
    "NOT_FOUND_HINT",
    "NameMapError",
    "RESERVED_SEAT_NAMES",
    "RESERVED_SPACE_NAMES",
    "SHORT_SEAT_ID_RE",
    "SHORT_SPACE_ID_RE",
    "SPACES_TABLE_DDL",
    "create_seat",
    "create_space",
    "display_seat",
    "display_space",
    "ensure_seat_if_absent",
    "ensure_space_if_absent",
    "generate_seat_id",
    "generate_space_id",
    "get_seat_by_id",
    "get_space_by_id",
    "has_name_map_tables",
    "is_local_owner",
    "is_reserved_seat_name",
    "is_reserved_space_name",
    "list_agents",
    "list_spaces",
    "normalize_name_ci",
    "normalize_owner_instance",
    "rename_seat",
    "rename_space",
    "resolve_seat",
    "resolve_seat_in_space",
    "resolve_space",
    "validate_name",
    "validate_seat_name",
    "validate_space_name",
]
