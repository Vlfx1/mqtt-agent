"""批68 T1：`archive.db` v2→v3 快照与迁移（spaces/agents name↔id 映射表）。

零反向 import `webui_archive`（防循环依赖）；快照仅接受源库 `user_version == 2`，
用 SQLite `.backup` API 落同目录 0600 独立快照（`.pre-v3.bak`），绝不做清理重建、
绝不覆盖 `.pre-v2.bak`；迁移在单一事务内完成建表/回填/碰撞校验/删 `mcp_ack_tokens`/
写 `user_version=3`，失败整体回滚。
"""
from __future__ import annotations

import json
import logging
import os
import secrets
import sqlite3
from pathlib import Path

from common_config import now_iso
from webui_name_map import (
    AGENTS_TABLE_DDL,
    NAME_MAP_INDEX_DDLS,
    SPACES_TABLE_DDL,
    normalize_name_ci,
    normalize_owner_instance,
)

SNAPSHOT_V3_SUFFIX = ".pre-v3.bak"

_LOG = logging.getLogger(__name__)

_NS_SCAN_TABLES = ("seats", "messages", "group_messages", "events", "mcp_agents")


def _clean_id(val) -> str | None:
    """清洗迁移用 id：拒绝 `None`/空串/`"None"`/含逗号/带首尾空白的脏值（不静默吞吐）。"""
    if val is None:
        return None
    s = str(val)
    if s != s.strip() or s in ("", "None") or "," in s:
        return None
    return s


def _table_names(conn: sqlite3.Connection) -> set[str]:
    return {str(r[0]) for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}


def _table_cols(conn: sqlite3.Connection, table: str) -> set[str]:
    return {str(r[1]) for r in conn.execute(f'PRAGMA table_info("{table}")').fetchall()}


def _snapshot_v2_ok(path: Path) -> bool:
    """已存在快照须可读一致且 `user_version == 2`，才允许复用不覆盖。"""
    if not path.is_file():
        return False
    con = None
    try:
        con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0)
        ic = con.execute("PRAGMA integrity_check").fetchall()
        uv = int(con.execute("PRAGMA user_version").fetchone()[0])
        return ic == [("ok",)] and uv == 2
    except sqlite3.Error:
        return False
    finally:
        if con is not None:
            con.close()


def create_pre_v3_snapshot(db_path: Path, *, snapshot_path: Path | None = None,
                           overwrite: bool = False) -> Path:
    """仅对 `user_version == 2` 源库用 `.backup` API 落 0600 一致性 `.pre-v3.bak` 快照。"""
    src_path = Path(db_path)
    snap_path = (Path(snapshot_path) if snapshot_path is not None
                 else src_path.with_name(src_path.name + SNAPSHOT_V3_SUFFIX))
    if not src_path.is_file():
        raise RuntimeError(f"源库不存在：{src_path}")
    probe = None
    try:
        probe = sqlite3.connect(src_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10.0)
        src_uv = int(probe.execute("PRAGMA user_version").fetchone()[0])
    except sqlite3.Error as exc:
        raise RuntimeError(f"无法读取源库 user_version：{src_path}: {exc}") from exc
    finally:
        if probe is not None:
            probe.close()
    if src_uv != 2:
        raise RuntimeError(f"create_pre_v3_snapshot 仅接受 user_version==2 源库：{src_path} uv={src_uv}")
    if snap_path.name.endswith(".pre-v2.bak"):
        raise RuntimeError(f"拒绝覆盖 v2 迁移快照：{snap_path}")
    if not overwrite and _snapshot_v2_ok(snap_path):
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
        if ic != [("ok",)] or uv_new != 2:
            raise RuntimeError(f"v3 迁移前快照 integrity 非 ok 或 uv!=2：{snap_path} uv={uv_new} {ic[:2]}")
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


def _load_json_names(data_dir: Path, filename: str, key: str) -> list[str]:
    """安全读取 `spaces-created.json` / `hidden-ns.json`（兼容 list 或 dict）。"""
    path = Path(data_dir) / filename
    if not path.is_file():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        _LOG.warning("读取 %s 失败，按空集继续：%s", path, exc)
        return []
    items = raw
    if isinstance(raw, dict):
        items = raw.get(key)
        if not isinstance(items, list):
            items = next((v for v in raw.values() if isinstance(v, list)), None)
    if not isinstance(items, list):
        _LOG.warning("%s 形状非法（期望 list 或含 %r 的 dict），按空集继续", path, key)
        return []
    out: list[str] = []
    for x in items:
        if not isinstance(x, str):
            continue
        c = _clean_id(x)
        if c is not None:
            out.append(c)
    return out


def migrate_archive_v3(conn: sqlite3.Connection, *, instance_id: str,
                       data_dir: Path | None = None,
                       now: str | None = None) -> dict:
    """v2→v3 幂等迁移：建 spaces/agents、清洗回填、撞 name_ci 回滚、删 ack 表、写 uv=3。"""
    cur_uv = int(conn.execute("PRAGMA user_version").fetchone()[0])
    if cur_uv >= 3:
        return {"skipped": True, "user_version": cur_uv, "spaces": 0,
                "agents": 0, "dropped_ack_tokens": False}
    default_inst = normalize_owner_instance(instance_id)
    ts = str(now or now_iso())
    own_tx = not conn.in_transaction
    if own_tx:
        conn.execute("PRAGMA busy_timeout = 5000")
        conn.execute("BEGIN IMMEDIATE")
    try:
        tables = _table_names(conn)
        agents: dict[tuple[str, str, str], str] = {}

        def _add_agent(raw_inst, ns_raw, seat_raw) -> None:
            ns = _clean_id(ns_raw)
            seat = _clean_id(seat_raw)
            if ns is None or seat is None:
                return
            inst = normalize_owner_instance(raw_inst, default_inst)
            agents.setdefault((inst, ns, seat), seat)

        if "seats" in tables:
            cols = _table_cols(conn, "seats")
            if {"ns", "seat_id"} <= cols:
                inst_sel = "instance_id" if "instance_id" in cols else "NULL"
                for row in conn.execute(f"SELECT ns, seat_id, {inst_sel} FROM seats").fetchall():
                    _add_agent(row[2], row[0], row[1])
        if "mcp_agents" in tables:
            cols = _table_cols(conn, "mcp_agents")
            if {"ns", "seat_id"} <= cols:
                for row in conn.execute("SELECT ns, seat_id FROM mcp_agents").fetchall():
                    _add_agent(None, row[0], row[1])

        real_biz_ns: set[str] = {ns for _inst, ns, _s in agents}
        space_pairs: set[tuple[str, str]] = {(inst, ns) for inst, ns, _s in agents}
        for t in _NS_SCAN_TABLES:
            if t not in tables:
                continue
            cols = _table_cols(conn, t)
            if "ns" not in cols:
                continue
            if t == "events" and "kind" in cols:
                q = ("SELECT DISTINCT ns FROM \"events\""
                     " WHERE COALESCE(kind, '') NOT IN ('sample', 'space_purge')")
            else:
                q = f'SELECT DISTINCT ns FROM "{t}"'
            for (ns_raw,) in conn.execute(q).fetchall():
                ns = _clean_id(ns_raw)
                if ns is not None:
                    space_pairs.add((default_inst, ns))
                    real_biz_ns.add(ns)
        if data_dir is not None:
            dd = Path(data_dir)
            purged_ci = {normalize_name_ci(ns) for ns in _load_json_names(dd, "purged-ns.json", "purged")}
            real_biz_ci = {normalize_name_ci(ns) for ns in real_biz_ns}
            blocked_ci = purged_ci - real_biz_ci
            json_ns: set[str] = set()
            for fn, key in (("spaces-created.json", "created"), ("hidden-ns.json", "hidden")):
                json_ns.update(_load_json_names(dd, fn, key))
            for ns in json_ns:
                if normalize_name_ci(ns) not in blocked_ci:
                    space_pairs.add((default_inst, ns))

        conn.execute(SPACES_TABLE_DDL)
        conn.execute(AGENTS_TABLE_DDL)
        for ddl in NAME_MAP_INDEX_DDLS:
            conn.execute(ddl)

        space_by_ci: dict[tuple[str, str], str] = {}
        for inst, sid, nci in conn.execute(
                "SELECT instance_id, space_id, name_ci FROM spaces").fetchall():
            space_by_ci[(str(inst), str(nci))] = str(sid)
        agent_by_ci: dict[tuple[str, str, str], str] = {}
        for inst, sid, aid, nci in conn.execute(
                "SELECT instance_id, space_id, seat_id, name_ci FROM agents").fetchall():
            agent_by_ci[(str(inst), str(sid), str(nci))] = str(aid)

        n_sp = 0
        for inst, space_id in sorted(space_pairs):
            nci = normalize_name_ci(space_id)
            ck = (inst, nci)
            prev = space_by_ci.get(ck)
            if prev is not None:
                if prev == space_id:
                    continue
                raise RuntimeError(
                    f"spaces name_ci 碰撞：instance={inst} name_ci={nci!r} ids={prev!r}/{space_id!r}")
            space_by_ci[ck] = space_id
            conn.execute(
                "INSERT INTO spaces(instance_id, space_id, name, name_ci, created_at, updated_at)"
                " VALUES(?, ?, ?, ?, ?, ?)", (inst, space_id, space_id, nci, ts, ts))
            n_sp += 1

        n_ag = 0
        for (inst, space_id, seat_id), name in sorted(agents.items()):
            nci = normalize_name_ci(name)
            ck = (inst, space_id, nci)
            prev = agent_by_ci.get(ck)
            if prev is not None:
                if prev == seat_id:
                    continue
                raise RuntimeError(
                    f"agents name_ci 碰撞：instance={inst} space={space_id}"
                    f" name_ci={nci!r} ids={prev!r}/{seat_id!r}")
            agent_by_ci[ck] = seat_id
            conn.execute(
                "INSERT INTO agents(instance_id, space_id, seat_id, name, name_ci, created_at, updated_at)"
                " VALUES(?, ?, ?, ?, ?, ?, ?)",
                (inst, space_id, seat_id, name, nci, ts, ts))
            n_ag += 1

        had_ack_tbl = "mcp_ack_tokens" in _table_names(conn)
        conn.execute("DROP TABLE IF EXISTS mcp_ack_tokens")
        conn.execute("PRAGMA user_version = 3")
        if own_tx:
            conn.commit()
        return {"skipped": False, "user_version": 3, "spaces": n_sp,
                "agents": n_ag, "dropped_ack_tokens": had_ack_tbl}
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise


__all__ = [
    "SNAPSHOT_V3_SUFFIX",
    "create_pre_v3_snapshot",
    "migrate_archive_v3",
]
