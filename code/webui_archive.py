"""webui 归档面：Archive（SQLite messages/events/seats/group_messages/mcp_*，v2 schema v2）。"""
from __future__ import annotations

import json
import logging
import shutil
import sqlite3
import tempfile
import threading
import time
from pathlib import Path

from common_config import now_iso
from common_proto import PersistError, dumps
from common_store import BUSY_TIMEOUT_MS, commit_retry, run_write_unit
from msg_semantics import ack_for_json, norm_group_ts_ms, parse_iso_ts_ms

CURRENT_SCHEMA_VERSION = 3  # 仅破坏性 schema 变更才递增（批68：v3 新增 spaces/agents 并 DROP mcp_ack_tokens）
from webui_mcp_archive import McpArchiveMixin, McpStoreError  # noqa: F401 re-export
from webui_archive_query import ArchiveQueryMixin, _GROUP_SELECT_SQL
from webui_archive_migrate import (
    CORE_V2_DDL, V2_INDEX_DDLS, WAKE_OFFLINE_TABLE_DDL,
    create_pre_v2_snapshot, migrate_archive_v2)
from webui_archive_migrate_v3 import create_pre_v3_snapshot, migrate_archive_v3
import webui_name_map as _name_map
from webui_pool import HUMAN_ID

_LOG = logging.getLogger(__name__)


def _probe_user_version(db_path: Path) -> int:
    """零副作用读 user_version（含未 checkpoint -wal）：非 WAL 走 mode=ro（无 immutable）；
    WAL 拷 `.db`+`-wal` 到临时副本读（mode=ro 开原件会新建 -shm / 改 -shm 读标记）。"""
    with open(db_path, "rb") as f:
        hdr = f.read(100)
    if len(hdr) >= 20 and hdr[18:20] == b"\x01\x01":
        con = None
        try:
            con = sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.3)
            return int(con.execute("PRAGMA user_version").fetchone()[0])
        finally:
            if con is not None:
                con.close()
    tmp_dir = Path(tempfile.mkdtemp(prefix="b59-uv-probe-"))
    con = None
    try:
        tdb = tmp_dir / "probe.db"
        shutil.copyfile(db_path, tdb)
        wal = Path(str(db_path) + "-wal")
        if wal.is_file():
            shutil.copyfile(wal, Path(str(tdb) + "-wal"))
        con = sqlite3.connect(str(tdb), timeout=0.3)
        return int(con.execute("PRAGMA user_version").fetchone()[0])
    finally:
        if con is not None:
            try:
                con.close()
            except sqlite3.Error:
                pass
        for _i in range(5):
            shutil.rmtree(tmp_dir, ignore_errors=True)
            if not tmp_dir.exists():
                break
            time.sleep(0.05)


def _uv_reject_msg(db_path: Path, uv: int) -> str:
    return (f"archive.db user_version={uv} 高于当前代码支持的 "
            f"CURRENT_SCHEMA_VERSION={CURRENT_SCHEMA_VERSION}（{db_path}）："
            "拒绝以低版本代码打开高版本库（零写入保护，未改表/未改 WAL）。"
            "请升级 mqtt-agent 至匹配版本，或从匹配版本的一致备份恢复后再启动。")


class Archive(ArchiveQueryMixin, McpArchiveMixin):
    """webui-data/archive.db：回调/HTTP/主循环多线程共用一把锁串行化；v2 安全迁移见 `webui_archive_migrate`。"""

    def __init__(self, path: Path, instance_id: str | None = None):
        db_path = Path(path)
        pre_existing = db_path.exists()
        if pre_existing:
            uv_pre = _probe_user_version(db_path)   # 零副作用探针（含 WAL 内 user_version）
            if uv_pre > CURRENT_SCHEMA_VERSION:
                raise RuntimeError(_uv_reject_msg(db_path, uv_pre))
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(db_path), timeout=0.3, check_same_thread=False)
        self._closed = False
        self._lock = threading.Lock()
        # 连接后第一条 SQL 读版本门（早于 busy_timeout / journal_mode=WAL / 任何 DDL）
        uv = int(self.db.execute("PRAGMA user_version").fetchone()[0])
        if uv > CURRENT_SCHEMA_VERSION:
            if hasattr(sqlite3, "SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE") and hasattr(self.db, "setconfig"):
                self.db.setconfig(sqlite3.SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, True)   # C API 禁关库 checkpoint
            self.db.close()
            self._closed = True
            raise RuntimeError(_uv_reject_msg(db_path, uv))
        self.db.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
        self.instance_id = str(instance_id or "local")
        self._backfill_instance_id = self.instance_id
        try:
            # 迁前快照必须先于任何 DDL/commit：v1 拍 .pre-v2.bak，v2 拍 .pre-v3.bak（互不覆盖）。
            if pre_existing and uv < 2:
                create_pre_v2_snapshot(db_path)
            elif pre_existing and uv == 2:
                create_pre_v3_snapshot(db_path)
            if uv < CURRENT_SCHEMA_VERSION:
                self.db.execute("PRAGMA busy_timeout=5000")
            # 单事务完成全部建表/换表/迁移/索引/写戳：失败整体回滚，旧库 schema/行/user_version 零变化。
            self.db.execute("BEGIN IMMEDIATE")
            for _ddl in CORE_V2_DDL.values():
                self.db.execute(_ddl)
            self.db.execute(WAKE_OFFLINE_TABLE_DDL)
            self._mcp_init_schema()
            if uv < 2:
                migrate_archive_v2(self.db, db_path, instance_id=self.instance_id,
                                   ensure_indexes=self._ensure_indexes,
                                   take_snapshot=False, in_transaction=True)
            else:
                self._ensure_indexes()
            if uv < CURRENT_SCHEMA_VERSION:
                migrate_archive_v3(self.db, instance_id=self.instance_id,
                                   data_dir=db_path.parent)
                self.db.execute(f"PRAGMA user_version = {int(CURRENT_SCHEMA_VERSION)}")
            self._commit()
            if uv < CURRENT_SCHEMA_VERSION:
                self.db.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
        except Exception:
            try:
                if not self._closed and self.db.in_transaction:
                    self.db.rollback()
            except Exception:  # noqa: BLE001
                pass
            self.close()
            raise

    def _ensure_indexes(self, conn=None) -> None:
        """统一重建全部既有索引 + 批 63 v2 新索引 + 离线补拉索引（纯幂等 DDL，不在内部 commit）。"""
        db = conn if conn is not None else self.db
        for sql in V2_INDEX_DDLS:
            db.execute(sql)

    def _commit(self) -> None:
        commit_retry(self.db)

    def _stamp_schema_version(self, db_path: Path) -> None:
        """存量迁移完成后在 BEGIN IMMEDIATE 显式事务内写字面量 user_version（原子提交）。"""
        self._commit()
        try:
            self.db.execute("BEGIN IMMEDIATE")
            cur_uv = int(self.db.execute("PRAGMA user_version").fetchone()[0])
            if cur_uv > CURRENT_SCHEMA_VERSION:
                self.db.rollback()
                self.db.close()
                self._closed = True
                raise RuntimeError(_uv_reject_msg(db_path, cur_uv))
            self.db.execute(f"PRAGMA user_version = {int(CURRENT_SCHEMA_VERSION)}")
            self._commit()
        except Exception:
            try:
                if not self._closed and self.db.in_transaction:
                    self.db.rollback()
            except Exception:  # noqa: BLE001  已关连接时不掩盖原异常
                pass
            raise

    # ───────────────────────── 批68：spaces/agents 名称映射薄接口
    def _nm_inst(self) -> str:
        return _name_map.normalize_owner_instance(getattr(self, "instance_id", None))

    def has_name_map_tables(self) -> bool:
        with self._lock:
            return _name_map.has_name_map_tables(self.db)

    def create_space(self, name: str, *, space_id: str | None = None,
                     allow_reserved: bool = False) -> dict[str, str]:
        with self._lock:
            return _name_map.create_space(self.db, self._nm_inst(), name,
                                          space_id=space_id, allow_reserved=allow_reserved)

    def create_seat(self, space_id: str, name: str, *, seat_id: str | None = None,
                    allow_reserved: bool = False) -> dict[str, str]:
        with self._lock:
            return _name_map.create_seat(self.db, self._nm_inst(), space_id, name,
                                         seat_id=seat_id, allow_reserved=allow_reserved)

    def ensure_space_if_absent(self, space_id: str, *, name: str | None = None) -> bool:
        with self._lock:
            ok = _name_map.ensure_space_if_absent(self.db, self._nm_inst(), space_id, name=name)
            if ok:
                self._commit()
            return ok

    def ensure_seat_if_absent(self, space_id: str, seat_id: str, *, name: str | None = None) -> bool:
        with self._lock:
            ok = _name_map.ensure_seat_if_absent(
                self.db, self._nm_inst(), space_id, seat_id, name=name)
            # space 插入成功但 seat 撞名被 OR IGNORE 时 ok=False，仍须提交滞留的 space 写入
            if ok or self.db.in_transaction:
                self._commit()
            return ok

    def rename_space(self, space_id: str, new_name: str, actor: str = "admin") -> dict[str, str]:
        with self._lock:
            return _name_map.rename_space(self.db, self._nm_inst(), space_id, new_name, actor)

    def rename_seat(self, space_id: str, seat_id: str, new_name: str,
                    actor: str = "admin") -> dict[str, str]:
        with self._lock:
            return _name_map.rename_seat(self.db, self._nm_inst(), space_id, seat_id, new_name, actor)

    def get_space_by_id(self, space_id: str) -> dict[str, str] | None:
        with self._lock:
            return _name_map.get_space_by_id(self.db, self._nm_inst(), space_id)

    def get_seat_by_id(self, space_id: str, seat_id: str) -> dict[str, str] | None:
        with self._lock:
            return _name_map.get_seat_by_id(self.db, self._nm_inst(), space_id, seat_id)

    def resolve_space(self, ref: str, *, prefer_id: bool = False) -> dict[str, str] | None:
        with self._lock:
            return _name_map.resolve_space(self.db, self._nm_inst(), ref, prefer_id=prefer_id)

    def resolve_seat_in_space(self, space_id: str, seat_ref: str,
                              *, prefer_id: bool = False) -> dict[str, str] | None:
        with self._lock:
            return _name_map.resolve_seat_in_space(
                self.db, self._nm_inst(), space_id, seat_ref, prefer_id=prefer_id)

    def resolve_seat(self, space_ref: str, seat_ref: str,
                     *, prefer_id: bool = False) -> dict[str, str] | None:
        with self._lock:
            return _name_map.resolve_seat(
                self.db, self._nm_inst(), space_ref, seat_ref, prefer_id=prefer_id)

    def display_space(self, space_id: str) -> str:
        with self._lock:
            return _name_map.display_space(self.db, self._nm_inst(), space_id)

    def display_seat(self, space_id: str, seat_id: str) -> str:
        with self._lock:
            return _name_map.display_seat(self.db, self._nm_inst(), space_id, seat_id)

    def list_spaces(self) -> list[dict[str, str]]:
        with self._lock:
            return _name_map.list_spaces(self.db, self._nm_inst())

    def list_agents(self, space_id: str | None = None) -> list[dict[str, str]]:
        with self._lock:
            return _name_map.list_agents(self.db, self._nm_inst(), space_id=space_id)

    def close(self) -> None:
        """关闭底层连接（幂等可重入）。"""
        if getattr(self, "_closed", False):
            return
        self._closed = True
        try:
            self.db.close()
        except sqlite3.ProgrammingError:
            pass

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()
        return False

    def add_message(self, msg: dict, *, ns: str, topic: str,
                    direction: str, from_ns: str | None = None,
                    origin_instance: str | None = None) -> bool:
        """INSERT OR IGNORE：按 `(origin_instance, msg_id)` 幂等（不同实例同 `msg_id` 可共存）。"""
        mid = str(msg.get("id") or "")
        if not mid:
            return False
        fns = from_ns if from_ns is not None else msg.get("from_ns")
        o_inst = str(origin_instance or msg.get("origin_instance")
                     or getattr(self, "instance_id", None) or "local")
        kind = str(msg.get("kind") or "")
        ack_json = ack_for_json(msg.get("ack_for"))
        with self._lock:
            def _go():
                cur = self.db.execute(
                    "INSERT OR IGNORE INTO messages"
                    " (msg_id, ns, topic, direction, from_id, to_id, body,"
                    "  reply_to, ts, received_at, from_ns, origin_instance, kind, ack_for)"
                    " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (mid, ns, topic, direction,
                     str(msg.get("from") or "?"), str(msg.get("to") or "?"),
                     str(msg.get("body") or ""), msg.get("reply_to"),
                     str(msg.get("ts") or ""), now_iso(),
                     (str(fns) if fns else None), o_inst, kind, ack_json))
                self.db.commit()
                return cur
            cur = run_write_unit(_go, self.db)
            return cur.rowcount > 0

    def _seat_inst(self, instance_id: str | None = None) -> str:
        return str(instance_id or getattr(self, "instance_id", None) or "local")

    def upsert_seat(self, ns: str, seat_id: str, kind: str, payload: str, *,
                    instance_id: str | None = None) -> None:
        inst = self._seat_inst(instance_id)
        with self._lock:
            # 批40 T2（P-3 原子整席复活）：REPLACE 只覆盖被替换的那一行——
            # 必须先清同席同实例两行的 archived_at，否则单写 status 会留下「半复活」
            self.db.execute(
                "UPDATE seats SET archived_at=NULL WHERE ns=? AND seat_id=?"
                " AND archived_at IS NOT NULL AND instance_id=?", (ns, seat_id, inst))
            self.db.execute(
                "INSERT OR REPLACE INTO seats (ns, seat_id, kind, payload,"
                " updated_at, archived_at, instance_id) VALUES (?,?,?,?,?,NULL,?)",
                (ns, seat_id, kind, payload, now_iso(), inst))
            self._commit()

    def delete_seats(self, ns: str, seat_id: str, *,
                     instance_id: str | None = None) -> int:
        inst = self._seat_inst(instance_id)
        with self._lock:
            cur = self.db.execute(
                "DELETE FROM seats WHERE ns=? AND seat_id=? AND kind IN ('card','status') AND instance_id=?",
                (ns, seat_id, inst))
            self._commit()
            return int(cur.rowcount)

    def get_seat(self, ns: str, seat_id: str, kind: str, *,
                 instance_id: str | None = None) -> dict | None:
        inst = self._seat_inst(instance_id)
        with self._lock:
            row = self.db.execute(
                "SELECT payload FROM seats WHERE ns=? AND seat_id=? AND kind=? AND instance_id=?",
                (ns, seat_id, kind, inst)).fetchone()
        if not row:
            return None
        try:
            return json.loads(row[0])
        except (ValueError, TypeError):
            return None

    def list_seats(self, ns: str, *, include_archived: bool = False,
                   instance_id: str | None = None
                   ) -> list[tuple[str, str, str]]:
        """[(seat_id, kind, payload_str)]；默认只回本实例活跃行（未软归档）。"""
        q = "SELECT seat_id, kind, payload FROM seats WHERE ns=?"
        args = [ns, self._seat_inst(instance_id)]
        if not include_archived:
            q += " AND archived_at IS NULL"
        q += " AND instance_id=?"
        with self._lock:
            return list(self.db.execute(q, args))

    def list_archived_seats(self, ns: str) -> list[tuple[str, str]]:
        with self._lock:
            return list(self.db.execute(
                "SELECT seat_id, MIN(archived_at) FROM seats WHERE ns=?"
                " AND archived_at IS NOT NULL GROUP BY seat_id ORDER BY seat_id",
                (ns,)))

    def stale_seat_candidates(self, before_iso: str) -> list[tuple[str, str, str]]:
        """判活候选：只读取候选即放锁（Archive._lock 非重入）。"""
        with self._lock:
            return list(self.db.execute(
                "SELECT ns, seat_id, MAX(updated_at) FROM seats GROUP BY ns, seat_id"
                " HAVING MAX(updated_at) < ? AND SUM(CASE WHEN archived_at IS NULL"
                " THEN 1 ELSE 0 END) > 0 ORDER BY ns, seat_id", (before_iso,)))

    def archive_seat(self, ns: str, seat_id: str, expected_max_updated_at: str,
                     archived_at: str, *, instance_id: str | None = None) -> bool:
        """落软归档标记并锁内复核 MAX(updated_at)；只动本实例未归档行，重复调用幂等返回 False。"""
        inst = self._seat_inst(instance_id)
        with self._lock:
            row = self.db.execute(
                "SELECT MAX(updated_at) FROM seats WHERE ns=? AND seat_id=? AND instance_id=?",
                (ns, seat_id, inst)).fetchone()
            if not row or not row[0] or row[0] > expected_max_updated_at:
                return False
            cur = self.db.execute(
                "UPDATE seats SET archived_at=? WHERE ns=? AND seat_id=?"
                " AND archived_at IS NULL AND instance_id=?", (archived_at, ns, seat_id, inst))
            self._commit()
            return cur.rowcount > 0

    def seat_meta(self, ns: str, seat_id: str) -> dict:
        with self._lock:
            row = self.db.execute(
                "SELECT COUNT(*), MAX(updated_at),"
                " MAX(CASE WHEN archived_at IS NOT NULL THEN 1 ELSE 0 END)"
                " FROM seats WHERE ns=? AND seat_id=?", (ns, seat_id)).fetchone()
        return {"exists": bool(row and row[0]), "updated_at": row[1] if row else None,
                "archived": bool(row and row[2])}

    def is_seat_archived(self, ns: str, seat_id: str, *,
                         instance_id: str | None = None) -> bool:
        with self._lock:
            row = self.db.execute(
                "SELECT 1 FROM seats WHERE ns=? AND seat_id=? AND instance_id=?"
                " AND archived_at IS NOT NULL LIMIT 1",
                (ns, seat_id, self._seat_inst(instance_id))).fetchone()
        return row is not None

    def restore_seat(self, ns: str, seat_id: str, updated_at: str | None = None, *,
                     instance_id: str | None = None) -> int:
        inst = self._seat_inst(instance_id)
        with self._lock:
            cur = self.db.execute(
                "UPDATE seats SET archived_at=NULL, updated_at=?"
                " WHERE ns=? AND seat_id=? AND archived_at IS NOT NULL AND instance_id=?",
                (updated_at or now_iso(), ns, seat_id, inst))
            self._commit()
            return int(cur.rowcount)

    def delete_archived_seat(self, ns: str, seat_id: str) -> int:
        with self._lock:
            cur = self.db.execute(
                "DELETE FROM seats WHERE ns=? AND seat_id=?"
                " AND archived_at IS NOT NULL", (ns, seat_id))
            self._commit()
            return int(cur.rowcount)

    def known_ns(self) -> set[str]:
        """本机已知 ns：seats 并集本机 spaces.space_id（批68 迁移回填的无席位 Space 亦可见）。"""
        with self._lock:
            ns = {r[0] for r in self.db.execute("SELECT DISTINCT ns FROM seats")}
            has_spaces = self.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='spaces'").fetchone()
            if has_spaces:
                ns |= {r[0] for r in self.db.execute(
                    "SELECT space_id FROM spaces WHERE instance_id=?", (self._nm_inst(),))}
            return ns

    def add_event(self, kind: str, ns: str | None, detail: dict | str) -> int:
        payload = detail if isinstance(detail, str) else dumps(detail)
        with self._lock:
            cur = self.db.execute(
                "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
                (now_iso(), kind, ns, payload))
            self._commit()
            return int(cur.lastrowid)

    # ---------------------------------------------------------------- 群聊

    def add_group_message(self, msg: dict, *, ns: str, room: str = "default",
                          origin_instance: str | None = None,
                          room_key: str | None = None) -> tuple[bool, dict | None]:
        """群聊归档：先 `(origin_instance, msg_id)` 去重 → 持久发号 `origin_seq` → 原子插行。

        重投（同 `origin_instance` + `msg_id`）直接返回既有行且 `(False, row)`，绝不递增发号器；
        不同 `room_key` 各自独立发号与存储，绝不混流。`ts_ms` 显式传入时按 origin 单调不减保留，
        未传 `ts_ms` 时按 `sender_ts_ms`/`ts` 经 `normalize_origin_ts_ms` 做首入 ±30s 钳制。
        """
        mid = str(msg.get("id") or msg.get("msg_id") or "")
        if not mid:
            return False, None
        mentions = msg.get("mentions") or []
        if not isinstance(mentions, list):
            mentions = []
        m_all = 1 if msg.get("mention_all") else 0
        fns = (str(msg.get("from_ns")) if msg.get("from_ns") else None)
        ts_txt = str(msg.get("ts") or "")
        o_inst = str(origin_instance or msg.get("origin_instance")
                     or getattr(self, "instance_id", None) or "local")
        raw_rk = room_key if room_key is not None else msg.get("room_key")
        rk = str(raw_rk) if raw_rk else f"{o_inst}:{ns}/{room}"
        kind = str(msg.get("kind") or "")
        ack_j = ack_for_json(msg.get("ack_for"))
        explicit_ts = msg.get("ts_ms")
        has_explicit_ts = isinstance(explicit_ts, int) and not isinstance(explicit_ts, bool) and explicit_ts >= 0
        arrival_ms = int(time.time() * 1000)
        sender_ms = (explicit_ts if has_explicit_ts
                     else parse_iso_ts_ms(msg.get("sender_ts_ms") or ts_txt, arrival_ms))
        with self._lock:
            def _go():
                if self.db.in_transaction:
                    self.db.commit()
                self.db.execute("BEGIN IMMEDIATE")
                try:
                    ex = self.db.execute("SELECT 1 FROM group_messages WHERE origin_instance=? AND msg_id=?", (o_inst, mid)).fetchone()
                    if ex is not None:
                        self.db.rollback()
                        row = self.db.execute(f"SELECT {_GROUP_SELECT_SQL} FROM group_messages WHERE origin_instance=? AND msg_id=?", (o_inst, mid)).fetchone()
                        return (False, self._group_row(row))
                    self.db.execute(
                        "INSERT INTO origin_seq_counters (room_key, origin_instance, next_seq)"
                        " VALUES (?,?,1) ON CONFLICT(room_key, origin_instance)"
                        " DO UPDATE SET next_seq=origin_seq_counters.next_seq + 1", (rk, o_inst))
                    orow = self.db.execute("SELECT next_seq FROM origin_seq_counters WHERE room_key=? AND origin_instance=?", (rk, o_inst)).fetchone()
                    oseq = int(orow[0])
                    prow = self.db.execute("SELECT ts_ms FROM group_messages WHERE room_key=? AND origin_instance=? ORDER BY origin_seq DESC LIMIT 1", (rk, o_inst)).fetchone()
                    prev_ts = int(prow[0]) if prow and int(prow[0] or 0) > 0 else None
                    ts_ms = int(explicit_ts) if has_explicit_ts else norm_group_ts_ms(sender_ms, arrival_ms)
                    if prev_ts is not None and prev_ts > ts_ms:
                        ts_ms = prev_ts
                    self.db.execute(
                        "INSERT INTO group_messages"
                        " (msg_id, ns, room, from_id, from_ns, body, reply_to,"
                        "  mentions, mention_all, ts, received_at, origin_instance,"
                        "  room_key, origin_seq, ts_ms, kind, ack_for)"
                        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (mid, ns, room, str(msg.get("from") or "?"), fns,
                         str(msg.get("body") or ""), msg.get("reply_to"),
                         dumps(mentions), m_all, ts_txt, now_iso(), o_inst,
                         rk, oseq, ts_ms, kind, ack_j))
                    self.db.commit()
                except BaseException:
                    if self.db.in_transaction:
                        self.db.rollback()
                    raise
                row = self.db.execute(f"SELECT {_GROUP_SELECT_SQL} FROM group_messages WHERE origin_instance=? AND msg_id=?", (o_inst, mid)).fetchone()
                return (True, self._group_row(row))
            return run_write_unit(_go, self.db)

    def mirror_unread(self, ns: str) -> int:
        """human-user 只读镜像的未读计数（按 `(origin_instance, msg_id)` 判已读）。"""
        with self._lock:
            return int(self.db.execute(
                "SELECT COUNT(*) FROM messages m WHERE m.ns=? AND m.to_id=?"
                " AND m.direction='inbox'"
                " AND NOT EXISTS (SELECT 1 FROM mirror_read r"
                "                 WHERE r.origin_instance=m.origin_instance AND r.msg_id=m.msg_id)",
                (ns, HUMAN_ID)).fetchone()[0])

    def mark_mirror_read(self, ns: str) -> int:
        """把 human-user 镜像消息全部标读（独立表，不触 gateway 池库未读）。"""
        with self._lock:
            pairs = [(r[0], r[1]) for r in self.db.execute(
                "SELECT m.origin_instance, m.msg_id FROM messages m WHERE m.ns=? AND m.to_id=?"
                " AND m.direction='inbox'"
                " AND NOT EXISTS (SELECT 1 FROM mirror_read r"
                "                 WHERE r.origin_instance=m.origin_instance AND r.msg_id=m.msg_id)",
                (ns, HUMAN_ID)).fetchall()]
            ts = now_iso()
            for oi, mid in pairs:
                self.db.execute(
                    "INSERT OR IGNORE INTO mirror_read (origin_instance, msg_id, read_at)"
                    " VALUES (?, ?, ?)", (oi, mid, ts))
            self._commit()
            return len(pairs)

    def msg_buckets(self, iso_ts: str, gran: str) -> list[tuple]:
        """时间桶聚合下推 SQL：hour 键=substr(ts,1,13)+":00:00"，day 键=substr(ts,1,10)。"""
        n = 13 if gran == "hour" else 10
        suffix = ":00:00" if gran == "hour" else ""
        with self._lock:
            return self.db.execute(
                f"SELECT substr(received_at, 1, {n}) || ?, COUNT(*)"
                " FROM messages WHERE received_at >= ?"
                " GROUP BY 1 ORDER BY 1", (suffix, iso_ts)).fetchall()

    def msg_buckets_by_ns(self, iso_ts: str, gran: str) -> list[tuple]:
        """时间桶 × ns 双 GROUP BY（substr(received_at, 1, n) 切片）。"""
        n = 13 if gran == "hour" else 10
        suffix = ":00:00" if gran == "hour" else ""
        with self._lock:
            return self.db.execute(
                f"SELECT substr(received_at, 1, {n}) || ?, ns, COUNT(*)"
                " FROM messages WHERE received_at >= ?"
                " GROUP BY 1, 2 ORDER BY 1, 2", (suffix, iso_ts)).fetchall()

    def _prune_table(self, table: str, col: str, before: str,
                     batch_size: int) -> int:
        """按批删除（每批独立短事务 + 释放 _lock + 批间让出）。"""
        deleted = 0
        sql = (f"DELETE FROM {table} WHERE rowid IN ("
               f"SELECT rowid FROM {table} WHERE {col} < ? "
               f"ORDER BY rowid LIMIT ?)")
        while not getattr(self, "_closed", False):
            try:
                with self._lock:
                    cur = self.db.execute(sql, (before, batch_size))
                    n = cur.rowcount
                    self._commit()
            except sqlite3.ProgrammingError:
                break
            except sqlite3.OperationalError:
                if getattr(self, "_closed", False):
                    break
                raise
            if n <= 0:
                break
            deleted += n
            if n < batch_size:
                break
            time.sleep(0)          # 批间让出：避免长事务独占写锁阻塞入站写
        return deleted

    def prune(self, before: str, *, batch_size: int = 1000) -> tuple[int, int, int]:
        """100d 统一保留窗内按批清理 messages/events/group_messages 及 MCP 时间窗表。"""
        bs = max(1, int(batch_size))
        if getattr(self, "_closed", False):
            return 0, 0, 0
        m = self._prune_table("messages", "received_at", before, bs)
        e = self._prune_table("events", "at", before, bs)
        g = self._prune_table("group_messages", "received_at", before, bs)
        try:
            with self._lock:
                self._mcp_prune(before)
                self._commit()
        except sqlite3.ProgrammingError:
            return m, e, g
        try:
            with self._lock:
                self.db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchall()
        except (sqlite3.OperationalError, sqlite3.ProgrammingError):
            pass
        return m, e, g

    def prune_samples(self, before_iso: str, batch_size: int = 1000,
                      sleep_ms: float = 20.0) -> int:
        """独立按批裁剪 `events(kind='sample')`（不改变 `prune()` 100d 合同与返回签名）。"""
        if getattr(self, "_closed", False):
            return 0
        bs = max(1, int(batch_size))
        pause = max(0.0, float(sleep_ms) / 1000.0)
        deleted = 0
        sql = ("DELETE FROM events WHERE rowid IN ("
               "SELECT rowid FROM events WHERE kind='sample' AND at < ? "
               "ORDER BY rowid LIMIT ?)")
        while not getattr(self, "_closed", False):
            try:
                with self._lock:
                    cur = self.db.execute(sql, (str(before_iso), bs))
                    n = int(cur.rowcount or 0)
                    self._commit()
            except sqlite3.ProgrammingError:
                break
            except (sqlite3.OperationalError, PersistError) as exc:
                if getattr(self, "_closed", False):
                    break
                try:
                    with self._lock:
                        if self.db.in_transaction:
                            self.db.rollback()
                except Exception:
                    pass
                _LOG.warning("prune_samples 锁超限或 SQL 错误，已回滚并降级返回已删 %d 行：%s",
                             deleted, exc)
                break
            if n <= 0:
                break
            deleted += n
            if n < bs:
                break
            time.sleep(pause)
        try:
            with self._lock:
                self.db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchall()
        except (sqlite3.OperationalError, sqlite3.ProgrammingError):
            pass
        return deleted

    def prune_ns(self, ns: str) -> int:
        """删某 ns 的全部归档行（含群聊独立表）；返回总行数。"""
        with self._lock:
            n = 0
            for t in ("messages", "seats", "events", "group_messages"):
                n += self.db.execute(f"DELETE FROM {t} WHERE ns=?", (ns,)).rowcount
            n += self._mcp_prune_ns(ns)
            self._commit()
        return n
