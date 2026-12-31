"""批69 R-7：采样/裁剪薄辅助 + `archive.db` 离线脏数据清理工具。

零反向 import `webui_archive`（防循环依赖），纯 stdlib。
- `sample_spaces` / `run_prune_daily`：供 `webui_delivery.py` 调用（严控 800L）。
- CLI / `dry_run_clean` / `apply_clean`：默认 `--dry-run` 拷副本只读零触原库；
  `--apply` 强制 `--offline` + 目录排他锁 + `expect-uv` + `wal_checkpoint(TRUNCATE)`
  `busy==0` + 磁盘余量 `>=2.2×` + `Connection.backup` 落 `.pre-clean-<UTC>.bak` +
  单事务清理 + `--vacuum` 走 `VACUUM INTO` 双检 `fsync` `os.replace` `chmod 0600`。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import secrets
import shutil
import sqlite3
import sys
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from common_config import now_iso


# ---------------------------------------------------------------------------
# R-7a / R-7b 薄辅助（供 webui_delivery.py 调用，防突破 800L）
# ---------------------------------------------------------------------------

def sample_spaces(gw, *, is_live) -> None:
    """按周期写席位快照：经 resolve_space(prefer_id=True) 归一并合并别名旧卡，跳过 purged 与空 Space。"""
    purged = set(getattr(gw, "_purged_ns", set()) or ())
    groups: dict[str, list[str]] = {}
    for ns in sorted(gw._known_ns | set(gw.pool)):
        if ns in purged:
            continue
        sid = ns
        if hasattr(gw.archive, "resolve_space"):
            try:
                resolved = gw.archive.resolve_space(ns, prefer_id=True)
                if isinstance(resolved, dict) and resolved.get("space_id"):
                    sid = str(resolved["space_id"])
            except Exception:
                sid = ns
        if sid in purged:
            continue
        bucket = groups.setdefault(sid, [sid])
        if ns not in bucket:
            bucket.append(ns)
    for sid, raw_list in groups.items():
        online = total = 0
        seen_seats: set[str] = set()
        for raw_ns in raw_list:
            for seat_id, kind, _payload in gw.archive.list_seats(raw_ns):
                if kind != "card":
                    continue
                if gw._residual_seat(sid, seat_id) or gw._residual_seat(raw_ns, seat_id):
                    continue
                if seat_id in seen_seats:
                    continue
                seen_seats.add(seat_id)
                total += 1
                v = gw.seat_view(raw_ns, seat_id)
                if is_live(v):
                    online += 1
        if total == 0:
            continue
        gw.archive.add_event("sample", sid,
                             {"online_seats": online, "total_seats": total})


def _count_samples_safe(archive) -> int:
    db = getattr(archive, "db", None)
    if db is None:
        return -1
    lock = getattr(archive, "_lock", None)
    try:
        if lock is not None:
            with lock:
                return int(db.execute(
                    "SELECT COUNT(*) FROM events WHERE kind='sample'").fetchone()[0])
        return int(db.execute(
            "SELECT COUNT(*) FROM events WHERE kind='sample'").fetchone()[0])
    except Exception:
        return -1


def run_prune_daily(gw, *, log_fn) -> tuple[int, int, int]:
    """每日定时 prune（保持 100d 3 元组返回值不变）+ 独立 sample 裁剪。"""
    now_dt = datetime.now(timezone.utc).astimezone()
    before = (now_dt - timedelta(days=gw.args.prune_window)).isoformat(timespec="seconds")
    m, e, g = gw.archive.prune(before)
    log_fn(f"定时 prune（窗口 {gw.args.prune_window}d，早于 {before}）："
           f"messages 删 {m} 行，events 删 {e} 行，group_messages 删 {g} 行")
    # R-7a：独立 try/except 裁剪 sample，绝不外抛影响当轮 archive_stale_seats()。
    if hasattr(gw.archive, "prune_samples"):
        try:
            sr = getattr(gw.args, "sample_retention_days", 30)
            eff_days = max(1, min(int(sr), int(gw.args.prune_window)))
            s_before = (now_dt - timedelta(days=eff_days)).isoformat(timespec="seconds")
            s_del = int(gw.archive.prune_samples(s_before))
            s_left = _count_samples_safe(gw.archive)
            log_fn(f"定时 sample 裁剪（有效保留 {eff_days}d，早于 {s_before}）："
                   f"删 {s_del} 行，留 {s_left} 行")
        except Exception as exc:
            log_fn(f"定时 sample 裁剪异常（已隔离，继续软归档）：{exc}")
    return m, e, g


# ---------------------------------------------------------------------------
# R-7d 离线清理工具
# ---------------------------------------------------------------------------

def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _chmod_0600(path: Path) -> None:
    if os.name == "posix":
        os.chmod(path, 0o600)


def _fsync_file(path: Path) -> None:
    mode = "r+b" if os.name == "nt" else "rb"
    with open(path, mode) as fh:
        fh.flush()
        os.fsync(fh.fileno())


def _table_names(con: sqlite3.Connection) -> set[str]:
    return {str(r[0]) for r in con.execute(
        "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}


def _is_empty_space_sample(detail) -> bool:
    if not detail:
        return False
    try:
        d = json.loads(detail) if isinstance(detail, str) else detail
    except (TypeError, ValueError):
        return False
    if not isinstance(d, dict):
        return False
    if "total_seats" in d:
        return d["total_seats"] == 0
    if "total_ai" in d:
        return d["total_ai"] == 0
    return False


def _cutoff_iso(retention_days: int, ref_now: str | None = None) -> str:
    if ref_now:
        raw = str(ref_now).strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc).astimezone()
    else:
        dt = datetime.now(timezone.utc).astimezone()
    return (dt - timedelta(days=int(retention_days))).isoformat(timespec="seconds")


def _file_sizes(db_path: Path) -> tuple[int, int]:
    db_b = db_path.stat().st_size if db_path.is_file() else 0
    wal_p = Path(str(db_path) + "-wal")
    wal_b = wal_p.stat().st_size if wal_p.is_file() else 0
    return db_b, wal_b


def _collect_stats(con: sqlite3.Connection, db_path: Path) -> dict:
    db_b, wal_b = _file_sizes(db_path)
    uv = int(con.execute("PRAGMA user_version").fetchone()[0])
    pc = int(con.execute("PRAGMA page_count").fetchone()[0])
    fc = int(con.execute("PRAGMA freelist_count").fetchone()[0])
    jm = str(con.execute("PRAGMA journal_mode").fetchone()[0]).lower()
    ic_rows = con.execute("PRAGMA integrity_check").fetchall()
    ic = "ok" if ic_rows == [("ok",)] else str(ic_rows[:3])
    return {
        "user_version": uv,
        "page_count": pc,
        "freelist_count": fc,
        "journal_mode": jm,
        "db_bytes": db_b,
        "wal_bytes": wal_b,
        "integrity": ic,
    }


def _protected_counts(con: sqlite3.Connection, tables: set[str]) -> dict[str, int]:
    out: dict[str, int] = {}
    for t in ("messages", "seats", "group_messages", "spaces", "agents"):
        if t in tables:
            out[t] = int(con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0])
    if "events" in tables:
        out["space_purge_events"] = int(con.execute(
            "SELECT COUNT(*) FROM events WHERE kind='space_purge'").fetchone()[0])
    if "seats" in tables:
        out["dotted_seats"] = int(con.execute(
            "SELECT COUNT(*) FROM (SELECT DISTINCT ns, seat_id FROM seats"
            " WHERE seat_id LIKE '%.%')").fetchone()[0])
    return out


def _scan_plan(con: sqlite3.Connection, sample_cutoff: str) -> dict:
    """只读扫描待清脏数据与保留基线（dry-run 与 apply 共用同一口径）。"""
    tables = _table_names(con)
    wm_keys: list[list[str]] = []
    gc_keys: list[list[str]] = []
    if "spaces" in tables:
        if "mcp_seat_watermark" in tables:
            rows = con.execute(
                "SELECT ns, seat_id FROM mcp_seat_watermark"
                " WHERE ns NOT IN (SELECT space_id FROM spaces)"
                "   AND ns NOT IN (SELECT name FROM spaces)"
                " ORDER BY ns, seat_id").fetchall()
            wm_keys = [[str(r[0]), str(r[1])] for r in rows]
        if "mcp_group_cursor" in tables:
            rows = con.execute(
                "SELECT ns, room, seat_id FROM mcp_group_cursor"
                " WHERE ns NOT IN (SELECT space_id FROM spaces)"
                "   AND ns NOT IN (SELECT name FROM spaces)"
                " ORDER BY ns, room, seat_id").fetchall()
            gc_keys = [[str(r[0]), str(r[1]), str(r[2])] for r in rows]

    expired_count = 0
    empty_only_rowids: list[int] = []
    if "events" in tables:
        expired_count = int(con.execute(
            "SELECT COUNT(*) FROM events WHERE kind='sample' AND at < ?",
            (sample_cutoff,)).fetchone()[0])
        for rowid, detail in con.execute(
            "SELECT rowid, detail FROM events WHERE kind='sample' AND at >= ?",
            (sample_cutoff,)).fetchall():
            if _is_empty_space_sample(detail):
                empty_only_rowids.append(int(rowid))

    msg_none = msg_comma = sp_events = dotted_seats = 0
    if "messages" in tables:
        msg_none = int(con.execute(
            "SELECT COUNT(*) FROM messages WHERE to_id='None'").fetchone()[0])
        msg_comma = int(con.execute(
            "SELECT COUNT(*) FROM messages WHERE to_id LIKE '%,%'").fetchone()[0])
    if "events" in tables:
        sp_events = int(con.execute(
            "SELECT COUNT(*) FROM events WHERE kind='space_purge'").fetchone()[0])
    if "seats" in tables:
        dotted_seats = int(con.execute(
            "SELECT COUNT(*) FROM (SELECT DISTINCT ns, seat_id FROM seats"
            " WHERE seat_id LIKE '%.%')").fetchone()[0])
    elif "agents" in tables:
        dotted_seats = int(con.execute(
            "SELECT COUNT(*) FROM (SELECT DISTINCT space_id, seat_id FROM agents"
            " WHERE seat_id LIKE '%.%')").fetchone()[0])

    total_samples = expired_count + len(empty_only_rowids)
    return {
        "tables": tables,
        "empty_only_rowids": empty_only_rowids,
        "dirty_deletable": {
            "orphan_mcp_seat_watermark": {"count": len(wm_keys), "keys": wm_keys},
            "orphan_mcp_group_cursor": {"count": len(gc_keys), "keys": gc_keys},
            "expired_samples": expired_count,
            "empty_space_samples": len(empty_only_rowids),
            "total_samples_to_delete": total_samples,
            "total_rows": len(wm_keys) + len(gc_keys) + total_samples,
        },
        "known_baseline_report_only": {
            "messages_to_id_none": msg_none,
            "messages_to_id_comma": msg_comma,
            "space_purge_events_kept": sp_events,
            "dotted_seats_kept": dotted_seats,
        },
    }


@contextmanager
def _dir_lock(lock_path: Path):
    """跨平台非阻塞排他文件锁（失败抛 BlockingIOError）。"""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fh = open(lock_path, "a+b")
    locked = False
    try:
        fh.seek(0)
        if os.name == "nt":
            import msvcrt
            if lock_path.stat().st_size == 0:
                fh.write(b"0")
                fh.flush()
                fh.seek(0)
            try:
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as exc:
                raise BlockingIOError(f"无法获取目录排他锁：{lock_path}") from exc
            locked = True
        else:
            import fcntl
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                raise BlockingIOError(f"无法获取目录排他锁：{lock_path}") from exc
            locked = True
        yield
    finally:
        if locked:
            try:
                if os.name == "nt":
                    import msvcrt
                    fh.seek(0)
                    msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        fh.close()
        if locked:
            try:
                lock_path.unlink(missing_ok=True)
            except OSError:
                pass


def _rmtree_retry(path: Path) -> None:
    for _ in range(5):
        shutil.rmtree(path, ignore_errors=True)
        if not path.exists():
            return
        time.sleep(0.05)


def dry_run_clean(db_path: Path, *, sample_retention_days: int = 30,
                  expect_uv: int = 3, ref_now: str | None = None) -> tuple[int, dict]:
    """绝对零触原库：文件级拷贝 db + -wal 到独立临时目录后只读分析。"""
    src = Path(db_path)
    if not src.is_file():
        return 2, {"ok": False, "error": f"数据库文件不存在：{src}"}
    cutoff = _cutoff_iso(sample_retention_days, ref_now)
    db_b, wal_b = _file_sizes(src)
    tmp_dir = Path(tempfile.mkdtemp(prefix="archive-clean-dry-"))
    con = None
    try:
        copy_db = tmp_dir / "copy.db"
        shutil.copyfile(src, copy_db)
        src_wal = Path(str(src) + "-wal")
        if src_wal.is_file():
            shutil.copyfile(src_wal, Path(str(copy_db) + "-wal"))
        con = sqlite3.connect(str(copy_db), timeout=2.0)
        stats = _collect_stats(con, copy_db)
        stats["db_bytes"] = db_b
        stats["wal_bytes"] = wal_b
        plan = _scan_plan(con, cutoff)
        con.close()
        con = None
        report = {
            "ok": True,
            "mode": "dry-run",
            "db_path": str(src),
            "sample_retention_days": int(sample_retention_days),
            "sample_cutoff": cutoff,
            "expect_uv": int(expect_uv),
            "stats": stats,
            "dirty_deletable": plan["dirty_deletable"],
            "known_baseline_report_only": plan["known_baseline_report_only"],
            "warnings": (
                [f"user_version={stats['user_version']} != expect_uv={expect_uv}"]
                if stats["user_version"] != int(expect_uv) else []
            ),
        }
        return 0, report
    except Exception as exc:
        return 2, {"ok": False, "mode": "dry-run", "error": f"{type(exc).__name__}: {exc}"}
    finally:
        if con is not None:
            try:
                con.close()
            except sqlite3.Error:
                pass
        _rmtree_retry(tmp_dir)


def _make_pre_clean_backup(src_con: sqlite3.Connection, backup_dir: Path,
                           expect_uv: int) -> Path:
    """用 Connection.backup 落 0600 `.pre-clean-<UTC>.bak`（严禁 `.pre-v3.bak`/`.pre-v2.bak`）。"""
    backup_dir.mkdir(parents=True, exist_ok=True)
    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    bak_path = backup_dir / f"archive.db.pre-clean-{ts_tag}.bak"
    if bak_path.exists():
        bak_path = backup_dir / f"archive.db.pre-clean-{ts_tag}-{secrets.token_hex(3)}.bak"
    assert not bak_path.name.endswith((".pre-v3.bak", ".pre-v2.bak"))
    dst = chk = None
    try:
        dst = sqlite3.connect(str(bak_path), timeout=5.0)
        src_con.backup(dst)
        dst.execute("PRAGMA journal_mode=DELETE")
        dst.close()
        dst = None
        _chmod_0600(bak_path)
        _fsync_file(bak_path)
        chk = sqlite3.connect(str(bak_path), timeout=5.0)
        ic = chk.execute("PRAGMA integrity_check").fetchall()
        uv = int(chk.execute("PRAGMA user_version").fetchone()[0])
        chk.close()
        chk = None
        if ic != [("ok",)] or uv != int(expect_uv):
            raise RuntimeError(f"备份校验失败：uv={uv} expect={expect_uv} ic={ic[:2]}")
        return bak_path
    except Exception:
        for c in (chk, dst):
            if c is not None:
                try:
                    c.close()
                except sqlite3.Error:
                    pass
        try:
            bak_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def apply_clean(db_path: Path, *, offline: bool = False, vacuum: bool = False,
                sample_retention_days: int = 30, expect_uv: int = 3,
                backup_dir: Path | None = None,
                ref_now: str | None = None) -> tuple[int, dict]:
    """离线清理执行（fail-closed 硬护栏 + 同源备份 + 单事务删除 + 可选 VACUUM INTO）。"""
    if not offline:
        return 2, {"ok": False, "error": "--apply 必须同时显式传入 --offline（确认已停服）"}
    src = Path(db_path)
    if not src.is_file():
        return 2, {"ok": False, "error": f"数据库文件不存在：{src}"}
    bak_dir = Path(backup_dir) if backup_dir is not None else src.parent
    lock_path = src.with_name(f".{src.name}.clean.lock")
    cutoff = _cutoff_iso(sample_retention_days, ref_now)

    try:
        with _dir_lock(lock_path):
            db_b, wal_b = _file_sizes(src)
            if db_b + wal_b <= 0:
                return 2, {"ok": False, "error": f"数据库为空文件：{src}"}
            need_bytes = int(2.2 * (db_b + wal_b))
            for chk_dir in {src.parent.resolve(), bak_dir.resolve()}:
                chk_dir.mkdir(parents=True, exist_ok=True)
                free_b = shutil.disk_usage(chk_dir).free
                if free_b < need_bytes:
                    return 2, {
                        "ok": False,
                        "error": f"磁盘余量不足：{chk_dir} 可用 {free_b} B < 需要 {need_bytes} B（2.2× 库+WAL）",
                    }
            sha_before = _sha256_file(src)
            con = sqlite3.connect(str(src), timeout=2.0)
            try:
                stats_before = _collect_stats(con, src)
                if stats_before["user_version"] != int(expect_uv):
                    return 2, {
                        "ok": False,
                        "error": f"user_version 不匹配：实际 {stats_before['user_version']} != 期望 {expect_uv}",
                    }
                if stats_before["integrity"] != "ok":
                    return 2, {
                        "ok": False,
                        "error": f"清理前 integrity_check 异常：{stats_before['integrity']}",
                    }
                ck_row = con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                if ck_row is None or int(ck_row[0]) != 0:
                    return 2, {
                        "ok": False,
                        "error": f"wal_checkpoint(TRUNCATE) busy!=0（可能被热进程占用）：{ck_row}",
                    }
                plan = _scan_plan(con, cutoff)
                tables = plan["tables"]
                dirty_total = int(plan["dirty_deletable"]["total_rows"])
                need_vacuum = bool(vacuum)
                # 0 脏数据且无需压实（非 --vacuum 或 freelist==0）：跳过重复写 .pre-clean-*.bak
                if dirty_total == 0 and (not need_vacuum or stats_before["freelist_count"] == 0):
                    con.close()
                    con = None
                    _chmod_0600(src)
                    stats_before["sha256"] = sha_before
                    return 0, {
                        "ok": True,
                        "mode": "apply",
                        "db_path": str(src),
                        "backup_path": None,
                        "skipped_no_op": True,
                        "sample_retention_days": int(sample_retention_days),
                        "sample_cutoff": cutoff,
                        "vacuumed": False,
                        "deleted": {
                            "orphan_mcp_seat_watermark": 0,
                            "orphan_mcp_group_cursor": 0,
                            "expired_samples": 0,
                            "empty_space_samples": 0,
                            "total_rows": 0,
                        },
                        "before": stats_before,
                        "after": dict(stats_before),
                        "known_baseline_report_only": plan["known_baseline_report_only"],
                    }
                try:
                    bak_path = _make_pre_clean_backup(con, bak_dir, expect_uv)
                except Exception as exc:
                    return 2, {"ok": False, "error": f"事前备份失败（零写入退出）：{exc}"}

                prot_before = _protected_counts(con, tables)
                del_wm = del_gc = del_exp = del_empty = 0

                con.execute("BEGIN IMMEDIATE")
                try:
                    if "spaces" in tables:
                        for key in plan["dirty_deletable"]["orphan_mcp_seat_watermark"]["keys"]:
                            del_wm += int(con.execute(
                                "DELETE FROM mcp_seat_watermark WHERE ns=? AND seat_id=?",
                                (key[0], key[1])).rowcount or 0)
                        for key in plan["dirty_deletable"]["orphan_mcp_group_cursor"]["keys"]:
                            del_gc += int(con.execute(
                                "DELETE FROM mcp_group_cursor WHERE ns=? AND room=? AND seat_id=?",
                                (key[0], key[1], key[2])).rowcount or 0)
                    if "events" in tables:
                        del_exp = int(con.execute(
                            "DELETE FROM events WHERE kind='sample' AND at < ?",
                            (cutoff,)).rowcount or 0)
                        rowids = plan["empty_only_rowids"]
                        for i in range(0, len(rowids), 500):
                            chunk = rowids[i:i + 500]
                            ph = ",".join("?" * len(chunk))
                            del_empty += int(con.execute(
                                f"DELETE FROM events WHERE rowid IN ({ph})",
                                chunk).rowcount or 0)
                    con.commit()
                except BaseException:
                    if con.in_transaction:
                        con.rollback()
                    raise

                prot_after = _protected_counts(con, tables)
                if prot_after != prot_before:
                    return 3, {
                        "ok": False,
                        "error": f"保护表行数意外变化！before={prot_before} after={prot_after}",
                        "backup_path": str(bak_path),
                    }

                vacuumed = False
                if vacuum:
                    tmp_vac = src.with_name(
                        f".{src.name}.vacuum.{os.getpid()}.{secrets.token_hex(4)}.tmp")
                    try:
                        tmp_vac.unlink(missing_ok=True)
                    except OSError:
                        pass
                    try:
                        con.execute("VACUUM INTO ?", (str(tmp_vac),))
                        vcon = sqlite3.connect(str(tmp_vac), timeout=5.0)
                        try:
                            v_ic = vcon.execute("PRAGMA integrity_check").fetchall()
                            v_uv = int(vcon.execute("PRAGMA user_version").fetchone()[0])
                            v_prot = _protected_counts(vcon, _table_names(vcon))
                        finally:
                            vcon.close()
                        if v_ic != [("ok",)] or v_uv != int(expect_uv) or v_prot != prot_before:
                            raise RuntimeError(
                                f"VACUUM INTO 双检失败：ic={v_ic[:2]} uv={v_uv} prot={v_prot}")
                        _fsync_file(tmp_vac)
                        con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
                        con.close()
                        con = None
                        os.replace(tmp_vac, src)
                        sidecar_errs: list[str] = []
                        for suffix in ("-wal", "-shm"):
                            side = Path(str(src) + suffix)
                            if side.exists():
                                try:
                                    side.unlink()
                                except OSError as sexc:
                                    sidecar_errs.append(f"{side.name}: {sexc}")
                            if side.exists():
                                sidecar_errs.append(f"{side.name}: 仍残留")
                        if sidecar_errs:
                            return 3, {
                                "ok": False,
                                "error": f"替换后旧 WAL/SHM sidecar 未清：{'; '.join(sidecar_errs)}",
                                "backup_path": str(bak_path),
                            }
                        _chmod_0600(src)
                        vacuumed = True
                    except Exception as exc:
                        try:
                            tmp_vac.unlink(missing_ok=True)
                        except OSError:
                            pass
                        return 3, {
                            "ok": False,
                            "error": f"VACUUM INTO 失败（原库未替换，可查备份）：{exc}",
                            "backup_path": str(bak_path),
                        }
                else:
                    con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
                    con.close()
                    con = None
                    _chmod_0600(src)
            finally:
                if con is not None:
                    try:
                        con.close()
                    except sqlite3.Error:
                        pass

            # 事后独立重开校验（VACUUM INTO 后恢复 journal_mode=WAL）
            vfy = sqlite3.connect(str(src), timeout=2.0)
            try:
                if vacuumed:
                    vfy.execute("PRAGMA journal_mode=WAL").fetchall()
                ck_after = vfy.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                stats_after = _collect_stats(vfy, src)
                if ck_after is None or int(ck_after[0]) != 0:
                    return 3, {
                        "ok": False,
                        "error": f"事后 wal_checkpoint busy!=0：{ck_after}",
                        "backup_path": str(bak_path),
                    }
                if stats_after["integrity"] != "ok" or stats_after["user_version"] != int(expect_uv):
                    return 3, {
                        "ok": False,
                        "error": f"事后校验异常：{stats_after}",
                        "backup_path": str(bak_path),
                    }
            finally:
                vfy.close()

            sha_after = _sha256_file(src)
            stats_before["sha256"] = sha_before
            stats_after["sha256"] = sha_after
            return 0, {
                "ok": True,
                "mode": "apply",
                "db_path": str(src),
                "backup_path": str(bak_path),
                "sample_retention_days": int(sample_retention_days),
                "sample_cutoff": cutoff,
                "vacuumed": vacuumed,
                "deleted": {
                    "orphan_mcp_seat_watermark": del_wm,
                    "orphan_mcp_group_cursor": del_gc,
                    "expired_samples": del_exp,
                    "empty_space_samples": del_empty,
                    "total_rows": del_wm + del_gc + del_exp + del_empty,
                },
                "before": stats_before,
                "after": stats_after,
                "known_baseline_report_only": plan["known_baseline_report_only"],
            }
    except BlockingIOError as exc:
        return 2, {"ok": False, "error": str(exc)}
    except Exception as exc:
        return 3, {"ok": False, "error": f"{type(exc).__name__}: {exc}"}


def _format_human(report: dict) -> str:
    if not report.get("ok"):
        return f"✗ {report.get('error', 'unknown error')}"
    if report.get("mode") == "dry-run":
        st = report["stats"]
        dd = report["dirty_deletable"]
        kb = report["known_baseline_report_only"]
        lines = [
            f"[dry-run] {report['db_path']} (uv={st['user_version']}, integrity={st['integrity']})",
            f"  体积: db={st['db_bytes']} B, wal={st['wal_bytes']} B, pages={st['page_count']}, freelist={st['freelist_count']}",
            f"  待清理(dirty_deletable): 总计 {dd['total_rows']} 行",
            f"    - orphan_mcp_seat_watermark: {dd['orphan_mcp_seat_watermark']['count']}",
            f"    - orphan_mcp_group_cursor:   {dd['orphan_mcp_group_cursor']['count']}",
            f"    - expired_samples(<{report['sample_cutoff']}): {dd['expired_samples']}",
            f"    - empty_space_samples:       {dd['empty_space_samples']}",
            f"  只报不删(known_baseline_report_only):",
            f"    - messages_to_id_none:       {kb['messages_to_id_none']}",
            f"    - messages_to_id_comma:      {kb['messages_to_id_comma']}",
            f"    - space_purge_events_kept:   {kb['space_purge_events_kept']}",
            f"    - dotted_seats_kept:         {kb['dotted_seats_kept']}",
        ]
        for w in report.get("warnings") or []:
            lines.append(f"  ⚠ {w}")
        return "\n".join(lines)
    d = report["deleted"]
    b, a = report["before"], report["after"]
    return "\n".join([
        f"[apply] {report['db_path']} vacuumed={report['vacuumed']}",
        f"  备份: {report['backup_path']}",
        f"  已删: total={d['total_rows']} (wm={d['orphan_mcp_seat_watermark']}, "
        f"gc={d['orphan_mcp_group_cursor']}, exp_sample={d['expired_samples']}, "
        f"empty_sample={d['empty_space_samples']})",
        f"  体积: {b['db_bytes']} -> {a['db_bytes']} B | pages: {b['page_count']} -> {a['page_count']} | "
        f"freelist: {b['freelist_count']} -> {a['freelist_count']}",
        f"  integrity: {a['integrity']} | uv: {a['user_version']}",
    ])


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(
        allow_abbrev=False,
        description="archive.db 离线脏数据清理工具（默认 --dry-run 副本只读零触原库）")
    ap.add_argument("--db", required=True, help="archive.db 路径")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", default=True,
                      help="只读副本演练报告（默认）")
    mode.add_argument("--apply", action="store_true", default=False,
                      help="执行清理（必须同时传 --offline）")
    ap.add_argument("--offline", action="store_true",
                    help="显式确认服务已停服、库处于离线态（--apply 必填）")
    ap.add_argument("--vacuum", action="store_true",
                    help="清理后以 VACUUM INTO 原子压实（仅与 --apply 同用）")
    ap.add_argument("--sample-retention-days", type=int, default=30,
                    help="events(kind='sample') 保留天数（1..365，默认 30）")
    ap.add_argument("--expect-uv", type=int, default=3,
                    help="期望 PRAGMA user_version（默认 3）")
    ap.add_argument("--backup-dir", default=None,
                    help="事前备份目录（默认与 --db 同目录）")
    ap.add_argument("--now", default=None, help="可选参考时间 ISO（测试用）")
    ap.add_argument("--json", action="store_true", help="以 JSON 格式输出报告")
    args = ap.parse_args(argv)

    if not (1 <= args.sample_retention_days <= 365):
        msg = "--sample-retention-days 须在 1..365 范围内"
        print(json.dumps({"ok": False, "error": msg}, ensure_ascii=False)
              if args.json else f"✗ {msg}", file=sys.stderr if not args.json else sys.stdout)
        return 2
    if args.vacuum and not args.apply:
        msg = "--vacuum 仅允许与 --apply 同用"
        print(json.dumps({"ok": False, "error": msg}, ensure_ascii=False)
              if args.json else f"✗ {msg}", file=sys.stderr if not args.json else sys.stdout)
        return 2
    if args.apply:
        rc, report = apply_clean(
            Path(args.db),
            offline=bool(args.offline),
            vacuum=bool(args.vacuum),
            sample_retention_days=args.sample_retention_days,
            expect_uv=args.expect_uv,
            backup_dir=Path(args.backup_dir) if args.backup_dir else None,
            ref_now=args.now,
        )
    else:
        rc, report = dry_run_clean(
            Path(args.db),
            sample_retention_days=args.sample_retention_days,
            expect_uv=args.expect_uv,
            ref_now=args.now,
        )
    if args.json:
        print(json.dumps(report, ensure_ascii=False))
    else:
        out = sys.stdout if rc == 0 else sys.stderr
        print(_format_human(report), file=out)
    return rc


__all__ = [
    "apply_clean",
    "dry_run_clean",
    "main",
    "run_prune_daily",
    "sample_spaces",
]

if __name__ == "__main__":
    raise SystemExit(main())
