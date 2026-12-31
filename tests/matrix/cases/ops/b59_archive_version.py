"""b59-archive-version：批59 T1 `archive.db` user_version 门（含仅 WAL 内高版本拒启）与 `rebuild.sh` 安全升级验收格（V-6-1）。
Archive 走真实 SQLite 文件以 sha256/mtime/目录文件集证明零写；rebuild.sh 在独立 git 仓库 +
stub docker + HTTP health 沙箱以 `updater.py` 原样 argv 真实执行（含 `.env` 漂移恢复实跑 tag）。
"""
from __future__ import annotations

import contextlib, hashlib, inspect, json, os, re, shutil, socket, sqlite3, stat
import subprocess, sys, tarfile, tempfile, threading, time, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import expect  # noqa: E402
from matrix.db_seed import raw_sql  # noqa: E402
from matrix.paths import APP_DIR, REPO_ROOT  # noqa: E402
from matrix.cases.ops.b59_archive_helpers import _leg_rebuild  # noqa: E402


def _msys(p: Path) -> str:
    s = p.resolve().as_posix()
    if re.match(r"^[A-Za-z]:/", s):
        return "/" + s[0].lower() + s[2:]
    return s


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _ro_snap(db_path: Path):
    """零副作用逻辑快照（mode=ro&immutable=1 不创建/改动 -wal/-shm）。"""
    ro = sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        uv = int(ro.execute("PRAGMA user_version").fetchone()[0])
        sv = int(ro.execute("PRAGMA schema_version").fetchone()[0])
        master = ro.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name").fetchall()
        tables = sorted(r[1] for r in master if r[0] == "table")
        rows = {}
        for t in tables:
            if t.startswith("sqlite_"):
                continue
            try:
                rows[t] = ro.execute(f'SELECT * FROM "{t}" ORDER BY rowid').fetchall()
            except sqlite3.Error:
                rows[t] = "<non-readable>"
        return uv, sv, master, rows
    finally:
        ro.close()


def _dir_files(root: Path, prefix: str) -> dict:
    out = {}
    for p in sorted(root.iterdir()):
        if p.is_file() and p.name.startswith(prefix):
            st = p.stat()
            out[p.name] = (hashlib.sha256(p.read_bytes()).hexdigest(), st.st_mtime_ns, st.st_size)
    return out


def _check_integrity_and_rows(db_file: Path) -> None:
    con = sqlite3.connect(db_file.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        ic = con.execute("PRAGMA integrity_check").fetchall()
        expect(ic == [("ok",)], f"快照库 integrity_check 非 ok：{db_file} -> {ic}")
        cnt = con.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetchone()[0]
        expect(cnt > 0, f"快照库无表（非有效业务库）：{db_file}")
    finally:
        con.close()


# ───────────────────────────────────────────── V-6-1①：Archive user_version


def _runtime_err(fn) -> str:
    try:
        a = fn()
        a.close()
    except RuntimeError as exc:
        return str(exc)
    except Exception as exc:  # noqa: BLE001
        raise AssertionError(f"期望 RuntimeError 拒启，实抛 {type(exc).__name__}: {exc}") from exc
    raise AssertionError("Archive 未抛 RuntimeError 拒启高版本库")


def _uv_hdr(db_path: Path) -> int:
    """直接读 SQLite 文件头 60..63 字节（纯文件读，绝不触发 SQLite 打开/WAL 动作）。"""
    return int.from_bytes(db_path.read_bytes()[60:64], "big")


@contextlib.contextmanager
def _isolated_process_temp(tmp_dir: Path):
    """把 tempfile.gettempdir() 与 TEMP/TMP/TMPDIR 临时切到私有目录（退出全还原）。"""
    proc_temp = Path(tmp_dir) / "temp"
    proc_temp.mkdir(parents=True, exist_ok=True)
    saved = {k: os.environ.get(k) for k in ("TEMP", "TMP", "TMPDIR")}
    old_cached = tempfile.tempdir
    try:
        for k in ("TEMP", "TMP", "TMPDIR"):
            os.environ[k] = str(proc_temp)
        tempfile.tempdir = None
        yield proc_temp
    finally:
        tempfile.tempdir = old_cached
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def _leg_archive_uv(root: Path) -> None:
    sys.path.insert(0, str(APP_DIR)) if str(APP_DIR) not in sys.path else None
    import webui_archive as wa
    cur = wa.CURRENT_SCHEMA_VERSION
    expect(isinstance(cur, int) and cur >= 1, f"CURRENT_SCHEMA_VERSION 应为正整数：{cur!r}")

    # ① 新库初始化 user_version == cur，busy_timeout=5000，WAL；close 幂等 / 上下文管理
    fresh = root / "fresh-archive.db"
    a = wa.Archive(fresh)
    try:
        expect(int(a.db.execute("PRAGMA user_version").fetchone()[0]) == cur, f"新 Archive 库 user_version != {cur}")
        expect(int(a.db.execute("PRAGMA busy_timeout").fetchone()[0]) == 300, "Archive 生产默认 busy_timeout != 300")
        expect(a.add_message({"id": "fresh-1", "from": "x", "to": "y", "body": "b", "ts": "t"},
                             ns="ns", topic="ns/t", direction="in") is True, "新库首插应 True")
    finally:
        a.close()
        a.close()
    with wa.Archive(fresh) as a2:
        expect(int(a2.db.execute("PRAGMA user_version").fetchone()[0]) == cur, f"重开 user_version != {cur}")

    # legacy user_version=0 带存量数据无损迁移到 cur 且数据保留
    leg = root / "legacy0.db"
    la = wa.Archive(leg)
    la.add_message({"id": "keep-legacy-1", "from": "u", "to": "v", "body": "legacy-body-保留", "ts": "2026-12-01"}, ns="nsL", topic="nsL/t", direction="in")
    la.close()
    con = sqlite3.connect(str(leg))
    con.execute("PRAGMA user_version = 0")
    con.commit()
    con.close()
    expect(_ro_snap(leg)[0] == 0, "夹具 user_version 未置 0")
    la2 = wa.Archive(leg)
    try:
        expect(int(la2.db.execute("PRAGMA user_version").fetchone()[0]) == cur, f"legacy 0 迁移后未置 {cur}")
        row = la2.db.execute("SELECT body FROM messages WHERE msg_id='keep-legacy-1'").fetchone()
        expect(row == ("legacy-body-保留",), f"legacy 迁移丢存量行：{row}")
    finally:
        la2.close()

    # 999 拒启（无预置 WAL）：目录文件集/sha256/mtime/PRAGMA schema_version/表清单/DDL/数据零变化
    hi = root / "hi999.db"
    ha = wa.Archive(hi)
    ha.add_message({"id": "hi-row", "from": "u", "to": "v", "body": "999-body", "ts": "t"}, ns="ns", topic="ns/t", direction="in")
    ha.close()
    con = sqlite3.connect(str(hi))
    con.execute("PRAGMA user_version = 999")
    con.commit()
    con.close()
    before_files = _dir_files(root, hi.name)
    before_dir_names = {p.name for p in root.iterdir()}
    before_snap = _ro_snap(hi)
    msg999 = _runtime_err(lambda: wa.Archive(hi))
    expect("999" in msg999 and str(cur) in msg999 and "CURRENT_SCHEMA_VERSION" in msg999,
           f"999 拒启异常文案未含当前库版本/代码上限/处置信息：{msg999}")
    expect(_dir_files(root, hi.name) == before_files,
           "999 拒启改动了 .db 字节/mtime 或创建/改写了 -wal/-shm 文件")
    expect({p.name for p in root.iterdir()} == before_dir_names, "999 拒启改变了目录文件清单")
    expect(_ro_snap(hi) == before_snap, "999 拒启改动了 user_version/schema_version/表 DDL/数据")

    # 999 拒启（预置活跃 WAL + 持有打开连接）：WAL 与 shm 存在且零字节/mtime 改动
    hiw = root / "hi999-wal.db"
    hw = wa.Archive(hiw)
    hw.add_message({"id": "w0", "from": "u", "to": "v", "body": "base", "ts": "t"},
                   ns="ns", topic="ns/t", direction="in")
    holder = sqlite3.connect(str(hiw), timeout=5.0)
    holder.execute("PRAGMA journal_mode=WAL")
    raw_sql(holder, "INSERT OR IGNORE INTO messages (msg_id,ns,topic,direction,from_id,to_id,body,ts) VALUES ('w1','ns','ns/t','in','u','v','in-wal','t')", reason="wal-uv-probe")
    hw.close()   # holder 仍持有连接 ⇒ -wal/-shm 保持在场
    try:
        holder.execute("PRAGMA user_version = 999")
        # 注意 user_version 写入会进 WAL；先 checkpoint 进主库再补一笔业务写进 WAL
        holder.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        raw_sql(holder, "INSERT OR IGNORE INTO messages (msg_id,ns,topic,direction,from_id,to_id,body,ts) VALUES ('w2','ns','ns/t','in','u','v','post-cp','t')", reason="wal-uv-probe")
        wal_files = {p.name for p in root.iterdir() if p.name.startswith(hiw.name)}
        expect(hiw.name + "-wal" in wal_files, "预置 WAL 夹具未生成 -wal 文件")
        bw = _dir_files(root, hiw.name)
        snap_w = _ro_snap(hiw)
        msg_w = _runtime_err(lambda: wa.Archive(hiw))
        expect("999" in msg_w, f"WAL 形态 999 拒启文案异常：{msg_w}")
        expect(_dir_files(root, hiw.name) == bw,
               "有活跃 WAL 时 999 拒启改动了 -wal/-shm/.db 字节或 mtime（违反 WAL 零变化）")
        expect({p.name for p in root.iterdir() if p.name.startswith(hiw.name)} == wal_files,
               "有活跃 WAL 时 999 拒启增删了库相关文件")
        expect(_ro_snap(hiw) == snap_w, "有活跃 WAL 时 999 拒启后逻辑内容/schema_version 变化")
    finally:
        holder.close()
    # 关闭后数据完好可读，且仍保持 999（不被低版本代码打开改写）
    after_w = _ro_snap(hiw)
    expect(after_w[0] == 999 and after_w[3].get("messages") is not None, "WAL 库数据在拒启后受损")

    # 结构顺序核验：__init__ 首条 SQL 为 user_version 且早于 journal_mode=WAL 与任何 CREATE TABLE
    src = inspect.getsource(wa.Archive.__init__)
    i_uv = src.index('self.db.execute("PRAGMA user_version")')
    expect(i_uv < src.index("PRAGMA journal_mode=WAL") and i_uv < src.index("CORE_V2_DDL"),
           "Archive.__init__ 中 user_version 检查未早于 WAL 与 DDL")
    stamp_src = inspect.getsource(wa.Archive._stamp_schema_version)
    expect("BEGIN IMMEDIATE" in stamp_src and "PRAGMA user_version =" in stamp_src,
           "user_version 写戳未在 BEGIN IMMEDIATE 事务内")
    expect(isinstance(wa.CURRENT_SCHEMA_VERSION, int) and wa.CURRENT_SCHEMA_VERSION >= 3
           and _ro_snap(fresh)[0] == wa.CURRENT_SCHEMA_VERSION,
           f"user_version 门上限/新库落戳行为不符：cur={wa.CURRENT_SCHEMA_VERSION!r} uv={_ro_snap(fresh)[0]}")
    expect("immutable=1" not in inspect.getsource(wa._probe_user_version),
           "_probe_user_version 仍用 immutable=1（会漏读仅存在于未 checkpoint WAL 内的高版本号）")
    _leg_wal_only_uv2(root)


def _leg_wal_only_uv2(root: Path) -> None:
    """P1-1 专项：user_version=cur+1 仅在未 checkpoint 的 -wal 帧里（主库头仍是 cur）拒启且原件零变化。"""
    import webui_archive as wa
    cur = wa.CURRENT_SCHEMA_VERSION
    expect(isinstance(cur, int) and cur >= 1, f"CURRENT_SCHEMA_VERSION 应为正整数：{cur!r}")
    nxt = cur + 1
    ins_sql = ("INSERT OR IGNORE INTO messages (msg_id, ns, topic, direction, from_id, to_id, body, ts)"
               " VALUES ('wal-only-r','ns','ns/t','in','u','v','wal-only','t')")

    def probe_left(proc_temp: Path) -> int:
        return len(list(proc_temp.glob("b59-uv-probe-*")))

    # 形态 A：活跃 writer 持有未 checkpoint -wal 与 -shm
    pa = root / "uv2-live-wal.db"
    wa.Archive(pa).close()
    base_c = sqlite3.connect(str(pa))
    base_c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    base_c.close()
    expect(_uv_hdr(pa) == cur, f"夹具 A 主库头 user_version 应 {cur}（实得 {_uv_hdr(pa)}）")
    w = sqlite3.connect(str(pa), timeout=5.0, isolation_level=None)
    try:
        w.setconfig(sqlite3.SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, True)
        w.execute("PRAGMA wal_autocheckpoint=0")
        w.execute("BEGIN IMMEDIATE")
        w.execute(f"PRAGMA user_version = {nxt}")
        w.execute(ins_sql)
        w.execute("COMMIT")
        expect(_uv_hdr(pa) == cur and int(w.execute("PRAGMA user_version").fetchone()[0]) == nxt,
               f"夹具 A 未满足「仅 WAL 内 uv={nxt}」前提：hdr={_uv_hdr(pa)}")
        b_files, b_names = _dir_files(root, pa.name), {p.name for p in root.iterdir()}
        with _isolated_process_temp(root.parent / f"proc-temp-{uuid.uuid4().hex[:6]}") as proc_temp:
            b_probe = probe_left(proc_temp)
            msg = _runtime_err(lambda: wa.Archive(pa))
            probe_after = probe_left(proc_temp)
        expect(f"user_version={nxt}" in msg and f"CURRENT_SCHEMA_VERSION={cur}" in msg, f"未读出 WAL 内 uv={nxt}：{msg}")
        expect(_dir_files(root, pa.name) == b_files and {p.name for p in root.iterdir()} == b_names,
               "拒启改动了原 .db/-wal/-shm 字节或 mtime，或增删了目录文件")
        expect(probe_after == b_probe, "探针临时副本目录未清理（残留泄漏）")
        expect(int(w.execute("PRAGMA user_version").fetchone()[0]) == nxt, "拒启后原 writer 上 uv 变化")
    finally:
        w.close()

    # 形态 B：无 -shm 的孤儿 WAL（拷 .db + -wal，目录里严禁新建 -shm）
    src = root / "uv2-src-for-orphan.db"
    wa.Archive(src).close()
    bc2 = sqlite3.connect(str(src))
    bc2.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    bc2.close()
    w2 = sqlite3.connect(str(src), timeout=5.0, isolation_level=None)
    try:
        w2.setconfig(sqlite3.SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, True)
        w2.execute("PRAGMA wal_autocheckpoint=0")
        w2.execute("BEGIN IMMEDIATE")
        w2.execute(f"PRAGMA user_version = {nxt}")
        w2.execute(ins_sql)
        w2.execute("COMMIT")
        orphan = root / "orphan-uv2"
        orphan.mkdir()
        odb = orphan / "a.db"
        shutil.copyfile(src, odb)
        shutil.copyfile(Path(str(src) + "-wal"), Path(str(odb) + "-wal"))
        expect(_uv_hdr(odb) == cur and not Path(str(odb) + "-shm").exists(), "夹具 B 前提异常")
        snap0 = {q.name: (q.read_bytes(), q.stat().st_mtime_ns) for q in orphan.iterdir()}
        with _isolated_process_temp(root.parent / f"proc-temp-{uuid.uuid4().hex[:6]}") as proc_temp:
            b_probe2 = probe_left(proc_temp)
            msg2 = _runtime_err(lambda: wa.Archive(odb))
            probe_after2 = probe_left(proc_temp)
        expect(f"user_version={nxt}" in msg2, f"孤儿 WAL 内 uv={nxt} 未读出：{msg2}")
        snap1 = {q.name: (q.read_bytes(), q.stat().st_mtime_ns) for q in orphan.iterdir()}
        expect(snap0 == snap1, "孤儿 WAL 拒启新建了 -shm 或改动了 .db/-wal 字节与 mtime")
        expect(probe_after2 == b_probe2, "孤儿 WAL 形态探针临时副本目录未清理（残留泄漏）")
    finally:
        w2.close()


def case_b59_archive_version(env) -> None:
    """矩阵入口：V-6-1（Archive user_version 与 rebuild.sh 跨 major/快照恢复，纯本地回环不依赖 broker）。"""
    root = Path(env.tmp) / f"b59-arch-ver-{uuid.uuid4().hex[:8]}"
    root.mkdir(parents=True, exist_ok=True)
    try:
        print("[b59-archive-version] V-6-1① Archive user_version 初始化/迁移/999 零写拒启 ...")
        with _isolated_process_temp(root / f"proc-temp-{uuid.uuid4().hex[:6]}"):
            _leg_archive_uv(root / "archive-uv")
        print("[b59-archive-version] V-6-1②③ rebuild.sh 跨 major 门与快照/恢复真实 bash 沙箱 ...")
        _leg_rebuild(env, root / "rebuild-sb")
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    from matrix.env import Env
    _env = Env(_free_port(), sys.executable)
    try:
        case_b59_archive_version(_env)
        print("[b59-archive-version] PASS")
    finally:
        _fails = _env.cleanup()
        if _fails:
            raise RuntimeError(f"Env.cleanup 清理残留失败：{_fails}")
        if _env.tmp.exists():
            raise RuntimeError(f"Env.tmp 未删除：{_env.tmp}")
