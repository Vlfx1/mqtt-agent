"""批69 T2：矩阵/单测隔离底座（冻结接口，供 T3 消费）。

导出：
  · env_patch(**overrides)          保存/覆盖/删空还原 os.environ（None=删除键）
  · run_node_tests(files, ...)      私有 temp + 跨进程文件槽位闸门 + TAP 数值解析
  · assert_env_clean(before, label) 环境变量快照 diff 校验
  · begin_run_temp()/finish_run_temp(ctx, keep=False)
                                    selftest_matrix 运行级私有 temp 根与零残留尾检
"""
from __future__ import annotations

import contextlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

_SLOT_LOCK_NAME = "slot-{}.lock"
_TAP_NUM_RE = {
    "pass": re.compile(r"^#\s+pass\s+(\d+)\s*$", re.M),
    "fail": re.compile(r"^#\s+fail\s+(\d+)\s*$", re.M),
    "skip": re.compile(r"^#\s+skipped\s+(\d+)\s*$", re.M),
    "tests": re.compile(r"^#\s+tests\s+(\d+)\s*$", re.M),
}


@contextlib.contextmanager
def env_patch(**overrides):
    """临时覆盖 os.environ；退出时精确还原（原本不存在则删除）。"""
    saved = {k: os.environ.get(k) for k in overrides}
    missing = {k for k, v in saved.items() if v is None}
    try:
        for key, val in overrides.items():
            if val is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = str(val)
        yield
    finally:
        for key, val in saved.items():
            if key in missing:
                os.environ.pop(key, None)
            else:
                os.environ[key] = val


def assert_env_clean(before: dict[str, str], label: str = "") -> None:
    """断言当前 os.environ 与快照完全一致；泄漏即 AssertionError（点名键）。"""
    now = dict(os.environ)
    if now == before:
        return
    changed = sorted(k for k in set(before) | set(now)
                     if before.get(k) != now.get(k))
    detail = "；".join(f"{k}: {before.get(k)!r} -> {now.get(k)!r}"
                      for k in changed[:12])
    suffix = f"（{label}）" if label else ""
    raise AssertionError(f"环境变量泄漏{suffix}：{detail}")


def snapshot_env() -> dict[str, str]:
    """当前环境变量快照（配 assert_env_clean 使用）。"""
    return dict(os.environ)


def _lock_file(fh) -> bool:
    """非阻塞独占文件锁（Windows msvcrt / POSIX fcntl）；成功 True。"""
    try:
        fh.seek(0)
        if fh.read(1) == b"":
            fh.write(b"0")
            fh.flush()
        # 无条件回到 offset 0：msvcrt.locking 锁当前位置起 1 字节，非空文件
        # read(1) 后指针停在 1，会与另一持锁进程错位。
        fh.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def _unlock_file(fh) -> None:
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


def _slot_dir() -> Path:
    """跨进程槽位目录：显式 MATRIX_NODE_SLOT_DIR 或用户目录（不污染 %TEMP%）。"""
    raw = os.environ.get("MATRIX_NODE_SLOT_DIR")
    if raw:
        return Path(raw)
    try:
        home = Path(os.environ.get("USERPROFILE") or os.environ.get("HOME")
                    or str(Path.home()))
    except RuntimeError:
        home = Path(tempfile.gettempdir())
    return home / ".mqtt-agent" / "matrix-node-slots"


class _NodeSlotGate:
    """跨进程文件槽位闸门：整机同时只允许 N 个 node --test 进程。"""

    def __init__(self, slots: int | None = None):
        raw = slots if slots is not None else os.environ.get("MATRIX_NODE_SLOTS")
        try:
            self.slots = max(1, int(raw)) if raw not in (None, "") else 2
        except ValueError:
            self.slots = 2
        self.dir = _slot_dir()
        self.dir.mkdir(parents=True, exist_ok=True)
        self._fh = None

    def acquire(self, timeout: float) -> None:
        deadline = time.monotonic() + max(1.0, timeout)
        while True:
            for idx in range(self.slots):
                path = self.dir / _SLOT_LOCK_NAME.format(idx)
                try:
                    fh = open(path, "a+b")
                except OSError:
                    continue
                if _lock_file(fh):
                    self._fh = fh
                    return
                try:
                    fh.close()
                except OSError:
                    pass
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"node 测试槽位闸门等待超时（slots={self.slots}, dir={self.dir}）")
            time.sleep(0.05)

    def release(self) -> None:
        fh, self._fh = self._fh, None
        if fh is None:
            return
        try:
            _unlock_file(fh)
        finally:
            try:
                fh.close()
            except OSError:
                pass


def _rmtree_verified(path: Path, attempts: int = 5, delay: float = 0.1) -> bool:
    """尽力删除目录并显式复核不存在（短重试吸收 Windows 句柄暂态）。"""
    for idx in range(max(1, attempts)):
        if not path.exists():
            return True
        shutil.rmtree(path, ignore_errors=True)
        if not path.exists():
            return True
        if idx + 1 < attempts:
            time.sleep(delay)
    return not path.exists()


def _parse_tap(output: str) -> dict[str, int]:
    """解析 node --test --test-reporter=tap 汇总计数（缺项回落 ok/not ok 计数）。"""
    stats: dict[str, int] = {}
    for key, rx in _TAP_NUM_RE.items():
        found = rx.findall(output)
        if found:
            stats[key] = int(found[-1])
    if "pass" not in stats or "fail" not in stats:
        lines = output.splitlines()
        ok_lines = [ln for ln in lines if ln.startswith("ok ")]
        skipped = [ln for ln in ok_lines
                   if "# SKIP" in ln.upper() or "# TODO" in ln.upper()]
        bad = sum(1 for ln in lines if ln.startswith("not ok "))
        stats.setdefault("pass", max(0, len(ok_lines) - len(skipped)))
        stats.setdefault("fail", bad)
        stats.setdefault("skip", len(skipped))
    stats.setdefault("skip", 0)
    stats.setdefault("tests", stats.get("pass", 0) + stats.get("fail", 0)
                     + stats.get("skip", 0))
    return stats


def run_node_tests(files, *, env=None, concurrency: int = 2,
                   timeout: float = 120.0, min_pass: int = 1,
                   extra_env: dict | None = None) -> tuple[int, str, dict]:
    """在私有 temp 子目录运行 node --test，TAP 数值硬断言 fail==0 且 pass>=min_pass。

    返回 (rc, 合并输出, stats)；stats 含 pass/fail/skip/tests/returncode/leftover。
    rc=0 仅当进程退出 0、fail==0、pass>=min_pass 且私有 temp 无残留。
    """
    node = shutil.which("node")
    if not node:
        raise RuntimeError("未找到 node 可执行文件")
    paths = [str(Path(f).resolve()) for f in files]
    if env is not None and getattr(env, "subenv", None):
        base_env = dict(env.subenv)
    else:
        base_env = dict(os.environ)
    if extra_env:
        for key, val in extra_env.items():
            if val is None:
                base_env.pop(key, None)
            else:
                base_env[key] = str(val)
    priv = Path(tempfile.mkdtemp(prefix="node-test-"))
    gate = _NodeSlotGate()
    out = ""
    stats: dict = {}
    rc = 1
    try:
        for key in ("TEMP", "TMP", "TMPDIR"):
            base_env[key] = str(priv)
        gate.acquire(timeout=max(30.0, float(timeout)))
        try:
            cmd = [node, "--test", f"--test-concurrency={int(concurrency)}",
                   "--test-reporter=tap", *paths]
            try:
                proc = subprocess.run(
                    cmd, capture_output=True, text=True, encoding="utf-8",
                    errors="replace", timeout=timeout, cwd=str(priv), env=base_env)
                out = (proc.stdout or "") + (proc.stderr or "")
                stats = _parse_tap(out)
                stats["returncode"] = proc.returncode
                ok = (proc.returncode == 0 and stats.get("fail", 0) == 0
                      and stats.get("pass", 0) >= int(min_pass))
                rc = 0 if ok else (proc.returncode or 1)
            except subprocess.TimeoutExpired as exc:
                raw_out = exc.stdout or exc.stderr or ""
                if isinstance(raw_out, bytes):
                    raw_out = raw_out.decode("utf-8", "replace")
                out = str(raw_out) + f"\n✗ node 测试超时（>{timeout}s）\n"
                stats = _parse_tap(out)
                stats["returncode"] = 124
                rc = 124
        finally:
            gate.release()
    finally:
        leftover = sorted(p.name for p in priv.iterdir()) if priv.is_dir() else []
        clean = _rmtree_verified(priv)
        if not clean and priv.is_dir():
            leftover = sorted(set(leftover) | {p.name for p in priv.iterdir()})
        stats["leftover"] = leftover
        if leftover:
            out += f"\n✗ node 私有 temp 残留：{leftover[:8]}\n"
            rc = rc or 1
        if not clean:
            out += f"\n✗ node 私有 temp 清理失败：{priv}\n"
            rc = rc or 1
    return rc, out, stats


# ---------------------------------------------------------------- run 级私有 temp

_RUN_ENV_KEYS = ("TEMP", "TMP", "TMPDIR", "MATRIX_RUN_ID",
                 "MATRIX_RUN_TEMP", "MATRIX_NODE_SLOT_DIR")


def begin_run_temp() -> dict:
    """selftest_matrix 进程级私有 temp 根：最早处改 TEMP/TMP/TMPDIR 并清缓存。"""
    prev = {k: os.environ.get(k) for k in _RUN_ENV_KEYS}
    slot_dir = _slot_dir()
    slot_dir.mkdir(parents=True, exist_ok=True)
    # 极短前缀（Windows MAX_PATH 260 字符下多层嵌套留足余量）。
    root = Path(tempfile.mkdtemp(prefix="r"))
    run_id = root.name[1:] or uuid.uuid4().hex[:6]
    for key in ("TEMP", "TMP", "TMPDIR"):
        os.environ[key] = str(root)
    os.environ["MATRIX_RUN_ID"] = run_id
    os.environ["MATRIX_RUN_TEMP"] = str(root)
    os.environ["MATRIX_NODE_SLOT_DIR"] = str(slot_dir)
    tempfile.tempdir = None
    return {"root": root, "run_id": run_id, "prev": prev}


def finish_run_temp(ctx: dict, keep: bool = False) -> int:
    """检查本次 run 私有 temp 根零残留并清理；恢复环境变量（rc=1 表示残留）。"""
    root = Path(ctx["root"])
    prev = ctx.get("prev") or {}
    residual: list[str] = []
    for attempt in range(5):
        residual = sorted(p.name for p in root.iterdir()) if root.is_dir() else []
        if not residual:
            break
        if attempt < 4:
            time.sleep(0.2)
    rc = 0
    if residual and not keep:
        print(f"✗ 私有 temp 根残留 {len(residual)} 项"
              f"（run {ctx.get('run_id')}）：{residual[:8]}", file=sys.stderr)
        rc = 1
    if not keep:
        if not _rmtree_verified(root):
            print(f"✗ 私有 temp 根清理失败（仍存在）：{root}", file=sys.stderr)
            rc = 1
    for key, val in prev.items():
        if val is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = val
    tempfile.tempdir = None
    return rc


def test_slot_gate_mutual_exclusion(tmp_path=None):
    """红锚：slots=1 时第二进程抢同一 slot 必须 BLOCKED（Windows 锁偏移回归）。"""
    cleanup = tmp_path is None
    base = Path(tmp_path) if tmp_path is not None else Path(
        tempfile.mkdtemp(prefix="slot-gate-test-"))
    slot_dir = base / "slots"
    slot_dir.mkdir(parents=True, exist_ok=True)
    tests_dir = str(Path(__file__).resolve().parents[1])
    lines = [
        "import sys",
        f"sys.path.insert(0, {tests_dir!r})",
        "from matrix.test_isolation import _NodeSlotGate",
        "g = _NodeSlotGate()",
        "try:",
        "    g.acquire(0.6)",
        "    g.release()",
        "    print('ACQUIRED')",
        "except TimeoutError:",
        "    print('BLOCKED')",
    ]
    child_code = chr(10).join(lines)
    env = dict(os.environ, MATRIX_NODE_SLOTS="1",
               MATRIX_NODE_SLOT_DIR=str(slot_dir))
    try:
        with env_patch(MATRIX_NODE_SLOTS="1",
                       MATRIX_NODE_SLOT_DIR=str(slot_dir)):
            gate = _NodeSlotGate()
            gate.acquire(timeout=2.0)
            try:
                r1 = subprocess.run([sys.executable, "-c", child_code],
                                    capture_output=True, text=True, env=env,
                                    timeout=20)
                assert r1.returncode == 0 and "BLOCKED" in r1.stdout, (
                    f"slots=1 第二进程未阻塞：rc={r1.returncode} "
                    f"out={r1.stdout!r} err={r1.stderr!r}")
            finally:
                gate.release()
            r2 = subprocess.run([sys.executable, "-c", child_code],
                                capture_output=True, text=True, env=env,
                                timeout=20)
            assert r2.returncode == 0 and "ACQUIRED" in r2.stdout, (
                f"释放后应可获取：rc={r2.returncode} "
                f"out={r2.stdout!r} err={r2.stderr!r}")
    finally:
        if cleanup:
            _rmtree_verified(base)
