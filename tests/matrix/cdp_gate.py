"""跨 worker CDP 浏览器并发闸门（批52 T3；OS 文件锁，零自动重试）。"""
from __future__ import annotations

import os
import time
from contextlib import contextmanager
from pathlib import Path

DEFAULT_CDP_MAX_CONCURRENCY = 2


def _max_concurrency() -> int:
    raw = os.environ.get("MATRIX_CDP_MAX_CONCURRENCY")
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return DEFAULT_CDP_MAX_CONCURRENCY
    return max(1, value)


def _try_lock(path: Path) -> int | None:
    try:
        fd = os.open(str(path), os.O_RDWR | os.O_CREAT, 0o600)
    except OSError:
        return None
    try:
        if os.fstat(fd).st_size == 0:
            os.write(fd, b"\0")
        if os.name == "nt":
            import msvcrt
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return fd
    except OSError:
        try:
            os.close(fd)
        except OSError:
            pass
        return None


def _unlock(fd: int) -> None:
    try:
        if os.name == "nt":
            import msvcrt
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


@contextmanager
def cdp_browser_slot(label: str = "", timeout_s: float = 420.0):
    """抢占一个 OS 级 CDP 槽位；未设置 MATRIX_CDP_GATE_DIR 时零开销直通。"""
    gate_dir_raw = os.environ.get("MATRIX_CDP_GATE_DIR", "").strip()
    if not gate_dir_raw:
        yield {"enabled": False}
        return
    gate_dir = Path(gate_dir_raw)
    limit = _max_concurrency()
    gate_dir.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + max(0.0, float(timeout_s))
    fd = None
    slot = -1
    while fd is None:
        for i in range(limit):
            fd = _try_lock(gate_dir / f"slot-{i}")
            if fd is not None:
                slot = i
                break
        if fd is not None:
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"CDP 浏览器并发槽位等待超时：{timeout_s:g}s（label={label!r}, "
                f"limit={limit}, dir={gate_dir}）")
        time.sleep(min(0.1, max(0.01, deadline - time.monotonic())))
    try:
        yield {
            "enabled": True, "slot": slot,
            "path": str(gate_dir / f"slot-{slot}"),
            "limit": limit, "label": label,
        }
    finally:
        _unlock(fd)
