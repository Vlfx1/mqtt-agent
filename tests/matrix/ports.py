"""端口取号：消费 MATRIX_PORT_WINDOW 逐口 probe，避让 Windows 保留端口 10013/10048。"""
from __future__ import annotations

import errno
import os
import socket

# Windows：10013=WSAEACCES（被 Hyper-V/WinNAT 排除段占用）、10048=WSAEADDRINUSE。
_WIN_BIND_RETRY = {10013, 10048}
_RETRY_ERRNO = {errno.EADDRINUSE, errno.EACCES}
_NO_WINDOW_RETRIES = 8


def _parse_window(raw: str) -> tuple[int, int]:
    """解析 `MATRIX_PORT_WINDOW=lo-hi`；非法即 RuntimeError（worker 环境故障）。"""
    text = str(raw or "").strip()
    sep = "-" if "-" in text else (":" if ":" in text else None)
    if sep is None:
        raise RuntimeError(
            f"MATRIX_PORT_WINDOW 非法（{raw!r}）：须为 lo-hi（worker 环境故障）")
    lo_s, _, hi_s = text.partition(sep)
    try:
        lo, hi = int(lo_s), int(hi_s)
    except ValueError as exc:
        raise RuntimeError(
            f"MATRIX_PORT_WINDOW 非法（{raw!r}）：lo/hi 非整数（worker 环境故障）") from exc
    if not (1 <= lo <= hi <= 65535):
        raise RuntimeError(
            f"MATRIX_PORT_WINDOW 越界（{raw!r}）：须 1<=lo<=hi<=65535（worker 环境故障）")
    return lo, hi


def _try_bind(port: int) -> bool:
    """端口可绑定性探测（双宿主：127.0.0.1 与 0.0.0.0 都必须可绑）。

    ⚠️ Windows 实测（批27 T0 实锤）：两条 bind 各自都有盲区——
      · 别人已绑 `0.0.0.0:port` 时，`bind("127.0.0.1", port)` **仍会成功**；
      · 别人已绑 `127.0.0.1:port` 时，`bind("0.0.0.0", port)` **仍会成功**。
    ⇒ 只探一边会把已占端口判成空闲（a6a 双态格实测：嵌套 broker 绑 0.0.0.0
    与 webui 绑 127.0.0.1 撞同口，MQTT 首包被 HTTP 抢走）。必须两宿主都
    bind 成功才算空闲；10013/10048 返回 False（词与窗口换下一口）。
    """
    for host in ("127.0.0.1", "0.0.0.0"):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.bind((host, port))
        except OSError as exc:
            if getattr(exc, "winerror", None) in _WIN_BIND_RETRY or exc.errno in _RETRY_ERRNO:
                return False
            raise
        finally:
            s.close()
    return True


def _free_port() -> int:
    """取一个当前空闲的本地端口（给 e2e 子进程用，避免与主 broker 抢端口）。

    批27 T0（V-2-3）治本：
      · 有 `MATRIX_PORT_WINDOW=lo-hi`（supervisor 为每个 worker 分配的 100 口窗口）
        ⇒ 在窗口内**逐口 probe**，10013/10048 换下一口，耗尽抛「端口窗口耗尽」
        （worker 环境故障通道，supervisor 按 rc99 处理）；
      · 无 window（串行/探针/嵌套手跑）⇒ bind(0) 取号后二次 probe，重试 ≤8 次。
    取到号到子进程真正 bind 之间仍有 TOCTOU；消费侧 `_spawn_webui_port` 对子进程
    bind 失败早退再做 2~3 次换口重试（10013 发生在子进程，父进程只能重试）。
    """
    raw_window = os.environ.get("MATRIX_PORT_WINDOW")
    if raw_window and str(raw_window).strip():
        lo, hi = _parse_window(raw_window)
        last: OSError | None = None
        for port in range(lo, hi + 1):
            try:
                if _try_bind(port):
                    return port
            except OSError as exc:      # 注入的瞬时/保留端口错误：换下一口
                last = exc
        raise RuntimeError(
            f"端口窗口耗尽：{raw_window} 内无可用端口（worker 环境故障；last={last!r}）")

    last: OSError | None = None
    for _ in range(_NO_WINDOW_RETRIES):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        except OSError as exc:
            last = exc
            continue
        finally:
            s.close()
        try:
            if _try_bind(port):
                return port
        except OSError as exc:
            last = exc
    raise RuntimeError(
        f"bind(0) 重试 {_NO_WINDOW_RETRIES} 次仍取不到空闲端口（worker 环境故障；"
        f"last={last!r}）")
