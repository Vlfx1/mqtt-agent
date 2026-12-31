"""core 领域 case 第 6 块：批27 T0 端口取号治本（V-2-3）单测格。"""
from __future__ import annotations

import os
import socket

from matrix.core import CaseError, expect
from matrix.env import Env


def case_b27_free_port_retry(env: Env) -> None:
    """V-2-3：`_free_port` 消费 MATRIX_PORT_WINDOW，10013/10048 换口，无 window 重试。

    三腿（全进程内，零网络外部依赖）：
      ① 窗口内首口注入 `OSError(10013)` ⇒ 自动换到下一口；
      ② 红锚：窗口内全部注入 10013 ⇒ 必须抛「端口窗口耗尽」RuntimeError
        （supervisor 侧按 rc99 环境故障处理，不得静默取号）；
      ③ 无 window：`bind(0)` 取号后二次 probe 首次注入 10013 ⇒ 重试成功。
    """
    import matrix.ports as ports

    old_window = os.environ.get("MATRIX_PORT_WINDOW")
    real_try = ports._try_bind

    # 动态找一对相邻口：p-1（注入失败用）与 p（真实可绑）。不依赖固定端口段，
    # 避免撞本机 Windows 排除段（这正是本治本要解决的场景）。
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", 0))
        p = s.getsockname()[1]
    finally:
        s.close()
    lo = max(1, p - 1)
    hi = min(65535, p + 1)
    window = f"{lo}-{hi}"

    try:
        # 腿①：首口注入 10013 → 换到下一口（真实可绑）
        os.environ["MATRIX_PORT_WINDOW"] = window
        calls: list[int] = []

        def flaky(port: int) -> bool:
            calls.append(port)
            if len(calls) == 1:
                raise OSError(10013, "模拟 Windows 保留端口（V-2-3 注入）")
            return real_try(port)

        ports._try_bind = flaky
        got = ports._free_port()
        expect(got == p,
               f"腿①：首口 10013 应换到 {p}，实得 {got}（调用序列 {calls}）")
        expect(calls[:2] == [lo, p],
               f"腿①：换口序列应为 [{lo}, {p}]，实得 {calls}")

        # 腿②（红锚）：窗口内全部 10013 ⇒ 端口窗口耗尽 RuntimeError
        def always(port: int) -> bool:
            raise OSError(10013, "模拟全窗口保留端口")

        ports._try_bind = always
        try:
            ports._free_port()
        except RuntimeError as exc:
            expect("端口窗口耗尽" in str(exc),
                   f"腿②：应报「端口窗口耗尽」，实得 {exc!r}")
        else:
            raise CaseError("腿②：窗口全失败仍返回端口——红锚失效（不得静默取号）")

        # 腿③：无 window，bind(0) 取号后二次 probe 首次 10013 ⇒ 重试成功
        os.environ.pop("MATRIX_PORT_WINDOW", None)
        audit: list[int] = []

        def flaky_once(port: int) -> bool:
            audit.append(port)
            if len(audit) == 1:
                raise OSError(10013, "模拟首口 10013（无 window 腿）")
            return real_try(port)

        ports._try_bind = flaky_once
        got3 = ports._free_port()
        expect(isinstance(got3, int) and 0 < got3 < 65536,
               f"腿③：无 window 重试应取到合法端口，实得 {got3!r}")
        expect(len(audit) >= 2,
               f"腿③：应至少 probe 两次（首次注入失败+重试），实得 {audit}")
    finally:
        ports._try_bind = real_try
        if old_window is None:
            os.environ.pop("MATRIX_PORT_WINDOW", None)
        else:
            os.environ["MATRIX_PORT_WINDOW"] = old_window
    print("      · b27-free-port-retry：10013 换口/窗口耗尽红锚/无 window 重试三腿过")
