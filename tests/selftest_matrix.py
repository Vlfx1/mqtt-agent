"""selftest_matrix —— 全链路自测矩阵薄入口（批27 T0 拆分；逻辑在 tests/matrix/）。

保留 `python tests/selftest_matrix.py` 入口与全部 CLI 参数；实现按领域拆到
`tests/matrix/`（paths/ports/core/env/webui_support/fixtures/support_b*/runner/cli/
registry/weights/cases/<domain>/）。本文件只做三件事：

1. 解析 `tests/` 与 `<repo>/code` 并注入 `sys.path`（必须先于 matrix 导入）；
2. re-export 探针（`tests/probes/*.py` 的 `import selftest_matrix as M`）用到的
   全部旧符号（Env/SeedMqtt/_free_port/_card/_status/_cfg_of/_b11_*/CASES/…）；
3. 转调 `matrix.cli.main`，保持 CASES 名称/顺序与退出码族 100% 不变。

⚠️ 本文件禁止再膨胀业务逻辑：单文件物理行 ≤150（V-2-1）；新 case 一律落
`tests/matrix/cases/<domain>/` 并在 `matrix/registry.py` 登记。
批69 T2：运行级私有 temp 根（begin_run_temp/finish_run_temp）取代全局 %TEMP% 扫描。
"""
from __future__ import annotations

import os
import re
import sys
from pathlib import Path

# ── 路径注入必须先于任何 matrix 导入（matrix.paths 亦会幂等注入一次）──
_TESTS_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _TESTS_DIR.parent if _TESTS_DIR.name == "tests" else _TESTS_DIR
for _p in (str(_TESTS_DIR), str(_REPO_ROOT / "code")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

# ── re-export：探针与旧调用面（tests/probes/*.py 实测属性清单）──
from matrix.paths import (  # noqa: E402
    APP_DIR, ASSETS_DIR, HERE, MATRIX_BASE_PORT, REPO_ROOT, TESTS_DIR,
)
from matrix.ports import _free_port  # noqa: E402
from matrix.core import (  # noqa: E402
    CROSS_CASE_AIDS, CaseError, CaseSkip, FAR_MACHINE, SCRATCH_NS, SCRATCH_NS2,
    UTF8_ENV, WAIT, _card, _cfg_of, _status, _status_far_machine, expect, skip,
    wait_online,
)
from matrix.env import Env, SeedMqtt  # noqa: E402
from matrix.webui_support import (  # noqa: E402
    _WEBUI_DATA, _WEBUI_POOL, _acquire_webui, _spawn_webui, _spawn_webui_port,
    _spawn_webui_expect_reject, _webui_ready,
)
from matrix.fixtures import _pair_keep_sender_alive  # noqa: E402
from matrix.support_b11 import (  # noqa: E402
    _B11_NESTED_JOBS, _b11_alloc_port_block, _b11_block_free, _b11_nested_budget,
)
from matrix.supervisor import (  # noqa: E402
    MAX_JOBS, NESTED_BLOCK_SIZE, PORT_WINDOW_SIZE,
)
from matrix.deps import CASE_DEPENDS, FIXTURE_PROVIDERS, resolve_case_order  # noqa: E402
from matrix.registry import CASES  # noqa: E402
from matrix.cli import default_jobs, guard_entry, main, print_entry_banner  # noqa: E402
from matrix.test_isolation import begin_run_temp, finish_run_temp  # noqa: E402

# 批61 P2-3 #5：端口窗谓词（历史兼容面，b61 探针直接调用）；新尾钩按 run 私有根检查。
_INSTANCE_TMP_RE = re.compile(r"\Aselftest-matrix-p(\d+)-")
_MATRIX_TEMP_PREFIXES = (
    "b6w1-edge-", "b28-t1-edge-", "b53-star-mut-",
    "b43-redesign-mut-", "b59-uv-probe-", "b31-guard-mut-",
)


def _argv_value(key: str) -> str | None:
    """取 `--key v` 或 `--key=v` 的原文（不转型：非法值由 main 判错）。"""
    for i, a in enumerate(sys.argv):
        if a == key and i + 1 < len(sys.argv):
            return sys.argv[i + 1]
        if a.startswith(key + "="):
            return a.split("=", 1)[1]
    return None


def _tail_base_jobs() -> tuple[int, int]:
    """本次运行 `(基址, jobs)`，与 `matrix/cli.py` 同口径（jobs==1 无 --port 恒取缺省）。"""
    port, jobs = _argv_value("--port"), _argv_value("--jobs")
    try:
        jobs = 1 if port is not None and jobs is None else default_jobs() if jobs is None else int(jobs)
        if jobs == 1:
            return (int(port) if port is not None else MATRIX_BASE_PORT), 1
        raw = os.environ.get("MATRIX_BASE_PORT")
        return (int(raw) if raw is not None and raw.strip() else MATRIX_BASE_PORT), jobs
    except ValueError:
        return MATRIX_BASE_PORT, 1


def _tail_windows(base: int, jobs: int) -> tuple[tuple[int, int], ...]:
    """本次运行的端口窗（左闭右开，`supervisor.py` 布局同构，含嵌套预留块）。"""
    nlo = base + PORT_WINDOW_SIZE * (jobs + 1)
    return ((base, nlo), (nlo, nlo + _b11_nested_budget() + 1))


def _tail_hit(name: str, base: int, jobs: int) -> bool:
    """残留判据：固定子目录前缀，或实例目录端口落在本次运行的端口窗内。"""
    if name.startswith(_MATRIX_TEMP_PREFIXES):
        return True
    m = _INSTANCE_TMP_RE.match(name)
    return bool(m) and any(lo <= int(m.group(1)) < hi for lo, hi in _tail_windows(base, jobs))


if __name__ == "__main__":
    if "--internal-worker" in sys.argv:
        raise SystemExit(main())
    _keep = "--keep" in sys.argv or bool(os.environ.get("MATRIX_KEEP"))
    _run = begin_run_temp()
    try:
        _rc = main()
    finally:
        _tail = finish_run_temp(_run, keep=_keep)
    raise SystemExit(_rc if _rc else _tail)
