"""批69 T2：pytest 会话级私有 temp 根 + tests/ 路径注入 + 结束零残留校验。

- 会话最早处把 TEMP/TMP/TMPDIR 指向私有根并清 `tempfile.tempdir`；
  pytest 自带 `tmp_path` 的 basetemp 也收敛到私有根下（会话尾先清）。
- 结束统计私有根内残留：打印清单并整体清理；设 `MQTT_PYTEST_STRICT_TEMP=1`
  时残留会使会话退出码变 1（T3 清理既有 mkdtemp 泄漏后可开启严格门）。
"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile
from pathlib import Path

_TESTS_DIR = Path(__file__).resolve().parents[1]
_REPO_ROOT = _TESTS_DIR.parent
for _p in (str(_TESTS_DIR), str(_REPO_ROOT / "code")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

_STATE: dict = {"root": None, "prev": None, "basetemp": None}


def pytest_configure(config) -> None:
    prev = {k: os.environ.get(k) for k in
            ("TEMP", "TMP", "TMPDIR", "MATRIX_NODE_SLOT_DIR")}
    root = Path(tempfile.mkdtemp(prefix=f"pytest-unit-{os.getpid()}-"))
    for key in ("TEMP", "TMP", "TMPDIR"):
        os.environ[key] = str(root)
    if not os.environ.get("MATRIX_NODE_SLOT_DIR"):
        try:
            home = Path(os.environ.get("USERPROFILE") or os.environ.get("HOME")
                        or str(Path.home()))
        except RuntimeError:
            home = root
        os.environ["MATRIX_NODE_SLOT_DIR"] = str(
            home / ".mqtt-agent" / "matrix-node-slots")
    tempfile.tempdir = None
    basetemp = root / "pytest-tmp"
    try:
        config.option.basetemp = str(basetemp)
    except Exception:  # noqa: BLE001 — 旧 pytest 无该 option 时保持默认
        basetemp = None
    _STATE.update(root=root, prev=prev, basetemp=basetemp)


def pytest_sessionfinish(session, exitstatus) -> None:
    root = _STATE.get("root")
    if root is None:
        return
    basetemp = _STATE.get("basetemp")
    if basetemp is not None and Path(basetemp).exists():
        shutil.rmtree(basetemp, ignore_errors=True)
    residual = sorted(p.name for p in root.iterdir()) if root.exists() else []
    if residual:
        sys.stderr.write(
            f"✗ pytest 私有 temp 根残留 {len(residual)} 项（已清理）：{residual[:8]}\n")
        if os.environ.get("MQTT_PYTEST_STRICT_TEMP") and session.exitstatus == 0:
            session.exitstatus = 1
    else:
        sys.stdout.write("  pytest 私有 temp 根残留：0\n")
    for key, val in (_STATE.get("prev") or {}).items():
        if val is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = val
    tempfile.tempdir = None
    shutil.rmtree(root, ignore_errors=True)
    if root.exists():
        sys.stderr.write(f"✗ pytest 私有 temp 根清理失败（仍存在）：{root}\n")
        if session.exitstatus == 0:
            session.exitstatus = 1
    _STATE.update(root=None, prev=None, basetemp=None)
