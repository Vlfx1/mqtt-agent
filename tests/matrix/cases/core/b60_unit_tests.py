"""b60-unit-tests：tests/unit/ 3 文件 33 tests 接入矩阵（供 W2 挂 full-only）。

批60 T2：`tests/unit/test_b31_{broker_conf,env_profile,wss_client}.py`
（历史批31 单元测试，需本机真 mosquitto + TLS 夹具）以隔离 TEMP 子进程实跑；
缺 mosquitto 显式 CaseError（不静默 skip）。33 tests（11+8+14）为实测冻结基线
（req/spec 写的 47 系计数口径偏差，实测 3 文件共 33 个 test 方法）。
"""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import CaseError, expect  # noqa: E402
from matrix.env import Env  # noqa: E402
from matrix.paths import REPO_ROOT  # noqa: E402
from matrix.ports import _free_port  # noqa: E402

_UNIT_MODULES = (
    ("tests.unit.test_b31_broker_conf", 11),
    ("tests.unit.test_b31_env_profile", 8),
    ("tests.unit.test_b31_wss_client", 14),
)


def _mosquitto_present() -> bool:
    cands = [shutil.which("mosquitto"), shutil.which("mosquitto.exe"),
             r"C:\Program Files\mosquitto\mosquitto.exe",
             "/usr/sbin/mosquitto", "/usr/local/sbin/mosquitto"]
    return any(c and Path(c).is_file() for c in cands)


def case_b60_unit_tests(env: Env) -> None:
    if not _mosquitto_present():
        raise CaseError(
            f"缺少 mosquitto：tests/unit {len(_UNIT_MODULES)} 文件 "
            f"{sum(n for _, n in _UNIT_MODULES)} tests 需真 mosquitto + "
            "mosquitto_passwd（请安装 mosquitto 后重跑，不静默 skip）")
    total = 0
    for mod, want in _UNIT_MODULES:
        r = subprocess.run(
            [sys.executable, "-m", "unittest", mod, "-v"],
            cwd=str(REPO_ROOT), capture_output=True, text=True,
            encoding="utf-8", errors="replace", timeout=300, env=env.subenv)
        out = (r.stdout or "") + (r.stderr or "")
        expect(r.returncode == 0,
               f"{mod} 失败（rc={r.returncode}）：{out[-1500:]}")
        m = re.search(r"Ran (\d+) tests?", out)
        expect(m is not None, f"{mod} 未输出 Ran N tests：{out[-500:]}")
        n = int(m.group(1))
        expect(n == want,
               f"{mod} 用例数漂移：实跑 {n} != 基线 {want}（增删用例须同步本格）")
        expect("OK" in out, f"{mod} 未报 OK：{out[-300:]}")
        total += n
    expect(total == 33, f"tests/unit 总用例数应为 33，实得 {total}")
    print(f"[b60-unit-tests] tests/unit 3 文件 {total} tests 全绿（隔离 TEMP）")


run = case_b60_unit_tests


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B60_PORT") or _free_port()), sys.executable)
    try:
        case_b60_unit_tests(_env)
        print("[b60-unit-tests] PASS")
    finally:
        _env.cleanup()
