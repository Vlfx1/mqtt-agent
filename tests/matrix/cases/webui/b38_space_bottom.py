"""b38-space-bottom：Space 首屏即时置底 + load() 分层 + 双变异红锚（T3 / V-2-1 / V-2-2）。

黑盒口径：真实 Edge/Chrome + CDP，跑 T3 探针（b38_space_initial_bottom_probe.cjs）。
防假绿：探针内部强制 `prefers-reduced-motion: no-preference` 且导航前注入 rAF 采样器，
严禁覆写 scrollBehavior='auto'（与 b28 量测档不同源）。
"""
from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

from matrix.core import expect, skip
from matrix.paths import HERE, TESTS_DIR
from matrix.tiers import skip_mutations
from contextlib import nullcontext
try:
    from matrix.cdp_gate import cdp_browser_slot
except ImportError:  # T1 独立分支兼容（合流后必走真闸门，由 T3 b45 守卫强制静态核查）
    def cdp_browser_slot(label: str = "", timeout_s: float = 420.0):
        return nullcontext({"enabled": False})


def _probe_result(r):
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B38_RESULT__="):
            try:
                return json.loads(line[len("__B38_RESULT__="):])
            except ValueError:
                return None
    return None


def _run(env, node, probe, args, timeout=240):
    return subprocess.run([node, str(probe), *args, str(HERE)],
                          capture_output=True, text=True, encoding="utf-8",
                          errors="replace", timeout=timeout, cwd=str(HERE),
                          env=env.subenv)


def case_b38_space_bottom(env: Env) -> None:
    node = shutil.which("node")
    expect(node, "b38-space-bottom 需 Node >= 22（b38_space_initial_bottom_probe.cjs）")
    probe = TESTS_DIR / "probes" / "b38_space_initial_bottom_probe.cjs"
    expect(probe.is_file(), f"探针缺失：{probe}")
    out_dir = env.tmp / "b38-shots"
    out_dir.mkdir(parents=True, exist_ok=True)

    # ── post / batch：桌面 + 移动首屏置底 + 三变异同进程多腿 ──
    do_muts = not skip_mutations()
    args = ["--batch" if do_muts else "--post", "--out", str(out_dir)]
    with cdp_browser_slot(label="b38-space-bottom"):
        r = _run(env, node, probe, args)
    result = _probe_result(r)
    if r.returncode == 3:
        skip(f"b38 探针环境不可用：{(result or {}).get('error') or (r.stderr or '')[-300:]}")
    expect(result is not None,
           f"b38 探针未输出结果（exit={r.returncode}）；stdout尾={(r.stdout or '')[-500:]!r} "
           f"stderr尾={(r.stderr or '')[-500:]!r}")
    failed = [a for a in result.get("assertions", []) if not a.get("ok")]
    expect(r.returncode == 0 and result.get("ok") is True and not failed,
           f"b38 post 断言失败（exit={r.returncode}）：{failed}")
    ids = [a.get("id", "") for a in result.get("assertions", [])]
    expect(any(i.startswith("B38-FETCH-") for i in ids), f"缺少首屏/重连 hits 断言：{ids}")
    expect(any(i.startswith("B38-ERROR-") for i in ids), f"缺少 503 错误态断言：{ids}")

    shots = [p for p in result.get("screenshots", [])]
    expect(len(shots) == 2, f"双端截图应为 2 张：{shots}")
    for want in ("1280x800", "390x844"):
        hit = [p for p in shots if want in p]
        expect(hit, f"缺 {want} 截图：{shots}")
        expect(Path(hit[0]).is_file() and Path(hit[0]).stat().st_size > 5000,
               f"截图无效/过小：{hit[0]}")

    # ── 三组红锚：恢复 smooth / 删首屏 stick / 删错误态 reveal 必红 ──
    if do_muts:
        legs = result.get("legs") or {}
        for variant in ("smooth", "no-stick", "error-reveal"):
            mres = legs.get(variant) or {}
            red_ids = mres.get("redIds") or []
            prefix = "B38-ERROR-" if variant == "error-reveal" else "B38-FIRST-"
            expect(mres.get("mutationRed") is True and any(i.startswith(prefix) for i in red_ids),
                   f"b38 mutation {variant} 未证红：mutationRed={mres.get('mutationRed')} "
                   f"redIds={red_ids} error={mres.get('error')}")

    print(f"[b38-space-bottom] post {len(result.get('assertions', []))} 断言全绿；"
          f"{'三变异（smooth/no-stick/error-reveal）均证红' if do_muts else 'fast 跳过变异'}；"
          f"截图 {shots}")
