"""b43-webui-redesign：批43 T1 WebUI 方案 A 视觉重塑 CDP 格（V-1-1..V-1-3）。

黑盒口径：真实 Edge/Chrome + CDP，跑 b43_webui_redesign_probe.cjs（自带 mock + 4 主题块检查）。
覆盖：
  · V-1-1：去 .space__head、filterbar/seat chip/seats-toggle 进 44px .group-panel__head 单行、
    无 .group-status DOM、data-sse-state 三态属性、1440/390 零横向溢出；
  · V-1-2（D-1=B）：桌面首访默认收起满宽无遮罩 → 展开 44px 双头底边齐平 ≤1px → 刷新记忆
    （webui.seats.open）→ toggle / .seats__close 收回；390 抽屉初始关闭、toggle/Esc/遮罩可关；
  · V-1-3：4 主题块 --shell-* parity + 系统/手动交叉、WCAG AA 对比度实算、self 无左弯钩且
    V-4-8-left ≤0.5px、group.css ≤760 与死类清零；
  · 4 张 2× PNG 截屏 IHDR 校验（desktop-light/dark 2560×1600、mobile-light/dark 780×1688）；
  · 双变异红锚：no-collapse（默认不收起）与 head-misalign（席位头抬高 8px）必红。
"""
from __future__ import annotations

import json
import os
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

_ENV_ERR_PREFIXES = ("浏览器不可用", "Node ", "被测树无效", "环境不可用")

REQUIRED_IDS = (
    "B43-V1-1-no-space-head",
    "B43-V1-1-head-controls",
    "B43-V1-1-no-group-status",
    "B43-V1-1-no-overflow-1440",
    "B43-V1-1-no-overflow-390",
    "B43-V1-2-desktop-default-collapsed",
    "B43-V1-2-expand-heads-align",
    "B43-V1-2-reload-persist",
    "B43-V1-2-close-collapse",
    "B43-V1-2-mobile-drawer",
    "B43-V1-3-self-no-hook",
    "B43-V1-3-groupcss-clean",
    "B43-V1-3-theme-blocks",
    "B43-V1-3-theme-cross",
    "B43-V1-3-contrast-aa",
    "B43-L89-dark-parity",
    "B43-L89-neutral-surfaces",
    "B43-L89-wcag-aa",
    "B43-L89-multipage-colors",
    "B43-SSE-connecting",
    "B43-SSE-disconnected",
    "B43-SSE-connected",
)

SCREENSHOT_SIZES = {
    "b43-desktop-light.png": (2560, 1600),
    "b43-desktop-dark.png": (2560, 1600),
    "b43-mobile-light.png": (780, 1688),
    "b43-mobile-dark.png": (780, 1688),
}


def _probe_result(r):
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B43_REDESIGN_RESULT__="):
            try:
                return json.loads(line[len("__B43_REDESIGN_RESULT__="):])
            except ValueError:
                return None
    return None


def _env_unavailable(result) -> bool:
    err = str((result or {}).get("error") or "")
    return bool(err) and err.startswith(_ENV_ERR_PREFIXES)


def _run(env, node, probe, args, timeout=360):
    return subprocess.run([node, str(probe), *args, str(HERE)],
                          capture_output=True, text=True, encoding="utf-8",
                          errors="replace", timeout=timeout, cwd=str(HERE),
                          env=env.subenv)


def _png_size(path: Path):
    data = path.read_bytes()[:24]
    if len(data) < 24 or data[:8] != b"\x89PNG\r\n\x1a\n":
        return None
    return int.from_bytes(data[16:20], "big"), int.from_bytes(data[20:24], "big")


def case_b43_webui_redesign(env: Env) -> None:
    node = shutil.which("node")
    expect(node, "b43-webui-redesign 需 Node >= 22（b43_webui_redesign_probe.cjs）")
    probe = TESTS_DIR / "probes" / "b43_webui_redesign_probe.cjs"
    expect(probe.is_file(), f"探针缺失：{probe}")
    out_dir = env.tmp / "b43-shots"
    out_dir.mkdir(parents=True, exist_ok=True)

    skipped = skip_mutations()
    args = ["--post" if skipped else "--batch", "--out", str(out_dir)]
    with cdp_browser_slot(label="b43-webui-redesign"):
        r = _run(env, node, probe, args)
    result = _probe_result(r)
    if r.returncode == 3:
        if _env_unavailable(result):
            skip(f"b43-redesign 探针环境不可用：{result.get('error')}")
        expect(False,
               f"b43-redesign 探针 rc3 但非环境缺失：{(result or {}).get('error') or (r.stderr or '')[-300:]}")
    expect(result is not None,
           f"b43-redesign 探针未输出结果（exit={r.returncode}）；stdout尾={(r.stdout or '')[-500:]!r} "
           f"stderr尾={(r.stderr or '')[-500:]!r}")
    failed = [a for a in result.get("assertions", []) if not a.get("ok")]
    expect(r.returncode == 0 and result.get("ok") is True and not failed,
           f"b43-redesign post 断言失败（exit={r.returncode}）：{failed}")
    ids = [a.get("id", "") for a in result.get("assertions", [])]
    missing = [i for i in REQUIRED_IDS if i not in ids]
    expect(not missing, f"b43-redesign post 缺少断言：{missing}（实际 {ids}）")

    shots = {Path(p).name: Path(p) for p in result.get("screenshots", [])}
    expect(set(shots) == set(SCREENSHOT_SIZES),
           f"b43 截屏应为 4 张 {sorted(SCREENSHOT_SIZES)}：{sorted(shots)}")
    for name, size in SCREENSHOT_SIZES.items():
        p = shots[name]
        expect(p.is_file() and p.stat().st_size > 5000,
               f"截图无效/过小：{p}（{p.stat().st_size if p.is_file() else 'missing'}）")
        expect(_png_size(p) == size,
               f"PNG 宽高不符：{name} -> {_png_size(p)}（期望 {size}）")

    if skipped:
        print("[b43-webui-redesign] MATRIX_SKIP_MUTATIONS=1：跳过 no-collapse/head-misalign 变异子腿")
    else:
        legs = result.get("legs") or {}
        for variant, expected in (("no-collapse", "B43-V1-2-desktop-default-collapsed"),
                                  ("head-misalign", "B43-V1-2-expand-heads-align")):
            mres = legs.get(variant) or {}
            red_ids = mres.get("redIds") or []
            expect(mres.get("mutationRed") is True and expected in red_ids,
                   f"b43 mutation {variant} 未证红：mutationRed={mres.get('mutationRed')} "
                   f"expected={expected} redIds={red_ids} error={mres.get('error')}")

    print(f"[b43-webui-redesign] post {len(result.get('assertions', []))} 断言全绿；"
          f"4 张 2× PNG 校验通过；"
          f"{'变异子腿已跳过' if skipped else '双变异（no-collapse/head-misalign）均证红'}；"
          f"截图 {sorted(shots)}")
