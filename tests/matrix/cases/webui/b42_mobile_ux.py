"""b42-mobile-ux：批42 T1 WebUI 移动端交互精修 CDP 格（V-1-1..V-1-3 / V-2-1）。

黑盒口径：真实 Edge/Chrome + CDP，跑 b42_mobile_ux_probe.cjs（自带 mock + 真 TouchEmulation）。
覆盖：
  · 触屏 hover:none 前置自证 + 操作条默认隐藏/单击展开/同流单选/子元素忽略/防拖选/空白收起/重绘保态；
  · 桌面 mouseMoved :hover + :focus-within + 单击 pin；
  · 1440 / 390 / 360 / 360@1.3x 顶部同排几何与 textarea 宽度、私聊 @ 宽 0；
  · 分通道独立记忆与发信载荷；
  · 390px 隐藏空间按钮并排 + 长名席位徽标不被压扁；
  · 两组变异红锚：hover-always（恢复常驻显示）与 chan-reset（破坏分通道记忆）必红。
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

_ENV_ERR_PREFIXES = ("浏览器不可用", "Node ", "被测树无效", "环境不可用")

REQUIRED_IDS = (
    "B42-hover-none-precond",
    "B42-V1-1-default-hidden",
    "B42-V1-1-tap-open",
    "B42-V1-1-single-select",
    "B42-V1-1-child-ignored",
    "B42-V1-1-selection-ignored",
    "B42-V1-1-drag-ignored",
    "B42-V1-1-touch-adjust-tolerated",
    "B42-V1-1-pointercancel-clears",
    "B42-V1-1-tap-close",
    "B42-V1-1-blank-close",
    "B42-V1-1-outside-close",
    "B42-V1-1-render-keep",
    "B42-V1-1-filter-clear",
    "B42-V1-2-geom-1440",
    "B42-V1-2-geom-390",
    "B42-V1-2-geom-360",
    "B42-V1-2-geom-360-1p3x",
    "B42-V1-2-dm-at-zero",
    "B42-V1-3-initial",
    "B42-V1-3-memory",
    "B42-V1-3-payload-group",
    "B42-V1-3-payload-dm",
    "B42-V2-1-hidden-buttons",
    "B42-V2-1-seat-badge",
    "B42-desktop-hover-precond",
    "B42-V1-1-desktop-hover",
    "B42-V1-1-desktop-focus",
    "B42-V1-1-desktop-click-pin",
)


def _probe_result(r):
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B42_UX_RESULT__="):
            try:
                return json.loads(line[len("__B42_UX_RESULT__="):])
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


def case_b42_mobile_ux(env: Env) -> None:
    node = shutil.which("node")
    expect(node, "b42-mobile-ux 需 Node >= 22（b42_mobile_ux_probe.cjs）")
    probe = TESTS_DIR / "probes" / "b42_mobile_ux_probe.cjs"
    expect(probe.is_file(), f"探针缺失：{probe}")
    out_dir = env.tmp / "b42-shots"
    out_dir.mkdir(parents=True, exist_ok=True)

    do_muts = not skip_mutations()
    args = ["--batch" if do_muts else "--post", "--out", str(out_dir)]
    with cdp_browser_slot(label="b42-mobile-ux"):
        r = _run(env, node, probe, args)
    result = _probe_result(r)
    if r.returncode == 3:
        if _env_unavailable(result):
            skip(f"b42 探针环境不可用：{result.get('error')}")
        expect(False,
               f"b42 探针 rc3 但非环境缺失：{(result or {}).get('error') or (r.stderr or '')[-300:]}")
    expect(result is not None,
           f"b42 探针未输出结果（exit={r.returncode}）；stdout尾={(r.stdout or '')[-500:]!r} "
           f"stderr尾={(r.stderr or '')[-500:]!r}")
    failed = [a for a in result.get("assertions", []) if not a.get("ok")]
    expect(r.returncode == 0 and result.get("ok") is True and not failed,
           f"b42 post 断言失败（exit={r.returncode}）：{failed}")
    ids = [a.get("id", "") for a in result.get("assertions", [])]
    missing = [i for i in REQUIRED_IDS if i not in ids]
    expect(not missing, f"b42 post 缺少断言：{missing}（实际 {ids}）")

    shots = [Path(p) for p in result.get("screenshots", [])]
    expect(len(shots) == 1 and shots[0].name == "b42-space-390x844.png",
           f"390px 截图应为 1 张 b42-space-390x844.png：{shots}")
    expect(shots[0].is_file() and shots[0].stat().st_size > 5000,
           f"截图无效/过小：{shots[0]}")

    if do_muts:
        legs = result.get("legs") or {}
        for variant, expected in (("hover-always", "B42-V1-1-default-hidden"),
                                  ("chan-reset", "B42-V1-3-memory")):
            mres = legs.get(variant) or {}
            red_ids = mres.get("redIds") or []
            expect(mres.get("mutationRed") is True and expected in red_ids,
                   f"b42 mutation {variant} 未证红：mutationRed={mres.get('mutationRed')} "
                   f"expected={expected} redIds={red_ids} error={mres.get('error')}")

    print(f"[b42-mobile-ux] post {len(result.get('assertions', []))} 断言全绿；"
          f"{'双变异（hover-always/chan-reset）均证红' if do_muts else 'fast 跳过变异'}；"
          f"截图 {shots}")
