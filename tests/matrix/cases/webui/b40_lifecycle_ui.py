"""b40-lifecycle-ui：WebUI 机器重命名 / 隐藏空间 / 已归档席位双端 CDP 格（T3）。"""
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

# 批42 T2（S2 P3）：每个变异档必须打中的**精确目标断言**（后缀匹配，兼容
# `desktop`/`mobile` 双视口前缀）。只断言「有 B40-UI- 红」太弱——变异档若把
# 别的断言带红（布局抖动等），会掩盖目标断言本身已失效。
_MUTATION_RED_TARGET = {
    "rename-stale": "-rename-refresh",
    "hidden-leak": "-hidden-active-clean",
    "archived-miscount": "-archived-active",
    "rename-leak": "-rename-no-plaintext",
}


def _probe_result(r):
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B40_RESULT__="):
            try:
                return json.loads(line[len("__B40_RESULT__="):])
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
    data = path.read_bytes()
    if len(data) < 24 or data[:8] != b"\x89PNG\r\n\x1a\n":
        return None
    return (int.from_bytes(data[16:20], "big"), int.from_bytes(data[20:24], "big"))


def case_b40_lifecycle_ui(env: Env) -> None:
    node = shutil.which("node")
    expect(node, "b40-lifecycle-ui 需 Node >= 22（b40_lifecycle_ui_probe.cjs）")
    probe = TESTS_DIR / "probes" / "b40_lifecycle_ui_probe.cjs"
    expect(probe.is_file(), f"探针缺失：{probe}")
    out_dir = env.tmp / "b40-shots"
    out_dir.mkdir(parents=True, exist_ok=True)

    do_muts = not skip_mutations()
    args = ["--batch" if do_muts else "--post", "--out", str(out_dir)]
    with cdp_browser_slot(label="b40-lifecycle-ui"):
        r = _run(env, node, probe, args)
    result = _probe_result(r)
    if r.returncode == 3:
        if _env_unavailable(result):
            skip(f"b40 探针环境不可用：{result.get('error')}")
        expect(False,
               f"b40 探针 rc3 但非环境缺失：{(result or {}).get('error') or (r.stderr or '')[-300:]}")
    expect(result is not None,
           f"b40 探针未输出结果（exit={r.returncode}）；stdout尾={(r.stdout or '')[-500:]!r} "
           f"stderr尾={(r.stderr or '')[-500:]!r}")
    failed = [a for a in result.get("assertions", []) if not a.get("ok")]
    expect(r.returncode == 0 and result.get("ok") is True and not failed,
           f"b40 post 断言失败（exit={r.returncode}）：{failed}")

    ids = [a.get("id", "") for a in result.get("assertions", [])]
    for key in ("rename-prefill", "rename-refresh", "rename-headers", "rename-body",
                "rename-no-plaintext", "rename-err-409", "rename-err-422",
                "rename-err-404", "rename-err-503",
                "hidden-count", "hidden-sidebar-clean", "hidden-active-clean",
                "hidden-params", "hidden-list", "hidden-restore",
                "hidden-purge-preview", "hidden-purge-gate", "hidden-purge",
                "archived-active", "archived-collapsed", "archived-param",
                "archived-overflow", "archived-rows", "archived-actions",
                "archived-delete-confirm", "archived-delete", "archived-restore",
                "archived-online-no-button", "archived-offline-archive"):
        expect(any(i.endswith(f"-{key}") for i in ids), f"缺少 {key} 断言：{ids}")

    shots = [Path(p) for p in result.get("screenshots", [])]
    expect(len(shots) == 4, f"截图应为 4 张：{shots}")
    want = {
        "b40-hidden-1280x800.png": (1280, 800),
        "b40-hidden-390x844.png": (390, 844),
        "b40-archived-1280x800.png": (1280, 800),
        "b40-archived-390x844.png": (390, 844),
    }
    for name, size in want.items():
        hit = [p for p in shots if p.name == name]
        expect(hit, f"缺截图 {name}：{[str(p) for p in shots]}")
        expect(hit[0].is_file() and hit[0].stat().st_size > 5000, f"截图无效/过小：{hit[0]}")
        expect(_png_size(hit[0]) == size, f"PNG 宽高不符：{hit[0]} -> {_png_size(hit[0])}（期望 {size}）")

    # 四变异红锚：rename 不消费 snapshot / hidden 混入活跃列表 / archived 混入活跃席位
    # / 批42 T2（V-2-3）rename 泄漏 64-hex 明文令牌。
    if do_muts:
        legs = result.get("legs") or {}
        for variant in ("rename-stale", "hidden-leak", "archived-miscount", "rename-leak"):
            mres = legs.get(variant) or {}
            red_ids = mres.get("redIds") or []
            expect(mres.get("mutationRed") is True
                   and any(i.startswith("B40-UI-") for i in red_ids),
                   f"b40 mutation {variant} 未证红：mutationRed={mres.get('mutationRed')} "
                   f"redIds={red_ids} error={mres.get('error')}")
            want = _MUTATION_RED_TARGET[variant]
            expect(any(i.endswith(want) for i in red_ids),
                   f"b40 mutation {variant} 未命中目标红点 {want}：redIds={red_ids}")

    print(f"[b40-lifecycle-ui] post {len(result.get('assertions', []))} 断言全绿；"
          f"{'四变异（rename-stale/hidden-leak/archived-miscount/rename-leak）均证红' if do_muts else 'fast 跳过变异'}；"
          f"4 张 PNG IHDR 校验通过；截图 {[str(p) for p in shots]}")
