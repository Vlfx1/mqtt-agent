"""b39-mcp-enroll-ui：WebUI Remote MCP 机器准入卡双端 CDP 格（T3 / V-1-4）。"""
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
        if line.startswith("__B39_RESULT__="):
            try:
                return json.loads(line[len("__B39_RESULT__="):])
            except ValueError:
                return None
    return None


def _run(env, node, probe, args, timeout=300):
    return subprocess.run([node, str(probe), *args, str(HERE)],
                          capture_output=True, text=True, encoding="utf-8",
                          errors="replace", timeout=timeout, cwd=str(HERE),
                          env=env.subenv)


def _png_size(path: Path):
    data = path.read_bytes()
    if len(data) < 24 or data[:8] != b"\x89PNG\r\n\x1a\n":
        return None
    return (int.from_bytes(data[16:20], "big"), int.from_bytes(data[20:24], "big"))


# 批40 R-3 S3：rc3 只对「明确的浏览器/运行时/被测树缺失」skip，
# 未知参数、mutation 前置失败、探针执行异常等真实故障一律红。
_ENV_ERR_PREFIXES = ("浏览器不可用", "Node ", "被测树无效", "环境不可用")


def _env_unavailable(result) -> bool:
    err = str((result or {}).get("error") or "")
    return bool(err) and err.startswith(_ENV_ERR_PREFIXES)


def case_b39_mcp_enroll_ui(env: Env) -> None:
    node = shutil.which("node")
    expect(node, "b39-mcp-enroll-ui 需 Node >= 22（b39_mcp_enroll_ui_probe.cjs）")
    probe = TESTS_DIR / "probes" / "b39_mcp_enroll_ui_probe.cjs"
    expect(probe.is_file(), f"探针缺失：{probe}")
    out_dir = env.tmp / "b39-shots"
    out_dir.mkdir(parents=True, exist_ok=True)

    do_muts = not skip_mutations()
    args = ["--batch" if do_muts else "--post", "--out", str(out_dir)]
    with cdp_browser_slot(label="b39-mcp-enroll-ui"):
        r = _run(env, node, probe, args)
    result = _probe_result(r)
    if r.returncode == 3:
        if _env_unavailable(result):
            skip(f"b39 探针环境不可用：{result.get('error')}")
        expect(False,
               f"b39 探针 rc3 但非环境缺失：{(result or {}).get('error') or (r.stderr or '')[-300:]}")
    expect(result is not None,
           f"b39 探针未输出结果（exit={r.returncode}）；stdout尾={(r.stdout or '')[-500:]!r} "
           f"stderr尾={(r.stderr or '')[-500:]!r}")
    failed = [a for a in result.get("assertions", []) if not a.get("ok")]
    expect(r.returncode == 0 and result.get("ok") is True and not failed,
           f"b39 post 断言失败（exit={r.returncode}）：{failed}")

    ids = [a.get("id", "") for a in result.get("assertions", [])]
    for key in ("approve", "reject", "revoke", "issue", "secret-cleared",
                "secret-esc-cleared", "secret-backdrop-cleared",
                "xss", "overflow", "err-401", "err-403", "auth-off", "corrupt"):
        expect(any(i.endswith(f"-{key}") for i in ids), f"缺少 {key} 断言：{ids}")

    shots = [Path(p) for p in result.get("screenshots", [])]
    expect(len(shots) == 3, f"截图应为 3 张：{shots}")
    want = {
        "b39-mcp-desktop-1280x800.png": (1280, 800),
        "b39-mcp-mobile-390x844.png": (390, 844),
        "b39-mcp-issue-1280x800.png": (1280, 800),
    }
    for name, size in want.items():
        hit = [p for p in shots if p.name == name]
        expect(hit, f"缺截图 {name}：{[str(p) for p in shots]}")
        expect(hit[0].is_file() and hit[0].stat().st_size > 5000, f"截图无效/过小：{hit[0]}")
        expect(_png_size(hit[0]) == size, f"PNG 宽高不符：{hit[0]} -> {_png_size(hit[0])}（期望 {size}）")

    # 双变异红锚：innerHTML 注入必红；不消费 snapshot 必红。
    if do_muts:
        legs = result.get("legs") or {}
        for variant in ("xss", "stale"):
            mres = legs.get(variant) or {}
            red_ids = mres.get("redIds") or []
            expect(mres.get("mutationRed") is True
                   and any(i.startswith("B39-UI-") for i in red_ids),
                   f"b39 mutation {variant} 未证红：mutationRed={mres.get('mutationRed')} "
                   f"redIds={red_ids} error={mres.get('error')}")

    print(f"[b39-mcp-enroll-ui] post {len(result.get('assertions', []))} 断言全绿；"
          f"{'双变异（xss/stale）均证红' if do_muts else 'fast 跳过变异'}；"
          f"3 张 PNG IHDR 校验通过；截图 {[str(p) for p in shots]}")
