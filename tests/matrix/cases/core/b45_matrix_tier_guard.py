"""b45-matrix-tier-guard：批 45 T1 验收工具自检（双档分层 / 脆弱锚解绑 / 探针清漏 / M-38）。

覆盖：
  1. `--tier` 非法值 rc2（argparse choices 列出 fast/full）；
  2. fast 配置四铁律自检：FULL_ONLY ⊆ CASES、CASE_DEPENDS 闭包、6 域锚点 +
     核心守门/现代格 + 全部 b45-*/b46-*/b47-*/b48-* 留 fast、`_CASE_WEIGHTS_FAST` 覆盖 fast 且总权 ≤1750s；
  3. `--list-only` 输出 fast/full-only 计数与 `tier=fast` 列表；`--tier fast` 摘要含
     `tier=fast（实跑 X/Y 格，跳过 full-only Z 格，已跳过历史变异子腿）`；
  4. b10 动态解析：接受中性灰黑、拒绝低对比、拒绝双暗块不同步；
  5. full-only 现存用例检查（b31-wss-client / b60-unit-tests 等仍在 CASES）；
  6. b44 版本锚正则：对 batch6 顶部加注释免疫、对 post/mutation 不一致翻红；
  7. b27 docstring/输出不再称「全仓」；
  8. 探针 prepareMutation 早退清 tempRoot 实测（harness + b38/b39/b40/b42），
     b38/b39 自建 shots 目录清空；
  9. 真红变异（tiers.py 依赖闭包破坏 / 权重上限破坏 / b27 temp-root 801 行 /
     README 221 / SKILL 241），支持 `skip_mutations()`；
 10. 批46 T3 / 批47 T3：`LIGHTWEIGHT_MUTATION_CASES` 完备性（受控/轻量数量动态
     取 tiers，与源码门控实态一致）+ 无 `--tier` 默认档（带 `--case` ⇒ full；
     无 `--case` ⇒ fast）。
"""
from __future__ import annotations

import ast
import contextlib
import importlib.util
import io
import json
import os
import re
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

from matrix.cdp_gate import DEFAULT_CDP_MAX_CONCURRENCY, cdp_browser_slot
from matrix.core import CaseError, expect
from matrix.deps import CASES, CASE_DEPENDS, FIXTURE_PROVIDERS
from matrix.env import Env
from matrix.paths import APP_DIR, ASSETS_DIR, HERE, TESTS_DIR, webui_css_text
from matrix.ports import _free_port
from matrix.tiers import (
    DOMAIN_ANCHORS, FAST_WEIGHT_CAP, FULL_ONLY_CASES,
    LIGHTWEIGHT_MUTATION_CASES, MUTATION_CASES, REQUIRED_FAST_CASES,
    TIERS, skip_mutations, tier_summary_line,
)
from matrix.weights import _CASE_WEIGHTS, _CASE_WEIGHTS_FAST

try:
    from matrix.test_isolation import env_patch
except ImportError:
    @contextlib.contextmanager
    def env_patch(**changes):
        old = {k: os.environ.get(k) for k in changes}
        try:
            for k, v in changes.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = str(v)
            yield
        finally:
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v


def _validate_tier_config(cases, depends, providers, weights_fast, tiers_mod,
                          weights_full=None) -> dict:
    """四铁律 + 权重上限（供基线与真红变异共用）。"""
    names = [n for n, _ in cases]
    name_set = set(names)
    expect(len(names) == len(name_set),
           f"CASES 存在重名格：{sorted(n for n in name_set if names.count(n) > 1)}")
    expect(tuple(tiers_mod.TIERS) == ("fast", "full"),
           f"TIERS 非法：{tiers_mod.TIERS!r}")
    full_only = set(tiers_mod.FULL_ONLY_CASES)
    expect(full_only <= name_set,
           f"FULL_ONLY_CASES 含未登记格：{sorted(full_only - name_set)}")
    fast = [n for n in names if n not in full_only]
    fast_set = set(fast)
    for dep, fixtures in depends.items():
        if dep not in fast_set:
            continue
        for fx in fixtures:
            provider = providers.get(fx)
            expect(provider in fast_set,
                   f"fast 依赖簇被切裂：{dep} 依赖 {fx}（供给者 {provider}）")
    missing_req = sorted(set(tiers_mod.REQUIRED_FAST_CASES) - fast_set)
    expect(not missing_req, f"核心守门/现代格未留 fast：{missing_req}")
    # 批45 T1 铁律 2：b45-*/b46-*/b47-*/b48-*/b49-*/b50-* 必须留 fast
    bad_b45 = sorted(n for n in names
                     if n.startswith(("b45-", "b46-", "b47-", "b48-", "b49-", "b50-")) and n not in fast_set)
    expect(not bad_b45, f"b45-*/b46-*/b47-*/b48-*/b49-*/b50-* 必须留 fast：{bad_b45}")
    expect(set(tiers_mod.DOMAIN_ANCHORS) ==
           {"core", "cli", "webui", "hooks", "ops", "daemon"},
           f"DOMAIN_ANCHORS 域不全：{sorted(tiers_mod.DOMAIN_ANCHORS)}")
    for dom, anchors in tiers_mod.DOMAIN_ANCHORS.items():
        expect(len(anchors) >= 2, f"{dom} 域锚点不足：{anchors}")
        for a in anchors:
            expect(a in name_set, f"{dom} 锚点 {a} 不在 CASES")
            expect(a in fast_set, f"{dom} 锚点 {a} 被移出 fast")
    missing_w = sorted(n for n in fast if n not in weights_fast)
    expect(not missing_w, f"_CASE_WEIGHTS_FAST 未覆盖 fast 格：{missing_w}")
    total = sum(float(weights_fast[n]) for n in fast)
    expect(float(tiers_mod.FAST_WEIGHT_CAP) <= 1750.0,
           f"FAST_WEIGHT_CAP 超 1750s：{tiers_mod.FAST_WEIGHT_CAP}")
    expect(total <= float(tiers_mod.FAST_WEIGHT_CAP),
           f"fast 总权 {total:.1f}s > 上限 {tiers_mod.FAST_WEIGHT_CAP:.1f}s")
    bad_mut = sorted(set(tiers_mod.MUTATION_CASES) - name_set)
    expect(not bad_mut, f"MUTATION_CASES 含未登记格：{bad_mut}")
    if weights_full is not None:
        missing_full = sorted(name_set - set(weights_full))
        expect(not missing_full,
               f"_CASE_WEIGHTS 未覆盖 CASES 格：{missing_full}")
        orphan_full = sorted(set(weights_full) - name_set)
        expect(not orphan_full,
               f"_CASE_WEIGHTS 含孤儿键：{orphan_full}")
    return {"fast": fast, "total": total, "full_only": full_only}


def _load_tiers_copy(src_text: str, tmp: Path, tag: str):
    p = tmp / f"tiers_{tag}_{uuid.uuid4().hex[:6]}.py"
    p.write_text(src_text, encoding="utf-8")
    spec = importlib.util.spec_from_file_location(f"b45_tiers_{tag}_{uuid.uuid4().hex[:6]}", p)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _mutate_tiers_assign(src_text: str, target_name: str, value_transform) -> str:
    """AST 赋值节点改写（不依赖源码字面形态）；目标赋值必须恰命中 1 次。"""
    tree = ast.parse(src_text)
    hits = 0
    for node in ast.walk(tree):
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names = [node.target]
        elif isinstance(node, ast.Assign):
            names = [t for t in node.targets if isinstance(t, ast.Name)]
        else:
            continue
        if any(t.id == target_name for t in names):
            expect(node.value is not None, f"tiers 赋值 {target_name} 缺 value")
            node.value = value_transform(node.value)
            hits += 1
    expect(hits == 1, f"tiers 赋值节点 {target_name} 命中 {hits} 次（应恰 1）")
    ast.fix_missing_locations(tree)
    return ast.unparse(tree)


def _synth_tokens(bg: str = "#222224", fg: str = "#e8e8ea",
                  media_bg: str | None = None, media_fg: str | None = None) -> str:
    m_bg = bg if media_bg is None else media_bg
    m_fg = fg if media_fg is None else media_fg
    return (
        ":root { --bg-soft: #f6f8fa; --text: #1b1f24; }\n"
        "@media (prefers-color-scheme: dark) { :root { "
        f"--bg-soft: {m_bg}; --text: {m_fg}; }} }}\n"
        ':root[data-theme="dark"] { '
        f"--bg-soft: {bg}; --text: {fg}; }}\n"
        ':root[data-theme="light"] { --bg-soft: #f6f8fa; --text: #1b1f24; }\n'
    )


_SYNTH_COMPS = ".update-progress { color: var(--text); background: var(--bg-soft); }\n"


def _check_tier_cli(env: Env) -> None:
    script = TESTS_DIR / "selftest_matrix.py"
    base_env = dict(env.subenv)
    for k in ("MATRIX_TIER", "MATRIX_SKIP_MUTATIONS", "MATRIX_PORT_WINDOW",
              "MATRIX_NESTED_BASE", "MATRIX_KEEP"):
        base_env.pop(k, None)

    r_bad = subprocess.run(
        [sys.executable, str(script), "--tier", "bad", "--list-only"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=base_env, timeout=30)
    blob = (r_bad.stdout or "") + (r_bad.stderr or "")
    expect(r_bad.returncode == 2 and "fast" in blob and "full" in blob,
           f"--tier bad 应 rc2 并列出 fast/full：rc={r_bad.returncode} {blob[-300:]}")

    r_list = subprocess.run(
        [sys.executable, str(script), "--list-only"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=base_env, timeout=30)
    out_list = r_list.stdout or ""
    n_fast = len([n for n, _ in CASES if n not in FULL_ONLY_CASES])
    n_full = len(CASES) - n_fast
    expect(r_list.returncode == 0
           and f"共 {len(CASES)} 格（fast: {n_fast} 格，full-only: {n_full} 格）" in out_list,
           f"--list-only 计数不符：rc={r_list.returncode} tail={out_list[-300:]!r}")

    r_fast_list = subprocess.run(
        [sys.executable, str(script), "--tier", "fast", "--list-only"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=base_env, timeout=30)
    out_fast_list = r_fast_list.stdout or ""
    fo_name = sorted(FULL_ONLY_CASES)[0]
    expect(r_fast_list.returncode == 0
           and f"共 {n_fast} 格（tier=fast" in out_fast_list
           and fo_name not in out_fast_list,
           f"--tier fast --list-only 应仅列 fast：tail={out_fast_list[-300:]!r}")

    r_fast = subprocess.run(
        [sys.executable, str(script), "--tier", "fast", "--case", "compile",
         "--port", str(_free_port()), "--allow-dirty"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=base_env, timeout=60)
    out_fast = r_fast.stdout or ""
    expect(r_fast.returncode == 0 and "tier=fast（实跑 1/" in out_fast
           and f"跳过 full-only {len(FULL_ONLY_CASES)} 格，已跳过历史变异子腿）" in out_fast,
           f"--tier fast 摘要缺 tier=fast/跳过计数：rc={r_fast.returncode} "
           f"tail={out_fast[-500:]!r} err={(r_fast.stderr or '')[-300:]!r}")

    # 批46 T3：不传 --tier 且带 --case ⇒ 默认 full（实跑子进程回归）。
    r_def_full = subprocess.run(
        [sys.executable, str(script), "--case", "compile",
         "--port", str(_free_port()), "--allow-dirty"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=base_env, timeout=60)
    out_def_full = r_def_full.stdout or ""
    want_full = f"tier=full（实跑 1/{len(CASES)} 格含历史变异）"
    expect(r_def_full.returncode == 0 and want_full in out_def_full,
           f"无 --tier 带 --case 应默认 full：rc={r_def_full.returncode} "
           f"tail={out_def_full[-500:]!r} err={(r_def_full.stderr or '')[-300:]!r}")


def _check_default_no_case_fast() -> None:
    """批46 T3：不传 --tier 且无 --case/--case-exact ⇒ 默认 fast（纯 CLI 解析）。"""
    import matrix.cli as cli
    captured = {}
    names = {n for n, _ in CASES}
    fast_n = len(names - set(FULL_ONLY_CASES))

    def fake_parallel(args, selected, layout, nested_base):
        captured["tier"] = args.tier
        captured["env_tier"] = os.environ.get("MATRIX_TIER")
        captured["env_skip"] = os.environ.get("MATRIX_SKIP_MUTATIONS")
        captured["selected"] = [n for n, _ in selected]
        return 0

    orig = (cli.print_entry_banner, cli.guard_entry, cli.check_clean_tree,
            cli._run_parallel)
    try:
        cli.print_entry_banner = lambda *a, **k: None
        cli.guard_entry = lambda: None
        cli.check_clean_tree = lambda allow_dirty=False: None
        cli._run_parallel = fake_parallel
        with env_patch(MATRIX_TIER=None, MATRIX_SKIP_MUTATIONS=None), \
                contextlib.redirect_stdout(io.StringIO()):
            rc = cli.main(["--allow-dirty"])
    finally:
        (cli.print_entry_banner, cli.guard_entry, cli.check_clean_tree,
         cli._run_parallel) = orig
    sel = captured.get("selected") or []
    expect(rc == 0 and captured.get("tier") == "fast"
           and captured.get("env_tier") == "fast"
           and captured.get("env_skip") == "1"
           and len(sel) == fast_n
           and not (set(sel) & set(FULL_ONLY_CASES)),
           f"无 --tier 无 --case 应默认 fast：rc={rc} cap={captured} "
           f"n={len(sel)}/{fast_n}")


def _check_mutation_classification() -> None:
    """批46 T3/批47 T3：受控/轻量划分与源码门控实态一致（数量动态取 tiers）。"""
    import inspect
    import matrix.tiers as tiers_mod
    light = set(LIGHTWEIGHT_MUTATION_CASES)
    all_mut = set(MUTATION_CASES)
    names = {n for n, _ in CASES}
    controlled = all_mut - light
    expect(all_mut <= names,
           f"MUTATION_CASES 含未登记格：{sorted(all_mut - names)}")
    expect(light <= all_mut,
           f"LIGHTWEIGHT_MUTATION_CASES 不在 MUTATION_CASES：{sorted(light - all_mut)}")
    expect(len(light) == 7 and len(controlled) >= 21,
           f"变异格划分应为 ≥21 受控/7 轻量（现 {len(controlled)}/{len(light)}）")
    expect(set(tiers_mod.LIGHTWEIGHT_MUTATION_CASES) == light,
           "LIGHTWEIGHT_MUTATION_CASES 与导入常量不一致")
    gated, ungated = set(), set()
    for name, fn in CASES:
        if name not in all_mut:
            continue
        tree = ast.parse(inspect.getsource(inspect.getmodule(fn)))
        hit = any(isinstance(n, ast.Call) and (
            (isinstance(n.func, ast.Name) and n.func.id == "skip_mutations")
            or (isinstance(n.func, ast.Attribute) and n.func.attr == "skip_mutations"))
            for n in ast.walk(tree))
        (gated if hit else ungated).add(name)
    expect(gated == controlled,
           f"受控集与源码门控不符：源码有门控未登记={sorted(gated - controlled)} "
           f"登记受控但无门控={sorted(controlled - gated)}")
    expect(ungated == light,
           f"轻量未门控集与源码实态不符：{sorted(ungated ^ light)}")


def _check_b10_dynamic() -> None:
    from matrix.cases.ops.part4 import _b10_dark_check
    fg, bg, ratio = _b10_dark_check(_synth_tokens(), _SYNTH_COMPS)
    expect(fg == "#e8e8ea" and bg == "#222224" and ratio >= 4.5,
           f"b10 动态解析未接受中性灰黑：{fg}/{bg} ratio={ratio:.2f}")
    try:
        _b10_dark_check(_synth_tokens(fg="#444444"), _SYNTH_COMPS)
        expect(False, "b10 低对比未翻红")
    except CaseError as exc:
        expect("对比度不足" in str(exc), f"b10 低对比翻红位置不符：{exc}")
    try:
        _b10_dark_check(_synth_tokens(media_bg="#262628"), _SYNTH_COMPS)
        expect(False, "b10 双暗块不同步未翻红")
    except CaseError as exc:
        expect("不一致" in str(exc), f"b10 双块不同步翻红位置不符：{exc}")
    actual_tokens = (ASSETS_DIR / "css" / "tokens.css").read_text(encoding="utf-8")
    _b10_dark_check(actual_tokens, webui_css_text())


def _check_full_only_cases() -> None:
    """批65：旧 b35 模块已退役；改锚现存 full-only 用例（b31-wss-client/b60-unit-tests）。"""
    names = {n for n, _ in CASES}
    for name in ("b31-wss-client", "b60-unit-tests"):
        expect(name in FULL_ONLY_CASES and name in names,
               f"现存 full-only 用例缺失或未分层：{name}")


def _check_b44_regex() -> None:
    from matrix.cases.webui.b44_webui_mcp_hardening import _version_anchor_ok
    btxt = (TESTS_DIR / "probes" / "batch6_mobile_drawer_probe.cjs").read_text(
        encoding="utf-8")
    expect(_version_anchor_ok(btxt), "b44 动态版本契约未命中当前 batch6")
    expect(_version_anchor_ok("// top comment\n" + btxt),
           "b44 版本锚仍绑行号（顶部加注释即假红）")
    expect(not _version_anchor_ok(btxt.replace("MQTT_AGENT_VERSION", "SOMETHING_ELSE")),
           "b44 版本锚未拒绝动态读锚缺失")
    expect(not _version_anchor_ok(
        btxt + "\nconst EXPECTED_VERSION = { pre: '1.4.0', post: '9.9.9',"
        " mutation: '9.9.9' };\n"),
        "b44 版本锚未拒绝回潮静态 EXPECTED_VERSION 字面量")


def _check_b27_guard(env: Env) -> None:
    """批69：b27 只做结构化守门（EXEMPT 硬锁 3 + 真实跑通），不查测试源码/输出文案。"""
    from matrix.cases.core import b27_line_budget as b27
    expect(len(b27.EXEMPT) == 3, f"b27 EXEMPT 应恰 3 项：{b27.EXEMPT}")
    b27.case_b27_line_budget(env)


def _check_b27_temp_root(env: Env) -> None:
    """批47 T3：b27 `_check_budgets(root)` 临时根真红变异（801/README 221/SKILL 241）。"""
    from matrix.cases.core.b27_line_budget import _check_budgets
    def mk(tag):
        root = env.tmp / f"b45-budget-{tag}-{uuid.uuid4().hex[:6]}"
        (root / "code").mkdir(parents=True)
        (root / "tests").mkdir(parents=True)
        (root / "README.md").write_text("ok\n", encoding="utf-8")
        (root / "SKILL.md").write_text("ok\n", encoding="utf-8")
        (root / "tests" / "selftest_matrix.py").write_text("ok\n", encoding="utf-8")
        return root
    _check_budgets(mk("base"))
    r1 = mk("file801")
    (r1 / "code" / "over.py").write_text("x = 1\n" * 801, encoding="utf-8")
    try:
        _check_budgets(r1)
        expect(False, "b27 temp-root 801 行未翻红")
    except CaseError as exc:
        expect("物理行" in str(exc) or "800" in str(exc),
               f"b27 temp-root 801 行翻红位置不符：{exc}")
    r2 = mk("readme221")
    (r2 / "README.md").write_text("x\n" * 221, encoding="utf-8")
    try:
        _check_budgets(r2)
        expect(False, "b27 temp-root README 221 未翻红")
    except CaseError as exc:
        expect("README" in str(exc) and "220" in str(exc),
               f"b27 temp-root README 221 翻红位置不符：{exc}")
    r3 = mk("skill241")
    (r3 / "SKILL.md").write_text("x\n" * 241, encoding="utf-8")
    try:
        _check_budgets(r3)
        expect(False, "b27 temp-root SKILL 241 未翻红")
    except CaseError as exc:
        expect("SKILL" in str(exc) and "240" in str(exc),
               f"b27 temp-root SKILL 241 翻红位置不符：{exc}")


def _check_probe_early_cleanup(env: Env) -> None:
    node = shutil.which("node")
    expect(node, "b45 探针早退测试需要 node")
    bad_tree = env.tmp / f"b45-bad-tree-{uuid.uuid4().hex[:6]}"
    shutil.copytree(APP_DIR / "webui", bad_tree / "webui",
                    ignore=shutil.ignore_patterns("__pycache__"))
    webui = bad_tree / "webui"
    group_css = webui / "css" / "group.css"
    gtxt = group_css.read_text(encoding="utf-8")
    for old, new in (
        (".group-msg--short {\n  align-items: center;\n}",
         ".group-msg--short {\n  align-items: flex-start;\n}"),
        (".group-panel__scroll {\n  flex: 1;\n  min-height: 0;\n  overflow-y: auto;"
         "\n  overscroll-behavior: contain;\n  padding: 10px 14px 16px;",
         ".group-panel__scroll { flex: 1; }"),
    ):
        expect(old in gtxt, f"guard 夹具：group.css 缺锚点 {old[:30]!r}")
        gtxt = gtxt.replace(old, new, 1)
    group_css.write_text(gtxt, encoding="utf-8")
    mcp_js = webui / "js" / "pages" / "manage_mcp.js"
    mtxt = mcp_js.read_text(encoding="utf-8")
    safe = "el('span', { class: 'manage-mcp__name mono', attrs: { title: machine }, text: machine })"
    call = "if (data && typeof data === 'object') {"
    expect(safe in mtxt and call in mtxt, "guard 夹具：manage_mcp.js 缺锚点")
    mcp_js.write_text(mtxt.replace(safe, "el('span', {})").replace(call, "if (false) {"),
                      encoding="utf-8")
    comp_js = webui / "js" / "pages" / "space_composer.js"
    ctxt = comp_js.read_text(encoding="utf-8")
    anchor = "const s = chanState[channel];"
    expect(anchor in ctxt, "guard 夹具：space_composer.js 缺锚点")
    comp_js.write_text(ctxt.replace(anchor, "const s = {};"), encoding="utf-8")

    def _names() -> set[str]:
        pats = ("b28-t1-mutation-*", "b38-mut-*", "b39-mut-*", "b40-mut-*",
                "b42-ux-mut-*", "b38-shots-*", "b39-shots-*")
        out: set[str] = set()
        for pat in pats:
            out |= {p.name for p in env.tmp.glob(pat)}
        return out

    before = _names()
    harness = TESTS_DIR / "probes" / "b28_cdp_harness.cjs"
    script = ("const H=require(" + json.dumps(str(harness)) + ");"
              "const r=H.prepareMutation(" + json.dumps(str(bad_tree)) + ",'avatar');"
              "console.log(JSON.stringify(r));")
    r = subprocess.run([node, "-e", script], capture_output=True, text=True,
                       encoding="utf-8", errors="replace", timeout=30,
                       cwd=str(HERE), env=env.subenv)
    expect(r.returncode == 0, f"harness 早退脚本失败：{r.stderr[-300:]!r}")
    res = json.loads((r.stdout or "").strip().splitlines()[-1])
    expect(res.get("ok") is False, f"harness 早退应返回 ok=false：{res!r}")
    for probe, args in (
        ("b38_space_initial_bottom_probe.cjs", ["--mutate", "smooth", str(bad_tree)]),
        ("b39_mcp_enroll_ui_probe.cjs", ["--mutate", "xss", str(bad_tree)]),
        ("b40_lifecycle_ui_probe.cjs", ["--mutate", "rename-stale", str(bad_tree)]),
        ("b42_mobile_ux_probe.cjs", ["--mutate", "chan-reset", str(bad_tree)]),
    ):
        rp = subprocess.run([node, str(TESTS_DIR / "probes" / probe), *args],
                            capture_output=True, text=True, encoding="utf-8",
                            errors="replace", timeout=60, cwd=str(HERE),
                            env=env.subenv)
        expect(rp.returncode in (1, 3),
               f"{probe} 坏锚早退应 rc1/3：{rp.returncode} {rp.stderr[-300:]!r}")
    after = _names()
    expect(after == before,
           f"探针早退后 env.tmp 残留临时目录：{sorted(after - before)}")


_CDP_WRAPPERS = (
    "b28_webui_guard.py", "b38_space_bottom.py", "b39_mcp_enroll_ui.py",
    "b40_lifecycle_ui.py", "b42_mobile_ux.py", "b43_webui_redesign.py",
    "b43_webui_swr.py", "b48_webui_seat_crud.py",
    "b44_webui_mcp_hardening.py", "part3.py",
)

_CDP_GATE_CHILD = r'''
import json, sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from matrix.cdp_gate import cdp_browser_slot
mode = sys.argv[2]
if mode == "hold":
    ready = Path(sys.argv[3])
    with cdp_browser_slot("hold-child", timeout_s=10.0) as info:
        ready.write_text(json.dumps(info), encoding="utf-8")
        time.sleep(60)
else:
    tag, hold = sys.argv[3], float(sys.argv[4])
    with cdp_browser_slot(tag, timeout_s=30.0) as info:
        t1 = time.time()
        time.sleep(hold)
        t2 = time.time()
    print(json.dumps({"tag": tag, "enabled": info.get("enabled"),
                      "slot": info.get("slot"), "enter": t1, "exit": t2}))
'''


def _check_cdp_gate(env: Env) -> None:
    expect(1 <= DEFAULT_CDP_MAX_CONCURRENCY <= 2,
           f"DEFAULT_CDP_MAX_CONCURRENCY 应 ≤2：{DEFAULT_CDP_MAX_CONCURRENCY}")
    gate_src = (TESTS_DIR / "matrix" / "cdp_gate.py").read_text(encoding="utf-8")
    sup_src = (TESTS_DIR / "matrix" / "supervisor.py").read_text(encoding="utf-8")
    worker_src = (TESTS_DIR / "matrix" / "worker.py").read_text(encoding="utf-8")
    env_src = (TESTS_DIR / "matrix" / "env.py").read_text(encoding="utf-8")
    low = gate_src.lower()
    for token in ("auto_retry", "auto-retry", "retry_on", "retrying",
                  "tenacity", "max_retries", "retry"):
        expect(token not in low, f"cdp_gate.py 含自动重试包装：{token}")
    for token in ("auto_retry", "auto-retry", "retry_on", "retrying", "tenacity"):
        expect(token not in sup_src.lower(),
               f"supervisor.py 含自动重试包装：{token}")
    expect("cdp_gate_dir" in sup_src and "MATRIX_CDP_GATE_DIR" in sup_src,
           "supervisor.py 未创建/透传 cdp-gate 目录")
    expect("MATRIX_CDP_GATE_DIR" in worker_src,
           "worker.py 未注入 MATRIX_CDP_GATE_DIR")
    expect("MATRIX_CDP_GATE_DIR" in env_src,
           "env.py 未透传 MATRIX_CDP_GATE_DIR")

    with env_patch(MATRIX_CDP_GATE_DIR=None, MATRIX_CDP_MAX_CONCURRENCY=None):
        for empty in (None, ""):
            with env_patch(MATRIX_CDP_GATE_DIR=empty):
                with cdp_browser_slot("off") as info:
                    expect(info == {"enabled": False},
                           f"闸门未设目录应零开销直通：{info}")
        probe = env.tmp / "b45-cdp-gate-probe.py"
        probe.write_text(_CDP_GATE_CHILD, encoding="utf-8")
        base_env = dict(env.subenv)
        base_env.pop("MATRIX_CDP_MAX_CONCURRENCY", None)
        gate_dir = env.tmp / "b45-cdp-gate-conc"
        base_env["MATRIX_CDP_GATE_DIR"] = str(gate_dir)
        procs = [subprocess.Popen(
            [sys.executable, str(probe), str(TESTS_DIR), "conc", f"c{i}", "0.6"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            encoding="utf-8", errors="replace", cwd=str(HERE), env=base_env)
            for i in range(4)]
        rows = []
        for p in procs:
            out, err = p.communicate(timeout=30)
            expect(p.returncode == 0,
                   f"闸门并发子进程失败 rc={p.returncode} {err[-300:]!r}")
            rows.append(json.loads(out.strip().splitlines()[-1]))
        events = []
        for r in rows:
            expect(r.get("enabled") is True and r.get("slot") in (0, 1),
                   f"并发子进程未取得槽位：{r}")
            events.append((float(r["enter"]), 1))
            events.append((float(r["exit"]), -1))
        events.sort(key=lambda x: (x[0], x[1]))
        cur = peak = 0
        for _t, delta in events:
            cur += delta
            peak = max(peak, cur)
        expect(peak <= 2, f"CDP 闸门并发峰值 {peak} > 2")
        expect(peak >= 2, f"CDP 闸门并发峰值 {peak} < 2（未形成并发）")
        expect((gate_dir / "slot-0").is_file() and (gate_dir / "slot-1").is_file(),
               "闸门槽位文件应在释放后保留（不删文件防 inode 竞态）")

        kill_dir = env.tmp / "b45-cdp-gate-kill"
        ready = env.tmp / f"b45-cdp-gate-ready-{uuid.uuid4().hex[:6]}.json"
        kenv = dict(base_env)
        kenv["MATRIX_CDP_GATE_DIR"] = str(kill_dir)
        kenv["MATRIX_CDP_MAX_CONCURRENCY"] = "1"
        holder = subprocess.Popen(
            [sys.executable, str(probe), str(TESTS_DIR), "hold", str(ready)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            cwd=str(HERE), env=kenv)
        try:
            deadline = time.monotonic() + 10.0
            while not ready.exists():
                if holder.poll() is not None:
                    raise CaseError(f"持槽子进程提前退出 rc={holder.returncode}")
                if time.monotonic() > deadline:
                    raise CaseError("持槽子进程 10s 未就绪")
                time.sleep(0.05)
            with env_patch(MATRIX_CDP_GATE_DIR=str(kill_dir),
                           MATRIX_CDP_MAX_CONCURRENCY="1"):
                t0 = time.monotonic()
                try:
                    with cdp_browser_slot("timeout-probe", timeout_s=0.3):
                        expect(False, "槽位被占时不应取得锁")
                except RuntimeError as exc:
                    msg = str(exc)
                    expect("CDP" in msg and "超时" in msg and "timeout-probe" in msg,
                           f"闸门超时报错不明确：{msg!r}")
                    expect(time.monotonic() - t0 >= 0.25,
                           "闸门超时未等待到 timeout_s")
                holder.kill()
                holder.wait(timeout=10)
                with cdp_browser_slot("reacquire", timeout_s=5.0) as info:
                    expect(info.get("enabled") is True and info.get("slot") == 0,
                           f"强杀后槽位未立即释放可重获：{info}")
                expect((kill_dir / "slot-0").is_file(),
                       "强杀重获后槽位文件不应被删除")
        finally:
            if holder.poll() is None:
                holder.kill()
                try:
                    holder.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pass


def _check_cdp_wrappers() -> None:
    root = TESTS_DIR / "matrix" / "cases" / "webui"
    sources = {}
    for name in _CDP_WRAPPERS:
        p = root / name
        expect(p.is_file(), f"CDP wrapper 缺失：{p}")
        sources[name] = p.read_text(encoding="utf-8")
    for name in _CDP_WRAPPERS:
        min_calls = 2 if name == "b44_webui_mcp_hardening.py" else 1
        expect(sources[name].count("with cdp_browser_slot(") >= min_calls,
               f"{name} 未接入 cdp_browser_slot（需 ≥{min_calls} 处）")
    for name, src in sources.items():
        if "--batch" in src or "--mutates" in src:
            expect("cdp_browser_slot" in src,
                   f"{name} 使用 --batch/--mutates 多腿但未接入 cdp_browser_slot")


def _check_default_jobs_contract(env: Env) -> None:
    """批54 T2：default_jobs / MATRIX_JOBS / --port⇒1 兼容 / CDP 探针端口段。"""
    import matrix.cli as cli
    orig = (cli.print_entry_banner, cli.guard_entry, cli.check_clean_tree,
            cli._run_parallel, cli._run_serial)
    try:
      with env_patch(MATRIX_JOBS=None, MATRIX_TIER=None,
                     MATRIX_SKIP_MUTATIONS=None, MATRIX_KEEP=None):
        for cpus, want in ((20, 6), (16, 6), (12, 6), (8, 4), (6, 3),
                           (4, 2), (2, 1), (1, 1)):
            got = cli.default_jobs(cpus)
            expect(got == want, f"default_jobs({cpus}) 应 {want}，实得 {got}")
        os.environ["MATRIX_JOBS"] = "3"
        expect(cli.default_jobs(20) == 3, "MATRIX_JOBS 覆写应返回 3")
        for bad in ("0", "9", "-1", "abc", "1.5"):
            os.environ["MATRIX_JOBS"] = bad
            try:
                cli.default_jobs(20)
                expect(False, f"MATRIX_JOBS={bad!r} 应拒绝")
            except ValueError as exc:
                expect("MATRIX_JOBS" in str(exc),
                       f"MATRIX_JOBS={bad!r} 拒绝文案缺变量名：{exc}")
        os.environ.pop("MATRIX_JOBS", None)

        captured = {}
        def fake_parallel(args, selected, layout, nested_base):
            captured.update(jobs=args.jobs, port=args.port, mode="parallel", layout_n=len(layout))
            return 0
        def fake_serial(args, selected):
            captured.update(jobs=args.jobs, port=args.port, mode="serial")
            return 0
        cli.print_entry_banner = lambda *a, **k: None
        cli.guard_entry = lambda: None
        cli.check_clean_tree = lambda allow_dirty=False: None
        cli._run_parallel = fake_parallel
        cli._run_serial = fake_serial
        with contextlib.redirect_stdout(io.StringIO()):
            rc = cli.main(["--allow-dirty"])
        expect(rc == 0 and captured.get("jobs") == cli.default_jobs()
               and captured.get("jobs", 0) >= 1,
               f"默认自适应 jobs 不符：rc={rc} cap={captured} "
               f"want={cli.default_jobs()}")
        os.environ["MATRIX_JOBS"] = "3"
        captured.clear()
        with contextlib.redirect_stdout(io.StringIO()):
            rc = cli.main(["--allow-dirty"])
        expect(rc == 0 and captured.get("jobs") == 3
               and captured.get("mode") == "parallel",
               f"MATRIX_JOBS=3 未生效：rc={rc} cap={captured}")
        os.environ["MATRIX_JOBS"] = "4"
        captured.clear()
        with contextlib.redirect_stdout(io.StringIO()):
            rc = cli.main(["--port", "19200", "--allow-dirty"])
        expect(rc == 0 and captured.get("jobs") == 1
               and captured.get("port") == 19200
               and captured.get("mode") == "serial",
               f"仅 --port 应强制 jobs=1：rc={rc} cap={captured}")
        os.environ.pop("MATRIX_JOBS", None)
        captured.clear()
        with contextlib.redirect_stdout(io.StringIO()):
            rc = cli.main(["--jobs", "2", "--allow-dirty"])
        expect(rc == 0 and captured.get("jobs") == 2
               and captured.get("mode") == "parallel",
               f"显式 --jobs 2 未生效：rc={rc} cap={captured}")

        base_env = dict(env.subenv)
        for k in ("MATRIX_JOBS", "MATRIX_TIER", "MATRIX_SKIP_MUTATIONS",
                  "MATRIX_PORT_WINDOW", "MATRIX_NESTED_BASE", "MATRIX_KEEP"):
            base_env.pop(k, None)
        script = TESTS_DIR / "selftest_matrix.py"
        r_bad = subprocess.run(
            [sys.executable, str(script), "--jobs", "4",
             "--port", str(_free_port()), "--case-exact", "compile",
             "--allow-dirty"],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            cwd=str(HERE), env=base_env, timeout=30)
        bad_text = (r_bad.stdout or "") + (r_bad.stderr or "")
        expect(r_bad.returncode == 2
               and ("仅与 --jobs 1 同用" in bad_text or "不得并用" in bad_text),
               f"--jobs 4 --port 应 rc2：rc={r_bad.returncode} {bad_text[-300:]}")
        bad_env = dict(base_env)
        bad_env["MATRIX_JOBS"] = "9"
        r_env = subprocess.run(
            [sys.executable, str(script), "--check-entry-only", "--allow-dirty"],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            cwd=str(HERE), env=bad_env, timeout=30)
        env_text = (r_env.stdout or "") + (r_env.stderr or "")
        expect(r_env.returncode == 2 and "MATRIX_JOBS" in env_text,
               f"MATRIX_JOBS=9 应 rc2 并点名：rc={r_env.returncode} "
               f"{env_text[-300:]}")
    finally:
        (cli.print_entry_banner, cli.guard_entry, cli.check_clean_tree,
         cli._run_parallel, cli._run_serial) = orig


def _check_cdp_probe_ports() -> None:
    """批54 T2 / 批69：CDP 探针 debugPort 赋值表达式用 Node 实算校验 35000–44999。"""
    names = ("b28_cdp_harness.cjs", "b28_cdp_session.cjs",
             "batch6_mobile_drawer_probe.cjs")
    node = shutil.which("node")
    expect(node, "CDP 探针端口检查需要 node")
    samples = [0.0, 0.5, 0.9999999] + [((i * 7919) % 1000) / 1000.0 for i in range(100)]
    for name in names:
        p = TESTS_DIR / "probes" / name
        expect(p.is_file(), f"CDP 探针缺失：{name}")
        src = p.read_text(encoding="utf-8")
        exprs = [m.group(1).strip() for m in re.finditer(
            r"(?:handle\.)?debugPort\s*=\s*([^;\n]+);", src)
            if "Math.random" in m.group(1)]
        expect(exprs, f"{name} 未提取到随机 debugPort 赋值表达式")
        js = (
            "const exprs=" + json.dumps(exprs) + ";const vs=" + json.dumps(samples) + ";"
            "const out=[];for(const e of exprs){const f=new Function('return ('+e+')');"
            "for(const v of vs){Math.random=()=>v;out.push(f());}}"
            "console.log(JSON.stringify(out));"
        )
        r = subprocess.run([node, "-e", js], capture_output=True, text=True,
                           encoding="utf-8", errors="replace", timeout=30)
        expect(r.returncode == 0, f"{name} 端口表达式求值失败：{r.stderr[-300:]!r}")
        vals = json.loads((r.stdout or "").strip().splitlines()[-1])
        expect(len(vals) == len(exprs) * len(samples), f"{name} 采样数不符：{len(vals)}")
        bad = [v for v in vals if not (isinstance(v, int) and 35000 <= v <= 44999)]
        expect(not bad, f"{name} 随机 debugPort 越界/非整：{bad[:5]}")


def case_b45_matrix_tier_guard(env: Env) -> None:
    res = _validate_tier_config(CASES, CASE_DEPENDS, FIXTURE_PROVIDERS,
                                _CASE_WEIGHTS_FAST,
                                importlib.import_module("matrix.tiers"),
                                weights_full=_CASE_WEIGHTS)
    expect(tier_summary_line("fast", len(res["fast"]), len(CASES))
           .startswith("tier=fast（实跑 "), "fast 摘要模板缺 tier=fast")
    expect(tier_summary_line("full", len(CASES), len(CASES))
           .startswith("tier=full（全量 "), "full 摘要模板缺 tier=full")
    _check_tier_cli(env)
    _check_default_no_case_fast()
    _check_default_jobs_contract(env)
    _check_cdp_probe_ports()
    _check_mutation_classification()
    _check_cdp_gate(env)
    _check_cdp_wrappers()
    _check_b10_dynamic()
    _check_full_only_cases()
    _check_b44_regex()
    _check_b27_guard(env)
    _check_probe_early_cleanup(env)

    if not skip_mutations():
        tiers_src = (TESTS_DIR / "matrix" / "tiers.py").read_text(encoding="utf-8")
        # M1：把核心守门 compile 并进 FULL_ONLY_CASES ⇒ 必红（required/fast 铁律）
        mut1 = _mutate_tiers_assign(
            tiers_src, "FULL_ONLY_CASES",
            lambda old: ast.BinOp(left=old, op=ast.BitOr(),
                                  right=ast.parse('{"compile"}', mode="eval").body))
        expect(mut1 != tiers_src, "guard 变异 M1 未改变 tiers 源码")
        mod1 = _load_tiers_copy(mut1, env.tmp, "m1")
        try:
            _validate_tier_config(CASES, CASE_DEPENDS, FIXTURE_PROVIDERS,
                                  _CASE_WEIGHTS_FAST, mod1,
                                  weights_full=_CASE_WEIGHTS)
            expect(False, "guard 变异 M1 未翻红（FULL_ONLY 塞 required）")
        except CaseError as exc:
            expect("fast" in str(exc) or "依赖簇" in str(exc),
                   f"guard 变异 M1 翻红位置不符：{exc}")
        # M2：把 FAST_WEIGHT_CAP 压到 1.0 ⇒ fast 总权超限必红
        mut2 = _mutate_tiers_assign(tiers_src, "FAST_WEIGHT_CAP",
                                    lambda _old: ast.Constant(value=1.0))
        expect(mut2 != tiers_src, "guard 变异 M2 未改变 tiers 源码")
        mod2 = _load_tiers_copy(mut2, env.tmp, "m2")
        try:
            _validate_tier_config(CASES, CASE_DEPENDS, FIXTURE_PROVIDERS,
                                  _CASE_WEIGHTS_FAST, mod2,
                                  weights_full=_CASE_WEIGHTS)
            expect(False, "guard 变异 M2 未翻红（权重上限破坏）")
        except CaseError as exc:
            expect("总权" in str(exc) or "上限" in str(exc),
                   f"guard 变异 M2 翻红位置不符：{exc}")
        # M3/M4：b27 temp-root 801 行 / README 221 + SKILL 241 真红
        _check_b27_temp_root(env)
        print("      · b45-matrix-tier-guard：M1（FULL_ONLY 塞 required）/ "
              "M2（FAST_WEIGHT_CAP=1.0）/ M3（801 行）/ M4（README 221 + SKILL 241）"
              "真红变异均成立")
    else:
        print("      · b45-matrix-tier-guard：fast 跳过真红变异")

    print(f"[b45-matrix-tier-guard] fast {len(res['fast'])}/{len(CASES)} 格，"
          f"总权 {res['total']:.1f}/{FAST_WEIGHT_CAP:.0f}s；"
          f"full-only {len(res['full_only'])} 格；"
          f"变异分类 {len(MUTATION_CASES) - len(LIGHTWEIGHT_MUTATION_CASES)} 受控/"
          f"{len(LIGHTWEIGHT_MUTATION_CASES)} 轻量；默认档 full/fast；"
          f"_CASE_WEIGHTS 覆盖/无孤儿；CDP 闸门并发/强杀/超时；"
          f"default_jobs/MATRIX_JOBS/--port⇒1/CDP 35000 段；"
          f"tier CLI/摘要、b10/full-only/b44/b27、探针早退清漏全绿")
