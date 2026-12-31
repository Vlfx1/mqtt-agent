"""b61-v2-wake-conformance-and-p3：批61 T3 验收格（fast）。

覆盖：
  · V-2-3：`wake_v2_vectors.json` 12 组结构 + Python 参考校验全绿 + Node
    (`node --test wake_v2_verify.mjs`) 同源 JSON 全绿 + 纯函数名齐备 + AST 纯 stdlib；
  · 变异红锚：force=true / 坏帧推游标 / 未投递先 ack / 缺组（Py）+ Node 变异红；
  · V-3-2：`deploy/README.md` 计数、`uia_worker.ps1` 短标题守卫+BOM+WinPS AST、
    `hook-handler.mjs` 原子写、`confsel_bundle` `references/` EXTRA 变异证红、
    Gemini `0.5.0` / AGY `1.17.0` 与主仓版本 `2.3.0` 对齐。
"""
from __future__ import annotations

import ast
import json
import os
import re
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import expect  # noqa: E402
from matrix.env import Env  # noqa: E402
from matrix.paths import APP_DIR, REPO_ROOT, TESTS_DIR  # noqa: E402
from matrix.ports import _free_port  # noqa: E402
from matrix.tiers import skip_mutations  # noqa: E402

VEC_PATH = TESTS_DIR / "conformance" / "v2" / "wake_v2_vectors.json"
VERIFY_JS = TESTS_DIR / "conformance" / "v2" / "wake_v2_verify.mjs"
GROUP_IDS = (
    "lease_acquire_and_response", "lease_persist_restart", "lease_renew_and_ttl",
    "lease_conflict_and_probe", "http_error_classification",
    "sse_frame_cursor_and_envelope", "sse_idle_and_clock_jump", "oversize_handling",
    "dedup_and_ack", "credentials_and_host_readiness", "lease_lost_and_offline",
    "multi_seat_config_and_security",
)
REQUIRED_FN = (
    "classify_wake_http_error", "should_advance_cursor", "evaluate_clock_jump",
    "validate_lease_response", "should_ack_delivery", "check_no_secret_leak",
)


def _node() -> str:
    node = shutil.which("node")
    expect(node, "未找到 node（wake_v2_verify.mjs 需 Node）")
    return node


def _subenv(env: Env, **extra: str) -> dict:
    merged = dict(os.environ)
    merged.update(env.subenv or {})
    merged.update(extra)
    return merged


def _run_node(env: Env, vectors_path: Path | None = None, cwd: Path | None = None):
    node = _node()
    extra = {"WAKE_V2_VECTORS_PATH": str(vectors_path)} if vectors_path else {}
    return subprocess.run(
        [node, "--test", str(VERIFY_JS)], cwd=str(cwd or env.tmp),
        env=_subenv(env, **extra), capture_output=True, text=True,
        encoding="utf-8", errors="replace", timeout=60)


def _case_by_id(data: dict, cid: str) -> dict:
    for group in data.get("groups", []):
        for case in group.get("cases", []):
            if case.get("id") == cid:
                return case
    raise AssertionError(f"向量缺少用例 {cid}")


def _check_python_vectors() -> dict:
    import v2_wake_conformance as wc
    for name in REQUIRED_FN:
        expect(callable(getattr(wc, name, None)), f"v2_wake_conformance 缺纯函数：{name}")
    raw = VEC_PATH.read_bytes()
    expect(not raw.startswith(b"\xef\xbb\xbf"), "wake_v2_vectors.json 不应带 BOM")
    data = json.loads(raw.decode("utf-8"))
    expect(len(data.get("groups", [])) == 12, "向量必须恰含 12 组")
    expect(tuple(g.get("group_id") for g in data["groups"]) == GROUP_IDS,
           "12 组 group_id/顺序不符")
    expect(not wc.validate_structure(data), f"向量结构校验失败：{wc.validate_structure(data)}")
    passed, failures = wc.run_conformance(data)
    total = sum(len(g["cases"]) for g in data["groups"])
    expect(total >= 100, f"向量用例过少：{total}")
    expect(not failures, f"Python 参考校验失败（{len(failures)}）：{failures[:5]}")
    expect(passed == total, f"Python 通过数 {passed} != {total}")
    # AST：纯 stdlib（不 import 任何业务模块）
    tree = ast.parse((APP_DIR / "v2_wake_conformance.py").read_text(encoding="utf-8"))
    mods = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            mods.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            mods.add((node.module or "").split(".")[0])
    allowed = set(sys.stdlib_module_names) | {"__future__"}
    expect(mods <= allowed, f"v2_wake_conformance 非纯 stdlib import：{sorted(mods - allowed)}")
    return data


def _check_js_vectors(env: Env) -> None:
    res = _run_node(env)
    out = (res.stdout or "") + (res.stderr or "")
    expect(res.returncode == 0, f"Node wake_v2_verify.mjs 失败 rc={res.returncode}：{out[-1200:]}")
    expect("fail 0" in out or "failing 0" in out or "pass 3" in out,
           f"Node 验证输出异常：{out[-800:]}")


def _check_vector_mutations(env: Env) -> None:
    import v2_wake_conformance as wc
    base = json.loads(VEC_PATH.read_text(encoding="utf-8"))
    cases = [
        ("force", lambda d: _case_by_id(d, "g04_probe_force_forbidden")["expect"].__setitem__("ok", True)),
        ("cursor", lambda d: _case_by_id(d, "g06_message_bad_frame_id_still_deliver")["expect"].__setitem__("advance", True)),
        ("ack", lambda d: _case_by_id(d, "g09_credentials_not_ready_no_ack")["expect"].__setitem__("ack", True)),
        ("missing_group", lambda d: d["groups"].pop()),
    ]
    for label, mut in cases:
        data = json.loads(json.dumps(base))
        mut(data)
        passed, failures = wc.run_conformance(data)
        expect(failures, f"Python 变异未翻红：{label}（passed={passed}）")
    # Node 端也吃同一份被污染 JSON：force 变异必须非 0
    bad = json.loads(json.dumps(base))
    _case_by_id(bad, "g04_probe_force_forbidden")["expect"]["ok"] = True
    mut_path = env.tmp / f"b61-wake-mut-{uuid.uuid4().hex[:6]}.json"
    mut_path.write_text(json.dumps(bad, ensure_ascii=False), encoding="utf-8")
    res = _run_node(env, vectors_path=mut_path)
    expect(res.returncode != 0, "Node 变异未翻红（force 注入后仍 rc0）")


def _parse_nginx(block_text: str):
    """结构化解析 nginx 代码块：去注释后按 ; { } 切出顶层指令与 if 块 (条件, 块内指令)。"""
    src = "\n".join(ln.split("#", 1)[0] for ln in block_text.splitlines())
    top, ifs, buf, stack = [], [], [], []
    cur, cond = top, None
    for t in re.findall(r"[^{};]+|[{};]", src):
        if t == ";":
            d = re.sub(r"\s+", " ", " ".join(buf)).strip()
            if d:
                cur.append(d)
            buf = []
        elif t == "{":
            c = re.sub(r"\s+", " ", " ".join(buf)).strip(); buf = []
            body = []
            if c.startswith("if "):
                ifs.append((c, body))
            stack.append((cur, cond)); cur, cond = body, c
        elif t == "}":
            buf = []
            if stack:
                cur, cond = stack.pop()
        else:
            buf.append(t)
    return top, ifs


def _nginx_mtls_ok(block_text: str) -> bool:
    top, ifs = _parse_nginx(block_text)
    uri_ifs = [(c, b) for c, b in ifs if c.startswith("if ($uri ~")]
    cert_ifs = [(c, b) for c, b in ifs if "ssl_client_verify" in c]
    deny = [(c, b) for c, b in ifs if re.search(r"if \(\$need_mtls\s*=\s*1\)", c)]
    return (any(d.split()[0] == "ssl_verify_client" and len(d.split()) > 1
                and d.split()[1] in ("optional", "on") for d in top)
            and "set $need_mtls 1" in top
            and len(uri_ifs) == 4 and all("set $need_mtls 0" in b for _, b in uri_ifs)
            and len(cert_ifs) == 1 and "set $need_mtls 0" in cert_ifs[0][1]
            and sum("set $need_mtls 0" in b for _, b in ifs) == 5
            and len(deny) == 1 and "return 403" in deny[0][1])


def _check_deploy_readme() -> None:
    # 批69：nginx 示例块按指令/块语义解析（不绑行窗/相邻顺序），并带红锚自检。
    text = (REPO_ROOT / "deploy" / "README.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```nginx\s*\n(.*?)```", text, re.S)
    hit = [b for b in blocks
           if any(d.split()[0] == "ssl_verify_client" for d in _parse_nginx(b)[0])]
    expect(len(hit) == 1, f"deploy/README.md 含 ssl_verify_client 指令的 nginx 代码块应恰 1 个：{len(hit)}")
    expect(_nginx_mtls_ok(hit[0]),
           f"deploy/README.md nginx mTLS 示例结构不符：{hit[0][:200]!r}")
    mut = hit[0].replace("return 403", "return 200")
    expect(mut != hit[0] and not _nginx_mtls_ok(mut),
           "nginx 解析器红锚自检失败：去掉 return 403 后仍判通过")


def _ps_func(src: str, name: str) -> str:
    i = src.index(f"function {name}(")
    j = src.index("{", i)
    depth = 0
    for k in range(j, len(src)):
        if src[k] == "{":
            depth += 1
        elif src[k] == "}":
            depth -= 1
            if depth == 0:
                return src[i:k + 1]
    raise AssertionError(f"uia_worker.ps1 函数 {name} 花括号不配对")


def _check_uia_worker(env: Env) -> None:
    path = REPO_ROOT / "code" / "hooks" / "gemini" / "plugin" / "win" / "uia_worker.ps1"
    raw = path.read_bytes()
    expect(raw.startswith(b"\xef\xbb\xbf"), "uia_worker.ps1 丢 UTF-8 BOM")
    text = raw.decode("utf-8-sig")
    # 跨平台无条件结构校验（花括号配对提取 + 短标题守卫结构正则，无 powershell.exe 平台也硬断言）
    norm_fn = _ps_func(text, "Norm")
    title_fn = _ps_func(text, "Test-DocTitle")
    expect(len(norm_fn) > 10 and len(title_fn) > 40
           and re.search(r"\$want\.Length\s*-ge\s*4", title_fn) is not None
           and ".StartsWith(" in title_fn,
           "uia_worker.ps1 Test-DocTitle 短标题守卫结构缺失")
    ps = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32" / "WindowsPowerShell" / "v1.0" / "powershell.exe"
    if ps.is_file():
        script = ("$errs=$null; $t=$null; [void][System.Management.Automation.Language.Parser]"
                  "::ParseFile($env:MQTT_UIA_WORKER, [ref]$t, [ref]$errs); "
                  "Write-Output ('AST_ERRORS=' + $errs.Count)")
        r = subprocess.run(
            [str(ps), "-NoProfile", "-Command", script],
            env=_subenv(env, MQTT_UIA_WORKER=str(path)), capture_output=True, text=True,
            encoding="utf-8", errors="replace", timeout=30)
        out = (r.stdout or "") + (r.stderr or "")
        expect(r.returncode == 0 and "AST_ERRORS=0" in out,
               f"uia_worker.ps1 WinPS AST 失败 rc={r.returncode}：{out[-500:]}")
        # 真实执行 Test-DocTitle：<4 字符短标题拒绝、长标题/精确标题/Document 分支匹配。
        behavior = (
            "$ErrorActionPreference='Stop'\n"
            "Add-Type -AssemblyName UIAutomationClient, UIAutomationTypes\n"
            + norm_fn + "\n" + title_fn + "\n"
            + "function New-Win([string]$name, [string[]]$docs = @()) {\n"
              "  $w = [pscustomobject]@{ Current = [pscustomobject]@{ Name = $name }; Docs = $docs }\n"
              "  $w | Add-Member -MemberType ScriptMethod -Name FindAll -Value {\n"
              "    param($scope, $cond)\n"
              "    $out = @(); foreach ($d in $this.Docs) { $out += [pscustomobject]@{ Current = [pscustomobject]@{ Name = $d } } }; return $out }\n"
              "  return $w }\n"
              "$r = @()\n"
              "$r += [bool](Test-DocTitle (New-Win 'Alpha Beta - Google Gemini') 'alpha beta')\n"
              "$r += [bool](Test-DocTitle (New-Win 'Alpha Beta - Google Gemini') 'alp')\n"
              "$r += [bool](Test-DocTitle (New-Win 'Alpha Beta') 'alpha beta')\n"
              "$r += [bool](Test-DocTitle (New-Win 'Other Window' @('Alpha Beta - Google Gemini')) 'alpha beta')\n"
              "$r += [bool](Test-DocTitle (New-Win 'Other Window' @('Alpha Beta - Google Gemini')) 'alp')\n"
              "Write-Output ('TITLE_RESULTS=' + (($r | ForEach-Object { if ($_) { '1' } else { '0' } }) -join ','))\n"
        )
        rb = subprocess.run([str(ps), "-NoProfile", "-Command", behavior],
                            capture_output=True, text=True, encoding="utf-8",
                            errors="replace", timeout=30)
        ob = (rb.stdout or "") + (rb.stderr or "")
        expect(rb.returncode == 0 and "TITLE_RESULTS=1,0,1,1,0" in ob,
               f"uia_worker.ps1 Test-DocTitle 短标题守卫行为不符 rc={rb.returncode}：{ob[-500:]}")


def _check_hook_atomic(env: Env) -> None:
    # 批66 R-5：提取函数源码交由 Node 真实执行原子写与权限行为验证（不绑内部变量名/参数名）
    src = (REPO_ROOT / "code" / "hooks" / "antigravity" / "plugin" / "hooks" /
           "hook-handler.mjs").read_text(encoding="utf-8")
    i = src.index("function writeStampAtomic(")
    open_i = src.index("{", i)
    depth, j = 0, open_i
    while j < len(src):
        if src[j] == "{":
            depth += 1
        elif src[j] == "}":
            depth -= 1
            if depth == 0:
                break
        j += 1
    fn_src = src[i:j + 1]
    expect("rename" in fn_src and "chmod" in fn_src, "stamp 写函数未走 rename+chmod 权限语义")
    root = env.tmp / f"b66-atomic-{uuid.uuid4().hex[:8]}"
    root.mkdir(parents=True, exist_ok=True)
    mod_p, target = root / "stamp.cjs", root / "stamp.json"
    mod_p.write_text('const fs = require("node:fs");\n' + fn_src
                     + "\nmodule.exports = writeStampAtomic;\n", encoding="utf-8")
    driver = (
        "const fs = require('node:fs'), path = require('node:path');"
        "const w = require(process.argv[1]), target = process.argv[2];"
        "for (let k = 0; k < 20; k++) {"
        "  const val = { seq: k, pad: 'x'.repeat(1000 + k * 37) };"
        "  w(target, val);"
        "  const back = JSON.parse(fs.readFileSync(target, 'utf8'));"
        "  if (back.seq !== k || back.pad.length !== val.pad.length) throw new Error('torn write');"
        "}"
        "const left = fs.readdirSync(path.dirname(target)).filter(n => n.endsWith('.tmp'));"
        "if (left.length) throw new Error('leftover tmp: ' + left.join(','));"
        "const mode = fs.statSync(target).mode & 0o777;"
        "if (process.platform !== 'win32' && (mode & 0o077) !== 0) throw new Error('bad mode ' + mode.toString(8));"
        "console.log('ATOMIC_BEHAVIOR_OK');"
    )
    node = shutil.which("node")
    expect(node, "缺 node 无法执行 stamp 原子写行为验证")
    r = subprocess.run([node, "-e", driver, str(mod_p), str(target)],
                       capture_output=True, text=True, encoding="utf-8", timeout=40)
    expect(r.returncode == 0 and "ATOMIC_BEHAVIOR_OK" in (r.stdout or ""),
           f"stamp 原子写行为探针失败：rc={r.returncode} {r.stderr[-400:]}")


def _check_confsel_references_extra(env: Env) -> None:
    import confsel_bundle as cb
    root = env.tmp / f"b61-bundle-refs-{uuid.uuid4().hex[:6]}"
    repo, anchor = root / "repo", root / "anchor"
    (repo / "references").mkdir(parents=True)
    (anchor / "scripts").mkdir(parents=True)
    (anchor / "references").mkdir(parents=True)
    for name in ("README.md", "known.md"):
        (repo / "references" / name).write_text(f"# {name}\n", encoding="utf-8")
        (anchor / "references" / name).write_text(f"# {name}\n", encoding="utf-8")
    try:
        expect(cb._bundle_extra_files(anchor, repo) == [], "基线 references 不应报 EXTRA")
        stale = anchor / "references" / "stale-extra.md"
        stale.write_text("# stale\n", encoding="utf-8")
        extras = cb._bundle_extra_files(anchor, repo)
        expect([p.name for p in extras] == ["stale-extra.md"],
               f"references 多余 md 未报 EXTRA：{[p.name for p in extras]}")
        expect(cb._extra_rel(extras[0], anchor) == "references/stale-extra.md",
               f"EXTRA 展示路径异常：{cb._extra_rel(extras[0], anchor)}")
        (anchor / "references" / ".hidden.md").write_text("h\n", encoding="utf-8")
        (anchor / "references" / "old.bak.md").write_text("b\n", encoding="utf-8")
        extras2 = cb._bundle_extra_files(anchor, repo)
        expect([p.name for p in extras2] == ["stale-extra.md"],
               f"隐藏/.bak 不应计入 EXTRA：{[p.name for p in extras2]}")
        stale.unlink()
        expect(cb._bundle_extra_files(anchor, repo) == [],
               "删除多余 md 后 EXTRA 未归零")
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _check_versions_and_anchors() -> None:
    from common_config import MQTT_AGENT_VERSION
    gem = json.loads((REPO_ROOT / "code/hooks/gemini/plugin/plugin.json").read_text(encoding="utf-8"))
    ant = json.loads((REPO_ROOT / "code/hooks/antigravity/plugin/plugin.json").read_text(encoding="utf-8"))
    zc = json.loads((REPO_ROOT / "code/hooks/zcode/plugin/package.json").read_text(encoding="utf-8"))
    ver_re = r"^\d+\.\d+\.\d+$"
    for label, ver in (("Gemini", gem.get("version")), ("AGY", ant.get("version")),
                       ("ZCode", zc.get("version")), ("MQTT_AGENT_VERSION", MQTT_AGENT_VERSION)):
        expect(isinstance(ver, str) and re.fullmatch(ver_re, ver),
               f"{label} 版本格式非法：{ver!r}")
    astro_txt = (REPO_ROOT / "code/hooks/astrbot/plugin/metadata.yaml").read_text(encoding="utf-8")
    m_astro = re.search(r"(?m)^version:\s*(\S+)\s*$", astro_txt)
    expect(m_astro is not None and re.fullmatch(ver_re, m_astro.group(1)),
           f"AstrBot metadata.yaml 缺合法 version：{astro_txt[-80:]!r}")
    astro = m_astro.group(1)
    skill_txt = (REPO_ROOT / "SKILL.md").read_text(encoding="utf-8")
    m_skill = re.search(r"skill 版本：(\d+\.\d+\.\d+)", skill_txt)
    expect(m_skill is not None and m_skill.group(1) == MQTT_AGENT_VERSION,
           f"SKILL.md skill 版本与 MQTT_AGENT_VERSION 不一致："
           f"{m_skill and m_skill.group(1)!r} != {MQTT_AGENT_VERSION!r}")
    root_readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    for tag in (f"ZCode {zc['version']}", f"AGY {ant['version']}",
                f"Gemini {gem['version']}", f"AstrBot {astro}"):
        expect(tag in root_readme, f"README.md 插件版本行未同步：缺 {tag}")
    expect(gem["version"] in (REPO_ROOT / "code/hooks/gemini/plugin/README.md").read_text(encoding="utf-8"),
           "Gemini plugin README 版本未同步")
    expect(ant["version"] in (REPO_ROOT / "code/hooks/antigravity/plugin/README.md").read_text(encoding="utf-8"),
           "AGY plugin README 版本未同步")


def case_b61_v2_wake_conformance_and_p3(env: Env) -> None:
    _check_python_vectors()
    _check_js_vectors(env)
    _check_deploy_readme()
    _check_uia_worker(env)
    _check_hook_atomic(env)
    _check_confsel_references_extra(env)
    _check_versions_and_anchors()
    if not skip_mutations():
        _check_vector_mutations(env)
    print("[b61-v2-wake-conformance-and-p3] 12 组 Wake v2 向量 Py/JS 双绿 + "
          "4 条 P3 + 插件版本与主仓动态互校全绿")


run = case_b61_v2_wake_conformance_and_p3


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B61_PORT") or _free_port()), sys.executable)
    try:
        case_b61_v2_wake_conformance_and_p3(_env)
        print("[b61-v2-wake-conformance-and-p3] PASS")
    finally:
        _env.cleanup()
