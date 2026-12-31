"""b28-webui-guard：批28 T1 前端静态守门（CSS 栈深度 / index 引用全集 / 禁用词 / 零注入）。

黑盒口径：只读 `code/webui/**` 源文件 + 临时副本变异证红，不 import 被测模块、
不启动 webui。红锚 3 组：
  ① 删一个 `}` → CSS 栈深度必红；
  ② index.html 漏挂 group.css → 引用全集必红；
  ③ 页面塞入「人裁」字符串 → 禁用词必红（另附 innerHTML 代码注入红锚）。
"""
from __future__ import annotations

import json
import re
import shutil
import subprocess

from matrix.core import expect
import matrix.paths as paths
from matrix.tiers import skip_mutations
from contextlib import nullcontext
try:
    from matrix.cdp_gate import cdp_browser_slot
except ImportError:  # T1 独立分支兼容（合流后必走真闸门，由 T3 b45 守卫强制静态核查）
    def cdp_browser_slot(label: str = "", timeout_s: float = 420.0):
        return nullcontext({"enabled": False})

BANNED = ("人裁", "改判 §", "A-6", "（D5）", "rebuild.sh", "边车",
          "同纪律", "同语义", "Coming Soon")
INJECTION_RE = re.compile(r"\b(innerHTML|outerHTML|insertAdjacentHTML)\b")


def _strip_css(text: str) -> str:
    """剥 CSS 注释与字符串（保守状态机；不影响栈深度判定）。"""
    out = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "*":
            end = text.find("*/", i + 2)
            i = n if end < 0 else end + 2
            continue
        if ch in ("'", '"'):
            quote = ch
            i += 1
            while i < n:
                if text[i] == "\\":
                    i += 2
                    continue
                if text[i] == quote:
                    i += 1
                    break
                i += 1
            out.append('""')
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _css_stack_problems(css_text: str) -> list[str]:
    clean = _strip_css(css_text)
    depth = 0
    problems = []
    for idx, ch in enumerate(clean):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth < 0:
                problems.append(f"depth<0 at char {idx}")
                depth = 0
    if depth != 0:
        problems.append(f"EOF depth={depth}")
    return problems


def _js_code_only(text: str) -> str:
    """剥 JS 注释与字符串字面量，只留可执行代码（用于零注入扫描）。"""
    out = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "/":
            end = text.find("\n", i + 2)
            i = n if end < 0 else end
            continue
        if ch == "/" and nxt == "*":
            end = text.find("*/", i + 2)
            i = n if end < 0 else end + 2
            continue
        if ch in ("'", '"', "`"):
            quote = ch
            i += 1
            while i < n:
                if text[i] == "\\":
                    i += 2
                    continue
                if text[i] == quote:
                    i += 1
                    break
                i += 1
            out.append('""')
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _js_strings(text: str) -> list[str]:
    """收集 JS 字符串字面量内容（先剥注释，保留字符串）。"""
    clean = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "/":
            end = text.find("\n", i + 2)
            i = n if end < 0 else end
            continue
        if ch == "/" and nxt == "*":
            end = text.find("*/", i + 2)
            i = n if end < 0 else end + 2
            continue
        clean.append(ch)
        i += 1
    strings = []
    for m in re.finditer(r"'([^'\\]*(?:\\.[^'\\]*)*)'|\"([^\"\\]*(?:\\.[^\"\\]*)*)\""
                         r"|`([^`\\]*(?:\\.[^`\\]*)*)`", "".join(clean)):
        strings.append(m.group(1) or m.group(2) or m.group(3) or "")
    return strings


def _scan_tree(webui_dir, css_dir, js_dir, index_file) -> list[str]:
    problems = []
    # ① CSS 栈深度
    for p in sorted(css_dir.glob("*.css")):
        probs = _css_stack_problems(p.read_text(encoding="utf-8"))
        if probs:
            problems.append(f"CSS {p.name}: {probs}")
    # ② index.html 引用全集
    html = index_file.read_text(encoding="utf-8")
    links = re.findall(r'href="css/([^"?]+\.css)"', html)
    css_names = sorted(p.name for p in css_dir.glob("*.css"))
    if sorted(links) != css_names:
        problems.append(f"index.html CSS 引用不全：links={links} files={css_names}")
    if links and links[0] != "tokens.css":
        problems.append(f"index.html 首条 stylesheet 非 tokens.css：{links[:2]}")
    for p in sorted(css_dir.glob("*.css")):
        if "@import" in p.read_text(encoding="utf-8"):
            problems.append(f"CSS {p.name} 含 @import")
    # ②b 手动双主题 [data-theme="dark"/"light"] 必须显式覆盖群聊底色变量（v0.7.9 热修防回归）
    tokens_text = (css_dir / "tokens.css").read_text(encoding="utf-8")
    for theme in ("dark", "light"):
        m_th = re.search(rf':root\[data-theme="{theme}"\]\s*\{{([^}}]*)\}}', tokens_text)
        block = m_th.group(1) if m_th else ""
        for var_name in ("--group-self-bg", "--group-date-line"):
            if var_name not in block:
                problems.append(f'tokens.css [data-theme="{theme}"] 缺 {var_name}')
    # ③ JS 禁用词（仅字符串字面量）
    for p in sorted(js_dir.rglob("*.js")):
        for s in _js_strings(p.read_text(encoding="utf-8")):
            for token in BANNED:
                if token in s:
                    problems.append(f"JS {p.relative_to(js_dir)} 禁用词「{token}」：{s[:80]}")
    # ④ 零注入（代码面）
    for p in sorted(js_dir.rglob("*.js")):
        code = _js_code_only(p.read_text(encoding="utf-8"))
        for m in INJECTION_RE.finditer(code):
            problems.append(f"JS {p.relative_to(js_dir)} 出现 {m.group(1)} 注入面")
    return problems


def _copy_tree(dst, src):
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst)
    return dst


def case_b28_webui_guard(env: Env) -> None:
    webui = paths.ASSETS_DIR
    css = webui / "css"
    js = webui / "js"
    index = webui / "index.html"

    problems = _scan_tree(webui, css, js, index)
    expect(not problems, f"b28-webui-guard 当前树红：{problems[:8]}")

    if not skip_mutations():
        # 红锚①：删一个 } ⇒ CSS 栈深度必红
        tmp_css = env.tmp / "b28-guard-css"
        _copy_tree(tmp_css, css)
        comp = tmp_css / "components.css"
        text = comp.read_text(encoding="utf-8")
        expect("}" in text, "红锚①前置：components.css 无 }")
        comp.write_text(text.replace("}", "", 1), encoding="utf-8")
        probs = _css_stack_problems(comp.read_text(encoding="utf-8"))
        expect(probs, "红锚①未证红：删 } 后栈深度仍绿")

        # 红锚②：index.html 漏挂 group.css ⇒ 引用全集必红
        tmp_webui = env.tmp / "b28-guard-index"
        _copy_tree(tmp_webui, webui)
        idx = tmp_webui / "index.html"
        idx.write_text(
            idx.read_text(encoding="utf-8").replace('  <link rel="stylesheet" href="css/group.css">\n', ""),
            encoding="utf-8")
        probs = _scan_tree(tmp_webui, tmp_webui / "css", tmp_webui / "js", idx)
        expect(any("引用不全" in p for p in probs),
               f"红锚②未证红：漏挂 group.css 未被识别：{probs[:4]}")

        # 红锚③：页面塞入「人裁」字符串 ⇒ 禁用词必红
        tmp_js = env.tmp / "b28-guard-js"
        _copy_tree(tmp_js, js)
        probe_file = tmp_js / "pages" / "settings.js"
        probe_file.write_text(
            probe_file.read_text(encoding="utf-8").replace(
                "export function mount", "const __red = '人裁 2026-11-15';\n\nexport function mount", 1),
            encoding="utf-8")
        probs = _scan_tree(webui, css, tmp_js, index)
        expect(any("禁用词" in p for p in probs),
               f"红锚③未证红：塞入人裁未被识别：{probs[:4]}")

        # 红锚④：代码面 innerHTML 注入 ⇒ 零注入必红
        tmp_js2 = env.tmp / "b28-guard-inject"
        _copy_tree(tmp_js2, js)
        inj = tmp_js2 / "pages" / "overview.js"
        inj.write_text(
            inj.read_text(encoding="utf-8").replace(
                "export function mount", "document.body.innerHTML = 'x';\n\nexport function mount", 1),
            encoding="utf-8")
        probs = _scan_tree(webui, css, tmp_js2, index)
        expect(any("innerHTML" in p for p in probs),
               f"红锚④未证红：innerHTML 注入未被识别：{probs[:4]}")

    # ⑤ 真实浏览器 CDP 探针（头部几何/固定底栏/@ 浮层/loadMore/横向溢出）
    node = shutil.which("node")
    expect(node, "b28-webui-guard 需 Node >= 22（b28_webui_ui_probe.cjs）")
    probe = paths.TESTS_DIR / "probes" / "b28_webui_ui_probe.cjs"
    expect(probe.is_file(), f"探针缺失：{probe}")
    mode = "--post" if skip_mutations() else "--batch"
    with cdp_browser_slot(label="b28-webui-guard"):
        r = subprocess.run([node, str(probe), mode, str(paths.HERE)],
                           capture_output=True, text=True, encoding="utf-8",
                           errors="replace", timeout=180, cwd=str(paths.HERE),
                           env=env.subenv)
    result = None
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B28_UI_RESULT__="):
            result = json.loads(line[len("__B28_UI_RESULT__="):])
            break
    expect(result is not None,
           f"b28_ui_probe 未输出结果（exit={r.returncode}）；"
           f"stdout尾={(r.stdout or '')[-600:]!r} stderr尾={(r.stderr or '')[-600:]!r}")
    expect(r.returncode == 0 and result.get("ok") is True,
           f"b28_ui_probe 断言失败（exit={r.returncode}）："
           f"{[a for a in result.get('assertions', []) if not a.get('ok')]}；"
           f"stderr尾={(r.stderr or '')[-400:]!r}")

    ids = [a.get("id", "") for a in result.get("assertions", [])]
    for want in ("B28-ISO-cookie-isolated", "B28-ISO-localstorage-isolated",
                 "B28-ISO-sse-closed-no-reconnect"):
        expect(want in ids, f"b28_ui_probe 缺跨腿隔离断言 {want}：{ids}")
    print("[b28-webui-guard] CSS 栈深度/引用全集/禁用词/零注入 全绿；"
          "删 }、漏挂 group.css、塞人裁、innerHTML 四组红锚均证红；"
          f"b28_ui_probe {len(result.get('assertions', []))} 断言全绿（含跨腿隔离）")
