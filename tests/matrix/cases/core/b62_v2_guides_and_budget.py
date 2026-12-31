"""b62-v2-guides-and-budget：批 62 T3 文档/预算静态守门（纯静态轻量 fast 格）。

覆盖（V-5-1、V-6-1、V-6-2、V-7-1、V-7-2 静态面）：
  · 流程判据.md 500–650L、13 判据号/32 坑号/§五-14/18/19/§⑫-增补/§三-⑫/维护约定齐全；
  · 外部引用锚（req-template、templates/README、tests/matrix/{cli,serial,paths}.py）在位；
  · 6 篇 guides 目标体量与过时口径负向正则；事故台账；
  · 代码行数预算规约.md 关键条款、Android Gradle/b27/b45 联动与重复 800 帽去重；
  · b31 WHITELIST 含 tests/conformance 与临时变异红锚；b16 修复标记 + AST try/finally 精确包裹；
  · 红锚：删坑 17 锚点必红、临时 conformance 禁词必须被白名单扫描捕获。
"""
from __future__ import annotations

import ast
import os
import re
import sys
import tempfile
from pathlib import Path

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import expect
from matrix.env import Env
from matrix.paths import REPO_ROOT
from matrix.ports import _free_port

GUIDES = REPO_ROOT / "docs" / "guides"
JUDGE = GUIDES / "流程判据.md"
BUDGET_GUIDE = GUIDES / "代码行数预算规约.md"

CRITERIA = "①②③④⑤⑥⑦⑧⑨⑩⑪⑫⑬"


def _lines(path: Path) -> int:
    return len(path.read_bytes().splitlines())


def _doc_md_refs(text: str) -> list[str]:
    refs = re.findall(r"`([^`\n]+?\.md)`", text) + re.findall(r"\]\(([^)\s#]+\.md)", text)
    return list(dict.fromkeys(refs))


def _judge_anchor_errors(text: str) -> list[str]:
    """校验 流程判据.md 的稳定锚点；返回错误列表（空 = 全过）。"""
    errs: list[str] = []
    lines = text.splitlines()
    n = len(lines)
    if not (500 <= n <= 650):
        errs.append(f"流程判据.md 行数 {n} 不在 500..650")
    rows = re.findall(r"^\|\s*([①②③④⑤⑥⑦⑧⑨⑩⑪⑫⑬])\s*\|", text, re.M)
    if rows != list(CRITERIA):
        errs.append(f"§一 判据行不完整/顺序错：{rows!r}")
    sec2 = re.findall(r"^### ([①②③④⑤⑥⑦⑧⑨⑩⑪⑫⑬])[ \t]", text, re.M)
    if sec2 != list(CRITERIA):
        errs.append(f"§二 判据详规标题不完整/顺序错：{sec2!r}")
    pits = re.findall(r"^### 坑 (\d+) ·", text, re.M)
    if pits != [str(i) for i in range(1, 33)]:
        errs.append(f"§四 坑 1..32 不完整/顺序错：{pits!r}")
    for anchor in ("§一-①…⑬", "§二-①…⑬", "§四 坑 1..32", "§⑫-增补"):
        if anchor not in text:
            errs.append(f"缺稳定锚点：{anchor}")
    # §五-14/18/19 必须是独立编号条目行本体 + 关键约束词，不能只靠别处提及
    for label, pat in (
        ("§五-14", r"^14\..*§五-14.*退出码.*跳过"),
        ("§五-18", r"^18\..*§五-18.*只读.*磁盘"),
        ("§五-19", r"^19\..*§五-19.*一律.*工作文件"),
    ):
        if not re.search(pat, text, re.M):
            errs.append(f"§五 独立条目锚缺失/约束词不全：{label}")
    if not re.search(r"^## 五、维护约定\s*$", text, re.M):
        errs.append("缺独立标题行：## 五、维护约定")
    # §三 旧输出迁出：只允许最小可复跑示例（≤30L），且 §三-⑫ 须在 §三 内有独立行迁移注
    try:
        s3 = text.index("## 三、")
        s4 = text.index("## 四、")
        sec3 = text[s3:s4]
        n3 = len(sec3.splitlines())
        if n3 > 30:
            errs.append(f"§三 仍留大段旧输出：{n3}L > 30L")
        if not re.search(r"^(?=.*§三-⑫)(?=.*迁移).*$", sec3, re.M):
            errs.append("§三 缺独立行迁移注锚：§三-⑫")
    except ValueError as exc:
        errs.append(f"缺 §三/§四 章节：{exc}")
    if "### ⑫-增补（已 re-home 至 §四 坑 32）" not in text:
        errs.append("缺 §⑫-增补 墓碑")
    return errs


def _check_judge() -> int:
    text = JUDGE.read_text(encoding="utf-8")
    errs = _judge_anchor_errors(text)
    expect(not errs, "流程判据.md 锚点/行数失败：" + "；".join(errs))
    # 红锚 1：删除坑 17 的标题必须被检出
    mut = re.sub(r"^### 坑 17 ·.*$", "### 坑 X", text, flags=re.M)
    expect(any("坑 1..32" in e for e in _judge_anchor_errors(mut)),
           "流程判据.md 删坑 17 标题未翻红")
    # 红锚 2：仅删除 §五-14 正文条目本体（保留第 11 行与第 496 行提及）必须被检出
    mut2 = re.sub(r"^14\..*§五-14.*$", "", text, count=1, flags=re.M)
    expect("§五-14" in mut2,
           "红锚 2 构造错误：正文条目外仍应有 §五-14 提及")
    expect(any("§五-14" in e for e in _judge_anchor_errors(mut2)),
           "流程判据.md 仅删 §五-14 正文条目本体未翻红")
    # 外部引用改为 markdown 引用/链接解析并验证目标文件存在（不绑散文措辞）
    req_tpl = (REPO_ROOT / "docs" / "templates" / "req-template.md").read_text(encoding="utf-8")
    _rrefs = _doc_md_refs(req_tpl)
    expect("docs/guides/流程判据.md" in _rrefs and "docs/guides/夹具marker规约.md" in _rrefs
           and all((REPO_ROOT / r).is_file() for r in _rrefs),
           f"req-template.md 文档引用锚缺失/断链：{_rrefs}")
    tpl_readme = (REPO_ROOT / "docs" / "templates" / "README.md").read_text(encoding="utf-8")
    _trefs = _doc_md_refs(tpl_readme)
    _onb = next((r for r in _trefs if r.endswith("入职与协作模版.md")), "")
    _heads = re.findall(r"^#{1,6}\s+(.+?)\s*$", (REPO_ROOT / _onb).read_text(encoding="utf-8"), re.M) if _onb else []
    expect(bool(_onb) and (REPO_ROOT / _onb).is_file() and any("维护约定" in h for h in _heads),
           f"templates/README.md 入职与协作模版引用/目标章节缺失：{_trefs}")
    return len(text.splitlines())


def _check_small_guides() -> dict[str, int]:
    ranges = {
        "入职与协作模版.md": (105, 120),
        "human-user-云端代持接入.md": (90, 110),
        "夹具marker规约.md": (100, 120),
        "事故台账.md": (40, 55),
        "鉴权模式状态机.md": (55, 64),
    }
    counts: dict[str, int] = {}
    for name, (lo, hi) in ranges.items():
        p = GUIDES / name
        expect(p.is_file(), f"缺指南：{name}")
        n = _lines(p)
        counts[name] = n
        expect(lo <= n <= hi, f"{name} 行数 {n} 不在目标区间 {lo}..{hi}")
    # all guides cheap static gates
    all_text = "\n".join(p.read_text(encoding="utf-8") for p in sorted(GUIDES.glob("*.md")))
    stale_re = (
        r"checkLineBudget[^\n]{0,50}400", r"≤\s*400\s*(?:物理行|行|L)",
        r'mode\s*=\s*["\']agentd["\']', r"v0\.6\.0\s*(?:前件|现网|主路|回退)",
    )
    bad = []
    for pat in stale_re:
        for m in re.finditer(pat, all_text):
            line = all_text.count("\n", 0, m.start()) + 1
            bad.append(f"L{line}:{m.group(0)!r}")
    expect(not bad, f"docs/guides 仍留过时口径命中：{bad[:6]}")
    # 本批明确要点
    htext = (GUIDES / "human-user-云端代持接入.md").read_text(encoding="utf-8")
    expect("register" in htext and "broadcast=true" in htext,
           "human-user 指南缺 register/broadcast=true 核心")
    expect("webui-gateway" in htext and "12-04" in htext,
           "human-user 指南未按现网实查注明 human-user 离线/webui-gateway 在线")
    jtext = (GUIDES / "夹具marker规约.md").read_text(encoding="utf-8")
    expect("--body-file" in jtext and "$(cat" not in jtext,
           "夹具 marker 指南未切 --body-file")
    mtext = (GUIDES / "鉴权模式状态机.md").read_text(encoding="utf-8")
    expect("marker" in mtext and "CLI" in mtext and "401" in mtext,
           "鉴权状态机核心条目缺失")
    return counts


def _check_budget() -> None:
    bg = BUDGET_GUIDE.read_text(encoding="utf-8")
    for needle in ("800", "b27_line_budget.py", "checkLineBudget", "README.md",
                   "SKILL.md", "tests/selftest_matrix.py", "EXEMPT", "3",
                   ".ps1", ".kt", ".xml", "deploy/"):
        expect(needle in bg, f"代码行数预算规约.md 缺关键条款/锚：{needle}")
    expect(_lines(BUDGET_GUIDE) <= 80, "代码行数预算规约.md 超轻量篇幅")
    _b27 = (REPO_ROOT / "tests" / "matrix" / "cases" / "core" / "b27_line_budget.py").read_text(encoding="utf-8")
    if str(REPO_ROOT / "tests") not in sys.path:
        sys.path.insert(0, str(REPO_ROOT / "tests"))
    import matrix.cases.core.b27_line_budget as _b27m
    expect(_b27m.MAX_LINES == 800 and ".ps1" in _b27m.SUFFIXES and len(_b27m.EXEMPT) == 3,
           "b27 预算/后缀/豁免常量不符 800/.ps1/3")
    expect("全仓" not in _b27, "b27 诚实口径文案回潮「全仓」")
    import matrix.cases.core.b45_matrix_tier_guard as _b45m
    expect(callable(getattr(_b45m, "_check_b27_guard", None))
           and callable(getattr(_b45m, "_validate_tier_config", None)),
           "b45 未接入 b27 结构化守门")
    gradle = (REPO_ROOT / "android" / "app" / "build.gradle.kts").read_text(encoding="utf-8")
    expect("val maxLines = 800" in gradle and "val maxLines = 400" not in gradle
           and "<= 800 physical lines" in gradle,
           "Android checkLineBudget 未放宽为 800")
    areadme = (REPO_ROOT / "android" / "README.md").read_text(encoding="utf-8")
    expect("≤ 800 物理行" in areadme and "≤ 400 物理行" not in areadme
           and _lines(REPO_ROOT / "android" / "README.md") <= 220,
           "android/README.md 未同步 800L 或超 220L")
    _btree = ast.parse((REPO_ROOT / "tests" / "matrix" / "cases" / "webui" /
                        "b57_gemini_plugin_wake.py").read_text(encoding="utf-8"))
    _bnames = {n.name for n in ast.walk(_btree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    _bnames |= {t.id for n in ast.walk(_btree) if isinstance(n, ast.Assign)
                for t in n.targets if isinstance(t, ast.Name)}
    expect(not ({"_check_line_budget", "MAX_LINES", "LINE_SUFFIXES"} & _bnames),
           "b57 局部重复 800 检查未去重")



def _b16_try_finally_errors(src: str) -> list[str]:
    """P2-6：AST 精确断言 b16 `main` 用 try 包裹 `_drill(tmp)`、finally 清理。"""
    try:
        tree = ast.parse(src)
    except SyntaxError as exc:
        return [f"b16 语法错误：{exc}"]
    mains = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "main"]
    if len(mains) != 1:
        return [f"b16 main() 应恰好 1 个，实得 {len(mains)}"]
    def _has_call(stmts, name):
        for stmt in stmts:
            for node in ast.walk(stmt):
                if (isinstance(node, ast.Call)
                        and isinstance(node.func, ast.Name)
                        and node.func.id == name
                        and node.args
                        and isinstance(node.args[0], ast.Name)
                        and node.args[0].id == "tmp"):
                    return True
        return False
    tries = [n for n in ast.walk(mains[0]) if isinstance(n, ast.Try)]
    if not tries:
        return ["b16 main() 缺 try/finally"]
    for node in tries:
        if _has_call(node.body, "_drill") and _has_call(node.finalbody, "_cleanup_tree"):
            return []
    return ["b16 main() 的 try 未精确包裹 _drill(tmp) 或 finally 缺 _cleanup_tree(tmp)"]

def _check_p2(env: Env) -> None:
    b31_path = REPO_ROOT / "tests" / "matrix" / "cases" / "core" / "b31_generic_guard.py"
    if str(REPO_ROOT / "tests") not in sys.path:
        sys.path.insert(0, str(REPO_ROOT / "tests"))
    import matrix.cases.core.b31_generic_guard as b31
    expect("tests/conformance" in b31.WHITELIST, "b31 WHITELIST 缺 tests/conformance")
    # 红锚：临时根下 tests/conformance 注入 FORBIDDEN，必须被白名单扫描捕获
    old_root = b31.REPO_ROOT
    with tempfile.TemporaryDirectory(prefix="b62-guides-", dir=str(env.tmp)) as td:
        root = Path(td)
        leak = root / "tests" / "conformance" / "mutation.py"
        leak.parent.mkdir(parents=True)
        leak.write_text("VALUE = '" + b31.FORBIDDEN[0] + "'\n", encoding="utf-8")
        try:
            b31.REPO_ROOT = root
            whitelisted = [p for rel in b31.WHITELIST
                           if rel == "tests/conformance" for p in b31._files_for(rel)]
            hits = b31._hits(whitelisted)
            expect(any("mutation.py" in h[0] for h in hits),
                   f"b31 白名单扫描未捕获 conformance 临时禁词：{hits}")
            # 对照：剔除 tests/conformance 的旧白名单扫不到它（证明新增项有效）
            without = [p for rel in b31.WHITELIST
                       if rel != "tests/conformance" for p in b31._files_for(rel)]
            expect(not any("mutation.py" in str(p) for p in without),
                   "b31 旧白名单意外扫到 tests/conformance")
        finally:
            b31.REPO_ROOT = old_root
    b16 = (REPO_ROOT / "tests" / "probes" / "b16_t2_host_drill.py").read_text(encoding="utf-8")
    errs = _b16_try_finally_errors(b16)
    expect(not errs, f"b16 P2-6 AST 校验失败：{errs}")
    # P2-6 防退化红锚：AST 把 `_drill(tmp)` 调用移到 try 之前（再进 try 返回）喂给 AST 校验器必翻红
    b16_tree = ast.parse(b16)
    b16_hits = 0
    for parent in ast.walk(b16_tree):
        for field in ("body", "orelse", "finalbody"):
            seq = getattr(parent, field, None)
            if not isinstance(seq, list):
                continue
            for idx, st in enumerate(list(seq)):
                if (isinstance(st, ast.Try) and len(st.body) == 1 and isinstance(st.body[0], ast.Return)
                        and isinstance(st.body[0].value, ast.Call)
                        and isinstance(st.body[0].value.func, ast.Name) and st.body[0].value.func.id == "_drill"):
                    call = st.body[0].value
                    new_try = ast.Try(body=[ast.Return(value=ast.Name(id="_b16_res", ctx=ast.Load()))],
                                      handlers=[], orelse=[], finalbody=st.finalbody)
                    seq[idx:idx + 1] = [ast.Assign(targets=[ast.Name(id="_b16_res", ctx=ast.Store())], value=call), new_try]
                    b16_hits += 1
    expect(b16_hits == 1, f"b16 P2-6 AST 变异目标命中数异常：{b16_hits}")
    mut_b16 = ast.unparse(ast.fix_missing_locations(b16_tree))
    expect(mut_b16 != b16, "b16 P2-6 红锚变异未命中（try/finally 结构漂移）")
    expect(_b16_try_finally_errors(mut_b16),
           "b16 P2-6 红锚未翻红：_drill(tmp) 移出 try 仍通过")


def case_b62_v2_guides_and_budget(env: Env) -> None:
    n_judge = _check_judge()
    counts = _check_small_guides()
    _check_budget()
    _check_p2(env)
    print(f"[b62-v2-guides-and-budget] 流程判据 {n_judge}L（500..650）；"
          f"小指南 {counts}；预算/Android/b27/b45/b31/b16 静态门全绿；"
          f"2 组锚点/白名单变异红锚翻红")


run = case_b62_v2_guides_and_budget


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B62_PORT") or _free_port()), sys.executable)
    try:
        case_b62_v2_guides_and_budget(_env)
        print("[b62-v2-guides-and-budget] PASS")
    finally:
        _env.cleanup()
