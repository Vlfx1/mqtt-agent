"""批 66 R-5 可复跑脆字面量静态锚审计器 + AST 结构断言辅助（纯 stdlib）。

审计原理（杜绝「改右侧变量名 / 换正则 / 重分类」刷降幅）：
  1. 基线清单 `BASELINE_ANCHORS` 在 `8ec877b` 一次性冻结为 (文件相对路径, 精确字面量值)
     共 51 个唯一对，全部经主会话逐条阅读上下文确认属于非安全/非契约的内部实现细节、
     文档排版字数、旧版本硬编码或配置空格格式锚；安全红线（ACL/XSS/CSRF/token/预算/SHA256/
     bundle/Dockerfile/保护文件）与公开协议契约字面量一律不在清单内。
  2. 改后存活判定：在指定 root 下重新解析目标文件 AST，若仍存在
     `Compare(op=In 或 NotIn, left=Constant(str) == 该字面量)` 则记为存活（不管右侧变量
     改名成什么、是否换行）；只有真正移除 `in` 字面量比较（改为 AST/行为/属性断言或退役）
     才计为消除。
  3. 同步统计安全守门文件集中全部左字符串字面量 `in`/`not in` 断言数（`safety_lit_*`），
     供前后对比证明安全守门未因清理而减少。

命令行：
  python tests/matrix/support_b66_audit.py [--root PATH] [--mode summary|json|md] [--check]
"""
from __future__ import annotations

import argparse
import ast
import json
import os
import subprocess
from pathlib import Path

CASES_PREFIX = "tests/matrix/cases/"

# 51 对基线冻结脆锚（来源：8ec877b AST 提取；行号对照见 --mode md 输出）
BASELINE_ANCHORS: tuple[tuple[str, str], ...] = (
    ('core/b61_v2_wake_conformance_and_p3.py', '完整 8 行'),
    ('core/b61_v2_wake_conformance_and_p3.py', '5 行 `set $need_mtls 0` 豁免 + 2 行初始化 + 1 行 403 兜底'),
    ('core/b61_v2_wake_conformance_and_p3.py', '补 `/mcp/wake/` 与两条 OAuth 正则共三行'),
    ('core/b61_v2_wake_conformance_and_p3.py', '下列五行'),
    ('core/b61_v2_wake_conformance_and_p3.py', '三行 OAuth'),
    ('core/b61_v2_wake_conformance_and_p3.py', '四行正则'),
    ('core/b61_v2_wake_conformance_and_p3.py', '共五处 set $need_mtls 0'),
    ('core/b61_v2_wake_conformance_and_p3.py', 'function writeStampAtomic('),
    ('core/b61_v2_wake_conformance_and_p3.py', 'fs.renameSync(tmp, file)'),
    ('core/b61_v2_wake_conformance_and_p3.py', 'mode: 0o600'),
    ('core/b61_v2_wake_conformance_and_p3.py', 'fs.writeFileSync(stamp'),
    ('core/b61_v2_wake_conformance_and_p3.py', 'AGY 1.14.0'),
    ('core/b61_v2_wake_conformance_and_p3.py', 'Gemini 0.3.0'),
    ('core/b61_v2_wake_conformance_and_p3.py', '0.3.0'),
    ('core/b61_v2_wake_conformance_and_p3.py', '1.14.0'),
    ('core/b61_v2_wake_conformance_and_p3.py', 'MQTT_AGENT_VERSION = "2.0.0"'),
    ('core/b60_decouple_and_store.py', 'StorePendingMixin'),
    ('core/b60_decouple_and_store.py', '_ensure_wal_journal_mode'),
    ('core/b60_decouple_and_store.py', 'DEFAULT_HOME'),
    ('core/b60_decouple_and_store.py', 'MQTT_AGENT_VERSION = "'),
    ('core/b63_v2_storage_and_identity.py', 'self.instance_id = ensure_instance_id(self.data)'),
    ('core/b63_v2_storage_and_identity.py', 'Archive(self.data / "archive.db", instance_id=self.instance_id)'),
    ('core/b64_v2_webui_multi_instance.py', 'getattr(gw, "instance_id"'),
    ('core/b64_v2_webui_multi_instance.py', '_GROUP_SELECT_SQL'),
    ('core/b64_v2_webui_multi_instance.py', 'cols12'),
    ('webui/part3b.py', 'substr(received_at, 1,'),
    ('webui/part3b.py', 'substr(received_at,1,'),
    ('webui/part3b.py', 'msg_buckets'),
    ('core/b65_v2_default_topics_and_migrate.py', 'build_v2_business_topic('),
    ('core/b65_v2_default_topics_and_migrate.py', 'parse_v2_business_topic('),
    ('core/b65_v2_retire_and_store.py', 'argparse._SubParsersAction'),
    ('core/b65_v2_retire_and_store.py', '_known_command_names'),
    ('core/b31_env_profile.py', 'profile = "prod"'),
    ('core/b31_env_profile.py', 'host ='),
    ('core/b31_env_profile.py', 'port ='),
    ('core/b31_env_profile.py', 'host = "127.0.0.1"'),
    ('core/part2.py', 'ttl_expires_at ='),
    ('core/part2.py', 'machine = '),
    ('core/part2.py', 'id = "mach-a"'),
    ('core/part2.py', 'worktree = '),
    ('core/b61_v2_mcp_schema_and_update.py', '47 tests'),
    ('core/b61_v2_mcp_schema_and_update.py', 'sum(n for _, n in _UNIT_MODULES)'),
    ('core/b61_v2_mcp_schema_and_update.py', 'len(_UNIT_MODULES)'),
    ('core/b61_v2_mcp_schema_and_update.py', '"selftest-matrix-",'),
    ('core/b57_light_debt.py', '1.13.0'),
    ('core/b57_light_debt.py', '1.13.2'),
    ('core/b57_light_debt.py', 'common_config.py'),
    ('core/b57_light_debt.py', 'MQTT_AGENT_VERSION'),
    ('core/b57_light_debt.py', 'console.error'),
    ('core/b57_light_debt.py', 'EXPECTED_VERSION'),
    ('core/b57_light_debt.py', 'readVersion('),
)

# 安全红线守门代表文件（统计其中所有源码字面量 in/not in 断言总数，前后不得净减）
SAFETY_WATCH_FILES: tuple[str, ...] = (
    "tests/matrix/cases/core/b65_v2_build_and_acl.py",
    "tests/matrix/cases/core/b59_mcp_and_security.py",
    "tests/matrix/cases/core/b60_tls_and_guards.py",
    "tests/matrix/cases/core/b62_v2_guides_and_budget.py",
    "tests/matrix/cases/core/b62_v2_protocol_and_node.py",
    "tests/matrix/cases/core/b27_line_budget.py",
    "tests/matrix/cases/core/b33_slim_guard.py",
    "tests/matrix/cases/core/b45_matrix_tier_guard.py",
    "tests/matrix/cases/core/b63_v2_federation_core.py",
    "tests/matrix/cases/webui/b28_webui_guard.py",
)


def _call_name(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return ""


def py_func_names(src: str) -> set[str]:
    """AST 提取全部 def 函数名（替代 `'def foo(' in src` 源码文本锚）。"""
    return {n.name for n in ast.walk(ast.parse(src))
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}


def py_class_names(src: str) -> set[str]:
    """AST 提取全部 class 名（替代 `'StorePendingMixin' in src`）。"""
    return {n.name for n in ast.walk(ast.parse(src)) if isinstance(n, ast.ClassDef)}


def py_call_names(src: str) -> set[str]:
    """AST 提取全部函数调用名（替代 `'readVersion(' in src` / `'ensure_x(' in src`）。"""
    return {_call_name(n.func) for n in ast.walk(ast.parse(src)) if isinstance(n, ast.Call)} - {""}


def py_has_assign_call(src: str, target_attr: str, fn_name: str) -> bool:
    """AST 检查存在 `self.<target_attr> = <fn_name>(...)`（不看左侧源码空格排版）。"""
    for n in ast.walk(ast.parse(src)):
        if isinstance(n, ast.Assign) and isinstance(n.value, ast.Call):
            if _call_name(n.value.func) != fn_name:
                continue
            for t in n.targets:
                if isinstance(t, ast.Attribute) and t.attr == target_attr:
                    return True
    return False


def py_call_kw_sets(src: str, fn_name: str) -> list[set[str]]:
    """AST 返回指定函数每次调用的关键字参数名集合列表。"""
    return [{k.arg for k in n.keywords if k.arg} for n in ast.walk(ast.parse(src))
            if isinstance(n, ast.Call) and _call_name(n.func) == fn_name]


def py_has_getattr_const(src: str, attr_value: str) -> bool:
    """AST 检查存在 `getattr(..., "<attr_value>")` 常量参数调用（不怕源码引号/空格差异）。"""
    for n in ast.walk(ast.parse(src)):
        if (isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "getattr"
                and len(n.args) >= 2 and isinstance(n.args[1], ast.Constant)
                and n.args[1].value == attr_value):
            return True
    return False


def _compare_literals(tree: ast.AST, ops: tuple = (ast.In, ast.NotIn)) -> list[tuple[int, str]]:
    out = []
    for n in ast.walk(tree):
        if (isinstance(n, ast.Compare) and len(n.ops) == 1 and isinstance(n.ops[0], ops)
                and isinstance(n.left, ast.Constant) and isinstance(n.left.value, str)):
            out.append((n.lineno, n.left.value))
    return out


def _read_git_ref_text(root: Path, ref: str, rel: str) -> str | None:
    try:
        return subprocess.check_output(
            ["git", "show", f"{ref}:{rel}"], cwd=str(root),
            env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"},
            stderr=subprocess.DEVNULL).decode("utf-8")
    except Exception:
        return None


def audit(root: Path, base_ref: str = "8ec877b") -> dict:
    root = Path(root).resolve()
    surviving, cleared = [], []
    for rel_short, lit in BASELINE_ANCHORS:
        full_rel = CASES_PREFIX + rel_short
        p = root / full_rel
        found_lines: list[int] = []
        if p.is_file():
            try:
                tree = ast.parse(p.read_text(encoding="utf-8"))
            except SyntaxError:
                tree = ast.parse("")
            found_lines = sorted({ln for ln, v in _compare_literals(tree) if v == lit})
        row = {"rel": rel_short, "literal": lit,
               "base_line": (_base_line_of(root, base_ref, full_rel, lit)),
               "cur_lines": found_lines}
        if found_lines:
            surviving.append(row)
        else:
            cleared.append(row)
    safety_cur, safety_base = 0, 0
    safety_per_file = []
    for rel in SAFETY_WATCH_FILES:
        p = root / rel
        cur_n = len(_compare_literals(ast.parse(p.read_text(encoding="utf-8")))) if p.is_file() else 0
        base_txt = _read_git_ref_text(root, base_ref, rel) if base_ref else None
        base_n = len(_compare_literals(ast.parse(base_txt))) if base_txt is not None else None
        safety_cur += cur_n
        if base_n is not None:
            safety_base += base_n
        safety_per_file.append({"file": rel, "base": base_n, "cur": cur_n})
    total = len(BASELINE_ANCHORS)
    surv_n = len(surviving)
    pct = round((total - surv_n) * 100.0 / total, 2)
    return {
        "root": str(root), "base_ref": base_ref,
        "baseline_count": total, "surviving_count": surv_n, "cleared_count": total - surv_n,
        "reduction_pct": pct, "target_pct": 50.0, "passed": pct >= 50.0,
        "safety_lit_base": safety_base if all(x["base"] is not None for x in safety_per_file) else None,
        "safety_lit_cur": safety_cur, "safety_per_file": safety_per_file,
        "cleared_items": cleared, "surviving_items": surviving,
    }


def _base_line_of(root: Path, base_ref: str, full_rel: str, lit: str) -> int | None:
    txt = _read_git_ref_text(root, base_ref, full_rel)
    if txt is None:
        return None
    lns = sorted(ln for ln, v in _compare_literals(ast.parse(txt)) if v == lit)
    return lns[0] if lns else None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--root", default=str(Path(__file__).resolve().parents[2]))
    ap.add_argument("--base-ref", default="8ec877b")
    ap.add_argument("--mode", choices=("summary", "json", "md"), default="summary")
    ap.add_argument("--check", action="store_true", help="降幅低于 50 个百分点阈值或安全字面量锚净减时退出码非零")
    args = ap.parse_args(argv)
    rep = audit(Path(args.root), args.base_ref)
    if args.mode == "json":
        print(json.dumps(rep, ensure_ascii=False, indent=2))
    elif args.mode == "md":
        print(f"基线脆锚 {rep['baseline_count']} 处，已消除 {rep['cleared_count']} 处，"
              f"残留 {rep['surviving_count']} 处，降幅 {rep['reduction_pct']}%（目标 ≥50%）")
        print("\n### 已消除清单（文件 + 基线行 + 字面量 → 改造方式见对应 diff）\n")
        for x in rep["cleared_items"]:
            print(f"| {x['rel']} | {x['base_line']} | `{x['literal']}` | 已消除 |")
        print("\n### 残留清单\n")
        for x in rep["surviving_items"]:
            print(f"| {x['rel']} | {x['base_line']} | `{x['literal']}` | 残留行 {x['cur_lines']} |")
    else:
        print(f"基线冻结脆锚: {rep['baseline_count']} 处；已消除: {rep['cleared_count']}；"
              f"残留: {rep['surviving_count']}；降幅: {rep['reduction_pct']}%（要求 ≥50%）")
        print(f"安全守门代表文件字面量比较数: 基线 {rep['safety_lit_base']} → 改后 {rep['safety_lit_cur']}")
    if args.check and (not rep["passed"] or (
            rep["safety_lit_base"] is not None and rep["safety_lit_cur"] < rep["safety_lit_base"])):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
