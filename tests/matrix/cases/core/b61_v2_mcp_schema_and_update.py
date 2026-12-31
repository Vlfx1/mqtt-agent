"""b61-v2-mcp-schema-and-update：批61 T2 守卫格（供 W2 挂 fast；统一 800L 预算由 b27 守）。

覆盖：V-2-2（`v2_*.py` 仅 stdlib / 显式白名单与冻结禁区反向 import 门禁 / 行预算；4 工具 Schema 递归
强类型守门 + spec §三冻结字段表逐键比对；`mcp_and_errors.json` 全向量实跑；Schema 变异红锚）、
V-1-2（向量 `contract_blocks` ↔ 代码投影；总契约 `contract:mcp-tools` / `contract:error-codes`
块 ↔ 代码常量深度相等，单树无文档时打印提示仅跑代码腿）、V-3-1（D-4 A′：过期戳忽略 /
`rollback-*` 保留且恒非最新 / 缺 `updater/` 502；`rebuild.sh` 戳同步沙箱实跑 + 静态红线
「严禁 mkdir updater/、三腿调用」；变异红锚「旧戳覆盖版本 / 戳同步退化成 mkdir」）、
P2-3 #4/#5（`b60_unit_tests.py` 动态求和 33、`selftest_matrix.py` 端口窗正则 + 变异证红）。
"""
from __future__ import annotations

import ast
import copy
import inspect
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

if __name__ == "__main__":
    _R = Path(__file__).resolve().parents[3]
    sys.path[:0] = [p for p in (str(_R), str(_R.parent / "code")) if p not in sys.path]

from matrix.core import expect  # noqa: E402
from matrix.env import Env  # noqa: E402
from matrix.paths import REPO_ROOT  # noqa: E402
from matrix.ports import _free_port  # noqa: E402
from matrix.support_b19 import _b19_sh  # noqa: E402
from matrix.webui_support import _a6a_token, _a6b_json, _acquire_webui  # noqa: E402

_GUIDE = REPO_ROOT / "docs" / "guides" / "v2.0-protocol-and-api-contract.md"
_VECTORS = REPO_ROOT / "tests" / "conformance" / "v2" / "mcp_and_errors.json"
_REBUILD = REPO_ROOT / "deploy" / "rebuild.sh"
_B60 = REPO_ROOT / "tests" / "matrix" / "cases" / "core" / "b60_unit_tests.py"
_SM = REPO_ROOT / "tests" / "selftest_matrix.py"
_ROLLBACK = "rollback-20261227-000000"
# spec §三冻结 default（向量文件未登记，独立手抄）。
_FROZEN_DEFAULTS = {
    ("bus_send", "wake"): True, ("bus_brief", "limit"): 20,
    ("bus_query", "room"): "default", ("bus_query", "include_read"): True,
    ("bus_query", "unreplied_only"): False, ("bus_query", "limit"): 50,
}

def _load_contract():
    code_dir = str(REPO_ROOT / "code")
    if code_dir not in sys.path:
        sys.path.insert(0, code_dir)
    import v2_contract
    return v2_contract

def _import_names(node: ast.AST) -> list[str]:
    if isinstance(node, ast.Import):
        return [a.name for a in node.names]
    return [node.module or ""] if isinstance(node, ast.ImportFrom) else []

_V2_ALLOWED_IMPORTERS = frozenset({
    "node_identity.py", "common_proto.py", "bus_ops.py", "occupancy.py",
    "agentc_cmds_peers.py", "agentc_cmds_doctor.py",
    "instance_store.py", "msg_semantics.py",
})

def _v2_importer_allowed(rel: str) -> bool:
    rel = rel.replace("\\", "/").lstrip("./")
    if "/" in rel:
        return False
    return ((rel.startswith("webui_") and rel.endswith(".py"))
            or (rel.startswith("federation_") and rel.endswith(".py"))
            or rel in _V2_ALLOWED_IMPORTERS)

def _v2_frozen_zone(rel: str) -> bool:
    rel = rel.replace("\\", "/").lstrip("./")
    if rel.startswith("hooks/"):
        return True
    return "/" not in rel and (
        (rel.startswith("mcp_stdio") and rel.endswith(".py")) or rel == "mcp_tool_common.py")

def _reverse_v2_import_error(rel: str, src: str) -> str | None:
    refs = [x for n in ast.walk(ast.parse(src, filename=rel)) for x in _import_names(n)
            if x.split(".")[0].startswith("v2_")]
    if not refs:
        return None
    if _v2_frozen_zone(rel):
        return f"冻结禁区 {rel} 严禁 import v2_*：{refs}"
    if not _v2_importer_allowed(rel):
        return f"{rel} 不在显式白名单却 import v2_*：{refs}"
    return None

def _stdlib_imports(src: str, label: str) -> set[str]:
    tree = ast.parse(src, filename=label)
    mods = {x.split(".")[0] for n in ast.walk(tree) for x in _import_names(n)}
    expect(mods <= set(sys.stdlib_module_names), f"{label} 出现非 stdlib import：{mods}")
    return mods

# ═══════════════════════════════ V-2-2 代码腿
def _leg_ast_and_budget() -> None:
    """P-1：v2_*.py 仅 stdlib；显式白名单外/冻结禁区零反向 import；统一 800L 预算。"""
    vc_path = REPO_ROOT / "code" / "v2_contract.py"
    v2_files = sorted((REPO_ROOT / "code").glob("v2_*.py"))
    expect(vc_path.resolve() in [p.resolve() for p in v2_files], "code/v2_*.py 未覆盖 v2_contract.py")
    mods: set[str] = set()
    for py in v2_files:
        mods |= _stdlib_imports(py.read_text(encoding="utf-8"), py.name)
    back = []
    code_root = REPO_ROOT / "code"
    for py in sorted(code_root.rglob("*.py")):
        if "__pycache__" in py.parts or py.name.startswith("v2_"):
            continue
        err = _reverse_v2_import_error(py.relative_to(code_root).as_posix(),
                                       py.read_text(encoding="utf-8"))
        if err:
            back.append(err)
    expect(not back, f"非白名单/冻结禁区反向 import v2_*（P-1 违反）：{back[:5]}")
    for rel in ("mcp_stdio.py", "mcp_stdio_bus.py", "mcp_tool_common.py",
                "hooks/agentd_hook.py", "agentc.py", "common_config.py"):
        expect(_reverse_v2_import_error(rel, "import v2_contract\n") is not None,
               f"AST 反向门未拒绝非白名单/冻结禁区 {rel}")
    for rel in ("webui_http.py", "webui_mcp.py", "node_identity.py", "common_proto.py",
                "bus_ops.py", "occupancy.py", "agentc_cmds_peers.py", "agentc_cmds_doctor.py"):
        expect(_reverse_v2_import_error(rel, "from v2_contract import V2_MCP_TOOLS\n") is None,
               f"AST 反向门误拒显式白名单 {rel}")
    n_vc = len(vc_path.read_bytes().splitlines())
    n_me = len(Path(__file__).read_bytes().splitlines())
    expect(n_vc <= 800 and n_me <= 800, f"行预算超限：v2_contract={n_vc}/800 本格={n_me}/800")
    print(f"      · v2_*.py 仅 stdlib（{sorted(mods)}）/ 白名单+冻结禁区 AST 门 / 行预算 {n_vc}L ≤ 800")

def _leg_schema(vc, frozen: dict) -> None:
    """递归强类型守门 + 冻结字段表逐键比对（`frozen` = 向量文件手抄的 tools 表）。"""
    tools = vc.V2_MCP_TOOLS
    vc.validate_strict_mcp_schema(tools)
    expect([t["name"] for t in tools] == list(vc.V2_MCP_TOOL_NAMES) == list(frozen),
           f"工具名/顺序漂移：{[t['name'] for t in tools]}")
    for t in tools:
        s, want, name = t["inputSchema"], frozen[t["name"]], t["name"]
        expect(list(s["required"]) == want["required"] and list(s["properties"]) == want["properties"],
               f"{name} required/properties 漂移：{list(s['required'])} {list(s['properties'])}")
        expect(s["type"] == "object" and s["additionalProperties"] is False
               and "agent" in s["required"], f"{name} 顶层形状 / agent 未进 required")
        for k, sub in s["properties"].items():
            d = _FROZEN_DEFAULTS.get((name, k))
            expect(("default" not in sub) if d is None else
                   (sub.get("default") == d and sub["type"] == {bool: "boolean", int: "integer", str: "string"}[type(d)]),
                   f"{name}.{k} default/type 应为 {d!r}：{sub}")
    expect(tools[0]["inputSchema"]["properties"]["to"]["items"] == {"type": "string"},
           'bus_send.to.items 必须恰为 {"type": "string"}')
    expect(tools[2]["inputSchema"]["properties"]["scope"]["enum"] == list(vc.V2_QUERY_SCOPES)
           == ["messages", "group", "seats", "outbox"], "bus_query.scope enum 漂移")
    size = len(vc.V2_MCP_INSTRUCTIONS.encode("utf-8"))
    expect(0 < size <= vc.V2_INSTRUCTIONS_MAX_BYTES == 2048, f"V2_MCP_INSTRUCTIONS 字节数异常：{size}")
    expect(tuple(vc.V2_PROTOCOL_VERSIONS) == ("2025-03-26", "2025-06-18")
           and vc.V2_PROTOCOL_LATEST == "2025-06-18", "V2_PROTOCOL_VERSIONS 漂移")
    print(f"      · Schema 强类型守门 + 冻结字段表 4 工具逐键一致；instructions {size}B ≤ 2048")

def _leg_vectors(vc, vec: dict) -> int:
    """全向量实跑：expect=完整返回；expect_error=ContractError 码；expect_raise=ValueError。"""
    ran, CE = 0, vc.ContractError

    def run(fn, e, tag):
        nonlocal ran
        ran += 1
        try:
            r = fn()
        except ValueError as exc:
            ok = (exc.code == e.get("expect_error")
                  and (e.get("expect_hint_contains") or "") in (exc.hint or "")) if isinstance(exc, CE)                 else e.get("expect_raise") == "ValueError"
            expect(ok, f"[{tag}] {e.get('name')}：期望 {e.get('expect_error') or e.get('expect_raise')}，"
                       f"实得 {getattr(exc, 'code', type(exc).__name__)} hint={getattr(exc, 'hint', None)!r}")
        else:
            expect("expect" in e and r == e["expect"],
                   f"[{tag}] {e.get('name')}：期望 {e.get('expect')}，实得 {r}")

    env_kind = {"code": lambda e: vc.make_error_envelope(e["code"], e["message"], hint=e.get("hint"),
                                                         retryable=e.get("retryable"), details=e.get("details")),
                "tool_error": lambda e: list(vc.make_mcp_tool_error(**e["tool_error"])),
                "jsonrpc": lambda e: vc.make_jsonrpc_error(**e["jsonrpc"])}
    for e in vec["protocol"]["initialize"]:
        run(lambda: vc.negotiate_protocol_version(e["requested"]), e, "initialize")
    for e in vec["protocol"]["header"]:
        run(lambda: vc.negotiate_protocol_header(e["raw"]), e, "header")
    for e in vec["envelopes"]:
        kind = next(k for k in env_kind if k in e)
        run(lambda: env_kind[kind](e), e, "envelope")
    for e in vec["multi_send"]:
        ran += 1
        r = vc.make_multi_send_result(e["results"])
        ok = r == e["expect"] if "expect" in e else (
            not r["ok"] and r["error"]["code"] == e["expect_error"]
            and (not e.get("expect_item_message")
                 or all(i["error"]["message"] == e["expect_item_message"] for i in r["results"])))
        expect(ok, f"[multi_send] {e['name']}：{r}")
    for e in vec["bus_send"]:
        run(lambda: vc.validate_bus_send_args(e["args"], has_origin_kind=e.get("has_origin_kind")), e, "bus_send")
    for e in vec["bus_query"]:
        run(lambda: vc.validate_bus_query_args(e["args"]), e, "bus_query")
    print(f"      · 向量实跑 {ran} 条（协议/信封/聚合/bus_send/bus_query）全一致")
    return ran

def _P(tools, i, key): return tools[i]["inputSchema"]["properties"][key]
# 每个函数在 V2_MCP_TOOLS 深拷贝上注入一种强类型禁忌写法。
_MUTATIONS = {
    "union_type": lambda t: _P(t, 0, "room").__setitem__("type", ["string", "null"]),
    "agent_not_required": lambda t: t[0]["inputSchema"]["required"].remove("agent"),
    "array_no_items": lambda t: _P(t, 0, "to").pop("items"),
    "to_items_not_string": lambda t: _P(t, 0, "to").__setitem__("items", {"type": "integer"}),
    "object_no_props": lambda t: t[3]["inputSchema"]["properties"].update(meta={"type": "object", "description": "d"}),
    "oneof": lambda t: _P(t, 2, "scope").__setitem__("oneOf", [{"type": "string"}]),
    "nullable": lambda t: _P(t, 0, "body").__setitem__("nullable", True),
    "no_description": lambda t: _P(t, 0, "room").pop("description"),
    "required_not_subset": lambda t: t[2]["inputSchema"]["required"].append("nope"),
    "additional_properties_true": lambda t: t[1]["inputSchema"].__setitem__("additionalProperties", True),
    "input_schema_not_object": lambda t: t[0]["inputSchema"].__setitem__("type", "array"),
    "empty_enum": lambda t: _P(t, 2, "scope").__setitem__("enum", []),
    "duplicate_names": lambda t: t.append(copy.deepcopy(t[0])),
    "tool_missing": lambda t: t.pop(2),
    "empty_tools": lambda t: t.clear(),
}

def _leg_schema_mutations(vc, vec: dict) -> None:
    """变异红锚：每种注入都必须被拒绝，且拒绝信息点名对应禁忌。"""
    names = [m["name"] for m in vec["schema_mutations"]]
    expect(set(names) == set(_MUTATIONS) and len(names) >= 10,
           f"向量 schema_mutations 与变异注册表不一致：{sorted(set(names) ^ set(_MUTATIONS))}")
    for m in vec["schema_mutations"]:
        t = copy.deepcopy(vc.V2_MCP_TOOLS)
        _MUTATIONS[m["name"]](t)
        try:
            vc.validate_strict_mcp_schema(t)
        except vc.SchemaViolation as exc:
            expect(any(m["expect_contains"] in v for v in exc.violations),
                   f"变异 {m['name']} 违规信息未点名 {m['expect_contains']!r}：{exc.violations}")
            continue
        expect([x.get("name") for x in t] != list(vc.V2_MCP_TOOL_NAMES) and m["expect_contains"] == "工具集",
               f"变异 {m['name']} 未翻红（通用守门放行且工具集仍等于冻结表）")
    print(f"      · Schema 变异红锚 {len(names)} 组全部翻红")

# ═══════════════════════════════ V-1-2 契约块双向比对
def _tools_view(vc) -> dict:
    return {"tool_names": list(vc.V2_MCP_TOOL_NAMES), "query_scopes": list(vc.V2_QUERY_SCOPES),
            "protocol_versions": list(vc.V2_PROTOCOL_VERSIONS),
            "tools": {t["name"]: {"required": list(t["inputSchema"]["required"]),
                                  "properties": list(t["inputSchema"]["properties"])}
                      for t in vc.V2_MCP_TOOLS}}

def _pick(block: dict, aliases: tuple[str, ...]):
    return next((block[k] for k in aliases if k in block), None)

def _norm_tools(block):
    """容忍文档块外层键名/包装差异；内容（名称/顺序/required/properties 键序）严格。"""
    if not isinstance(block, dict) or _pick(block, ("tools", "tool_schemas", "schemas")) is None:
        return block
    tools = _pick(block, ("tools", "tool_schemas", "schemas"))
    pairs = list(tools.items()) if isinstance(tools, dict) else [(x["name"], x) for x in tools]
    return {"tool_names": _pick(block, ("tool_names", "V2_MCP_TOOL_NAMES")) or [n for n, _ in pairs],
            "query_scopes": _pick(block, ("query_scopes", "scopes", "V2_QUERY_SCOPES")),
            "protocol_versions": _pick(block, ("protocol_versions", "protocolVersions", "V2_PROTOCOL_VERSIONS")),
            "tools": {n: {"required": list(s.get("required") or []),
                          "properties": list(s.get("properties") or {})} for n, s in pairs}}

def _first_diff(a, b, path="$"):
    if type(a) is not type(b):
        return f"{path}: 类型 {type(a).__name__} != {type(b).__name__}"
    if isinstance(a, dict):
        only = sorted(set(a) ^ set(b), key=str)
        if only:
            return f"{path}.{only[0]}: 仅单侧存在（{only}）"
        return next((d for k, v in a.items() if (d := _first_diff(v, b[k], f"{path}.{k}"))), None)
    if isinstance(a, list):
        if len(a) != len(b):
            return f"{path}: 长度 {len(a)} != {len(b)}"
        return next((d for i, (x, y) in enumerate(zip(a, b)) if (d := _first_diff(x, y, f"{path}[{i}]"))), None)
    return None if a == b else f"{path}: {a!r} != {b!r}"

def _leg_contract_blocks(vc, vec: dict) -> None:
    """向量 contract_blocks ↔ 代码投影一致；文档存在时文档块 ↔ 代码深度相等。"""
    cb, codes = vec["contract_blocks"], set(vc.V2_ERROR_CATALOG)
    d = _first_diff(cb["mcp-tools"], _tools_view(vc))
    expect(d is None, f"向量文件 contract_blocks.mcp-tools 与代码投影失配：{d}")
    d = _first_diff(_norm_errors(cb["error-codes"], codes), vc.V2_ERROR_CATALOG)
    expect(d is None, f"向量文件 contract_blocks.error-codes 与 V2_ERROR_CATALOG 失配：{d}")
    if not _GUIDE.is_file():
        print("      · [提示] 单树未找到 docs/guides/v2.0-protocol-and-api-contract.md（T1 合流后强制双向比对），仅跑代码侧投影")
        return
    blocks = {m.group(1): json.loads(m.group(2)) for m in re.finditer(
        r"```json[ \t]+contract:([a-z0-9-]+)[ \t]*\n(.*?)\n```", _GUIDE.read_text(encoding="utf-8"), re.S)}
    expect("mcp-tools" in blocks and "error-codes" in blocks,
           f"总契约缺 contract:mcp-tools / contract:error-codes JSON 块：{sorted(blocks)}")
    d = _first_diff(_norm_tools(blocks["mcp-tools"]), _tools_view(vc))
    expect(d is None, f"contract:mcp-tools ↔ V2_MCP_TOOLS 失配：{d}")
    d = _first_diff(_norm_errors(blocks["error-codes"], codes), vc.V2_ERROR_CATALOG)
    expect(d is None, f"contract:error-codes ↔ V2_ERROR_CATALOG 失配：{d}")
    print("      · 总契约 contract:mcp-tools / contract:error-codes ↔ 代码常量深度相等")

def _norm_errors(block, codes: set[str]):
    """文档/向量块归一：`codes` 等包装解包；`[status, layer, retryable]` 三元数组 → 命名 dict。"""
    if isinstance(block, dict) and not (set(block) & codes):
        block = _pick(block, ("codes", "error_codes", "errors", "V2_ERROR_CODES"))
    if not isinstance(block, dict):
        return block
    return {k: ({"http_status": v[0], "jsonrpc_layer": v[1], "retryable": v[2]} if isinstance(v, list) and len(v) == 3 else v)
            for k, v in block.items()}

# ═══════════════════════════════ V-3-1 D-4 A′ 版本显示
def _leg_version_pure(wu, ver: str) -> None:
    """过期戳忽略 / rollback-* 保留且恒非最新 / 缺戳回落代码常量 / 变异红锚（戳优先）。"""
    root = Path(tempfile.mkdtemp(prefix="b61-ver-"))
    try:
        data = root / "webui-data"
        data.mkdir()
        up = root / "updater"
        up.mkdir()
        gw = type("G", (), {"data": str(data)})()
        cur_f, lat_f, cur_ver = up / "current-version.txt", up / "remote-latest.txt", f"v{ver}"
        for stamp, latest, want_utd in (("0.7.3", cur_ver, True), ("v1.16.0", cur_ver, True),
                                        (None, cur_ver, True), ("v0.0.1", "v0.0.2", False)):
            cur_f.unlink(missing_ok=True) if stamp is None else cur_f.write_text(stamp + "\n", encoding="utf-8")
            lat_f.write_text(latest + "\n", encoding="utf-8")
            v = wu.status_payload(gw)["versions"]
            expect(wu.current_version(gw) == cur_ver and v["current"] == cur_ver
                   and v["up_to_date"] is want_utd and set(v) == {"current", "latest", "up_to_date"},
                   f"戳 {stamp!r}：current 应为 {cur_ver} / up_to_date={want_utd}：{v}")
        cur_f.write_text(_ROLLBACK + "\n", encoding="utf-8")
        expect(wu.ROLLBACK_STAMP_PREFIX == "rollback-" and wu.current_version(gw) == _ROLLBACK,
               "rollback-* 戳应保留为 current")
        for latest in (cur_ver, _ROLLBACK):   # 第二例病态：latest 同为回滚 tag
            lat_f.write_text(latest + "\n", encoding="utf-8")
            expect(wu.status_payload(gw)["versions"]["up_to_date"] is False, f"回滚镜像不得判 up_to_date：{latest}")
        _wt = ast.parse(Path(wu.__file__).read_text(encoding="utf-8"))
        _hits = 0
        for _fn in ast.walk(_wt):
            if isinstance(_fn, ast.FunctionDef) and _fn.name == "current_version":
                for _node in ast.walk(_fn):
                    if (isinstance(_node, ast.If) and isinstance(_node.test, ast.BoolOp)
                            and isinstance(_node.test.op, ast.And)
                            and any(isinstance(x, ast.Call) and isinstance(x.func, ast.Attribute)
                                    and x.func.attr == "startswith"
                                    for x in ast.walk(_node.test))):
                        _node.test = ast.Name(id="stamp", ctx=ast.Load()); _hits += 1
        expect(_hits == 1, f"变异锚失效：current_version AST 命中 {_hits} 次（应恰 1）")
        ast.fix_missing_locations(_wt)
        _cfn = next(n for n in ast.walk(_wt)
                    if isinstance(n, ast.FunctionDef) and n.name == "current_version")
        _cfn.decorator_list = []
        _cmod = ast.Module(body=[_cfn], type_ignores=[]); ast.fix_missing_locations(_cmod)
        cur_f.write_text("0.7.3\n", encoding="utf-8")
        ns = dict(wu.__dict__)
        exec(compile(_cmod, "<b61-current-version-mut>", "exec"), ns)
        expect(ns["current_version"](gw) == "0.7.3", "变异（戳优先）未把过期戳当真——红锚失效")
        print(f"      · D-4 A′ 纯函数：过期戳忽略 / rollback-* 保留 / 变异（戳优先）证红；运行版本 {cur_ver}")
    finally:
        shutil.rmtree(root, ignore_errors=True)

def _leg_version_http(env: Env, ver: str) -> None:
    """缺 updater/ ⇒ 502；有目录+过期戳 ⇒ 200 且 current=代码常量。目录放 env.tmp/b61-http（非 env.tmp/updater），由 Env.cleanup 统一清理（防残留）。"""
    root = env.tmp / "b61-http"
    data = root / "webui-data"
    data.mkdir(parents=True, exist_ok=True)
    _proc, port, hd = _acquire_webui(env, port=_free_port(), data_dir=data)
    tok = _a6a_token(hd)
    st, body = _a6b_json(port, "/api/admin/update/status", tok)
    expect(st == 502 and isinstance((body or {}).get("error"), dict)
           and body["error"].get("code") == "internal_error" and body["error"].get("retryable") is True
           and isinstance(body["error"].get("hint"), str) and bool(body["error"]["hint"]),
           f"缺 updater/ 应 502 internal_error(retryable=true)（D-8）：{st} {body}")
    (root / "updater").mkdir()
    (root / "updater" / "current-version.txt").write_text("0.7.3\n", encoding="utf-8")
    st, body = _a6b_json(port, "/api/admin/update/status", tok)
    expect(st == 200 and (body or {}).get("versions", {}).get("current") == f"v{ver}",
           f"有 updater/+过期戳应 200 且 current=v{ver}：{st} {body}")
    print(f"      · HTTP：缺 updater/ ⇒ 502；过期戳 ⇒ 200 且 current=v{ver}（代码常量）")

# ═══════════════════════════════ V-3-1 rebuild.sh 戳同步
def _msys(p: Path) -> str:
    s = p.resolve().as_posix()
    return "/" + s[0].lower() + s[2:] if re.match(r"^[A-Za-z]:/", s) else s

def _mkdir_offenders(text: str) -> list[str]:
    """非注释行 mkdir（P-5）：戳同步函数体内一律禁止（变量名不含 updater 字面量也算）；函数外须与 updater 目录无关联。"""
    body = re.search(r"^sync_updater_current_version\(\) \{.*?^\}", text, re.S | re.M)
    inside = body.group(0) if body else ""
    bad = lambda ln: not ln.lstrip().startswith("#") and re.search(r"\bmkdir\b", ln)
    return [ln.strip() for ln in inside.splitlines() if bad(ln)] + [
        ln.strip() for ln in text.replace(inside, "").splitlines() if bad(ln) and "updater" in ln]

def _run_sync(fn_src: str, data_root: Path, *tags: str) -> subprocess.CompletedProcess:
    script = ('set -euo pipefail\nJSON=0; log(){ :; }; warn(){ echo "[warn] $*" >&2; }\n'
              f'DATA_ROOT="{_msys(data_root)}"\n{fn_src}\n'
              + "".join(f'sync_updater_current_version "{t}"; echo "rc=$?"\n' for t in tags))
    return subprocess.run([_b19_sh(), "-c", script], capture_output=True, text=True,
                          encoding="utf-8", errors="replace", timeout=90)

def _leg_rebuild() -> None:
    """bash -n / 先守卫后写 / 零 mkdir / 三腿调用 / 沙箱实跑 / 变异（mkdir 退化）证红。"""
    src = _REBUILD.read_text(encoding="utf-8")
    m = re.search(r"^sync_updater_current_version\(\) \{.*?^\}", src, re.S | re.M)
    expect(m is not None, "rebuild.sh 缺 sync_updater_current_version()")
    fn = m.group(0)
    expect(subprocess.run([_b19_sh(), "-n", _msys(_REBUILD)], capture_output=True).returncode == 0,
           "rebuild.sh bash -n 语法检查失败")
    guard = next((i for i, ln in enumerate(fn.splitlines()) if '[ -d "$dir" ] || return 0' in ln), -1)
    write = next((i for i, ln in enumerate(fn.splitlines()) if '>"$tmp"' in ln), 99)
    expect(0 <= guard < write and "\nsys.exit(0 if ok else 1)\nPY\n}" in src,
           "刷戳须先守卫后写（P-5）；health_ok 的 sys.exit 须在列 0（缩进则 health_ok \"\" 恒 0，恢复腿失效）")
    expect(not _mkdir_offenders(src), f"rebuild.sh 出现 mkdir updater/（P-5 违反）：{_mkdir_offenders(src)}")
    for call in ('sync_updater_current_version "$TARGET"', 'sync_updater_current_version "$ROLLBACK"',
                 'sync_updater_current_version "$ROLLBACK_TAG"', "sync_updater_current_version()"):
        expect(src.count(call) == 1, f"rebuild.sh 三腿调用/定义缺失或重复：{call}")
    root, root2 = Path(tempfile.mkdtemp(prefix="b61-sync-")), Path(tempfile.mkdtemp(prefix="b61-sync-mut-"))
    try:
        (root / "data").mkdir()
        (root2 / "data").mkdir()
        r = _run_sync(fn, root, "v9.9.9")
        expect(r.returncode == 0 and "rc=0" in r.stdout and not (root / "data" / "updater").exists(),
               f"无 updater/ 目录时不得建目录：rc={r.returncode} {r.stdout} {r.stderr[-300:]}")
        upd = root / "data" / "updater"
        upd.mkdir()
        r = _run_sync(fn, root, "v9.9.9", "", _ROLLBACK)
        f = upd / "current-version.txt"
        expect(r.returncode == 0 and r.stdout.count("rc=0") == 3 and f.read_text().strip() == _ROLLBACK
               and not [p for p in upd.iterdir() if "tmp" in p.name],
               f"有目录时应原子刷戳（空 tag 无操作、无 tmp 残留）：{r.stdout} {r.stderr[-300:]}")
        mutated = fn.replace('[ -d "$dir" ] || return 0', 'mkdir -p "$dir"')
        expect(mutated != fn and _mkdir_offenders(mutated), "变异锚失效：mkdir 退化未被静态探测器点名")
        r = _run_sync(mutated, root2, "v9.9.9")
        expect(r.returncode == 0 and (root2 / "data" / "updater" / "current-version.txt").is_file(),
               "变异（mkdir 退化）未建目录——红锚失效")
    finally:
        shutil.rmtree(root, ignore_errors=True)
        shutil.rmtree(root2, ignore_errors=True)
    print("      · rebuild.sh：bash -n / 先守卫后写 / 零 mkdir / 三腿调用 / 沙箱 4 例 / 变异证红")

# ═══════════════════════════════ P2-3 #4/#5
_P3_PROBE = r'''
import os, sys, tempfile, shutil
from pathlib import Path
sys.argv = ["selftest_matrix.py"]
import selftest_matrix as sm
hit, B = sm._tail_hit, 18830
for jobs, ok, no in ((8, (18830, 18837, 19329, 19729, 19730, 20229, 20729), (20730, 18829, 25000, 1)),
                     (1, (18830, 19029, 19030, 20029), (20030, 18829)),
                     (4, (18830, 18833, 19329, 19330, 20329), (20330, 18829))):
    nlo = B + 100 * (jobs + 1); assert sm._tail_windows(B, jobs) == ((B, nlo), (nlo, nlo + 1000)), jobs
    assert all(hit(f"selftest-matrix-p{p}-x", B, jobs) for p in ok) and not any(hit(f"selftest-matrix-p{p}-x", B, jobs) for p in no), jobs
assert hit("selftest-matrix-p18830-2026-12-27-abc", B, 8) and hit("b59-uv-probe-abc", B, 8) and hit("b31-guard-mut-x", B, 8)
assert not hit("selftest-matrix-abc", B, 8) and not hit("unrelated", B, 8)
rows = ((["x", "--port", "19500"], {}, (19500, 1)), (["x", "--port=19600"], {}, (19600, 1)),
        (["x", "--jobs", "1"], {"MATRIX_BASE_PORT": "19700"}, (18830, 1)), (["x", "--jobs", "1"], {}, (18830, 1)),
        (["x", "--jobs", "4"], {"MATRIX_BASE_PORT": "19700"}, (19700, 4)), (["x", "--jobs=4"], {}, (18830, 4)),
        (["x"], {"MATRIX_JOBS": "8", "MATRIX_BASE_PORT": "19700"}, (19700, 8)), (["x"], {"MATRIX_JOBS": "1", "MATRIX_BASE_PORT": "19700"}, (18830, 1)),
        (["x"], {"MATRIX_JOBS": "bad"}, (18830, 1)), (["x", "--jobs", "4"], {"MATRIX_BASE_PORT": "oops"}, (18830, 1)), (["x", "--port", "oops"], {}, (18830, 1)))
_argv, _env = list(sys.argv), dict(os.environ)
try:
    for argv, env, want in rows:
        sys.argv = argv
        os.environ.clear(); os.environ.update(_env)
        os.environ.update({"MATRIX_JOBS": "", "MATRIX_BASE_PORT": ""}, **env)
        assert sm._tail_base_jobs() == want, (argv, env, want, sm._tail_base_jobs())
finally:
    sys.argv[:] = _argv
    os.environ.clear(); os.environ.update(_env)
def regressed(name, base, jobs):
    return name.startswith("selftest-matrix-") or hit(name, base, jobs)
assert regressed("selftest-matrix-p25000-x", B, 8), "变异未翻红"
# 真实尾钩行为断言：两边分支均非空强断言（旧 sm._temp_tail_hook 或 T2 begin/finish_run_temp 生命周期）
if hasattr(sm, "_temp_tail_hook"):
    _hook = sm._temp_tail_hook
    _td = Path(tempfile.mkdtemp(prefix="b61-tailhook-"))
    _env, _argv = dict(os.environ), list(sys.argv)
    try:
        for k in ("TEMP", "TMP", "TMPDIR"):
            os.environ[k] = str(_td)
        tempfile.tempdir = None
        sys.argv = ["selftest_matrix.py", "--internal-worker"]
        _base, _jobs = sm._tail_base_jobs()
        _names = lambda: {p.name for p in _td.iterdir()}
        (_td / "unrelated-dir").mkdir()
        assert _hook(set()) == 0, "无关目录被误报"
        _before2 = _names()
        (_td / f"selftest-matrix-p{_base}-resid").mkdir()
        assert _hook(_before2) != 0, "本次窗口实例残留目录未报"
        _before3 = _names()
        (_td / "selftest-matrix-p0-outside").mkdir()
        assert _hook(_before3) == 0, "窗口外实例目录被误报"
    finally:
        sys.argv[:] = _argv
        os.environ.clear(); os.environ.update(_env)
        tempfile.tempdir = None
        shutil.rmtree(_td, ignore_errors=True)
else:
    from matrix.test_isolation import begin_run_temp, finish_run_temp
    _base_td = Path(tempfile.mkdtemp(prefix="b61-rt-base-"))
    _env = dict(os.environ)
    try:
        for k in ("TEMP", "TMP", "TMPDIR"):
            os.environ[k] = str(_base_td)
        tempfile.tempdir = None
        c1 = begin_run_temp()
        r1_root = Path(c1["root"])
        assert r1_root.is_dir(), "begin_run_temp 未建私有根"
        rc_clean = finish_run_temp(c1, keep=False)
        assert rc_clean == 0 and not r1_root.exists(), f"干净私有根收尾异常：rc={rc_clean}"
        c2 = begin_run_temp()
        (Path(c2["root"]) / "leftover.txt").write_text("x", encoding="utf-8")
        rc_res = finish_run_temp(c2, keep=False)
        assert rc_res != 0 and not Path(c2["root"]).exists(), f"残留私有根未报或未清理：rc={rc_res}"
        c3 = begin_run_temp()
        p_keep = Path(c3["root"])
        (p_keep / "keep.txt").write_text("x", encoding="utf-8")
        rc_keep = finish_run_temp(c3, keep=True)
        assert rc_keep == 0 and (p_keep / "keep.txt").is_file(), f"keep=True 语义破坏：rc={rc_keep}"
        shutil.rmtree(p_keep, ignore_errors=True)
    finally:
        os.environ.clear(); os.environ.update(_env)
        tempfile.tempdir = None
        shutil.rmtree(_base_td, ignore_errors=True)
print("B61_P3_OK")
'''

def _leg_p3() -> None:
    """b60_unit_tests 动态求和 33；selftest_matrix 端口窗谓词/基址·jobs 口径/变异证红。"""
    import importlib as _il
    mods = _il.import_module("matrix.cases.core.b60_unit_tests")._UNIT_MODULES
    expect(len(mods) == 3 and sum(n for _, n in mods) == 33,
           f"_UNIT_MODULES 基线漂移：{len(mods)} 文件 {sum(n for _, n in mods)} tests")
    r = subprocess.run([sys.executable, "-X", "utf8", "-c", _P3_PROBE], cwd=str(_SM.parent),
                       capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=180, env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
    expect(r.returncode == 0 and "B61_P3_OK" in r.stdout,
           f"P2-3 #5 端口窗行为探针失败：rc={r.returncode} {r.stdout[-300:]} {r.stderr[-600:]}")
    print("      · P2-3 #4 动态求和 33；#5 端口窗谓词/基址·jobs 口径（同 cli）/变异（整前缀）证红")

def case_b61_v2_mcp_schema_and_update(env: Env) -> None:
    vc = _load_contract()
    vec = json.loads(_VECTORS.read_text(encoding="utf-8"))
    _leg_ast_and_budget()
    _leg_schema(vc, vec["contract_blocks"]["mcp-tools"]["tools"])
    expect(_leg_vectors(vc, vec) >= 30, "向量不足 30 条")
    _leg_schema_mutations(vc, vec)
    _leg_contract_blocks(vc, vec)
    import webui_update as wu
    from common_config import MQTT_AGENT_VERSION
    _leg_version_pure(wu, MQTT_AGENT_VERSION)
    _leg_version_http(env, MQTT_AGENT_VERSION)
    _leg_rebuild()
    _leg_p3()
    print("[b61-v2-mcp-schema-and-update] V-2-2 Schema/向量/变异 + V-1-2 契约块 + "
          "V-3-1 D-4 A′/rebuild.sh + P2-3 #4/#5 全绿")

run = case_b61_v2_mcp_schema_and_update

if __name__ == "__main__":
    _env = Env(int(os.environ.get("B61_PORT") or _free_port()), sys.executable)
    try:
        _env.start_broker()
        case_b61_v2_mcp_schema_and_update(_env)
        print("[b61-v2-mcp-schema-and-update] PASS")
    finally:
        _env.cleanup()
