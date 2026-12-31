"""b61-v2-contract-and-addressing：批 61 T1 总契约与寻址/联邦底座验收格（挂 fast）。

覆盖 V-1-1、V-1-2（寻址块与三机读块冻结指纹 + 全向量实跑）、V-2-1 与 AST 守门
（批 62 W0 起为显式白名单 + 冻结禁区，白名单外严禁 import `v2_*`）；
自含 4 组未门控变异红锚（文档 TBD 注入、非规范 %2f 编解码放行、放行裸 agent、AST 守门负向源）。
"""
from __future__ import annotations

import ast
import importlib
import json
import os
import re
import subprocess
import sys
import tempfile
import types
from pathlib import Path

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import CaseError, expect  # noqa: E402
from matrix.env import Env  # noqa: E402
from matrix.paths import APP_DIR, REPO_ROOT  # noqa: E402
from matrix.ports import _free_port  # noqa: E402
from matrix.cases.core.b31_generic_guard import FORBIDDEN  # noqa: E402

DOC_PATH = REPO_ROOT / "docs" / "guides" / "v2.0-protocol-and-api-contract.md"
VEC_PATH = REPO_ROOT / "tests" / "conformance" / "v2" / "addressing_and_federation.json"
ADDR_PY = APP_DIR / "v2_addressing.py"

_PLACEHOLDER_RE = re.compile(r"\b(?:TBD|TBC|TODO|FIXME)\b|【待定】|待定占位|待补充")
_DRIVE_LITERAL_RE = re.compile(r"(?<![A-Za-z0-9])[A-Za-z]:[\\/](?![\\/])")
_IPV4_RE = re.compile(r"(?<![\d.])((?:\d{1,3})\.(?:\d{1,3})\.(?:\d{1,3})\.(?:\d{1,3}))(?![\d.])")
_ALLOWED_DOC_IP_PREFIXES = ("127.", "192.0.2.", "198.51.100.", "203.0.113.")
_ALLOWED_DOC_IP_EXACT = {"0.0.0.0"}

# 独立字面抄自 spec v1.0 §三冻结表（作为文档机读块比对的第三方真源，不从代码导入）。
_SPEC_ERROR_CODES = {
    "bad_request": [400, "http_or_rpc", False],
    "invalid_args": [400, "tool", False],
    "semantic_conflict": [422, "tool", False],
    "unauthorized": [401, "http", False],
    "forbidden": [403, "tool_or_http", False],
    "not_found": [404, "tool_or_http", False],
    "ambiguous_target": [409, "tool", False],
    "lease_conflict": [409, "http", True],
    "invalid_ack_token": [422, "tool", False],
    "payload_too_large": [413, "http", False],
    "rate_limited": [429, "http", True],
    "unknown_tool": [400, "tool", False],
    "broker_unavailable": [503, "tool_or_http", True],
    "internal_error": [500, "tool_or_http", True],
}
_SPEC_MCP_BLOCK = {
    "tool_names": ["bus_send", "bus_brief", "bus_query", "bus_doctor"],
    "query_scopes": ["messages", "group", "seats", "outbox"],
    "protocol_versions": ["2025-03-26", "2025-06-18"],
    "tools": {
        "bus_send": {"required": ["agent", "body"], "properties": ["agent", "body", "to", "room", "reply_to", "reply_to_origin_instance", "wake", "track", "client_msg_id"]},
        "bus_brief": {"required": ["agent"], "properties": ["agent", "limit"]},
        "bus_query": {"required": ["agent", "scope"], "properties": ["agent", "scope", "msg_id", "room", "peer_ns", "include_read", "unreplied_only", "since", "limit"]},
        "bus_doctor": {"required": ["agent"], "properties": ["agent"]},
    },
}
_SECTION_KEYWORDS = {
    "IN-01": ["[instance_id:]<ns>/<seat>", "instance_label", "RESERVED_SEATS", "RESERVED_NS", "%2F", "classify_cli_config_arg", "Android App 深链", "mqttagent://", "mentions"],
    "IN-02": ["contract:error-codes", "structuredContent", "isError", "error.data", "/api/health", "results[]", "semantic_conflict", "ambiguous_target"],
    "IN-03": ["V2_CSRF_EXEMPT_PREFIXES", "先鉴权后 CSRF", "V2_RATE_LIMIT_POLICY", "auth_mode", "client_id"],
    "IN-04": ["contract:mcp-tools", "D-3b", "bus_send", "bus_brief", "bus_query", "bus_doctor", "oneOf", "群→私", "私→群", "no_mark_read", "client_msg_id", "protocolVersion", "MCP-Protocol-Version", "instructions"],
    "IN-05": ["machine_id", "node_name", "connection_mode", "instance_id", "cloud-wake", "federated"],
    "IN-06": ["instance_id", "slugify_for_path", "(origin_instance, msg_id)", "<ns_encoded>", "256B", "ACL"],
    "IN-07": ["UserProperty", "mqtt-agent-route", "hops", "seen_instances", "hmac-sha256", "compare_digest", "acl_file", "@all"],
    "IN-08": ["normalize_msg_id_ref", "ack_for", "COALESCE", "group_sort_key", "advance_vector_cursor", "origin_seq", "room_key", "30000"],
    "IN-09": ["transport_caps", "tailscale", "direct_v6", "127.0.0.1", "默认关闭"],
    "IN-10": ["max_streams_per_machine", "too_many_streams", "60 秒", "降噪"],
    "IN-11": ["Wake v1", "12 组", "force=true", "2MiB", "5000ms", "lease_lost"],
    "IN-12": ["#/i/<instance_id>/space", "auth_epoch", "next_cursor", "current_version", "rollback-", "updater-unreachable", "0.2.2", "1.13.5"],
    "IN-13": ["DedupeStore", "Pkcs12Manager", "800L", "强制装机门禁", "SHA-256"],
    "IN-14": ["旧栈", "退役", "mcp_tool_common.py", "v2.0.0", "切流"],
}


def _strip_code(text: str) -> str:
    s = re.sub(r"```.*?(?:```|\Z)", " ", text, flags=re.S)
    return re.sub(r"`[^`\n]*`", " ", s)


def _find_placeholder(text: str) -> str | None:
    m = _PLACEHOLDER_RE.search(_strip_code(text))
    return m.group(0) if m else None


def _assert_hygiene(label: str, text: str) -> None:
    norm = re.sub(r"/+", "/", text.replace("\\", "/")).lower()
    for tok in FORBIDDEN:
        expect(tok not in norm, f"{label} 命中 b31 禁用字面词：{tok!r}")
    m_drv = _DRIVE_LITERAL_RE.search(text)
    expect(m_drv is None, f"{label} 含本地盘符路径字面量：{m_drv.group(0) if m_drv else ''}")
    for ip in _IPV4_RE.findall(text):
        octets_ok = all(0 <= int(p) <= 255 for p in ip.split("."))
        ok_ip = ip in _ALLOWED_DOC_IP_EXACT or ip.startswith(_ALLOWED_DOC_IP_PREFIXES)
        expect(not octets_ok or ok_ip, f"{label} 含非保留文档段/回环的真实 IPv4 字面量：{ip}")


def _extract_block(doc: str, tag: str):
    blocks = re.findall(r"```json " + re.escape(tag) + r"\n(.*?)\n```", doc, flags=re.S)
    expect(len(blocks) == 1, f"机读块 {tag} 应恰好出现 1 次，实得 {len(blocks)}")
    try:
        return json.loads(blocks[0])
    except json.JSONDecodeError as exc:
        raise CaseError(f"机读块 {tag} 非合法标准 JSON：{exc}") from exc


def _assert_doc_structure(doc: str) -> None:
    ph = _find_placeholder(doc)
    expect(ph is None, f"总契约剥离代码块后检出占位标记：{ph!r}")
    _assert_hygiene("总契约", doc)
    heads = list(re.finditer(r"^### (IN-\d{2}) (.+)$", doc, flags=re.M))
    expect([h.group(1) for h in heads] == [f"IN-{i:02d}" for i in range(1, 15)], f"IN 锚点缺失/乱序：{[h.group(1) for h in heads]}")
    for i, h in enumerate(heads):
        end = heads[i + 1].start() if i + 1 < len(heads) else len(doc)
        body = doc[h.end():end]
        prose = re.sub(r"```.*?```", " ", body, flags=re.S)
        expect(len(prose.strip()) >= 300, f"{h.group(1)} 小节正文体量过小（{len(prose.strip())} 字符）")
        missing = [kw for kw in _SECTION_KEYWORDS[h.group(1)] if kw not in body]
        expect(not missing, f"{h.group(1)} 缺少必含条款关键词：{missing}")
    expect("本批禁止触碰 1.17.x" in doc, "总契约缺「本批禁止触碰 1.17.x」专节")
    expect("一次切流及插件自动双读迁移路径" in doc, "总契约缺一次切流与插件双读迁移专节")
    for token in ("D-1=A", "D-2=B", "D-3", "D-4", "D-4b", "D-5"):
        expect(token in doc, f"总契约未登记裁定标识 {token}")


def _expect_address_error(exc: Exception, spec: dict) -> None:
    expect(isinstance(exc, ValueError), f"AddressError 未继承 ValueError：{type(exc)}")
    want_code = spec.get("code", "invalid_args")
    expect(getattr(exc, "code", None) == want_code, f"[{spec['id']}] 错误码不符：{getattr(exc, 'code', None)!r} != {want_code!r}")
    hint = getattr(exc, "hint", None)
    expect(isinstance(hint, str) and bool(hint.strip()), f"[{spec['id']}] AddressError.hint 为空")
    if spec.get("hint_contains"):
        hay = str(getattr(exc, "message", "")) + " " + hint
        expect(spec["hint_contains"] in hay, f"[{spec['id']}] 提示未含 {spec['hint_contains']!r}：{hay}")


def _run_addr_parse_group(mod, vectors, fn_name, kw_builder, label):
    fn = getattr(mod, fn_name)
    for v in vectors:
        try:
            res = fn(v["raw"], **kw_builder(v))
        except mod.AddressError as exc:
            expect(not v["ok"], f"[{v['id']}] 合法向量意外报错：{exc}")
            _expect_address_error(exc, v)
            continue
        except Exception as exc:
            raise CaseError(f"[{v['id']}] 抛出了非 AddressError 异常：{type(exc).__name__}: {exc}") from exc
        expect(v["ok"], f"[{label} {v['id']}] 非法向量被放行（预期报错）实得 {res!r}")
        got = res.as_dict()
        expect(got == v["expect"], f"[{v['id']}] 解析结果不符：{got} != {v['expect']}")
        loc = v.get("local_instance", "inst-a")
        s = mod.format_address(res, local_instance=loc)
        again = mod.parse_address(s, local_instance=loc)
        expect(mod.format_address(again, local_instance=loc) == s, f"[{v['id']}] format/parse 非幂等")


def run_addressing_vectors(mod, addressing: dict) -> None:
    pa_kw = lambda v: {"local_instance": v.get("local_instance", "inst-a"), "allow_bare_seat": v.get("allow_bare_seat", False), "default_ns": v.get("default_ns")}  # noqa: E731
    ag_kw = lambda v: {"local_instance": v.get("local_instance", "inst-a")}  # noqa: E731
    to_kw = lambda v: {"local_instance": v.get("local_instance", "inst-a"), "actor_ns": v["actor_ns"], "actor_seat": v["actor_seat"]}  # noqa: E731
    _run_addr_parse_group(mod, addressing["parse_address"], "parse_address", pa_kw, "pa")
    _run_addr_parse_group(mod, addressing["parse_agent"], "parse_agent_arg", ag_kw, "pa-agent")
    _run_addr_parse_group(mod, addressing["parse_to"], "parse_to_arg", to_kw, "pa-to")
    for v in addressing["format_address"]:
        res = mod.format_address(mod.Address(**v["addr"]), local_instance=v.get("local_instance"))
        expect(res == v["expect_str"], f"[{v['id']}] format_address 结果 {res!r} != {v['expect_str']!r}")

    for key, fn_name, arg_key in (("encode_ns", "encode_ns_topic", "ns"), ("decode_ns", "decode_ns_topic", "encoded")):
        for v in addressing[key]:
            try:
                out = getattr(mod, fn_name)(v[arg_key])
            except mod.AddressError as exc:
                expect(not v["ok"], f"[{v['id']}] 期望成功却报错：{exc}")
                expect(exc.hint and exc.hint.strip(), f"[{v['id']}] hint 为空")
                continue
            expect(v["ok"], f"[{v['id']}] 非规范输入被放行：{v[arg_key]!r} -> {out!r}")
            expect(out == v["expect_str"], f"[{v['id']}] 编解码输出不符：{out!r} != {v['expect_str']!r}")

    for v in addressing["build_topic"]:
        try:
            topic = mod.build_v2_topic(v["instance_id"], v["ns"], *v["parts"])
        except mod.AddressError:
            expect(not v["ok"], f"[{v['id']}] 合法主题被误拒")
            continue
        expect(v["ok"], f"[{v['id']}] 非法主题被放行：{topic}")
        expect(topic == v["expect_str"], f"[{v['id']}] 主题串不符：{topic} != {v['expect_str']}")
        rt = mod.parse_v2_topic(topic)
        expect(rt == (v["instance_id"], v["ns"], tuple(v["parts"])), f"[{v['id']}] 主题解析往返不符：{rt}")

    for v in addressing["cli_config"]:
        try:
            kind = mod.classify_cli_config_arg(v["raw"])
        except mod.AddressError as exc:
            expect(not v["ok"], f"[{v['id']}] CLI 合法输入被拒：{exc}")
            continue
        expect(v["ok"] and kind == v["expect_kind"], f"[{v['id']}] CLI 分类不符：{kind} != {v.get('expect_kind')}")

    for v in addressing["msg_id_ref"]:
        try:
            ref = mod.normalize_msg_id_ref(v["raw"])
        except mod.AddressError:
            expect(not v["ok"], f"[{v['id']}] msg_id 引用被误拒：{v['raw']!r}")
            continue
        expect(v["ok"] and list(ref) == v["expect_ref"], f"[{v['id']}] msg_id ref 结果不符：{ref}")


def run_federation_vectors(mod, fed: dict) -> None:
    for v in fed["hop_guard"]:
        try:
            res = mod.validate_federation_hop(*v["args"])
        except mod.AddressError as exc:
            expect(not v["ok"], f"[{v['id']}] hop 合法向量被误拒：{exc}")
            _expect_address_error(exc, v)
            continue
        expect(v["ok"] and res is True, f"[{v['id']}] 危险 hop 配置被放行")

    for v in fed["group_sort"]:
        order = sorted(range(len(v["items"])), key=lambda i: mod.group_sort_key(*v["items"][i]))
        expect(order == v["expect_order_idx"], f"[{v['id']}] 群排序顺序不符：{order}")
    for v in fed["group_sort_bad"]:
        try:
            mod.group_sort_key(*v["args"])
        except mod.AddressError:
            continue
        raise CaseError(f"[{v['id']}] 非法排序键入参被放行")

    for v in fed["vector_cursor"]:
        snapshot = json.loads(json.dumps(v["vec"]))
        try:
            out = mod.advance_vector_cursor(v["vec"], v["origin_instance"], v["seq"])
        except mod.AddressError:
            expect(not v["ok"], f"[{v['id']}] 向量游标被误拒")
            continue
        expect(v["ok"] and out == v["expect_vec"], f"[{v['id']}] 向量游标结果不符：{out}")
        expect(v["vec"] == snapshot, f"[{v['id']}] advance_vector_cursor 修改了入参（非纯函数）")

    for v in fed["origin_ts"]:
        try:
            ts = mod.normalize_origin_ts_ms(*v["args"])
        except mod.AddressError:
            expect(not v["ok"], f"[{v['id']}] origin_ts 被误拒")
            continue
        expect(v["ok"] and ts == v["expect_ts"], f"[{v['id']}] ts_ms 归一结果 {ts} != {v.get('expect_ts')}")


def _exec_mutated_module(src: str, tag: str):
    name = f"_b61_mut_{tag}_{id(src) & 0xffff:x}"
    mod = types.ModuleType(name)
    mod.__file__ = str(ADDR_PY) + f"<mut:{tag}>"
    sys.modules[name] = mod
    try:
        exec(compile(src, mod.__file__, "exec"), mod.__dict__)
        return mod
    except Exception:
        sys.modules.pop(name, None)
        raise


def _stdlib_ast_error(src: str, label: str) -> str | None:
    tree = ast.parse(src, filename=label)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".")[0]
                if root not in sys.stdlib_module_names:
                    return f"{label} 非 stdlib import：{alias.name}"
        elif isinstance(node, ast.ImportFrom):
            if node.level != 0:
                return f"{label} 相对 import 禁止：level={node.level}"
            root = (node.module or "").split(".")[0]
            if root not in sys.stdlib_module_names:
                return f"{label} 非 stdlib ImportFrom：{node.module}"
    return None


def _reverse_import_refs(tree: ast.AST) -> list[str]:
    hits = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.split(".")[0].startswith("v2_"):
                    hits.append(alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.module and node.module.split(".")[0].startswith("v2_"):
                hits.append(node.module)
    return hits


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
    return "/" not in rel and rel == "mcp_tool_common.py"


def _reverse_import_gate_error(rel: str, src: str) -> str | None:
    refs = _reverse_import_refs(ast.parse(src, filename=rel))
    if not refs:
        return None
    if _v2_frozen_zone(rel):
        return f"冻结禁区 {rel} 严禁 import v2_*：{refs}"
    if not _v2_importer_allowed(rel):
        return f"{rel} 不在显式白名单却 import v2_*：{refs}"
    return None


def _expect_case_error(fn, needle: str, label: str) -> str:
    try:
        fn()
    except CaseError as exc:
        expect(needle in str(exc), f"{label} 翻红原因不符（期望含 {needle!r}）：{exc}")
        return str(exc)
    raise CaseError(f"{label} 变异未翻红（检查器错误放行）")


def _expect_raises(fn, label: str):
    try:
        fn()
    except Exception as exc:
        return exc
    raise CaseError(f"{label} 预期抛异常但被静默放行")


def _run_ast_and_isolation_gates(va) -> None:
    v2_files = sorted(APP_DIR.glob("v2_*.py"))
    expect(ADDR_PY.resolve() in [p.resolve() for p in v2_files], "code/v2_addressing.py 未被 glob 覆盖")
    for p in v2_files:
        err = _stdlib_ast_error(p.read_text(encoding="utf-8"), p.name)
        expect(err is None, err or "")

    reverse_hits = []
    for p in sorted(APP_DIR.rglob("*.py")):
        if "__pycache__" in p.parts or p.name.startswith("v2_"):
            continue
        err = _reverse_import_gate_error(p.relative_to(APP_DIR).as_posix(),
                                         p.read_text(encoding="utf-8"))
        if err:
            reverse_hits.append(err)
    expect(not reverse_hits, f"非白名单/冻结禁区模块反向 import v2_*（应为 0）：{reverse_hits[:5]}")

    # 行为级证明 1.x _validate_namespace 未被批 61 提前收紧。
    sys.path.insert(0, str(APP_DIR))
    import common_config as cc
    expect(cc._validate_namespace("Org@sub/Proj") == "Org@sub/Proj", "1.x _validate_namespace 被提前收紧（大写/@）")

    # 子进程隔离运行：仅加载 stdlib、零工作目录文件写入、不拉入 paho/common_*。
    probe = (
        f"import sys, json\nsys.path.insert(0, {str(APP_DIR)!r})\nbefore = set(sys.modules)\nimport v2_addressing as va\n"
        "new_roots = sorted({m.split('.')[0] for m in set(sys.modules) - before if m.split('.')[0] != 'v2_addressing'})\n"
        "bad = [r for r in new_roots if r not in sys.stdlib_module_names]\n"
        "forbid = [m for m in sys.modules if m.startswith(('common', 'paho', 'webui_', 'agentc', 'confsel', 'mcp_tool_common', 'bus_receiver'))]\n"
        "assert not bad and not forbid, (bad, forbid)\nprint(json.dumps({'new_modules': len(set(sys.modules) - before)}))\n"
    )
    with tempfile.TemporaryDirectory(prefix="b61-iso-") as td:
        r2 = subprocess.run([sys.executable, "-B", "-I", "-c", probe], cwd=td,
                            capture_output=True, text=True, timeout=30, encoding="utf-8")
        expect(r2.returncode == 0 and not list(Path(td).iterdir()),
               f"v2_addressing 导入产生文件副作用或失败：{r2.stderr[-300:]} {list(Path(td).iterdir())}")
        out = json.loads(r2.stdout.strip().splitlines()[-1])
        expect(out["new_modules"] >= 1, "子进程未实际 import v2_addressing")


def case_b61_v2_contract_and_addressing(env: Env) -> None:
    sys.path.insert(0, str(APP_DIR))
    va = importlib.import_module("v2_addressing")

    doc_text = DOC_PATH.read_text(encoding="utf-8")
    vec_data = json.loads(VEC_PATH.read_text(encoding="utf-8"))
    _assert_hygiene("JSON 向量文件", VEC_PATH.read_text(encoding="utf-8"))
    _assert_doc_structure(doc_text)

    # V-1-2：文档机读块深度比对 + 寻址块与 JSON 寻址子集一致。
    block_addr = _extract_block(doc_text, "contract:addressing-vectors")
    block_err = _extract_block(doc_text, "contract:error-codes")
    block_mcp = _extract_block(doc_text, "contract:mcp-tools")
    expect(block_addr == vec_data["addressing"], "contract:addressing-vectors 与 JSON addressing 子集不一致")
    expect(block_err == _SPEC_ERROR_CODES, "contract:error-codes 与 spec §三 14 码不一致")
    expect(block_mcp == _SPEC_MCP_BLOCK, "contract:mcp-tools 与 spec §三 冻结工具/参数键列表不一致")
    for name, spec in block_mcp["tools"].items():
        expect("agent" in spec["properties"] and "agent" in spec["required"],
               f"{name} agent 应必填进 required")
        expect(set(spec["required"]).issubset(set(spec["properties"])), f"{name} required 越出 properties")

    total_vectors = sum(len(v) for v in vec_data["addressing"].values()) + sum(len(v) for v in vec_data["federation"].values())
    expect(total_vectors >= 40 and len(vec_data["addressing"]["parse_agent"]) >= 10, f"向量数量不足：{total_vectors}")
    run_addressing_vectors(va, block_addr)
    run_federation_vectors(va, vec_data["federation"])

    # V-2-1 专项显式断言（裸 agent 拒绝与 hint、to 继承 actor_ns、多段 ns、host/IPv6 拒绝）。
    for bare in ("seat-a", "agy-referee", "bare.seat_1"):
        exc = _expect_raises(lambda b=bare: va.parse_agent_arg(b, local_instance="inst-a"), "裸 agent")
        expect(isinstance(exc, va.AddressError) and exc.code == "invalid_args" and "<ns>/<seat>" in exc.hint, f"裸 agent 未带 invalid_args+hint：{exc!r}")
    inh = va.parse_to_arg("seat-b", local_instance="inst-a", actor_ns="org/space", actor_seat="seat-a")
    expect(inh.ns == "org/space" and inh.instance == "inst-a" and inh.seat == "seat-b", "to 省 space 未继承 actor_ns")
    multi = va.parse_address("a/b/c/d/seat-z", local_instance="inst-a")
    expect(multi.ns == "a/b/c/d" and multi.seat == "seat-z", f"多段 ns rsplit 误切：{multi}")
    for s in ("[2001:db8::1]:ns/s", "host-a:1883/ns/s", "a:b:c", "x@y/z"):
        _expect_raises(lambda s=s: va.parse_address(s, local_instance="inst-a"), f"非法地址 {s}")

    # AST 与运行期纯 stdlib / 零反向依赖守门。
    _run_ast_and_isolation_gates(va)

    # ── 变异红锚（全部在内存字符串副本上执行，绝不改仓内文件）──────────────────
    # M1：注入 TBD / TODO / 占位词必红；反引号内提及不误伤。
    for bad_tail, label in (("\n\n遗留清理项：TBD\n", "M1a-TBD"), ("\n\nTODO: finish contract\n", "M1b-TODO"), ("\n\n【待定】继续补\n", "M1c-待定")):
        _expect_case_error(lambda d=doc_text + bad_tail: _assert_doc_structure(d), "占位", label)
    expect(_find_placeholder(doc_text + "\n说明：规则禁写 `TBD` 与 `TODO`。\n") is None, "行内反引号提及标记被误伤")
    _expect_case_error(lambda: _assert_hygiene("mut-b31", doc_text + "\n" + FORBIDDEN[1] + "\n"), "b31", "M1d-b31词")

    # M2：非规范 %2f 放行与规范往返破坏变异必红（另验证纵深防御单层保留时仍拦 %2f）——AST 节点改写。
    src = ADDR_PY.read_text(encoding="utf-8")

    def _addr_ast_mut(mode: str) -> str:
        tree = ast.parse(src)
        hits = 0
        for node in ast.walk(tree):
            if mode in ("re", "m2a") and isinstance(node, ast.Assign) and any(
                    isinstance(t, ast.Name) and t.id == "_BAD_PERCENT_RE" for t in node.targets):
                node.value = ast.parse('re.compile(r"%(?![0-9A-Fa-f]{2})")', mode="eval").body
                hits += 1
            if mode in ("rt", "m2a") and isinstance(node, ast.If) and isinstance(node.test, ast.Compare) and any(
                    isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "encode_ns_topic"
                    for n in ast.walk(node.test)):
                node.test = ast.Constant(False)
                hits += 1
            if mode == "agent" and isinstance(node, ast.FunctionDef) and node.name == "parse_agent_arg":
                for call in ast.walk(node):
                    if isinstance(call, ast.Call):
                        for kw in call.keywords:
                            if kw.arg == "allow_bare_seat" and isinstance(kw.value, ast.Constant) and kw.value.value is False:
                                kw.value = ast.Constant(True)
                                call.keywords.append(ast.keyword(arg="default_ns", value=ast.Constant("mqtt-agent")))
                                hits += 1
        want = 2 if mode == "m2a" else 1
        expect(hits == want, f"AST 变异目标命中数异常：{mode} hits={hits} want={want}")
        return ast.unparse(ast.fix_missing_locations(tree))

    mut_specs = [
        ("m2a", _addr_ast_mut("m2a"),
         lambda m: m.decode_ns_topic("org%2fproj") == "org/proj", "dec-03", "M2a-%2f小写放行"),
        ("m2b", _addr_ast_mut("rt"),
         lambda m: m.decode_ns_topic("o%72g%2Fproj") == "org/proj", "dec-05", "M2b-往返破坏"),
        ("m3", _addr_ast_mut("agent"),
         lambda m: m.parse_agent_arg("seat-a", local_instance="inst-a").ns == "mqtt-agent", "ag-06", "M3-裸agent放行"),
    ]
    for tag, msrc, verify_mut, fail_id, label in mut_specs:
        m = _exec_mutated_module(msrc, tag)
        try:
            expect(verify_mut(m), f"{label} 变异未真正改变目标行为")
            _expect_case_error(lambda m=m: run_addressing_vectors(m, block_addr), fail_id, label)
        finally:
            sys.modules.pop(m.__name__, None)
    mod_l1 = _exec_mutated_module(_addr_ast_mut("re"), "m2l1")
    try:
        _expect_raises(lambda: mod_l1.decode_ns_topic("org%2fproj"), "M2 纵深防御单正则失守仍应拦 %2f")
    finally:
        sys.modules.pop(mod_l1.__name__, None)

    # M4：AST 守门对合成非 stdlib / 反向 import 源码必报错。
    for bad_src in ("import paho.mqtt\n", "from common_config import Config\n", "from . import helper\n"):
        expect(_stdlib_ast_error(bad_src, "<mut-ast>") is not None, f"AST 纯 stdlib 守门漏检：{bad_src!r}")
    expect(_reverse_import_refs(ast.parse("import v2_addressing\nfrom v2_contract import X\n")) == ["v2_addressing", "v2_contract"],
           "AST 反向 import 检测漏检")
    for rel in ("mcp_tool_common.py", "hooks/astrbot/plugin/main.py",
                "agentc.py", "common_config.py", "v2_addressing.py"):
        expect(_reverse_import_gate_error(rel, "import v2_contract\n") is not None,
               f"AST 反向门未拒绝非白名单/冻结禁区 {rel}")
    for rel in ("webui_http.py", "webui_mcp.py", "node_identity.py", "common_proto.py",
                "bus_ops.py", "occupancy.py", "agentc_cmds_peers.py", "agentc_cmds_doctor.py"):
        expect(_reverse_import_gate_error(rel, "from v2_contract import V2_MCP_TOOLS\n") is None,
               f"AST 反向门误拒显式白名单 {rel}")
    expect(_reverse_import_gate_error("federation_bridge.py", "import v2_addressing\n") is None,
           "AST 反向门误拒 federation_bridge.py")
    expect(_reverse_import_gate_error("common_store.py", "import os\n") is None,
           "AST 反向门对无 v2_* import 的普通模块误报")

    print(f"[b61-v2-contract-and-addressing] V-1-1/V-1-2(寻址+三冻结块)/V-2-1 全绿；"
          f"向量 {total_vectors} 条全跑通过；纯 stdlib AST+子进程/零反向依赖守门 PASS；"
          f"M1(占位/b31)-M2(%2f/往返)-M3(裸agent)-M4(AST) 红锚全翻红")


run = case_b61_v2_contract_and_addressing


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B61_PORT") or _free_port()), sys.executable)
    try:
        case_b61_v2_contract_and_addressing(_env)
        print("[b61-v2-contract-and-addressing] PASS")
    finally:
        _env.cleanup()
