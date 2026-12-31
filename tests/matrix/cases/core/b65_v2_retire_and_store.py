"""b65-v2-retire-and-store：批65 T1 旧栈退役 / 四端插件去旧桥 / P2-3 本地存储守门。

覆盖 `V-1-1`、`V-1-2`、`V-1-3`（T1 侧可证伪面）：
  1. 28 个退役文件路径物理零残留；`code/` 与 T1 测试
     代码 AST/importlib 扫描零退役模块引用；`agentc` subparsers 恰 10 命令（批66 退役 6 旧令）；
  2. 四端插件版本/静态路由声明/4 工具白名单/Gemini v2 信封/三端 wake_core
     LF-SHA256 一致；ZCode 动态旧路由 404 + AstrBot 2.1.0 动态只读状态面；
  3. P2-3：messages/pending_outbox/group_messages 复合键（同 id 异 origin 不冲突）、
     旧单键库打开自动重建迁移保行、`migrate=False` 零 DDL、无碰撞路径编码及
     存量 legacy 目录双读；
  4. 矩阵登记：57 个退役 ID 清出（含批66 退役 30 格）、`b65-v2-retire-and-store` 在册、护栏常量未放宽。
"""
from __future__ import annotations

import ast
from datetime import datetime, timezone
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import uuid
from pathlib import Path

from matrix import db_seed as ds
from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR, REPO_ROOT
from matrix.ports import _free_port

RETIRED_FILES = (
    "code/agentd.py", "code/agentd_cli.py", "code/agentd_hook.py",
    "code/agentd_group.py", "code/agentd_receiver.py",
    "code/hooks/__init__.py", "code/hooks/idle_gate.py",
    "code/hooks/wake_retry.py", "code/hooks/zcode/__init__.py",
    "code/hooks/zcode/adapter.py", "code/hooks/astrbot/__init__.py",
    "code/hooks/astrbot/adapter.py", "code/hooks/antigravity/__init__.py",
    "code/hooks/antigravity/adapter.py", "code/pull.py",
    "code/pull_report.py", "code/mcp_stdio.py", "code/mcp_stdio_bus.py",
    "code/mcp_stdio_tools.py", "code/agentc_cmds_mcp.py",
    "references/mcp-stdio.md", "code/common.py", "code/confsel.py",
    "code/agentc_cmds_send.py", "code/agentc_cmds_reply.py", "code/agentc_cmds_inbox.py",
    "code/agentc_cmds_group.py", "code/agentc_crossns.py",
)
RETIRED_ROOTS = {
    "common", "confsel", "agentd", "agentd_cli", "agentd_hook", "agentd_group",
    "agentd_receiver", "pull", "pull_report", "mcp_stdio", "mcp_stdio_bus",
    "mcp_stdio_tools", "agentc_cmds_mcp", "hooks", "agentc_cmds_send", "agentc_cmds_reply",
    "agentc_cmds_inbox", "agentc_cmds_group", "agentc_crossns",
}
RETIRED_IDS = {
    "b25-agentd-hook-framework", "b28-group-wake-heal", "b34-wake-reliability", "b37-astrbot-hook",
    "b29-zcode-idle-gate", "q4-toml-inf-rc2", "b1-agentd-flags", "pair-agentd-inbox-settle",
    "b25-agentd-im-and-read", "b25-hook-antigravity", "b26-group-wake-and-cursor", "pull-toml-default",
    "b1-default-1800", "b1-flag-override", "b16-repull-equivalence", "b20-release-double-gate",
    "b10-pull-banner", "b32-stdio-mcp", "b35-mcp-multi-seat", "isatty-redirect-unread",
    "isatty-deliver-read", "isatty-pipe-unread", "receive-loop", "ghost-and-occupancy",
    "silent-broker-failure", "webui-lock-coexistence", "b20-peers-five-states",
    "inbox-since", "b24-outbox-two-phase", "b24-inbox-since", "f1-outbox", "pair-send-record-race",
    "reply-to-no-anchor", "settle-db-option", "shortname-resolve", "b20-outbox-stats",
    "b23-body-file-stdin", "b23-ns-shortname", "b23-pull-peers-ux", "b1-zero-card", "capability",
    "local-legend", "sample-timestamp", "state-vocabulary", "b4-cross-ns", "c1-two-bundle-visibility",
    "peers-json", "machine-id-legacy-card", "machine-id-discrimination",
    "pending-surface", "peers-local-views", "send-empty-body-guard", "b18-send-comma",
    "b18-send-invalid",
    "b9-cross-ns-gate", "b9-reply-from-ns", "b9-self-mail",
}
_IMPORT_CALLS = {"import_module", "spec_from_file_location", "__import__"}


def _retired_import_hits(path: Path) -> list[tuple[int, str]]:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"))
    except (OSError, SyntaxError):
        return []
    hits: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".")[0]
                if root in RETIRED_ROOTS:
                    hits.append((node.lineno, alias.name))
        elif isinstance(node, ast.ImportFrom):
            root = (node.module or "").split(".")[0]
            if root in RETIRED_ROOTS:
                hits.append((node.lineno, node.module or ""))
        elif isinstance(node, ast.Call):
            fn = node.func
            name = fn.attr if isinstance(fn, ast.Attribute) else (
                fn.id if isinstance(fn, ast.Name) else "")
            if name in _IMPORT_CALLS and node.args:
                arg = node.args[0]
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    if arg.value.split(".")[0] in RETIRED_ROOTS:
                        hits.append((node.lineno, arg.value))
    return hits


def _retired_string_hits(path: Path) -> list[tuple[int, str]]:
    """扫描消亡模块的原始探针字符串 / subprocess argv（跳过文档字符串）。"""
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"))
    except (OSError, SyntaxError):
        return []
    doc_ids: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef,
                             ast.ClassDef)) and node.body:
            first = node.body[0]
            if (isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant)
                    and isinstance(first.value.value, str)):
                doc_ids.add(id(first.value))
    root_alt = "|".join(sorted(RETIRED_ROOTS))
    imp_re = re.compile(rf"(?m)^\s*(?:from|import)\s+(?:{root_alt})\b")
    path_re = re.compile(
        r"(?<![\w/-])(?:agentd(?:_\w+)?|pull(?:_report)?|mcp_stdio(?:_\w+)?|"
        r"agentc_cmds_(?:mcp|send|reply|inbox|group)|agentc_crossns|common|confsel)\.py\b")
    hits: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
            continue
        if id(node) in doc_ids:
            continue
        val = node.value
        if val in (RETIRED_ROOTS - {"hooks"}) or val == "pull":
            hits.append((node.lineno, val))
        elif imp_re.search(val) or path_re.search(val):
            snippet = val[:100].replace("\n", "\\n")
            hits.append((node.lineno, snippet))
    return hits


def _check_retired_gone() -> None:
    present = [rel for rel in RETIRED_FILES if (REPO_ROOT / rel).exists()]
    expect(not present, f"退役旧栈文件仍存在：{present}")
    code_hits = {}
    for p in sorted((REPO_ROOT / "code").rglob("*.py")):
        if "__pycache__" in p.parts:
            continue
        h = _retired_import_hits(p)
        if h:
            code_hits[str(p.relative_to(REPO_ROOT))] = h
    expect(not code_hits, f"code/ 仍 import/动态加载退役模块：{code_hits}")
    t1_paths: set[Path] = {
        REPO_ROOT / "tests/matrix/v2_test_receiver.py",
        REPO_ROOT / "tests/matrix/paths.py",
    }
    for sub in ("cli", "hooks", "daemon"):
        t1_paths.update((REPO_ROOT / "tests/matrix/cases" / sub).glob("*.py"))
    t1_paths.update(
        REPO_ROOT / "tests/matrix/cases/core" / f for f in (
            "b65_v2_retire_and_store.py", "b33_slim_guard.py",
            "b37_mcp_brief_slim.py", "b59_mcp_and_security.py",
            "b60_decouple_and_store.py", "b61_v2_contract_and_addressing.py",
            "part2.py", "b32_liveness_truth.py",
        ))
    self_path = Path(__file__).resolve()
    raw_guard_skip = {
        self_path,
        (REPO_ROOT / "tests/matrix/cases/core/b33_slim_guard.py").resolve(),
        (REPO_ROOT / "tests/matrix/cases/cli/b27_retention.py").resolve(),
    }
    test_hits = {}
    for p in sorted(t1_paths):
        if not p.is_file():
            continue
        h = _retired_import_hits(p)
        if p.resolve() not in raw_guard_skip:
            h.extend(_retired_string_hits(p))
        if h:
            test_hits[str(p.relative_to(REPO_ROOT))] = h
    expect(not test_hits,
           f"T1 保留/守门测试仍引用退役模块/旧 argv/探针：{test_hits}")


def _check_agentc_commands(env: Env) -> None:
    code = (
        "import json, sys; sys.path.insert(0, sys.argv[1]);"
        "import agentc; print(json.dumps(sorted(agentc._known_command_names())))"
    )
    r = subprocess.run(
        [env.python, "-B", "-c", code, str(APP_DIR)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=30, cwd=str(REPO_ROOT), env=env.subenv)
    expect(r.returncode == 0, f"agentc 解析子命令失败：{r.stderr[-500:]}")
    got = set(json.loads((r.stdout or "").strip().splitlines()[-1]))
    want = {"register", "unregister", "prune", "bundle-check", "reconcile",
            "sync", "doctor", "env", "wake", "bus"}
    expect(got == want, f"agentc 子命令应恰 10 项：got={sorted(got)} want={sorted(want)}")
    expect(not (got & {"pull", "repull", "daemon", "mcp-serve", "request", "mcp",
                       "send", "reply", "inbox", "peers", "outbox", "group"}),
           "agentc 仍含退役子命令")
    src = (APP_DIR / "agentc.py").read_text(encoding="utf-8")
    for tomb in ("_cmd_mcp_retired", "_cmd_request_retired", "_known_bundle_agents_dirs",
                 "cmd_pull", "cmd_repull", "cmd_daemon"):
        expect(tomb not in src, f"agentc.py 仍残留墓碑/旧命令实现：{tomb}")
    psrc = ("import sys,argparse;sys.path.insert(0,sys.argv[1]);import agentc;ap=agentc._build_parser();s=[a for a in ap._actions if isinstance(a,argparse._SubParsersAction)];print(bool(s) and set(s[0].choices)==agentc._known_command_names())")
    r2 = subprocess.run([env.python, "-B", "-c", psrc, str(APP_DIR)], capture_output=True, text=True, timeout=30, cwd=str(REPO_ROOT), env=env.subenv)
    expect(r2.stdout.strip() == "True", f"agentc known 未从 subparsers 派生：{r2.stdout} {r2.stderr[-200:]}")


def _check_plugins(env: Env) -> None:
    zcode = REPO_ROOT / "code/hooks/zcode/plugin"
    astr = REPO_ROOT / "code/hooks/astrbot/plugin"
    agy = REPO_ROOT / "code/hooks/antigravity/plugin"
    gem = REPO_ROOT / "code/hooks/gemini/plugin"
    expect(json.loads((zcode / "package.json").read_text(encoding="utf-8"))["version"] == "0.9.0", "ZCode package.json 版本应为 0.9.0")
    expect(json.loads((zcode / ".zcode-plugin/plugin.json").read_text(encoding="utf-8"))["version"] == "0.9.0", "ZCode plugin.json 版本应为 0.9.0")
    expect("PLUGIN_VERSION, API_VERSION = \"2.1.0\"" in
           (astr / "main.py").read_text(encoding="utf-8"), "AstrBot 版本应为 2.1.0")
    expect("version: 2.1.0" in (astr / "metadata.yaml").read_text(encoding="utf-8"),
           "AstrBot metadata 版本应为 2.1.0")
    expect(json.loads((agy / "plugin.json").read_text(encoding="utf-8"))["version"] == "1.17.0", "AGY plugin.json 版本应为 1.17.0")
    expect(json.loads((gem / "plugin.json").read_text(encoding="utf-8"))["version"] == "0.5.0", "Gemini plugin.json 版本应为 0.5.0")

    zidx = (zcode / "index.js").read_text(encoding="utf-8")
    for banned in ('"/send"', '"/create"', '"/session/', 'pathname === "/status"',
                   'pathname === "/wake"', "cloud_mode_active"):
        expect(banned not in zidx, f"ZCode 源码仍残留旧路由/占位：{banned}")
    expect('"/cloud/status"' in zidx and '"127.0.0.1"' in zidx,
           "ZCode 管理端点/回环绑定缺失")
    for jf in (zcode / "package.json", zcode / ".zcode-plugin/plugin.json",
               zcode / "hooks/hooks.json"):
        expect(isinstance(json.loads(jf.read_text(encoding="utf-8")), dict),
               f"ZCode 插件 JSON 非法：{jf.name}")
    hook_matcher = (zcode / "hooks/hooks.json").read_text(encoding="utf-8")
    expect("bus_(?:brief|send|query)" in hook_matcher and "bus_doctor" not in hook_matcher,
           "ZCode PostToolUse matcher 未切 v2 3 常规工具（排除 bus_doctor）")
    post = (zcode / "hooks/post-tool.mjs").read_text(encoding="utf-8")
    expect("/__bus_(?:brief|send|query)$/" in post, "ZCode post-tool 白名单未切 3 工具")

    amain = (astr / "main.py").read_text(encoding="utf-8")
    for banned in ("ASTRBOT_MQTT_BRIDGE", "LocalShellComponent", "exec_managed",
                   "cloud_mode_active", '"/wake"', 'path.path == "/status"'):
        expect(banned not in amain, f"AstrBot 2.1.0 仍残留旧桥面：{banned}")
    expect('path.path == "/cloud/status"' in amain and 'method == "GET"' in amain,
           "AstrBot 只读 GET /cloud/status 缺失")
    expect('_mode = "off"' in amain and 'return "off"' in amain,
           "AstrBot 缺配置默认 off/fail-closed 缺失")

    agy_hook = (agy / "hooks/hook-handler.mjs").read_text(encoding="utf-8")
    wl_seg = agy_hook.split("WHITELIST", 1)[-1].split("]", 1)[0]
    expect(all(f'"{t}"' in wl_seg for t in ("bus_brief", "bus_send", "bus_query", "bus_doctor")), "AGY WHITELIST 须含 4 工具含 bus_doctor")
    agy_hooks_obj = json.loads((agy / "hooks.json").read_text(encoding="utf-8"))
    expect("bus_(brief|send|query|doctor)" in json.dumps(agy_hooks_obj) and "SessionStart" in json.dumps(agy_hooks_obj), "AGY hooks matcher 须含 bus_doctor 且含 SessionStart")
    for f in ("plugin.json", "bin/server.mjs", "README.md"):
        text = (agy / f).read_text(encoding="utf-8")
        expect("4 工具" in text, f"AGY {f} 未标明 4 工具")
        expect(not any(t in text for t in ("7 工具", "bus_inbox", "bus_reply",
                                           "bus_group_send", "bus_group_history")),
               f"AGY {f} 仍残留旧工具文档")

    genv = (gem / "lib/envelope.mjs").read_text(encoding="utf-8")
    expect("bus_send" in genv and "bus_reply" not in genv and
           "bus_group_send" not in genv, "Gemini envelope 未切 v2 bus_send 模板")
    expect("${ns}/${seat}" in genv and "${seat}@${ns}" not in genv,
           "Gemini seatAgent 未切 ns/seat")
    expect('{"reply_to":"${msgId}","body":"<回复正文>","agent":"${seatAgent}"}' in genv
           and '{"to":["${toField}"],"body":"<回复正文>","reply_to":"${msgId}"' in genv
           and '{"room":"${room}","body":"<回复正文>","agent":"${seatAgent}"}' in genv
           and '${fromNs && fromNs !== ns ? fromNs : ns}/${from}' in genv,
           "Gemini 回信模板未完整切到 v2 bus_send（reply_to/to/room/ns/seat）")

    # 三端 wake_core.mjs LF-SHA256 严格一致
    cores = [zcode / "lib/wake_core.mjs", agy / "lib/wake_core.mjs",
             gem / "lib/wake_core.mjs"]
    hashes = []
    for p in cores:
        raw = p.read_bytes()
        expect(b"\r\n" not in raw, f"wake_core.mjs 含 CRLF：{p}")
        hashes.append(hashlib.sha256(raw).hexdigest())
    expect(len(set(hashes)) == 1, f"wake_core.mjs 三端不一致：{hashes}")

    # 动态：ZCode 旧路由带有效载荷全部 404（非 409），管理端点存活
    bridge_file = env.tmp / f"b65-zcode-bridge-{uuid.uuid4().hex[:8]}.json"
    script = env.tmp / f"b65-zcode-probe-{uuid.uuid4().hex[:8]}.mjs"
    script.write_text(r'''
import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
const [pluginDir, bridgeFile] = process.argv.slice(2);
const mod = await import(pathToFileURL(path.join(pluginDir, "index.js")).href);
await mod.activate({
  extension: { id: "zcode-mqtt-wake", version: "0.8.0", path: pluginDir, dataPath: pluginDir },
  sessions: {
    async readSession() { return { summary: { status: "idle" } }; },
    async sendToSession() { return { admission: "accepted", delivery: "start_now" }; },
    async createSession() { return { creation: "created", delivery: "queued" }; },
  },
}, { bridgeFile });
try {
  const info = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
  const base = `http://127.0.0.1:${info.port}`;
  const headers = { Authorization: `Bearer ${info.token}`, "Content-Type": "application/json" };
  const probes = [
    ["POST", "/send", { sessionId: "sess_a", prompt: "hi" }],
    ["POST", "/create", { prompt: "hi" }],
    ["GET", "/session/sess_a", null],
    ["GET", "/status", null],
    ["POST", "/wake", { request_id: "x" }],
  ];
  for (const [method, p, body] of probes) {
    const r = await fetch(base + p, { method, headers,
      body: body === null ? undefined : JSON.stringify(body) });
    const j = await r.json();
    if (r.status !== 404) throw new Error(`${method} ${p} expected 404, got ${r.status} ${JSON.stringify(j)}`);
  }
  for (const p of ["/health", "/cloud/status"]) {
    const r = await fetch(base + p, { headers });
    if (r.status !== 200) throw new Error(`${p} expected 200, got ${r.status}`);
  }
  console.log("B65_ZCODE_DYNAMIC_OK");
} finally {
  await mod.deactivate();
}
''', encoding="utf-8")
    node = shutil.which("node")
    expect(node, "缺少 node，无法执行 ZCode 动态旧路由证伪")
    r = subprocess.run(
        [node, str(script), str(zcode), str(bridge_file)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=60, cwd=str(REPO_ROOT), env=env.subenv)
    expect(r.returncode == 0 and "B65_ZCODE_DYNAMIC_OK" in (r.stdout or ""),
           f"ZCode 动态旧路由探针失败：rc={r.returncode}\n{r.stdout[-800:]}\n{r.stderr[-1200:]}")

    # 动态：AstrBot 2.1.0 只读状态面/旧路由 404（复用 b37 极薄 stub 探针）
    from matrix.cases.hooks.b37_astrbot_plugin import _PROBE as astr_probe
    probe = env.tmp / f"b65-astrbot-probe-{uuid.uuid4().hex[:8]}.py"
    probe.write_text(astr_probe, encoding="utf-8")
    stub = env.tmp / f"b65-astrbot-stub-{uuid.uuid4().hex[:8]}"
    home = env.tmp / f"b65-astrbot-home-{uuid.uuid4().hex[:8]}"
    home.mkdir(parents=True, exist_ok=True)
    r = subprocess.run(
        [env.python, "-B", str(probe), str(REPO_ROOT), str(stub), str(home)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=120, cwd=str(REPO_ROOT),
        env={**env.subenv, "MQTT_AGENT_HOME": str(home), "PYTHONPATH": ""})
    expect(r.returncode == 0 and "B37-OK" in (r.stdout or ""),
           f"AstrBot 动态探针失败：rc={r.returncode}\n{r.stdout[-800:]}\n{r.stderr[-1500:]}")


def _schema(path: Path) -> list:
    con = sqlite3.connect(str(path))
    try:
        return con.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name").fetchall()
    finally:
        con.close()


def _check_store(env: Env) -> None:
    sys.path.insert(0, str(APP_DIR))
    from common_store import Store

    # 1) 新库复合键：同 id 不同 origin 不覆盖/共存
    fresh = env.tmp / f"b65-fresh-{uuid.uuid4().hex[:6]}.db"
    st = Store(fresh)
    try:
        base = {"id": "a" * 32, "ts": "2026-12-28T00:00:00+08:00",
                "sender": "peer", "body": "one", "via": "inbox",
                "received_at": "2026-12-28T00:00:00+08:00", "read": 0}
        st.add({**base, "origin_instance": "inst-a"}, via="inbox")
        st.add({**base, "origin_instance": "inst-b", "body": "two"}, via="inbox")
        rows = st.db.execute(
            "SELECT origin_instance, body FROM messages WHERE id=? ORDER BY origin_instance",
            ("a" * 32,)).fetchall()
        expect(rows == [("inst-a", "one"), ("inst-b", "two")],
               f"messages 复合键未共存：{rows}")
        expect(st.unread(origin_instance="inst-a")[0][3] == "one" and
               st.unread(origin_instance="inst-b")[0][3] == "two",
               "messages origin_instance 读过滤失效")
        st.mark_read(["a" * 32], origin_instance="inst-a")
        expect(st.count_unread("inst-a") == 0 and st.count_unread("inst-b") == 1,
               "messages mark_read(origin) 误伤他 origin")
        st.mark_read(["a" * 32], origin_instance="inst-b")
        st.mark_delivered(["a" * 32], origin_instance="inst-a")
        dlv = dict(st.db.execute(
            "SELECT origin_instance, delivered_at FROM messages WHERE id=?",
            ("a" * 32,)).fetchall())
        expect(dlv.get("inst-a") and dlv.get("inst-b") is None,
               f"mark_delivered(origin) 越界：{dlv}")
        mid = "b" * 32
        st.record_pending(mid, "peer", "p-one", origin_instance="inst-a")
        st.record_pending(mid, "peer", "p-two", origin_instance="inst-b")
        prows = st.db.execute(
            "SELECT origin_instance, full_body FROM pending_outbox WHERE msg_id=? ORDER BY origin_instance",
            (mid,)).fetchall()
        expect(prows == [("inst-a", "p-one"), ("inst-b", "p-two")],
               f"pending_outbox 复合键未共存：{prows}")
        # 双 origin 同 id 的 pending 操作必须严格隔离（不串 origin 误删/误核销）
        pm = "d" * 32
        st.record_pending(pm, "peer-a", "pa", origin_instance="inst-a")
        st.record_pending(pm, "peer-b", "pb", origin_instance="inst-b")
        expect(st.pending_row(pm, origin_instance="inst-a")[0] == "peer-a"
               and st.pending_row(pm, origin_instance="inst-b")[0] == "peer-b",
               "pending_row 未按 origin 隔离")
        expect(st.confirm_pending([pm], origin_instance="inst-a") == 1,
               "confirm_pending(inst-a) 应恰更新 1 行")
        pr = dict(st.db.execute(
            "SELECT origin_instance, confirmed_at FROM pending_outbox WHERE msg_id=?",
            (pm,)).fetchall())
        expect(pr.get("inst-a") and pr.get("inst-b") is None,
               f"confirm_pending 跨 origin 误核销：{pr}")
        expect(st.mark_replied([(pm, "9" * 32)], origin_instance="inst-b") == 1,
               "mark_replied(inst-b) 应恰更新 1 行")
        pr2 = dict(st.db.execute(
            "SELECT origin_instance, replied_at FROM pending_outbox WHERE msg_id=?",
            (pm,)).fetchall())
        expect(pr2.get("inst-b") and pr2.get("inst-a") is None,
               f"mark_replied 跨 origin 误写：{pr2}")
        cleared, skipped = st.settle_pending(
            [pm], "ev-origin", origin_instance="inst-a")
        pr3 = dict(st.db.execute(
            "SELECT origin_instance, settle_at FROM pending_outbox WHERE msg_id=?",
            (pm,)).fetchall())
        expect(cleared == [pm] and skipped == []
               and pr3.get("inst-a") and pr3.get("inst-b") is None,
               f"settle_pending 跨 origin 误核销：{(cleared, skipped, pr3)}")
        dm = "e" * 32
        st.record_pending(dm, "peer-a", "da", origin_instance="inst-a")
        st.record_pending(dm, "peer-b", "db", origin_instance="inst-b")
        expect(st.delete_pending(dm, origin_instance="inst-a") == 1,
               "delete_pending(inst-a) 应恰删 1 行")
        dr = st.db.execute(
            "SELECT origin_instance FROM pending_outbox WHERE msg_id=?",
            (dm,)).fetchall()
        expect(dr == [("inst-b",)],
               f"delete_pending 跨 origin 误删：{dr}")
        gm = {"id": "c" * 32, "ts": "2026-12-28T00:00:00+08:00",
              "from": "peer", "body": "ga", "room": "default"}
        st.add_group_message(gm, room="default", origin_instance="inst-a")
        st.add_group_message({**gm, "body": "gb"}, room="default",
                             origin_instance="inst-b")
        grows = st.db.execute(
            "SELECT origin_instance, count(*) FROM group_messages WHERE id=? GROUP BY origin_instance",
            ("c" * 32,)).fetchall()
        expect(sorted(grows, key=lambda r: r[0]) == [("inst-a", 1), ("inst-b", 1)],
               f"group_messages 复合键未共存：{grows}")
        expect(st.lookup_group_message("c" * 32, origin_instance="inst-a")["body"] == "ga"
               and st.lookup_group_message("c" * 32, origin_instance="inst-b")["body"] == "gb",
               "lookup_group_message 未按 origin 隔离")
        ha, ta = st.group_history("default", origin_instance="inst-a")
        hb, tb = st.group_history("default", origin_instance="inst-b")
        expect(ta == tb == 1 and [x["body"] for x in ha] == ["ga"]
               and [x["body"] for x in hb] == ["gb"],
               f"group_history 未按 origin 隔离：{ha} / {hb}")
        for i in range(2):
            for oi in ("inst-a", "inst-b"):
                st.add_group_message(
                    {"id": f"{i}{oi[-1]}" + "0" * 30, "body": "p", "room": "prune"},
                    room="prune", origin_instance=oi)
        expect(st.prune_group_messages(0, 1, origin_instance="inst-a") == 1,
               "prune_group_messages(inst-a) 应恰删 1 行")
        pc = dict(st.db.execute(
            "SELECT origin_instance, COUNT(*) FROM group_messages"
            " WHERE room='prune' GROUP BY origin_instance").fetchall())
        expect(pc == {"inst-a": 1, "inst-b": 2},
               f"prune_group_messages 跨 origin 误删：{pc}")
        cols = {t: [r[1] for r in st.db.execute(f"PRAGMA table_info({t})")]
                for t in ("messages", "pending_outbox", "group_messages")}
        for t in cols:
            expect("origin_instance" in cols[t], f"{t} 缺 origin_instance 列")
    finally:
        st.db.close()

    # 1a) 默认 origin 读写闭环 + group after/count + pending 查询/清退按 origin 隔离
    st_a = Store(env.tmp / f"b65-origin-a-{uuid.uuid4().hex[:6]}.db", instance_id="inst-a")
    try:
        mb = "1" * 32
        base = {"ts": "2026-12-28T00:00:00+08:00", "sender": "peer",
                "via": "inbox", "received_at": "2026-12-28T00:00:00+08:00", "read": 0}
        for oi, body in (("inst-a", "one"), ("inst-b", "two")):
            st_a.add({**base, "id": mb, "body": body, "origin_instance": oi}, via="inbox")
        expect([r[3] for r in st_a.unread()] == ["one"]
               and st_a.count_unread() == 1, f"默认 unread/count 未按本席 origin：{st_a.unread()}")
        expect(len(st_a.unread(origin_instance="*")) == 2
               and st_a.count_unread("*") == 2, "unread('*') 未返回全源")
        expect([r[3] for r in st_a.recent()] == ["one"],
               f"默认 recent 未按本席 origin：{st_a.recent()}")
        since = datetime(2000, 1, 1, tzinfo=timezone.utc)
        rows_a, total_a, _, _ = st_a.since(since)
        rows_b, total_b, _, _ = st_a.since(since, origin_instance="inst-b")
        expect(total_a == 1 and [r[3] for r in rows_a] == ["one"]
               and total_b == 1 and [r[3] for r in rows_b] == ["two"],
               f"since 默认/显式 origin 过滤失效：{total_a} {total_b}")
        st_a.mark_read([mb])
        expect(st_a.count_unread() == 0 and st_a.unread() == []
               and st_a.count_unread("inst-b") == 1
               and st_a.unread(origin_instance="inst-b")[0][3] == "two",
               "默认 mark_read 与 unread 口径不一致")
        expect(st_a.count_undelivered() == 1 and len(st_a.undelivered()) == 1,
               "默认 undelivered/count_undelivered 未按本席 origin")
        st_a.mark_delivered([mb])
        expect(st_a.count_undelivered() == 0 and st_a.undelivered() == [],
               "默认 mark_delivered 与 undelivered 口径不一致")
        mb2 = "2" * 32
        for oi in ("inst-a", "inst-b"):
            st_a.add({**base, "id": mb2, "ts": "2026-12-28T00:00:01+08:00",
                      "received_at": "2026-12-28T00:00:01+08:00", "body": oi,
                      "origin_instance": oi}, via="inbox")
        expect(st_a.mark_all_read() == 1 and st_a.count_unread() == 0
               and st_a.count_unread("inst-b") == 2,
               "默认 mark_all_read 未与 count_unread 同口径")
        expect(st_a.mark_all_read("inst-b") == 2
               and st_a.count_unread("inst-b") == 0,
               "显式 mark_all_read(inst-b) 未收敛")
        # group_messages_after / count 双 origin 同 id 隔离（默认/显式）
        for oi, body in (("inst-a", "ga"), ("inst-b", "gb")):
            st_a.add_group_message({"id": "4" * 32, "body": body, "room": "default"},
                                   room="default", origin_instance=oi)
        ga = st_a.group_messages_after("default", 0)
        gb = st_a.group_messages_after("default", 0, origin_instance="inst-b")
        expect(len(ga) == 1 and ga[0]["body"] == "ga" and len(gb) == 1
               and gb[0]["body"] == "gb"
               and st_a.count_group_messages_after("default", 0) == 1
               and st_a.count_group_messages_after("default", 0, origin_instance="*") == 2,
               f"group_messages_after/count 未按 origin 隔离：{ga} / {gb}")
    finally:
        st_a.db.close()

    # pending 查询/超时/清退三路径双 origin 隔离
    sp = Store(env.tmp / f"b65-pending-origin-{uuid.uuid4().hex[:6]}.db", instance_id="inst-a")
    try:
        pm = "7" * 32
        for oi, rec in (("inst-a", "peer-a"), ("inst-b", "peer-b")):
            sp.record_pending(pm, rec, "p", sent_at="2000-01-01T00:00:00+00:00", origin_instance=oi)
        ua = sp.get_unconfirmed_pending(0.0)
        ub = sp.get_unconfirmed_pending(0.0, origin_instance="inst-b")
        expect([r[1] for r in ua] == ["peer-a"] and [r[1] for r in ub] == ["peer-b"],
               f"get_unconfirmed_pending 未按 origin 隔离：{ua} / {ub}")
        expect(sp.pending_open()[0] == 1 and sp.pending_open("*")[0] == 2
               and sp.pending_open(origin_instance="inst-b")[0] == 1,
               "pending_open 未按 origin 隔离/全源")
        expect(len(sp.get_unconfirmed_pending(0.0, origin_instance="*")) == 2,
               "get_unconfirmed_pending('*') 未返回全源")
        sp.mark_pending_warned([pm])
        expect(sp.get_unconfirmed_pending(0.0) == []
               and len(sp.get_unconfirmed_pending(0.0, origin_instance="inst-b")) == 1,
               "默认 mark_pending_warned 未与查询同口径")
        sp.record_pending(pm, "peer-a2", "p", sent_at="2000-01-01T00:00:00+00:00",
                          origin_instance="inst-b")
        expect(sp.clean_expired_pending(keep_days=7) == 1,
               "默认 clean_expired_pending 应只清本席 origin 1 行")
        left = sp.db.execute("SELECT origin_instance FROM pending_outbox"
                             " WHERE msg_id=?", (pm,)).fetchall()
        expect(left == [("inst-b",)],
               f"clean_expired_pending 跨 origin 误删/漏删：{left}")
        expect(sp.clean_expired_pending(keep_days=7, origin_instance="inst-b") == 1
               and sp.db.execute("SELECT COUNT(*) FROM pending_outbox").fetchone()[0] == 0,
               "显式 clean_expired_pending(inst-b) 未清剩余行")
    finally:
        sp.db.close()

    # 1b) Store 实例来源单源：显式 instance_id > env；非法 fail-closed
    saved_iid = os.environ.get("MQTT_AGENT_INSTANCE_ID")
    try:
        os.environ["MQTT_AGENT_INSTANCE_ID"] = "inst-env01"
        st_env = Store(env.tmp / f"b65-env-{uuid.uuid4().hex[:6]}.db",
                       instance_id="inst-explicit")
        try:
            expect(st_env._default_origin() == "inst-explicit",
                   "Store 显式 instance_id 未优先于 env")
            st_env.record_pending("f" * 32, "peer", "x")
            expect(st_env.pending_row("f" * 32, origin_instance="inst-explicit") is not None,
                   "显式 instance_id 未写入 pending origin")
        finally:
            st_env.db.close()
        os.environ["MQTT_AGENT_INSTANCE_ID"] = " bad id "
        st_bad = Store(env.tmp / f"b65-badenv-{uuid.uuid4().hex[:6]}.db")
        try:
            raised = False
            try:
                st_bad._default_origin()
            except ValueError:
                raised = True
            expect(raised, "非法 MQTT_AGENT_INSTANCE_ID 未 fail-closed")
        finally:
            st_bad.db.close()
        raised = False
        try:
            Store(env.tmp / f"b65-badarg-{uuid.uuid4().hex[:6]}.db",
                  instance_id="Bad!")
        except ValueError:
            raised = True
        expect(raised, "Store(instance_id=非法) 未 fail-closed")
    finally:
        if saved_iid is None:
            os.environ.pop("MQTT_AGENT_INSTANCE_ID", None)
        else:
            os.environ["MQTT_AGENT_INSTANCE_ID"] = saved_iid

    # 2) 旧单键库自动重建迁移：行数与内容零丢失
    legacy = env.tmp / f"b65-legacy-{uuid.uuid4().hex[:6]}.db"
    con = sqlite3.connect(str(legacy))
    con.executescript("""
        CREATE TABLE messages (
            id TEXT PRIMARY KEY, ts TEXT NOT NULL, sender TEXT NOT NULL,
            recipient TEXT, body TEXT NOT NULL, reply_to TEXT,
            via TEXT NOT NULL DEFAULT 'inbox', received_at TEXT NOT NULL,
            read INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE pending_outbox (
            msg_id TEXT PRIMARY KEY, recipient TEXT NOT NULL,
            body_snippet TEXT, sent_at TEXT NOT NULL, confirmed_at TEXT,
            warned_at TEXT
        );
        CREATE TABLE group_messages (
            seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL,
            room TEXT NOT NULL DEFAULT 'default', ts TEXT NOT NULL,
            sender TEXT NOT NULL, from_ns TEXT, body TEXT NOT NULL,
            reply_to TEXT, mentions TEXT NOT NULL DEFAULT '[]',
            mention_all INTEGER NOT NULL DEFAULT 0, received_at TEXT NOT NULL
        );
        CREATE TABLE group_cursors (
            room TEXT PRIMARY KEY,
            last_delivered_seq INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL
        );
    """)
    ts_leg = "2026-01-01T00:00:00+08:00"
    for sql, args in (
        ("INSERT INTO messages (id,ts,sender,recipient,body,via,received_at,read) VALUES (?,?,?,?,?,?,?,?)", ("1" * 32, ts_leg, "p", "me", "legacy-body", "inbox", ts_leg, 0)),
        ("INSERT INTO pending_outbox (msg_id,recipient,body_snippet,sent_at) VALUES (?,?,?,?)", ("2" * 32, "peer", "snip", ts_leg)),
        ("INSERT INTO group_messages (id,room,ts,sender,body,received_at) VALUES (?,?,?,?,?,?)", ("3" * 32, "default", ts_leg, "p", "legacy-group", ts_leg)),
        ("INSERT INTO group_cursors (room,last_delivered_seq,updated_at) VALUES (?,?,?)", ("default", 7, ts_leg)),
    ):
        ds.raw_sql(con, sql, args, reason="legacy-single-key-seed", commit=False)
    con.commit(); con.close()
    before = legacy.read_bytes()
    # migrate=False：零 DDL（schema 完全不变）
    legacy_nomig = env.tmp / f"b65-nomig-{uuid.uuid4().hex[:6]}.db"
    legacy_nomig.write_bytes(before)
    snap_before = _schema(legacy_nomig)
    st0 = Store(legacy_nomig, migrate=False)
    try:
        # 只读查询旧库也不触迁移；缺群表/旧表查询按实现容错
        snap_after = _schema(legacy_nomig)
        expect(snap_after == snap_before, "Store(migrate=False) 触发了 DDL")
    finally:
        st0.db.close()

    stl = Store(legacy)
    try:
        mcols = [r[1] for r in stl.db.execute("PRAGMA table_info(messages)")]
        pcols = [r[1] for r in stl.db.execute("PRAGMA table_info(pending_outbox)")]
        gcols = [r[1] for r in stl.db.execute("PRAGMA table_info(group_messages)")]
        expect("origin_instance" in mcols and "origin_instance" in pcols and
               "origin_instance" in gcols, "旧库迁移后缺 origin_instance")
        pk = [r[1] for r in sorted(
            [r for r in stl.db.execute("PRAGMA table_info(messages)") if r[5]],
            key=lambda r: r[5])]
        expect(pk == ["origin_instance", "id"], f"messages 复合主键错：{pk}")
        r = stl.db.execute(
            "SELECT origin_instance, body FROM messages WHERE id=?",
            ("1" * 32,)).fetchone()
        expect(r == ("local", "legacy-body"), f"旧 messages 行迁移丢失/篡改：{r}")
        rp = stl.db.execute(
            "SELECT origin_instance, recipient FROM pending_outbox WHERE msg_id=?",
            ("2" * 32,)).fetchone()
        expect(rp == ("local", "peer"), f"旧 pending 行迁移丢失：{rp}")
        rg = stl.db.execute(
            "SELECT seq, origin_instance, body FROM group_messages WHERE id=?",
            ("3" * 32,)).fetchone()
        expect(rg is not None and rg[0] == 1 and rg[1] == "local"
               and rg[2] == "legacy-group", f"旧 group 行迁移错：{rg}")
        # 迁移后可插入异 origin 同 id，不覆盖旧行
        stl.add({"id": "1" * 32, "ts": "2026-02-01T00:00:00+08:00",
                 "sender": "p2", "body": "new-origin",
                 "origin_instance": "inst-new", "via": "inbox",
                 "received_at": "2026-02-01T00:00:00+08:00", "read": 0}, via="inbox")
        rows = stl.db.execute(
            "SELECT origin_instance, body FROM messages WHERE id=? ORDER BY origin_instance",
            ("1" * 32,)).fetchall()
        expect(rows == [("inst-new", "new-origin"), ("local", "legacy-body")],
               f"迁移后新旧 origin 同 id 冲突：{rows}")
        # 旧 group seq 不回退
        ok, seq = stl.add_group_message(
            {"id": "4" * 32, "ts": "2026-02-01T00:00:00+08:00",
             "from": "p", "body": "after-mig"}, room="default")
        expect(ok and seq >= 2, f"迁移后 AUTOINCREMENT 序号异常：{ok} {seq}")
    finally:
        stl.db.close()


def _check_paths(env: Env) -> None:
    sys.path.insert(0, str(APP_DIR))
    from common_config import (Config, identity_path, legacy_pool_db_candidates,
                               legacy_slugify_for_path, resolve_pool_db_path,
                               slugify_for_path)
    vals = ["a/b", "a_b", "a%2Fb", "A", "a", "..", ".", "mqtt-agent", "public",
            "abc.", "con", "prn", "aux", "nul", "com1", "com9", "lpt1", "lpt9"]
    mapped = [slugify_for_path(v) for v in vals]
    expect(len(set(mapped)) == len(vals),
           f"slugify_for_path 碰撞：{dict(zip(vals, mapped))}")
    expect(slugify_for_path("public") == "public", "安全小写名不应被改写")
    expect(slugify_for_path("..") != ".." and "/" not in slugify_for_path("a/b"),
           "危险路径段未编码")
    for bad_name in ("abc.", "con", "prn", "aux", "nul", "com1", "lpt9"):
        enc = slugify_for_path(bad_name)
        expect(enc != bad_name and "%" in enc,
               f"尾随点/Windows 保留名未强制编码：{bad_name!r} -> {enc!r}")
    expect(slugify_for_path("con.txt") != "con.txt"
           and slugify_for_path("abc.") != slugify_for_path("abc"),
           "Windows 保留名带扩展名/尾随点仍可能碰撞")
    expect(legacy_slugify_for_path("a/b") == "a_b", "legacy_slugify_for_path 兼容口径丢失")

    # 存量 legacy 目录双读：旧编码目录存在且新编码不存在 ⇒ 仍指向旧目录
    base = env.tmp / f"b65-home-{uuid.uuid4().hex[:6]}"
    ns = "a/b"
    old_dir = base / legacy_slugify_for_path(ns) / "me"
    old_dir.mkdir(parents=True, exist_ok=True)
    cfg = Config(namespace=ns, agent_id="me", home=base, worktree="w")
    expect(cfg.data_dir == old_dir,
           f"存量 legacy 目录双读失败：{cfg.data_dir} != {old_dir}")
    old_id = base / "identities" / legacy_slugify_for_path(ns) / "me.toml"
    old_id.parent.mkdir(parents=True, exist_ok=True)
    old_id.write_text("x = 1\n", encoding="utf-8")
    expect(identity_path(ns, "me", base) == old_id,
           f"identity_path 未双读存量 legacy 目录：{identity_path(ns, 'me', base)}")
    new_id = base / "identities" / slugify_for_path(ns) / "me.toml"
    new_id.parent.mkdir(parents=True, exist_ok=True)
    new_id.write_text("x = 2\n", encoding="utf-8")
    expect(identity_path(ns, "me", base) == new_id,
           "identity_path 新路径存在时未优先新路径")
    # 同 slug 不同 ns 在无 legacy 目录时绝不撞目录（新编码无碰撞）
    base2 = env.tmp / f"b65-home2-{uuid.uuid4().hex[:6]}"
    d1 = Config(namespace="a/b", agent_id="me", home=base2, worktree="w").data_dir
    d2 = Config(namespace="a_b", agent_id="me", home=base2, worktree="w").data_dir
    expect(d1 != d2, f"同 slug 不同 ns 目录碰撞：{d1} == {d2}")
    # 池库路径双读 + --prune-ns 双清候选
    pool_dir = env.tmp / f"b65-pool-{uuid.uuid4().hex[:6]}"
    pool_dir.mkdir(parents=True, exist_ok=True)
    legacy_db = pool_dir / f"{legacy_slugify_for_path(ns)}.db"
    legacy_db.write_bytes(b"old")
    new_db = pool_dir / f"{slugify_for_path(ns)}.db"
    expect(resolve_pool_db_path(pool_dir, ns) == legacy_db
           and legacy_pool_db_candidates(pool_dir, ns) == [legacy_db],
           "pool 旧路径双读/候选失败")
    new_db.write_bytes(b"new")
    expect(resolve_pool_db_path(pool_dir, ns) == new_db
           and legacy_db in legacy_pool_db_candidates(pool_dir, ns),
           "pool 新路径存在时应优先且旧候选保留供双清")
    expect(resolve_pool_db_path(pool_dir, "other/ns")
           == pool_dir / f"{slugify_for_path('other/ns')}.db",
           "pool 无存量文件应返回新路径")


def _check_matrix() -> None:
    sys.path.insert(0, str(REPO_ROOT / "tests"))
    sys.path.insert(0, str(APP_DIR))
    import matrix.registry as reg
    import matrix.tiers as tiers
    import matrix.weights as weights
    names = [n for n, _ in reg.CASES]
    s = set(names)
    expect(not (s & RETIRED_IDS), f"registry 仍含退役格：{sorted(s & RETIRED_IDS)}")
    expect("b65-v2-retire-and-store" in s, "registry 未登记 b65-v2-retire-and-store")
    expect(len(names) == len(s), f"registry 重复 ID：{len(names)-len(s)}")
    expect(tiers.FAST_WEIGHT_CAP <= 1750.0,
           f"FAST_WEIGHT_CAP 超上限：{tiers.FAST_WEIGHT_CAP}")
    expect(len(tiers.LIGHTWEIGHT_MUTATION_CASES) == 7,
           f"LIGHTWEIGHT_MUTATION_CASES 应恰 7：{len(tiers.LIGHTWEIGHT_MUTATION_CASES)}")
    missing_full = sorted(s - set(weights._CASE_WEIGHTS))
    expect(not missing_full, f"_CASE_WEIGHTS 缺键：{missing_full}")
    fast = s - set(tiers.FULL_ONLY_CASES)
    missing_fast = sorted(fast - set(weights._CASE_WEIGHTS_FAST))
    expect(not missing_fast, f"_CASE_WEIGHTS_FAST 缺键：{missing_fast}")
    total = sum(float(weights._CASE_WEIGHTS_FAST[n]) for n in fast)
    expect(total <= float(tiers.FAST_WEIGHT_CAP),
           f"fast 总权超限：{total:.1f} > {tiers.FAST_WEIGHT_CAP}")
    expect(set(tiers.FULL_ONLY_CASES) <= s, "FULL_ONLY_CASES 含未知格")
    expect(set(tiers.MUTATION_CASES) <= s, "MUTATION_CASES 含未知格")
    for dom, anchors in tiers.DOMAIN_ANCHORS.items():
        miss = [a for a in anchors if a not in s]
        expect(not miss, f"{dom} 域锚点含未知格：{miss}")


def case_b65_v2_retire_and_store(env: Env) -> None:
    _check_retired_gone()
    _check_agentc_commands(env)
    _check_plugins(env)
    _check_store(env)
    _check_paths(env)
    _check_matrix()
    print("    [b65-v2-retire-and-store] 28 退役文件零残留 / code+T1 AST 零退役 import / "
          "agentc=10 / 四端插件去旧桥+4 工具+版本+动态 404 / P2-3 复合键+旧库迁移+"
          "migrate=False 零 DDL / 路径无碰撞双读 / 矩阵常量未放宽 全绿")


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B65_T1_PORT") or _free_port()), sys.executable)
    try:
        case_b65_v2_retire_and_store(_env)
    finally:
        _env.cleanup()
