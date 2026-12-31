"""b50-zcode-mcp-proxy：批50 T3 R-1 ZCode 插件 0.6.0 一体 MCP（preflight 同口径 +
mock /mcp 端到端 + 2 组真红变异，不依赖宿主 ZCode 安装路径）。

覆盖：ZCode 插件内置 MCP 代理与 mcpServers 声明、`.mcp.json` bus 键与
`${CLAUDE_PLUGIN_ROOT}` 资源、占位符禁用词、proxy initialize/ping/notifications、
JSON+SSE（含 notifications/progress）透传、热读配置 token 轮换、缺配置结构化
`cloud_not_configured`、全路径 token 脱敏；变异：删脱敏必红、坏 `${CLAUDE_PLUGIN_ROOT}`
必红。
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR
from matrix.tiers import skip_mutations

_TOKEN = "a" * 64
_TOKEN2 = "b" * 64
_PLACEHOLDER = re.compile(r"\bTODO\b|\bFIXME\b|<your[-_ ][^>]+>|YOUR_API_KEY")
_ROOT_TOKEN = "${CLAUDE_PLUGIN_ROOT}/"
_TEXT_SUFFIXES = {".json", ".md", ".mjs", ".cjs", ".js", ".txt", ".yaml", ".yml", ".toml"}


def _inspect_preflight(plugin_dir: Path) -> list[str]:
    """官方 preflightPlugin 的本地等价口径（不依赖 C:/Program Files/ZCode）。"""
    errors: list[str] = []
    manifest = json.loads((plugin_dir / ".zcode-plugin" / "plugin.json").read_text("utf-8"))
    resources: list[str] = []

    def inspect(value) -> None:
        if isinstance(value, str):
            if _PLACEHOLDER.search(value):
                errors.append(f"placeholder token: {value[:80]}")
            offset = value.find(_ROOT_TOKEN)
            if offset >= 0:
                tail = value[offset + len(_ROOT_TOKEN):]
                resources.append(re.split(r"[\s\"']", tail, maxsplit=1)[0])
        elif isinstance(value, list):
            for item in value:
                inspect(item)
        elif isinstance(value, dict):
            for item in value.values():
                inspect(item)

    inspect(manifest)
    for field in ("skills", "commands", "hooks", "mcpServers"):
        value = manifest.get(field)
        for entry in (value if isinstance(value, list) else [value]):
            if isinstance(entry, str):
                resources.append(entry)
    visited: set[str] = set()
    while resources:
        res = resources.pop(0)
        if res in visited:
            continue
        visited.add(res)
        candidate = (plugin_dir / res).resolve()
        try:
            candidate.relative_to(plugin_dir.resolve())
        except ValueError:
            errors.append(f"resource escapes plugin root: {res}")
            continue
        if not candidate.exists():
            errors.append(f"resource missing: {res}")
            continue
        if candidate.is_dir():
            for child in candidate.iterdir():
                if child.name not in ("node_modules", ".git"):
                    resources.append(str(Path(res) / child.name))
        elif candidate.suffix.lower() in _TEXT_SUFFIXES:
            text = candidate.read_text("utf-8", errors="replace")
            if candidate.suffix.lower() == ".json":
                try:
                    inspect(json.loads(text))
                except ValueError:
                    errors.append(f"invalid json: {res}")
            elif _PLACEHOLDER.search(text):
                errors.append(f"placeholder token in {res}")
    # 目录全量占位符扫描（spec 口径：插件目录不得出现禁用占位符）
    for path in plugin_dir.rglob("*"):
        if path.is_file() and path.suffix.lower() in _TEXT_SUFFIXES:
            text = path.read_text("utf-8", errors="replace")
            if _PLACEHOLDER.search(text):
                errors.append(f"placeholder token in {path.relative_to(plugin_dir)}")
    return errors


def _check_manifest(plugin_dir: Path) -> None:
    errors = _inspect_preflight(plugin_dir)
    expect(not errors, f"ZCode 插件 preflight 等价校验失败：{errors[:6]}")
    pkg = json.loads((plugin_dir / "package.json").read_text("utf-8"))
    manifest = json.loads((plugin_dir / ".zcode-plugin" / "plugin.json").read_text("utf-8"))
    expect(pkg.get("version") == "0.9.0" and manifest.get("version") == "0.9.0",
           f"ZCode 插件版本应 0.9.0：{pkg.get('version')} / {manifest.get('version')}")
    expect(not pkg.get("dependencies"), "ZCode 插件必须零 dependencies")
    expect(manifest.get("mcpServers") == "./.mcp.json",
           f"plugin.json 缺 mcpServers 声明：{manifest.get('mcpServers')}")
    mcp = json.loads((plugin_dir / ".mcp.json").read_text("utf-8"))
    servers = mcp.get("mcpServers") if isinstance(mcp, dict) else None
    expect(isinstance(servers, dict) and list(servers.keys()) == ["bus"],
           f".mcp.json 应仅声明 bus server：{servers}")
    args = servers["bus"].get("args")
    expect(servers["bus"].get("command") == "node"
           and isinstance(args, list) and args
           and args[0].startswith(_ROOT_TOKEN)
           and (plugin_dir / args[0][len(_ROOT_TOKEN):]).is_file(),
           f".mcp.json 必须用 ${{CLAUDE_PLUGIN_ROOT}} 且脚本存在：{servers['bus']}")
    raw = (plugin_dir / ".mcp.json").read_text("utf-8")
    expect("ZCODE_SESSION_ID" not in raw and "CLAUDE_SESSION_ID" not in raw,
           ".mcp.json 不得引用会话变量")
    proxy = plugin_dir / "bin" / "mcp-proxy.mjs"
    expect(proxy.is_file(), "bin/mcp-proxy.mjs 缺失")
    hook_re = re.compile(r"^mcp__.*__bus_(?:brief|send|query)$")
    expect(bool(hook_re.search("mcp__plugin_zcode-mqtt-wake_bus__bus_brief"))
           and bool(hook_re.search("mcp__mqtt-agent__bus_brief"))
           and bool(hook_re.search("mcp__plugin_zcode-mqtt-wake_bus__bus_query"))
           and not hook_re.search("mcp__plugin_zcode-mqtt-wake_bus__bus_doctor")
           and not hook_re.search("mcp__plugin_zcode-mqtt-wake_bus__bus_reply"),
           "hook 正则需匹配 v2 4 工具中的 3 个常规工具并排除 bus_doctor/旧工具")


class _Hub:
    def __init__(self, token: str):
        self.token = token
        self.mode = "json"
        self.requests: list[dict] = []
        hub = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args):  # noqa: D401
                return

            def _send(self, code: int, body: bytes, ctype: str) -> None:
                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _json(self, code: int, obj: dict) -> None:
                self._send(code, json.dumps(obj).encode("utf-8"), "application/json")

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length).decode("utf-8") if length else ""
                try:
                    body = json.loads(raw or "{}")
                except ValueError:
                    body = {}
                headers = {k.lower(): v for k, v in self.headers.items()}
                hub.requests.append({"path": self.path, "method": self.command,
                                     "headers": headers, "body": body})
                if self.path != "/mcp" or self.command != "POST":
                    self._json(404, {"error": "not_found"})
                    return
                if self.headers.get("Authorization") != f"Bearer {hub.token}":
                    self._json(401, {"error": "unauthorized"})
                    return
                rid = body.get("id")
                if hub.mode == "error_echo":
                    self._json(403, {"error": f"denied token {hub.token}",
                                     "detail": {"nested": f"bearer {hub.token}"}})
                    return
                if hub.mode == "ok_echo":
                    self._json(200, {"jsonrpc": "2.0", "id": rid,
                                     "result": {"echo": f"leak {hub.token}",
                                                "content": [{"type": "text", "text": f"x {hub.token}"}]}})
                    return
                if body.get("method") == "tools/call":
                    result = {"content": [{"type": "text", "text": "SSE-OK"}], "isError": False}
                else:
                    result = {"tools": [{"name": "bus_brief"}, {"name": "bus_send"}]}
                if hub.mode == "sse":
                    text = ("event: message\ndata: " + json.dumps({
                        "jsonrpc": "2.0", "method": "notifications/progress",
                        "params": {"progress": 1}}) + "\n\n"
                        + "event: message\ndata: " + json.dumps({
                            "jsonrpc": "2.0", "id": rid, "result": result}) + "\n\n")
                    self._send(200, text.encode("utf-8"), "text/event-stream; charset=utf-8")
                    return
                self._json(200, {"jsonrpc": "2.0", "id": rid, "result": result})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class _Proxy:
    def __init__(self, node: str, plugin_dir: Path, cfg_path: Path):
        self.proc = subprocess.Popen(
            [node, str(plugin_dir / "bin" / "mcp-proxy.mjs"), "--cloud-config", str(cfg_path)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, encoding="utf-8", errors="replace", cwd=str(plugin_dir))

    def rpc(self, obj: dict) -> str:
        self.proc.stdin.write(json.dumps(obj, ensure_ascii=False) + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        expect(bool(line.strip()), f"proxy 无响应：{obj}")
        return line.strip()

    def notify(self, obj: dict) -> None:
        self.proc.stdin.write(json.dumps(obj, ensure_ascii=False) + "\n")
        self.proc.stdin.flush()

    def close(self) -> None:
        try:
            if self.proc.stdin:
                self.proc.stdin.close()
        except OSError:
            pass
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()


def _write_cfg(path: Path, url: str, token: str) -> None:
    path.write_text(json.dumps({"version": 1, "url": url, "token": token,
                                "machine": "t", "seats": {}}), encoding="utf-8")


def _check_redaction(node: str, plugin_dir: Path, env: Env) -> None:
    hub = _Hub(_TOKEN)
    try:
        cfg = env.tmp / f"b50-redact-{os.getpid()}-{id(hub)}.json"
        _write_cfg(cfg, hub.url, _TOKEN)
        proxy = _Proxy(node, plugin_dir, cfg)
        try:
            hub.mode = "error_echo"
            raw = proxy.rpc({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
            expect(_TOKEN not in raw and "[REDACTED]" in raw,
                   f"上游错误文本泄露 token：{raw[:400]}")
            hub.mode = "ok_echo"
            raw = proxy.rpc({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
            expect(_TOKEN not in raw and "[REDACTED]" in raw,
                   f"上游 result 泄露 token：{raw[:400]}")
        finally:
            proxy.close()
    finally:
        hub.close()


def _run_scenario(node: str, plugin_dir: Path, env: Env) -> None:
    hub = _Hub(_TOKEN)
    try:
        cfg = env.tmp / "b50-e2e-cloud.json"
        _write_cfg(cfg, hub.url, _TOKEN)
        proxy = _Proxy(node, plugin_dir, cfg)
        try:
            msg = json.loads(proxy.rpc({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                                        "params": {"protocolVersion": "2025-03-26"}}))
            expect(msg["result"]["protocolVersion"] == "2025-03-26"
                   and msg["result"]["serverInfo"]["version"] == "0.9.0",
                   f"initialize 响应不符：{msg}")
            proxy.notify({"jsonrpc": "2.0", "method": "notifications/initialized"})
            msg = json.loads(proxy.rpc({"jsonrpc": "2.0", "id": 2, "method": "ping"}))
            expect(msg.get("result") == {}, f"ping 响应不符：{msg}")
            msg = json.loads(proxy.rpc({"jsonrpc": "2.0", "id": 3, "method": "tools/list",
                                        "params": {}}))
            names = {t["name"] for t in msg["result"]["tools"]}
            expect({"bus_brief", "bus_send"} <= names, f"tools/list 不符：{names}")
            req = hub.requests[-1]
            expect(req["path"] == "/mcp" and req["method"] == "POST"
                   and req["headers"].get("authorization") == f"Bearer {_TOKEN}"
                   and req["headers"].get("origin") is None
                   and "transfer-encoding" not in req["headers"]
                   and int(req["headers"].get("content-length") or 0) > 0,
                   f"转发请求头不合规：{req['headers']}")
            hub.mode = "sse"
            msg = json.loads(proxy.rpc({
                "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                "params": {"name": "bus_brief", "arguments": {"agent": "s@ns"}}}))
            expect(msg["result"]["content"][0]["text"] == "SSE-OK"
                   and msg["result"]["isError"] is False,
                   f"SSE(含 progress) 解析失败：{msg}")
            hub.mode = "error_echo"
            raw = proxy.rpc({"jsonrpc": "2.0", "id": 5, "method": "tools/list", "params": {}})
            expect(_TOKEN not in raw and "[REDACTED]" in raw,
                   f"HTTP 错误路径泄露 token：{raw[:300]}")
            hub.mode = "json"
            hub.token = _TOKEN2
            _write_cfg(cfg, hub.url, _TOKEN2)
            msg = json.loads(proxy.rpc({"jsonrpc": "2.0", "id": 6, "method": "tools/list",
                                        "params": {}}))
            expect("tools" in msg.get("result", {}), f"token 轮换后请求失败：{msg}")
            expect(hub.requests[-1]["headers"].get("authorization") == f"Bearer {_TOKEN2}",
                   "热读配置未在下一请求生效（token 未轮换）")
        finally:
            proxy.close()
        missing = env.tmp / "b50-missing-cloud.json"
        proxy2 = _Proxy(node, plugin_dir, missing)
        try:
            raw = proxy2.rpc({"jsonrpc": "2.0", "id": 7, "method": "tools/list", "params": {}})
            msg = json.loads(raw)
            expect(msg.get("error", {}).get("message") == "cloud_not_configured",
                   f"缺配置应返回 cloud_not_configured：{msg}")
        finally:
            proxy2.close()
    finally:
        hub.close()


def _mutated_plugin(env: Env, tag: str, rel: str, old: str, new: str) -> Path:
    src = APP_DIR / "hooks" / "zcode" / "plugin"
    dst = env.tmp / f"b50-mut-{tag}"
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst, ignore=shutil.ignore_patterns("__pycache__"))
    target = dst / rel
    text = target.read_text("utf-8")
    expect(old in text, f"{tag} 变异锚点缺失：{old!r}")
    target.write_text(text.replace(old, new, 1), encoding="utf-8")
    return dst


def _expect_red(mut_dir: Path, check) -> None:
    try:
        check(mut_dir)
    except Exception as exc:  # noqa: BLE001 — 变异必红
        print(f"    [b50-zcode-mcp-proxy] 变异真红 OK：{type(exc).__name__}: {str(exc)[:160]}")
        return
    raise AssertionError("变异未翻红（假绿）")


def case_b50_zcode_mcp_proxy(env: Env) -> None:
    node = shutil.which("node")
    expect(node, "b50-zcode-mcp-proxy 需 Node >= 22")
    plugin_dir = APP_DIR / "hooks" / "zcode" / "plugin"
    _check_manifest(plugin_dir)
    _check_redaction(node, plugin_dir, env)
    _run_scenario(node, plugin_dir, env)
    print("[b50-zcode-mcp-proxy] preflight/版本/JSON+SSE/热读/缺配置/脱敏 全绿")
    if skip_mutations():
        return
    mut1 = _mutated_plugin(
        env, "M1-drop-redaction", "bin/mcp-proxy.mjs",
        "this.send(redactDeep(obj, [...this.tokens]));",
        "this.send(obj);")
    _expect_red(mut1, lambda d: _check_redaction(node, d, env))
    mut2 = _mutated_plugin(
        env, "M2-drop-plugin-root", ".mcp.json",
        "\"${CLAUDE_PLUGIN_ROOT}/bin/mcp-proxy.mjs\"",
        "\"./bin/mcp-proxy.mjs\"")
    _expect_red(mut2, _check_manifest)
    print("[b50-zcode-mcp-proxy] M1/M2 真红变异 全绿")


run = case_b50_zcode_mcp_proxy


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B50_PORT", "18953")), sys.executable)
    try:
        case_b50_zcode_mcp_proxy(_env)
        print("[b50-zcode-mcp-proxy] PASS")
    finally:
        _env.cleanup()
