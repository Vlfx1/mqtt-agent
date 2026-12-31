"""b38-remote-mcp-http：批38 T1 云端 Remote MCP 传输/机器鉴权/Token CLI/D-6b 黑盒格。

覆盖 spec v1.0 §三 T1 与 V-1-1/V-1-2/V-1-6（T1 面）：
  · 机器 Token 双域隔离：`--auth-mode on` + 仅机器 Token 200；off 下无 Token 仍 401；
    admin-token / mqtt_admin cookie 打 /mcp 恒 401；机器 Token 打 /api/* 恒 401；
  · Origin：非空白名单 403、命中白名单放行、空 Origin 放行；
  · POST 门：缺 CL 411、1MiB+1 413、chunked 400、非 JSON 415、GET/DELETE 405+Allow；
  · JSON-RPC：initialize 版本协商（2024-11-05/未知回落 2025-06-18 + instructions）、
    202 通知、ping、4 工具 tools/list/call（stub provider）、-32700/-32600/-32601/-32602、
    单帧 SSE、并发信号量满 429 rate_limited；
  · Token CLI：issue/list/rotate/revoke 热生效 + 明文零落盘/零日志；
  · D-6b：stable client_id + clean_start=False（双实例不互踢、重启补收 QoS1 在途信）；
  · 2 组变异红锚：M1 禁用鉴权、M2 放宽 Origin（基线绿 ∧ 变异红）。
"""
from __future__ import annotations

import sys
from pathlib import Path

# 独立自跑（不依赖 matrix.registry）：先把 tests/ 与 code/ 注入 sys.path。
if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

import contextlib
import http.client
import io
import json
import re
import shutil
import socket
import subprocess
import sys
import threading
import time
import types
import uuid
from pathlib import Path

from matrix.core import CaseError, expect, skip
from matrix.paths import APP_DIR, HERE
from matrix.ports import _free_port
from matrix.tiers import skip_mutations
from matrix.webui_support import _spawn_webui_port, _webui_ready

_TOOLS = ["bus_send", "bus_brief", "bus_query", "bus_doctor"]
_LEGACY_TOOLS = ("bus_inbox", "bus_reply", "bus_group_send", "bus_group_history")


def _j(body: bytes):
    try:
        return json.loads(body.decode("utf-8")) if body else None
    except (UnicodeDecodeError, ValueError):
        return None


def _err_env(body: bytes):
    obj = _j(body) or {}
    err = obj.get("error") if isinstance(obj, dict) else None
    return err if isinstance(err, dict) else None


def _expect_env(body: bytes, code: str, tag: str):
    err = _err_env(body)
    expect(err is not None and err.get("code") == code and isinstance(err.get("message"), str) and err["message"] and isinstance(err.get("hint"), str) and err["hint"] and isinstance(err.get("retryable"), bool), f"{tag} 非 v2 错误信封或 code!= {code}：{body[:160]!r}")


# ---------------------------------------------------------------- 基础 HTTP

def _headers_dict(resp) -> dict:
    return {str(k).lower(): str(v) for k, v in resp.getheaders()}


def _request(port: int, method: str, path: str = "/mcp",
             body: bytes | None = None, headers: dict | None = None,
             timeout: float = 15.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, _headers_dict(resp), raw
    finally:
        conn.close()


def _post(port: int, obj, token: str | None = None,
          headers: dict | None = None, timeout: float = 15.0):
    body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
    hdrs = {"Content-Type": "application/json", "Content-Length": str(len(body))}
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    hdrs.update(headers or {})
    return _request(port, "POST", "/mcp", body=body, headers=hdrs,
                    timeout=timeout)


def _get(port: int, path: str, token: str | None = None):
    hdrs = {"Authorization": f"Bearer {token}"} if token else {}
    return _request(port, "GET", path, headers=hdrs)


def _raw(port: int, payload: bytes, timeout: float = 10.0):
    """原始请求（缺 CL / chunked / 超大 CL 的头部级断言）。"""
    sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    try:
        sock.sendall(payload)
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
        head, _, rest = data.partition(b"\r\n\r\n")
        lines = head.decode("iso-8859-1", "replace").split("\r\n")
        status = int(lines[0].split(" ")[1]) if len(lines) > 1 else 0
        hdrs = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                hdrs[k.strip().lower()] = v.strip()
        cl = int(hdrs.get("content-length") or 0)
        while len(rest) < cl:
            chunk = sock.recv(4096)
            if not chunk:
                break
            rest += chunk
        return status, hdrs, rest
    finally:
        try:
            sock.close()
        except OSError:
            pass


def _rpc(body: bytes):
    try:
        return json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None


# ---------------------------------------------------------------- 夹具

class _FakeHeaders:
    def __init__(self, items: dict | None = None):
        self._d = {str(k).lower(): str(v) for k, v in (items or {}).items()}

    def get(self, key, default=None):
        return self._d.get(str(key).lower(), default)


class _FakeHandler:
    """最小 Handler 替身：只实现 webui_mcp 消费的 HTTP 面。"""

    def __init__(self, body: bytes = b"", headers: dict | None = None):
        self.headers = _FakeHeaders(headers)
        self.rfile = io.BytesIO(body)
        self.wfile = io.BytesIO()
        self.close_connection = False
        self.status: int | None = None
        self.out: dict[str, list[str]] = {}

    def send_response(self, code, message=None):
        self.status = int(code)

    def send_header(self, key, value):
        self.out.setdefault(str(key), []).append(str(value))

    def end_headers(self):
        pass

    def _remote_real(self):
        return "127.0.0.1"

    def header(self, key: str) -> str:
        vals = self.out.get(key) or self.out.get(key.title()) or []
        return vals[-1] if vals else ""

    def body(self) -> bytes:
        return self.wfile.getvalue()


class _StubProvider:
    """T1 冻结注入缝的 stub（T2 真实 CLOUD_TOOLS 由 b38-remote-mcp-tools 覆盖）。"""

    CLOUD_TOOLS = [{
        "name": n,
        "description": f"stub {n}",
        "inputSchema": {"type": "object",
                        "properties": {"agent": {"type": "string",
                                                 "description": "agent"}},
                        "required": ["agent"],
                        "additionalProperties": False},
    } for n in _TOOLS]
    CLOUD_TOOL_NAMES = set(_TOOLS)

    @staticmethod
    def dispatch_cloud_tool(gw, auth_ctx, name, arguments):
        return ({"ok": True, "tool": name, "auth_mode": auth_ctx.get("auth_mode"),
                 "client_id": auth_ctx.get("client_id"),
                 "agent": arguments.get("agent")}, False)


def _issue_token(env, data_dir: Path, machine: str) -> str:
    r = subprocess.run(
        [env.python, str(APP_DIR / "webui_server.py"), "--data", str(data_dir),
         "--mcp-token", "issue", "--machine", machine],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=env.subenv)
    expect(r.returncode == 0, f"mcp-token issue 失败：{r.stdout}{r.stderr}")
    m = re.search(r"^token: ([0-9a-f]{64})$", r.stdout, re.M)
    expect(m is not None, f"issue 未打印一次性明文：{r.stdout}")
    return m.group(1)


def _token_cli(env, data_dir: Path, *args) -> subprocess.CompletedProcess:
    return subprocess.run(
        [env.python, str(APP_DIR / "webui_server.py"), "--data", str(data_dir),
         *args],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=env.subenv)


def _seed_data(data_dir: Path, auth_mode: str = "on") -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    (data_dir / "auth-mode.json").write_text(
        json.dumps({"enabled": auth_mode == "on"}), encoding="utf-8")
    if auth_mode == "on":
        import secrets
        tok = secrets.token_urlsafe(32)
        (data_dir / "admin-token").write_text(tok + "\n", encoding="utf-8")


def _admin_token(data_dir: Path) -> str:
    return (data_dir / "admin-token").read_text(encoding="utf-8").strip()


def _spawn_script(env, script: Path, port: int, data_dir: Path,
                  extra_env: dict | None = None):
    """起任意 webui_server.py 副本（变异体用）；返回 Popen。"""
    _seed_data(data_dir, "on")
    log_path = env.tmp / f"webui-{port}.log"
    fh = open(log_path, "wb")
    env.pending_files.append(fh)
    subenv = dict(env.subenv)
    subenv.update(extra_env or {})
    p = subprocess.Popen(
        [env.python, str(script), "--port", str(port), "--data", str(data_dir),
         "--broker-host", "127.0.0.1", "--broker-port", str(env.port)],
        stdout=fh, stderr=subprocess.STDOUT, cwd=str(HERE), env=subenv)
    env.procs.append(p)
    env.webui_procs.append((p, port, data_dir))
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if p.poll() is not None:
            raise CaseError(f"mutant webui 退出 {p.returncode}："
                            f"{log_path.read_text('utf-8', 'replace')[:400]}")
        try:
            st, _h, _b = _get(port, "/api/health")
            if st == 200:
                return p
        except OSError:
            pass
        time.sleep(0.2)
    raise CaseError(f"mutant webui 90s 未就绪：{port}")


def _stop(p) -> None:
    if p is None:
        return
    try:
        p.terminate()
        p.wait(timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        try:
            p.kill()
        except OSError:
            pass


def _mutant(env, tag: str, append: str):
    dst = env.tmp / f"mutant-{tag}"
    shutil.copytree(APP_DIR, dst,
                    ignore=shutil.ignore_patterns("__pycache__"))
    target = dst / "webui_mcp.py"
    target.write_text(target.read_text(encoding="utf-8") + append,
                      encoding="utf-8")
    return dst / "webui_server.py"


def _publish_qos1(env, topic: str, payload: dict) -> None:
    import paho.mqtt.client as mqtt
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                    client_id=f"b38-pub-{uuid.uuid4().hex[:8]}")
    c.connect("127.0.0.1", env.port, keepalive=30)
    c.loop_start()
    try:
        info = c.publish(topic, json.dumps(payload), qos=1)
        info.wait_for_publish(timeout=5)
    finally:
        c.loop_stop()
        c.disconnect()


# ---------------------------------------------------------------- 用例主体

def case_b38_remote_mcp_http(env: Env) -> None:
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    port = _free_port()
    data = env.tmp / "mcp-main-data"
    old_origin = env.subenv.get("MCP_ALLOWED_ORIGINS")
    env.subenv["MCP_ALLOWED_ORIGINS"] = "https://ok.example"
    try:
        p, port, data = _spawn_webui_port(env, port=port, data_dir=data,
                                          auth_mode="on")
    finally:
        if old_origin is None:
            env.subenv.pop("MCP_ALLOWED_ORIGINS", None)
        else:
            env.subenv["MCP_ALLOWED_ORIGINS"] = old_origin
    try:
        _leg_auth_isolation(env, port, data)
        _leg_protocol_real(env, port, data)
        _leg_origin(env, port, data)
        _leg_body_gates(env, port, data)
        _leg_token_cli(env, port, data)
        _leg_real_tools_e2e(env, port, data)
        _leg_inproc(env)
        _leg_auth_off(env)
        _leg_d6b(env)
        if not skip_mutations():
            _leg_mutations(env)
    finally:
        _stop(p)


def _leg_auth_isolation(env, port: int, data: Path) -> None:
    tok = _issue_token(env, data, "leg-auth")
    init = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-03-26"}}
    st, hdrs, body = _post(port, init, tok)
    expect(st == 200 and hdrs.get("cache-control") == "no-store", f"on+机器 Token 应 200：{st} {body[:120]}")
    st, hdrs, _ = _post(port, init)
    expect(st == 401 and hdrs.get("www-authenticate") == "Bearer" and hdrs.get("cache-control") == "no-store", f"无 Token 应 401+Bearer+no-store：{st} {hdrs}")
    admin = _admin_token(data)
    st, _, _ = _post(port, init, admin)
    expect(st == 401, f"admin-token 作 Bearer 打 /mcp 应 401：{st}")
    st, _, _ = _post(port, init, None,
                     {"Cookie": f"mqtt_admin={admin}"})
    expect(st == 401, f"mqtt_admin cookie 打 /mcp 应 401：{st}")
    st, _, _ = _get(port, "/api/overview", tok)
    expect(st == 401, f"机器 Token 打 /api/overview 应 401：{st}")
    st, _, _ = _get(port, "/api/overview", admin)
    expect(st == 200, f"admin Token 打 /api/overview 应 200：{st}")
    print("[b38-http] auth isolation: machine-token 200, admin/cookie 401, /api 401")


def _leg_protocol_real(env, port: int, data: Path) -> None:
    tok = _issue_token(env, data, "leg-proto")
    expect_ver = {"2024-11-05": "2025-06-18", "2025-03-26": "2025-03-26",
                  "2025-06-18": "2025-06-18", "2099-01-01": "2025-06-18"}
    for reqv, want in expect_ver.items():
        st, _, body = _post(port, {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                                   "params": {"protocolVersion": reqv}}, tok)
        res = (_rpc(body) or {}).get("result") or {}
        ins = res.get("instructions")
        expect(st == 200 and res.get("protocolVersion") == want, f"initialize {reqv} 应 200 回落 {want}：{st} {res.get('protocolVersion')}")
        expect(isinstance(ins, str) and ins and len(ins.encode("utf-8")) <= 2048 and "bus_send" in ins and "bus_query" in ins, f"initialize 缺合法 instructions：{res}")
        expect((res.get("serverInfo") or {}).get("version"), f"initialize 缺 serverInfo.version：{res}")
    st, _, body = _post(port, {"jsonrpc": "2.0", "id": 2, "method": "initialize",
                               "params": {"protocolVersion": "2024-11-05"}}, tok,
                        {"MCP-Protocol-Version": "2024-11-05"})
    expect(st == 200 and ((_rpc(body) or {}).get("result") or {}).get("protocolVersion") == "2025-06-18", f"initialize 非法头未豁免：{st}")
    st, _, body = _post(port, {"jsonrpc": "2.0", "id": 3, "method": "ping"},
                        tok, {"MCP-Protocol-Version": "2024-11-05"})
    expect(st == 400, f"非法 MCP-Protocol-Version 头应 400：{st}")
    _expect_env(body, "bad_request", "bad header")
    for hdr in (None, "2025-03-26", "2025-06-18"):
        hd = {} if hdr is None else {"MCP-Protocol-Version": hdr}
        st, _, _ = _post(port, {"jsonrpc": "2.0", "id": 4, "method": "ping"}, tok, hd)
        expect(st == 200, f"头 {hdr!r} 应 200：{st}")
    st, _, body = _post(port, {"jsonrpc": "2.0", "method": "notifications/initialized",
                               "params": {}}, tok)
    expect(st == 202 and body == b"", f"通知应 202 空体：{st} {body[:40]}")
    st, _, body = _post(port, {"jsonrpc": "2.0", "method": "notifications/initialized",
                               "params": {}}, tok, {"MCP-Protocol-Version": "2024-11-05"})
    expect(st == 400, f"非 initialize 通知非法头应 400：{st}")
    _expect_env(body, "bad_request", "notify bad header")
    for bad_obj in ({}, {"jsonrpc": "2.0"}, {"jsonrpc": "2.0", "method": ""}):
        st, _, body = _post(port, bad_obj, tok)
        err = (_rpc(body) or {}).get("error") or {}
        expect(st == 200 and err.get("code") == -32600
               and (err.get("data") or {}).get("code") == "bad_request"
               and (err.get("data") or {}).get("hint"),
               f"无 id 非法 method 应 200/-32600+bad_request：{st} {body[:160]}")
    for meth in ("GET", "DELETE"):
        st, hdrs, body = _request(port, meth, "/mcp")
        expect(st == 405 and hdrs.get("allow") == "POST" and (meth != "GET" or hdrs.get("cache-control") == "no-store"), f"{meth} /mcp 应 405+Allow+no-store：{st} {hdrs}")
        _expect_env(body, "bad_request", f"{meth} 405")
    st, _, body = _post(port, {"jsonrpc": "2.0", "id": 9, "method": "tools/call",
                               "params": {"name": "bus_inbox",
                                          "arguments": {"agent": "demo/alice"}}}, tok)
    res = (_rpc(body) or {}).get("result") or {}
    err = (res.get("structuredContent") or {}).get("error") or {}
    expect(st == 200 and res.get("isError") is True and err.get("code") == "unknown_tool" and err.get("hint"), f"旧工具名应 unknown_tool 业务错：{st} {res}")

def _leg_origin(env, port: int, data: Path) -> None:
    tok = _issue_token(env, data, "leg-origin")
    init = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
    st, _, body = _post(port, init, tok, {"Origin": "https://evil.example"})
    expect(st == 403, f"非法 Origin 应 403：{st}")
    _expect_env(body, "forbidden", "bad origin")
    st, _, _ = _post(port, init, tok, {"Origin": "https://ok.example"})
    expect(st == 200, f"白名单 Origin 应 200：{st}")
    st, _, _ = _post(port, init, tok)
    expect(st == 200, f"空 Origin 应 200：{st}")


def _leg_body_gates(env, port: int, data: Path) -> None:
    tok = _issue_token(env, data, "leg-gate")
    # 缺 CL → 411 bad_request 信封
    st, _, body = _raw(port, (
        "POST /mcp HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
        f"Authorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
    ).encode())
    expect(st == 411, f"缺 Content-Length 应 411：{st}")
    _expect_env(body, "bad_request", "缺 CL")
    # chunked
    st, _, body = _raw(port, (
        "POST /mcp HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
        "Transfer-Encoding: chunked\r\n"
        f"Authorization: Bearer {tok}\r\nConnection: close\r\n\r\n0\r\n\r\n"
    ).encode())
    expect(st == 400, f"chunked 应 400：{st}")
    _expect_env(body, "bad_request", "chunked")
    # 1MiB+1 在读体前拒
    st, hdrs, body = _raw(port, (
        "POST /mcp HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
        f"Content-Length: {1048577}\r\nAuthorization: Bearer {tok}\r\n"
        "Connection: close\r\n\r\n"
    ).encode())
    expect(st == 413 and hdrs.get("cache-control") == "no-store", f"1MiB+1 应 413+no-store：{st} {hdrs}")
    _expect_env(body, "payload_too_large", "413")
    # 非 JSON CT
    st, _, body = _raw(port, (
        "POST /mcp HTTP/1.1\r\nHost: x\r\nContent-Type: text/plain\r\n"
        f"Content-Length: 2\r\nAuthorization: Bearer {tok}\r\n"
        "Connection: close\r\n\r\n{}"
    ).encode())
    expect(st == 415, f"非 JSON CT 应 415：{st}")
    _expect_env(body, "bad_request", "415")
    # 恰好 1MiB 合法 ping
    prefix = b'{"jsonrpc":"2.0","id":9,"method":"ping","params":{"pad":"'
    suffix = b'"}}'
    pad = b"x" * (1048576 - len(prefix) - len(suffix))
    body = prefix + pad + suffix
    st, _, raw = _request(port, "POST", "/mcp", body=body, headers={
        "Content-Type": "application/json", "Content-Length": str(len(body)),
        "Authorization": f"Bearer {tok}"}, timeout=30)
    expect(st == 200 and (_rpc(raw) or {}).get("result") == {}, f"1MiB 边界应放行：{st}")
    print("[b38-http] body gates: 411/400/413/415 + 1MiB-exact 200 ok (v2 envelope)")


def _leg_token_cli(env, port: int, data: Path) -> None:
    tok = _issue_token(env, data, "leg-cli")
    init = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
    st, _, _ = _post(port, init, tok)
    expect(st == 200, f"issue 后应立即 200：{st}")
    r = _token_cli(env, data, "--mcp-token", "list")
    expect(r.returncode == 0 and "leg-cli" in r.stdout and tok not in r.stdout and "sha256" not in r.stdout, f"list 应只列 machine/token_id 且零明文：{r.stdout}")
    r = _token_cli(env, data, "--mcp-token", "rotate", "--machine", "leg-cli")
    expect(r.returncode == 0, f"rotate 失败：{r.stdout}{r.stderr}")
    m = re.search(r"^token: ([0-9a-f]{64})$", r.stdout, re.M)
    expect(m is not None, f"rotate 未打印新明文：{r.stdout}")
    new_tok = m.group(1)
    st, _, _ = _post(port, init, tok)
    expect(st == 401, f"rotate 后旧 Token 应立即 401：{st}")
    st, _, _ = _post(port, init, new_tok)
    expect(st == 200, f"rotate 后新 Token 应 200：{st}")
    r = _token_cli(env, data, "--mcp-token", "revoke", "--machine", "leg-cli")
    expect(r.returncode == 0, f"revoke 失败：{r.stdout}{r.stderr}")
    st, _, _ = _post(port, init, new_tok)
    expect(st == 401, f"revoke 后应 401：{st}")
    blob = (data / "mcp-tokens.json").read_text(encoding="utf-8")
    expect(tok not in blob and new_tok not in blob, "mcp-tokens.json 不应含明文 Token")
    log = (env.tmp / f"webui-{port}.log").read_text(encoding="utf-8",
                                                    errors="replace")
    expect(tok not in log and new_tok not in log, "webui 日志不应出现明文 Token")


def _leg_inproc(env) -> None:
    import webui_mcp
    import webui_mcp_auth
    data = env.tmp / "mcp-inproc-data"
    data.mkdir(parents=True, exist_ok=True)
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = webui_mcp_auth.cli_mcp_token(data, "issue", "unit")
    expect(rc == 0, f"inproc issue 失败：{buf.getvalue()}")
    tok = re.search(r"^token: ([0-9a-f]{64})$", buf.getvalue(), re.M).group(1)
    tid = webui_mcp_auth._token_id(tok)
    gw = types.SimpleNamespace(data=data)

    def call(obj, headers=None, provider=_StubProvider, body=None, gw_=None):
        raw = body if body is not None else json.dumps(obj).encode("utf-8")
        h = {"Authorization": f"Bearer {tok}", "Content-Type": "application/json",
             "Content-Length": str(len(raw))}
        h.update(headers or {})
        fake = _FakeHandler(raw, h)
        webui_mcp.handle_mcp_post(fake, gw_ or gw, tool_provider=provider)
        return fake

    for ver, want in (("2024-11-05", "2025-06-18"), ("2025-03-26", "2025-03-26"),
                      ("2025-06-18", "2025-06-18"), ("2099-01-01", "2025-06-18")):
        f = call({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                  "params": {"protocolVersion": ver}})
        res = (_rpc(f.body()) or {}).get("result") or {}
        ins = res.get("instructions") or ""
        expect(f.status == 200 and res.get("protocolVersion") == want and "bus_send" in ins and len(ins.encode("utf-8")) <= 2048, f"inproc initialize {ver} 异常：{f.status} {res}")
    f = call({"jsonrpc": "2.0", "id": 1, "method": "initialize",
              "params": {"protocolVersion": "2024-11-05"}},
             {"MCP-Protocol-Version": "2024-11-05"})
    expect(f.status == 200, f"initialize 应豁免非法版本头：{f.status}")
    f = call({"jsonrpc": "2.0", "id": 2, "method": "ping"}, {"MCP-Protocol-Version": "2024-11-05"})
    expect(f.status == 400, f"非法版本头应 400：{f.status}")
    _expect_env(f.body(), "bad_request", "inproc bad header")
    for hd in (None, "2025-03-26", "2025-06-18"):
        hdr = {} if hd is None else {"MCP-Protocol-Version": hd}
        f = call({"jsonrpc": "2.0", "id": 3, "method": "ping"}, hdr)
        expect(f.status == 200, f"版本头 {hd!r} 应放行：{f.status}")
    f = call({"jsonrpc": "2.0", "method": "notifications/initialized"})
    expect(f.status == 202 and f.body() == b"", f"inproc 通知应 202：{f.status}")
    f = call({"jsonrpc": "2.0", "method": "notifications/initialized"},
             {"MCP-Protocol-Version": "2024-11-05"})
    expect(f.status == 400, f"inproc 非 initialize 通知非法头应 400：{f.status}")
    _expect_env(f.body(), "bad_request", "inproc notify bad header")
    for bad_obj in ({}, {"jsonrpc": "2.0"}, {"jsonrpc": "2.0", "method": ""}):
        f = call(bad_obj)
        err = (_rpc(f.body()) or {}).get("error") or {}
        expect(f.status == 200 and err.get("code") == -32600
               and (err.get("data") or {}).get("hint"),
               f"inproc 无 id 非法 method 应 200/-32600：{f.status} {err}")
    f = call({"jsonrpc": "2.0", "id": 2, "method": "ping"})
    expect((_rpc(f.body()) or {}).get("result") == {}, "inproc ping 错")
    f = call({"jsonrpc": "2.0", "id": 3, "method": "tools/list"})
    tools = (_rpc(f.body()) or {}).get("result", {}).get("tools") or []
    expect([t["name"] for t in tools] == _TOOLS, f"tools/list 应精确 4 工具：{[t.get('name') for t in tools]}")
    f = call({"jsonrpc": "2.0", "id": 4, "method": "tools/call",
              "params": {"name": "bus_brief", "arguments": {"agent": "demo/alice"}}})
    res = (_rpc(f.body()) or {}).get("result") or {}
    payload = res.get("structuredContent")
    expect(res.get("isError") is False and payload == json.loads(res["content"][0]["text"]) and payload["auth_mode"] == "machine-token" and payload["client_id"] is None and payload["agent"] == "demo/alice" and res["content"][0]["type"] == "text", f"tools/call stub/structuredContent 错：{res}")
    f = call({"jsonrpc": "2.0", "id": 5, "method": "tools/call",
              "params": {"name": "bus_inbox", "arguments": {"agent": "demo/alice"}}})
    res = (_rpc(f.body()) or {}).get("result") or {}
    err = (res.get("structuredContent") or {}).get("error") or {}
    expect(f.status == 200 and res.get("isError") is True and err.get("code") == "unknown_tool" and err.get("hint") and res["structuredContent"] == json.loads(res["content"][0]["text"]), f"未知/退役工具应 Layer3 unknown_tool：{res}")
    f = call({"jsonrpc": "2.0", "id": 6, "method": "nope"})
    obj = _rpc(f.body()) or {}
    err = obj.get("error") or {}
    expect(f.status == 200 and err.get("code") == -32601 and isinstance((err.get("data") or {}).get("hint"), str) and (err.get("data") or {}).get("code") == "bad_request", f"未知方法应 200/-32601+data 信封：{obj}")
    for bad, jc in ((b"{bad json", -32700), (b'[{"jsonrpc":"2.0","id":1,"method":"ping"}]', -32600)):
        f = call(None, body=bad)
        err = (_rpc(f.body()) or {}).get("error") or {}
        expect(f.status == 200 and err.get("code") == jc and (err.get("data") or {}).get("code") == "bad_request", f"坏 JSON/batch 应 200/{jc}+bad_request：{f.status} {err}")
    for obj2, jc in (({"jsonrpc": "2.0", "method": "ping"}, None),
                     ({"jsonrpc": "2.0", "id": 7}, -32600)):
        f = call(obj2)
        if jc is None:
            expect(f.status == 202 and f.body() == b"", "缺 id 应 202")
        else:
            expect(f.status == 200 and ((_rpc(f.body()) or {}).get("error") or {}).get("code") == jc, "缺 method 应 200/-32600")
    f = call({"jsonrpc": "2.0", "id": 8, "method": "ping"}, {"Accept": "text/event-stream"})
    expect("text/event-stream" in f.header("Content-Type") and f.body().startswith(b"event: message" + b"\x0a" + b"data: "), f"SSE-only Accept 应单帧 event-stream：{f.header('Content-Type')}")
    f = call({"jsonrpc": "2.0", "id": 11, "method": "ping"}, {"Accept": "text/plain"})
    expect(f.status == 406, f"不可接受 Accept 应 406：{f.status}")
    _expect_env(f.body(), "bad_request", "406 Accept")
    raw_cases = ((b"", {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}, 411, "bad_request"),
                 (b"", {"Authorization": f"Bearer {tok}", "Content-Type": "application/json",
                        "Content-Length": str(1048577)}, 413, "payload_too_large"),
                 (b"{}", {"Authorization": f"Bearer {tok}", "Content-Type": "text/plain",
                          "Content-Length": "2"}, 415, "bad_request"))
    for raw, hdrs, status, code in raw_cases:
        fake = _FakeHandler(raw, hdrs)
        webui_mcp.handle_mcp_post(fake, gw, tool_provider=_StubProvider)
        expect(fake.status == status, f"inproc 头级应 {status}：{fake.status}")
        _expect_env(fake.body(), code, f"inproc {status}")
    old = webui_mcp._set_semaphore_for_test(threading.BoundedSemaphore(0))
    try:
        f = call({"jsonrpc": "2.0", "id": 12, "method": "ping"})
        expect(f.status == 429 and f.header("Retry-After") == "1", f"信号量耗尽应 429+Retry-After：{f.status} {f.header('Retry-After')}")
        _expect_env(f.body(), "rate_limited", "inproc sem busy")
    finally:
        webui_mcp._set_semaphore_for_test(old)
    class _Lim:
        def __init__(self):
            self.calls = []
            self.allowed = True
            self.retry = 0.0
        def check(self, bucket, key):
            self.calls.append((bucket, key))
            return self.allowed, self.retry

    lim = _Lim()
    gw_lim = types.SimpleNamespace(data=data, v2_limiter=lim)
    f = call({"jsonrpc": "2.0", "id": 20, "method": "tools/call",
              "params": {"name": "bus_brief", "arguments": {"agent": "demo/alice"}}}, gw_=gw_lim)
    expect(f.status == 200 and lim.calls[-1] == ("mcp_tools_call", f"tok:{tid}:read"), f"read 限速桶键错：{lim.calls}")
    lim.allowed, lim.retry = False, 2.0
    f = call({"jsonrpc": "2.0", "id": 21, "method": "tools/call",
              "params": {"name": "bus_send", "arguments": {"agent": "demo/alice"}}}, gw_=gw_lim)
    expect(f.status == 429 and f.header("Retry-After") == "2" and lim.calls[-1] == ("mcp_tools_call", f"tok:{tid}:write"), f"write 限速桶/429 错：{f.status} {lim.calls}")
    _expect_env(f.body(), "rate_limited", "inproc limiter")

def _leg_auth_off(env) -> None:
    port = _free_port()
    data = env.tmp / "mcp-off-data"
    p, port, data = _spawn_webui_port(env, port=port, data_dir=data,
                                      auth_mode="off")
    try:
        init = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
        st, _, _ = _post(port, init)
        expect(st == 401, f"off 态 /mcp 无 Token 仍应 401：{st}")
        tok = _issue_token(env, data, "leg-off")
        st, _, _ = _post(port, init, tok)
        expect(st == 200, f"off 态 + 机器 Token 应 200：{st}")
        st, _, _ = _get(port, "/api/overview")
        expect(st == 200, f"off 态 WebUI 应保持开放：{st}")
    finally:
        _stop(p)


def _d6b_health(port: int) -> dict:
    st, _, body = _get(port, "/api/health")
    expect(st == 200, f"health 应 200：{st}")
    return json.loads(body.decode("utf-8"))


def _leg_d6b(env) -> None:
    # ① 两个不同 data_dir 的双实例：client_id 不同且互不踢线
    p_a = p_b = p2 = p3 = None
    data_a = env.tmp / "d6b-a"
    p_a, port_a, data_a = _spawn_webui_port(env, port=_free_port(),
                                            data_dir=data_a)
    p_b, port_b, _data_b = _spawn_webui_port(env, port=_free_port(),
                                             data_dir=env.tmp / "d6b-b")
    try:
        cid_a = str(_d6b_health(port_a).get("client_id") or "")
        cid_b = str(_d6b_health(port_b).get("client_id") or "")
        expect(cid_a.startswith("webui-gateway-") and len(cid_a) >= 20, f"client_id 前缀/长度异常：{cid_a}")
        expect(cid_a != cid_b, f"不同 data_dir 的 client_id 不应相同：{cid_a}")
        time.sleep(1.5)
        expect(_d6b_health(port_a).get("ok") is True and _d6b_health(port_b).get("ok") is True, "双实例应同时在线（clean_start=False 不互踢）")
        print(f"[b38-http] D-6b double-instance cid_a={cid_a} cid_b={cid_b} stable_ok")
        # ② 同 data_dir 重启：client_id 恒定
        _stop(p_a)
        p_a = None
        p2, port_a2, _ = _spawn_webui_port(env, port=_free_port(),
                                           data_dir=data_a)
        expect(_d6b_health(port_a2).get("client_id") == cid_a, "同 data_dir 重启 client_id 应恒定")
        print(f"[b38-http] D-6b restart stable cid={cid_a}")
        # ③ 重启补收在途信：先停服，再发 QoS1，最后同 data 重起
        _stop(p_b)
        p_b = None
        _stop(p2)
        p2 = None
        msg_id = uuid.uuid4().hex
        _publish_qos1(env, "v2/local/mqtt-agent/tasks/w-seed/inbox", {
            "id": msg_id, "ts": "2026-12-12T00:00:00+08:00",
            "from": "b38-probe", "from_ns": "mqtt-agent",
            "to": "w-seed", "body": "restart-resume"})
        p3, port_a3, _ = _spawn_webui_port(env, port=_free_port(),
                                           data_dir=data_a)
        admin = _admin_token(data_a)
        found = False
        for _ in range(60):
            st, _, body = _get(
                port_a3, "/api/ns/mqtt-agent/messages?limit=50", admin)
            if st == 200 and msg_id in body.decode("utf-8"):
                found = True
                break
            time.sleep(0.2)
        expect(found, "重启后未补收离线期间的 QoS1 在途信")
        print(f"[b38-http] D-6b restart resume msg_id={msg_id} ok")
    finally:
        _stop(p3)
        _stop(p2)
        _stop(p_b)
        _stop(p_a)


def _leg_real_tools_e2e(env, port: int, data: Path) -> None:
    """W2 联合端到端：真实 HTTP /mcp → 真实 webui_mcp_tools（4 工具，无 stub）。"""
    tok = _issue_token(env, data, "w2-e2e-host")
    st, _, body = _post(port, {"jsonrpc": "2.0", "id": 80, "method": "tools/list"}, tok)
    expect(st == 200, f"真实 tools/list 应 200：{st} {body[:120]}")
    tools = (_rpc(body) or {}).get("result", {}).get("tools") or []
    names = [t.get("name") for t in tools]
    expect(names == _TOOLS and all( "agent" in (t.get("inputSchema", {}).get("required") or []) and "outputSchema" not in t for t in tools), f"真实 tools/list 应精确 4 工具且 agent 全 required/无 outputSchema：{names}")
    r_seat = subprocess.run(
        [env.python, str(APP_DIR / "webui_server.py"), "--data", str(data),
         "--mcp-seat", "allow", "--seat", "mqtt-agent/w2-e2e"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=env.subenv)
    expect(r_seat.returncode == 0, f"--mcp-seat allow 失败：{r_seat.stderr}")

    def _call(mid, name, args):
        s, _, b = _post(port, {"jsonrpc": "2.0", "id": mid, "method": "tools/call",
                               "params": {"name": name, "arguments": args}}, tok)
        expect(s == 200, f"HTTP tools/call {name} 应 200：{s} {b[:120]}")
        res = (_rpc(b) or {}).get("result") or {}
        sc = res.get("structuredContent")
        expect(sc == json.loads(res["content"][0]["text"]), f"{name} structuredContent 与 content 不等：{res}")
        return sc, bool(res.get("isError"))
    doc, err = _call(81, "bus_doctor", {"agent": "mqtt-agent/w2-e2e"})
    expect(not err and doc.get("ok") is True and doc.get("mode") == "cloud" and doc.get("machine", {}).get("name") == "w2-e2e-host" and doc.get("auth", {}).get("mode") == "machine-token", f"真实 HTTP bus_doctor 异常：{doc}")
    br0, err = _call(82, "bus_brief", {"agent": "mqtt-agent/w2-e2e"})
    expect(not err and br0.get("ok") is True, f"真实 HTTP bus_brief 失败：{br0}")
    snd, err = _call(83, "bus_send", {"agent": "mqtt-agent/w2-e2e",
                                      "to": ["mqtt-agent/w2-e2e"],
                                      "body": "w2-http-e2e-ping", "track": True})
    expect(not err and snd.get("ok") is True and snd.get("partial") is False and len(snd.get("results") or []) == 1 and snd["results"][0].get("ok") is True and len(str(snd["results"][0].get("msg_id") or "")) == 32, f"真实 HTTP bus_send 失败：{snd}")
    q, err = _call(84, "bus_query", {"agent": "mqtt-agent/w2-e2e",
                                     "scope": "messages", "limit": 20})
    expect(not err and any(it.get("body") == "w2-http-e2e-ping" for it in (q.get("items") or [])), f"真实 HTTP bus_query 未见自发信：{q}")
    br2, err = _call(85, "bus_brief", {"agent": "mqtt-agent/w2-e2e"})
    expect(not err and "ack_token" not in br2 and any(it.get("body") == "w2-http-e2e-ping" for it in (br2["unread"].get("items") or [])), f"真实 HTTP brief 未下发未读：{br2}")
    br3, err = _call(86, "bus_brief", {"agent": "mqtt-agent/w2-e2e"})
    expect(not err and br3["unread"]["count"] == 0 and "ack_token" not in br3, f"真实 HTTP brief 自动标读未生效：{br3}")
    print("[b38-http] W2 real HTTP->Tools E2E (list/doctor/brief/send/query/auto-read) ok")

def _leg_mutations(env) -> None:
    init = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
    # 基线：无 Token 401 / 非法 Origin 403
    port = _free_port()
    data = env.tmp / "mut-base-data"
    p, port, data = _spawn_webui_port(env, port=port, data_dir=data,
                                      auth_mode="on")
    try:
        st, _, _ = _post(port, init)
        expect(st == 401, f"变异基线：无 Token 应 401：{st}")
        print("[b38-http] M1 baseline no-token=401")
        tok = _issue_token(env, data, "mut-base")
        st, _, _ = _post(port, init, tok, {"Origin": "https://evil.example"})
        expect(st == 403, f"变异基线：非法 Origin 应 403：{st}")
        print("[b38-http] M2 baseline bad-origin=403")
    finally:
        _stop(p)
    # M1：禁用鉴权 ⇒ 无 Token 竟 200
    script = _mutant(env, "noauth",
                     "\n\ndef verify_machine_token(data_dir, headers):  # MUTANT\n"
                     "    return {'machine': 'mutant', 'token_id': 'deadbeef'}\n")
    port = _free_port()
    data = env.tmp / "mut-noauth-data"
    p = _spawn_script(env, script, port, data)
    try:
        st, _, _ = _post(port, init)
        expect(st == 200, f"M1 变异体应在无 Token 时放行（红锚）：{st}")
        print("[b38-http] M1 mutant no-token=200 -> RED ANCHOR OK")
    finally:
        _stop(p)
    # M2：放宽 Origin ⇒ 非法 Origin 竟 200
    script = _mutant(env, "anyorigin",
                     "\n\ndef origin_allowed(origin):  # MUTANT\n    return True\n")
    port = _free_port()
    data = env.tmp / "mut-origin-data"
    p = _spawn_script(env, script, port, data)
    try:
        tok = _issue_token(env, data, "mut-origin")
        st, _, _ = _post(port, init, tok, {"Origin": "https://evil.example"})
        expect(st == 200, f"M2 变异体应放行非法 Origin（红锚）：{st}")
        print("[b38-http] M2 mutant bad-origin=200 -> RED ANCHOR OK")
    finally:
        _stop(p)


if __name__ == "__main__":
    # T1 独立自跑（W2 由 matrix.registry 登记；此处不依赖注册表）。
    from matrix.env import Env
    _env = Env(18841, sys.executable)
    try:
        _env.start_broker()
        case_b38_remote_mcp_http(_env)
        print("[b38-remote-mcp-http] PASS")
    finally:
        _env.cleanup()
