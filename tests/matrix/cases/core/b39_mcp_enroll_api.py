"""b39-mcp-enroll-api：批39 T1 机器自助准入 + 管理 API + 认证/CLI 加固黑盒格。

V-1-1：合法 64-hex + X-MCP-Machine 首连恒回逐字节同形 401、纯内存入队、零写盘、
TTL 从 first_seen 固定不续期、同机/同 token 去重、存量无头 200；
V-1-2：approve/reject/revoke/issue/rotate + snapshot + 零明文（GET/日志/events）；
V-1-3：auth=on 双域隔离 + CSRF，auth=off 放行但 CSRF 仍强制；
V-2-1：异常脱敏、跨进程写锁、CLI 单动作互斥、POSIX 0600、损坏表三态、--base；
红锚：M1 入队分支泄露队列状态、M2 去掉写锁（基线绿 ∧ 变异红）。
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
import hashlib
import http.client
import io
import json
import os
import re
import secrets
import shutil
import sqlite3
import stat
import subprocess
import threading
import time
import types

from matrix.core import CaseError, expect, skip
from matrix.paths import APP_DIR, HERE
from matrix.ports import _free_port
from matrix.tiers import skip_mutations
from matrix.webui_support import _spawn_webui_port, _webui_ready


def _b62_v2e(obj, code, legacy=None):
    from v2_contract import V2_ERROR_CATALOG
    e = obj.get("error") if isinstance(obj, dict) and obj.get("ok") is False and set(obj) == {"ok", "error"} else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return (isinstance(e, dict) and e.get("code") == code and code in V2_ERROR_CATALOG and isinstance(e.get("message"), str) and bool(e["message"])
            and isinstance(e.get("hint"), str) and bool(e["hint"]) and e.get("retryable") is V2_ERROR_CATALOG[code]["retryable"]
            and (legacy is None or d.get("legacy_error") == legacy))


_INIT = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
         "params": {"protocolVersion": "2025-03-26"}}
_401_HEADERS = ("www-authenticate", "cache-control", "content-type",
                "content-length")
_NEW_TOK = secrets.token_hex(32)
_NEW_TOK2 = secrets.token_hex(32)
_REJ_TOK = secrets.token_hex(32)
_RACE_TOK = secrets.token_hex(32)


# ---------------------------------------------------------------- 基础 HTTP

def _request(port: int, method: str, path: str, body: bytes | None = None,
             headers: dict | None = None, timeout: float = 20.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, {str(k).lower(): str(v)
                             for k, v in resp.getheaders()}, raw
    finally:
        conn.close()


def _mcp_post(port: int, obj, token: str | None = None,
              machine: str | None = None, extra: dict | None = None):
    body = json.dumps(obj).encode("utf-8")
    hdrs = {"Content-Type": "application/json",
            "Content-Length": str(len(body))}
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    if machine:
        hdrs["X-MCP-Machine"] = machine
    hdrs.update(extra or {})
    return _request(port, "POST", "/mcp", body=body, headers=hdrs)


def _hsubset(hdrs: dict) -> dict:
    return {k: hdrs.get(k) for k in _401_HEADERS}


def _admin_req(port: int, method: str, path: str, data: Path, *,
               body=None, auth: bool = True, csrf: bool = True,
               origin: bool = True, origin_value: str | None = None,
               xwebui: bool = True):
    hdrs: dict = {}
    if auth:
        hdrs["Authorization"] = f"Bearer {_admin_token(data)}"
    raw = None
    if body is not None:
        raw = json.dumps(body).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
        hdrs["Content-Length"] = str(len(raw))
    if csrf:
        if origin:
            hdrs["Origin"] = origin_value or f"http://127.0.0.1:{port}"
        if xwebui:
            hdrs["X-WebUI"] = "1"
    return _request(port, method, path, body=raw, headers=hdrs)


def _overview(port: int, data: Path) -> dict:
    st, _, body = _admin_req(port, "GET", "/api/admin/mcp/overview", data)
    expect(st == 200, f"overview 应 200：{st} {body[:120]}")
    return json.loads(body.decode("utf-8"))


def _pending(snap: dict, machine: str):
    for item in (snap.get("pending") or {}).get("items") or []:
        if item.get("machine") == machine:
            return item
    return None


# ---------------------------------------------------------------- 夹具

def _seed_auth(data_dir: Path, mode: str = "on") -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    (data_dir / "auth-mode.json").write_text(
        json.dumps({"enabled": mode == "on"}), encoding="utf-8")
    if mode == "on":
        (data_dir / "admin-token").write_text(
            secrets.token_urlsafe(32) + "\n", encoding="utf-8")


def _admin_token(data_dir: Path) -> str:
    return (data_dir / "admin-token").read_text(encoding="utf-8").strip()


def _cli(env, data: Path, *args, script: Path | None = None):
    return subprocess.run(
        [env.python, str(script or (APP_DIR / "webui_server.py")),
         "--data", str(data), *args],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=env.subenv)


def _issue_token(env, data: Path, machine: str,
                 script: Path | None = None) -> str:
    r = _cli(env, data, "--mcp-token", "issue", "--machine", machine,
             script=script)
    expect(r.returncode == 0, f"mcp-token issue 失败：{r.stdout}{r.stderr}")
    m = re.search(r"^token: ([0-9a-f]{64})$", r.stdout, re.M)
    expect(m is not None, f"issue 未打印一次性明文：{r.stdout}")
    return m.group(1)


def _spawn_script(env, script: Path, port: int, data_dir: Path):
    _seed_auth(data_dir, "on")
    log_path = env.tmp / f"webui-{port}.log"
    fh = open(log_path, "wb")
    env.pending_files.append(fh)
    p = subprocess.Popen(
        [env.python, str(script), "--port", str(port), "--data", str(data_dir),
         "--broker-host", "127.0.0.1", "--broker-port", str(env.port)],
        stdout=fh, stderr=subprocess.STDOUT, cwd=str(HERE), env=env.subenv)
    env.procs.append(p)
    env.webui_procs.append((p, port, data_dir))
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if p.poll() is not None:
            raise CaseError(f"mutant webui 退出 {p.returncode}："
                            f"{log_path.read_text('utf-8', 'replace')[:400]}")
        try:
            st, _h, _b = _request(port, "GET", "/api/health")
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


def _dir_fingerprint(path: Path) -> dict:
    out = {}
    for p in sorted(path.rglob("*")):
        if p.is_file():
            out[str(p.relative_to(path))] = hashlib.sha256(
                p.read_bytes()).hexdigest()
    return out


def _events_text(data: Path) -> str:
    try:
        con = sqlite3.connect(str(data / "archive.db"))
        try:
            rows = con.execute("SELECT detail FROM events").fetchall()
        finally:
            con.close()
        return "\n".join(str(r[0]) for r in rows)
    except sqlite3.Error:
        return ""


class _FakeHeaders:
    def __init__(self, items: dict | None = None):
        self._d = {str(k).lower(): str(v) for k, v in (items or {}).items()}

    def get(self, key, default=None):
        return self._d.get(str(key).lower(), default)


class _FakeHandler:
    def __init__(self, body: bytes = b"", headers: dict | None = None,
                 remote: str = "127.0.0.1"):
        self.headers = _FakeHeaders(headers)
        self.rfile = io.BytesIO(body)
        self.wfile = io.BytesIO()
        self.close_connection = False
        self.status: int | None = None
        self.out: dict[str, list[str]] = {}
        self._remote = remote

    def send_response(self, code, message=None):
        self.status = int(code)

    def send_header(self, key, value):
        self.out.setdefault(str(key), []).append(str(value))

    def end_headers(self):
        pass

    def _remote_real(self):
        return self._remote

    def header(self, key: str) -> str:
        lk = str(key).lower()
        for k, vals in self.out.items():
            if k.lower() == lk:
                return vals[-1] if vals else ""
        return ""

    def body(self) -> bytes:
        return self.wfile.getvalue()


class _StubProvider:
    CLOUD_TOOLS = [{
        "name": "bus_doctor", "description": "stub",
        "inputSchema": {"type": "object",
                        "properties": {"agent": {"type": "string"}},
                        "required": ["agent"]},
    }]
    CLOUD_TOOL_NAMES = {"bus_doctor"}

    @staticmethod
    def dispatch_cloud_tool(gw, auth_ctx, name, arguments):
        return ({"ok": True, "tool": name}, False)


class _RaisingProvider(_StubProvider):
    @staticmethod
    def dispatch_cloud_tool(gw, auth_ctx, name, arguments):
        raise RuntimeError("secret-path")


def _fake_post(handler_gw, token: str | None, machine: str | None,
               provider=_StubProvider, remote: str = "127.0.0.1",
               body: bytes | None = None):
    raw = body if body is not None else json.dumps(_INIT).encode("utf-8")
    h = {"Content-Type": "application/json",
         "Content-Length": str(len(raw))}
    if token:
        h["Authorization"] = f"Bearer {token}"
    if machine:
        h["X-MCP-Machine"] = machine
    fake = _FakeHandler(raw, h, remote=remote)
    import webui_mcp
    webui_mcp.handle_mcp_post(fake, handler_gw, tool_provider=provider)
    return fake


# ---------------------------------------------------------------- 用例主体

def case_b39_mcp_enroll_api(env) -> None:
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    port = _free_port()
    data = env.tmp / "b39-main-data"
    p, port, data = _spawn_webui_port(env, port=port, data_dir=data,
                                      auth_mode="on")
    try:
        legacy = _leg_401_same_shape(env, port, data)
        _leg_admin_flow(env, port, data)
        _leg_security_gates(env, port, data, legacy)
        _leg_toolerr_positive(env, port, legacy)
        _leg_inproc(env)
        _leg_cli_lock(env, port, data)
        if not skip_mutations():
            _leg_mutations(env)
    finally:
        _stop(p)


def _leg_401_same_shape(env, port: int, data: Path) -> str:
    legacy = _issue_token(env, data, "legacy-box")
    st, _, _ = _mcp_post(port, _INIT, legacy)
    expect(st == 200, f"存量已准入无 X-MCP-Machine 应 200：{st}")
    base_st, base_h, base_body = _mcp_post(port, _INIT)
    expect(base_st == 401 and json.loads(base_body).get("error", {}).get("code") == "unauthorized"
           and base_h.get("www-authenticate") == "Bearer"
           and base_h.get("cache-control") == "no-store",
           f"401 基线异常：{base_st} {base_h} {base_body}")
    variants = [
        ("no-auth", None, None),
        ("bad-token", "a" * 63, None),
        ("no-machine", _NEW_TOK, None),
        ("bad-machine", _NEW_TOK, "bad name!"),
        ("enroll", _NEW_TOK, "new-box"),
        ("retry", _NEW_TOK, "new-box"),
        ("same-machine-new-token", _NEW_TOK2, "new-box"),
        ("same-token-other-machine", _NEW_TOK, "other-box"),
        ("already-approved", "3" * 64, "legacy-box"),
    ]
    for i in range(4):
        variants.append((f"fill{i}", f"{i + 10:064x}", f"m{i}"))
    variants.append(("rate-limited", "9" * 64, "m-rate"))
    for label, tok, machine in variants:
        st, hdrs, body = _mcp_post(port, _INIT, tok, machine)
        expect(st == 401, f"{label} 应 401：{st}")
        expect(body == base_body,
               f"{label} 401 体不同形：{body!r} != {base_body!r}")
        expect(_hsubset(hdrs) == _hsubset(base_h),
               f"{label} 401 头不同形：{_hsubset(hdrs)}")
    snap = _overview(port, data)
    machines = [i["machine"] for i in snap["pending"]["items"]]
    expect(machines.count("new-box") == 1
           and set(machines) == {"new-box", "m0", "m1", "m2", "m3"},
           f"待准入队列语义异常：{machines}")
    item = _pending(snap, "new-box")
    expect(item["attempts"] == 2, f"幂等重试应 attempts=2：{item}")
    expect(re.fullmatch(r"[0-9a-f]{16}", item["pending_id"]) is not None
           and re.fullmatch(r"[0-9a-f]{8}", item["token_id"]) is not None,
           f"pending_id/token_id 形状异常：{item}")
    raw = json.dumps(snap)
    for leaked in (_NEW_TOK, _NEW_TOK2, "salt", "sha256"):
        expect(leaked not in raw, f"overview 泄露敏感字段：{leaked}")
    exp = item["expires_at"]
    time.sleep(1.1)
    st, _, _ = _mcp_post(port, _INIT, _NEW_TOK, "new-box")
    expect(st == 401, "幂等重试应仍 401")
    item2 = _pending(_overview(port, data), "new-box")
    expect(item2["attempts"] == 3 and item2["expires_at"] == exp,
           f"重试应只刷 attempts、不续期 TTL：{item2}")
    print("[b39] V-1-1 same-shape 401 ×12 + TTL 不续期 + zero leak ok")
    return legacy


def _leg_admin_flow(env, port: int, data: Path) -> None:
    item = _pending(_overview(port, data), "new-box")
    pid = item["pending_id"]
    st, hdrs, body = _admin_req(
        port, "POST", f"/api/admin/mcp/pending/{pid}/approve", data)
    expect(st == 200, f"approve 应 200：{st} {body[:160]}")
    obj = json.loads(body.decode("utf-8"))
    expect(obj["approved"]["machine"] == "new-box"
           and _pending(obj, "new-box") is None
           and any(t["machine"] == "new-box" for t in obj["tokens"]),
           f"approve snapshot 异常：{obj}")
    expect(hdrs.get("cache-control") == "no-store", "approve 缺 no-store")
    st, _, _ = _mcp_post(port, _INIT, _NEW_TOK, "new-box")
    expect(st == 200, f"批准后原客户端应 200（无需改配置）：{st}")
    st, _, body = _admin_req(
        port, "POST", f"/api/admin/mcp/pending/{pid}/approve", data)
    expect(st == 404 and _b62_v2e(json.loads(body), "not_found", "pending-gone"), f"重复 approve 应 404（pending-gone）：{st} {body}")
    # reject
    st, _, _ = _mcp_post(port, _INIT, _REJ_TOK, "rej-box",
                         {"X-Forwarded-For": "10.9.9.9"})
    expect(st == 401, "rej-box 首连应 401")
    item = _pending(_overview(port, data), "rej-box")
    st, _, body = _admin_req(
        port, "POST", f"/api/admin/mcp/pending/{item['pending_id']}/reject",
        data)
    expect(st == 200 and json.loads(body)["rejected"]["machine"] == "rej-box",
           f"reject 异常：{st} {body[:160]}")
    expect(_pending(_overview(port, data), "rej-box") is None, "reject 后队列应移除")
    st, _, _ = _mcp_post(port, _INIT, _REJ_TOK, "rej-box",
                         {"X-Forwarded-For": "10.9.9.9"})
    expect(st == 401, "reject 后客户端应持续 401")
    # revoke -> re-enroll marked
    st, _, body = _admin_req(port, "DELETE", "/api/admin/mcp/tokens/new-box",
                             data)
    expect(st == 200 and json.loads(body)["revoked"]["machine"] == "new-box",
           f"revoke 异常：{st} {body[:160]}")
    st, _, _ = _mcp_post(port, _INIT, _NEW_TOK, "new-box",
                         {"X-Forwarded-For": "10.9.9.9"})
    expect(st == 401, "revoke 后旧客户端应 401")
    item = _pending(_overview(port, data), "new-box")
    expect(item is not None and item["recently_revoked"] is True,
           f"吊销后再入队应标 recently_revoked：{item}")
    # issue
    st, hdrs, body = _admin_req(port, "POST", "/api/admin/mcp/tokens", data,
                                body={"machine": "issued-box"})
    expect(st == 201, f"issue 应 201：{st} {body[:160]}")
    issued = json.loads(body.decode("utf-8"))["token"]
    expect(re.fullmatch(r"[0-9a-f]{64}", issued) is not None,
           f"issue token 非 64-hex：{issued!r}")
    expect(hdrs.get("cache-control") == "no-store" and hdrs.get("pragma") == "no-cache" and hdrs.get("x-content-type-options") == "nosniff", f"issue 头缺失：{hdrs}")
    st, _, _ = _mcp_post(port, _INIT, issued)
    expect(st == 200, f"issue 后 token 应 200：{st}")
    st, _, body = _admin_req(port, "POST", "/api/admin/mcp/tokens", data,
                             body={"machine": "issued-box"})
    expect(st == 422 and _b62_v2e(json.loads(body), "semantic_conflict", "machine-exists"), f"重复 issue 应 422（machine-exists）：{st} {body}")
    st, _, body = _admin_req(port, "POST", "/api/admin/mcp/tokens", data,
                             body={"machine": "bad name"})
    expect(st == 400 and _b62_v2e(json.loads(body), "invalid_args", "bad-machine"), f"非法机器名应 400（bad-machine）：{st} {body}")
    # rotate
    st, hdrs, body = _admin_req(
        port, "POST", "/api/admin/mcp/tokens/issued-box/rotate", data)
    expect(st == 200, f"rotate 应 200：{st} {body[:160]}")
    rotated = json.loads(body.decode("utf-8"))["token"]
    expect(rotated != issued and re.fullmatch(r"[0-9a-f]{64}", rotated),
           "rotate 应返回新 64-hex token")
    expect(hdrs.get("pragma") == "no-cache" and hdrs.get("x-content-type-options") == "nosniff", f"rotate 头缺失：{hdrs}")
    st, _, _ = _mcp_post(port, _INIT, issued)
    expect(st == 401, "rotate 后旧 token 应 401")
    st, _, _ = _mcp_post(port, _INIT, rotated)
    expect(st == 200, "rotate 后新 token 应 200")
    # revoke issued
    st, _, body = _admin_req(port, "DELETE",
                             "/api/admin/mcp/tokens/issued-box", data)
    expect(st == 200 and json.loads(body)["revoked"]["machine"] == "issued-box",
           f"revoke issued 异常：{st} {body[:160]}")
    st, _, _ = _mcp_post(port, _INIT, rotated)
    expect(st == 401, "revoke 后 token 应 401")
    st, _, body = _admin_req(port, "DELETE",
                             "/api/admin/mcp/tokens/issued-box", data)
    expect(st == 404 and _b62_v2e(json.loads(body), "not_found", "machine-unknown"), f"重复 revoke 应 404（machine-unknown）：{st} {body}")
    # zero plaintext in overview/log/events
    raw_ov = _admin_req(port, "GET", "/api/admin/mcp/overview", data)[2].decode()
    log = (env.tmp / f"webui-{port}.log").read_text(encoding="utf-8",
                                                    errors="replace")
    events = _events_text(data)
    for secret in (issued, rotated):
        expect(secret not in raw_ov and secret not in log and secret not in events, "一次性明文泄露")
    expect("salt" not in raw_ov and "sha256" not in raw_ov, "overview 泄露 salt/sha256")
    print("[b39] V-1-2 approve/reject/revoke/issue/rotate + zero-plaintext ok")


def _leg_security_gates(env, port: int, data: Path, legacy: str) -> None:
    st, _, _ = _request(port, "GET", "/api/admin/mcp/overview")
    expect(st == 401, f"未登录 overview 应 401：{st}")
    st, _, _ = _request(port, "GET", "/api/admin/mcp/overview",
                        headers={"Authorization": f"Bearer {legacy}"})
    expect(st == 401, f"机器 Bearer 读 overview 应 401：{st}")
    st, _, _ = _mcp_post(port, _INIT, _admin_token(data))
    expect(st == 401, f"admin token 打 /mcp 应 401：{st}")
    st, _, _ = _admin_req(port, "POST", "/api/admin/mcp/tokens", data,
                          body={"machine": "gate-noauth"}, auth=False)
    expect(st == 401, f"未登录 issue 应 401：{st}")
    st, _, _ = _admin_req(port, "POST", "/api/admin/mcp/tokens", data,
                          body={"machine": "gate-csrf"}, origin=False)
    expect(st == 403, f"缺 Origin 写应 403：{st}")
    st, _, _ = _admin_req(port, "POST", "/api/admin/mcp/tokens", data,
                          body={"machine": "gate-csrf2"},
                          origin_value="http://evil.example")
    expect(st == 403, f"跨源写应 403：{st}")
    st, _, _ = _admin_req(port, "POST", "/api/admin/mcp/tokens", data,
                          body={"machine": "gate-csrf3"}, xwebui=False)
    expect(st == 403, f"缺 X-WebUI 写应 403：{st}")
    st, _, _ = _admin_req(port, "POST", "/api/admin/mcp/tokens", data,
                          body={"machine": "gate-ok"})
    expect(st == 201, f"合法 CSRF 写应 201：{st}")
    # auth=off：放行但 CSRF 仍强制
    off_port = _free_port()
    p_off, off_port, off_data = _spawn_webui_port(
        env, port=off_port, data_dir=env.tmp / "b39-off-data", auth_mode="off")
    try:
        st, _, _ = _request(off_port, "GET", "/api/admin/mcp/overview")
        expect(st == 200, f"auth=off overview 应放行：{st}")
        st, _, _ = _admin_req(off_port, "POST", "/api/admin/mcp/tokens",
                              off_data, body={"machine": "off-ok"},
                              auth=False)
        expect(st == 201, f"auth=off + CSRF 应 201：{st}")
        st, _, _ = _admin_req(off_port, "POST", "/api/admin/mcp/tokens",
                              off_data, body={"machine": "off-no-csrf"},
                              auth=False, csrf=False)
        expect(st == 403, f"auth=off 缺 CSRF 仍应 403：{st}")
        st, _, _ = _mcp_post(off_port, _INIT)
        expect(st == 401, f"auth=off /mcp 无 Token 仍应 401：{st}")
    finally:
        _stop(p_off)
    print("[b39] V-1-3 双域隔离 + CSRF + auth=off 同轨放行 ok")


def _leg_toolerr_positive(env, port: int, legacy: str) -> None:
    st, _, body = _mcp_post(port, {
        "jsonrpc": "2.0", "id": 90, "method": "tools/call",
        "params": {"name": "bus_doctor", "arguments": {"agent": "Bad Name"}}},
        legacy)
    expect(st == 200, f"业务错误 tools/call 应 200：{st}")
    res = json.loads(body.decode("utf-8"))["result"]
    payload = json.loads(res["content"][0]["text"])
    expect(res.get("isError") is True
           and payload.get("error", {}).get("code") == "invalid_args"
           and payload["error"].get("message") != "internal error",
           f"业务 _ToolErr 被脱敏误伤：{payload}")
    print("[b39] V-2-1 业务 _ToolErr 零回归（invalid_agent 原样返回）ok")


def _leg_inproc(env) -> None:
    import webui_mcp
    import webui_mcp_enroll
    data = env.tmp / "b39-inproc-data"
    data.mkdir(parents=True, exist_ok=True)
    legacy = _issue_token(env, data, "legacy-inproc")
    before = _dir_fingerprint(data)
    store = webui_mcp_enroll.McpEnrollStore()
    gw = types.SimpleNamespace(data=data, mcp_enroll=store)
    now = [1000.0]
    s2 = webui_mcp_enroll.McpEnrollStore(cap=2, ip_limit=2, ttl_s=10.0, clock=lambda: now[0])
    gw2 = types.SimpleNamespace(data=data, mcp_enroll=s2)
    expect(_fake_post(gw2, "d" * 64, "cap-a", remote="8.8.8.1").status == 401, "cap-a")
    expect(_fake_post(gw2, "e" * 64, "cap-b", remote="8.8.8.2").status == 401, "cap-b")
    full = _fake_post(gw2, "f" * 64, "cap-c", remote="8.8.8.3")
    expect(full.status == 401 and len(s2.snapshot()["items"]) == 2, f"容量满：{s2.snapshot()}")
    now[0] += 9
    expect(_fake_post(gw2, "d" * 64, "cap-a", remote="8.8.8.1").status == 401, "重试")
    now[0] += 2
    expect(s2.snapshot()["items"] == [], "TTL 应从 first_seen 固定到期")
    s3 = webui_mcp_enroll.McpEnrollStore(ip_limit=2, clock=lambda: now[0])
    gw3 = types.SimpleNamespace(data=data, mcp_enroll=s3)
    expect(_fake_post(gw3, "1" * 64, "rl-a", remote="9.9.9.9").status == 401, "")
    expect(_fake_post(gw3, "2" * 64, "rl-b", remote="9.9.9.9").status == 401, "")
    rl = _fake_post(gw3, "3" * 64, "rl-c", remote="9.9.9.9")
    expect(rl.status == 401 and len(s3.snapshot()["items"]) == 2, f"限速：{s3.snapshot()}")
    base = _fake_post(gw, None, None)
    expect(base.status == 401 and json.loads(base.body()).get("error", {}).get("code") == "unauthorized", "inproc 基线")
    base_h = {k: base.header(k) for k in _401_HEADERS}
    for fake in (base, full, rl, _fake_post(gw, "a" * 63, None),
                 _fake_post(gw, _NEW_TOK, None),
                 _fake_post(gw, _NEW_TOK, "bad name!"),
                 _fake_post(gw, _NEW_TOK, "inproc-box"),
                 _fake_post(gw, _NEW_TOK, "inproc-box")):
        expect(fake.status == 401 and fake.body() == base.body(), f"inproc 体不同形：{fake.status}")
        expect({k: fake.header(k) for k in _401_HEADERS} == base_h, f"inproc 头不同形：{fake.status}")
    expect(_NEW_TOK not in json.dumps(store._items) and "sha256" in json.dumps(store._items), "队列含明文")
    corrupt_data = env.tmp / "b39-inproc-corrupt"
    corrupt_data.mkdir(parents=True, exist_ok=True)
    (corrupt_data / "mcp-tokens.json").write_text("{bad", encoding="utf-8")
    before_corrupt = _dir_fingerprint(corrupt_data)
    gw_c = types.SimpleNamespace(data=corrupt_data, mcp_enroll=webui_mcp_enroll.McpEnrollStore())
    fc = _fake_post(gw_c, _NEW_TOK, "corrupt-box")
    expect(fc.status == 401 and fc.body() == base.body() and gw_c.mcp_enroll.snapshot()["items"] == [], "损坏表应 fail-closed")
    expect(_dir_fingerprint(corrupt_data) == before_corrupt, "损坏表路径写盘")
    audit_lines = []
    old_audit = webui_mcp.audit_mcp
    webui_mcp.audit_mcp = lambda *a, **k: audit_lines.append((a, k))
    call = {"jsonrpc": "2.0", "id": 5, "method": "tools/call",
            "params": {"name": "bus_doctor", "arguments": {"agent": "x"}}}
    try:
        f1 = _fake_post(gw, legacy, None, provider=_RaisingProvider, body=json.dumps(call).encode())
        txt1 = json.loads(f1.body().decode("utf-8")).get("error") or {}
        expect(f1.status == 500 and txt1.get("code") == "internal_error" and txt1.get("message") == "internal error" and b"secret-path" not in f1.body(), f"工具泄露：{txt1}")
        old_db = webui_mcp._dispatch_body
        webui_mcp._dispatch_body = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("secret-path"))
        try:
            f2 = _fake_post(gw, legacy, None)
        finally:
            webui_mcp._dispatch_body = old_db
        expect(f2.status == 500 and b"secret-path" not in f2.body() and json.loads(f2.body())["error"]["code"] == "internal_error", f"500 泄露：{f2.body()!r}")
    finally:
        webui_mcp.audit_mcp = old_audit
    audit_blob = repr(audit_lines)
    expect("RuntimeError" in audit_blob and "secret-path" not in audit_blob, f"审计含明文：{audit_blob[:200]}")
    expect(_fake_post(gw, legacy, None).status == 200, "存量无头应 200")
    expect(_dir_fingerprint(data) == before, "401/异常路径写盘")
    print("[b39] V-1-1/V-2-1 inproc cap/rate/ttl/corrupt/sanitize/zero-write ok")


def _parallel_issue(env, data: Path, machines: list[str],
                    script: Path | None = None) -> list[int]:
    procs = []
    for m in machines:
        procs.append(subprocess.Popen(
            [env.python, str(script or (APP_DIR / "webui_server.py")),
             "--data", str(data), "--mcp-token", "issue", "--machine", m],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            cwd=str(HERE), env=env.subenv))
    return [p.wait(timeout=120) for p in procs]


def _leg_cli_lock(env, port: int, data: Path) -> None:
    # 单动作互斥
    for args in (("--mcp-token", "list", "--stats"),
                 ("--mcp-token", "list", "--auth-mode", "off"),
                 ("--mcp-seat", "list", "--prune"),
                 ("--mcp-token", "list", "--prune-ns", "x")):
        r = _cli(env, env.tmp / "b39-cli-data", *args)
        expect(r.returncode == 2 and "互斥" in (r.stdout + r.stderr),
               f"CLI 单动作互斥未生效：{args} rc={r.returncode} {r.stderr}")
    # 跨进程并发：8 个不同 machine 全存在；同名恰 1 成功
    conc = env.tmp / "b39-conc-data"
    conc.mkdir(parents=True, exist_ok=True)
    names = [f"conc-{i}" for i in range(8)]
    rcs = _parallel_issue(env, conc, names)
    expect(rcs == [0] * 8, f"并发 issue 有失败：{rcs}")
    r = _cli(env, conc, "--mcp-token", "list")
    text = r.stdout
    for n in names:
        expect(n in text, f"并发 issue 丢记录：{n} 不在 list")
    rcs2 = _parallel_issue(env, conc, ["same-box"] * 8)
    expect(rcs2.count(0) == 1 and rcs2.count(2) == 7,
           f"同名并发应恰 1 成功：{rcs2}")
    expect(text.count("conc-") == 8, "list 出现意外重复记录")
    # POSIX 0600
    if os.name == "posix":
        mode = stat.S_IMODE((conc / "mcp-tokens.json").stat().st_mode)
        dmode = stat.S_IMODE(conc.stat().st_mode)
        expect(mode == 0o600, f"mcp-tokens.json 权限应 0600：{oct(mode)}")
        expect(dmode == 0o700, f"data 目录权限应 0700：{oct(dmode)}")
    else:
        print("[b39] 0600 断言按 os.name!=posix 跳过（Windows chmod 语义）")
    # 损坏表三态：CLI rc2 且文件字节不变；/mcp 401；overview tokens_corrupt
    cport = _free_port()
    cdata = env.tmp / "b39-corrupt-data"
    pc, cport, cdata = _spawn_webui_port(env, port=cport, data_dir=cdata,
                                         auth_mode="on")
    try:
        st, _, _ = _mcp_post(cport, _INIT, _NEW_TOK, "corrupt-box",
                             {"X-Forwarded-For": "10.7.7.7"})
        expect(st == 401, "corrupt-box 首连应 401")
        item = _pending(_overview(cport, cdata), "corrupt-box")
        forms = [
            "{bad",
            json.dumps({"version": 1, "tokens": {}}),
            json.dumps({"version": 1, "tokens": [
                {"machine": "dup", "salt": "a" * 32, "sha256": "b" * 64,
                 "token_id": "c" * 8, "created_at": "x"},
                {"machine": "DUP", "salt": "d" * 32, "sha256": "e" * 64,
                 "token_id": "f" * 8, "created_at": "y"}]}),
        ]
        for raw in forms:
            (cdata / "mcp-tokens.json").write_text(raw, encoding="utf-8")
            snap = _overview(cport, cdata)
            expect(snap["tokens_corrupt"] is True and snap["tokens"] == [],
                   f"损坏表 overview 应报 tokens_corrupt：{snap}")
            st, _, _ = _mcp_post(cport, _INIT, _NEW_TOK, "corrupt-box",
                                 {"X-Forwarded-For": "10.7.7.7"})
            expect(st == 401, "损坏表 /mcp 应 401")
            r = _cli(env, cdata, "--mcp-token", "list")
            expect(r.returncode == 2, f"损坏表 CLI list 应 rc2：{r.returncode}")
            st, _, body = _admin_req(
                cport, "POST",
                f"/api/admin/mcp/pending/{item['pending_id']}/approve", cdata)
            expect(st == 500 and _b62_v2e(json.loads(body), "internal_error", "tokens-corrupt"), f"损坏表 approve 应 500（tokens-corrupt）：{st} {body}")
            expect(_pending(_overview(cport, cdata), "corrupt-box") is not None,
                   "损坏表 approve 失败应保留 pending")
        # 恢复后批准即通
        (cdata / "mcp-tokens.json").write_text(
            json.dumps({"version": 1, "tokens": []}), encoding="utf-8")
        st, _, _ = _admin_req(
            cport, "POST",
            f"/api/admin/mcp/pending/{item['pending_id']}/approve", cdata)
        expect(st == 200, f"修复表后 approve 应 200：{st}")
        st, _, _ = _mcp_post(cport, _INIT, _NEW_TOK, "corrupt-box")
        expect(st == 200, f"修复表后客户端应 200：{st}")
    finally:
        _stop(pc)
    # --base /mqtt-agent 子路径
    bport = _free_port()
    bdata = env.tmp / "b39-base-data"
    pb, bport, bdata = _spawn_webui_port(
        env, port=bport, data_dir=bdata, auth_mode="on",
        extra_args=["--base", "/mqtt-agent"])
    try:
        btok = _issue_token(env, bdata, "base-box")
        st, _, _ = _mcp_post(bport, _INIT, btok)
        expect(st == 200, f"--base 下 /mcp 兼容路径应 200：{st}")
        st, hdrs, _ = _request(bport, "POST", "/mqtt-agent/mcp",
                               body=json.dumps(_INIT).encode("utf-8"),
                               headers={"Content-Type": "application/json",
                                        "Content-Length": str(len(json.dumps(_INIT))),
                                        "Authorization": f"Bearer {btok}"})
        expect(st == 200, f"--base 子路径 POST 应 200：{st}")
        st, hdrs, _ = _request(bport, "GET", "/mqtt-agent/mcp")
        expect(st == 405 and hdrs.get("allow") == "POST",
               f"--base 子路径 GET 应 405：{st}")
        st, _, _ = _admin_req(bport, "GET",
                              "/mqtt-agent/api/admin/mcp/overview", bdata)
        expect(st == 200, f"--base 子路径 overview 应 200：{st}")
    finally:
        _stop(pb)
    print("[b39] V-2-1 CLI 互斥/并发锁/0600/损坏三态/--base 子路径 ok")


def _mutant(env, tag: str, append: str, target: str):
    dst = env.tmp / f"mutant-{tag}"
    shutil.copytree(APP_DIR, dst,
                    ignore=shutil.ignore_patterns("__pycache__"))
    t = dst / target
    t.write_text(t.read_text(encoding="utf-8") + append, encoding="utf-8")
    return dst / "webui_server.py"


def _leg_mutations(env) -> None:
    # 基线：入队分支 401 与无头 401 同形
    port = _free_port()
    data = env.tmp / "b39-mut-base"
    p, port, data = _spawn_webui_port(env, port=port, data_dir=data,
                                      auth_mode="on")
    try:
        base = _mcp_post(port, _INIT)
        enr = _mcp_post(port, _INIT, _NEW_TOK, "mut-box")
        expect(base[0] == 401 and enr[0] == 401 and base[2] == enr[2],
               "M1 基线：入队与无头 401 应同形")
        print("[b39] M1 baseline same-shape 401 ok")
    finally:
        _stop(p)
    # M1：入队分支泄露 pending 字段 ⇒ 同形断言必红
    script = _mutant(env, "leak", '''
_ORIG_HANDLE = handle_mcp_post

def handle_mcp_post(handler, gw, *, tool_provider=None):  # MUTANT
    had_machine = bool(handler.headers.get("X-MCP-Machine"))
    orig_json = _json

    def _leak(h, code, obj, extra=None, *, close=False):
        if code == 401 and had_machine:
            obj = {"error": "unauthorized", "pending": True}
        return orig_json(h, code, obj, extra, close=close)

    globals()["_json"] = _leak
    try:
        return _ORIG_HANDLE(handler, gw, tool_provider=tool_provider)
    finally:
        globals()["_json"] = orig_json
''', "webui_mcp.py")
    port = _free_port()
    data = env.tmp / "b39-mut-leak"
    p = _spawn_script(env, script, port, data)
    try:
        base = _mcp_post(port, _INIT)
        enr = _mcp_post(port, _INIT, _NEW_TOK, "mut-box")
        expect(base[0] == 401 and enr[0] == 401 and base[2] != enr[2],
               "M1 变异体应泄露 pending（红锚未变红）")
        print("[b39] M1 mutant 401 body leak -> RED ANCHOR OK")
    finally:
        _stop(p)
    # M2：去掉写锁 ⇒ 8 进程并发丢记录（红锚）
    script = _mutant(env, "nolock", '''
import contextlib as _mut_ctx
import time as _mut_time


@_mut_ctx.contextmanager
def tokens_write_txn(data_dir):  # MUTANT: 无锁、无跨进程互斥
    data = _load_tokens(data_dir) or _empty()
    _mut_time.sleep(0.1)
    yield data
''', "webui_mcp_auth.py")
    conc = env.tmp / "b39-mut-nolock"
    conc.mkdir(parents=True, exist_ok=True)
    names = [f"lost-{i}" for i in range(8)]
    rcs = _parallel_issue(env, conc, names, script=script)
    expect(rcs == [0] * 8, f"M2 基线：变异体 issue 应 rc0：{rcs}")
    r = _cli(env, conc, "--mcp-token", "list", script=script)
    present = [n for n in names if n in r.stdout]
    expect(len(present) < 8,
           f"M2 变异体应丢记录（红锚未变红）：{present}")
    print(f"[b39] M2 mutant lost updates {len(present)}/8 -> RED ANCHOR OK")


if __name__ == "__main__":
    from matrix.env import Env
    _env = Env(18871, sys.executable)
    try:
        _env.start_broker()
        case_b39_mcp_enroll_api(_env)
        print("[b39-mcp-enroll-api] PASS")
    finally:
        _env.cleanup()
