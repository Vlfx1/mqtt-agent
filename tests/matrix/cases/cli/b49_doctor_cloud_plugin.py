"""b49-doctor-cloud-plugin：批49 T2 doctor 纯单插件体检 + MCP 内核 schema/compact + 批50 T2
云端直判与通配符去硬编码（customfoo 零硬编码 / 无本地 TOML 两入口 / 多 env 根 / deadline /
零泄露；含 M1-M4 4 组真红变异）。"""
from __future__ import annotations

import ast
import hashlib
import json
import textwrap
import os
import secrets
import shutil
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import _card, dead_pid, expect
from matrix.env import Env, SeedMqtt
from matrix.paths import APP_DIR, HERE
from matrix.ports import _free_port
from matrix.tiers import skip_mutations

_NS, _AID = "b49docns", "b49doc"
_PLATFORM_KEYS = (
    "ZCODE_SESSION_ID", "ZCODE_APP_VERSION",
    "ANTIGRAVITY_CONVERSATION_ID", "ANTIGRAVITY_LS_ADDRESS",
    "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_AGENTAPI_EXE",
)
# 批50：云端目录覆盖变量显式隔离——矩阵 Env.subenv 里 MQTT_AGENT_HOME=home_root 与
# iso_home 分离，须防宿主变量把通配符发现引到真实目录（仅探针腿按需显式注入）。
_CLOUD_ENV_KEYS = ("ANTIGRAVITY_WAKE_HOME", "ASTRBOT_MQTT_BRIDGE")

_SEND_PROBE = r'''
import sys
sys.path.insert(0, sys.argv[1])
import mcp_tool_common as M

assert not hasattr(M, "TOOLS") and not hasattr(M, "TOOL_NAMES") and not hasattr(M, "BusError")
import v2_contract as vc
send = next(t for t in vc.V2_MCP_TOOLS if t["name"] == "bus_send")["inputSchema"]
assert send["required"] == ["agent", "body"] and send["additionalProperties"] is False, send
to_p = send["properties"]["to"]
assert {"type": to_p["type"], "items": to_p["items"]} == {
    "type": "array", "items": {"type": "string"}}, send
assert "target_ns" not in send["properties"] and "no_check" not in send["properties"], send
assert M._bool_arg({"wake": False}, "wake", True) is False
try:
    M._bool_arg({"wake": "false"}, "wake", True)
    raise AssertionError("string bool accepted")
except M.ToolError as exc:
    assert exc.code == "invalid_args", exc
peer = M._compact_peer({"id": "bob", "namespace": "demo", "state": "online",
                        "liveness": "fresh", "heartbeat_age_s": 0,
                        "ghost": False, "machine": "m", "worktree": "w"}, "demo")
assert peer == {"name": "bob", "state": "online", "heartbeat_age_s": 0}, peer
peer2 = M._compact_peer({"id": "bob", "namespace": "other", "state": "offline",
                         "liveness": "stale", "heartbeat_age_s": 5,
                         "ghost": True}, "demo")
assert peer2 == {"name": "bob", "state": "offline", "heartbeat_age_s": 5}, peer2
for _view, _want in (
        ({"id": "p", "state": "online", "liveness": "fresh", "heartbeat_age_s": 1, "ghost": False}, "online"),
        ({"id": "p", "state": "online", "liveness": "stale", "heartbeat_age_s": 2}, "stale"),
        ({"id": "p", "state": "online", "liveness": "unknown", "heartbeat_age_s": 3}, "stale"),
        ({"id": "p", "state": "online", "liveness": "missing", "heartbeat_age_s": 4}, "stale"),
        ({"id": "p", "state": "online", "liveness": "legacy", "heartbeat_age_s": 5}, "stale"),
        ({"id": "p", "state": "offline", "liveness": "fresh", "heartbeat_age_s": 6}, "offline"),
        ({"id": "p", "state": "dead", "liveness": "fresh", "heartbeat_age_s": 7}, "offline"),
        ({"id": "p", "state": "online", "liveness": "fresh", "heartbeat_age_s": 8, "ghost": True}, "offline")):
    _got = M._compact_peer(_view, "demo")
    assert set(_got) == {"name", "state", "heartbeat_age_s"} and _got["state"] == _want, (_view, _got)
assert M._compact_peer({"name": "新名", "id": "p", "state": "online", "liveness": "fresh",
                        "heartbeat_age_s": 9}, "demo")["name"] == "新名"
unread = M._compact_unread({"count": 1, "omitted": 0, "items": [{
    "id": "a" * 32, "ts": "t", "sender": "p", "from_ns": "demo",
    "reply_to": None, "body": "hi"}]}, "demo")
assert unread["items"][0] == {"id": "a" * 32, "ts": "t", "sender": "p",
                              "body": "hi"}, unread
print("B49_SEND_OK")
'''


def _now(offset=0):
    return (datetime.now(timezone.utc).astimezone()
            - timedelta(seconds=offset)).isoformat(timespec="seconds")


def _doctor_env(env: Env) -> dict:
    """去平台指纹并隔离云端目录环境变量的子进程环境。"""
    e = dict(env.subenv)
    for key in _PLATFORM_KEYS + _CLOUD_ENV_KEYS:
        e.pop(key, None)
    return e


def _run_doctor(env: Env, cfg: Path, code_dir: Path = APP_DIR):
    r = subprocess.run(
        [env.python, str(code_dir / "agentc.py"), "-c", str(cfg),
         "doctor", "--json"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=_doctor_env(env), timeout=120)
    try:
        data = json.loads((r.stdout or "").strip())
    except ValueError as exc:
        raise AssertionError(
            f"doctor --json 输出非 JSON（{exc}）：{r.stdout[:500]!r} "
            f"stderr={r.stderr[-300:]!r}") from exc
    return r, data


def _identity(data: dict) -> dict:
    return next(c for c in data["checks"] if c["id"] == "identity")


def _seed_status(env: Env, aid: str, holder: str, *, age=0.0) -> None:
    payload = {"status": "online", "agent": aid, "machine": "m-b49doc",
               "pid_ns": None, "timestamp": _now(age),
               "heartbeat_seconds": 30.0, "holder": holder}
    topic = f"v2/{env.instance_id}/{_NS}/agents/{aid}/status"
    blob = json.dumps(payload).encode("utf-8")
    m = SeedMqtt("127.0.0.1", env.port, f"b49st-{secrets.token_hex(4)}")
    try:
        m.publish_retained(topic, blob)
        m.subscribe([topic])
        deadline = time.monotonic() + 2.0
        seen = False
        while time.monotonic() < deadline:
            for t, b in m.read_messages(
                    timeout=min(0.2, max(0.01, deadline - time.monotonic())),
                    stop_after=1):
                if t == topic and b == blob:
                    seen = True
                    break
            if seen:
                break
        expect(seen, f"retained status 未生效：{topic}")
    finally:
        m.close()
    env.retained.append(topic)


def _fp(path: Path):
    if not path.exists():
        return None
    data = path.read_bytes()
    return (hashlib.sha256(data).hexdigest(), path.stat().st_mtime_ns, len(data))


def _tree_fp(root: Path):
    if not root.exists():
        return []
    return [(p.relative_to(root).as_posix(), _fp(p))
            for p in sorted(root.rglob("*")) if p.is_file()]


class _BridgeServer:
    def __init__(self, token: str, lease_id: str, aid: str):
        self.token = token
        self.lease_id = lease_id
        self.aid = aid
        self.lease_state = "active"
        self.status_code = 200
        outer = self

        class H(BaseHTTPRequestHandler):
            def do_GET(self):
                if (outer.status_code != 200
                        or self.path != "/cloud/status"
                        or self.headers.get("Authorization")
                        != "Bearer " + outer.token):
                    self.send_response(401 if outer.status_code == 200
                                       else outer.status_code)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                body = json.dumps({
                    "ok": True, "configured": True, "connected": True,
                    "lease_id": outer.lease_id,
                    "seats": {f"{outer.aid}@{_NS}": {
                        "leaseState": outer.lease_state}},
                }).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.port = self.srv.server_address[1]
        self.thread = threading.Thread(target=self.srv.serve_forever,
                                       daemon=True)
        self.thread.start()

    def close(self):
        self.srv.shutdown()
        self.srv.server_close()


def _write_bridge_named(env: Env, port: int, token: str, pid: int, name: str) -> Path:
    bdir = env.iso_home / ".mqtt-agent"
    bdir.mkdir(parents=True, exist_ok=True)
    p = bdir / name
    p.write_text(json.dumps({"port": port, "token": token, "pid": pid}),
                 encoding="utf-8")
    return p


def _write_bridge(env: Env, port: int, token: str, pid: int) -> Path:
    return _write_bridge_named(env, port, token, pid, "zcode-wake-bridge.json")


def _write_cloud(path: Path, url: str, token: str, seats: dict, **extra) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"version": 1, "url": url, "token": token,
                                "seats": seats, **extra}), encoding="utf-8")
    return path


def _run_cli(env: Env, argv: list, code_dir: Path = APP_DIR, env_extra: dict = None):
    """批50：任意 argv 跑 `doctor --json`（无 -c / -c 席位 / 坏路径），返回 (completed, data|None)。"""
    e = _doctor_env(env)
    for key, value in (env_extra or {}).items():
        if value is None:
            e.pop(key, None)
        else:
            e[key] = value
    r = subprocess.run(
        [env.python, str(code_dir / "agentc.py"), *argv, "doctor", "--json"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=e, timeout=120)
    try:
        return r, json.loads((r.stdout or "").strip())
    except ValueError:
        return r, None


def _no_secret(r, *secrets: str) -> None:
    out = (r.stdout or "") + (r.stderr or "")
    leaked = [s[:4] + "…" for s in secrets if s and s in out]
    expect(not leaked, f"doctor 输出泄露 token（前缀 {leaked}）")


def _row(data: dict, cid: str) -> dict:
    return next(c for c in data["checks"] if c["id"] == cid)


class _QuietHTTPServer(ThreadingHTTPServer):
    """mock 服务器：客户端超时先断开（WinError 10053 等）不往 stderr 刷栈。"""

    def handle_error(self, request, client_address):
        pass


class _CloudMCP:
    """批50：mock 云端 Remote MCP——`POST /prefix/mcp` 的 `tools/call bus_doctor`。"""

    def __init__(self, token: str, seats: dict):
        self.token, self.seats, self.calls = token, dict(seats), []
        self.connected, self.status, self.sse, self.delay = True, 200, False, 0.0
        outer = self

        class H(BaseHTTPRequestHandler):
            def do_POST(self):
                raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                outer.calls.append({
                    "path": self.path, "auth": self.headers.get("Authorization"),
                    "ctype": (self.headers.get("Content-Type") or "").lower(),
                    "te": self.headers.get("Transfer-Encoding") or "",
                    "body": raw.decode("utf-8", "replace")})
                if outer.delay:
                    time.sleep(outer.delay)
                if self.headers.get("Authorization") != "Bearer " + outer.token:
                    code, ctype, body = 401, "application/json", b'{"error":"unauthorized"}'
                elif self.path != "/prefix/mcp" or "application/json" not in (
                        self.headers.get("Content-Type") or "").lower():
                    code, ctype, body = 415, "application/json", b'{"error":"bad"}'
                elif outer.status != 200:
                    code, ctype, body = outer.status, "application/json", b'{"error":"boom"}'
                else:
                    try:
                        params = json.loads(raw)["params"]
                        payload = (outer.payload(params["arguments"]["agent"])
                                   if params["name"] == "bus_doctor" else
                                   {"ok": False, "error_code": "unknown_tool"})
                    except (ValueError, KeyError, TypeError):
                        payload = {"ok": False, "error_code": "bad_request"}
                    rpc = {"jsonrpc": "2.0", "id": 1, "result": {
                        "content": [{"type": "text", "text": json.dumps(
                            payload, ensure_ascii=False, separators=(",", ":"))}],
                        "isError": payload.get("ok") is not True}}
                    if outer.sse:      # 模拟上游按 SSE 回单帧（doctor 须兼容解析）
                        code, ctype = 200, "text/event-stream"
                        body = ("event: message\ndata: " + json.dumps(rpc) + "\n\n").encode("utf-8")
                    else:
                        code, ctype, body = 200, "application/json", json.dumps(rpc).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.srv = _QuietHTTPServer(("127.0.0.1", 0), H)
        self.port = self.srv.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}/prefix"
        self.thread = threading.Thread(target=self.srv.serve_forever, daemon=True)
        self.thread.start()

    def payload(self, agent: str) -> dict:
        # 批66 T2：_cloud_bus_doctor 直发 v2 规范 <ns>/<seat>；兼容旧 seat@ns 入参与 seats 键
        if "/" in agent:
            ns, sid = agent.split("/", 1)
        elif "@" in agent:
            sid, ns = agent.split("@", 1)
        else:
            return {"ok": False, "error_code": "unknown_seat"}
        seat = self.seats.get(agent) or self.seats.get(f"{sid}@{ns}")
        if seat is None:
            return {"ok": False, "error_code": "unknown_seat"}
        return {"ok": True, "mode": "cloud", "self": {"id": sid, "namespace": ns},
                "broker": {"connected": self.connected, "host": "127.0.0.1", "port": 1883},
                "seat": {"agent": agent, "known": True, **seat},
                "auth": {"mode": "machine-token"}}

    def close(self):
        self.srv.shutdown()
        self.srv.server_close()


_ENV_PROBE = r'''
import json, os, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
sys.path.insert(0, sys.argv[1])
import agentc_cmds_doctor as D

home_mq, home_agy, explicit, empty = sys.argv[2:6]
token = "c" * 64
os.environ.update({"MQTT_AGENT_HOME": home_mq, "ANTIGRAVITY_WAKE_HOME": home_agy,
                   "ASTRBOT_MQTT_BRIDGE": explicit, "USERPROFILE": empty, "HOME": empty})


class Slow(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        time.sleep(2.2)
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, *args):
        pass


class Quiet(ThreadingHTTPServer):
    def handle_error(self, request, client_address):
        pass


srv = Quiet(("127.0.0.1", 0), Slow)
threading.Thread(target=srv.serve_forever, daemon=True).start()
url = f"http://127.0.0.1:{srv.server_address[1]}/prefix"


def w(path, obj):
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(obj, fh)


w(os.path.join(home_mq, "abfoo-wake-cloud.json"),
  {"url": url, "token": token, "seats": {"ab@ns1": {}}})
w(os.path.join(home_agy, "agyfoo-wake-cloud.json"),
  {"url": url, "token": token, "seats": {"s1@ns2": {}, "s2@ns2": {}}})
w(os.path.join(home_agy, "offfoo-wake-cloud.json"),
  {"mode": "off", "url": url, "token": token, "seats": {"x@y": {}}})
w(os.path.join(home_agy, "agentdfoo-wake-cloud.json"),
  {"mode": "agentd", "url": url, "token": token, "seats": {"x@y": {}}})
w(os.path.join(home_agy, "badfoo-wake-cloud.json"),
  {"url": url, "token": "short", "seats": {"x@y": {}}})
w(os.path.join(home_agy, "nothttp-wake-cloud.json"),
  {"url": "ftp://x/y", "token": token, "seats": {"x@y": {}}})
w(explicit, {"port": 1, "token": token, "pid": 99999999, "mode": "cloud"})
w(os.path.join(home_agy, "agyfoo-wake-bridge.json"), {"port": 1, "token": token, "pid": 99999999})
w(os.path.join(home_agy, "agentdfoo-wake-bridge.json"),
  {"port": 1, "token": token, "pid": os.getpid(), "mode": "agentd"})
w(os.path.join(home_agy, "badfoo-wake-bridge.json"), {"port": 1, "token": "x", "pid": os.getpid()})
names = sorted(c["name"] for c in D._cloud_configs(time.monotonic() + 8))
bridges = sorted((p.name, why) for p, b, why in D._iter_bridges(time.monotonic() + 8))
t0 = time.monotonic()
view = D._cloud_identity(None, time.monotonic() + 0.8)
elapsed = time.monotonic() - t0
srv.shutdown()
print(json.dumps({"names": names, "bridges": bridges, "status": view["status"],
                  "detail": view["detail"], "port": [view["port_status"], view["port_detail"]],
                  "elapsed": round(elapsed, 2), "leak": token in json.dumps(view)},
                 ensure_ascii=False))
'''


def _mcp_common_probe(env: Env) -> None:
    p = env.tmp / f"b49-mcp-{uuid.uuid4().hex[:6]}.py"
    p.write_text(_SEND_PROBE, encoding="utf-8")
    r = subprocess.run([env.python, str(p), str(APP_DIR)],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", cwd=str(HERE), env=env.subenv,
                       timeout=60)
    out = (r.stdout or "") + (r.stderr or "")
    expect(r.returncode == 0 and "B49_SEND_OK" in out,
           f"mcp_tool_common 批67纯内核断言失败：rc={r.returncode} "
           f"{out[-1000:]}")


def _ast_mutate(src: str, tag: str, old: str, new: str) -> str:
    """AST 节点定位改写：if 条件替换 / except 处理器体替换（禁止源码文本 replace）。"""
    tree = ast.parse(src)
    first = old.splitlines()[0].strip()
    if first.startswith("if "):
        old_if = ast.parse(first + "\n    pass").body[0]
        new_if = ast.parse(new.strip() + "\n    pass").body[0]
        hits = [n for n in ast.walk(tree) if isinstance(n, ast.If)
                and ast.unparse(n.test) == ast.unparse(old_if.test)]
        expect(len(hits) == 1,
               f"{tag} 变异 AST 锚点缺失/不唯一（If）：{len(hits)}")
        hits[0].test = new_if.test
    elif first.startswith("except "):
        old_h = ast.parse("try:\n    pass\n" + textwrap.dedent(old)).body[0].handlers[0]
        new_h = ast.parse("try:\n    pass\n" + textwrap.dedent(new)).body[0].handlers[0]
        hits = [n for n in ast.walk(tree) if isinstance(n, ast.ExceptHandler)
                and ast.unparse(n.type) == ast.unparse(old_h.type)
                and len(n.body) == len(old_h.body)
                and all(ast.unparse(a) == ast.unparse(b)
                        for a, b in zip(n.body, old_h.body))]
        expect(len(hits) == 1,
               f"{tag} 变异 AST 锚点缺失/不唯一（Except）：{len(hits)}")
        hits[0].body = new_h.body
    else:
        raise AssertionError(f"{tag} 不支持的 AST 变异形态：{first!r}")
    ast.fix_missing_locations(tree)
    out = ast.unparse(tree)
    expect(out != src, f"{tag} 变异 AST 改写未产生变化")
    return out


def _mutant(env: Env, tag: str, old: str, new: str) -> Path:
    """在共享临时 code 副本中对 doctor 源码做 AST 变异（锚点缺失即红），返回副本目录。"""
    src = APP_DIR / "agentc_cmds_doctor.py"
    text = src.read_text(encoding="utf-8")
    changed = _ast_mutate(text, tag, old, new)
    mut = env.tmp / "b49-doc-mut-shared"
    if not mut.exists():
        shutil.copytree(APP_DIR, mut, ignore=shutil.ignore_patterns("__pycache__"))
    target = mut / "agentc_cmds_doctor.py"
    shutil.copy2(src, target)
    shutil.rmtree(mut / "__pycache__", ignore_errors=True)
    target.write_text(changed, encoding="utf-8")
    compile(changed, str(target), "exec")
    return mut


def _mutation_red(env: Env, cfg: Path, tag: str, old: str, new: str,
                  setup) -> None:
    """在临时 code 副本中变异 doctor 源码，要求负向场景被误放行（PASS）即翻红。"""
    r, data = _run_doctor(env, cfg, code_dir=_mutant(env, tag, old, new))
    expect(r.returncode == 0 and _identity(data)["status"] == "PASS",
           f"{tag} 变异未按预期误放行（应 PASS 却 "
           f"rc={r.returncode} {_identity(data)}）：{data}")


def case_b49_doctor_cloud_plugin(env: Env) -> None:
    rc, out, err = env.register(_AID, ns=_NS)
    expect(rc == 0, f"register 失败：{out}{err}")
    cfg = env.central(_NS, _AID)
    lease_id = secrets.token_hex(16)
    holder = "cloud-" + lease_id[:8]
    token = secrets.token_hex(32)
    env.seed(_NS, _AID, _card(_AID, [], ns=_NS), None)
    _seed_status(env, _AID, holder)
    server = _BridgeServer(token, lease_id, _AID)
    bpath = _write_bridge(env, server.port, token, os.getpid())
    try:
        # ── 1) 健康单插件态：PASS + rc0 + detail 明示 + 只读零写盘 ──
        cfg_fp, b_fp = _fp(cfg), _fp(bpath)
        data_fp = _tree_fp(env.data_root / _NS / _AID)
        r, data = _run_doctor(env, cfg)
        row = _identity(data)
        expect(r.returncode == 0 and data.get("ok") is True,
               f"健康云端单插件 doctor 应 rc0：rc={r.returncode} {data}")
        expect(row["status"] == "PASS"
               and "云端单插件托管活跃" in row["detail"]
               and holder in row["detail"],
               f"identity 未按云端单插件 PASS：{row}")
        expect(all(c["status"] != "FAIL" for c in data["checks"]),
               f"健康态出现 FAIL 项：{data['checks']}")
        expect(_fp(cfg) == cfg_fp and _fp(bpath) == b_fp
               and _tree_fp(env.data_root / _NS / _AID) == data_fp,
               "doctor 产生写盘副作用")

        # ── 1b) 批50 D-4：通配符桥零平台硬编码——自定义文件名无需改代码即被识别 ──
        bpath.unlink()
        cbridge = _write_bridge_named(env, server.port, token, os.getpid(),
                                      "customfoo-wake-bridge.json")
        r, data = _run_doctor(env, cfg)
        expect(r.returncode == 0 and _identity(data)["status"] == "PASS"
               and holder in _identity(data)["detail"],
               f"自定义桥文件名未被通配符识别：rc={r.returncode} {_identity(data)}")
        _no_secret(r, token)
        cbridge.unlink()
        _write_bridge(env, server.port, token, os.getpid())

        # ── 2) 桥不可达 / 死 PID / stale / conflict / holder 不符 / broker 离线 ──
        bpath.unlink()
        r, data = _run_doctor(env, cfg)
        expect(r.returncode == 1 and _identity(data)["status"] == "FAIL",
               f"桥缺失应 FAIL：rc={r.returncode} {_identity(data)}")
        _write_bridge(env, server.port, token, dead_pid())
        r, data = _run_doctor(env, cfg)
        expect(r.returncode == 1 and _identity(data)["status"] == "FAIL",
               f"死 PID 桥应 FAIL：rc={r.returncode} {_identity(data)}")
        dead_port = _free_port()
        _write_bridge(env, dead_port, token, os.getpid())
        r, data = _run_doctor(env, cfg)
        expect(r.returncode == 1 and _identity(data)["status"] == "FAIL",
               f"桥端口不可达应 FAIL：rc={r.returncode} {_identity(data)}")
        _write_bridge(env, server.port, token, os.getpid())

        for st in ("stale", "conflict", "pending"):
            server.lease_state = st
            r, data = _run_doctor(env, cfg)
            expect(r.returncode == 1 and _identity(data)["status"] == "FAIL",
                   f"leaseState={st} 应 FAIL：rc={r.returncode} "
                   f"{_identity(data)}")
        server.lease_state = "active"

        _seed_status(env, _AID, "cloud-deadbeef")
        r, data = _run_doctor(env, cfg)
        expect(r.returncode == 1 and _identity(data)["status"] == "FAIL",
               f"holder 不符应 FAIL：rc={r.returncode} {_identity(data)}")
        _seed_status(env, _AID, holder)

        # broker 离线（复制配置换死端口）
        dead_broker = env.tmp / "b49-dead-broker.toml"
        text = cfg.read_text(encoding="utf-8")
        changed = text.replace(f"port = {env.port}", f"port = {dead_port}", 1)
        expect(changed != text, "未找到 broker port 行以构造离线配置")
        dead_broker.write_text(changed, encoding="utf-8")
        r, data = _run_doctor(env, dead_broker)
        expect(r.returncode == 1 and _identity(data)["status"] == "FAIL",
               f"broker 离线应 FAIL：rc={r.returncode} {_identity(data)}")

        # ── 3) 2 组真红变异：跳 holder 校验 / 跳桥 active 校验均会误放行 ──
        if not skip_mutations():
            _seed_status(env, _AID, "cloud-deadbeef")
            r, data = _run_doctor(env, cfg)
            expect(r.returncode == 1 and _identity(data)["status"] == "FAIL",
                   f"holder 不符基线应 FAIL：rc={r.returncode} {_identity(data)}")
            _mutation_red(
                env, cfg, "M1-skip-holder",
                '        if holder == "cloud-" + lease_id[:8]:',
                '        if True:',
                setup=None)
            _seed_status(env, _AID, holder)

            server.lease_state = "stale"
            r, data = _run_doctor(env, cfg)
            expect(r.returncode == 1 and _identity(data)["status"] == "FAIL",
                   f"stale 基线应 FAIL：rc={r.returncode} {_identity(data)}")
            _mutation_red(
                env, cfg, "M2-skip-active",
                '        if not isinstance(info, dict) or info.get("leaseState") != "active":',
                '        if not isinstance(info, dict):',
                setup=None)
            server.lease_state = "active"

        # ── 4) 批50 D-4：通配符 `*-wake-cloud.json` 云端 bus_doctor 直判 ──
        fresh = {"online": True, "state": "online", "liveness": "fresh"}
        gone = {"online": False, "state": "offline", "liveness": "stale"}
        seat_ref, only_ref = f"{_AID}@{_NS}", f"cloudonly@{_NS}"
        token_c = secrets.token_hex(32)
        cloud = _CloudMCP(token_c, {seat_ref: fresh, only_ref: fresh})
        home = env.iso_home / ".mqtt-agent"
        cpath, cbridge = (home / "customfoo-wake-cloud.json",
                          home / "customfoo-wake-bridge.json")
        off_path = home / "offfoo-wake-cloud.json"
        try:
            bpath.unlink()                         # 先撤本地桥：只验云端配置
            _write_cloud(cpath, cloud.url, token_c,
                         {seat_ref: {"sessionId": "s1"}, only_ref: {"sessionId": "s2"}})
            # 入口①：无 -c ⇒ 逐席云端直判 PASS；port 复用云端 broker.connected
            r, data = _run_cli(env, [])
            ident = _identity(data)
            expect(r.returncode == 0 and ident["status"] == "PASS"
                   and "云端直判" in ident["detail"] and seat_ref in ident["detail"]
                   and only_ref in ident["detail"] and "本机桥" not in ident["detail"],
                   f"无 -c 云端直判异常：rc={r.returncode} {data}")
            expect(_row(data, "port")["status"] == "PASS"
                   and "broker.connected=True" in _row(data, "port")["detail"],
                   f"端口行未复用云端 broker：{data['checks']}")
            _no_secret(r, token_c, token)
            want_agents = [f"{_NS}/{_AID}", f"{_NS}/cloudonly"]
            expect(sorted(json.loads(c["body"])["params"]["arguments"]["agent"]
                           for c in cloud.calls) == sorted(want_agents),
                   f"云端直判应精确直发 <ns>/<seat> 各 1 次（零 seat@ns 重试噪声）：{cloud.calls}")
            call = cloud.calls[0]
            expect(call["path"] == "/prefix/mcp" and call["auth"] == "Bearer " + token_c
                   and "application/json" in call["ctype"] and "chunked" not in call["te"]
                   and json.loads(call["body"])["method"] == "tools/call"
                   and json.loads(call["body"])["params"]["name"] == "bus_doctor",
                   f"云端 bus_doctor 请求形状异常：{call}")
            # 入口②：-c <seat>@<ns> 与唯一短名——本地无 identities/*.toml 仍判活
            for argv in (["-c", only_ref], ["-c", "cloudonly"]):
                r, data = _run_cli(env, argv)
                expect(r.returncode == 0 and _identity(data)["status"] == "PASS"
                       and only_ref in _identity(data)["detail"]
                       and seat_ref not in _identity(data)["detail"],
                       f"无本地 TOML 云端直判异常（{argv}）：rc={r.returncode} {data}")
                _no_secret(r, token_c, token)
            # 本地库有同名坏 toml ⇒ 不吞原 rc2 指引、不静默改走云端（透传仅限
            # 「本地无同名落点」；b23「绝不静默取第一个」同族）
            broken = cfg.parent / "cloudonly.toml"
            broken.parent.mkdir(parents=True, exist_ok=True)
            broken.write_text("this is not = [valid toml\n", encoding="utf-8")
            r, data = _run_cli(env, ["-c", only_ref])
            broken.unlink()
            expect(r.returncode == 2 and data is None
                   and "同名但配置不可读" in (r.stderr or ""),
                   f"本地同名坏 toml 应维持 rc2 指引：rc={r.returncode} {data}")
            _no_secret(r, token_c, token)
            # SSE 单帧响应体兼容
            cloud.sse = True
            r, data = _run_cli(env, ["-c", only_ref])
            cloud.sse = False
            expect(r.returncode == 0 and _identity(data)["status"] == "PASS",
                   f"SSE 响应体解析失败：rc={r.returncode} {data}")
            # 云端离线 ⇒ FAIL rc1
            cloud.seats[only_ref] = gone
            r, data = _run_cli(env, ["-c", only_ref])
            expect(r.returncode == 1 and _identity(data)["status"] == "FAIL"
                   and "云端席位不可达" in _identity(data)["detail"],
                   f"云端离线应 FAIL：rc={r.returncode} {_identity(data)}")
            _no_secret(r, token_c, token)
            cloud.seats[only_ref] = fresh
            # 云端 broker 断链 ⇒ port FAIL（identity 仍 PASS）
            cloud.connected = False
            r, data = _run_cli(env, ["-c", only_ref])
            cloud.connected = True
            expect(r.returncode == 1 and _identity(data)["status"] == "PASS"
                   and _row(data, "port")["status"] == "FAIL"
                   and "broker.connected=False" in _row(data, "port")["detail"],
                   f"云端 broker 断链应 port FAIL：rc={r.returncode} {data['checks']}")
            # 本机桥辅助诊断：conflict / 进程已死
            server.lease_state = "conflict"
            _write_bridge_named(env, server.port, token, os.getpid(),
                                "customfoo-wake-bridge.json")
            r, data = _run_cli(env, [])
            expect(_identity(data)["status"] == "PASS"
                   and f"customfoo-wake-bridge.json：connected/{seat_ref}=conflict"
                   in _identity(data)["detail"],
                   f"本机桥 conflict 提示缺失：{_identity(data)}")
            _write_bridge_named(env, server.port, token, dead_pid(),
                                "customfoo-wake-bridge.json")
            r, data = _run_cli(env, [])
            expect(_identity(data)["status"] == "PASS"
                   and "customfoo-wake-bridge.json：进程已死" in _identity(data)["detail"],
                   f"本机桥死 PID 提示缺失：{_identity(data)}")
            _no_secret(r, token_c, token)
            cbridge.unlink()
            server.lease_state = "active"
            # 非 cloud 模式的云端配置不参与直判（席位未命中 ⇒ 维持 rc2）
            _write_cloud(off_path, cloud.url, token_c, {"offseat@nsx": {}}, mode="off")
            r, data = _run_cli(env, ["-c", "offseat@nsx"])
            expect(r.returncode == 2, f"off 模式云端配置不应被识别（应 rc2）：rc={r.returncode}")
            off_path.unlink()
            # 像路径/未命中/坏 .toml：维持原 rc2，不被云端透传吞掉
            for argv in (["-c", "nobody@nowhere"], ["-c", str(env.tmp / "missing.toml")]):
                r, data = _run_cli(env, argv)
                expect(r.returncode == 2 and data is None,
                       f"坏 -c 应 rc2 且无 JSON（{argv}）：rc={r.returncode} {data}")
                _no_secret(r, token_c, token)

            # ── 5) 多 env 根目录识别 + 总墙钟 deadline + 非 cloud/坏字段跳过 ──
            dirs = [env.tmp / f"b49-env-{i}" for i in range(4)]
            for d in dirs:
                d.mkdir(parents=True, exist_ok=True)
            probe = env.tmp / f"b49-envprobe-{uuid.uuid4().hex[:6]}.py"
            probe.write_text(_ENV_PROBE, encoding="utf-8")
            r = subprocess.run(
                [env.python, str(probe), str(APP_DIR), str(dirs[0]), str(dirs[1]),
                 str(dirs[2] / "xfoo-wake-bridge.json"), str(dirs[3])],
                capture_output=True, text=True, encoding="utf-8", errors="replace",
                cwd=str(HERE), env=_doctor_env(env), timeout=60)
            expect(r.returncode == 0, f"env 探针失败：rc={r.returncode} {r.stderr[-600:]}")
            view = json.loads((r.stdout or "").strip().splitlines()[-1])
            expect(view["names"] == ["abfoo-wake-cloud.json", "agyfoo-wake-cloud.json"],
                   f"多 env 根目录/模式/字段校验异常：{view['names']}")
            expect(view["bridges"] == [
                ["agentdfoo-wake-bridge.json", "mode=agentd（非 cloud，未探活）"],
                ["agyfoo-wake-bridge.json", "进程已死（pid=99999999）"],
                ["badfoo-wake-bridge.json", "桥文件字段非法"],
                ["xfoo-wake-bridge.json", "进程已死（pid=99999999）"]],
                f"通配符桥/显式路径诊断异常：{view['bridges']}")
            expect(view["status"] == "FAIL" and "Timeout" in view["detail"]
                   and "超出总墙钟预算" in view["detail"],
                   f"总墙钟 deadline 未生效：{view}")
            expect(view["port"][0] == "FAIL" and "broker 状态未知" in view["port"][1],
                   f"云端不可达时端口行应 FAIL：{view['port']}")
            expect(view["elapsed"] < 2.5, f"deadline 0.8s 未截断慢端点：{view['elapsed']}s")
            expect(view["leak"] is False and "c" * 64 not in (r.stdout or "") + (r.stderr or ""),
                   "env 探针输出泄露 token")

            # ── 6) 批50 新变异红锚：云端离线误放行 / 异常路径泄露 token ──
            if not skip_mutations():
                cloud.seats[only_ref] = gone
                r, data = _run_cli(env, ["-c", only_ref], code_dir=_mutant(
                    env, "M3-cloud-offline-passes",
                    '    if info.get("online") is True and info.get("liveness") == "fresh":',
                    "    if True:"))
                expect(r.returncode == 0 and _identity(data)["status"] == "PASS",
                       f"M3 变异未按预期误放行：rc={r.returncode} {_identity(data)}")
                cloud.seats[only_ref] = fresh
                cloud.delay = 2.2                # 单次 2s 超时 ⇒ 走异常分支
                r, data = _run_cli(env, ["-c", only_ref], code_dir=_mutant(
                    env, "M4-token-leak",
                    "    except (OSError, http.client.HTTPException, ValueError) as exc:\n"
                    "        return None, type(exc).__name__",
                    "    except (OSError, http.client.HTTPException, ValueError) as exc:\n"
                    '        return None, "E" + token'))
                cloud.delay = 0.0
                expect(token_c in (r.stdout or "") + (r.stderr or ""),
                       "M4 变异未泄露 token（零泄露检测失效）")
        finally:
            cloud.close()
            for p in (cpath, cbridge, off_path):
                if p.exists():
                    p.unlink()
            _write_bridge(env, server.port, token, os.getpid())
    finally:
        server.close()
    _mcp_common_probe(env)
    print("[b49-doctor-cloud-plugin] 云端单插件 PASS/桥缺失/死PID/stale/conflict/"
          "holder 不符/broker 离线 FAIL + 零写盘 + MCP 内核精简/严格 bool + M1/M2 真红变异 + "
          "批50 通配符零硬编码/云端 bus_doctor 直判（无 -c 与无 TOML -c）/多 env 根/"
          "deadline/零泄露 + M3/M4 真红变异 全绿")


run = case_b49_doctor_cloud_plugin


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B49_DOC_PORT", "18941")), sys.executable)
    _env.start_broker()
    try:
        case_b49_doctor_cloud_plugin(_env)
        print("[b49-doctor-cloud-plugin] PASS")
    finally:
        _env.cleanup()
