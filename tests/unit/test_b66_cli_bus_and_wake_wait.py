"""批66 T2 单测：CLI 旧令退役拦截 + `agentc bus` 薄 /mcp 代理 + `agentc wake wait` SSE。

运行：pytest tests/unit/test_b66_cli_bus_and_wake_wait.py
全部网络用 `127.0.0.1` 临时端口 mock server，HOME/USERPROFILE 隔离到 tmp_path，绝不触达真实云端。
"""
from __future__ import annotations
import argparse
import ast
import contextlib
import http.server
import io
import json
import os
import re
import subprocess
import sys
import threading
import time
from collections import OrderedDict
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
import pytest
REPO_ROOT = Path(__file__).resolve().parents[2]; CODE_DIR = REPO_ROOT / "code"
if str(CODE_DIR) not in sys.path: sys.path.insert(0, str(CODE_DIR))
import agentc  # noqa: E402
import agentc_cmds_bus as bus_mod  # noqa: E402
import agentc_wake_wait as ww_mod  # noqa: E402
import confsel_bundle as cb_mod  # noqa: E402
TOKEN = "a" * 64; RETIRED_6 = ("send", "reply", "inbox", "peers", "outbox", "group")
EXPECT_10 = {"register", "unregister", "prune", "bundle-check", "sync", "reconcile", "doctor", "env", "wake", "bus" }
@pytest.fixture(autouse=True)
def _isolated_home(tmp_path, monkeypatch):
    monkeypatch.setenv("USERPROFILE", str(tmp_path)); monkeypatch.setenv("HOME", str(tmp_path))
    for k in ("ANTIGRAVITY_WAKE_HOME", "GEMINI_WAKE_HOME"): monkeypatch.delenv(k, raising=False)
    return tmp_path
def _run_agentc(argv, home, stdin_text="", timeout=15.0):
    env = dict(os.environ, USERPROFILE=str(home), HOME=str(home), PYTHONIOENCODING="utf-8")
    for k in ("ANTIGRAVITY_WAKE_HOME", "GEMINI_WAKE_HOME"): env.pop(k, None)
    return subprocess.run(
        [sys.executable, str(CODE_DIR / "agentc.py"), *argv], cwd=str(REPO_ROOT), env=env,
        input=stdin_text, capture_output=True, text=True, encoding="utf-8", timeout=timeout)

# ───────────────────────────────── R-3：物理删除/函数摘除/doctor/6 旧令拦截
def test_five_files_deleted_and_functions_pruned():
    for fn in ("agentc_cmds_send.py", "agentc_cmds_reply.py", "agentc_cmds_inbox.py",
               "agentc_cmds_group.py", "agentc_crossns.py"):
        assert not (CODE_DIR / fn).exists(), fn
        assert f"code/{fn}" not in cb_mod.BUNDLE_MANIFEST.values(), fn
    import agentc_cmds_peers as peers_mod
    import agentc_cmds_ops as ops_mod
    assert callable(peers_mod.do_self_check) and callable(peers_mod.cmd_reconcile)
    assert not hasattr(peers_mod, "cmd_peers") and not hasattr(peers_mod, "cmd_peers_local")
    assert all(callable(getattr(ops_mod, n)) for n in ("cmd_prune", "cmd_bundle_check", "cmd_bundle_sync"))
    assert not hasattr(ops_mod, "cmd_outbox") and not hasattr(ops_mod, "cmd_settle")
    assert not any(getattr(n, "module", None) == "common_store" or any(a.name.split(".")[0] == "common_store" for a in getattr(n, "names", [])) for n in ast.walk(ast.parse((CODE_DIR / "agentc_cmds_ops.py").read_text(encoding="utf-8"))))

def test_webui_mcp_helpers_inlined_since_arg():
    assert not any(getattr(n, "module", None) == "agentc_cmds_inbox" or any(a.name.split(".")[0] == "agentc_cmds_inbox" for a in getattr(n, "names", [])) for n in ast.walk(ast.parse((CODE_DIR / "webui_mcp_helpers.py").read_text(encoding="utf-8"))))
    import webui_mcp_helpers as h
    dt = h._parse_since_arg("2026-12-03T02:00:00Z")
    assert dt.year == 2026 and dt.utcoffset().total_seconds() == 0
    assert h._parse_since_arg("2026-12-03") == h._parse_since_arg("2026-12-03 00:00")
    assert h._parse_since_arg("2026-12-03T10:00:00+08:00") == dt
    with pytest.raises(ValueError): h._parse_since_arg("2026-13-40")

def test_doctor_no_inbox_db_dependency(tmp_path):
    _dt = ast.parse((CODE_DIR / "agentc_cmds_doctor.py").read_text(encoding="utf-8"))
    assert not any((isinstance(n, ast.Constant) and isinstance(n.value, str) and ("inbox" in n.value.lower() or "sqlite3" in n.value.lower())) or (isinstance(n, ast.Name) and ("inbox" in n.id.lower() or "sqlite3" in n.id.lower())) or (isinstance(n, ast.Import) and any("sqlite3" in a.name for a in n.names)) or (isinstance(n, ast.ImportFrom) and "sqlite3" in (n.module or "")) for n in ast.walk(_dt))
    import agentc_cmds_doctor as doc
    data_dir = tmp_path / "d"; data_dir.mkdir()
    fake_cfg = SimpleNamespace(data_dir=data_dir)  # 无 inbox_db 属性
    assert doc._check_wake(fake_cfg)[0] == "PASS"
    stale = data_dir / "wake-1234567890000-deadbeef.json"
    stale.write_text("{}", encoding="utf-8"); st, _m, code, extra = doc._check_wake(fake_cfg)
    assert st == "WARN" and code == "wake-residue" and extra["stale_count"] == 1
    stale.unlink(); now_ms = int(time.time() * 1000); state = data_dir / "wake-state.json"
    state.write_text(json.dumps({"version": 1, "updated_ms": now_ms, "msg_ids": ["a" * 32, "b" * 32] }), encoding="utf-8")
    res_fresh = doc._check_wake(fake_cfg)
    assert res_fresh[0] == "PASS" and "2 条" in res_fresh[1], res_fresh
    state.write_text(json.dumps({"version": 1, "updated_ms": now_ms - 700_000, "msg_ids": ["a" * 32] }), encoding="utf-8")
    st, msg, code, _e = doc._check_wake(fake_cfg)
    assert st == "WARN" and code == "wake-queued-stale" and "agentc bus brief" in msg
    r = _run_agentc(["doctor", "--json"], tmp_path)
    assert r.returncode in (0, 1) and "checks" in json.loads(r.stdout)
    assert "agentc inbox" not in r.stdout and not (tmp_path / "inbox.db").exists()
@pytest.mark.parametrize("cmd", list(RETIRED_6))
@pytest.mark.parametrize("style", ["bare", "lead_c", "trail_c", "lead_broker", "eq_config", "lead_long_cfg"])
def test_retired_commands_exit2_with_migration_hint(cmd, style, tmp_path):
    args = {"bare": [cmd, "foo"], "lead_c": ["-c", "some.toml", cmd, "foo"],
            "trail_c": [cmd, "foo", "-c", "some.toml"], "eq_config": ["--config=some.toml", cmd],
            "lead_broker": ["--port", "1883", "-b", "127.0.0.1", cmd, "foo"],
            "lead_long_cfg": ["--config", "some.toml", "--port", "1883", cmd, "foo"]}[style]
    r = _run_agentc(args, tmp_path)
    assert r.returncode == 2, (cmd, style, r.returncode, r.stderr)
    assert ("agentc bus" in r.stderr or "agentc wake wait" in r.stderr)
    assert "已于 v2.1.0 退役" in r.stderr and "迁移" in r.stderr
    assert "-c 是全局参数" not in r.stderr and r.stdout == ""

def test_outbox_settle_retired_and_known_commands_exact(tmp_path):
    r = _run_agentc(["outbox", "settle", "a" * 8, "--evidence", "x"], tmp_path)
    assert r.returncode == 2 and "agentc bus" in r.stderr
    assert agentc._known_command_names() == EXPECT_10
    for act in agentc._build_parser()._actions:
        if isinstance(act, argparse._SubParsersAction):
            assert set(act.choices) == EXPECT_10 and not (set(act.choices) & set(RETIRED_6))
    assert all(not hasattr(agentc, t) for t in ("_cmd_mcp_retired", "_cmd_request_retired", "cmd_pull", "cmd_repull", "cmd_daemon"))

# ───────────────────────────────── HTTP mock 基座（127.0.0.1 临时端口）
def _err(code, status=400):
    return status, {}, {"ok": False, "error": {"code": code}}
class _Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass
    def do_POST(self):
        self._handle()
    def _send(self, status, obj, extra=None):
        raw = obj if isinstance(obj, bytes) else json.dumps(obj, ensure_ascii=False).encode("utf-8"); self.send_response(status)
        for k, v in (extra or {}).items(): self.send_header(k, v)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw))); self.end_headers()
        try:
            self.wfile.write(raw)
        except OSError:
            pass
    def _handle(self):
        srv = self.server; length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""; parsed = urlsplit(self.path)
        rec = {"method": self.command, "path": self.path, "raw_path": parsed.path,
               "query": parse_qs(parsed.query), "headers": dict(self.headers.items()),
               "all_cl": list(self.headers.get_all("Content-Length") or []), "raw": raw}
        try:
            rec["json"] = json.loads(raw.decode("utf-8")) if raw else None
        except ValueError:
            rec["json"] = None
        out = srv.handle_request(rec)
        if out is not None:
            status, extra, body = out
            raw_out = (json.dumps(body, ensure_ascii=False).encode("utf-8") if isinstance(body, (dict, list))
                       else body.encode("utf-8") if isinstance(body, str) else body or b"")
            self._send(status, raw_out, extra)
@contextmanager
def _mcp_server(responder):
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler); srv.daemon_threads, srv.block_on_close = True, False
    srv.records = []; srv.handle_request = lambda rec: (srv.records.append(rec), responder(rec))[1]
    t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True); t.start()
    try:
        yield srv, f"http://127.0.0.1:{srv.server_port}"
    finally:
        srv.shutdown(); srv.server_close(); t.join(timeout=2.0)

# ───────────────────────────────── R-3：agentc bus 薄 HTTPS /mcp 代理
def _rpc_ok(payload, sc=None, is_error=False):
    sc = sc if sc is not None else {"ok": True, "pong": True}
    return 200, {"Content-Type": "application/json"}, {
        "jsonrpc": "2.0", "id": payload.get("id", 1),
        "result": {"structuredContent": sc,
                   "content": [{"type": "text", "text": json.dumps(sc, ensure_ascii=False)}],
                   "isError": is_error}}
def _parse_bus(argv):
    p = argparse.ArgumentParser(prog="agentc")
    bus_mod.add_bus_parser(p.add_subparsers(dest="cmd", required=True).add_parser("bus"))
    return p.parse_args(["bus", *argv])
def _call_bus(ns, home, out=None, err=None, stdin=None):
    out, err = out if out is not None else io.StringIO(), err if err is not None else io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = bus_mod.cmd_bus(ns, home=home, stdin=stdin if stdin is not None else io.StringIO(TOKEN + "\n"))
    return rc, out.getvalue(), err.getvalue()

def test_bus_four_ops_wire_contract_headers_and_path(tmp_path):
    def responder(rec):
        p = rec["json"]; name = p["params"]["name"]
        return _rpc_ok(p, {"ok": True, "tool": name, "got_agent": p["params"]["arguments"].get("agent")})
    with _mcp_server(responder) as (srv, url):
        base_url = url + "/mqtt-agent/"  # 带基路径+尾斜杠 → /mqtt-agent/mcp，绝不 /mcp/mcp
        cases = [(["send", "--to", "mqtt-agent/bob", "正文"], "bus_send"),
                 (["brief", "--limit", "5"], "bus_brief"),
                 (["query", "group", "--room", "r1", "--msg-id", "b" * 32], "bus_query"),
                 (["doctor"], "bus_doctor")]
        for sub_args, expect_tool in cases:
            ns = _parse_bus(sub_args + ["--url", base_url, "--token-stdin", "--agent", "mqtt-agent/alice", "--json" ])
            rc, out, err = _call_bus(ns, tmp_path)
            assert rc == 0, (sub_args, out, err)
            payload = json.loads(out)
            assert payload["ok"] and payload["tool"] == expect_tool and payload["got_agent"] == "mqtt-agent/alice"
        for rec, (sub_args, expect_tool) in zip(srv.records, cases):
            assert rec["raw_path"] == "/mqtt-agent/mcp" and "/mcp/mcp" not in rec["raw_path"]
            assert rec["method"] == "POST" and rec["json"]["method"] == "tools/call"
            assert rec["json"]["params"]["name"] == expect_tool
            hdr_low = {k.lower(): v for k, v in rec["headers"].items()}
            assert "origin" not in hdr_low and hdr_low["authorization"] == f"Bearer {TOKEN}"
            assert hdr_low["content-type"].startswith("application/json")
            assert "application/json" in hdr_low["accept"]
            assert len(rec["all_cl"]) == 1 and int(rec["all_cl"][0]) == len(rec["raw"])
            assert "transfer-encoding" not in hdr_low
        qargs = srv.records[2]["json"]["params"]["arguments"]
        assert qargs == {"agent": "mqtt-agent/alice", "scope": "group", "room": "r1", "msg_id": "b" * 32}
        assert srv.records[1]["json"]["params"]["arguments"] == {"agent": "mqtt-agent/alice", "limit": 5}
    assert not (tmp_path / "inbox.db").exists()

def test_bus_url_normalization_no_mcp_double():
    assert bus_mod.normalize_mcp_url("https://h.example/a/b/") == "https://h.example/a/b/mcp"
    assert bus_mod.normalize_mcp_url("https://h.example/a/mcp/") == "https://h.example/a/mcp"
    assert bus_mod.normalize_mcp_url("https://h.example/mcp/mcp") == "https://h.example/mcp"
    for bad in ("ftp://h/x", "https://user:pw@h/x", "notaurl"):
        with pytest.raises(bus_mod.BusParamError): bus_mod.normalize_mcp_url(bad)

def test_bus_config_single_seat_auto_agent_and_stdin_override(tmp_path):
    def responder(rec):
        return _rpc_ok(rec["json"], {"ok": True, "agent": rec["json"]["params"]["arguments"]["agent"]})
    with _mcp_server(responder) as (srv, url):
        cfg_dir = tmp_path / ".mqtt-agent"; cfg_dir.mkdir()
        (cfg_dir / "zcode-wake-cloud.json").write_text(json.dumps({
            "version": 1, "url": url, "token": "1" * 64,
            "seats": {"carol@mqtt-agent": {"sessionId": "s1"}}}), encoding="utf-8")
        r = _run_agentc(["bus", "brief", "--json"], tmp_path)
        assert r.returncode == 0 and json.loads(r.stdout)["agent"] == "mqtt-agent/carol", r.stderr
        r2 = _run_agentc(["bus", "--token-stdin", "query", "seats", "--peer-ns", "*", "--json"],
                         tmp_path, stdin_text="1" * 64 + "\n")
        assert r2.returncode == 0 and json.loads(r2.stdout)["ok"]
        assert srv.records[-1]["json"]["params"]["arguments"]["agent"] == "mqtt-agent/carol"
        assert "1" * 64 not in r2.stderr
@pytest.mark.parametrize("seats", [{}, {"a@ns1": {}, "b@ns2": {}}])
def test_bus_multi_or_zero_seats_without_agent_exit2_no_http(tmp_path, seats):
    with _mcp_server(lambda rec: _rpc_ok(rec["json"])) as (srv, url):
        cfg_dir = tmp_path / ".mqtt-agent"; cfg_dir.mkdir(exist_ok=True)
        (cfg_dir / "zcode-wake-cloud.json").write_text(
            json.dumps({"url": url, "token": TOKEN, "seats": seats}), encoding="utf-8")
        rc, _o, err = _call_bus(_parse_bus(["brief"]), tmp_path)
        assert rc == 2 and srv.records == [] and "--agent" in err
        rc2, _o, _e = _call_bus(_parse_bus(["brief", "--agent", "alice@mqtt-agent"]), tmp_path)
        assert rc2 == 2 and srv.records == []

def test_bus_redaction_redirect_and_local_conflicts(tmp_path):
    other64 = "f" * 64
    with _mcp_server(lambda rec: (500, {}, {"ok": False, "error": {
            "code": "internal", "message": f"bad {TOKEN} and {other64}"}})) as (srv, url):
        rc, out, err = _call_bus(_parse_bus(["brief", "--url", url, "--token-stdin", "--agent", "ns/alice"]), tmp_path)
        assert rc != 0 and TOKEN not in out + err and other64 not in out + err and "[REDACTED]" in out + err
    with _mcp_server(lambda rec: (200, {}, {"ok": True})) as (dst, dst_url):
        with _mcp_server(lambda rec: (302, {"Location": dst_url + "/mcp"}, b"")) as (src, src_url):
            rc, _o, _e = _call_bus(_parse_bus(["brief", "--url", src_url, "--token-stdin", "--agent", "ns/alice"]), tmp_path)
            assert rc != 0 and len(src.records) == 1 and dst.records == []
    with _mcp_server(lambda rec: _rpc_ok(rec["json"])) as (srv, url):
        for argv in (["send", "--to", "ns/a", "--room", "r", "hi"],
                     ["send", "hi"], ["send", "--to", "ns/a", "--body", "x", "y"]):
            rc, _o, _e = _call_bus(_parse_bus(argv + ["--url", url, "--token-stdin", "--agent", "ns/a"]), tmp_path)
            assert rc == 2
        assert srv.records == []

def test_bus_posix_permission_guard_unit():
    p = Path("zcode-wake-cloud.json")
    bus_mod._mode_guard(0o600, p, is_posix=True); bus_mod._mode_guard(0o644, p, is_posix=False)
    with pytest.raises(bus_mod.BusParamError): bus_mod._mode_guard(0o644, p, is_posix=True)

# ───────────────────────────────── 仿真 WakeHub（真实 TTL 回收/ack 标读语义/SSE/backlog）
def _sse(event: str, data: dict) -> bytes:
    return (f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n").encode("utf-8")
class _WakeSim:
    def __init__(self, *, ttl_s=120.0, hb_s=30.0, omit_hb=False):
        self.ttl_s, self.hb_s, self.omit_hb = ttl_s, hb_s, omit_hb
        self.epoch, self.seq = "deadbeef", 0; self.lock = threading.Condition()
        self.leases: dict[str, dict] = {}; self.buffers: dict[str, list] = {}
        self.lost_events: dict[str, list] = {}; self.mcp_read: set[str] = set()
        self.lease_bodies: list[tuple[float, dict]] = []; self.lease_status_log: list[int] = []
        self.ack_bodies: list[dict] = []; self.offline_bodies: list[dict] = []
        self.backlog_queries: list[dict] = []; self.stream_headers: list[dict] = []
        self.all_headers: list[dict] = []; self.expired_leases: set[str] = set()
        self.backlog_items: list[dict] = []; self.timers: list[threading.Timer] = []
        self.closed = False; self.pre_occupied = False; self.hook_lease = self.on_lease = None; self.lease_attempts = 0
        self.force_resync = self.close_first_stream = False; threading.Thread(target=self._reap_loop, daemon=True).start()
    def close(self):
        self.closed = True
        with self.lock:
            self.leases.clear(); self.lock.notify_all()
        for t in self.timers: t.cancel()
    def schedule(self, delay_s: float, event_name: str, data: dict):
        t = threading.Timer(delay_s, self.push_event, args=(event_name, data)); t.daemon = True
        t.start(); self.timers.append(t)
    def push_event(self, event_name: str, data: dict):
        with self.lock:
            self.seq += 1
            for lid in list(self.leases):
                d = {"v": 1, "kind": event_name, "ns": "mqtt-agent", "seat": "alice",
                     "from": "bob", **data, "event_id": f"{self.epoch}-{self.seq}"}
                self.buffers.setdefault(lid, []).append((self.seq, event_name, d))
            self.lock.notify_all()
    def push_lost(self, reason: str):
        with self.lock:
            for lid in list(self.leases):
                self.lost_events.setdefault(lid, []).append({"v": 1, "reason": reason, "seat": "alice@mqtt-agent"})
            self.lock.notify_all()
    def _reap_loop(self):
        while not self.closed:
            now = time.monotonic()
            with self.lock:
                for lid, st in list(self.leases.items()):
                    if now - st["last_seen"] > self.ttl_s:
                        self.leases.pop(lid, None); self.expired_leases.add(lid)
                        self.lost_events.setdefault(lid, []).append({"v": 1, "reason": "expired", "seat": "*"})
                self.lock.notify_all()
            with self.lock:
                self.lock.wait(0.05)
    def _on_lease(self, body: dict):
        self.lease_attempts += 1; self.lease_bodies.append((time.monotonic(), body))
        if self.hook_lease is not None:
            custom = self.hook_lease(body, self.lease_attempts)
            if custom is not None:
                self.lease_status_log.append(custom[0])
                return custom
        seats = []
        for item in body.get("seats") or []:
            s, ns = item.split("@", 1) if isinstance(item, str) else (item["id"], item["ns"]); seats.append((ns, s))
        if self.pre_occupied and not body.get("force"):
            self.lease_status_log.append(409)
            return 409, {}, {"ok": False, "error": {"code": "lease_conflict", "message": "occupied",
                                                   "retryable": True, "hint": "occupied",
                                                   "details": {"retry_after_ms": 500}}}
        lid = str(body.get("lease_id") or "")
        if not re.fullmatch(r"[0-9a-f]{32}", lid): return _err("bad_lease_id")
        is_new = lid not in self.leases; self.leases[lid] = {"seats": seats, "last_seen": time.monotonic()}
        self.buffers.setdefault(lid, []); self.lease_status_log.append(200)
        resp = {"ok": True, "v": 1, "lease_id": lid, "epoch": self.epoch, "ttl_s": self.ttl_s,
                "last_event_id": f"{self.epoch}-{self.seq}", "seats": [{"ns": ns, "id": s, "state": "active"} for ns, s in seats]}
        if not self.omit_hb: resp["heartbeat_s"] = self.hb_s
        if is_new and self.on_lease:
            cb, self.on_lease = self.on_lease, None; cb()
        return 200, {}, resp
    def handle(self, rec):
        hdrs = {k.lower(): v for k, v in rec["headers"].items()}
        self.all_headers.append(hdrs); path, method = rec["raw_path"], rec["method"]
        if hdrs.get("origin"): return _err("forbidden_origin", 403)
        if hdrs.get("authorization") != f"Bearer {TOKEN}": return _err("unauthorized", 401)
        with self.lock:
            if path == "/mcp/wake/lease" and method == "POST":
                return self._on_lease(rec["json"] or {})
            if path == "/mcp/wake/ack" and method == "POST":
                return self._on_ack(rec["json"] or {})
            if path == "/mcp/wake/offline" and method == "POST":
                return self._on_offline(rec["json"] or {})
            if path.startswith("/mcp/wake/backlog") and method == "GET":
                return self._on_backlog(rec["query"])
        return _err("not_found", 404)
    def _on_ack(self, body: dict):
        lid = str(body.get("lease_id") or "")
        if lid not in self.leases: return _err("unknown_lease", 404)
        if body.get("delivery") not in ("direct", "queued"): return _err("bad_delivery")
        if body.get("kind") not in ("message", "group_message"): return _err("bad_kind")
        if not re.fullmatch(r"[0-9a-f]{32}", str(body.get("msg_id") or "")):
            return _err("bad_msg_id")
        self.ack_bodies.append(dict(body))
        if body["kind"] == "group_message":
            return 200, {}, {"ok": True, "acked": False, "reason": "group_no_ack"}
        if body["delivery"] == "direct":  # 忠实复现服务端 settle_ack：direct 才写 mcp_read
            self.mcp_read.add(body["msg_id"])
        return 200, {}, {"ok": True, "acked": True}
    def _on_offline(self, body: dict):
        lid = str(body.get("lease_id") or ""); self.offline_bodies.append(dict(body))
        if lid not in self.leases: return _err("unknown_lease", 404)
        self.leases.pop(lid, None); self.lock.notify_all()
        return 200, {}, {"ok": True, "released": True}
    def _on_backlog(self, query: dict):
        lid = (query.get("lease_id") or [""])[0]; self.backlog_queries.append(dict(query))
        if lid not in self.leases: return _err("unknown_lease", 404)
        offset = int((query.get("cursor") or ["0"])[0] or 0); limit = int((query.get("limit") or ["50"])[0])
        if not 1 <= limit <= 50: return _err("bad_limit")
        page = self.backlog_items[offset:offset + limit]; more = offset + limit < len(self.backlog_items)
        return 200, {}, {"ok": True, "items": page, "has_more": more,
                         "next_cursor": str(offset + limit) if more else None,
                         "last_event_id": f"{self.epoch}-{self.seq}"}
class _StreamHandler(_Handler):
    def do_GET(self):
        parsed = urlsplit(self.path)
        if parsed.path != "/mcp/wake/stream":
            self._handle()
            return
        sim: _WakeSim = self.server.sim
        lid = (parse_qs(parsed.query).get("lease_id") or [""])[0]; hdrs = {k.lower(): v for k, v in self.headers.items()}
        sim.all_headers.append(hdrs); sim.stream_headers.append(hdrs)
        if hdrs.get("origin") or hdrs.get("authorization") != f"Bearer {TOKEN}":
            self._send(401, {"ok": False, "error": {"code": "unauthorized"}})
            return
        with sim.lock:
            if lid not in sim.leases:
                self._send(404, {"ok": False, "error": {"code": "unknown_lease"}})
                return
            last_eid = self.headers.get("Last-Event-ID") or ""; ep, sep, seq_s = last_eid.rpartition("-")
            if last_eid and sep and ep == sim.epoch and seq_s.isdigit():
                last_seq = int(seq_s); resync = not (0 <= last_seq <= sim.seq)
            else:
                last_seq, resync = sim.seq, bool(last_eid)
            if sim.force_resync:
                sim.force_resync = False; resync, last_seq = True, 0
            replay = [(seq, ev, d) for (seq, ev, d) in sim.buffers.get(lid, []) if seq > 0 and seq > last_seq]
        self.send_response(200)
        for k, v in (("Content-Type", "text/event-stream"), ("Cache-Control", "no-store"), ("X-Accel-Buffering", "no")):
            self.send_header(k, v)
        self.end_headers(); self.close_connection = True
        is_first, cursor = sim.close_first_stream, last_seq; sim.close_first_stream = False
        try:
            self.wfile.write(_sse("ready", {"v": 1, "epoch": sim.epoch, "lease_id": lid,
                                           "resync_required": resync, "seats": []}))
            for _seq, ev, d in replay: self.wfile.write(_sse(ev, d))
            self.wfile.flush(); last_ping = time.monotonic()
            if is_first:
                return
            while not sim.closed:
                with sim.lock:
                    alive = lid in sim.leases; lost = sim.lost_events.pop(lid, [])
                    fresh = [r for r in sim.buffers.get(lid, []) if r[0] > cursor] if alive else []
                    for d in lost: self.wfile.write(_sse("lease_lost", d))
                    for seq, ev, d in fresh:
                        self.wfile.write(_sse(ev, d)); cursor = max(cursor, seq)
                    if lost or fresh: self.wfile.flush()
                    if not alive:
                        return
                    if not (lost or fresh): sim.lock.wait(0.03)
                if time.monotonic() - last_ping >= 0.15:
                    self.wfile.write(b": ping\n\n"); self.wfile.flush(); last_ping = time.monotonic()
        except OSError:
            return
    def do_POST(self):
        self._handle()
@contextmanager
def _wake_server(sim: _WakeSim):
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _StreamHandler)
    srv.daemon_threads, srv.block_on_close = True, False; srv.sim = sim; srv.handle_request = sim.handle
    t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True); t.start()
    try:
        sim.base_url = f"http://127.0.0.1:{srv.server_port}"; yield sim
    finally:
        sim.close(); srv.shutdown(); srv.server_close(); t.join(timeout=2.0)
def _wake_args(url, seat="mqtt-agent/alice", timeout=3.0, extra=None):
    argv = ["wake", "wait", "--url", url, "--token-stdin", "--timeout", str(timeout)]
    if seat is not None: argv += ["--seat", seat]
    return agentc._build_parser().parse_args(argv + list(extra or []))
def _run_ww(args, out=None, err=None, stdin=None):
    out, err = out if out is not None else io.StringIO(), err if err is not None else io.StringIO()
    rc = ww_mod.cmd_wake_wait(args, stdin=stdin if stdin is not None else io.StringIO(TOKEN + "\n"), output=out, error_out=err )
    return rc, out.getvalue(), err.getvalue()

# ───────────────────────────────── R-4：agentc wake wait 契约
def test_wake_wait_happy_json_prompt_only_queued_ack_and_real_settle_check(monkeypatch, tmp_path):
    mid, body_marker = "1" * 32, "RAW_BODY_" * 6000; sim = _WakeSim()
    with _wake_server(sim) as s:
        s.on_lease = lambda: s.schedule(0.1, "message", {"msg_id": mid, "prompt": "PING_OK_PROMPT", "body": body_marker})
        t0 = time.monotonic(); rc, out, err = _run_ww(_wake_args(s.base_url, extra=["--json"]))
        assert rc == 0 and time.monotonic() - t0 < 5.0, (rc, out, err)
        data = json.loads(out)
        assert set(data) == {"ok", "timed_out", "events"} and data["ok"] and not data["timed_out"]
        assert len(data["events"]) == 1
        ev = data["events"][0]
        assert set(ev) == {"msg_id", "kind", "ns", "seat", "from", "prompt"}
        assert ev["msg_id"] == mid and ev["prompt"] == "PING_OK_PROMPT" and "RAW_BODY_" not in out
        assert s.mcp_read == set() and len(s.ack_bodies) == 1
        ack = s.ack_bodies[0]
        assert ack["delivery"] == "queued" and ack["seat"] == "alice@mqtt-agent" and ack["msg_id"] == mid
        assert len(s.offline_bodies) == 1 and s.leases == {} and s.offline_bodies[0]["lease_id"] == ack["lease_id"]
        assert re.fullmatch(r"[0-9a-f]{32}", ack["lease_id"]) and s.lease_bodies[0][1]["force"] is False
        assert all("origin" not in h for h in s.all_headers)
    # 对照真实服务端 settle_ack + 真实 Archive：queued 不标读不推 read_sync，direct 标读并推 read_sync
    import webui_wake_silent as silent
    import webui_wake_read_sync as rs_mod
    from webui_archive import Archive
    arch = Archive(tmp_path / "b66-settle-check.db")
    try:
        arch.add_message({"id": mid, "from": "bob", "to": "alice", "body": "b", "kind": "notice",
                          "ts": "2026-12-30T12:00:00+08:00"}, ns="ns", topic="ns/t", direction="inbox")
        emitted = []
        monkeypatch.setattr(rs_mod, "emit_read_sync", lambda *a, **kw: emitted.append(a) or len(a[-1]))
        hub_a = SimpleNamespace(_lock=threading.RLock(), _queued_acked=OrderedDict(), hub=None)
        gw_a = SimpleNamespace(archive=arch, wake=None, hub=None)
        n_unread = lambda: len(arch.mcp_unread_private("ns", "alice", since_ts="", limit=10)[0])  # noqa: E731
        assert n_unread() == 1
        silent.settle_ack(hub_a, gw_a, "l1", "ns", "alice", mid, [], "queued")
        assert n_unread() == 1 and emitted == []
        silent.settle_ack(hub_a, gw_a, "l1", "ns", "alice", mid, [], "direct")
        assert n_unread() == 0 and len(emitted) == 1 and mid in repr(emitted), (n_unread(), emitted)
    finally:
        arch.close()

def test_wake_wait_plain_stdout_and_subprocess_e2e(tmp_path):
    sim = _WakeSim()
    with _wake_server(sim) as s:
        s.on_lease = lambda: s.schedule(0.1, "message", {"msg_id": "2" * 32, "prompt": "ONLY_THIS_PROMPT", "body": "SECRET_RAW"})
        rc, out, _err = _run_ww(_wake_args(s.base_url, "alice@mqtt-agent"))
        assert rc == 0 and out == "ONLY_THIS_PROMPT\n" and s.mcp_read == set() and s.leases == {}
    sim2 = _WakeSim()
    with _wake_server(sim2) as s2:
        sim2.on_lease = lambda: sim2.schedule(0.2, "message", {"msg_id": "3" * 32, "prompt": "SUBPROCESS_WAKE_OK"})
        r = _run_agentc(["wake", "wait", "--url", s2.base_url, "--token-stdin", "--seat", "mqtt-agent/alice",
                         "--timeout", "5", "--json"], tmp_path, stdin_text=TOKEN + "\n")
        assert r.returncode == 0, (r.stdout, r.stderr)
        assert json.loads(r.stdout)["events"][0]["prompt"] == "SUBPROCESS_WAKE_OK"
        assert s2.mcp_read == set() and s2.leases == {}
@pytest.mark.parametrize("hb_s,omit_hb", [(30.0, False), (30.0, True), (0.5, False)])
def test_wake_wait_short_ttl_renew_survives_past_initial_ttl(hb_s, omit_hb):
    sim = _WakeSim(ttl_s=1.4, hb_s=hb_s, omit_hb=omit_hb)
    with _wake_server(sim) as s:
        s.on_lease = lambda: s.schedule(2.4, "message", {"msg_id": "4" * 32, "prompt": "AFTER_TTL_STILL_ALIVE"})
        rc, out, err = _run_ww(_wake_args(s.base_url, timeout=5.0, extra=["--json"]))
        assert rc == 0 and s.expired_leases == set(), (rc, out, err, s.expired_leases)
        lid = s.lease_bodies[0][1]["lease_id"]; same = [b for _t, b in s.lease_bodies if b["lease_id"] == lid]
        assert len(same) >= 3 and all(b["force"] is False and b["seats"] == ["alice@mqtt-agent"] for b in same)
        assert s.mcp_read == set() and s.leases == {}

def test_wake_wait_renew_never_force_even_when_initial_force():
    sim = _WakeSim(ttl_s=1.4, hb_s=0.5)
    with _wake_server(sim) as s:
        s.on_lease = lambda: s.schedule(1.8, "message", {"msg_id": "5" * 32, "prompt": "FORCE_ONLY_INIT"})
        rc, _out, err = _run_ww(_wake_args(s.base_url, timeout=4.0, extra=["--force"]))
        assert rc == 0 and s.lease_bodies[0][1]["force"] is True, (rc, err)
        assert all(b["force"] is False for _t, b in s.lease_bodies[1:])

def test_wake_wait_409_conflict_exit5_no_theft():
    sim = _WakeSim(); sim.pre_occupied = True
    with _wake_server(sim) as s:
        t0 = time.monotonic(); rc, out, err = _run_ww(_wake_args(s.base_url, extra=["--json"]))
        assert rc == 5 and time.monotonic() - t0 < 5.0, (rc, out, err)
        assert s.lease_bodies and all(b["force"] is False for _t, b in s.lease_bodies)
        assert s.offline_bodies == [] and s.stream_headers == [] and s.ack_bodies == []

def test_wake_wait_holder_overwritten_no_regrab_exit5():
    sim = _WakeSim()
    with _wake_server(sim) as s:
        t = threading.Timer(0.3, s.push_lost, args=("holder_overwritten",))
        t.daemon = True; t.start(); t0 = time.monotonic(); rc, out, err = _run_ww(_wake_args(s.base_url, extra=["--json"]))
        assert rc == 5 and time.monotonic() - t0 < 4.0, (rc, out, err)
        assert len(s.lease_bodies) == 1, len(s.lease_bodies)

def test_wake_wait_429_retry_after_backoff_on_renew():
    sim = _WakeSim(ttl_s=3.0, hb_s=1.0); fired = {"done": False}
    def hook(body, attempt):
        if attempt == 2 and not fired["done"]:
            fired["done"] = True
            obj = {"ok": False, "error": {"code": "rate_limited", "message": "slow",
                                          "retryable": True, "hint": "", "details": {"retry_after_ms": 400}}}
            return 429, {"Content-Type": "application/json", "Retry-After": "0.4"}, obj
        return None
    sim.hook_lease = hook
    with _wake_server(sim) as s:
        s.on_lease = lambda: s.schedule(2.0, "message", {"msg_id": "6" * 32, "prompt": "AFTER_429_OK"})
        rc, out, err = _run_ww(_wake_args(s.base_url, timeout=5.0, extra=["--json"]))
        assert rc == 0 and fired["done"] and sim.lease_status_log.count(429) == 1, (rc, out, err)
        times = [t for t, _b in sim.lease_bodies]
        assert times[2] - times[1] >= 0.30, times[2] - times[1]
        assert s.expired_leases == set() and s.leases == {}

def test_wake_wait_timeout_124_and_offline():
    for extra in (["--json"], []):
        sim = _WakeSim()
        with _wake_server(sim) as s:
            t0 = time.monotonic(); rc, out, err = _run_ww(_wake_args(s.base_url, timeout=0.5, extra=extra))
            assert rc == 124 and 0.3 <= time.monotonic() - t0 < 4.0, (rc, err)
            assert len(s.offline_bodies) == 1 and s.leases == {} and s.ack_bodies == []
            if extra:
                assert json.loads(out) == {"ok": True, "timed_out": True, "events": []}
            else:
                assert out == ""

def test_wake_wait_group_backlog_paginates_and_skips_group_ack():
    sim = _WakeSim()
    sim.backlog_items = [{"kind": "group_message", "msg_id": f"{i:032x}", "ns": "mqtt-agent",
                          "seat": "alice", "from": "bob", "prompt": f"G{i}", "body": "X" * 50} for i in range(51)]
    sim.force_resync = True
    with _wake_server(sim) as s:
        rc, out, err = _run_ww(_wake_args(s.base_url, timeout=4.0, extra=["--json"]))
        assert rc == 0 and len(s.backlog_queries) >= 2, (rc, err, s.backlog_queries)
        assert int(s.backlog_queries[0]["limit"][0]) == 50 and "cursor" in s.backlog_queries[1]
        assert s.ack_bodies == [] and s.mcp_read == set()
        data = json.loads(out)
        assert data["ok"] and all("prompt" in ev and "body" not in ev for ev in data["events"])

def test_wake_wait_backlog_private_message_acked_queued():
    sim = _WakeSim()
    sim.backlog_items = [{"kind": "message", "msg_id": "a" * 32, "ns": "mqtt-agent",
                          "seat": "alice", "from": "bob", "prompt": "PRIVATE_BL", "body": "RAW"}]
    sim.force_resync = True
    with _wake_server(sim) as s:
        rc, out, err = _run_ww(_wake_args(s.base_url, extra=["--json"]))
        assert rc == 0 and json.loads(out)["events"][0]["prompt"] == "PRIVATE_BL", (rc, err)
        assert len(s.ack_bodies) == 1 and s.ack_bodies[0]["delivery"] == "queued"
        assert s.mcp_read == set() and s.leases == {}

def test_wake_wait_initial_last_event_id_and_reconnect():
    sim = _WakeSim(); sim.close_first_stream = True
    with _wake_server(sim) as s:
        s.on_lease = lambda: s.schedule(1.2, "message", {"msg_id": "b" * 32, "prompt": "AFTER_RECONNECT"})
        rc, _out, err = _run_ww(_wake_args(s.base_url, timeout=5.0, extra=["--json"]))
        assert rc == 0 and len(s.stream_headers) >= 2, (rc, err, len(s.stream_headers))
        assert s.stream_headers[0].get("last-event-id") == f"{sim.epoch}-0"
        assert "last-event-id" in s.stream_headers[1]

def test_wake_wait_no_ack_flag_and_sigint_offline(monkeypatch):
    sim = _WakeSim()
    with _wake_server(sim) as s:
        s.on_lease = lambda: s.schedule(0.1, "message", {"msg_id": "d" * 32, "prompt": "NO_ACK_CASE"})
        rc, _o, _e = _run_ww(_wake_args(s.base_url, extra=["--no-ack"]))
        assert rc == 0 and s.ack_bodies == [] and s.offline_bodies and s.leases == {}
    sim2 = _WakeSim()
    with _wake_server(sim2) as s2:
        monkeypatch.setattr(ww_mod._WaitSession, "_loop", lambda self: (_ for _ in ()).throw(KeyboardInterrupt()) )
        rc, _o, _e = _run_ww(_wake_args(s2.base_url))
        assert rc == ww_mod.EXIT_SIGINT and s2.offline_bodies and s2.leases == {}

def test_wake_wait_seat_token_redaction_and_param_errors(tmp_path):
    assert ww_mod.parse_seat_arg("mqtt-agent/alice") == ("mqtt-agent", "alice", "alice@mqtt-agent")
    assert ww_mod.parse_seat_arg("alice@mqtt-agent") == ("mqtt-agent", "alice", "alice@mqtt-agent")
    for bad in ("alice", "a@b/c@d", "/x", "ns/", "a b@ns"):
        with pytest.raises(ww_mod.WakeParamError): ww_mod.parse_seat_arg(bad)
    with _wake_server(_WakeSim()) as s:
        cfg_dir = tmp_path / ".mqtt-agent"; cfg_dir.mkdir(exist_ok=True); cfg_p = cfg_dir / "zcode-wake-cloud.json"
        cfg_p.write_text(json.dumps({"url": s.base_url, "token": TOKEN, "seats": {"a@n1": {}, "b@n2": {}}}), encoding="utf-8")
        rc, _o, err = _run_ww(_wake_args(s.base_url, seat=None))
        assert rc == 2 and "seat" in err and s.lease_bodies == [] and s.offline_bodies == []
        cfg_p.write_text(json.dumps({"url": s.base_url, "token": TOKEN, "seats": {"alice@mqtt-agent": {}}}), encoding="utf-8")
        s.on_lease = lambda: s.schedule(0.1, "message", {"msg_id": "e" * 32, "prompt": "AUTO_SEAT"})
        rc2, out2, _e = _run_ww(_wake_args(s.base_url, seat=None, timeout=4.0))
        assert rc2 == 0 and out2 == "AUTO_SEAT\n"
    with _mcp_server(lambda rec: (500, {}, {"ok": False, "error": {"code": "internal", "message": f"leak {TOKEN}"}})) as (_s, url):
        rc, out, err = _run_ww(_wake_args(url))
        assert rc == 1 and TOKEN not in out and TOKEN not in err

def test_wake_wait_renew_interval_formula():
    assert ww_mod.renew_interval_s(30, 120) == 24.0
    assert ww_mod.renew_interval_s(60, 120) <= 25.0
    assert ww_mod.renew_interval_s(0.2, 1.4) <= 1.4 * 0.4 + 1e-9

# ───────────────────────────────── 单源清单 / Dockerfile / stdlib / 行预算与文档
def test_manifest_dockerfile_sync_and_m6_equivalent(tmp_path):
    df = REPO_ROOT / "deploy" / "Dockerfile"
    assert cb_mod.check_dockerfile_manifest_sync(df, cb_mod.BUNDLE_MANIFEST) == []
    src = df.read_text(encoding="utf-8")
    assert {"agentc_cmds_bus.py", "agentc_wake_wait.py"} <= set(cb_mod.BUNDLE_MANIFEST)
    pat = r"\s*\\\s*\n\s*code/agentc_cmds_bus\.py\s*\\"
    assert re.search(pat, src)
    m6 = re.sub(pat, lambda _m: " code/agentc_cmds_bus.py " + chr(92), src, count=1)
    p = tmp_path / "Dockerfile"; p.write_text(m6, encoding="utf-8")
    assert cb_mod.check_dockerfile_manifest_sync(p, cb_mod.BUNDLE_MANIFEST) != []
    p.write_text(src, encoding="utf-8")
    assert cb_mod.check_dockerfile_manifest_sync(p, cb_mod.BUNDLE_MANIFEST) == []

def test_new_modules_pure_stdlib_and_no_v2_imports():
    for fn in ("agentc_cmds_bus.py", "agentc_wake_wait.py"):
        for node in ast.walk(ast.parse((CODE_DIR / fn).read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                assert node.level == 0
                names = [node.module or ""]
            else:
                continue
            for n in names:
                root = n.split(".")[0]
                # 批67 D-5=B：agentc_cmds_bus 允许懒加载纯 stdlib 兄弟模块 agentc_cmds_wake 复用静默同步
                extra_ok = {"agentc_cmds_wake"} if fn == "agentc_cmds_bus.py" else set()
                assert (root in sys.stdlib_module_names or root in extra_ok) and not root.startswith("v2_"), f"{fn}: {n}"

def test_line_budgets_and_docs_contract():
    for rel in ("code/agentc_cmds_bus.py", "code/agentc_wake_wait.py", "code/agentc.py",
                "code/agentc_cmds_peers.py", "code/agentc_cmds_ops.py", "code/agentc_cmds_doctor.py",
                "code/webui_mcp_helpers.py", "code/common_config.py", "code/confsel_bundle.py"):
        assert len((REPO_ROOT / rel).read_text(encoding="utf-8").splitlines()) <= 800, rel
    assert len((CODE_DIR / "agentc_cmds_wake.py").read_text(encoding="utf-8").splitlines()) <= 800
    assert len((CODE_DIR / "confsel_bundle.py").read_text(encoding="utf-8").splitlines()) <= 800
    skill = (REPO_ROOT / "SKILL.md").read_text(encoding="utf-8")
    from common_config import MQTT_AGENT_VERSION
    import common_config as _cc_mod
    assert len(skill.splitlines()) <= 240 and f"**skill 版本：{MQTT_AGENT_VERSION}**" in skill
    assert len((REPO_ROOT / "README.md").read_text(encoding="utf-8").splitlines()) <= 220
    assert re.fullmatch(r"\d+\.\d+\.\d+", getattr(_cc_mod, "MQTT_AGENT_VERSION", "")) and _cc_mod.MQTT_AGENT_VERSION == MQTT_AGENT_VERSION
    assert ww_mod.EXIT_TIMEOUT == 124
    _p = agentc._build_parser()
    _p.parse_args(["bus", "doctor", "--agent", "ns/alice", "--url", "https://example.com/mcp", "--token-stdin"])
    for rel in ("SKILL.md", "README.md", "references/README.md", "references/remote-mcp.md"):
        txt = (REPO_ROOT / rel).read_text(encoding="utf-8")
        cmds = re.findall(r"agentc(?:\.py)?\s+(?:-c\s+\S+\s+)?([A-Za-z0-9_-]+)", txt)
        assert not (set(cmds) & set(RETIRED_6)), f"{rel} 文档仍示例退役子命令：{sorted(set(cmds) & set(RETIRED_6))}"
    guide = (REPO_ROOT / "docs/guides/v2.0-protocol-and-api-contract.md").read_text(encoding="utf-8")
    _m = re.search(r"```json[ \t]+contract:mcp-tools[ \t]*\n(.*?)\n```", guide, re.S)
    _blk = json.loads(_m.group(1)) if _m else {}
    assert set(_blk.get("tool_names") or []) == {"bus_send", "bus_brief", "bus_query", "bus_doctor"} and set(_blk.get("tools") or {}) == set(_blk.get("tool_names") or [])

# ───────────────────────────────── 收口补强（#05145acf）P2 回归防线
class _SeqHttp:
    def __init__(self, items):
        self.items, self.calls = list(items), []
    def request(self, method, path, body=None, timeout=None):
        self.calls.append((method, path, body)); item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

def test_p2_reacquire_backoff_advances_next_renew_on_throttle_and_failure():
    sess = ww_mod._WaitSession(SimpleNamespace()); sess.ttl_s, sess.lease_id, sess.ns, sess.seat = 120.0, "L0", "ns", "s"
    sess.deadline, sess.last_reacquire, sess.next_renew = time.monotonic() + 60.0, time.monotonic(), 0.0
    sess.reader = SimpleNamespace(set_lease=lambda *a: None)
    net_err = ww_mod.WakeWaitError("net down", rc=ww_mod.EXIT_NET, code="network_error")
    sess.http = _SeqHttp([(500, {}, {"error": {"code": "boom"}}), net_err]); t0 = time.monotonic()
    sess._reacquire_fresh()  # 节流窗口内：零 HTTP 且显式推进 next_renew（不再 next_renew=0 紧循环）
    assert len(sess.http.calls) == 0 and sess.next_renew >= t0 + 0.5
    sess.last_reacquire = 0.0; t1 = time.monotonic()
    sess._reacquire_fresh()  # 500 失败：推进 next_renew
    assert sess.next_renew >= t1 + 0.5 and len(sess.http.calls) == 1
    sess.last_reacquire = 0.0; t2 = time.monotonic()
    sess._reacquire_fresh()  # 网络异常失败：推进 next_renew
    assert sess.next_renew >= t2 + 0.5 and len(sess.http.calls) == 2

def test_p2_backlog_cursor_advances_only_after_all_pages_ok():
    sess = ww_mod._WaitSession(SimpleNamespace())
    sess.lease_id, sess.deadline, sess.need_resync = "L1", time.monotonic() + 30.0, True
    resets = []; sess.reader = SimpleNamespace(reset_cursor=resets.append)
    p1 = {"ok": True, "has_more": True, "next_cursor": "50", "last_event_id": "deadbeef-10", "items": []}
    p2 = {"ok": True, "has_more": False, "last_event_id": "deadbeef-20", "items": []}
    sess.http = _SeqHttp([(200, {}, p1), (500, {}, {})])
    assert sess._try_resync() is False and sess.need_resync is True and resets == []
    assert sess.next_resync_at > time.monotonic()  # 失败带退避，避免 backlog 热旋
    sess.http = _SeqHttp([(200, {}, p1), ww_mod.WakeWaitError("net", rc=3, code="network_error")]); sess.next_resync_at = 0.0
    assert sess._try_resync() is False and sess.need_resync is True and resets == []
    sess.http = _SeqHttp([(200, {}, p1), (200, {}, p2)]); sess.next_resync_at = 0.0
    assert sess._try_resync() is False and sess.need_resync is False and resets == ["deadbeef-20"]

def test_p2_unexpected_exception_still_offlines_and_no_unbound_rc(monkeypatch):
    sim = _WakeSim()
    def _boom(self):
        raise RuntimeError("boom in loop")
    monkeypatch.setattr(ww_mod._WaitSession, "_loop", _boom)
    with _wake_server(sim) as s:
        args = _wake_args(s.base_url, extra=["--json"])
        rc, payload = ww_mod._WaitSession(args, stdin=io.StringIO(TOKEN + "\n")).run()
        assert rc == ww_mod.EXIT_ERR and payload["ok"] is False
        assert payload["error"]["code"] == "internal_error" and "boom" in payload["error"]["message"]
        assert len(s.offline_bodies) == 1  # 意外异常仍释放租约

def test_p2_chunk_errbody_limits_and_sse_id_cursor():
    with pytest.raises(OSError): ww_mod._ChunkDecoder().feed(f"{ww_mod.MAX_SSE_FRAME_BYTES + 1:x}\r\n".encode())
    assert ww_mod._ChunkDecoder().feed(b"5\r\nhello\r\n0\r\n\r\n") == b"hello"
    rdr = ww_mod._SseReader(None, ww_mod.queue.Queue())
    boom_sock = SimpleNamespace(recv=lambda n: (_ for _ in ()).throw(AssertionError("recv must not run")))
    big_left = b"x" * (ww_mod.MAX_ERR_BODY + 500)
    assert len(rdr._read_err_body(boom_sock, {"content-length": "99999999"}, big_left)) == ww_mod.MAX_ERR_BODY
    assert rdr._read_err_body(boom_sock, {"content-length": "10"}, b"0123456789abcdef") == b"0123456789"
    rdr.stop.set()
    assert rdr._read_err_body(boom_sock, {"content-length": "999999"}, b"") == b""
    rdr.stop.clear()
    class _OneShot:
        def __init__(self, b): self.b = b
        def recv(self, n):
            out, self.b = self.b, b""
            return out
    rdr.lease_id = "L1"
    for raw, expect in (
            (b"id: cafebabe-42\nevent: message\ndata: {\"msg_id\":\"" + b"1" * 32 + b"\"}\n\n", "cafebabe-42"),
            (b"id: BAD_ID\ndata: {\"event_id\":\"cafebabe-43\"}\n\n", "cafebabe-43"),
            (b"id: BAD_ID\ndata: {\"event_id\":\"BAD\"}\n\n", "cafebabe-43")):
        rdr._read_sse_body(_OneShot(raw), "L1", rdr._gen, b"", False)
        assert rdr.last_event_id == expect, (expect, rdr.last_event_id)
    assert rdr.q.qsize() == 3

def test_p2_bus_429_hint_retry_after_and_reply_origin_instance(tmp_path):
    def responder(rec):
        args = rec["json"]["params"]["arguments"]
        if args.get("body") == "rate":
            return 429, {"Content-Type": "application/json", "Retry-After": "3"}, {
                "error": {"code": "rate_limited", "message": "too fast", "hint": "slow down"}}
        return _rpc_ok(rec["json"], {"ok": True})
    with _mcp_server(responder) as (srv, url):
        common = ["--url", url, "--token-stdin", "--agent", "mqtt-agent/alice"]
        ns = _parse_bus(["send", "--to", "ns1/bob", "hi", "--reply-to", "a" * 32,
                         "--reply-to-origin-instance", "inst-x9", *common])
        rc, out, err = _call_bus(ns, tmp_path)
        assert rc == 0, err
        assert srv.records[0]["json"]["params"]["arguments"]["reply_to_origin_instance"] == "inst-x9"
        with pytest.raises(bus_mod.BusHttpError) as ei:
            bus_mod.post_mcp(bus_mod.normalize_mcp_url(url), TOKEN, {"agent": "mqtt-agent/alice", "body": "rate"}, "bus_send")
        assert ei.value.code == "rate_limited" and "retry_after=3" in ei.value.hint and TOKEN not in ei.value.hint

def test_p2_doctor_cloud_bus_doctor_sends_slash_ref_once(monkeypatch):
    import agentc_cmds_doctor as doc_mod
    calls = []
    def fake_once(url, token, ref, timeout):
        calls.append((url, token, ref, timeout))
        return None, "invalid_args"
    monkeypatch.setattr(doc_mod, "_cloud_bus_doctor_once", fake_once)
    assert doc_mod._cloud_bus_doctor("https://h/m", "T", "seat-a@ns-a", 4.0) == (None, "invalid_args")
    assert doc_mod._cloud_bus_doctor("https://h/m", "T", "ns-a/seat-a", 4.0) == (None, "invalid_args")
    assert calls == [("https://h/m", "T", "ns-a/seat-a", 4.0), ("https://h/m", "T", "ns-a/seat-a", 4.0)]
