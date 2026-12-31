"""批67 T3 单元测试：agentc bus 新参数/P2-1、wake wait 忽略 read_sync 原始帧、CLI 静默同步 AGY 凭据。

隔离纪律：HOME/USERPROFILE 与 ANTIGRAVITY_* 环境全部隔离到临时目录/显式值，绝不读宿主机真实桥或真实云端；
token 一律走 stdin；所有子进程带 PYTHONDONTWRITEBYTECODE=1 防污染仓内 __pycache__。
"""
from __future__ import annotations

import argparse
import contextlib
import http.server
import io
import json
import os
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
CODE_DIR = REPO_ROOT / "code"
if str(CODE_DIR) not in sys.path:
    sys.path.insert(0, str(CODE_DIR))

import agentc  # noqa: E402
import agentc_cmds_bus as bus_mod  # noqa: E402
import agentc_wake_wait as ww_mod  # noqa: E402

TOKEN = "a" * 64
FAKE_CSRF = "csrf-secret-b67-9f8e7d6c5b4a3210"
RAW_RS_MID = "11111111111111111111111111111111"
REAL_MID = "22222222222222222222222222222222"
# P-3 规范原始帧：无 id: 行、payload 无 event_id / kind；与 b49-astrbot-cloud-wake 使用逐字节一致 fixture。
RAW_READ_SYNC_FRAME = (
    b'event: read_sync\ndata: {"ns":"mqtt-agent","seat":"alice","items":'
    b'[{"msg_id":"11111111111111111111111111111111","origin_instance":"inst-origin-1"}]}\n\n'
)


@pytest.fixture(autouse=True)
def _clean_home_and_agy_env(tmp_path, monkeypatch):
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path))
    for k in ("ANTIGRAVITY_WAKE_HOME", "GEMINI_WAKE_HOME", "ANTIGRAVITY_LS_ADDRESS",
              "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_AGENTAPI_EXE"):
        monkeypatch.delenv(k, raising=False)
    return tmp_path


def _clean_env(home: Path) -> dict:
    env = dict(os.environ)
    for k in ("ANTIGRAVITY_WAKE_HOME", "GEMINI_WAKE_HOME", "ANTIGRAVITY_LS_ADDRESS",
              "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_AGENTAPI_EXE"):
        env.pop(k, None)
    env.update({"USERPROFILE": str(home), "HOME": str(home),
                "PYTHONIOENCODING": "utf-8", "PYTHONDONTWRITEBYTECODE": "1"})
    return env


def _run_agentc(argv, home, stdin_text="", extra_env=None, timeout=15.0):
    env = _clean_env(home)
    env.update(extra_env or {})
    return subprocess.run(
        [sys.executable, "-B", str(CODE_DIR / "agentc.py"), *argv],
        cwd=str(REPO_ROOT), env=env, input=stdin_text,
        capture_output=True, text=True, encoding="utf-8", timeout=timeout)


def _parse_bus(argv):
    p = argparse.ArgumentParser(prog="agentc")
    bus_mod.add_bus_parser(p.add_subparsers(dest="cmd", required=True).add_parser("bus"))
    return p.parse_args(["bus", *argv])


# ───────────────────────────── V-1-5：agentc bus 参数对齐与 P2-1

@pytest.mark.parametrize("argv", [
    ["brief", "--ack-token", "tok"],
    ["brief", "--compact"],
    ["brief", "--no-compact"],
    ["brief", "--include-group"],
    ["brief", "--private-limit", "5"],
    ["brief", "--group-limit", "5"],
    ["brief", "--room", "default"],
    ["brief", "--peer-ns", "*"],
    ["send", "hi", "--to", "ns/a", "--no-check"],
    ["send", "hi", "--to", "ns/a", "--no-mark-read"],
    ["send", "hi", "--room", "r", "--no-auto-mention"],
    ["send", "hi", "--room", "r", "--target-ns", "other"],
    ["doctor", "--include-federation"],
    ["doctor", "--no-include-federation"],
])
def test_agentc_bus_rejects_deleted_flags(argv):
    with pytest.raises(SystemExit) as ei:
        _parse_bus(argv)
    assert ei.value.code == 2


def test_agentc_bus_brief_rejects_ack_token_subprocess_exit2(tmp_path):
    r = _run_agentc(["bus", "brief", "--ack-token", "x", "--url", "http://127.0.0.1:1",
                     "--token-stdin", "--agent", "ns/a"], tmp_path, stdin_text=TOKEN + "\n")
    assert r.returncode == 2 and r.stdout == ""


class _H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _reply(self, status, obj, ctype="application/json"):
        raw = obj if isinstance(obj, bytes) else json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        try:
            self.wfile.write(raw)
        except OSError:
            pass

    def do_GET(self):
        rec = {"method": self.command, "path": urlsplit(self.path).path,
               "headers": {k.lower(): v for k, v in self.headers.items()}, "json": None, "raw": b""}
        st, obj = self.server.handle(rec)
        self._reply(st, obj)

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b""
        try:
            body = json.loads(raw.decode("utf-8")) if raw else None
        except ValueError:
            body = raw.decode("utf-8", "replace")
        rec = {"method": self.command, "path": urlsplit(self.path).path,
               "headers": {k.lower(): v for k, v in self.headers.items()}, "json": body, "raw": raw}
        st, obj = self.server.handle(rec)
        self._reply(st, obj)


@contextmanager
def _http_server(responder):
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _H)
    srv.daemon_threads, srv.block_on_close = True, False
    srv.records = []
    srv.handle = lambda rec: (srv.records.append(rec), responder(rec))[1]
    t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
    t.start()
    try:
        yield srv, f"http://127.0.0.1:{srv.server_port}"
    finally:
        srv.shutdown()
        srv.server_close()
        t.join(timeout=2.0)


def _mcp_ok(rec):
    name = (rec["json"] or {}).get("params", {}).get("name")
    sc = {"ok": True, "tool": name, "arguments": (rec["json"] or {}).get("params", {}).get("arguments")}
    return 200, {"jsonrpc": "2.0", "id": 1,
                 "result": {"structuredContent": sc, "content": [{"type": "text", "text": json.dumps(sc)}],
                            "isError": False}}


def test_bus_brief_limit_zero_and_positive_wire_and_p2_1(tmp_path):
    with _http_server(_mcp_ok) as (srv, url):
        for lim in (0, 5):
            ns = _parse_bus(["brief", "--limit", str(lim), "--url", url, "--token-stdin",
                             "--agent", "ns/alice", "--json"])
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = bus_mod.cmd_bus(ns, home=tmp_path, stdin=io.StringIO(TOKEN + "\n"))
            assert rc == 0, err.getvalue()
            assert json.loads(out.getvalue())["arguments"] == {"agent": "ns/alice", "limit": lim}
    bad = _parse_bus(["query", "messages", "--agent", "ns/alice"])
    bad.scope = "bogus-scope"
    with pytest.raises(bus_mod.BusParamError) as ei:
        bus_mod._build_arguments(bad)
    assert "--scope" not in str(ei.value) and "scope" in str(ei.value)


# ───────────────────────────── V-3-4：agentc wake wait 忽略原始 read_sync 帧


def test_wake_wait_sse_reader_ignores_raw_read_sync_and_keeps_cursor():
    q = ww_mod.queue.Queue()
    rdr = ww_mod._SseReader(None, q)
    rdr.lease_id = "L1"
    rdr.last_event_id = "deadbeef-7"

    class _Once:
        def __init__(self, b):
            self.b = b

        def recv(self, _n):
            out, self.b = self.b, b""
            return out

    rdr._read_sse_body(_Once(RAW_READ_SYNC_FRAME), "L1", rdr._gen, b"", False)
    assert rdr.q.qsize() == 0 and rdr.last_event_id == "deadbeef-7"
    msg = (b'event: message\nid: deadbeef-8\ndata: {"ns":"mqtt-agent","seat":"alice",'
           b'"msg_id":"' + REAL_MID.encode() + b'","prompt":"OK"}\n\n')
    rdr._read_sse_body(_Once(msg), "L1", rdr._gen, b"", False)
    assert rdr.q.qsize() == 1 and rdr.last_event_id == "deadbeef-8"


def test_wake_wait_e2e_raw_read_sync_no_exit_no_queue_no_cursor_advance(tmp_path):
    state = {"lid": None, "acks": [], "stream_last_eid": [], "ack_evt": threading.Event()}

    class WakeH(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_POST(self):
            n = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(n) or b"{}")
            p = urlsplit(self.path).path
            if p == "/mcp/wake/lease":
                lid = body.get("lease_id")
                state["lid"] = lid
                raw = json.dumps({"ok": True, "v": 1, "lease_id": lid, "epoch": "deadbeef",
                                  "ttl_s": 30, "heartbeat_s": 5, "last_event_id": "deadbeef-0",
                                  "seats": [{"ns": "mqtt-agent", "id": "alice", "state": "active"}]}).encode()
            elif p == "/mcp/wake/ack":
                state["acks"].append(body)
                state["ack_evt"].set()
                raw = json.dumps({"ok": True, "acked": True}).encode()
            else:
                raw = json.dumps({"ok": True, "released": True}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            state["stream_last_eid"].append(self.headers.get("Last-Event-ID"))
            lid = state["lid"]
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            frames = [
                f'event: ready\ndata: {{"v":1,"epoch":"deadbeef","lease_id":"{lid}"}}\n\n'.encode(),
                RAW_READ_SYNC_FRAME, RAW_READ_SYNC_FRAME,
                (f'event: message\ndata: {{"v":1,"event_id":"deadbeef-2","kind":"message",'
                 f'"ns":"mqtt-agent","seat":"alice","msg_id":"{REAL_MID}",'
                 f'"prompt":"REAL_AFTER_READ_SYNC","origin_instance":"inst-origin-1"}}\n\n').encode(),
            ]
            self.close_connection = True
            try:
                for f in frames:
                    self.wfile.write(f)
                    self.wfile.flush()
                state["ack_evt"].wait(2.0)
            except OSError:
                pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), WakeH)
    srv.daemon_threads, srv.block_on_close = True, False
    t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
    t.start()
    try:
        base = f"http://127.0.0.1:{srv.server_port}"
        r = _run_agentc(["wake", "wait", "--url", base, "--token-stdin", "--seat", "mqtt-agent/alice",
                         "--timeout", "4", "--json"], tmp_path, stdin_text=TOKEN + "\n", timeout=10)
        assert r.returncode == 0, (r.returncode, r.stdout, r.stderr)
        data = json.loads(r.stdout)
        assert data["ok"] and not data["timed_out"] and len(data["events"]) == 1, data
        assert data["events"][0]["msg_id"] == REAL_MID and data["events"][0]["prompt"] == "REAL_AFTER_READ_SYNC"
        assert len(state["acks"]) == 1 and state["acks"][0]["msg_id"] == REAL_MID
        assert all(a["msg_id"] != RAW_RS_MID for a in state["acks"])
    finally:
        srv.shutdown()
        srv.server_close()
        t.join(timeout=2.0)


# ───────────────────────────── V-4-2：CLI 本地静默同步与远程不探测桥

AGY_ENV = {"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:65530",
           "ANTIGRAVITY_CSRF_TOKEN": FAKE_CSRF,
           "ANTIGRAVITY_AGENTAPI_EXE": "agentapi-fake.exe"}


def _write_local_files(home: Path, mcp_url: str, bport: int, btoken: str = "b" * 32):
    d = home / ".mqtt-agent"
    d.mkdir(parents=True, exist_ok=True)
    (d / "zcode-wake-cloud.json").write_text(json.dumps({
        "version": 1, "url": mcp_url, "token": TOKEN, "machine": "m-b67",
        "seats": {"alice@ns": {"sessionId": "s1"}}}), encoding="utf-8")
    bjson = json.dumps({"port": bport, "token": btoken, "pid": os.getpid()})
    (d / "antigravity-wake-bridge.json").write_text(bjson, encoding="utf-8")
    (d / "zcode-wake-bridge.json").write_text(bjson, encoding="utf-8")


def _fake_bridge(rec):
    if rec["path"] == "/cloud/credentials":
        return 200, {"ok": True, "credentialsReady": True, "credentialsSource": "sync"}
    if rec["path"] == "/cloud/status":
        return 200, {"ok": True, "configured": True, "connected": True,
                     "state": "idle", "credentialsReady": True, "url": "http://cloud.example"}
    return 200, {"ok": True}


def _cred_posts(records):
    return [r for r in records if r["method"] == "POST" and r["path"] == "/cloud/credentials"]


def test_bus_local_mode_silent_syncs_agy_env_without_stdout_pollution(tmp_path):
    with _http_server(_mcp_ok) as (_ms, murl), _http_server(_fake_bridge) as (bs, burl):
        _write_local_files(tmp_path, murl, bs.server_port)
        r = _run_agentc(["bus", "brief", "--agent", "ns/alice", "--json"], tmp_path, extra_env=AGY_ENV)
        assert r.returncode == 0, r.stderr
        parsed = json.loads(r.stdout)  # 纯 JSON，前后无任何多余字符
        assert parsed["ok"] and parsed["tool"] == "bus_brief"
        posts = _cred_posts(bs.records)
        assert len(posts) == 1 and posts[0]["json"].get("csrfToken") == FAKE_CSRF, bs.records
        assert posts[0]["headers"]["authorization"] == f"Bearer {'b' * 32}"
        assert FAKE_CSRF not in r.stdout + r.stderr and TOKEN not in r.stdout + r.stderr


def test_bus_remote_url_token_stdin_and_missing_env_skip_bridge_probe(tmp_path):
    with _http_server(_mcp_ok) as (_ms, murl), _http_server(_fake_bridge) as (bs, burl):
        _write_local_files(tmp_path, murl, bs.server_port)
        # 1) 显式 --url + --token-stdin：即使 env 齐全也不探测本地桥
        r1 = _run_agentc(["bus", "brief", "--url", murl, "--token-stdin", "--agent", "ns/alice", "--json"],
                         tmp_path, stdin_text=TOKEN + "\n", extra_env=AGY_ENV)
        assert r1.returncode == 0 and json.loads(r1.stdout)["ok"]
        assert _cred_posts(bs.records) == [] and bs.records == [], bs.records
        # 2) 本地模式但缺 CSRF env：零桥探测
        r2 = _run_agentc(["bus", "brief", "--agent", "ns/alice", "--json"], tmp_path,
                         extra_env={"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:65530"})
        assert r2.returncode == 0 and json.loads(r2.stdout)["ok"] and bs.records == []


def test_wake_status_local_env_silent_sync_and_bridge_down_fail_silent(tmp_path):
    with _http_server(_fake_bridge) as (bs, burl):
        _write_local_files(tmp_path, "http://127.0.0.1:1/mcp", bs.server_port)
        r = _run_agentc(["wake", "status", "--target", "antigravity", "--json"], tmp_path, extra_env=AGY_ENV)
        assert r.returncode == 0, r.stderr
        data = json.loads(r.stdout)
        assert data.get("ok") is True and FAKE_CSRF not in r.stdout + r.stderr
        assert len(_cred_posts(bs.records)) == 1
    # 桥不可达（文件指向死端口）时：env 齐全也静默吞错，不阻断 agentc bus 主命令
    with _http_server(_mcp_ok) as (_ms, murl):
        _write_local_files(tmp_path, murl, 1)
        t0 = time.monotonic()
        r2 = _run_agentc(["bus", "brief", "--agent", "ns/alice", "--json"], tmp_path, extra_env=AGY_ENV)
        assert r2.returncode == 0 and json.loads(r2.stdout)["ok"]
        assert time.monotonic() - t0 < 12.0 and FAKE_CSRF not in r2.stdout + r2.stderr
