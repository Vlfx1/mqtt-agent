"""b57-light-debt：批57 T3 轻清债集中验收格（契约 B / 契约 C，纯主会话交付）。

覆盖：V-1-5（`agentc wake --target gemini` 显式白名单、独立三文件与 GEMINI_WAKE_HOME、
setup/status/bind/unbind 边界与 64hex 脱敏、零串写 zcode/agy）、V-2-1（`D-5=A` 软保留守门）、
V-2-2（`/api/ns/<ns>` 全 6 个 GET 子分支 + POST `/read` 400、真 TCP keep-alive 排空不串位、
合法多段 `a%2Fb`/`a.b/c` 不误伤）、V-3-1（61s..3599s 墓碑重放杀族 `/mcp` 401 + refresh 400 +
审计 replay、双池 256+ 互不挤占、上限后过期、旧 `mcp-oauth.json` 兼容不丢 refresh 家族）、
V-3-2（authorize/token 独立桶双向隔离、401 在限速前不耗桶、实例懒建桶不共享全局兜底、
`revoke_token` 无变更跳过 `_save`）与 V-4-1（3 个 probe 动态读 `MQTT_AGENT_VERSION`）。
"""
from __future__ import annotations

import base64, contextlib, hashlib, http.client, io, json, os, re
import secrets, shutil, socket, subprocess, sys, tempfile, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace as NS
from urllib.parse import parse_qs, quote, urlencode, urlsplit

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import expect  # noqa: E402
from matrix.paths import APP_DIR, REPO_ROOT  # noqa: E402


def _b62_v2e(obj, code, legacy=None):
    from v2_contract import V2_ERROR_CATALOG
    e = obj.get("error") if isinstance(obj, dict) and obj.get("ok") is False and set(obj) == {"ok", "error"} else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return (isinstance(e, dict) and e.get("code") == code and code in V2_ERROR_CATALOG and isinstance(e.get("message"), str) and bool(e["message"])
            and isinstance(e.get("hint"), str) and bool(e["hint"]) and e.get("retryable") is V2_ERROR_CATALOG[code]["retryable"]
            and (legacy is None or d.get("legacy_error") == legacy))


_M = None


def _mods():
    """延迟导入生产模块（避免 registry 加载期副作用）。"""
    global _M
    if _M is None:
        app = str(APP_DIR)
        if app not in sys.path:
            sys.path.insert(0, app)
        import agentc as ac, agentc_cmds_wake as w, webui_archive as arch
        import webui_delivery as delivery, webui_mcp_actor as actor
        import webui_mcp_oauth_core as core, webui_mcp_oauth_flow as flow
        import webui_mcp_oauth_store as store, webui_server as server
        import webui_http as http_mod
        _M = NS(ac=ac, w=w, arch=arch, delivery=delivery, actor=actor, core=core,
                flow=flow, store=store, server=server, http=http_mod)
    return _M


def _cap(fn, *args, **kwargs):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = fn(*args, **kwargs)
    return rc, out.getvalue(), err.getvalue()


def _http(port, method, path, body=None, headers=None, form=None):
    hdrs = dict(headers or {})
    raw = body
    if form is not None:
        raw, hdrs["Content-Type"] = urlencode(form).encode(), "application/x-www-form-urlencoded"
    elif isinstance(body, (dict, list)):
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        conn.request(method, path, body=raw, headers=hdrs)
        resp = conn.getresponse()
        data, rh = resp.read(), {k.lower(): v for k, v in resp.getheaders()}
        try:
            obj = json.loads(data.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            obj = None
        return int(resp.status), rh, data, obj
    finally:
        conn.close()


class _BridgeMock:
    """127.0.0.1 随机端口本地桥假服务（记录请求方法/路径/Auth/body，响应可编程）。"""

    def __init__(self):
        self.reqs, self.routes = [], {}
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _run(self):
                n = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(n) if n else b""
                body = json.loads(raw.decode("utf-8")) if raw else None
                outer.reqs.append((self.command, self.path, self.headers.get("Authorization"), body))
                fn = outer.routes.get(self.path)
                code, obj = fn(self.command, self.path, body) if fn else (404, {"ok": False})
                blob = json.dumps(obj).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(blob)))
                self.end_headers()
                self.wfile.write(blob)

            do_GET = do_POST = _run

        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.srv.daemon_threads = True
        self.port = self.srv.server_address[1]
        self.th = threading.Thread(target=self.srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)

    def __enter__(self):
        self.th.start()
        return self

    def __exit__(self, *exc):
        self.srv.shutdown()
        self.srv.server_close()
        self.th.join(timeout=3)
        return False


def _write_bridge(home, port, btoken):
    d = Path(home) / ".mqtt-agent"
    d.mkdir(parents=True, exist_ok=True)
    p = d / "gemini-wake-bridge.json"
    p.write_text(json.dumps({"port": port, "token": btoken, "pid": os.getpid(),
                             "api_version": 1, "target": "gemini"}), encoding="utf-8")
    return p


def _setup_args(**over):
    base = dict(url="https://example.test/mqtt-agent", token=None, token_stdin=True,
                machine=None, sync_zcode_mcp=False, seat=None, target="gemini")
    base.update(over)
    return NS(**base)


def _leg_v15(root: Path) -> None:
    w = _mods().w
    ct, bt = secrets.token_hex(32), secrets.token_hex(32)
    home = root / "v15-home"
    zdir = home / ".mqtt-agent"
    zdir.mkdir(parents=True, exist_ok=True)
    z_sentinel = b'{"sentinel":"keep-zcode-untouched"}\n'
    (zdir / "zcode-wake-cloud.json").write_bytes(z_sentinel)
    (zdir / "antigravity-wake-cloud.json").write_bytes(z_sentinel)
    expect(tuple(w._VALID_TARGETS) == ("zcode", "antigravity", "gemini")
           and w.LEASE_FILES.get("gemini") == "gemini-wake-lease.json",
           f"V-1-5 _VALID_TARGETS/LEASE_FILES 错：{w._VALID_TARGETS!r}")
    expect(w.cloud_config_path(home, "gemini") == zdir / "gemini-wake-cloud.json"
           and w.bridge_file_path(home, "gemini") == zdir / "gemini-wake-bridge.json", "V-1-5 配置文件路径错")
    try:
        w._target(NS(target="bogus-target"))
        raise AssertionError("V-1-5 _target 对未知 target 未抛错")
    except ValueError as exc:
        expect("bogus-target" in str(exc), "V-1-5 _target 报错未含未知 target 名")

    # GEMINI_WAKE_HOME 覆盖（仅 home=None 且 target=gemini 生效，不污染 zcode/agy）
    ghome = root / "g-state-env"
    saved_g = os.environ.get("GEMINI_WAKE_HOME")
    try:
        os.environ["GEMINI_WAKE_HOME"] = str(ghome)
        expect(w.cloud_config_path(None, "gemini") == ghome / "gemini-wake-cloud.json"
               and w.bridge_file_path(None, "gemini") == ghome / "gemini-wake-bridge.json"
               and w.cloud_config_path(home, "gemini") == zdir / "gemini-wake-cloud.json"
               and ghome not in w.cloud_config_path(None, "zcode").parents
               and ghome not in w.cloud_config_path(None, "antigravity").parents, "GEMINI_WAKE_HOME 隔离边界错")
        rc, out, err = _cap(w.cmd_wake_setup, _setup_args(token=ct, token_stdin=False, seat="gemini-app@mqtt-agent"), home=None)
        expect(rc == 0 and (ghome / "gemini-wake-cloud.json").is_file() and ct not in out + err
               and w.token_id(ct) in out and not (zdir / "gemini-wake-cloud.json").exists(),
               f"V-1-5 GEMINI_WAKE_HOME setup 错：{rc} {err[:120]}")
    finally:
        if saved_g is None:
            os.environ.pop("GEMINI_WAKE_HOME", None)
        else:
            os.environ["GEMINI_WAKE_HOME"] = saved_g

    rc, _, _ = _cap(w.cmd_wake_setup, _setup_args(token=ct, token_stdin=False, target="bogus-target"), home=home)
    expect(rc == 2 and (zdir / "zcode-wake-cloud.json").read_bytes() == z_sentinel
           and not (zdir / "gemini-wake-cloud.json").exists(), f"V-1-5 未知 target 未硬报错 rc={rc}")

    cenv = {k: v for k, v in os.environ.items() if k not in ("GEMINI_WAKE_HOME", "ANTIGRAVITY_WAKE_HOME")}
    cenv.update({"HOME": str(home), "USERPROFILE": str(home), "PYTHONIOENCODING": "utf-8", "PYTHONDONTWRITEBYTECODE": "1"})
    agentc_py = str(APP_DIR / "agentc.py")

    def cli(*args, stdin=""):
        return subprocess.run([sys.executable, "-B", agentc_py, *args], input=stdin,
                              capture_output=True, text=True, encoding="utf-8", timeout=40, env=cenv)

    r = cli("wake", "--target", "gemini", "setup", "--url", "https://example.test/mqtt-agent/",
            "--token-stdin", "--seat", "gemini-app@mqtt-agent", stdin=ct + "\n")
    gcfg_file = zdir / "gemini-wake-cloud.json"
    expect(r.returncode == 0, f"V-1-5 CLI setup 失败：{r.returncode} {r.stderr[:200]}")
    cfg = json.loads(gcfg_file.read_text(encoding="utf-8"))
    expect(cfg["seat"] == "gemini-app@mqtt-agent" and cfg["seats"] == {"gemini-app@mqtt-agent": {}}
           and cfg["token"] == ct and cfg["url"] == "https://example.test/mqtt-agent"
           and cfg["machine"] == "gemini-desktop" and cfg["chatTitle"] == "" and cfg["strictBackground"] is False
           and cfg["waitIdle"] is True and cfg["fallbackToCurrentChat"] is False and "geminiExe" in cfg
           and ct not in r.stdout + r.stderr and w.token_id(ct) in r.stdout
           and (zdir / "zcode-wake-cloud.json").read_bytes() == z_sentinel
           and (zdir / "antigravity-wake-cloud.json").read_bytes() == z_sentinel, f"V-1-5 setup 写盘/脱敏/隔离错：{cfg}")

    cfg["chatTitle"] = "Seat Room"
    gcfg_file.write_text(json.dumps(cfg), encoding="utf-8")
    rc, out, err = _cap(w.cmd_wake_setup, _setup_args(), home=home, stdin=io.BytesIO((secrets.token_hex(32) + "\n").encode()))
    cfg2 = json.loads(gcfg_file.read_text(encoding="utf-8"))
    expect(rc == 0 and cfg2["chatTitle"] == "Seat Room" and cfg2["seat"] == "gemini-app@mqtt-agent", f"二次 setup 丢配置：{rc}")
    before = gcfg_file.read_bytes()
    rc, _, err = _cap(w.cmd_wake_setup, _setup_args(token=ct, token_stdin=False, sync_zcode_mcp=True), home=home)
    expect(rc != 0 and "zcode" in err and gcfg_file.read_bytes() == before
           and (zdir / "zcode-wake-cloud.json").read_bytes() == z_sentinel, f"--sync-zcode-mcp 未禁用：{rc} {err[:100]}")
    rc, _, _ = _cap(w.cmd_wake_setup, _setup_args(token=ct, token_stdin=False, seat="bad seat!"), home=home)
    expect(rc == 2 and gcfg_file.read_bytes() == before, f"非法 --seat 未拒：{rc}")

    with _BridgeMock() as br:
        br.routes["/cloud/config"] = lambda *_a: (200, {"ok": True})
        _write_bridge(home, br.port, bt)
        for fn in (w.cmd_wake_bind, w.cmd_wake_unbind):
            rc, out, err = _cap(fn, NS(target="gemini", seat="gemini-app@mqtt-agent", session="s", offline=False), home=home)
            expect(rc == 2 and "sessionId" in err and "chatTitle" in err and "gemini-wake-cloud.json" in err
                   and "ZCODE_SESSION_ID" not in err, f"V-1-5 gemini {fn.__name__} 应 rc=2 指引：{rc} {err[:140]}")
        expect(not [q for q in br.reqs if q[1] in ("/cloud/bind", "/cloud/unbind")], "gemini bind/unbind 不应调桥")

        rc, out, err = _cap(w.cmd_wake_setup, _setup_args(token=ct, token_stdin=False, machine="gemini-desktop"), home=home)
        expect(rc == 0 and any(q[1] == "/cloud/config" and q[2] == f"Bearer {bt}"
                               and q[3] == {"url": "https://example.test/mqtt-agent", "token": ct, "machine": "gemini-desktop"}
                               for q in br.reqs) and bt not in out + err, f"桥在线 setup 未热重载：{br.reqs}")
        br.routes["/cloud/status"] = lambda *_a: (200, {
            "ok": True, "target": "gemini", "configured": True, "connected": True, "state": "online",
            "url": "https://example.test/mqtt-agent", "token_id": w.token_id(ct), "machine": "gemini-desktop",
            "seat": "gemini-app@mqtt-agent", "lease_id": "a" * 32, "epoch": "e1",
            "last_error": f"debug leak {ct}", "stream": {"state": "ok"}})
        rc, out, err = _cap(w.cmd_wake_status, NS(as_json=True, target="gemini"), home=home)
        expect(rc == 0 and json.loads(out).get("seat") == "gemini-app@mqtt-agent" and "[REDACTED]" in out
               and ct not in out + err and bt not in out + err, f"桥在线 status --json 脱敏失败：{rc} {out[:160]}")
        rc, out, err = _cap(w.cmd_wake_status, NS(as_json=False, target="gemini"), home=home)
        expect(rc == 0 and w.token_id(ct) in out and "gemini-app@mqtt-agent" in out and ct not in out + err, "在线 status 文本脱敏错")

    # 桥离线：status 降级读盘脱敏展示；无配置时仍报 bridge_unavailable
    (zdir / "gemini-wake-bridge.json").unlink(missing_ok=True)
    (zdir / "gemini-wake-lease.json").write_text(json.dumps({"lease_id": "b" * 32}), encoding="utf-8")
    cur_tok = json.loads(gcfg_file.read_text(encoding="utf-8"))["token"]
    rc, out, _ = _cap(w.cmd_wake_status, NS(as_json=True, target="gemini"), home=home)
    off = json.loads(out) if rc == 0 else {}
    expect(rc == 0 and off.get("bridge") == "offline" and off.get("connected") is False
           and off.get("token_id") == w.token_id(cur_tok) and off.get("lease_id") == "b" * 32
           and off.get("seat") == "gemini-app@mqtt-agent" and re.search(r"[0-9a-f]{64}", out) is None,
           f"V-1-5 离线 status --json 读盘脱敏错：{rc} {out[:180]}")
    rc, out, _ = _cap(w.cmd_wake_status, NS(as_json=False, target="gemini"), home=home)
    expect(rc == 0 and w.token_id(cur_tok) in out and cur_tok not in out and bt not in out, f"离线 status 文本泄露：{out[:180]}")
    rc, out, _ = _cap(w.cmd_wake_status, NS(as_json=True, target="gemini"), home=root / "v15-empty-home")
    expect(rc == 1 and json.loads(out).get("error") == "bridge_unavailable", f"无桥无配置应 bridge_unavailable：{rc}")

    for bad_args in (("wake", "--target", "bogus", "status"), ("wake", "status", "--target", "bogus")):
        r = cli(*bad_args)
        expect(r.returncode == 2 and (zdir / "zcode-wake-cloud.json").read_bytes() == z_sentinel, f"CLI 未知 target 未拒：{bad_args} {r.returncode}")
    for cmd in ("bind", "unbind"):
        r = cli("wake", "--target", "gemini", cmd, "gemini-app@mqtt-agent")
        expect(r.returncode == 2 and "chatTitle" in r.stderr, f"CLI gemini {cmd} 未 rc=2：{r.returncode}")


def _make_handler_cls(server_mod, gw):
    # 仓内默认 HTTP/1.0 响应会在每请求后关连接；测试显式开 HTTP/1.1 持久连接验 _drain_body 契约
    return type("Bound", (server_mod.Handler,),
                {"gw": gw, "protocol_version": "HTTP/1.1",
                 "log_message": lambda self, *a: None})


class _WebSrv:
    """真 HTTP 服务（生产 Handler 路由 + 真 SQLite Archive）。"""

    def __init__(self, root: Path):
        m = _mods()
        d = Path(root)
        d.mkdir(parents=True, exist_ok=True)
        arc = m.arch.Archive(d / "archive.db")
        audit = []
        gw = NS(data=d, archive=arc, mcp_enroll=None, updater_sock=None,
                args=NS(base="", broker_host="127.0.0.1", broker_port=1883),
                public_ns="public", _hidden_ns=set(), _pool_lock=threading.Lock(),
                pool={"public": NS(store=NS(mark_all_read=lambda: 0))},
                hub=NS(publish=lambda *a, **k: None),
                oauth_rate=m.core.OAuthRateBucket(10 ** 6, 10 ** 6),
                oauth_token_rate=m.core.OAuthRateBucket(10 ** 6, 10 ** 6),
                _audit_admin=lambda act, rem, p, **kw: audit.append((act, kw)),
                _audit_manage=lambda *a, **kw: None, _audit_denied_throttled=lambda *a, **kw: None)
        gw.auth_enabled = lambda: False
        gw._auth_ok = lambda h: True
        gw.seat_view = lambda ns, sid: {"id": sid, "online": False, "liveness": "offline"}
        gw.ns_stats = lambda ns: {"seats_online": 0, "seats_total": 0, "is_public": ns == "public"}
        gw.mark_ns_read = lambda ns: m.delivery.DeliveryMixin.mark_ns_read(gw, ns)
        self.gw, self.audit = gw, audit
        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), _make_handler_cls(m.server, gw))
        self.srv.daemon_threads = True
        self.port = self.srv.server_address[1]
        self.origin = f"http://127.0.0.1:{self.port}"
        self.th = threading.Thread(target=self.srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)

    def __enter__(self):
        self.th.start()
        return self

    def __exit__(self, *exc):
        self.srv.shutdown()
        self.srv.server_close()
        self.th.join(timeout=3)
        with contextlib.suppress(Exception):
            self.gw.archive.db.close()
        return False


def _csrf(port, extra=None):
    h = {"Origin": f"http://127.0.0.1:{port}", "X-WebUI": "1"}
    h.update(extra or {})
    return h


def _leg_v21(s: _WebSrv) -> None:
    m, p = _mods(), s.port
    st, _, _, obj = _http(p, "POST", "/api/admin/mcp/seats", body={"ns": "mqtt-agent", "id": "webui-gateway"}, headers=_csrf(p))
    expect(st == 403 and _b62_v2e(obj, "forbidden", "reserved_seat"), f"V-2-1 webui-gateway allow 应 403 forbidden：{st} {obj}")
    st, _, _, obj = _http(p, "DELETE", "/api/admin/mcp/seats/webui-gateway?ns=mqtt-agent", body={}, headers=_csrf(p))
    expect(st == 403 and _b62_v2e(obj, "forbidden", "reserved_seat"), f"V-2-1 webui-gateway revoke 应 403 forbidden：{st} {obj}")
    st, _, _, _ = _http(p, "POST", "/api/admin/mcp/seats", body={"ns": "mqtt-agent", "id": "human-user"})
    expect(st == 403, f"V-2-1 无 CSRF allow 应 403，实得 {st}")
    st, _, _, obj = _http(p, "POST", "/api/admin/mcp/seats", body={"ns": "mqtt-agent", "id": "human-user"}, headers=_csrf(p))
    expect(st == 200 and obj.get("mcp_registered") is True, f"V-2-1 human-user allow 应 200：{st} {obj}")
    st, _, _, obj = _http(p, "DELETE", "/api/admin/mcp/seats/human-user?ns=mqtt-agent", body={}, headers=_csrf(p))
    expect(st == 200 and obj.get("mcp_registered") is False, f"V-2-1 human-user revoke 应 200：{st} {obj}")
    for seat in ("human-user", "webui-gateway"):
        try:
            m.actor._resolve_actor(s.gw, {"agent": f"mqtt-agent/{seat}"}, write=False)
            raise AssertionError(f"V-2-1 {seat} 未登记不应放行")
        except m.actor._ToolErr as exc:
            expect(exc.code == "forbidden", f"V-2-1 {seat} 未登记错误码应 forbidden：{exc.code}")
    s.gw.archive.mcp_agent_allow("mqtt-agent", "human-user")
    got = m.actor._resolve_actor(s.gw, {"agent": "mqtt-agent/human-user"}, write=False)
    expect(got == ("mqtt-agent", "human-user"), f"V-2-1 human-user 登记后未放行：{got}")
    s.gw.archive.mcp_agent_revoke("mqtt-agent", "human-user")


def _raw_read_resp(rf):
    line = rf.readline()
    expect(bool(line), "keep-alive 响应 EOF（连接被提前关闭或未排空）")
    parts = line.decode("iso-8859-1").strip().split(" ", 2)
    code, hdrs = (int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else -1), {}
    while True:
        ln = rf.readline()
        if ln in (b"\r\n", b"\n", b""):
            break
        k, _, v = ln.decode("iso-8859-1").partition(":")
        hdrs[k.strip().lower()] = v.strip()
    n = int(hdrs.get("content-length", "0") or 0)
    return code, hdrs, (rf.read(n) if n else b"")


def _raw_req_bytes(port, method, path, body, headers):
    lines = [f"{method} {path} HTTP/1.1", f"Host: 127.0.0.1:{port}",
             f"Content-Length: {len(body)}", "Connection: keep-alive"]
    lines += [f"{k}: {v}" for k, v in headers.items()]
    return ("\r\n".join(lines) + "\r\n\r\n").encode("ascii") + body


def _leg_v22(s: _WebSrv) -> None:
    p = s.port
    ck = _mods().http._check_api_ns
    for bad in (None, "", 123, "..", ".", "a b", "a+b", "a#b", "a//b", "/a", "a/",
                "a\\b", "a\x00b", "a\x1fb", "a\x7fb", "$SYS", "a" * 129, "测" * 43):
        expect(ck(bad) is not None, f"_check_api_ns 应拒 {bad!r}")
    for good in ("public", "mqtt-agent", "a/b", "a.b/c", "a" * 128):
        expect(ck(good) is None, f"_check_api_ns 误拒 {good!r}：{ck(good)}")

    bad_url_ns = ["..", ".", "a%20b", "%20%20", "a+b", "a%2Bb", "a%23b", "a%2F%2Fb", "a%2F", "%2Fa",
                  "%2e%2e", "%2e", "a%5Cb", "a%00b", "a%01b", "a%7Fb", "%24SYS", "a" * 129, quote("测" * 43)]
    subroutes = ["/seats", "/seats/seedseat", "/messages", "/messages/abcd1234", "/routes/graph", "/group/messages"]
    for ns in bad_url_ns:
        for sub in subroutes:
            st, _, _, obj = _http(p, "GET", f"/api/ns/{ns}{sub}")
            expect(st == 400 and _b62_v2e(obj, "invalid_args", "bad_namespace"),
                   f"V-2-2 GET /api/ns/{ns}{sub} 应 400 invalid_args（bad_namespace），实得 {st} {str(obj)[:80]}")
        st, _, _, obj = _http(p, "POST", f"/api/ns/{ns}/read", body={"pad": "X" * 137}, headers=_csrf(p))
        expect(st == 400 and _b62_v2e(obj, "invalid_args", "bad_namespace"),
               f"V-2-2 POST /api/ns/{ns}/read 应 400 invalid_args（bad_namespace），实得 {st} {str(obj)[:80]}")

    for raw_ns, expect_ns in (("public", "public"), ("a%2Fb", "a/b"), ("a.b%2Fc", "a.b/c"),
                              ("mqtt-agent", "mqtt-agent"), ("a" * 128, "a" * 128)):
        st, _, _, obj = _http(p, "GET", f"/api/ns/{raw_ns}/seats")
        expect(st == 200 and (obj or {}).get("ns") == expect_ns, f"合法 ns {expect_ns} seats 应 200：{st}")
        for sub in ("/seats/seedseat", "/messages", "/routes/graph", "/group/messages"):
            st, _, _, _ = _http(p, "GET", f"/api/ns/{raw_ns}{sub}")
            expect(st != 400, f"V-2-2 合法 ns {expect_ns}{sub} 误返 400")
        st, _, _, obj = _http(p, "POST", f"/api/ns/{raw_ns}/read", body={}, headers=_csrf(p))
        expect(st == 200 and (obj or {}).get("marked") == 0, f"合法 ns {expect_ns} /read 应 200：{st} {obj}")

    st, _, _, obj = _http(p, "POST", "/api/ns/%2e%2e/read", body={"a": 1})
    expect(st == 403 and _b62_v2e(obj, "forbidden"), f"V-2-2 /read 无 CSRF 应 403 forbidden：{st} {obj}")

    # 真 TCP 同一 socket：顺序连发与流水线连发（400 带非 HTTP 噪声 body 后紧跟合法请求）
    for mode in ("sequential", "pipelined"):
        sock = socket.create_connection(("127.0.0.1", p), timeout=8)
        try:
            rf = sock.makefile("rb")
            for i, bad_path in enumerate(("/api/ns/%2e%2e/read", "/api/ns/%24SYS/read", "/api/ns/a%00b/read", "/api/ns/a%5Cb/read")):
                r1 = _raw_req_bytes(p, "POST", bad_path, (f"GARBAGE-NOT-HTTP-{i}-".encode() * 50), _csrf(p))
                r2 = _raw_req_bytes(p, "POST", "/api/ns/public/read", json.dumps({"ok": i}).encode(), _csrf(p))
                sock.sendall(r1 + r2 if mode == "pipelined" else r1)
                c1, h1, b1 = _raw_read_resp(rf)
                expect(c1 == 400 and _b62_v2e(json.loads(b1.decode("utf-8")), "invalid_args", "bad_namespace")
                       and h1.get("connection", "").lower() != "close", f"keep-alive {mode} 第{i}轮 bad 非 400 或断连：{c1} {h1}")
                if mode == "sequential":
                    sock.sendall(r2)
                c2, h2, b2 = _raw_read_resp(rf)
                obj2 = json.loads(b2.decode("utf-8")) if b2.startswith(b"{") else {}
                expect(c2 == 200 and obj2.get("marked") == 0 and "text/html" not in h2.get("content-type", ""),
                       f"keep-alive {mode} 第{i}轮后续请求串位：{c2} {b2[:100]!r}")
            rf.close()
        finally:
            sock.close()


def _pkce():
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")
    return verifier, challenge


def _mint_via_http(port, cid, redirect):
    verifier, challenge = _pkce()
    q = urlencode({"response_type": "code", "client_id": cid, "redirect_uri": redirect,
                   "code_challenge": challenge, "code_challenge_method": "S256", "state": "st"})
    st, rh, _, _ = _http(port, "GET", f"/oauth/authorize?{q}")
    expect(st == 302 and "location" in rh, f"GET /oauth/authorize 应 302：{st}")
    code = (parse_qs(urlsplit(rh["location"]).query).get("code") or [""])[0]
    expect(code.startswith("mqa_cd_"), f"302 缺有效 code：{rh['location'][:100]}")
    return code, verifier


def _token_http(port, cid, secret, fields):
    auth = "Basic " + base64.b64encode(f"{cid}:{secret}".encode()).decode("ascii")
    return _http(port, "POST", "/oauth/token", form=fields, headers={"Authorization": auth})


def _mcp_init(port, token):
    return _http(port, "POST", "/mcp", body={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                 headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})


def _exchange_ok(port, cid, secret, redirect, code, verifier):
    st, _, _, obj = _token_http(port, cid, secret, {
        "grant_type": "authorization_code", "code": code, "redirect_uri": redirect, "code_verifier": verifier})
    expect(st == 200 and isinstance(obj, dict) and "access_token" in obj, f"code 兑换应 200：{st} {str(obj)[:120]}")
    return obj


def _leg_v31(s: _WebSrv, root: Path) -> None:
    st = _mods().store
    d = root / "oauth-v31"
    d.mkdir(parents=True, exist_ok=True)
    s.gw.data = d
    st.config_set(d, True, s.origin)
    rec, secret = st.client_create(d, "b57-v31", "b57-oauth-m1", ["https://client.example/cb"])
    cid, redirect, base_now = rec["client_id"], "https://client.example/cb", 1_800_000_000.0
    clock = {"t": base_now}
    old_clock = st._set_clock_for_test(lambda: clock["t"])
    try:
        for offset in (61.0, 1800.0, 3599.0):
            clock["t"] = base_now
            code, verifier = _mint_via_http(s.port, cid, redirect)
            pair = _exchange_ok(s.port, cid, secret, redirect, code, verifier)
            acc, ref = pair["access_token"], pair["refresh_token"]
            s.audit.clear()
            clock["t"] = base_now + offset
            st.config_set(d, True, s.origin)  # >60s 触发 _save/_prune，验证墓碑未被清
            c_pre, _, _, _ = _mcp_init(s.port, acc)
            expect(c_pre == 200, f"V-3-1 重放前 access 应 200（offset={offset}）：{c_pre}")
            rcode, _, _, robj = _token_http(s.port, cid, secret, {
                "grant_type": "authorization_code", "code": code, "redirect_uri": redirect, "code_verifier": verifier})
            expect(rcode == 400 and (robj or {}).get("error") == "invalid_grant", f"重放应 400 invalid_grant：{rcode} {robj}")
            expect(any(a == "code_exchange" and kw.get("result_status") == "replay" for a, kw in s.audit),
                   f"V-3-1 offset={offset}s 审计应记 result_status=replay：{s.audit[-4:]}")
            c_post, ch, _, _ = _mcp_init(s.port, acc)
            expect(c_post == 401 and "www-authenticate" in ch, f"offset={offset}s 重放后原 access 应 /mcp 401：{c_post}")
            rf_st, _, _, _ = _token_http(s.port, cid, secret, {"grant_type": "refresh_token", "refresh_token": ref})
            expect(rf_st == 400, f"offset={offset}s 重放后原 refresh 续期应 400：{rf_st}")

        # 超 used_at + ACCESS_TTL_S 后墓碑过期，重放按普通 invalid 不再 replay
        clock["t"] = base_now
        code_x, ver_x = _mint_via_http(s.port, cid, redirect)
        _exchange_ok(s.port, cid, secret, redirect, code_x, ver_x)
        s.audit.clear()
        clock["t"] = base_now + 3601.0
        st.config_set(d, True, s.origin)
        rcode = _token_http(s.port, cid, secret, {
            "grant_type": "authorization_code", "code": code_x, "redirect_uri": redirect, "code_verifier": ver_x})[0]
        expect(rcode == 400 and any(a == "code_exchange" and kw.get("result_status") == "invalid" for a, kw in s.audit)
               and not any(kw.get("result_status") == "replay" for _, kw in s.audit),
               f"V-3-1 超 ACCESS_TTL_S 后应按过期清除（invalid 非 replay）：{s.audit[-4:]}")

        # 双池独立裁剪压测（活 300 + 墓碑 300 各自留 256 且按各自键排序）
        now_t = base_now
        clock["t"] = now_t

        def mk_code(i, used, exp):
            salt = secrets.token_hex(16)
            return {"salt": salt, "sha256": st._digest(salt, f"c-{i}-{used}"), "client_id": cid,
                    "redirect_uri": redirect, "challenge": "c" * 43, "method": "S256",
                    "resource": s.origin + "/mcp", "scope": "mcp:tools", "machine": "b57-oauth-m1",
                    "family_id": f"fam-{i}", "expires_at": exp, "used_at": used,
                    "created_at": int(used if used is not None else now_t)}

        live = [mk_code(i, None, now_t + 10 + i) for i in range(300)]
        tombs = [mk_code(1000 + i, now_t - 500 + i * 0.1, now_t - 560 + i * 0.1) for i in range(300)]
        data = {"version": 1, "config": {"enabled": True, "public_origin": s.origin},
                "clients": [], "codes": live + tombs, "access": [], "refresh": []}
        st._prune(data)
        gl = [r for r in data["codes"] if r["used_at"] is None]
        gt = [r for r in data["codes"] if r["used_at"] is not None]
        expect(len(data["codes"]) == 512 and len(gl) == 256 and len(gt) == 256
               and sorted(r["expires_at"] for r in gl) == sorted(r["expires_at"] for r in live)[-256:]
               and sorted(r["used_at"] for r in gt) == sorted(r["used_at"] for r in tombs)[-256:],
               f"V-3-1 双池独立 256 裁剪互挤或排序错：live={len(gl)} tomb={len(gt)}")
        edge = [mk_code(2000, now_t - 3599, now_t - 3600), mk_code(2001, now_t - 3600, now_t - 3660)]
        d2 = dict(data, codes=edge + live)
        st._prune(d2)
        expect([r["family_id"] for r in d2["codes"] if r["used_at"] is not None] == ["fam-2000"]
               and len([r for r in d2["codes"] if r["used_at"] is None]) == 256, "墓碑 used_at+ACCESS_TTL_S > now 边界错")

        # 单次真实 _save 落盘 300 活 + 300 墓碑 → load 严格 _rec_ok 全过且无新顶层键
        d3 = dict(data, codes=live + tombs, clients=st.load(d)["clients"])
        st._save(d, d3)
        loaded = st.load(d)
        expect(loaded is not None and len(loaded["codes"]) == 512
               and set(loaded.keys()) == {"version", "config", "clients", "codes", "access", "refresh"},
               "V-3-1 双池写盘后 load 失败或出现新顶层键（向后兼容破坏）")

        # 旧 mcp-oauth.json（带遗留 nonces）升级：现有 refresh 家族不丢且可续期
        clock["t"] = base_now
        code_old, ver_old = _mint_via_http(s.port, cid, redirect)
        pair_old = _exchange_ok(s.port, cid, secret, redirect, code_old, ver_old)
        raw_file = d / st.OAUTH_FILE
        raw = json.loads(raw_file.read_text(encoding="utf-8"))
        raw["nonces"] = [{"nonce": "legacy", "expires_at": base_now + 60}]
        fam = st._find(raw["refresh"], pair_old["refresh_token"])["family_id"]
        raw_file.write_text(json.dumps(raw), encoding="utf-8")
        clock["t"] = base_now + 120.0
        st_status, pair_new = st.refresh_exchange(d, pair_old["refresh_token"], cid)
        after = st.load(d)
        fam_rows = [r for r in (after["refresh"] if after else []) if r["family_id"] == fam]
        expect(st_status == "ok" and isinstance(pair_new, dict) and len(fam_rows) >= 2
               and any(not r.get("revoked") and r.get("rotated_at") is None for r in fam_rows),
               f"V-3-1 旧 mcp-oauth.json 升级丢 refresh 家族：status={st_status}")
        expect("nonces" not in json.loads(raw_file.read_text(encoding="utf-8")), "遗留 nonces 键未平滑剥离")
    finally:
        st._set_clock_for_test(old_clock)


def _leg_v32(s: _WebSrv, root: Path) -> None:
    m = _mods()
    st, flow = m.store, m.flow
    d = root / "oauth-v32"
    d.mkdir(parents=True, exist_ok=True)
    s.gw.data = d
    st.config_set(d, True, s.origin)
    rec, secret = st.client_create(d, "b57-v32", "b57-oauth-m2", ["https://client.example/cb"])
    cid, redirect = rec["client_id"], "https://client.example/cb"
    mk_rate = lambda cap: m.core.OAuthRateBucket(cap, 0.0, clock=lambda: 100.0)

    # 打满 authorize 桶（429）后合法 token 仍 200
    s.gw.oauth_rate, s.gw.oauth_token_rate = mk_rate(2.0), mk_rate(50.0)
    q = urlencode({"response_type": "code", "client_id": cid, "redirect_uri": redirect,
                   "code_challenge": _pkce()[1], "code_challenge_method": "S256"})
    codes = tuple(_http(s.port, "GET", f"/oauth/authorize?{q}")[0] for _ in range(3))
    st4, _, _, o4 = _http(s.port, "GET", f"/oauth/authorize?{q}")
    expect(codes == (302, 302, 429) and st4 == 429 and o4.get("error") == "rate-limited",
           f"V-3-2 authorize 桶打满应 429：{codes} {st4}")
    verifier, challenge = _pkce()
    st_c, code_m = st.authorize_issue(d, client_id=cid, redirect_uri=redirect, challenge=challenge,
                                      resource=s.origin + "/mcp", scope="mcp:tools", machine="b57-oauth-m2")
    expect(st_c == "ok", "铸 code 失败")
    pair = _exchange_ok(s.port, cid, secret, redirect, code_m, verifier)
    expect(pair["access_token"].startswith("mqa_at_"), "token 200 缺 access_token")

    # token 桶独立限速：合法 secret 3 次 200 后第 4 次 429 slow_down；错 secret/匿名 401 不耗桶
    # 注入全新策略表 probe 桶（隔离前序腿在同一 gw/remote 上的 probe 扣减；probe 限速仍在每次请求真实执行）
    s.gw.oauth_probe_rate = m.core.OAuthRateBucket(policy_key="oauth_probe")
    _pcp = int(m.core.OAuthRateBucket(policy_key="oauth_probe").capacity)
    _pb = m.core.OAuthRateBucket(policy_key="oauth_probe", clock=lambda: 100.0)
    expect(sum(1 for _ in range(_pcp + 5) if _pb.take()) == _pcp, "oauth_probe 策略桶打满后未拒绝")
    s.gw.oauth_token_rate = mk_rate(3.0)
    for i in range(12):
        r401, _, _, ob = _token_http(s.port, cid, "0" * 64, {"grant_type": "refresh_token", "refresh_token": "mqa_rt_x"})
        expect(r401 == 401 and ob.get("error") == "invalid_client", f"V-3-2 错 secret 应 401（第{i}次）：{r401} {ob}")
    r_anon = _http(s.port, "POST", "/oauth/token", form={"grant_type": "refresh_token", "refresh_token": "mqa_rt_x"})[0]
    expect(r_anon == 401, f"V-3-2 匿名请求应 401（非 429）：{r_anon}")
    cur_ref = pair["refresh_token"]
    for i in range(3):
        st_r, _, _, o_r = _token_http(s.port, cid, secret, {"grant_type": "refresh_token", "refresh_token": cur_ref})
        expect(st_r == 200 and "refresh_token" in o_r, f"V-3-2 错 secret 不应耗桶：第{i+1}次合法应 200，实得 {st_r} {o_r}")
        cur_ref = o_r["refresh_token"]
    st_lim, hdr_lim, _, o_lim = _token_http(s.port, cid, secret, {"grant_type": "refresh_token", "refresh_token": cur_ref})
    expect(st_lim == 429 and (o_lim or {}).get("error") == "slow_down" and hdr_lim.get("retry-after") == "10",
           f"V-3-2 打满 token 桶应 429 slow_down + Retry-After:10：{st_lim} {o_lim} {hdr_lim}")
    s.gw.oauth_rate = mk_rate(5.0)
    st_a_after = _http(s.port, "GET", f"/oauth/authorize?{q}")[0]
    expect(st_a_after == 302, f"V-3-2 token 桶打满连带 authorize 非 302：{st_a_after}")

    # _token_rate 实例懒建、setattr 持久、互不共享且不共享全局兜底
    gwa, gwb = NS(), NS()
    ra, rb = flow._token_rate(gwa), flow._token_rate(gwb)
    expect(getattr(gwa, "oauth_token_rate", None) is ra and flow._token_rate(gwa) is ra and ra is not rb
           and ra is not flow._FALLBACK_RATE and ra is not flow._FALLBACK_TOKEN_RATE
           and flow._token_rate(None) is flow._FALLBACK_TOKEN_RATE
           and flow._FALLBACK_TOKEN_RATE is not flow._FALLBACK_RATE, "V-3-2 _token_rate 实例懒建/隔离契约错")

    # revoke_token 无 False→True 变更跳过 _save
    v5, ch5 = _pkce()
    _, c5 = st.authorize_issue(d, client_id=cid, redirect_uri=redirect, challenge=ch5,
                               resource=s.origin + "/mcp", scope="mcp:tools", machine="b57-oauth-m2")
    st_ex, pair4 = st.exchange_code(d, c5, cid, redirect, s.origin + "/mcp", v5)
    expect(st_ex == "ok", f"store.exchange_code 失败：{st_ex}")
    acc4, ref4 = pair4["access_token"], pair4["refresh_token"]
    real_save, calls = st._save, {"n": 0}
    def spy_save(dd, data):
        calls["n"] += 1
        return real_save(dd, data)
    st._save = spy_save
    try:
        n1 = st.revoke_token(d, acc4, cid)
        calls["n"] = 0
        n2, n3 = st.revoke_token(d, acc4, cid), st.revoke_token(d, "mqa_at_" + "0" * 64, cid)
        n4, n5 = st.revoke_token(d, ref4, cid), st.revoke_token(d, ref4, cid)
        expect(n1 == 1 and n2 == 0 and n3 == 0 and n4 >= 1 and n5 == 0 and calls["n"] == 1,
               f"V-3-2 幂等 revoke 跳过 _save 失败：n={(n1, n2, n3, n4, n5)} saves={calls['n']}（仅 refresh 首撤应写 1 次）")
        st._save = real_save
        rec_o, _ = st.client_create(d, "other", "other-m", ["https://o.example/cb"])
        vo, cho = _pkce()
        _, co = st.authorize_issue(d, client_id=rec_o["client_id"], redirect_uri="https://o.example/cb",
                                   challenge=cho, resource=s.origin + "/mcp", scope="mcp:tools", machine="other-m")
        _, po = st.exchange_code(d, co, rec_o["client_id"], "https://o.example/cb", s.origin + "/mcp", vo)
        st._save = spy_save
        calls["n"] = 0
        n6 = st.revoke_token(d, po["access_token"], cid)
        expect(n6 == 0 and calls["n"] == 0
               and st.verify_access_token(d, {"Authorization": f"Bearer {po['access_token']}"}) is not None,
               "V-3-2 跨 client revoke 应 0 不写盘且原 token 有效")
    finally:
        st._save = real_save


def _leg_v41() -> None:
    expected_ver = _mods().http.MQTT_AGENT_VERSION
    probes_dir = REPO_ROOT / "tests" / "probes"
    p_b48, p_b51 = probes_dir / "b48_probe_fixture.cjs", probes_dir / "b51_webui_nav_speed_probe.cjs"
    p_b53, p_b6 = probes_dir / "b53_routes_star_helper.cjs", probes_dir / "batch6_mobile_drawer_probe.cjs"
    for p in (p_b48, p_b51, p_b53):
        r = subprocess.run(["node", "--check", str(p)], capture_output=True, text=True, timeout=30)
        expect(r.returncode == 0, f"V-4-1 node --check {p.name} 失败：{r.stderr[:200]}")
    expect(len(p_b51.read_bytes().splitlines()) <= 800, "V-4-1 b51 超 800 行")
    # 批66 R-5：去源码文本包含锚，动态真源行为验证统一交给下方 Node 实跑断言
    expect(len(Path(__file__).read_bytes().splitlines()) <= 800, "b57_light_debt.py 自身超 800 行")

    js = r"""
const assert = require('node:assert'), fs = require('node:fs'), path = require('node:path');
const f48 = require(process.argv[1]).makeFixture(), f53 = require(process.argv[2]).makeFixture();
function call(h, p) {
  let out = null, code = null;
  const res = { writableEnded: false, writeHead(c) { code = c; }, end(b) { out = JSON.parse(b); this.writableEnded = true; } };
  h({ method: 'GET', headers: {} }, res, p, new URL('http://127.0.0.1' + p));
  return { code, out };
}
assert.strictEqual(call(f48.handle, '/api/health').out.version, process.argv[3]);
assert.strictEqual(call(f53.handle, '/api/health').out.version, process.argv[3]);
const u48 = call(f48.handle, '/api/admin/update/status').out;
assert(u48.versions.current === process.argv[3] && u48.versions.latest === process.argv[3] && u48.versions.up_to_date);
const b51src = fs.readFileSync(process.argv[4], 'utf8');
assert(b51src.includes('version: VER'));
const s = b51src.indexOf('function truthVersion()'), e = b51src.indexOf('const VER = truthVersion();');
const fn = new Function('fs', 'path', '__dirname', b51src.slice(s, e) + '; return truthVersion();');
assert.strictEqual(fn(fs, path, path.dirname(process.argv[4])), process.argv[3]);
for (const f of [process.argv[1], process.argv[4], process.argv[2]]) {
  const src = fs.readFileSync(f, 'utf8');
  assert(!src.includes('1.13.0') && !src.includes('1.13.2'), '1.13.x hardcode remains in ' + f);
}
const b6src = fs.readFileSync(process.argv[5], 'utf8');
const bs = b6src.indexOf('function readVersion('), be = b6src.indexOf('function findBrowser()', bs);
assert(bs >= 0 && be > bs, 'readVersion block missing');
const rfn = new Function('fs', 'path', 'layoutOf', b6src.slice(bs, be) + '; return readVersion;')(fs, path, () => ({ code: process.argv[6] }));
assert.strictEqual(rfn({}), process.argv[3]);
assert(!rfn.toString().includes('EXPECTED_VERSION'), 'EXPECTED_VERSION still referenced');
console.log('V-4-1 probes OK ' + process.argv[3]);
"""
    r = subprocess.run(["node", "-e", js, str(p_b48), str(p_b53), expected_ver, str(p_b51),
                        str(p_b6), str(REPO_ROOT / "code")],
                       capture_output=True, text=True, timeout=40)
    expect(r.returncode == 0 and expected_ver in r.stdout,
           f"V-4-1 probe 动态版本实跑失败：{r.stdout} {r.stderr[:300]}")


def case_b57_light_debt(env) -> None:
    """矩阵入口：纯进程内 + 本地回环 HTTP（不依赖 scratch broker）。"""
    root = Path(env.tmp) / f"b57-ld-{secrets.token_hex(4)}"
    root.mkdir(parents=True, exist_ok=True)
    saved_oauth_env = os.environ.get("MCP_OAUTH_PUBLIC_ORIGIN")
    os.environ.pop("MCP_OAUTH_PUBLIC_ORIGIN", None)
    try:
        print("[b57-light-debt] V-1-5 agentc wake --target gemini ...")
        _leg_v15(root)
        print("[b57-light-debt] V-2-1 / V-2-2 软保留与 /api/ns 校验 + keep-alive ...")
        with _WebSrv(root / "http-api") as s:
            _leg_v21(s)
            _leg_v22(s)
        print("[b57-light-debt] V-3-1 / V-3-2 OAuth 双池墓碑与独立限速桶 ...")
        with _WebSrv(root / "http-oauth") as s:
            _leg_v31(s, root)
            _leg_v32(s, root)
        print("[b57-light-debt] V-4-1 probe 动态版本 ...")
        _leg_v41()
    finally:
        if saved_oauth_env is None:
            os.environ.pop("MCP_OAUTH_PUBLIC_ORIGIN", None)
        else:
            os.environ["MCP_OAUTH_PUBLIC_ORIGIN"] = saved_oauth_env
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    _tmp_root = Path(tempfile.mkdtemp(prefix="b57-light-debt-standalone-"))
    try:
        case_b57_light_debt(NS(tmp=_tmp_root))
        print("[b57-light-debt] PASS")
    finally:
        shutil.rmtree(_tmp_root, ignore_errors=True)
