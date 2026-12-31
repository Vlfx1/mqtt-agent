"""b62-v2-protocol-and-node：批 62 T1 协议落地与节点身份进程内守门格（供 W2 挂 fast，≤20s）。

纯进程内、零真实 broker/HTTP 监听/浏览器依赖；覆盖 spec §3.2 T1 判据：
  - V-1-1/V-1-2：受管错误信封（14 码/状态位绑定、D-8 豁免位、hint 非空、敏感键滤除、幂等）与三类豁免
    （`/api/health` 恒 200 现行形状且 `instance_id==holder`、OAuth RFC、`/mcp/wake/*` D-7 平铺、`/mcp` 精确）；
  - V-2-1：中心 CSRF 门 AST 零散落调用 + `do_POST`/`do_DELETE` 闸序与 3 特例 + 段边界/base/query +
    漏挂 CSRF 源码变异红锚；
  - V-2-2：`V2RateLimiter` 契约 B 返回/回填/封顶、30s 续租不误杀、per-token 单次计费、`wake_control` 与
    `too_many_streams` 分离、既有 5 处限速器读策略表；
  - 契约 A/D-9：`verify_machine_token`/`verify_access_token` auth_ctx 超集与 `audit_mcp` 冻结签名、
    脱敏防注入、零 secret/正文；V-3-1/V-3-2：`node_identity` 与节点三态字段、跨机/云端零本机 PID 探测及守卫变异红锚；
  - V-1-3/V-3-3：前端 `extractError`/401 广播/`Retry-After`、页面零 `payload.error` 直读、`innerHTML` 零新增。
"""
from __future__ import annotations

import ast
import base64
import hashlib
import inspect
import io
import json
import os
import re
import shutil
import tempfile
import textwrap
from pathlib import Path
from types import SimpleNamespace

if __name__ == "__main__":
    import sys as _sys
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in _sys.path:
            _sys.path.insert(0, _p)

from matrix.core import CaseError, expect
from matrix.paths import APP_DIR, ASSETS_DIR


def _raises(exc_type, fn, label: str) -> Exception:
    try:
        fn()
    except exc_type as exc:
        return exc
    except Exception as exc:  # noqa: BLE001
        raise CaseError(f"{label} 抛出非预期异常类型 {type(exc).__name__}：{exc}") from exc
    raise CaseError(f"{label} 预期抛 {exc_type.__name__} 但被静默放行")


class _W:
    def __init__(self) -> None:
        self.buf = bytearray()

    def write(self, data) -> None:
        self.buf.extend(data)

    def flush(self) -> None:
        pass


def _make_capture_handler(path: str = "/api/send", *, headers: dict | None = None,
                          body: bytes = b"", gw=None):
    """构造继承 HttpBase/ApiMixin 的内存捕获 handler（真实走 _json/do_POST 出口）。"""
    import webui_http as wh
    import webui_api as wa

    class _Cap(wh.HttpBase, wa.ApiMixin):
        def __init__(self):
            self.path, self.command = path, "POST"
            self.headers = dict(headers or {})
            self.gw, self.rfile = gw, io.BytesIO(body)
            self.wfile = _W()
            self._body_consumed = False
            self.close_connection = False
            self.client_address = ("127.0.0.1", 51234)
            self.status_code, self.sent_headers = None, {}

        def send_response(self, code, message=None):
            self.status_code = int(code)

        def send_header(self, key, value):
            self.sent_headers[str(key)] = str(value)

        def end_headers(self):
            pass

        def body_json(self):
            return json.loads(bytes(self.wfile.buf).decode("utf-8"))

    return _Cap()


def _fake_gw(auth_on: bool = True, auth_ok: bool = True, base: str = ""):
    from webui_auth import LoginLimiter
    sends = []
    gw = SimpleNamespace(
        args=SimpleNamespace(base=base, broker_host="127.0.0.1", broker_port=1883),
        data="", trusted_proxies=(), login_limiter=LoginLimiter(), send=None,
        auth_enabled=lambda: auth_on, _auth_ok=lambda _hdrs: auth_ok,
        _audit_denied_throttled=lambda *a, **k: None,
        _audit_admin=lambda *a, **k: None, _audit_manage=lambda *a, **k: None,
        password_mode=lambda: False, _password_login_ok=lambda _hdrs: False,
        _admin_token_current=lambda: "admin-token-for-cookie",
        auth_status=lambda: {"enabled": auth_on, "source": "test", "has_token": True},
        _auth_env_enabled=False)

    def _send(*a, **k):
        sends.append((a, k))
        return 200, {"ok": True, "sent": True}

    gw.send = _send
    gw._send_calls = sends
    return gw


# ═════════════════════════════════ V-1-1 / V-1-2 错误信封与豁免
def _leg_envelope() -> None:
    import v2_contract as vc

    cases = [ ("/api/spaces", 409, {"error": "seat_exists"}, None, 422, "semantic_conflict"), ("/api/seats/s", 409, {"error": "seat_online", "hint": "先离线"}, None, 422, "semantic_conflict"), ("/api/spaces/x", 403, {"error": "reserved_seat"}, None, 403, "forbidden"), ("/api/send", 400, {"error": "sender-not-allowed"}, None, 403, "forbidden"), ("/api/send", 403, {"error": "csrf"}, None, 403, "forbidden"), ("/api/send", 400, {"error": "bad-json"}, None, 400, "bad_request"), ("/api/send", 400, {"error": "bad-format"}, None, 400, "invalid_args"), ("/api/admin/mcp/tokens", 422, {"error": "bad-machine"}, None, 400, "invalid_args"), ("/api/group/send", 400, {"error": "ns-unknown", "ns": "nope"}, None, 404, "not_found"), ("/api/send", 409, {"error": "no-card"}, None, 404, "not_found"), ("/api/admin/mcp/tokens", 409, {"error": "machine-exists"}, None, 422, "semantic_conflict"), ("/api/admin/auth-mode", 422, {"error": "password-too-short"}, None, 400, "invalid_args"), ("/api/admin/update/rebuild", 422, {"error": "confirm-mismatch"}, None, 400, "invalid_args"), ("/api/admin/update/rebuild", 422, {"error": "image-not-allowed"}, None, 400, "invalid_args"), ("/api/admin/update/status", 502, {"error": "updater-unreachable"}, None, 502, "internal_error"), ("/api/admin/update/rebuild", 409, {"error": "busy"}, None, 429, "rate_limited"), ("/x", 405, {"error": "method_not_allowed"}, {"Allow": "POST"}, 405, "bad_request"), ("/x", 406, {"error": "not-acceptable"}, None, 406, "bad_request"), ("/x", 411, {"error": "length-required"}, None, 411, "bad_request"), ("/x", 415, {"error": "unsupported-media-type"}, None, 415, "bad_request"), ("/api/send", 429, {"error": "rate-limited"}, {"Retry-After": "7"}, 429, "rate_limited"), ("/api/send", 503, {"error": "broker-disconnected"}, None, 503, "broker_unavailable"), ("/api/send", 500, {"error": "write-failed"}, None, 500, "internal_error"), ("/api/events", 400, {"error": "limit must be int"}, None, 400, "invalid_args"), ("/api/metrics", 400, {"error": "window must be <int>h or <int>d"}, None, 400, "invalid_args"), ("/api/admin/rotate", 409, {"error": "password-mode", "hint": "改用 auth-mode"}, None, 422, "semantic_conflict"), ("/api/ns/a/events", 400, {"error": "bad_namespace", "detail": "含反斜杠"}, None, 400, "invalid_args"), ("/api/send", 401, {"error": "unauthorized"}, {"WWW-Authenticate": "Bearer"}, 401, "unauthorized"), ("/api/x", 500, {"error": "store-corrupt-xyz", "token": "SECRET_TOKEN_VALUE"}, None, 500, "internal_error"), ("/api/x", 400, {"message": "自定义错误消息", "error": "bad-format"}, None, 400, "invalid_args"), ("/api/x", 409, {"error": "ambiguous"}, None, 409, "ambiguous_target"), ]
    for path, code, obj, hdr, want_st, want_code in cases:
        h = _make_capture_handler(path)
        h.path = path + "?q=1"
        h._json(code, obj, hdr)
        body = h.body_json()
        expect(h.status_code == want_st, f"信封状态不符 {path} {code}: 得 {h.status_code} 期望 {want_st}（{body}）")
        expect(set(body.keys()) == {"ok", "error"} and body["ok"] is False,
               f"顶层形状应为 {{ok:false,error:{{...}}}}，实得 {body}")
        err = body["error"]
        expect(isinstance(err, dict) and "message" not in body, f"error 非对象或顶层残留 message：{body}")
        expect(err["code"] == want_code and err["code"] in vc.V2_ERROR_CATALOG,
               f"code 漂移：得 {err['code']} 期望 {want_code}")
        expect({"code", "message", "retryable", "hint"} <= set(err)
               and set(err) <= {"code", "message", "retryable", "hint", "details"},
               f"error 键集越界：{sorted(err)}")
        expect(isinstance(err["message"], str) and bool(err["message"]), f"message 须非空：{err}")
        expect(isinstance(err["hint"], str) and bool(err["hint"]), f"hint 须非空（永不为 null/空串）：{err}")
        expect(isinstance(err["retryable"], bool)
               and err["retryable"] is vc.V2_ERROR_CATALOG[err["code"]]["retryable"],
               f"retryable 与目录不一致：{err}")
        expect("SECRET_TOKEN_VALUE" not in json.dumps(body, ensure_ascii=False), f"敏感键未滤除：{body}")
        if want_st == 429:
            expect("Retry-After" in h.sent_headers, f"429 缺 Retry-After：{h.sent_headers}")
        if want_st == 401:
            expect(h.sent_headers.get("WWW-Authenticate") == "Bearer", f"401 丢 WWW-Authenticate：{h.sent_headers}")
        if want_st == 405:
            expect(h.sent_headers.get("Allow") == "POST", f"405 丢 Allow：{h.sent_headers}")
        if path == "/api/ns/a/events":
            expect(err.get("details", {}).get("detail") == "含反斜杠", f"detail 上下文丢失：{err}")

    h = _make_capture_handler("/api/x")
    env = vc.make_error_envelope("not_found", "席位不存在", hint="核对 id")
    h._json(404, env)
    expect(h.status_code == 404 and h.body_json() == env, f"v2 信封幂等失败：{h.body_json()}")
    h2 = _make_capture_handler("/api/x")
    h2._json(403, vc.make_error_envelope("forbidden", "无权", hint="换凭据",
             details={"token": "SECRET_DETAIL_VAL", "ns": "ok-ns"}))
    d2, b2 = h2.body_json()["error"].get("details", {}), json.dumps(h2.body_json(), ensure_ascii=False)
    expect(d2.get("ns") == "ok-ns" and "token" not in d2 and "SECRET_DETAIL_VAL" not in b2,
           f"v2 信封 details 敏感键未滤除：{b2}")


def _leg_exemptions(env) -> None:
    for connected in (True, False):
        hub = SimpleNamespace(current_seq=lambda: 7, epoch="ep1")
        gw = SimpleNamespace(
            connected=SimpleNamespace(is_set=lambda: connected),
            args=SimpleNamespace(base="", broker_host="127.0.0.1", broker_port=1883),
            holder="12345-abcd1234", client_id="cid-x", pool={}, archive=SimpleNamespace(counts=lambda: 0),
            last_update="2026-12-27T00:00:00+08:00", hub=hub,
            _subscribed=set(), auth_status=lambda: {"enabled": True})
        h = _make_capture_handler("/api/health", gw=gw)
        h._api("/api/health", {})
        body = h.body_json()
        expect(h.status_code == 200 and "error" not in body,
               f"/api/health 必须恒 200 且无 error（connected={connected}）：{h.status_code} {body}")
        expect(body["instance_id"] == gw.holder and body["holder"] == gw.holder
               and body["ok"] is connected and {"version", "auth", "mqtt"} <= set(body),
               f"/api/health 字段契约漂移：{body}")

    raw_cases = [
        ("/oauth/token", 400, {"error": "invalid_grant"}, 400),
        ("/oauth/revoke", 401, {"error": "invalid_client"}, 401),
        ("/oauth/register", 400, {"error": "invalid_client_metadata"}, 400),
        ("/.well-known/oauth-authorization-server", 404, {"error": "not-found"}, 404),
        ("/mcp/wake/backlog", 400, {"ok": False, "error": {"code": "bad_cursor", "message": "bad cursor", "retryable": False, "hint": ""}}, 400),
        ("/mcp/wake/lease", 409, {"ok": False, "error": {"code": "lease_conflict", "message": "lease conflict", "retryable": True, "hint": "stop old agentd", "details": {"seat": "s@n"}}}, 409),
        ("/mcp/wake/stream", 429, {"ok": False, "error": {"code": "too_many_streams", "message": "too many streams", "retryable": True, "hint": "", "details": {"retry_after_ms": 1000}}}, 429),
        ("/mcp", 401, {"error": "unauthorized"}, 401),
    ]
    for path, code, obj, want_st in raw_cases:
        h = _make_capture_handler(path)
        snapshot = json.dumps(obj, ensure_ascii=False, sort_keys=True)
        h._json(code, obj, {"Allow": "GET"} if path.endswith("lease") else None)
        expect(h.status_code == want_st, f"豁免路径状态位被改：{path} -> {h.status_code}")
        got = json.loads(bytes(h.wfile.buf).decode("utf-8"))
        expect(json.dumps(got, ensure_ascii=False, sort_keys=True) == snapshot,
               f"豁免路径错误体被篡改（{path}）：{got}")

    from webui_http_pages import is_error_envelope_exempt_path as ex
    expect(ex("/mcp") is True and ex("/mcp-foo") is False and ex("/mcp/wake/ack") is True,
           "is_error_envelope_exempt_path 对 /mcp 精确性或 /mcp-foo 判定错误")


# ═════════════════════════════════ V-2-1 中心 CSRF 路由门与红锚
def _leg_csrf() -> None:
    import webui_api as wa

    def _calls(fn, attr):
        return [n.lineno for n in ast.walk(fn) if isinstance(n, ast.Call)
                and isinstance(n.func, ast.Attribute) and n.func.attr == attr]

    for py in sorted(APP_DIR.glob("webui_*.py")):
        calls = []
        for node in ast.walk(ast.parse(py.read_text(encoding="utf-8"), filename=str(py))):
            if isinstance(node, ast.Call):
                f = node.func
                name = f.id if isinstance(f, ast.Name) else (f.attr if isinstance(f, ast.Attribute) else "")
                if name == "_csrf_ok":
                    calls.append(node.lineno)
        if py.name == "webui_http.py":
            expect(len(calls) == 1, f"webui_http.py 只允许中心门内 1 次 _csrf_ok，实得 {calls}")
        else:
            expect(not calls, f"{py.name} 仍存在手写散落 _csrf_ok 调用：{calls}")

    api_tree = ast.parse((APP_DIR / "webui_api.py").read_text(encoding="utf-8"))
    mixin = next(n for n in api_tree.body if isinstance(n, ast.ClassDef) and n.name == "ApiMixin")
    methods = {n.name: n for n in mixin.body if isinstance(n, ast.FunctionDef)}
    for mname in ("do_POST", "do_DELETE"):
        fn = methods[mname]
        gate, auth = _calls(fn, "_csrf_route_gate"), _calls(fn, "_require_auth")
        disp = _calls(fn, "handle_post" if mname == "do_POST" else "handle_delete")
        expect(len(gate) == 1, f"{mname} 中心 CSRF 门调用应恰 1 次，实得 {gate}")
        expect(auth and min(auth) < gate[0], f"{mname} 必须先 _require_auth 后 _csrf_route_gate（401 先于 403）")
        expect(not disp or gate[0] < min(disp), f"{mname} 门必须早于业务分发：gate={gate} disp={disp}")

    boundary_cases = [
        ("/mcp", "POST", {}, "", True),
        ("/mcp/wake/lease", "POST", {}, "", True),
        ("/mcp-foo", "POST", {}, "", False),
        ("/mcpfoo", "POST", {}, "", False),
        ("/api/admin/login", "POST", {}, "", True),
        ("/api/admin/login?next=%2F", "POST", {}, "", True),
        ("/api/admin/login-sub", "POST", {}, "", False),
        ("/oauth/token", "POST", {}, "", True),
        ("/wake/sub", "POST", {}, "", True),
        ("/base/api/admin/login", "POST", {}, "/base", True),
        ("/base/api/send", "POST", {}, "/base", False),
        ("/api/send", "DELETE", {}, "", False),
        ("/api/send", "PUT", {}, "", False),
        ("/api/send", "POST", {"Origin": "http://127.0.0.1:8080", "Host": "127.0.0.1:8080", "X-WebUI": "1"}, "", True),
        ("/api/send", "POST", {"Origin": "http://evil.example", "Host": "127.0.0.1:8080", "X-WebUI": "1"}, "", False),
        ("/api/send", "POST", {"Host": "127.0.0.1:8080", "X-WebUI": "1"}, "", False),
        ("/api/send", "POST", {"Origin": "http://127.0.0.1:8080", "Host": "127.0.0.1:8080", "X-WebUI": "0"}, "", False),
        ("/api/send", "GET", {}, "", True),
    ]
    for path, method, hdrs, base, want in boundary_cases:
        h = _make_capture_handler(path, headers=hdrs, gw=_fake_gw(True, True, base))
        got = h._csrf_route_gate(path, method)
        expect(got is want, f"CSRF 门判定错：{method} {path} base={base} 得 {got} 期望 {want}")
        if not want:
            expect(h.status_code == 403 and h.body_json()["error"]["code"] == "forbidden",
                   f"中心门拒绝应写 403 forbidden：{h.status_code} {h.body_json()}")

    # 闸序与 3 项合法特例（真实 do_POST/do_DELETE 黑盒）
    gw = _fake_gw(auth_on=True, auth_ok=False)
    h = _make_capture_handler("/api/send", body=b"{}", gw=gw)
    h.do_POST()
    expect(h.status_code == 401 and h.body_json()["error"]["code"] == "unauthorized"
           and "WWW-Authenticate" in h.sent_headers and not gw._send_calls,
           f"未登录 /api/send 应先 401：{h.status_code} {h.body_json()}")
    for method in ("POST", "DELETE"):
        gw = _fake_gw(True, True)
        h = _make_capture_handler("/api/send", headers={"Content-Length": "2"}, body=b"{}", gw=gw)
        getattr(h, f"do_{method}")()
        expect(h.status_code == 403 and h.body_json()["error"]["code"] == "forbidden" and not gw._send_calls,
               f"已登录 {method} 缺 CSRF 应 403 零下游：{h.status_code} {h.body_json()}")
    hdrs_ok = {"Origin": "http://127.0.0.1:51234", "Host": "127.0.0.1:51234", "X-WebUI": "1", "Content-Length": "2"}
    gw = _fake_gw(True, True)
    h = _make_capture_handler("/api/send", headers=hdrs_ok, body=b"{}", gw=gw)
    h.do_POST()
    expect(h.status_code == 200 and len(gw._send_calls) == 1,
           f"带合法 CSRF 应放行到下游：{h.status_code} {h.body_json()}")
    for p in ("/api/admin/login", "/api/admin/logout", "/api/admin/rotate"):
        h = _make_capture_handler(p, body=b"{}", gw=_fake_gw(False, False))
        h.do_POST()
        expect(h.status_code == 404 and h.body_json()["error"]["code"] == "not_found",
               f"off 态 {p} 应 404 特例：{h.status_code} {h.body_json()}")
    h = _make_capture_handler("/api/admin/auth-mode", body=b"{}", gw=_fake_gw(False, False))
    h.do_POST()
    expect(h.status_code == 403 and h.body_json()["error"]["code"] == "forbidden",
           f"off 态 auth-mode 缺 CSRF 应 403：{h.status_code}")
    h2 = _make_capture_handler("/api/admin/auth-mode", headers=hdrs_ok, body=b"{}", gw=_fake_gw(False, False))
    h2.do_POST()
    expect(h2.status_code == 400 and h2.body_json()["error"]["code"] == "invalid_args",
           f"off 态 auth-mode 带 CSRF 应到 body 校验 400：{h2.status_code} {h2.body_json()}")
    h = _make_capture_handler("/api/admin/login", body=b"{}", gw=_fake_gw(True, True))
    h.do_POST()
    expect(h.status_code == 200 and h.body_json().get("ok") is True, f"login POST 不应被 CSRF 拦：{h.status_code}")

    for p in ("/mcp", "/mcp-foo"):
        called = []
        orig_mcp = wa.handle_mcp_post

        def _stub(handler, gw_, *a, **k):
            called.append(handler.path)
            return handler._json(200, {"ok": True, "mcp_reached": True})

        wa.handle_mcp_post = _stub
        try:
            h = _make_capture_handler(p, body=b"{}", gw=_fake_gw(True, True))
            h.do_POST()
        finally:
            wa.handle_mcp_post = orig_mcp
        if p == "/mcp":
            expect(len(called) == 1 and h.status_code == 200 and h.body_json().get("mcp_reached") is True,
                   "/mcp 应走早分流直达 MCP handler，不被 WebUI CSRF 拦")
        else:
            expect(not called and h.status_code == 403 and h.body_json()["error"]["code"] == "forbidden",
                   f"/mcp-foo 必须被中心 CSRF 门拦截：{h.status_code} {h.body_json()}")

    # 未门控源码 AST 变异红锚：摘掉 do_POST 中心 CSRF 门 → 无 CSRF 写直达下游
    _tree_d = ast.parse(Path(wa.__file__).read_text(encoding="utf-8")); _dhits = 0
    for _fn in ast.walk(_tree_d):
        if isinstance(_fn, ast.FunctionDef) and _fn.name == "do_POST":
            for _node in ast.walk(_fn):
                if (isinstance(_node, ast.If) and isinstance(_node.test, ast.UnaryOp)
                        and isinstance(_node.test.op, ast.Not)
                        and isinstance(_node.test.operand, ast.Call)
                        and isinstance(_node.test.operand.func, ast.Attribute)
                        and _node.test.operand.func.attr == "_csrf_route_gate"):
                    _node.test = ast.Constant(value=False); _dhits += 1
    expect(_dhits == 1, f"漏挂 CSRF 红锚失效：AST 命中 {_dhits} 次（应恰 1）")
    ast.fix_missing_locations(_tree_d)
    _dfn = next(n for n in ast.walk(_tree_d)
                if isinstance(n, ast.FunctionDef) and n.name == "do_POST")
    _dfn.decorator_list = []
    _dmod = ast.Module(body=[_dfn], type_ignores=[]); ast.fix_missing_locations(_dmod)
    mut_code = compile(_dmod, "<b62-csrf-omit-mut>", "exec")

    def _run_post_without_csrf(fn):
        gw_m = _fake_gw(True, True)
        h_m = _make_capture_handler("/api/send", headers={"Content-Length": "2"}, body=b"{}", gw=gw_m)
        fn(h_m)
        return h_m.status_code, len(gw_m._send_calls)

    orig_st, orig_sends = _run_post_without_csrf(wa.ApiMixin.do_POST)
    expect(orig_st == 403 and orig_sends == 0, f"原 do_POST 无 CSRF 基线应 403 零投递：{orig_st}/{orig_sends}")
    ns = dict(wa.ApiMixin.do_POST.__globals__)
    exec(mut_code, ns)
    mut_st, mut_sends = _run_post_without_csrf(ns["do_POST"])
    expect(mut_st != 403 and mut_sends == 1,
           f"漏挂 CSRF 变异后下游仍被拦（红锚无判别力）：st={mut_st} sends={mut_sends}")
    orig_st2, orig_sends2 = _run_post_without_csrf(wa.ApiMixin.do_POST)
    expect(orig_st2 == 403 and orig_sends2 == 0, "还原校验失败：原 do_POST 被污染")
    print(f"      · CSRF 门：零散落调用 + 18 边界 + 3 特例 + 漏挂门变异红锚（原 {orig_st}/0 → 变异 {mut_st}/{mut_sends} 投递）PASS")


# ═════════════════════════════════ V-2-2 统一限速与 wake_control
def _leg_rate_limit() -> None:
    import webui_auth as wa
    import webui_gateway as wg_mod
    import webui_mcp_enroll as we
    import webui_mcp_oauth_core as wc
    import webui_mcp_oauth_flow as wf
    import webui_wake as wk
    import webui_wake_hub as whub
    import v2_contract as vc
    from webui_auth import V2RateLimiter

    expect("policy" in inspect.signature(V2RateLimiter).parameters, "V2RateLimiter 缺 policy 参数")
    t = [1000.0]
    pol = {"wake_control": {"capacity": 3.0, "refill_per_s": 1.0, "http_status": 429},
           "mcp_tools_call": {"capacity": 2.0, "refill_per_s": 0.5, "http_status": 429}}
    rl = V2RateLimiter(policy=pol, clock=lambda: t[0])
    for i in range(3):
        ok, ra = rl.check("wake_control", "tok:A")
        expect(ok is True and ra == 0.0 and isinstance(ra, float), f"前 3 次应 (True, 0.0)：{(ok, ra)}")
    ok4, ra4 = rl.check("wake_control", "tok:A")
    expect(ok4 is False and isinstance(ra4, float) and 1.0 <= ra4 <= 2.0, f"第 4 次应 (False, 1..2)：{(ok4, ra4)}")
    ok_b, _ = rl.check("wake_control", "tok:B")
    expect(ok_b is True, "tok:A 超限不应影响 tok:B（per-token 隔离）")
    t[0] += ra4
    ok_refill, _ = rl.check("wake_control", "tok:A")
    expect(ok_refill is True, f"经过 retry_after 后未回填：ra={ra4}")
    rl_cap = V2RateLimiter(policy={"wake_control": {"capacity": 1.0, "refill_per_s": 0.05}}, clock=lambda: 0.0)
    rl_cap.check("wake_control", "tok:Z")
    ok_c, ra_c = rl_cap.check("wake_control", "tok:Z")
    expect(ok_c is False and ra_c == 2.0, f"wake_control retry_after 未封顶 2.0s：{ra_c}")
    expect(V2RateLimiter().policy is vc.V2_RATE_LIMIT_POLICY, "默认 V2RateLimiter 未消费 V2_RATE_LIMIT_POLICY")

    t3 = [0.0]
    rl_renew = V2RateLimiter(clock=lambda: t3[0])
    for i in range(20):
        ok_r, ra_r = rl_renew.check("wake_control", "tok:renew-bot")
        expect(ok_r is True and ra_r == 0.0, f"第 {i} 次 30s 周期续租被误杀：{(ok_r, ra_r)}")
        t3[0] += 30.0

    calls = []

    class _SpyLim:
        def check(self, bucket, key):
            calls.append((bucket, key))
            return False, 1.2

    class _WH:
        def __init__(self):
            self.headers, self.hdrs, self.wfile = {}, {}, _W()
            self._body_consumed, self.status_code = True, None

        def send_response(self, c): self.status_code = c
        def send_header(self, k, v): self.hdrs[k] = v
        def end_headers(self): pass

    fake_gw = SimpleNamespace(v2_limiter=_SpyLim())
    hh = _WH()
    auth = {"token_id": "tok12345678", "machine": "m1", "remote": "127.0.0.1"}
    r_ok = wk._wake_control_ok(hh, fake_gw, auth, "wake_lease", "/mcp/wake/lease")
    expect(r_ok is False and calls == [("wake_control", "tok:tok12345678")],
           f"wake_control 桶键必须 per-token 单次计费：{calls}")
    body = json.loads(bytes(hh.wfile.buf).decode("utf-8"))
    expect(hh.status_code == 429 and body.get("error", {}).get("code") == "rate_limited" and body.get("error", {}).get("details", {}).get("retry_after_ms") in (1000, 2000) and hh.hdrs.get("Retry-After") in ("1", "2"),
           f"wake 429 应嵌套 rate_limited + Retry-After 1..2s：{hh.status_code} {body} {hh.hdrs}")
    calls.clear()
    expect(wk._wake_control_ok(_WH(), fake_gw, auth, "wake_stream", "/mcp/wake/stream") is True and not calls,
           "stream 不应消耗 wake_control 令牌桶")
    expect(wk._wake_control_ok(_WH(), SimpleNamespace(), auth, "wake_lease", "/mcp/wake/lease") is True,
           "fake gw 无 v2_limiter 时应安全兜底放行")

    expect(wa.LOGIN_MAX_FAILS == vc.V2_RATE_LIMIT_POLICY["login"]["max_fails"]
           and float(wa.LOGIN_FAIL_WINDOW) == float(vc.V2_RATE_LIMIT_POLICY["login"]["window_s"])
           and float(wa.LOGIN_LOCK_SECONDS) == float(vc.V2_RATE_LIMIT_POLICY["login"]["lock_s"]),
           "LoginLimiter 参数未读策略表 login")
    expect(whub.MAX_STREAMS == vc.V2_RATE_LIMIT_POLICY["wake_streams"]["max_streams"]
           and whub.MAX_STREAMS_PER_MACHINE == vc.V2_RATE_LIMIT_POLICY["wake_streams"]["max_streams_per_machine"],
           "wake_streams 参数未读策略表")
    expect(we._PENDING_CAP == vc.V2_RATE_LIMIT_POLICY["mcp_enroll_pending"]["capacity"]
           and we._IP_LIMIT == vc.V2_RATE_LIMIT_POLICY["mcp_enroll_ip"]["limit"],
           "mcp_enroll 参数未读策略表")
    ob = wc.OAuthRateBucket()
    expect(ob.capacity == vc.V2_RATE_LIMIT_POLICY["oauth_authorize"]["capacity"]
           and ob.refill == vc.V2_RATE_LIMIT_POLICY["oauth_authorize"]["refill_per_s"],
           "OAuthRateBucket 默认参数未读策略表")
    pb = wf._probe_rate(SimpleNamespace(), SimpleNamespace(_remote_real=lambda: "10.99.0.1"))
    expect(pb.capacity == vc.V2_RATE_LIMIT_POLICY["oauth_probe"]["capacity"], "oauth_probe 桶未读策略表")
    import webui_server as _wsrv
    with tempfile.TemporaryDirectory(prefix="b62-gw-limiter-") as _td:
        _gw = _wsrv.Gateway(SimpleNamespace(data=_td, broker_host="127.0.0.1", broker_port=1883))
        try:
            expect(isinstance(_gw.v2_limiter, wg_mod.V2RateLimiter),
                   f"GatewayCore.__init__ 未挂载 V2RateLimiter：{type(_gw.v2_limiter)!r}")
        finally:
            _gw.archive.close()
    print("      · 限速：令牌桶/封顶/per-token + 30s 续租不误杀 + wake_control/stream 分桶 + 5 处读表 PASS")


# ═════════════════════════════════ 契约 A auth_ctx 与强审计
def _leg_auth_audit(env) -> None:
    import webui_mcp_auth as wma
    import webui_mcp_oauth_store as wos
    from webui_mcp_oauth_core import DEFAULT_SCOPE, PUBLIC_ORIGIN_ENV

    params = list(inspect.signature(wma.audit_mcp).parameters.values())
    pos_names = [p.name for p in params if p.kind == p.POSITIONAL_OR_KEYWORD]
    kw_names = {p.name for p in params if p.kind == p.KEYWORD_ONLY}
    expect(pos_names == ["machine", "token_id", "actor", "tool", "result"], f"audit_mcp 位置参数漂移：{pos_names}")
    expect(kw_names == {"remote", "http_status", "auth_ctx", "msg_id", "target"}, f"audit_mcp kw-only 漂移：{kw_names}")

    lines = []
    old_log = wma.log
    wma.log = lambda s: lines.append(str(s))
    try:
        wma.audit_mcp("m1", "tid12345", "ns/seat-a", "bus_send", "ok", remote="127.0.0.1", http_status=200)
        wma.audit_mcp("m2", "tid99999", "ns/seat-b", "bus_send", "ok",
                      auth_ctx={"auth_mode": "oauth", "client_id": "mqa_cid_0123456789abcdef",
                                "token": "RAW_SECRET_SHOULD_NEVER_APPEAR"},
                      msg_id="abcdef0123456789abcdef0123456789", target="ns/target-b")
        wma.audit_mcp("m3", "t3", "ns/seat\nFAKE_NEWLINE", "t", "r", target="x" * 200)
    finally:
        wma.log = old_log
    expect(len(lines) == 3, f"audit_mcp 应输出 3 行，实得 {len(lines)}")
    expect("auth_mode=machine-token" in lines[0] and "client_id=-" in lines[0] and " msg_id=" not in lines[0],
           f"缺省 auth_ctx 回落格式不符：{lines[0]}")
    expect("auth_mode=oauth" in lines[1] and "client_id=mqa_cid_0123456789abcdef" in lines[1]
           and "msg_id=abcdef0123456789abcdef0123456789" in lines[1]
           and "target=ns/target-b" in lines[1] and "actor=ns/seat-b" in lines[1],
           f"OAuth 强审计字段缺失：{lines[1]}")
    expect("RAW_SECRET_SHOULD_NEVER_APPEAR" not in lines[1], "审计泄露 auth_ctx 内 secret")
    third = lines[2]
    expect("\n" not in third and "FAKE_NEWLINE" in third, f"审计防换行注入失败：{third!r}")
    m_t = re.search(r" target=(\S*)", third)
    expect(m_t and len(m_t.group(1)) <= 96, f"target 未按 ≤96 截断：{m_t and len(m_t.group(1))}")

    tmp_root = Path(tempfile.mkdtemp(prefix="b62-audit-", dir=str(env.tmp)))
    try:
        md = tmp_root / "mtok"
        rec, raw_tok = wma.issue_machine_token(md, "machine-node-1")
        got = wma.verify_machine_token(md, {"Authorization": f"Bearer {raw_tok}"})
        expect(isinstance(got, dict) and got.get("machine") == "machine-node-1"
               and got.get("token_id") == rec["token_id"]
               and got.get("auth_mode") == "machine-token" and got.get("client_id") is None
               and isinstance(got.get("node_name"), str) and got["node_name"],
               f"verify_machine_token 超集不符：{got}")
        expect(raw_tok not in json.dumps(got), "verify_machine_token 返回值含明文 token")
        expect(wma.verify_machine_token(md, {"Authorization": "Bearer bad"}) is None, "非法 machine token 未拒绝")
        _olt, _onn = wma._load_tokens, wma.local_node_name
        try:
            _tbl = _olt(md)
            _tbl["tokens"][0]["machine"] = ""
            wma._load_tokens, wma.local_node_name = (lambda _p: _tbl), (lambda: "fn-node-x")
            _g2 = wma.verify_machine_token(md, {"Authorization": f"Bearer {raw_tok}"})
        finally:
            wma._load_tokens, wma.local_node_name = _olt, _onn
        expect(_g2 and _g2.get("node_name") == "fn-node-x",
               f"node_name 空 machine 未回落 local_node_name()：{_g2}")

        od = tmp_root / "oauth"
        old_env = os.environ.get(PUBLIC_ORIGIN_ENV)
        os.environ[PUBLIC_ORIGIN_ENV] = "https://mcp.example.test"
        try:
            wos.config_set(od, True, "https://mcp.example.test")
            crec, _csec = wos.client_create(od, "b62-test-client", "oauth-node-mac", ["https://mcp.example.test/cb"])
            verifier = "v" * 64
            challenge = base64.urlsafe_b64encode(
                hashlib.sha256(verifier.encode("ascii")).digest()).decode("ascii").rstrip("=")
            st, code = wos.authorize_issue(
                od, client_id=crec["client_id"], redirect_uri="https://mcp.example.test/cb",
                challenge=challenge, resource="https://mcp.example.test/mcp",
                scope=DEFAULT_SCOPE, machine="oauth-node-mac")
            expect(st == "ok" and code, f"authorize_issue 失败：{st}")
            st2, pair = wos.exchange_code(od, code, crec["client_id"], "https://mcp.example.test/cb",
                                          "https://mcp.example.test/mcp", verifier)
            expect(st2 == "ok" and pair, f"exchange_code 失败：{st2}")
            atok = pair["access_token"]
            oa = wos.verify_access_token(od, {"Authorization": f"Bearer {atok}"})
        finally:
            if old_env is None:
                os.environ.pop(PUBLIC_ORIGIN_ENV, None)
            else:
                os.environ[PUBLIC_ORIGIN_ENV] = old_env
        expect(isinstance(oa, dict) and oa.get("auth_mode") == "oauth"
               and oa.get("client_id") == crec["client_id"] and oa.get("node_name") == "oauth-node-mac"
               and isinstance(oa.get("machine"), str) and isinstance(oa.get("token_id"), str),
               f"verify_access_token OAuth 超集不符：{oa}")
        expect(atok not in json.dumps(oa), "verify_access_token 返回值含明文 token")
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)
    expect(not tmp_root.exists(), f"audit 临时目录未清理干净：{tmp_root}")
    print("      · auth_ctx/audit_mcp：冻结签名 + 字段脱敏防注入 + 双 verify 超集贯通 PASS")


# ═════════════════════════════════ 契约 D 节点身份与零 PID 探测
def _leg_node_identity(env) -> None:
    import bus_ops
    import common_config as cc
    import common_proto as cp
    import occupancy
    import webui_seat_view as sv
    from node_identity import (can_probe_local_pid, infer_connection_mode,
                               infer_machine_local, local_instance_id, local_node_name)
    from v2_addressing import validate_instance_id
    from common_config import machine_id as real_mid

    keys = ("MQTT_AGENT_INSTANCE_ID", "MQTT_AGENT_NODE_NAME")
    saved = {k: os.environ.get(k) for k in keys}
    try:
        os.environ.pop("MQTT_AGENT_INSTANCE_ID", None)
        expect(local_instance_id() == "local", "缺省 instance_id 应为 'local'")
        os.environ["MQTT_AGENT_INSTANCE_ID"] = ""
        expect(local_instance_id() == "local", "空串 instance_id 应回落 'local'")
        os.environ["MQTT_AGENT_INSTANCE_ID"] = "inst-0123456789ab"
        expect(local_instance_id() == "inst-0123456789ab", "运行时改 env 未即时生效")
        for bad in ("bad id with space!", "inst-XYZ", "@bad", "bad/slash", "   ", " bad ", "local "):
            os.environ["MQTT_AGENT_INSTANCE_ID"] = bad
            _raises(ValueError, local_instance_id, f"非法 instance_id {bad!r} 应 fail-closed")
        os.environ.pop("MQTT_AGENT_NODE_NAME", None)
        n0 = local_node_name()
        expect(isinstance(n0, str) and bool(n0), f"local_node_name 缺省应非空：{n0!r}")
        os.environ["MQTT_AGENT_NODE_NAME"] = "my-node-x"
        expect(local_node_name() == "my-node-x", "MQTT_AGENT_NODE_NAME 未生效")
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    expect(infer_connection_mode({"connection_mode": "federated"}, {}) == "federated", "显式 federated 未透传")
    expect(infer_connection_mode({}, {"connection_mode": "cloud-wake"}) == "cloud-wake", "status cloud-wake 优先")
    expect(infer_connection_mode({}, {"holder": "cloud-abcd1234"}) == "cloud-wake", "holder=cloud- 应推 cloud-wake")
    expect(infer_connection_mode({}, {"holder": "1234-abcd"}) == "local", "默认应为 local")
    for cm, ml, want in [("local", True, True), ("local", False, False), ("local", None, False),
                         ("cloud-wake", True, False), ("cloud-wake", None, False),
                         ("federated", True, False), ("federated", None, False)]:
        expect(can_probe_local_pid(cm, ml) is want, f"can_probe_local_pid({cm},{ml}) 应 {want}")
    expect(infer_machine_local({}, {}, my_machine_id="abcd1234", my_instance_id="local",
                               connection_mode="local") is None, "缺 machine 应 None")
    expect(infer_machine_local({}, {"machine": "abcd1234"}, my_machine_id="abcd1234",
                               my_instance_id="local", connection_mode="local") is True, "同机 8hex 应 True")
    expect(infer_machine_local({}, {"machine": "deadbeef", "instance_id": "other-i"}, my_machine_id="deadbeef",
                               my_instance_id="local", connection_mode="local") is False, "异 instance_id 应 False")

    cfg = SimpleNamespace(agent_id="s1", namespace="demo", agent_name="S1", worktree="wt",
                          capabilities=[], description="", broadcast=False, mode="pull",
                          heartbeat_seconds=300, status_ttl_hours=24)
    card = cp.card_payload(cfg)
    st = cp.status_payload(cfg, online=True, holder="12345-abc")
    for d in (card, st):
        validate_instance_id(d["instance_id"])
        expect(isinstance(d["node_name"], str) and d["node_name"]
               and d["connection_mode"] in ("local", "cloud-wake", "federated"), f"card/status 新字段非法：{d}")
    expect(cp.resolve_machine(card, st)["machine"] == card["machine"], "resolve_machine()['machine'] 语义变了")

    class _Arc:
        def __init__(self, c, s): self.c, self.s = c, s
        def get_seat(self, ns, sid, kind): return self.c if kind == "card" else self.s

    local_mid = real_mid()
    cloud_card = {"name": "c1", "machine": local_mid}
    cloud_st = {"status": "online", "holder": "cloud-deadbeef", "machine": local_mid,
                "connection_mode": "cloud-wake", "timestamp": "2026-12-27T00:00:00+00:00"}
    fgw = SimpleNamespace(archive=_Arc(cloud_card, cloud_st),
                          args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883),
                          _local_pid_ns=cp.pid_namespace(), _residual_seat=lambda ns, sid: False)
    v = sv.seat_view(fgw, "demo", "c1")
    for k in ("instance_id", "node_name", "connection_mode", "machine_local"):
        expect(k in v, f"seat_view 缺字段 {k}：{sorted(v)}")
    validate_instance_id(v["instance_id"])
    expect(v["connection_mode"] == "cloud-wake" and v["machine_local"] is False and v["ghost"] is False,
           f"云端 wake 席位不得标 local 或 ghost：{v}")

    spy_calls = []

    def _spy_alive(pid):
        spy_calls.append(pid)
        return False

    lns = cp.pid_namespace()
    bad_scenarios = [
        ("cloud-wake 显式 + 同机号 holder", {"machine": local_mid, "instance_id": local_instance_id()},
         {"status": "online", "machine": local_mid, "holder": f"{os.getpid()}-x",
          "connection_mode": "cloud-wake", "timestamp": cc.now_iso()}),
        ("federated 显式 + 同机号死 PID", {"machine": local_mid},
         {"status": "online", "machine": local_mid, "holder": f"{os.getpid() + 999999}-dead",
          "connection_mode": "federated", "timestamp": cc.now_iso()}),
        ("异 instance_id + 同 machine 同号 PID", {"machine": local_mid},
         {"status": "online", "machine": local_mid, "instance_id": "inst-ffffffffffff",
          "holder": f"{os.getpid()}-y", "timestamp": cc.now_iso()}),
        ("machine_local=None（缺 machine）", {},
         {"status": "online", "holder": f"{os.getpid()}-z", "timestamp": cc.now_iso()}),
    ]
    old_cp_pa, old_bops_pa, old_bops_pid = cp._pid_alive, bus_ops._pid_alive, bus_ops.pid_alive
    try:
        for label, c, s in bad_scenarios:
            spy_calls.clear()
            cp._pid_alive = bus_ops._pid_alive = bus_ops.pid_alive = _spy_alive
            r = cp.classify_peer_liveness(s, cfg, card=c, local_mid=local_mid, local_pid_ns=lns)
            expect(not spy_calls and r["ghost"] is False,
                   f"V-3-2 违反：{label} 触发本机 PID 探测或误判 ghost：calls={spy_calls} ghost={r['ghost']}")
            note = bus_ops._ghost_note(s, cfg, card=c)
            expect(not spy_calls and "无人在收信" not in note,
                   f"V-3-2 违反：_ghost_note 对 {label} 探测 PID 或误报死：{note}")
        spy_calls.clear()
        oc = occupancy.classify_occupancy(
            {"holder": f"{os.getpid()}-w", "machine": local_mid, "connection_mode": "cloud-wake"},
            clock=lambda: "12:00:00")
        expect(not spy_calls and oc["conclusion"] == "他人占" and oc["pid_alive"] is None,
               f"occupancy 对 cloud-wake 席位探测了本机 PID：{oc}")
        # 正向对照：本机 local + machine_local=True 死 PID 仍须探测并判 ghost（未削弱安全判活）
        spy_calls.clear()
        s_local = {"status": "online", "machine": local_mid, "holder": f"{os.getpid() + 888888}-dead",
                   "timestamp": "2026-12-01T00:00:00+00:00"}
        r_loc = cp.classify_peer_liveness(s_local, cfg, card={"machine": local_mid},
                                          local_mid=local_mid, local_pid_ns=lns)
        expect(len(spy_calls) == 1 and r_loc["ghost"] is True,
               f"同机 local 死 PID 正向 ghost 判活被削弱：calls={spy_calls} ghost={r_loc['ghost']}")
    finally:
        cp._pid_alive, bus_ops._pid_alive, bus_ops.pid_alive = old_cp_pa, old_bops_pa, old_bops_pid
    # P1 新 spy 回归 ①：occupancy 无 machine 显式注入 pid_alive（同 agentd/pull_report 生产调用）零调用 + 同机正例
    spy_calls.clear()
    oc_nm = occupancy.classify_occupancy({"holder": "1-nm"}, pid_alive=_spy_alive, clock=lambda: "12:00:00")
    expect(not spy_calls and oc_nm["conclusion"] == "他人占" and oc_nm["pid_alive"] is None,
           f"occupancy 无 machine 注入 spy 被调用：{oc_nm} calls={spy_calls}")
    oc_pos = occupancy.classify_occupancy({"holder": "1-p", "machine": local_mid,
        "instance_id": local_instance_id(), "connection_mode": "local"}, pid_alive=_spy_alive, clock=lambda: "12:00:00")
    expect(len(spy_calls) == 1 and oc_pos["conclusion"] == "残留", f"occupancy 同机正例未探测：{oc_pos}")
    # P1 新 spy 回归 ②：do_self_check 同机异实例零探测不判残留；pool reclaim 同机异实例不清 retained（附正例）
    import contextlib
    import agentc_cmds_peers as APC, webui_pool as wpool
    other_iid, sc_calls, p_calls, cleared = "other-" + local_instance_id(), [], [], []
    o_self = {"status": "online", "machine": local_mid, "instance_id": other_iid, "connection_mode": "local",
              "holder": f"{os.getpid()}-other", "timestamp": cc.now_iso(), "pid_ns": lns}
    old_apc = (APC._scan_spaces, APC._self_local_pid, APC._liveness_tier, APC._pid_alive, APC.machine_id)
    old_occ_mid, old_bus_pid = occupancy.machine_id, bus_ops.pid_alive
    old_wp = (wpool._scan_spaces, wpool._pid_alive, wpool.machine_id)
    try:
        APC._scan_spaces = lambda _c, _s: ({("demo", "s1"): {"machine": local_mid}}, {("demo", "s1"): o_self})
        APC._self_local_pid, APC._liveness_tier = (lambda _c: None), (lambda *a, **k: ("stale", "spy"))
        APC._pid_alive = bus_ops.pid_alive = lambda pid: (sc_calls.append(pid), False)[1]
        APC.machine_id = occupancy.machine_id = wpool.machine_id = lambda: local_mid
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc_sc = APC.do_self_check(SimpleNamespace(namespace="demo", agent_id="s1"))
        expect(rc_sc == 2 and not sc_calls and "残留" not in buf.getvalue() and "他人占" in buf.getvalue(),
               f"do_self_check 同机异实例探测或误判残留：rc={rc_sc} calls={sc_calls} out={buf.getvalue()[-200:]}")
        f_pool = SimpleNamespace(_template=None, args=SimpleNamespace(scan_settle=0.0), _local_pid_ns=lns,
                                 _clear_retained=lambda ns, aid: cleared.append((ns, aid)))
        wpool._scan_spaces = lambda _t, _s: ({("demo", "s9"): {"machine": local_mid, "instance_id": o_self["instance_id"]}}, {("demo", "s9"): dict(o_self)})
        wpool._pid_alive = lambda pid: (p_calls.append(pid), False)[1]
        r_far = wpool.PoolMixin._reclaim_stale(f_pool, "demo", "s9")
        expect(r_far is False and not p_calls and not cleared, f"pool 同机异实例误清 retained：{r_far} {p_calls} {cleared}")
        o_self["instance_id"] = local_instance_id()
        r_loc_p = wpool.PoolMixin._reclaim_stale(f_pool, "demo", "s9")
    finally:
        (APC._scan_spaces, APC._self_local_pid, APC._liveness_tier, APC._pid_alive, APC.machine_id) = old_apc
        (wpool._scan_spaces, wpool._pid_alive, wpool.machine_id) = old_wp
        occupancy.machine_id, bus_ops.pid_alive = old_occ_mid, old_bus_pid
    expect(r_loc_p is True and len(p_calls) == 1 and cleared == [("demo", "s9")],
           f"pool reclaim 同实例死 PID 正例未清 retained：{r_loc_p} {p_calls} {cleared}")

    # 守卫故障注入红锚：克隆命名空间把 can_probe_local_pid 置真 ⇒ 云端席位被误探误报 ghost
    import types as _types
    ns_l = dict(cp.__dict__)
    ns_l["can_probe_local_pid"] = lambda *a: True
    ns_l["_pid_alive"] = lambda _pid: False
    _orig_fn = cp.classify_peer_liveness
    _mut_fn = _types.FunctionType(_orig_fn.__code__, ns_l, _orig_fn.__name__,
                                  _orig_fn.__defaults__, _orig_fn.__closure__)
    r_mut = _mut_fn(bad_scenarios[0][2], cfg, card=bad_scenarios[0][1],
                    local_mid=local_mid, local_pid_ns=lns)
    expect(r_mut["ghost"] is True, f"去掉守卫后云端席位应被误标 ghost（证红）：{r_mut}")
    expect(cp.classify_peer_liveness(bad_scenarios[0][2], cfg, card=bad_scenarios[0][1],
                                     local_mid=local_mid, local_pid_ns=lns)["ghost"] is False,
           "还原后原函数仍误判 ghost（全局被污染）")
    print("      · 节点身份：env fail-closed + card/status/seat_view 字段 + 三态 + 零 PID 探测与守卫删除红锚 PASS")


# ═════════════════════════════════ 前端静态守门
def _leg_frontend_static(env) -> None:
    js_root = ASSETS_DIR / "js"
    api_src = (js_root / "api.js").read_text(encoding="utf-8")
    expect("export function extractError" in api_src and "extractError(payload)" in api_src,
           "api.js 缺 extractError 或 request 未调用")
    expect("Retry-After" in api_src and "mqtt-admin-unauthorized" in api_src,
           "api.js 缺 429 Retry-After 解析或 401 广播")

    expected_innerhtml = {"routes_canvas.js": 1, "routes_drawer.js": 1, "ui.js": 2}
    for p in sorted(js_root.rglob("*.js")):
        t = p.read_text(encoding="utf-8")
        if p.name != "api.js":
            expect("payload.error" not in t, f"{p.name} 仍直读 payload.error（应统一 extractError）")
        expect(t.count("innerHTML") == expected_innerhtml.get(p.name, 0),
               f"{p.name} innerHTML 计数变化：{t.count('innerHTML')}")

    from matrix.support_b10 import B69_DOM_STUB_JS, _b69_js_result, _b69_run_node
    probe = ("import { pathToFileURL } from 'node:url';\n" + B69_DOM_STUB_JS + "\n"
             + f"const sr = await import(pathToFileURL({json.dumps(str((js_root / 'pages' / 'space_render.js').resolve()))}).href);\n"
             + r"""const S = { seats: [{ id: 's1', name: '席位显名甲', kind: 'ai', liveness: 'fresh', instance_id: 'local', machine_local: true }], archived: [], rawSeats: [], seatStats: null, expandedSeat: null, expandedArchived: false, seatsOpen: false, archivedOpen: false, lastSeatsSig: null, destroyed: false };
S.rawSeats = S.seats;
const dom = { seatsList: makeNode('div'), seatsEl: makeNode('aside'), seatsToggle: makeNode('button'), seatsBackdrop: makeNode('div'), bodyEl: makeNode('div') };
const R = sr.createRenderers(S, dom, { state: { localInstanceId: 'local' }, openCompose() {} }, { reconcileSeatSelection() {}, loadAll() {} }, { ns: 'ns1' });
try {
  R.renderSeats(true);
  const t = textOf(dom.seatsList);
  const hasCls = (n, c) => (n._classes && n._classes.has(c)) || (n.children || []).some(k => hasCls(k, c));
  console.log('__B62_SR__=' + JSON.stringify({ ok: t.includes('席位显名甲') && !t.includes('本机') && !t.includes('跨机') && !hasCls(dom.seatsList, 'seat__badge--minor'), t }));
} finally { R.dispose(); }""")
    res = _b69_js_result(_b69_run_node(env, "b62-space-render", probe).stdout, "__B62_SR__=")
    expect(res.get("ok") is True, f"space_render.js 行内席位名/悬停徽标行为不符：{res}")
    print("      · 前端静态：extractError/401 广播/Retry-After 在位，零直读 payload.error，innerHTML 零新增 PASS")


def case_b62_v2_protocol_and_node(env) -> None:
    _leg_envelope()
    print("      · 信封：31 组映射/状态位/401/429/405 头 + 敏感滤除 + 幂等 PASS")
    _leg_exemptions(env)
    print("      · 豁免：/api/health 双态 200 现行形状 + OAuth/Wake/mcp 原样透传 PASS")
    _leg_csrf()
    _leg_rate_limit()
    _leg_auth_audit(env)
    _leg_node_identity(env)
    _leg_frontend_static(env)
    print("[b62-v2-protocol-and-node] 全部进程内判据与自含变异红锚 PASS")


run = case_b62_v2_protocol_and_node


if __name__ == "__main__":
    _tmp = Path(tempfile.mkdtemp(prefix="b62-node-standalone-"))
    try:
        case_b62_v2_protocol_and_node(SimpleNamespace(tmp=_tmp))
        print("[b62-v2-protocol-and-node] PASS (standalone)")
    finally:
        shutil.rmtree(_tmp, ignore_errors=True)
