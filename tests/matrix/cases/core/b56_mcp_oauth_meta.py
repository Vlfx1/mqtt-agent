"""b56-oauth-meta：批56 v1.14.1 MCP OAuth 2.1 发现面（契约 A / P-1）fail-closed 与元数据格。

覆盖：
  · 禁用态（无配置 / enabled=false / 非法 origin / 损坏表 / 非法 env 覆盖）下
    `/.well-known/oauth-*`、`/oauth/*` 的 GET/POST 恒 404，且 `/mcp` 401 维持
    逐字节裸 `WWW-Authenticate: Bearer`（绝不反射 Host/X-Forwarded-*）；
  · 启用态 PRM（根 + `{base}/mcp` 子路径三个变体）与 RFC 8414 AS 元数据逐字段
    对账：issuer == authorization_servers[0]、endpoint 由 canonical origin 派生、
    无 registration_endpoint / 无 plain、Cache-Control: no-store；
  · env 覆盖优先级：合法覆盖 config，非法 env 直接禁用（fail-closed）；
  · `redirect_uri` 全部正负例（回环尾 / 精确、https 前缀边界、多轮解码、裸根、
    非回环 http）+ 授权端点校验通过即 302 直签（不再有确认页/nonce/deny）；
  · 表字段损坏整表拒读且字节零变化；畸形 Basic 恒 401 invalid_client；
  · 历史 `revoked: true` 遗留 Client 与旧版 `nonces` 键：读面过滤、写盘自动清理。
零真睡：fake handler 直调 + 每个 base 变体一次真实子进程 HTTP 禁用态验证。
"""
from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import secrets
import sys
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlencode, urlsplit

if __name__ == "__main__":              # 独立自跑（不依赖 matrix.registry）
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import expect  # noqa: E402
from matrix.paths import APP_DIR  # noqa: E402
from matrix.ports import _free_port  # noqa: E402
from matrix.webui_support import _webui_ready  # noqa: E402

PRM_PATH = "/.well-known/oauth-protected-resource"
AS_PATH = "/.well-known/oauth-authorization-server"
OAUTH_CFG_FILE = "mcp-oauth.json"
PUBLIC_ORIGIN_ENV = "MCP_OAUTH_PUBLIC_ORIGIN"
_KEYS = ("clients", "codes", "access", "refresh")
_MODS = None


def _mods():
    """延迟 import 生产模块（注册表加载期零产品依赖）。"""
    global _MODS
    if _MODS is None:
        app = str(APP_DIR)
        if app not in sys.path:
            sys.path.insert(0, app)
        import webui_mcp as mcp_mod
        import webui_mcp_oauth_core as core_mod
        import webui_mcp_oauth_flow as flow_mod
        import webui_mcp_oauth_store as store_mod
        _MODS = SimpleNamespace(
            core=core_mod, flow=flow_mod, store=store_mod,
            resolve_origin=core_mod.resolve_origin,
            unauthorized_header=core_mod.unauthorized_header,
            handle_mcp_post=mcp_mod.handle_mcp_post)
    return _MODS


class _Handler:
    """最小 fake handler：覆盖 send_raw/json_reply/html_reply/_drain_body 所需面。"""

    def __init__(self, headers=None, body=b"", remote="127.0.0.1"):
        self.headers = dict(headers or {})
        if body:
            self.headers.setdefault("Content-Length", str(len(body)))
        self.rfile = io.BytesIO(body)
        self.wfile = io.BytesIO()
        self.client_address = (remote, 51000)
        self.close_connection = False
        self._body_consumed = False
        self.code = 0
        self.out = {}

    def send_response(self, code):
        self.code = int(code)

    def send_header(self, key, value):
        self.out[str(key).lower()] = str(value)

    def end_headers(self):
        pass

    def _remote_real(self):
        return self.client_address[0]

    def _drain_body(self):
        if self._body_consumed:
            return
        self._body_consumed = True
        raw = self.headers.get("Content-Length")
        if raw and str(raw).isdigit() and int(raw) <= 1 << 20:
            self.rfile.read(int(raw))

    def body(self) -> bytes:
        return self.wfile.getvalue()

    def text(self) -> str:
        return self.body().decode("utf-8", "replace")

    def json(self):
        return json.loads(self.text())


def _table(enabled, origin):
    return {"version": 1,
            "config": {"enabled": bool(enabled), "public_origin": origin},
            **{k: [] for k in _KEYS}}


def _dir(env, tag: str) -> Path:
    d = env.tmp / f"b56-meta-{tag}"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _put(d: Path, enabled, origin) -> None:
    (d / OAUTH_CFG_FILE).write_text(json.dumps(_table(enabled, origin)),
                                    encoding="utf-8")


def _gw(d: Path, base: str = ""):
    return SimpleNamespace(data=d, args=SimpleNamespace(base=base))


def _get(gw, path: str, headers=None) -> _Handler:
    h = _Handler(headers=headers)
    _mods().flow.handle_oauth_get(h, gw, path, {})
    return h


def _json_of(h: _Handler):
    return json.loads(h.body().decode("utf-8"))


def _expect_404(h: _Handler, tag: str) -> None:
    expect(h.code == 404, f"{tag} 应 404：{h.code}")
    expect(_json_of(h) == {"error": "not-found"},
           f"{tag} body 应 not-found：{h.body()[:120]!r}")
    expect(h.out.get("cache-control") == "no-store", f"{tag} 应 no-store：{h.out}")


def _assert_routes_404(d: Path, tag: str) -> None:
    """禁用态：发现/协议端点 GET+POST 恒 404（绝不落 _require_auth 变 401/403）。"""
    m = _mods()
    gw = _gw(d)
    for path in (PRM_PATH, f"{PRM_PATH}/mcp", f"{PRM_PATH}/mqtt-agent/mcp",
                 AS_PATH, f"{AS_PATH}/mqtt-agent",
                 "/oauth/authorize", "/oauth/token", "/oauth/revoke",
                 "/oauth/register"):
        _expect_404(_get(gw, path), f"{tag} GET {path}")
    for path in ("/oauth/authorize", "/oauth/token", "/oauth/revoke",
                 "/oauth/register"):
        h = _Handler()
        m.flow.handle_oauth_post(h, gw, path)
        _expect_404(h, f"{tag} POST {path}")


def _assert_mcp_bare(d: Path, tag: str, base: str = "") -> None:
    """禁用态 /mcp 401 恒逐字节裸 Bearer（无 token / mqa_ / 64hex 皆同形）。"""
    m = _mods()
    gw = _gw(d, base)
    for headers in ({}, {"Authorization": "Bearer mqa_at_deadbeef"},
                    {"Authorization": "Bearer " + "0" * 64}):
        h = _Handler(headers=headers)
        m.handle_mcp_post(h, gw)
        expect(h.code == 401, f"{tag} /mcp 应 401：{h.code}")
        expect(json.loads(h.body()).get("error", {}).get("code") == "unauthorized",
               f"{tag} /mcp body 应逐字节同形：{h.body()!r}")
        expect(h.out.get("www-authenticate") == "Bearer",
               f"{tag} 禁用态应裸 Bearer：{h.out.get('www-authenticate')!r}")


def _leg_inactive(env) -> None:
    m = _mods()
    saved = os.environ.pop(PUBLIC_ORIGIN_ENV, None)
    try:
        cases = (
            ("missing", None, None),
            ("off", False, "https://ok.example"),
            ("http", True, "http://evil.example"),
            ("path", True, "https://ok.example/sub"),
            ("userinfo", True, "https://u:p@ok.example"),
            ("scheme", True, "ftp://ok.example"),
            ("space", True, "https://ok example"),
        )
        for tag, enabled, origin in cases:
            d = _dir(env, "inactive-" + tag)
            if enabled is not None:
                _put(d, enabled, origin)
            state = m.resolve_origin(d)
            expect(state["active"] is False, f"{tag} 应禁用：{state}")
            _assert_routes_404(d, tag)
            _assert_mcp_bare(d, tag)
        # 损坏表：fail-closed + corrupt 标记，绝不猜配置
        d = _dir(env, "inactive-corrupt")
        (d / OAUTH_CFG_FILE).write_text("{not-json", encoding="utf-8")
        state = m.resolve_origin(d)
        expect(state["active"] is False and state["corrupt"] is True,
               f"损坏表应禁用+corrupt：{state}")
        _assert_routes_404(d, "corrupt")
        _assert_mcp_bare(d, "corrupt")
        # 非法 env 覆盖压过合法 config（fail-closed）
        d = _dir(env, "env-invalid")
        _put(d, True, "https://ok.example")
        os.environ[PUBLIC_ORIGIN_ENV] = "http://evil.example"
        state = m.resolve_origin(d)
        expect(state["active"] is False
               and state["env_override"] == "http://evil.example",
               f"非法 env 覆盖必须禁用：{state}")
        _assert_routes_404(d, "env-invalid")
        _assert_mcp_bare(d, "env-invalid")
    finally:
        os.environ.pop(PUBLIC_ORIGIN_ENV, None)
        if saved is not None:
            os.environ[PUBLIC_ORIGIN_ENV] = saved


def _leg_active(env) -> None:
    m = _mods()
    saved = os.environ.pop(PUBLIC_ORIGIN_ENV, None)
    origin = "https://node-1.example.test"
    forged = {"Host": "evil.example:8443", "X-Forwarded-Proto": "http",
              "X-Forwarded-Host": "evil.example",
              "X-Forwarded-For": "6.6.6.6"}
    try:
        d = _dir(env, "active")
        _put(d, True, origin)
        state = m.resolve_origin(d)
        expect(state["active"] is True
               and state["effective_origin"] == origin
               and state["corrupt"] is False, f"合法配置应启用：{state}")
        # PRM 根（携伪造头，证明零反射）逐字段
        h = _get(_gw(d), PRM_PATH, forged)
        expect(h.code == 200 and h.out.get("cache-control") == "no-store",
               f"PRM 应 200+no-store：{h.code} {h.out}")
        prm = _json_of(h)
        expect(prm == {"resource": f"{origin}/mcp",
                       "authorization_servers": [origin],
                       "bearer_methods_supported": ["header"],
                       "scopes_supported": ["mcp:tools"]},
               f"PRM 根字段不符（或反射了伪造头）：{prm}")
        # PRM 子路径三变体（base=/mqtt-agent）
        for path in (PRM_PATH, f"{PRM_PATH}/mqtt-agent/mcp",
                     f"{PRM_PATH}/mcp"):
            h = _get(_gw(d, "/mqtt-agent"), path, forged)
            expect(h.code == 200
                   and _json_of(h)["resource"] == f"{origin}/mqtt-agent/mcp",
                   f"PRM 变体 {path} 应 200 且绑定 base：{h.code} {h.body()[:120]!r}")
        # AS 字段集 + canonical endpoint（RFC 8414）
        want = {"issuer", "authorization_endpoint", "token_endpoint",
                "revocation_endpoint", "response_types_supported",
                "grant_types_supported", "code_challenge_methods_supported",
                "token_endpoint_auth_methods_supported",
                "revocation_endpoint_auth_methods_supported",
                "authorization_response_iss_parameter_supported",
                "scopes_supported"}
        for base, path in (("", AS_PATH), ("/mqtt-agent", AS_PATH),
                           ("/mqtt-agent", f"{AS_PATH}/mqtt-agent")):
            h = _get(_gw(d, base), path, forged)
            expect(h.code == 200 and h.out.get("cache-control") == "no-store",
                   f"AS {path} 应 200+no-store：{h.code}")
            body = _json_of(h)
            expect(set(body) == want,
                   f"AS 字段集不符：{sorted(set(body) ^ want)}")
            pre = f"{origin}{base}"
            expect(body["issuer"] == origin,
                   f"issuer 必须是纯 origin：{body['issuer']}")
            expect(body["authorization_endpoint"] == pre + "/oauth/authorize",
                   f"authorization_endpoint 不符：{body['authorization_endpoint']}")
            expect(body["token_endpoint"] == pre + "/oauth/token",
                   f"token_endpoint 不符：{body['token_endpoint']}")
            expect(body["revocation_endpoint"] == pre + "/oauth/revoke",
                   f"revocation_endpoint 不符：{body['revocation_endpoint']}")
            expect(body["response_types_supported"] == ["code"],
                   f"response_types 不符：{body['response_types_supported']}")
            expect(body["grant_types_supported"]
                   == ["authorization_code", "refresh_token"],
                   f"grant_types 不符：{body['grant_types_supported']}")
            expect(body["code_challenge_methods_supported"] == ["S256"],
                   "只允许 S256（禁 plain）")
            expect(body["token_endpoint_auth_methods_supported"]
                   == ["client_secret_basic", "client_secret_post"],
                   f"token 认证方式不符：{body['token_endpoint_auth_methods_supported']}")
            expect(body["revocation_endpoint_auth_methods_supported"]
                   == ["client_secret_basic", "client_secret_post"],
                   f"revoke 认证方式不符：{body['revocation_endpoint_auth_methods_supported']}")
            expect(body["authorization_response_iss_parameter_supported"] is True,
                   "必须声明支持 RFC 9207 iss")
            expect(body["scopes_supported"] == ["mcp:tools"],
                   f"scopes 不符：{body['scopes_supported']}")
            expect("registration_endpoint" not in body,
                   "禁输出 registration_endpoint（不开放 DCR）")
        prm = _json_of(_get(_gw(d), PRM_PATH))
        as_body = _json_of(_get(_gw(d), AS_PATH))
        expect(as_body["issuer"] == prm["authorization_servers"][0],
               "AS issuer 必须等于 PRM authorization_servers[0]")
        # 启用态 /mcp 401 头带 resource_metadata（base "" 与 /mqtt-agent）
        h = _Handler()
        m.handle_mcp_post(h, _gw(d))
        expect(h.code == 401 and json.loads(h.body()).get("error", {}).get("code") == "unauthorized",
               f"启用态 /mcp 仍应同形 401：{h.code} {h.body()!r}")
        expect(h.out.get("www-authenticate")
               == f'Bearer resource_metadata="{origin}/.well-known/oauth-protected-resource/mcp"',
               f"启用态 401 头不符：{h.out.get('www-authenticate')!r}")
        h = _Handler()
        m.handle_mcp_post(h, _gw(d, "/mqtt-agent"))
        expect(h.out.get("www-authenticate")
               == f'Bearer resource_metadata="{origin}/.well-known/oauth-protected-resource/mqtt-agent/mcp"',
               f"带 base 的 401 头不符：{h.out.get('www-authenticate')!r}")
        # 未开放路径 / GET 方法闸
        for path in ("/oauth/register", "/oauth/whatever"):
            expect(_get(_gw(d), path).code == 404,
                   f"{path} 应 404（不开放 DCR/未知路径）")
        for path in ("/oauth/token", "/oauth/revoke"):
            h = _get(_gw(d), path)
            expect(h.code == 405 and h.out.get("allow") == "POST",
                   f"{path} GET 应 405+Allow: POST：{h.code}")
        # env 覆盖优先级
        os.environ[PUBLIC_ORIGIN_ENV] = "https://override.example"
        st = m.resolve_origin(d)
        expect(st["active"]
               and st["effective_origin"] == "https://override.example",
               f"合法 env 覆盖应生效：{st}")
        expect(_json_of(_get(_gw(d), PRM_PATH))["resource"]
               == "https://override.example/mcp",
               "env 覆盖应改 canonical resource")
        os.environ[PUBLIC_ORIGIN_ENV] = "https://bad.example/sub"
        expect(m.resolve_origin(d)["active"] is False,
               "非法 env 覆盖必须 fail-closed 禁用")
        d2 = _dir(env, "env-enable")
        _put(d2, False, "")
        os.environ[PUBLIC_ORIGIN_ENV] = "https://only-env.example"
        expect(m.resolve_origin(d2)["active"] is True,
               "合法 env 应可单独启用（覆盖 disabled config）")
        d3 = _dir(env, "env-off")
        _put(d3, True, "https://ok.example")
        os.environ[PUBLIC_ORIGIN_ENV] = "http://127.0.0.1:9"
        expect(m.resolve_origin(d3)["active"] is True,
               "回环 http 本机 origin 应合法（矩阵/本机 CLI 例外）")
    finally:
        os.environ.pop(PUBLIC_ORIGIN_ENV, None)
        if saved is not None:
            os.environ[PUBLIC_ORIGIN_ENV] = saved


# ------------------------------------------------- 契约 B / PKCE / 直签 / scope

def _pkce():
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(
        verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")
    return verifier, challenge


def _flow_gw(d: Path):
    """无任何 WebUI 管理员凭据：静态 Client 由 secret + PKCE 独立保护。"""
    from webui_mcp_oauth_core import OAuthRateBucket
    return SimpleNamespace(
        data=d, args=SimpleNamespace(base="", broker_host="127.0.0.1",
                                     broker_port=1883),
        oauth_rate=OAuthRateBucket(10 ** 6, 10 ** 6), oauth_token_rate=OAuthRateBucket(10 ** 6, 10 ** 6),
        _audit_admin=lambda *a, **k: None)


def _get_qs(gw, path, params):
    h = _Handler()
    _mods().flow.handle_oauth_get(h, gw, path,
                                  {k: [v] for k, v in params.items()})
    return h


def _token_flow(gw, fields, basic=None):
    hdrs = {"Content-Type": "application/x-www-form-urlencoded"}
    if basic:
        hdrs["Authorization"] = "Basic " + basic
    h = _Handler(hdrs, urlencode(fields).encode())
    _mods().flow.handle_oauth_post(h, gw, "/oauth/token")
    return h


def _seed(env, tag):
    d = _dir(env, tag)
    _mods().store.config_set(d, True, "http://127.0.0.1:9")
    return d


def _code_of(h):
    return (parse_qs(urlsplit(h.out.get("location") or "").query)
            .get("code") or [""])[0]


def _leg_redirect_contract(env) -> None:
    """回环尾 / 精确、https 前缀边界、多轮解码 + 直签 302 + PKCE/scope 严校。"""
    core, store = _mods().core, _mods().store
    cases = (
        ("loopback-tail-exact", "http://127.0.0.1:8080/cb/",
         ["http://127.0.0.1:8080/cb/"], True),
        ("loopback-tail-no-prefix", "http://127.0.0.1:8080/cb/x",
         ["http://127.0.0.1:8080/cb/"], False),
        ("https-prefix-child", "https://h.example/r/abc",
         ["https://h.example/r/"], True),
        ("https-prefix-self", "https://h.example/r/",
         ["https://h.example/r/"], True),
        ("https-sibling", "https://h.example/r2/x",
         ["https://h.example/r/"], False),
        ("double-encoded-dotdot", "https://h.example/a/%252e%252e/cb",
         ["https://h.example/a/"], False),
        ("nul-escape", "https://h.example/a%00b", ["https://h.example/a/"], False),
        ("encoded-backslash", "https://h.example/a%255cb",
         ["https://h.example/a/"], False),
        ("bare-root", "https://h.example/", ["https://h.example/"], False),
        ("nonloopback-http", "http://evil.example/cb",
         ["http://127.0.0.1/cb"], False),
    )
    for tag, uri, allow, want in cases:
        got = core.match_redirect_uri(uri, allow)
        expect(got is want, f"redirect {tag} 应 {want}：{got}")
    for bad in ("https://h.example/a/%252e%252e/cb", "https://h.example/a%00b",
                "https://h.example/a%255cb"):
        expect(core.normalize_redirect_pattern(bad) is None,
               f"normalize 应拒 {bad!r}")
    d = _seed(env, "redirect")
    rec, secret = store.client_create(d, "R", "r-app", [
        "https://h.example/r/", "http://127.0.0.1:8080/cb/"])
    cid = rec["client_id"]
    gw = _flow_gw(d)
    verifier, challenge = _pkce()
    base = {"response_type": "code", "client_id": cid,
            "code_challenge": challenge, "code_challenge_method": "S256"}
    for uri in ("https://h.example/r/abc", "http://127.0.0.1:8080/cb/"):
        h = _get_qs(gw, "/oauth/authorize", {**base, "redirect_uri": uri})
        expect(h.code == 302 and h.out.get("cache-control") == "no-store",
               f"授权 GET {uri} 应直接 302：{h.code} {h.out}")
        expect(not h.body(), f"{uri} 直签不得输出页面体：{h.body()[:80]!r}")
    for bad_uri in ("https://h.example/r", "https://h.example/r2/x",
                    "http://127.0.0.1:8080/cb/x"):
        h = _get_qs(gw, "/oauth/authorize", {**base, "redirect_uri": bad_uri})
        expect(h.code == 400 and not h.out.get("location"),
               f"{bad_uri} 应本地 400 绝不 302：{h.code}")
    for tag, over in (("short-challenge", {"code_challenge": "A" * 42}),
                      ("padded-challenge", {"code_challenge": "A" * 42 + "="}),
                      ("plain-method", {"code_challenge_method": "plain"}),
                      ("bad-scope", {"scope": "a\x01b"}),
                      ("long-scope", {"scope": "a" * 129}),
                      ("wrong-resource",
                       {"resource": "http://127.0.0.1:9/other"})):
        h = _get_qs(gw, "/oauth/authorize",
                    {**base, "redirect_uri": "https://h.example/r/abc", **over})
        expect(h.code == 400 and not h.out.get("location"),
               f"{tag} 应本地 400 绝不 302：{h.code}")
    params = {**base, "redirect_uri": "https://h.example/r/abc",
              "scope": "evil-scope admin-all", "state": "st-scope"}
    h = _get_qs(gw, "/oauth/authorize", params)
    expect(h.code == 302, f"合法字符集 scope 应放行：{h.code}")
    q = parse_qs(urlsplit(h.out.get("location") or "").query)
    expect(q.get("state") == ["st-scope"]
           and q.get("iss") == ["http://127.0.0.1:9"],
           f"302 必须回带 state+iss：{q}")
    basic = base64.b64encode(f"{cid}:{secret}".encode()).decode()
    h = _token_flow(gw, {"grant_type": "authorization_code",
                         "code": _code_of(h),
                         "redirect_uri": "https://h.example/r/abc",
                         "code_verifier": verifier}, basic=basic)
    expect(h.code == 200 and h.json().get("scope") == "mcp:tools",
           f"scope 必须收敛为 mcp:tools：{h.code} {h.text()[:120]}")


def _leg_legacy_cleanup(env) -> None:
    """历史 `revoked: true` 遗留 Client + 旧版 `nonces` 键：过滤读、写盘自动清。"""
    store = _mods().store
    d = _seed(env, "legacy")
    table = d / OAUTH_CFG_FILE
    legacy_id = "mqa_cid_2997deadbeef"
    obj = json.loads(table.read_text(encoding="utf-8"))
    obj["clients"].append({
        "client_id": legacy_id, "name": "Legacy", "machine": "legacy-app",
        "salt": "0" * 32, "sha256": "0" * 64,
        "redirect_uris": ["http://127.0.0.1:9/cb"], "created_at": 1,
        "revoked": True})
    obj["nonces"] = [{"jti": "", "exp": 1}, {"jti": "old", "exp": 1e18}]
    table.write_text(json.dumps(obj), encoding="utf-8")
    expect(store.load(d) is not None,
           "含历史 revoked client / 旧 nonces 键仍应可读（不判坏）")
    listed, corrupt = store.clients_list(d)
    expect(corrupt is False
           and all(c["client_id"] != legacy_id for c in listed),
           f"clients_list 必须过滤历史已吊销项：{listed}")
    expect(store.client_lookup(d, legacy_id) is None,
           "历史已吊销 client 不得命中")
    store.config_set(d, True, "http://127.0.0.1:9")   # 任意写盘即触发清理
    after = json.loads(table.read_text(encoding="utf-8"))
    expect(after["clients"] == [], f"写盘后遗留 revoked client 必须清除：{after}")
    expect("nonces" not in after, "旧版 nonces 键应随写盘平滑清除")
    expect(after["config"]["enabled"] is True, "清理不得改动 config 段")


def _leg_store_strict(env) -> None:
    """表字段损坏整表拒读 + 字节零变化 + 不裸断连。"""
    store = _mods().store
    d = _seed(env, "strict")
    rec, secret = store.client_create(d, "S", "s-app",
                                      ["http://127.0.0.1:9/cb"])
    basic = base64.b64encode(f"{rec['client_id']}:{secret}".encode()).decode()
    table = d / OAUTH_CFG_FILE
    good_text = table.read_text(encoding="utf-8")
    variants = {}
    o1 = json.loads(good_text)
    o1["clients"][0]["salt"] = "zz"
    variants["client-salt"] = o1
    o2 = json.loads(good_text)
    o2["access"].append({"salt": "0" * 32, "sha256": "0" * 64,
                         "client_id": rec["client_id"], "family_id": "f",
                         "scope": "mcp:tools", "machine": "s-app",
                         "revoked": "no", "created_at": 1, "expires_at": 1e18})
    variants["access-revoked-str"] = o2
    o3 = json.loads(good_text)
    o3["codes"] = [{"salt": "0" * 32, "sha256": "0" * 64, "client_id": "c",
                    "redirect_uri": "u", "challenge": "x", "method": "S256",
                    "resource": "r", "scope": "s", "machine": "m",
                    "family_id": "f", "expires_at": "soon", "used_at": None,
                    "created_at": 1}]
    variants["code-expires-str"] = o3
    o4 = json.loads(good_text)
    o4["refresh"].append({"salt": "0" * 32, "sha256": "0" * 64,
                          "client_id": rec["client_id"], "family_id": "f",
                          "scope": "s", "machine": "m", "revoked": False,
                          "rotated_at": "never", "created_at": 1,
                          "expires_at": 1e18})
    variants["refresh-rotated-str"] = o4
    gw = _flow_gw(d)
    fields = {"grant_type": "authorization_code", "code": "x",
              "redirect_uri": "http://127.0.0.1:9/cb",
              "code_verifier": "y" * 43}
    for tag, bad in variants.items():
        raw = json.dumps(bad).encode()
        table.write_bytes(raw)
        expect(store.load(d) is None, f"{tag} 坏记录应 load None")
        expect(store.clients_list(d) == ([], True), f"{tag} 应 corrupt 列表")
        expect(store.verify_access_token(
            d, {"Authorization": "Bearer mqa_at_x"}) is None,
            f"{tag} OAuth 校验应 fail-closed")
        try:
            store.config_set(d, True, "http://127.0.0.1:9")
            expect(False, f"{tag} config_set 应拒绝写入")
        except store.OAuthError as exc:
            expect(exc.code == "corrupt", f"{tag} 应 corrupt：{exc.code}")
        expect(table.read_bytes() == raw, f"{tag} 原文件必须字节零变化")
        h = _token_flow(gw, fields, basic=basic)
        expect(h.code in (401, 404) and isinstance(h.json().get("error"), str),
               f"{tag} 损坏表 token 应 JSON 错误而非裸断连：{h.code} {h.body()[:80]!r}")
    table.write_text(good_text, encoding="utf-8")
    h = _token_flow(gw, fields, basic=basic)
    expect(h.code == 400 and h.json()["error"] == "invalid_grant",
           f"还原后未知 code 应 invalid_grant：{h.code}")


def _leg_basic_parse(env) -> None:
    """畸形 Basic 一律 401 invalid_client + realm、双认证互斥、兜底脱敏 500。"""
    flow = _mods().flow
    d = _seed(env, "basic")
    rec, secret = _mods().store.client_create(d, "B", "b-app",
                                              ["http://127.0.0.1:9/cb"])
    gw = _flow_gw(d)
    fields = {"grant_type": "authorization_code", "code": "x",
              "redirect_uri": "http://127.0.0.1:9/cb",
              "code_verifier": "y" * 43}
    bad_headers = (("scheme-only", "Basic"),
                   ("no-space", "Basic!!!!"),
                   ("not-b64", "Basic !!!"),
                   ("no-colon", "Basic "
                    + base64.b64encode(b"useronly").decode()))
    for tag, hdr in bad_headers:
        h = _Handler({"Content-Type": "application/x-www-form-urlencoded",
                      "Authorization": hdr}, urlencode(fields).encode())
        flow.handle_oauth_post(h, gw, "/oauth/token")
        expect(h.code == 401 and h.json()["error"] == "invalid_client",
               f"{tag} 应 401 invalid_client：{h.code} {h.body()[:80]!r}")
        expect(h.out.get("www-authenticate") == 'Basic realm="oauth"',
               f"{tag} 应带 Basic realm：{h.out.get('www-authenticate')!r}")
    good = base64.b64encode(f"{rec['client_id']}:{secret}".encode()).decode()
    h = _token_flow(gw, fields, basic=good)
    expect(h.code == 400 and h.json()["error"] == "invalid_grant",
           f"合法凭据未知 code 应 invalid_grant：{h.code}")
    h = _token_flow(gw, {**fields, "client_id": rec["client_id"],
                         "client_secret": secret}, basic=good)
    expect(h.code == 400 and h.json()["error"] == "invalid_request",
           f"basic+post 应 invalid_request：{h.code}")
    saved = flow._token_post

    def _boom(*a, **k):
        raise RuntimeError("probe-boom")

    flow._token_post = _boom
    try:
        h = _token_flow(gw, fields, basic=good)
        expect(h.code == 500 and h.json() == {"error": "server_error"},
               f"兜底应 500 server_error：{h.code} {h.body()[:80]!r}")
    finally:
        flow._token_post = saved


def _leg_http_disabled(env) -> None:
    """真实 TCP：禁用态（缺表/off/非法 origin）GET+POST 全 404，禁 401/403。"""
    import http.client
    from matrix.webui_support import _spawn_webui_port

    def _req(port, method, path, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            resp = conn.getresponse()
            return (resp.status,
                    {str(k).lower(): str(v) for k, v in resp.getheaders()},
                    resp.read())
        finally:
            conn.close()

    def _stop(p):
        try:
            p.terminate()
            p.wait(timeout=10)
        except Exception:                   # noqa: BLE001
            try:
                p.kill()
            except Exception:               # noqa: BLE001
                pass

    old = env.subenv.pop(PUBLIC_ORIGIN_ENV, None)
    form = {"Content-Type": "application/x-www-form-urlencoded",
            "Content-Length": "0"}
    try:
        for tag, extra, oauth_paths, wkp in (
                ("plain", None,
                 ["/oauth/authorize", "/oauth/token", "/oauth/revoke"],
                 [PRM_PATH, f"{PRM_PATH}/mcp", AS_PATH]),
                ("based", ["--base", "/mqtt-agent"],
                 ["/mqtt-agent/oauth/authorize", "/mqtt-agent/oauth/token",
                  "/mqtt-agent/oauth/revoke"],
                 [PRM_PATH, f"{PRM_PATH}/mqtt-agent/mcp", f"{PRM_PATH}/mcp",
                  AS_PATH, f"{AS_PATH}/mqtt-agent"])):
            p = None
            p, port, data = _spawn_webui_port(
                env, port=_free_port(),
                data_dir=env.tmp / f"b56-meta-http-{tag}",
                extra_args=extra, auth_mode="on")
            try:
                for state, enabled, origin in (
                        ("missing", None, None),
                        ("off", False, "https://ok.example"),
                        ("invalid", True, "https://u:p@x")):
                    if enabled is not None:
                        _put(data, enabled, origin)
                    for path in oauth_paths:
                        st, _h, body = _req(port, "GET", path)
                        expect(st == 404
                               and json.loads(body) == {"error": "not-found"},
                               f"{tag}/{state} GET {path} 应 404 JSON：{st}")
                        st, _h, body = _req(port, "POST", path, b"", form)
                        expect(st == 404 and st not in (401, 403),
                               f"{tag}/{state} POST {path} 应 404：{st}")
                        expect(json.loads(body) == {"error": "not-found"},
                               f"{tag}/{state} POST {path} body 不符：{body[:80]}")
                    for path in wkp:
                        st, _h, body = _req(port, "GET", path)
                        expect(st == 404
                               and json.loads(body) == {"error": "not-found"},
                               f"{tag}/{state} GET {path} 应 404 JSON：{st}")
                        st, _h, body = _req(port, "POST", path, b"", form)
                        expect(st == 404 and st not in (401, 403),
                               f"{tag}/{state} POST {path} 应 404（禁 401/403）：{st}")
                        expect(json.loads(body) == {"error": "not-found"},
                               f"{tag}/{state} POST {path} body 不符：{body[:80]}")
            finally:
                _stop(p)
    finally:
        if old is not None:
            env.subenv[PUBLIC_ORIGIN_ENV] = old


def case_b56_mcp_oauth_meta(env) -> None:
    if not _webui_ready():
        from matrix.core import skip
        skip("webui_server.py 尚未就绪")
    saved = os.environ.pop(PUBLIC_ORIGIN_ENV, None)
    try:
        _leg_inactive(env)
        _leg_active(env)
        _leg_redirect_contract(env)
        _leg_legacy_cleanup(env)
        _leg_store_strict(env)
        _leg_basic_parse(env)
        _leg_http_disabled(env)
        print("[b56-oauth-meta] 禁用 fail-closed / 零反射 / PRM+AS / redirect 契约 / "
              "直签 302 / 遗留清理 / 严格表 / Basic / 真实 HTTP 禁用态 ok")
    finally:
        if saved is not None:
            os.environ[PUBLIC_ORIGIN_ENV] = saved


if __name__ == "__main__":
    from matrix.env import Env
    _env = Env(_free_port(), sys.executable)
    try:
        _env.start_broker()
        case_b56_mcp_oauth_meta(_env)
        print("[b56-oauth-meta] PASS")
    finally:
        _env.cleanup()
