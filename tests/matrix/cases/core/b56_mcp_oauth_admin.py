"""b56-oauth-admin：批56 v1.14.1 MCP OAuth 2.1 Client 管理面（spec §三 契约 C）。

覆盖：
  · 真实进程：`overview` 默认形状 → 未登录 401 / 无 `X-WebUI: 1` 403 → 保存
    `config`（非法 origin 422）→ 创建 Client（201 一次性 `client_secret`、列表
    零明文/零哈希、拒保留席位名/裸根回跳）→ `redirect_uris` 全量复校（未知 404）
    → `GET /oauth/authorize` 校验白名单与 PKCE 后**直接 302 签发 code** → 换
    `access`/`refresh` → `/mcp` 200 & refresh 200 → `DELETE` 删除 Client（断言
    `revoked_tokens > 0` 且列表已不含该 `client_id`）→ 立即验 `/mcp` **401** &
    refresh **401 invalid_client**（client 已删，绝不铸币）→ 同 data_dir 重启再验
    仍 401 且不在列表、重复 DELETE 返 404 → 表损坏 `corrupt` 拒覆盖（500）；
  · 进程内：假 handler 直呼管理面（CSRF 拒绝、active_tokens 计数、删除式吊销
    级联清空 codes/access/refresh + 移除 client）+ env 覆盖展示优先级。
零真睡：一次真实 spawn + 一次同 data_dir 重启（持久化真验），其余全进程内。
"""
from __future__ import annotations

import base64
import hashlib
import http.client
import io
import json
import os
import re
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
from matrix.webui_support import _spawn_webui_port, _webui_ready  # noqa: E402


def _b62_v2e(obj, code, legacy=None):
    from v2_contract import V2_ERROR_CATALOG
    e = obj.get("error") if isinstance(obj, dict) and obj.get("ok") is False and set(obj) == {"ok", "error"} else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return (isinstance(e, dict) and e.get("code") == code and code in V2_ERROR_CATALOG and isinstance(e.get("message"), str) and bool(e["message"])
            and isinstance(e.get("hint"), str) and bool(e["hint"]) and e.get("retryable") is V2_ERROR_CATALOG[code]["retryable"]
            and (legacy is None or d.get("legacy_error") == legacy))


OAUTH_CFG_FILE = "mcp-oauth.json"
PUBLIC_ORIGIN_ENV = "MCP_OAUTH_PUBLIC_ORIGIN"
ORIGIN = "https://node-1.example.test"
REDIRECT = "https://oauth-redirect.googleusercontent.com/r/"
REDIRECT2 = "https://app.example.com/cb"
_CONFIG_KEYS = {"enabled", "public_origin", "env_override", "effective_origin",
                "active", "issuer", "resource", "resource_metadata_url"}
_CLIENT_KEYS = {"client_id", "name", "machine", "redirect_uris", "created_at",
                "active_tokens", "revoked"}
_HEX64 = re.compile(r"[0-9a-f]{64}")
_MODS = None


def _mods():
    """延迟 import 生产模块（注册表加载期零产品依赖）。"""
    global _MODS
    if _MODS is None:
        app = str(APP_DIR)
        if app not in sys.path:
            sys.path.insert(0, app)
        import webui_mcp_oauth_admin as admin
        import webui_mcp_oauth_core as core
        import webui_mcp_oauth_store as store
        _MODS = SimpleNamespace(admin=admin, core=core, store=store)
    return _MODS


class _AH:
    """最小 fake handler：admin 面 `_json/_read_json_checked/_csrf_ok/_drain_body`。"""

    def __init__(self, body=None, csrf=True, remote="127.0.0.1"):
        raw = b"" if body is None else json.dumps(body).encode("utf-8")
        self.headers = {"Content-Length": str(len(raw))} if raw else {}
        self.rfile = io.BytesIO(raw)
        self.wfile = io.BytesIO()
        self.client_address = (remote, 52000)
        self.close_connection = False
        self._body_consumed = False
        self._csrf = bool(csrf)
        self.code = 0
        self.obj = None

    def _csrf_ok(self):
        return self._csrf

    def _remote(self):
        return self.client_address[0]

    def _drain_body(self):
        if self._body_consumed:
            return
        self._body_consumed = True
        raw = self.headers.get("Content-Length") or "0"
        if str(raw).isdigit() and int(raw) <= 1 << 20:
            self.rfile.read(int(raw))

    def _read_json_checked(self, limit=None):
        if self._body_consumed:
            return {}, None
        self._body_consumed = True
        raw = self.headers.get("Content-Length") or "0"
        n = int(raw) if str(raw).isdigit() else 0
        blob = self.rfile.read(n) if n else b""
        if not blob:
            return {}, None
        try:
            return json.loads(blob.decode("utf-8")), None
        except (ValueError, UnicodeDecodeError):
            return None, (400, "bad-json")

    def _json(self, code, obj):
        self.code = int(code)
        self.obj = obj


def _gw(d: Path):
    return SimpleNamespace(data=d, args=SimpleNamespace(base=""),
                           _audit_admin=lambda *a, **k: None)


def _dir(env, tag: str) -> Path:
    d = env.tmp / f"b56-admin-{tag}"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _pkce_pair():
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(
        verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")
    return verifier, challenge


def _overview(gw):
    code, body = _mods().admin.handle_get(gw, "/api/admin/oauth/overview")
    expect(code == 200 and body["ok"] is True, f"overview 应 200：{code} {body}")
    expect(body["corrupt"] is False, f"overview 不应 corrupt：{body['corrupt']}")
    expect(set(body["config"]) == _CONFIG_KEYS,
           f"config 字段集不符：{sorted(set(body['config']) ^ _CONFIG_KEYS)}")
    return body


# ---------------------------------------------------------------- 进程内

def _leg_inproc(env) -> None:
    m = _mods()
    admin, store = m.admin, m.store
    d = _dir(env, "inproc")
    gw = _gw(d)
    body = _overview(gw)
    expect(body["clients"] == [] and body["config"]["active"] is False
           and body["config"]["issuer"] == "" and body["config"]["resource"] == "",
           f"空表 overview 不符：{body}")
    expect(admin.handle_get(gw, "/api/admin/oauth/nope")[0] == 404,
           "未知 GET 路径应 404")

    # CSRF 缺失 ⇒ 中心 CSRF 路由门 403（散落 handler 内手写 _csrf_ok 已收敛至中心门）
    from webui_http import HttpBase
    h = _AH({"enabled": True, "public_origin": ORIGIN}, csrf=False)
    gate_ok = HttpBase._csrf_route_gate(h, "/api/admin/oauth/config", "POST")
    expect(gate_ok is False and h.code == 403 and _b62_v2e(h.obj, "forbidden"),
           f"无 CSRF 经中心门应 403 forbidden：gate={gate_ok} {h.code} {h.obj}")

    # 保存 config；非法 origin ⇒ 422
    h = _AH({"enabled": True, "public_origin": ORIGIN})
    admin.handle_post(h, gw, "/api/admin/oauth/config")
    expect(h.code == 200 and h.obj["ok"] is True
           and h.obj["overview"]["config"]["active"] is True
           and h.obj["overview"]["config"]["issuer"] == ORIGIN
           and h.obj["overview"]["config"]["resource"] == ORIGIN + "/mcp"
           and h.obj["overview"]["config"]["resource_metadata_url"]
           == ORIGIN + "/.well-known/oauth-protected-resource/mcp",
           f"config 保存不符：{h.code} {h.obj}")
    for bad_origin in ("http://evil.example", "https://ok.example/sub",
                       "https://u:p@ok.example", "localhost"):
        h = _AH({"enabled": True, "public_origin": bad_origin})
        admin.handle_post(h, gw, "/api/admin/oauth/config")
        expect(h.code == 422 and h.obj == {"error": "invalid-origin"},
               f"非法 origin {bad_origin!r} 应 422：{h.code} {h.obj}")

    # 创建 Client：一次性 secret + 列表零明文/零哈希
    h = _AH({"name": "Gemini", "machine": "gemini-app",
             "redirect_uris": [REDIRECT]})
    admin.handle_post(h, gw, "/api/admin/oauth/clients")
    expect(h.code == 201 and h.obj["ok"] is True, f"创建 client 应 201：{h.code}")
    cid, secret = h.obj["client_id"], h.obj["client_secret"]
    expect(cid.startswith("mqa_cid_") and re.fullmatch(r"[0-9a-f]{64}", secret),
           f"client 形状异常：{cid} {len(secret)}")
    mask = {k: v for k, v in h.obj.items() if k != "client_secret"}
    expect(secret not in json.dumps(mask), "secret 不得出现在创建响应其它字段")
    ov = h.obj["overview"]
    item = ov["clients"][0]
    expect(set(item) == _CLIENT_KEYS, f"client 字段集不符：{sorted(item)}")
    expect(item["redirect_uris"] == [REDIRECT] and item["revoked"] is False
           and isinstance(item["created_at"], int) and item["active_tokens"] == 0,
           f"client 列表项不符：{item}")
    dumped = json.dumps(ov)
    for leak in ("client_secret", "salt", "sha256", secret):
        expect(leak not in dumped, f"overview 泄露敏感字段：{leak}")

    # 保留席位名 / 非法机器名 / 非法回跳全拒
    for bad_machine in ("webui-gateway", "human-user", "bad machine!", ""):
        h = _AH({"name": "X", "machine": bad_machine,
                 "redirect_uris": [REDIRECT2]})
        admin.handle_post(h, gw, "/api/admin/oauth/clients")
        expect(h.code == 422 and h.obj == {"error": "bad-machine"},
               f"机器 {bad_machine!r} 应 422 bad-machine：{h.code} {h.obj}")
    for bad_red in (["https://cb.example.com/"], ["*"],
                    ["http://evil.example/cb"], [], "https://cb.example.com/cb"):
        h = _AH({"name": "X", "machine": "x-app", "redirect_uris": bad_red})
        admin.handle_post(h, gw, "/api/admin/oauth/clients")
        expect(h.code == 422 and h.obj == {"error": "invalid-redirect-uri"},
               f"回跳 {bad_red!r} 应 422：{h.code} {h.obj}")

    # redirect_uris 全量复校 + 未知 404
    h = _AH({"redirect_uris": [REDIRECT2]})
    admin.handle_post(h, gw, f"/api/admin/oauth/clients/{cid}/redirect-uris")
    expect(h.code == 200
           and h.obj["overview"]["clients"][0]["redirect_uris"] == [REDIRECT2],
           f"更新回跳失败：{h.code} {h.obj}")
    h = _AH({"redirect_uris": [REDIRECT2]})
    admin.handle_post(h, gw, "/api/admin/oauth/clients/mqa_cid_nope/redirect-uris")
    expect(h.code == 404 and h.obj == {"error": "not-found"},
           f"未知 client 更新应 404：{h.code} {h.obj}")

    # 铸币 → active_tokens 计数 → 删除式吊销（级联清空 + 移除 client）
    verifier, challenge = _pkce_pair()
    st, code = store.authorize_issue(
        d, client_id=cid, redirect_uri=REDIRECT2, challenge=challenge,
        resource=ORIGIN + "/mcp", scope="mcp:tools", machine="gemini-app")
    expect(st == "ok" and code.startswith("mqa_cd_"), f"授权码签发失败：{st}")
    st, pair = store.exchange_code(d, code, cid, REDIRECT2,
                                   ORIGIN + "/mcp", verifier)
    expect(st == "ok", f"兑换失败：{st}")
    # 再铸一枚 code 留在表内，验证删除时连 codes 一起清空
    st, pending = store.authorize_issue(
        d, client_id=cid, redirect_uri=REDIRECT2, challenge=challenge,
        resource=ORIGIN + "/mcp", scope="mcp:tools", machine="gemini-app")
    expect(st == "ok" and pending.startswith("mqa_cd_"), f"待清 code 签发失败：{st}")
    body = _overview(gw)
    expect(body["clients"][0]["active_tokens"] == 1,
           f"active_tokens 应 1：{body['clients'][0]}")
    expect(admin.handle_delete(
        _AH(), gw, "/api/admin/oauth/clients/mqa_cid_nope")[0] == 404,
        "未知删除应 404")
    code_del, del_body = admin.handle_delete(
        _AH(), gw, f"/api/admin/oauth/clients/{cid}")
    expect(code_del == 200 and del_body["ok"] is True
           and del_body["revoked_tokens"] == 2
           and del_body["overview"]["clients"] == [],
           f"删除结果不符：{code_del} {del_body}")
    expect(store.verify_access_token(
        d, {"Authorization": "Bearer " + pair["access_token"]}) is None,
        "删除后 access 应失效")
    expect(store.refresh_exchange(d, pair["refresh_token"], cid)[0] == "invalid",
           "删除后 refresh 应失效")
    expect(store.client_lookup(d, cid) is None, "删除后 client 不得存在")
    table = json.loads((d / OAUTH_CFG_FILE).read_text(encoding="utf-8"))
    for key in ("clients", "codes", "access", "refresh"):
        expect(all(r.get("client_id") != cid for r in table[key]),
               f"删除后 {key} 不得残留该 client")
    expect(len(table["codes"]) == 0, f"删除后不得残留待用 code：{table['codes']}")
    expect(admin.handle_delete(
        _AH(), gw, f"/api/admin/oauth/clients/{cid}")[0] == 404,
        "重复删除应 404")
    h = _AH({})
    admin.handle_post(h, gw, "/api/admin/oauth/unknown")
    expect(h.code == 404 and h.obj == {"error": "not-found"},
           f"未知 POST 路径应 404：{h.code} {h.obj}")

    # env 覆盖展示优先级（worker 进程内临时，随即还原）
    saved = os.environ.get(PUBLIC_ORIGIN_ENV)
    try:
        os.environ[PUBLIC_ORIGIN_ENV] = "https://env.example"
        body = _overview(gw)
        expect(body["config"]["env_override"] == "https://env.example"
               and body["config"]["effective_origin"] == "https://env.example"
               and body["config"]["active"] is True,
               f"env 覆盖展示不符：{body['config']}")
        os.environ[PUBLIC_ORIGIN_ENV] = "https://env.example/sub"
        body = _overview(gw)
        expect(body["config"]["active"] is False
               and body["config"]["env_override"] == "https://env.example/sub",
               f"非法 env 应禁用：{body['config']}")
    finally:
        if saved is None:
            os.environ.pop(PUBLIC_ORIGIN_ENV, None)
        else:
            os.environ[PUBLIC_ORIGIN_ENV] = saved

    # 表损坏：overview corrupt + config 拒覆盖 500
    d2 = _dir(env, "corrupt")
    (d2 / OAUTH_CFG_FILE).write_text("{bad", encoding="utf-8")
    gw2 = _gw(d2)
    code2, body2 = admin.handle_get(gw2, "/api/admin/oauth/overview")
    expect(code2 == 200 and body2["corrupt"] is True and body2["clients"] == [],
           f"损坏表 overview 应 corrupt：{code2} {body2}")
    h = _AH({"enabled": True, "public_origin": ORIGIN})
    admin.handle_post(h, gw2, "/api/admin/oauth/config")
    expect(h.code == 500 and h.obj == {"error": "corrupt"},
           f"损坏表 config 应 500 corrupt：{h.code} {h.obj}")
    expect((d2 / OAUTH_CFG_FILE).read_text(encoding="utf-8") == "{bad",
           "损坏表绝不允许被覆盖重写")
    print("[b56-oauth-admin] inproc: CSRF/一次性 secret/复校/删除式吊销/env/corrupt ok")


# ---------------------------------------------------------------- HTTP 真腿

def _req(port, method, path, body=None, headers=None, timeout=10.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        raw = resp.read()
        return (resp.status,
                {str(k).lower(): str(v) for k, v in resp.getheaders()}, raw)
    finally:
        conn.close()


def _areq(port, method, path, admin, obj=None):
    body = None if obj is None else json.dumps(obj).encode("utf-8")
    hdrs = {"Authorization": f"Bearer {admin}",
            "Origin": f"http://127.0.0.1:{port}", "X-WebUI": "1"}
    if body is not None:
        hdrs["Content-Type"] = "application/json"
    return _req(port, method, path, body, hdrs)


def _stop(p) -> None:
    if p is None:
        return
    try:
        p.terminate()
        p.wait(timeout=10)
    except (OSError, TypeError):
        pass
    except Exception:                       # noqa: BLE001 — 兜底强杀
        try:
            p.kill()
        except OSError:
            pass


def _admin_overview(port, admin):
    st, hdrs, body = _areq(port, "GET", "/api/admin/oauth/overview", admin)
    expect(st == 200 and hdrs.get("cache-control") == "no-store",
           f"overview 应 200+no-store：{st} {hdrs}")
    return json.loads(body)


def _leg_http(env) -> None:
    old_env = env.subenv.pop(PUBLIC_ORIGIN_ENV, None)
    data = env.tmp / "b56-admin-http"
    p = None
    try:
        p, port, data = _spawn_webui_port(env, port=_free_port(),
                                          data_dir=data, auth_mode="on")
        admin = (data / "admin-token").read_text(encoding="utf-8").strip()

        st, hdrs, _b = _req(port, "GET", "/api/admin/oauth/overview")
        expect(st == 401 and hdrs.get("www-authenticate") == "Bearer",
               f"未登录 overview 应 401：{st} {hdrs}")
        st, _h, _b = _req(port, "POST", "/api/admin/oauth/config",
                          json.dumps({"enabled": True,
                                      "public_origin": ORIGIN}).encode(),
                          {"Authorization": f"Bearer {admin}",
                           "Origin": f"http://127.0.0.1:{port}",
                           "Content-Type": "application/json"})
        expect(st == 403 and _b62_v2e(json.loads(_b), "forbidden"), f"无 X-WebUI 应 403 forbidden：{st} {_b[:120]}")
        st, _h, _b = _req(port, "POST", "/api/admin/oauth/config",
                          json.dumps({"enabled": True,
                                      "public_origin": ORIGIN}).encode(),
                          {"Authorization": f"Bearer {admin}",
                           "Origin": "https://evil.example",
                           "X-WebUI": "1",
                           "Content-Type": "application/json"})
        expect(st == 403 and _b62_v2e(json.loads(_b), "forbidden"), f"错 Origin 应 403 forbidden：{st} {_b[:120]}")

        ov = _admin_overview(port, admin)
        expect(ov["corrupt"] is False and ov["config"]["active"] is False
               and ov["config"]["enabled"] is False and ov["clients"] == [],
               f"默认 overview 不符：{ov}")

        st, hdrs, body = _areq(port, "POST", "/api/admin/oauth/config", admin,
                               {"enabled": True, "public_origin": ORIGIN})
        expect(st == 200 and hdrs.get("cache-control") == "no-store",
               f"保存 config 应 200+no-store：{st} {body[:120]}")
        saved = json.loads(body)["overview"]
        expect(saved["config"]["enabled"] is True
               and saved["config"]["active"] is True
               and saved["config"]["public_origin"] == ORIGIN
               and saved["config"]["issuer"] == ORIGIN,
               f"保存后 overview 不符：{saved['config']}")
        st, _h, body = _areq(port, "POST", "/api/admin/oauth/config", admin,
                             {"enabled": True,
                              "public_origin": "http://evil.example"})
        expect(st == 400 and _b62_v2e(json.loads(body), "invalid_args", "invalid-origin"),
               f"非法 origin 应 400 invalid_args（invalid-origin）：{st} {body[:120]}")

        st, hdrs, body = _areq(port, "POST", "/api/admin/oauth/clients", admin,
                               {"name": "Gemini App", "machine": "gemini-app",
                                "redirect_uris": [REDIRECT]})
        expect(st == 201 and hdrs.get("cache-control") == "no-store",
               f"创建 client 应 201：{st} {body[:160]}")
        created = json.loads(body)
        cid, secret = created["client_id"], created["client_secret"]
        expect(cid.startswith("mqa_cid_")
               and re.fullmatch(r"[0-9a-f]{64}", secret),
               f"一次性 secret 形状异常：{cid} {len(secret)}")

        st, _h, body = _areq(port, "GET", "/api/admin/oauth/overview", admin)
        ov = json.loads(body)
        item = ov["clients"][0]
        expect(len(ov["clients"]) == 1 and set(item) == _CLIENT_KEYS
               and item["machine"] == "gemini-app"
               and item["redirect_uris"] == [REDIRECT]
               and item["revoked"] is False,
               f"overview client 项不符：{item}")
        raw = body.decode("utf-8", "replace")
        expect(_HEX64.search(raw) is None,
               "overview 禁止出现 64hex（secret/哈希）")
        for leak in ("client_secret", "salt", "sha256"):
            expect(leak not in raw, f"overview 泄露字段：{leak}")

        for bad_machine in ("webui-gateway", "human-user", "bad machine!"):
            st, _h, body = _areq(port, "POST", "/api/admin/oauth/clients", admin,
                                 {"name": "X", "machine": bad_machine,
                                  "redirect_uris": [REDIRECT2]})
            expect(st == 400 and _b62_v2e(json.loads(body), "invalid_args", "bad-machine"),
                   f"{bad_machine!r} 应 400 invalid_args（bad-machine）：{st} {body[:120]}")
        st, _h, body = _areq(port, "POST", "/api/admin/oauth/clients", admin,
                             {"name": "X", "machine": "x-app",
                              "redirect_uris": ["https://cb.example.com/"]})
        expect(st == 400 and _b62_v2e(json.loads(body), "invalid_args", "invalid-redirect-uri"),
               f"裸根回跳应 400 invalid_args（invalid-redirect-uri）：{st} {body[:120]}")

        st, _h, body = _areq(
            port, "POST", f"/api/admin/oauth/clients/{cid}/redirect-uris",
            admin, {"redirect_uris": [REDIRECT2]})
        expect(st == 200
               and json.loads(body)["overview"]["clients"][0]["redirect_uris"]
               == [REDIRECT2], f"更新回跳失败：{st} {body[:160]}")
        st, _h, body = _areq(
            port, "POST", "/api/admin/oauth/clients/mqa_cid_nope/redirect-uris",
            admin, {"redirect_uris": [REDIRECT2]})
        expect(st == 404, f"未知 client 更新应 404：{st}")

        # 真实全链：GET /oauth/authorize 直签 302 → 兑换 → /mcp 200 → refresh 200
        verifier, challenge = _pkce_pair()
        qs = urlencode({"response_type": "code", "client_id": cid,
                        "redirect_uri": REDIRECT2, "code_challenge": challenge,
                        "code_challenge_method": "S256", "state": "st-adm",
                        "resource": ORIGIN + "/mcp"})
        st, hdrs, _b = _req(port, "GET", "/oauth/authorize?" + qs)
        expect(st == 302 and hdrs.get("cache-control") == "no-store",
               f"authorize GET 应直接 302：{st} {hdrs}")
        loc = urlsplit(hdrs.get("location") or "")
        q = parse_qs(loc.query)
        expect(f"{loc.scheme}://{loc.netloc}{loc.path}" == REDIRECT2
               and (q.get("code") or [""])[0].startswith("mqa_cd_")
               and q.get("state") == ["st-adm"]
               and q.get("iss") == [ORIGIN],
               f"302 回跳不符：{hdrs.get('location')}")
        code = q["code"][0]
        st, _h, body = _req(
            port, "POST", "/oauth/token",
            urlencode({"grant_type": "authorization_code", "code": code,
                       "redirect_uri": REDIRECT2, "code_verifier": verifier,
                       "resource": ORIGIN + "/mcp", "client_id": cid,
                       "client_secret": secret}).encode(),
            {"Content-Type": "application/x-www-form-urlencoded"})
        expect(st == 200, f"兑换应 200：{st} {body[:160]}")
        pair = json.loads(body)
        access, refresh = pair["access_token"], pair["refresh_token"]

        def _mcp_ping(tok):
            return _req(port, "POST", "/mcp",
                        json.dumps({"jsonrpc": "2.0", "id": 1,
                                    "method": "ping"}).encode(),
                        {"Content-Type": "application/json",
                         "Authorization": f"Bearer {tok}"})[0]

        def _refresh(tok):
            return _req(
                port, "POST", "/oauth/token",
                urlencode({"grant_type": "refresh_token",
                           "refresh_token": tok, "client_id": cid,
                           "client_secret": secret}).encode(),
                {"Content-Type": "application/x-www-form-urlencoded"})

        expect(_mcp_ping(access) == 200, "OAuth access /mcp 应 200")
        st, _h, body = _refresh(refresh)
        expect(st == 200, f"refresh 应 200：{st} {body[:160]}")
        pair2 = json.loads(body)

        # DELETE 删除 Client：revoked_tokens > 0 且列表不再含该 client_id
        st, _h, body = _areq(port, "DELETE",
                             "/api/admin/oauth/clients/mqa_cid_nope", admin)
        expect(st == 404, f"未知删除应 404：{st}")
        st, hdrs, body = _areq(port, "DELETE",
                               f"/api/admin/oauth/clients/{cid}", admin)
        gone = json.loads(body)
        expect(st == 200 and hdrs.get("cache-control") == "no-store"
               and gone["ok"] is True and gone["revoked_tokens"] > 0
               and all(c["client_id"] != cid for c in gone["overview"]["clients"]),
               f"删除结果不符：{st} {gone}")
        expect(gone["overview"]["clients"] == [],
               f"删除后列表必须为空：{gone['overview']['clients']}")
        expect(_mcp_ping(pair2["access_token"]) == 401,
               "删除后 access 应立即 401")
        st, _h, body = _refresh(pair2["refresh_token"])
        expect(st == 401 and json.loads(body) == {"error": "invalid_client"},
               f"删除后 refresh 应 401 invalid_client：{st} {body[:120]}")
        expect(_areq(port, "DELETE",
                     f"/api/admin/oauth/clients/{cid}", admin)[0] == 404,
               "重复删除应 404")

        # 同 data_dir 重启：config 存活、已删 Client 仍不在列表、令牌仍全 401
        _stop(p)
        p = None
        p, port, data = _spawn_webui_port(env, port=_free_port(),
                                          data_dir=data, auth_mode="on")
        admin = (data / "admin-token").read_text(encoding="utf-8").strip()
        ov = _admin_overview(port, admin)
        expect(ov["config"]["enabled"] is True and ov["config"]["active"] is True
               and ov["config"]["public_origin"] == ORIGIN
               and ov["clients"] == [],
               f"重启后持久化不符：{ov}")
        expect(_mcp_ping(pair2["access_token"]) == 401,
               "重启后已删除 access 应仍 401")
        st, _h, body = _refresh(pair2["refresh_token"])
        expect(st == 401 and json.loads(body) == {"error": "invalid_client"},
               f"重启后 refresh 应仍 401 invalid_client：{st} {body[:120]}")
        st, _h, _b = _areq(port, "DELETE",
                           f"/api/admin/oauth/clients/{cid}", admin)
        expect(st == 404, f"重启后重复删除应仍 404：{st}")

        # 表损坏：corrupt 展示 + 拒覆盖
        (data / OAUTH_CFG_FILE).write_text("{bad", encoding="utf-8")
        ov = _admin_overview(port, admin)
        expect(ov["corrupt"] is True and ov["clients"] == [],
               f"损坏表 overview 应 corrupt：{ov}")
        st, _h, body = _areq(port, "POST", "/api/admin/oauth/config", admin,
                             {"enabled": True, "public_origin": ORIGIN})
        expect(st == 500 and _b62_v2e(json.loads(body), "internal_error", "corrupt"),
               f"损坏表 config 应 500 internal_error（corrupt）：{st} {body[:120]}")
        expect((data / OAUTH_CFG_FILE).read_text(encoding="utf-8") == "{bad",
               "损坏表绝不允许被覆盖重写")
        print("[b56-oauth-admin] http: overview/config/一次性 secret/复校/"
              "直签全链/删除式吊销/重启持久化 ok")
    finally:
        _stop(p)
        if old_env is not None:
            env.subenv[PUBLIC_ORIGIN_ENV] = old_env


def case_b56_mcp_oauth_admin(env) -> None:
    if not _webui_ready():
        from matrix.core import skip
        skip("webui_server.py 尚未就绪")
    saved = os.environ.pop(PUBLIC_ORIGIN_ENV, None)
    try:
        _leg_inproc(env)
        _leg_http(env)
    finally:
        if saved is not None:
            os.environ[PUBLIC_ORIGIN_ENV] = saved


if __name__ == "__main__":
    from matrix.env import Env
    _env = Env(_free_port(), sys.executable)
    try:
        _env.start_broker()
        case_b56_mcp_oauth_admin(_env)
        print("[b56-oauth-admin] PASS")
    finally:
        _env.cleanup()
