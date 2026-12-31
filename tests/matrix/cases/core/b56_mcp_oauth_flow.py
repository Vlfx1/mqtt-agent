"""b56-oauth-flow：批56 v1.14.1 MCP OAuth 2.1 全链/双轨/安全负例（契约 A / P-2 / P-3）。

覆盖：真进程全链（GET /oauth/authorize 校验白名单与 PKCE 后直接 302 签发
code+state+iss → token basic 兑换 → /mcp tools/list 恒 7 工具 + bus_doctor
isError=false → refresh 轮换 → revoke → 401）+ 静态 64hex 启停双态 200 + OAuth
Token 不污染 mcp_enroll；进程内负例（缺/plain PKCE、错 verifier/resource、并发
单胜、code 重放杀族、15s 宽限窗内外 refresh、非法/编码穿越/裸根 redirect 本地
400 绝不 302、POST authorize 405、无 WebUI 管理员凭据仍可 OAuth、全局限速 429、
损坏表 OAuth 401 且静态 200、删除式吊销级联清空、磁盘零明文、历史 `revoked: true`
零迁移清理）。零真睡：store 时钟注入。
"""
from __future__ import annotations

import base64, hashlib, http.client, io, json, os, re, secrets
import subprocess, sys, threading
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlencode, urlsplit

if __name__ == "__main__":              # 独立自跑（不依赖 matrix.registry）
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import expect  # noqa: E402
from matrix.paths import APP_DIR, HERE  # noqa: E402
from matrix.ports import _free_port  # noqa: E402
from matrix.webui_support import _spawn_webui_port, _webui_ready  # noqa: E402

OAUTH_CFG_FILE, PUBLIC_ORIGIN_ENV = "mcp-oauth.json", "MCP_OAUTH_PUBLIC_ORIGIN"
ORIGIN, REDIRECT = "http://127.0.0.1:9", "http://127.0.0.1:9/cb"
_TOOL_NAMES = {"bus_send", "bus_brief", "bus_query", "bus_doctor"}
_TOKEN_RE = re.compile(r"^token: ([0-9a-f]{64})$", re.M)
_MODS = None


def _mods():
    """延迟 import 生产模块（注册表加载期零产品依赖）。"""
    global _MODS
    if _MODS is None:
        app = str(APP_DIR)
        if app not in sys.path:
            sys.path.insert(0, app)
        import webui_auth as auth
        import webui_mcp as mcp_mod
        import webui_mcp_auth as mcp_auth
        import webui_mcp_oauth_core as core
        import webui_mcp_oauth_flow as flow
        import webui_mcp_oauth_store as store
        import webui_mcp_tools as tools
        _MODS = SimpleNamespace(auth=auth, mcp=mcp_mod, mcp_auth=mcp_auth,
                                core=core, flow=flow, store=store, tools=tools)
    return _MODS


class _H:
    """最小 fake handler：send_raw / form 读取 / keep-alive 排空三面。"""
    def __init__(self, headers=None, body=b"", remote="127.0.0.1"):
        self.headers = dict(headers or {})
        if body:
            self.headers.setdefault("Content-Length", str(len(body)))
        self.rfile, self.wfile = io.BytesIO(body), io.BytesIO()
        self.client_address = (remote, 51000)
        self.close_connection = self._body_consumed = False
        self.code, self.out = 0, {}
    def send_response(self, code): self.code = int(code)
    def send_header(self, key, value): self.out[str(key).lower()] = str(value)
    def end_headers(self): pass
    def _remote_real(self): return self.client_address[0]
    def body(self): return self.wfile.getvalue()
    def text(self): return self.body().decode("utf-8", "replace")
    def json(self): return json.loads(self.text())
    def _drain_body(self):
        if self._body_consumed:
            return
        self._body_consumed = True
        raw = self.headers.get("Content-Length")
        if raw and str(raw).isdigit() and int(raw) <= 1 << 20:
            self.rfile.read(int(raw))


def _dir(env, tag: str) -> Path:
    d = env.tmp / f"b56-flow-{tag}"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _gw(d: Path, base: str = "", rate=None):
    """无任何 WebUI 管理员凭据属性：静态 Client 独立鉴权（等价 WEBUI_AUTH=off）。"""
    return SimpleNamespace(
        data=d, args=SimpleNamespace(base=base, broker_host="127.0.0.1",
                                     broker_port=1883),
        oauth_rate=rate if rate is not None else _mods().core.OAuthRateBucket(10 ** 6, 10 ** 6),
        oauth_token_rate=_mods().core.OAuthRateBucket(10 ** 6, 10 ** 6),
        _audit_admin=lambda *a, **k: None, mcp_enroll=None,
        connected=SimpleNamespace(is_set=lambda: True), _hidden_ns=set(),
        archive=SimpleNamespace(get_seat=lambda *a: None, counts=lambda: {},
                                mcp_seat_known=lambda *a: False,
                                mcp_peer_rows=lambda *a: [],
                                mcp_known_ns=lambda: []))


def _pkce_pair():
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(
        verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")
    return verifier, challenge


def _params(cid, challenge, **over):
    base = {"response_type": "code", "client_id": cid, "redirect_uri": REDIRECT,
            "code_challenge": challenge, "code_challenge_method": "S256",
            "state": "st-1", "resource": ORIGIN + "/mcp"}
    base.update(over)
    return base


def _get_authorize(gw, params):
    h = _H()
    _mods().flow.handle_oauth_get(h, gw, "/oauth/authorize",
                                  {k: [v] for k, v in params.items()})
    return h


def _post_authorize(gw, fields):
    body = urlencode(fields).encode()
    h = _H({"Content-Type": "application/x-www-form-urlencoded"}, body)
    _mods().flow.handle_oauth_post(h, gw, "/oauth/authorize")
    return h


def _post_token(gw, fields, basic: str | None = None, **headers):
    hdrs = {"Content-Type": "application/x-www-form-urlencoded"}
    if basic:
        hdrs["Authorization"] = "Basic " + basic
    hdrs.update(headers)
    h = _H(hdrs, urlencode(fields).encode())
    _mods().flow.handle_oauth_post(h, gw, "/oauth/token")
    return h


def _mcp_post(gw, obj, token=None):
    hdrs = {"Content-Type": "application/json"}
    if token:
        hdrs["Authorization"] = "Bearer " + token
    h = _H(hdrs, json.dumps(obj).encode())
    _mods().mcp.handle_mcp_post(h, gw)
    return h


def _issued(h):
    """从授权 302 抽 (code, state, iss) 与回跳地址。"""
    loc = urlsplit(h.out.get("location") or "")
    query = parse_qs(loc.query)
    return f"{loc.scheme}://{loc.netloc}{loc.path}", query


def _expect_400(h, tag: str) -> None:
    expect(h.code == 400, f"{tag} 应本地 400：{h.code}")
    expect(not h.out.get("location"), f"{tag} 绝不 302：{h.out.get('location')!r}")
    expect(h.out.get("cache-control") == "no-store", f"{tag} 应 no-store：{h.out}")


# ---------------------------------------------------------------- 存储层

def _leg_store(env) -> None:
    """PKCE/消费一次/并发单胜/重放杀族/15s 宽限/删除式吊销/零明文/损坏/零迁移。"""
    store = _mods().store
    d = _dir(env, "store")
    empty = store.load(d)
    expect(empty["clients"] == [] and empty["config"]["enabled"] is False,
           "缺失表应回空表")
    store.config_set(d, True, ORIGIN)
    rec, secret = store.client_create(d, "Store", "store-app", [REDIRECT])
    cid = rec["client_id"]
    expect(cid.startswith("mqa_cid_") and re.fullmatch(r"[0-9a-f]{64}", secret),
           f"client_id/secret 形状异常：{cid} {len(secret)}")
    expect(secret not in json.dumps(rec), "client_create 返回值不得含明文 secret")
    expect(store.client_lookup(d, cid)["client_id"] == cid, "无密 lookup 应命中")
    expect(store.client_lookup(d, cid, secret) is not None, "正确 secret 应命中")
    expect(store.client_lookup(d, cid, "0" * 64) is None, "错 secret 应拒")
    expect(store.client_lookup(d, "mqa_cid_dead") is None, "未知 client 应拒")
    verifier, challenge = _pkce_pair()
    st, code = store.authorize_issue(
        d, client_id=cid, redirect_uri=REDIRECT, challenge=challenge,
        resource=ORIGIN + "/mcp", scope="mcp:tools", machine="store-app")
    expect(st == "ok" and code.startswith("mqa_cd_"), f"authorize_issue 异常：{st}")
    # 错 verifier：仍消费 code；二次兑换 = 重放
    st, _ = store.exchange_code(d, code, cid, REDIRECT, ORIGIN + "/mcp", "x" * 43)
    expect(st == "invalid", f"错 verifier 应 invalid：{st}")
    st, _ = store.exchange_code(d, code, cid, REDIRECT, ORIGIN + "/mcp", verifier)
    expect(st == "replay", f"已消费 code 应 replay：{st}")
    def _issue(tag: str):
        v, c = _pkce_pair()
        s, raw = store.authorize_issue(
            d, client_id=cid, redirect_uri=REDIRECT, challenge=c,
            resource=ORIGIN + "/mcp", scope="mcp:tools", machine="store-app")
        expect(s == "ok", f"issue {tag} 失败：{s}")
        return raw, v
    # 正确兑换 → 双 token；错 resource 单独消费；缺省 resource 放行
    raw, v = _issue("ok")
    st, pair = store.exchange_code(d, raw, cid, REDIRECT, ORIGIN + "/mcp", v)
    expect(st == "ok" and pair["access_token"].startswith("mqa_at_")
           and pair["refresh_token"].startswith("mqa_rt_")
           and pair["token_type"] == "Bearer" and pair["expires_in"] == 3600,
           f"兑换失败：{st} {pair}")
    raw2, v2 = _issue("res")
    st, _ = store.exchange_code(d, raw2, cid, REDIRECT, ORIGIN + "/other", v2)
    expect(st == "invalid", f"错 resource 应 invalid：{st}")
    raw3, v3 = _issue("nores")
    st, pair3 = store.exchange_code(d, raw3, cid, REDIRECT, "", v3)
    expect(st == "ok", f"缺省 resource 应放行：{st}")
    access = pair["access_token"]
    hdrs = {"Authorization": f"Bearer {access}"}
    info = store.verify_access_token(d, hdrs)
    expect(info and info["machine"] == "store-app" and info["oauth"] is True
           and len(info["token_id"]) == 8, f"verify_access_token 异常：{info}")
    expect(store.verify_access_token(
        d, {"Authorization": "Bearer " + "0" * 64}) is None,
        "64hex 静态形态绝不算 OAuth")
    expect(store.verify_access_token(d, {"Authorization": "Basic x"}) is None,
           "非 Bearer 应拒")
    # 并发兑换同一 code：恰一成功，其余 replay 并级联吊销
    raw4, v4 = _issue("race")
    results, barrier = [], threading.Barrier(4)
    def _race():
        barrier.wait(5)
        results.append(store.exchange_code(d, raw4, cid, REDIRECT,
                                           ORIGIN + "/mcp", v4)[0])
    threads = [threading.Thread(target=_race) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
    expect(results.count("ok") == 1 and len(results) == 4,
           f"并发兑换应恰一成功：{results}")
    # 15s 宽限：窗内重试放行（锚点不后移），窗外重放杀家族
    raw5, v5 = _issue("grace")
    st, p5 = store.exchange_code(d, raw5, cid, REDIRECT, ORIGIN + "/mcp", v5)
    expect(st == "ok", f"grace 基线失败：{st}")
    old_clock = store._set_clock_for_test(lambda: 1_000_000.0)
    try:
        st, _p6 = store.refresh_exchange(d, p5["refresh_token"], cid)
        expect(st == "ok", f"首次轮换应 ok：{st}")
        st, p7 = store.refresh_exchange(d, p5["refresh_token"], cid)
        expect(st == "ok", f"15s 窗内重试应放行：{st}")
        prev = store._set_clock_for_test(lambda: 1_000_016.0)
        st, _ = store.refresh_exchange(d, p5["refresh_token"], cid)
        expect(st == "replay", f"窗外重放应 replay：{st}")
        expect(store.verify_access_token(
            d, {"Authorization": f"Bearer {p7['access_token']}"}) is None,
            "重放应级联吊销整族 access")
        expect(store.refresh_exchange(d, p7["refresh_token"], cid)[0] == "invalid",
               "整族 refresh 应失效")
        store._set_clock_for_test(prev)
    finally:
        store._set_clock_for_test(old_clock)
    # 过期 code（时钟注入）：签发于注入时钟，前进 61s 必失效
    old_clock = store._set_clock_for_test(lambda: 2_000_000.0)
    try:
        v6, c6 = _pkce_pair()
        st, raw6 = store.authorize_issue(
            d, client_id=cid, redirect_uri=REDIRECT, challenge=c6,
            resource=ORIGIN + "/mcp", scope="mcp:tools", machine="store-app")
        expect(st == "ok", f"过期用例签码失败：{st}")
        store._set_clock_for_test(lambda: 2_000_061.0)
        st, _ = store.exchange_code(d, raw6, cid, REDIRECT, "", v6)
        expect(st == "invalid", f"过期 code 应 invalid：{st}")
    finally:
        store._set_clock_for_test(old_clock)
    # revoke：未知恒 0；access 单杀；refresh 杀整族
    expect(store.revoke_token(d, "mqa_at_nope", cid) == 0, "未知 token 应 0")
    raw7, v7 = _issue("rev")
    st, p8 = store.exchange_code(d, raw7, cid, REDIRECT, "", v7)
    expect(st == "ok", "revoke 基线兑换失败")
    expect(store.revoke_token(d, p8["access_token"], cid) == 1, "access 应单杀")
    expect(store.verify_access_token(
        d, {"Authorization": f"Bearer {p8['access_token']}"}) is None,
        "已吊销 access 应拒")
    raw8, v8 = _issue("rev2")
    st, p9 = store.exchange_code(d, raw8, cid, REDIRECT, "", v8)
    expect(st == "ok", "revoke family 基线失败")
    expect(store.revoke_token(d, p9["refresh_token"], cid) == 2,
           "refresh 应级联吊销整族（2 条）")
    expect(store.verify_access_token(
        d, {"Authorization": f"Bearer {p9['access_token']}"}) is None,
        "族吊销后 access 应拒")
    # 删除式吊销：级联清空其 codes/access/refresh 并彻底移除 client
    rec2, secret2 = store.client_create(d, "Gone", "gone-app", [REDIRECT])
    cid2 = rec2["client_id"]
    v9, c9 = _pkce_pair()
    st, raw9 = store.authorize_issue(
        d, client_id=cid2, redirect_uri=REDIRECT, challenge=c9,
        resource=ORIGIN + "/mcp", scope="mcp:tools", machine="gone-app")
    expect(st == "ok", f"待删 client 签码失败：{st}")
    st, p10 = store.exchange_code(d, raw9, cid2, REDIRECT, "", v9)
    expect(st == "ok", f"待删 client 兑换失败：{st}")
    expect(store.client_revoke(d, "mqa_cid_nope") is None,
           "未知 client 删除应返回 None")
    expect(store.client_revoke(d, cid2) == 2, "删除应计 2 条（access+refresh）")
    data = store.load(d)
    for key in ("clients", "codes", "access", "refresh"):
        expect(all(r.get("client_id") != cid2 for r in data[key]),
               f"删除后 {key} 不得残留该 client")
    expect(store.client_lookup(d, cid2) is None
           and store.client_lookup(d, cid2, secret2) is None,
           "删除后 client_lookup 必须 None")
    expect(store.verify_access_token(
        d, {"Authorization": f"Bearer {p10['access_token']}"}) is None,
        "删除后 access 应失效")
    expect(store.refresh_exchange(d, p10["refresh_token"], cid2)[0] == "invalid",
           "删除后 refresh 应 invalid")
    expect(store.client_revoke(d, cid2) is None, "重复删除应返回 None（404 语义）")
    # 历史遗留 `revoked: true`：读面过滤 + 下次写盘自动清理（零迁移）
    table = d / OAUTH_CFG_FILE
    legacy = json.loads(table.read_text(encoding="utf-8"))
    legacy["clients"].append({
        "client_id": "mqa_cid_2997deadbeef", "name": "Legacy",
        "machine": "legacy-app", "salt": "0" * 32, "sha256": "0" * 64,
        "redirect_uris": [REDIRECT], "created_at": 1, "revoked": True})
    table.write_text(json.dumps(legacy), encoding="utf-8")
    expect(store.load(d) is not None, "含历史 revoked 记录仍应可读")
    listed, corrupt = store.clients_list(d)
    expect(corrupt is False
           and all(c["client_id"] != "mqa_cid_2997deadbeef" for c in listed),
           f"clients_list 必须过滤历史已吊销项：{listed}")
    store.config_set(d, True, ORIGIN)      # 任意写盘即触发 _prune 清理
    pruned = json.loads(table.read_text(encoding="utf-8"))
    expect(not any(c.get("revoked") for c in pruned["clients"]),
           "写盘后历史 revoked client 必须被清除")
    expect("nonces" not in pruned, "旧版 nonces 键应随写盘平滑清除")
    # 磁盘零明文 + 物理隔离
    text = table.read_text(encoding="utf-8")
    for raw in (secret, verifier, pair["access_token"], pair["refresh_token"],
                p9["refresh_token"]):
        expect(raw not in text, f"磁盘泄露明文：{raw[:12]}…")
    expect((d / ".mcp-oauth.lock").is_file(), "独立锁文件应存在")
    expect(not (d / "mcp-tokens.json").exists(), "OAuth 表不得触碰 mcp-tokens.json")
    # 损坏表 fail-closed（拒绝覆盖），还原后恢复
    saved = text
    table.write_text("{not-json", encoding="utf-8")
    expect(store.load(d) is None, "损坏表应 load None")
    expect(store.clients_list(d) == ([], True), "损坏表 clients_list 应 corrupt")
    expect(store.verify_access_token(d, hdrs) is None, "损坏表 OAuth 应 fail-closed")
    try:
        store.config_set(d, True, ORIGIN)
        expect(False, "损坏表 config_set 应抛 OAuthError")
    except store.OAuthError as exc:
        expect(exc.code == "corrupt", f"损坏表错误码应 corrupt：{exc.code}")
    table.write_text(saved, encoding="utf-8")
    expect(store.load(d) is not None, "还原后应可读")
    print("[b56-oauth-flow] store: PKCE/单胜/重放杀族/宽限/删除吊销/零迁移/损坏 ok")


# ---------------------------------------------------------------- 进程内协议面

def _leg_inproc(env) -> None:
    """GET 直签负例矩阵 + POST 405 + 限速/无管理员凭据/损坏表 + 双轨 /mcp。"""
    m = _mods()
    store, flow = m.store, m.flow
    d = _dir(env, "inproc")
    store.config_set(d, True, ORIGIN)
    rec, secret = store.client_create(d, "InProc", "inproc-app", [REDIRECT])
    cid = rec["client_id"]
    gw = _gw(d)
    expect(not hasattr(gw, "auth_enabled"),
           "夹具故意不带任何 WebUI 管理员凭据（等价 WEBUI_AUTH=off）")
    verifier, challenge = _pkce_pair()
    good = _params(cid, challenge)
    # 正例 GET：校验通过即静默 302 签码（零页面、零写盘前置）
    h = _get_authorize(gw, good)
    expect(h.code == 302 and h.out.get("cache-control") == "no-store",
           f"authorize GET 应 302+no-store：{h.code} {h.out}")
    expect("text/html" not in (h.out.get("content-type") or ""),
           "v1.14.1 不再返回确认页")
    target, query = _issued(h)
    expect(target == REDIRECT, f"回跳地址不符：{target}")
    expect((query.get("code") or [""])[0].startswith("mqa_cd_")
           and query.get("state") == ["st-1"] and query.get("iss") == [ORIGIN],
           f"302 必须带 code+state+iss：{query}")
    # state 注入：URL 参数转义，绝不出现未编码标签
    h = _get_authorize(gw, _params(cid, challenge,
                                   state="<script>alert(1)</script>"))
    expect(h.code == 302
           and "<script" not in (h.out.get("location") or "").lower()
           and "%3Cscript%3E" in (h.out.get("location") or ""),
           f"state 必须 URL 转义：{h.out.get('location')!r}")
    # 负例矩阵：一律本地 400 html，绝不 302
    bad = [
        ("response_type", _params(cid, challenge, response_type="token")),
        ("client", _params("mqa_cid_dead", challenge)),
        ("redirect", _params(cid, challenge,
                             redirect_uri="https://evil.example/cb")),
        ("bare-root", _params(cid, challenge,
                              redirect_uri="https://evil.example/")),
        ("star", _params(cid, challenge, redirect_uri="https://evil.example/*")),
        ("http", _params(cid, challenge, redirect_uri="http://evil.example/cb")),
        ("localhost", _params(cid, challenge,
                              redirect_uri="https://localhost/cb")),
        ("enc-slash", _params(cid, challenge,
                              redirect_uri="https://evil.example/a%2Fb")),
        ("dotdot", _params(cid, challenge,
                           redirect_uri="https://evil.example/a/%2e%2e/cb")),
        ("backslash", _params(cid, challenge,
                              redirect_uri="https://evil.example/a\\b")),
        ("query", _params(cid, challenge, redirect_uri=REDIRECT + "?q=1")),
        ("no-challenge", _params(cid, "")),
        ("plain", _params(cid, challenge, code_challenge_method="plain")),
        ("bad-resource", _params(cid, challenge, resource=ORIGIN + "/other")),
    ]
    for tag, params in bad:
        h = _get_authorize(gw, params)
        _expect_400(h, f"GET {tag}")
        if tag in ("redirect", "bare-root", "star", "enc-slash"):
            expect("redirect_uri" in h.text(), f"{tag} 应转义回显完整 URI")
    # 未登记但形态合法：完整回显便于管理员加白
    h = _get_authorize(gw, _params(cid, challenge,
                                   redirect_uri="https://evil.example/cb"))
    expect("https://evil.example/cb" in h.text(), "未登记 redirect_uri 应完整回显")
    # HPP：重复键拒
    h = _H()
    flow.handle_oauth_get(h, gw, "/oauth/authorize", {
        "client_id": [cid, cid], "response_type": ["code"],
        "redirect_uri": [REDIRECT], "code_challenge": [challenge],
        "code_challenge_method": ["S256"]})
    _expect_400(h, "GET HPP")
    # POST /oauth/authorize（启用态）：405 且 Allow: GET，绝不铸币
    h = _post_authorize(gw, dict(good))
    expect(h.code == 405 and h.out.get("allow") == "GET"
           and h.out.get("cache-control") == "no-store",
           f"POST authorize 应 405+Allow: GET：{h.code} {h.out}")
    # 302 签出的 code → token basic → /mcp 双轨 → tools
    code = query["code"][0]
    basic = base64.b64encode(f"{cid}:{secret}".encode()).decode()
    h = _post_token(gw, {"grant_type": "authorization_code", "code": code,
                         "redirect_uri": REDIRECT, "code_verifier": verifier,
                         "resource": ORIGIN + "/mcp"}, basic=basic)
    expect(h.code == 200 and h.out.get("cache-control") == "no-store"
           and h.out.get("pragma") == "no-cache",
           f"token 兑换应 200+no-store：{h.code} {h.out}")
    pair = h.json()
    access = pair["access_token"]
    expect(access.startswith("mqa_at_") and pair["scope"] == "mcp:tools",
           f"token 响应异常：{pair}")
    mcp_h = _mcp_post(gw, {"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                      access)
    expect(mcp_h.code == 200, f"OAuth token /mcp 应 200：{mcp_h.code}")
    tools = (mcp_h.json().get("result") or {}).get("tools") or []
    expect({t.get("name") for t in tools} == _TOOL_NAMES,
           f"tools/list 应恒 4 工具：{len(tools)}")
    mcp_h = _mcp_post(gw, {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                           "params": {"name": "bus_doctor",
                                      "arguments": {"agent": "mqtt-agent/probe"}}},
                      access)
    result = mcp_h.json().get("result") or {}
    payload = json.loads(result["content"][0]["text"])
    expect(mcp_h.code == 200 and result.get("isError") is False
           and result.get("structuredContent") == payload
           and payload.get("mode") == "cloud"
           and payload["machine"]["name"] == "inproc-app"
           and payload["auth"]["mode"] == "oauth"
           and payload["auth"]["client_id"] == cid,
           f"bus_doctor 应 isError=false 且 auth.mode=oauth/client_id：{payload}")
    # 同 code 重放 → 400 invalid_grant 且族吊销（token 变 401）
    h = _post_token(gw, {"grant_type": "authorization_code", "code": code,
                         "redirect_uri": REDIRECT, "code_verifier": verifier},
                    basic=basic)
    expect(h.code == 400 and h.json() == {"error": "invalid_grant"},
           f"code 重放应 400 invalid_grant：{h.code} {h.text()}")
    expect(_mcp_post(gw, {"jsonrpc": "2.0", "id": 3, "method": "ping"},
                     access).code == 401, "重放杀族后 access 应 401")
    # token 端点负例：basic+post 同现 / 缺凭据 / 非 form / chunked
    h = _post_token(gw, {"grant_type": "authorization_code", "client_id": cid,
                         "client_secret": secret, "code": "x",
                         "redirect_uri": REDIRECT, "code_verifier": verifier},
                    basic=basic)
    expect(h.code == 400 and h.json()["error"] == "invalid_request",
           f"basic+post 同现应 invalid_request：{h.code}")
    h = _post_token(gw, {"grant_type": "authorization_code"})
    expect(h.code == 401 and h.json()["error"] == "invalid_client",
           f"缺凭据应 invalid_client：{h.code}")
    body = b"grant_type=authorization_code"
    h = _H({"Content-Type": "text/plain", "Content-Length": str(len(body))}, body)
    flow.handle_oauth_post(h, gw, "/oauth/token")
    expect(h.code == 400, f"非 form 应 400：{h.code}")
    h = _H({"Transfer-Encoding": "chunked",
            "Content-Type": "application/x-www-form-urlencoded"}, b"")
    flow.handle_oauth_post(h, gw, "/oauth/token")
    expect(h.code == 400 and h.close_connection, "chunked 应 400 且断连")
    # 全局限速桶：GET authorize 超限 429 + Retry-After
    gw_rate = _gw(d, rate=m.core.OAuthRateBucket(0.0, 0.0))
    h = _get_authorize(gw_rate, good)
    expect(h.code == 429 and h.json() == {"error": "rate-limited"}
           and h.out.get("retry-after") == "60",
           f"全局限速桶应 429：{h.code} {h.out} {h.text()[:80]}")
    # 无 WebUI 管理员凭据（= WEBUI_AUTH=off）：静态 Client 独立鉴权，仍正常 OAuth
    expect(_get_authorize(gw, good).code == 302, "无管理员凭据也应正常签发 code")
    # 损坏表：OAuth 401 且静态 64hex 仍 200（双轨隔离）——先铸新 OAuth token 作活锚。
    _rec, static = m.mcp_auth.issue_machine_token(d, "b56-static")
    expect(m.mcp_auth.verify_machine_token(
        d, {"Authorization": f"Bearer {static}"})["machine"] == "b56-static",
        "静态 Token 签发/校验失败")
    h = _get_authorize(gw, good)
    expect(h.code == 302, f"损坏前签码应 302：{h.code}")
    fresh_code = _issued(h)[1]["code"][0]
    h = _post_token(gw, {"grant_type": "authorization_code", "code": fresh_code,
                         "redirect_uri": REDIRECT, "code_verifier": verifier,
                         "resource": ORIGIN + "/mcp"}, basic=basic)
    expect(h.code == 200, f"损坏前 OAuth 兑换应 200：{h.code} {h.text()[:120]}")
    fresh = h.json()["access_token"]
    expect(_mcp_post(gw, {"jsonrpc": "2.0", "id": 8, "method": "ping"},
                     fresh).code == 200, "损坏前 OAuth token 应 200")
    table = d / OAUTH_CFG_FILE
    saved = table.read_text(encoding="utf-8")
    table.write_text("{bad", encoding="utf-8")
    try:
        expect(_mcp_post(gw, {"jsonrpc": "2.0", "id": 9, "method": "ping"},
                         fresh).code == 401, "损坏表 OAuth 必须 401")
        h = _mcp_post(gw, {"jsonrpc": "2.0", "id": 10, "method": "ping"}, static)
        expect(h.code == 200, f"损坏表静态 Token 仍应 200：{h.code} {h.text()[:80]}")
    finally:
        table.write_text(saved, encoding="utf-8")
    expect(_mcp_post(gw, {"jsonrpc": "2.0", "id": 11, "method": "ping"},
                     fresh).code == 200, "还原表后 OAuth token 应复活 200")
    print("[b56-oauth-flow] inproc: 直签负例/405/限速/无凭据/损坏双轨 ok")


# ---------------------------------------------------------------- HTTP 真腿

def _req(port, method, path, body=None, headers=None, timeout=10.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        return (resp.status,
                {str(k).lower(): str(v) for k, v in resp.getheaders()},
                resp.read())
    finally:
        conn.close()


def _post_form(port, path, fields, headers=None):
    hdrs = {"Content-Type": "application/x-www-form-urlencoded"}
    hdrs.update(headers or {})
    return _req(port, "POST", path, urlencode(fields).encode(), hdrs)


def _admin_req(port, method, path, admin, obj=None):
    body = None if obj is None else json.dumps(obj).encode()
    hdrs = {"Authorization": f"Bearer {admin}",
            "Origin": f"http://127.0.0.1:{port}", "X-WebUI": "1"}
    if body is not None:
        hdrs["Content-Type"] = "application/json"
    return _req(port, method, path, body, hdrs)


def _static_token(env, data: Path) -> str:
    r = subprocess.run(
        [env.python, str(APP_DIR / "webui_server.py"), "--data", str(data),
         "--mcp-token", "issue", "--machine", "b56-static"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=env.subenv)
    expect(r.returncode == 0, f"--mcp-token issue 失败：{r.stdout}{r.stderr}")
    match = _TOKEN_RE.search(r.stdout or "")
    expect(match is not None, f"issue 未打印一次性明文：{r.stdout}")
    return match.group(1)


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


def _write_cfg(data: Path, enabled: bool, origin: str) -> None:
    (data / OAUTH_CFG_FILE).write_text(json.dumps(
        {"version": 1, "config": {"enabled": bool(enabled),
                                  "public_origin": origin},
         "clients": [], "codes": [], "access": [], "refresh": []}),
        encoding="utf-8")


def _set_cfg(data: Path, enabled: bool, origin: str) -> None:
    """启停切换只改 config 段，保留 clients/tokens（防误擦双态证据）。"""
    obj = json.loads((data / OAUTH_CFG_FILE).read_text(encoding="utf-8"))
    obj["config"] = {"enabled": bool(enabled), "public_origin": origin}
    (data / OAUTH_CFG_FILE).write_text(json.dumps(obj), encoding="utf-8")


def _ping(port, token):
    return _req(port, "POST", "/mcp",
                json.dumps({"jsonrpc": "2.0", "id": 1,
                            "method": "ping"}).encode(),
                {"Content-Type": "application/json",
                 "Authorization": f"Bearer {token}"})


def _leg_http(env) -> None:
    """真实进程端到端：GET 直签全链 + 静态双轨 + 启停双态 + refresh + revoke。"""
    old_env = env.subenv.pop(PUBLIC_ORIGIN_ENV, None)
    data = env.tmp / "b56-flow-http"
    p = None
    try:
        p, port, data = _spawn_webui_port(env, port=_free_port(),
                                          data_dir=data, auth_mode="on")
        origin = f"http://127.0.0.1:{port}"
        admin = (data / "admin-token").read_text(encoding="utf-8").strip()
        _write_cfg(data, True, origin)
        from webui_archive import Archive as _SeedArchive
        _seed_arc = _SeedArchive(data / "archive.db")
        try:
            _seed_arc.ensure_seat_if_absent("mqtt-agent", "probe")
        finally:
            _seed_arc.close()
        st, hdrs, body = _req(port, "GET",
                              "/.well-known/oauth-protected-resource")
        expect(st == 200 and hdrs.get("cache-control") == "no-store",
               f"PRM 应 200+no-store：{st} {hdrs}")
        expect(json.loads(body)["resource"] == origin + "/mcp",
               f"PRM resource 应绑真实端口：{body[:160]}")
        st, _h, body = _req(port, "GET",
                            "/.well-known/oauth-authorization-server")
        as_meta = json.loads(body)
        expect(st == 200 and as_meta["issuer"] == origin
               and as_meta["token_endpoint"] == origin + "/oauth/token",
               f"AS 元数据不符：{st} {body[:160]}")
        redirect = "http://127.0.0.1:9/cb"
        st, _h, body = _admin_req(port, "POST", "/api/admin/oauth/clients",
                                  admin, {"name": "Gemini Flow",
                                          "machine": "gemini-app",
                                          "redirect_uris": [redirect]})
        expect(st == 201, f"创建 client 应 201：{st} {body[:160]}")
        created = json.loads(body)
        cid, secret = created["client_id"], created["client_secret"]
        expect(cid.startswith("mqa_cid_")
               and re.fullmatch(r"[0-9a-f]{64}", secret),
               f"client 形状异常：{cid}")
        verifier, challenge = _pkce_pair()
        qs = urlencode({"response_type": "code", "client_id": cid,
                        "redirect_uri": redirect, "code_challenge": challenge,
                        "code_challenge_method": "S256", "state": "st-flow",
                        "resource": origin + "/mcp"})
        st, hdrs, body = _req(port, "GET", "/oauth/authorize?" + qs)
        expect(st == 302 and hdrs.get("cache-control") == "no-store",
               f"authorize GET 应直接 302：{st} {hdrs} {body[:160]}")
        loc = urlsplit(hdrs.get("location") or "")
        query = parse_qs(loc.query)
        expect(f"{loc.scheme}://{loc.netloc}{loc.path}" == redirect
               and (query.get("code") or [""])[0].startswith("mqa_cd_")
               and query.get("state") == ["st-flow"]
               and query.get("iss") == [origin],
               f"302 回跳不符：{hdrs.get('location')}")
        code = query["code"][0]
        st, hdrs, _b = _post_form(port, "/oauth/authorize", {"ok": "1"})
        expect(st == 405 and hdrs.get("allow") == "GET",
               f"POST authorize 应 405+Allow: GET：{st} {hdrs}")
        basic = base64.b64encode(f"{cid}:{secret}".encode()).decode()
        st, hdrs, body = _post_form(
            port, "/oauth/token",
            {"grant_type": "authorization_code", "code": code,
             "redirect_uri": redirect, "code_verifier": verifier,
             "resource": origin + "/mcp"},
            {"Authorization": f"Basic {basic}"})
        expect(st == 200 and hdrs.get("cache-control") == "no-store",
               f"token 应 200+no-store：{st} {body[:160]}")
        pair = json.loads(body)
        access, refresh = pair["access_token"], pair["refresh_token"]
        expect(pair["token_type"] == "Bearer" and pair["expires_in"] == 3600
               and pair["scope"] == "mcp:tools", f"token 字段不符：{pair}")
        st, _h, body = _req(port, "POST", "/mcp", json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).encode(),
            {"Content-Type": "application/json",
             "Authorization": f"Bearer {access}"})
        expect(st == 200, f"OAuth /mcp tools/list 应 200：{st} {body[:120]}")
        tools = (json.loads(body).get("result") or {}).get("tools") or []
        expect({t.get("name") for t in tools} == _TOOL_NAMES,
               f"HTTP tools/list 应恒 4 工具：{len(tools)}")
        st, _h, body = _req(port, "POST", "/mcp", json.dumps(
            {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
             "params": {"name": "bus_doctor",
                        "arguments": {"agent": "mqtt-agent/probe"}}}).encode(),
            {"Content-Type": "application/json",
             "Authorization": f"Bearer {access}"})
        result = json.loads(body).get("result") or {}
        payload = json.loads(result["content"][0]["text"])
        expect(st == 200 and result.get("isError") is False
               and result.get("structuredContent") == payload
               and payload["machine"]["name"] == "gemini-app"
               and payload["auth"]["mode"] == "oauth"
               and payload["auth"]["client_id"] == cid,
               f"HTTP bus_doctor 异常：{payload}")
        static = _static_token(env, data)
        st, _h, _b = _ping(port, static)
        expect(st == 200, f"启用态静态 Token 应 200：{st}")
        # 启停双态：禁用 ⇒ OAuth 401 + 裸 Bearer，静态仍 200；再启用 ⇒ OAuth 复活
        _set_cfg(data, False, origin)
        st, hdrs, body = _ping(port, access)
        err_obj = (json.loads(body) or {}).get("error") or {}
        expect(st == 401 and hdrs.get("www-authenticate") == "Bearer"
               and err_obj.get("code") == "unauthorized"
               and isinstance(err_obj.get("hint"), str) and err_obj["hint"]
               and err_obj.get("retryable") is False,
               f"禁用态 OAuth 应 401 裸 Bearer+v2 信封：{st} {hdrs} {body!r}")
        st, _h, _b = _ping(port, static)
        expect(st == 200, f"禁用态静态 Token 仍应 200：{st}")
        _set_cfg(data, True, origin)
        st, _h, _b = _ping(port, access)
        expect(st == 200, f"再启用后 OAuth 应复活 200：{st}")
        # refresh 轮换（client_secret_post）+ 15s 窗内重试放行
        st, _h, body = _post_form(port, "/oauth/token",
                                  {"grant_type": "refresh_token",
                                   "refresh_token": refresh, "client_id": cid,
                                   "client_secret": secret})
        expect(st == 200, f"refresh 应 200：{st} {body[:160]}")
        pair2 = json.loads(body)
        expect(pair2["access_token"] != access
               and pair2["refresh_token"] != refresh,
               "refresh 必须轮换出新 token")
        st, _h, body = _post_form(port, "/oauth/token",
                                  {"grant_type": "refresh_token",
                                   "refresh_token": refresh, "client_id": cid,
                                   "client_secret": secret})
        expect(st == 200, f"15s 窗内重试应放行：{st} {body[:160]}")
        pair3 = json.loads(body)
        # revoke（basic）→ 整族失效
        st, _h, body = _post_form(port, "/oauth/revoke",
                                  {"token": pair3["refresh_token"]},
                                  {"Authorization": f"Basic {basic}"})
        expect(st == 200 and json.loads(body) == {},
               f"revoke 应恒 200 {{}}：{st} {body[:80]}")
        st, _h, _b = _ping(port, pair3["access_token"])
        expect(st == 401, f"revoke 后 access 应 401：{st}")
        st, _h, body = _post_form(port, "/oauth/token",
                                  {"grant_type": "refresh_token",
                                   "refresh_token": pair3["refresh_token"],
                                   "client_id": cid, "client_secret": secret})
        expect(st == 400 and json.loads(body)["error"] == "invalid_grant",
               f"revoke 后 refresh 应 invalid_grant：{st} {body[:80]}")
        # OAuth 形态假 token 不污染 mcp_enroll（_bearer 只认 64hex）
        st, _h, _b = _req(port, "POST", "/mcp", json.dumps(
            {"jsonrpc": "2.0", "id": 8, "method": "ping"}).encode(),
            {"Content-Type": "application/json", "X-MCP-Machine": "polluter",
             "Authorization": "Bearer mqa_at_" + "ab" * 32})
        expect(st == 401, f"假 OAuth token 应 401：{st}")
        st, _h, body = _admin_req(port, "GET", "/api/admin/mcp/overview", admin)
        snap = json.loads(body)
        expect(st == 200 and snap["pending"]["items"] == [],
               f"OAuth token 不得进准入队列：{snap['pending']}")
        expect("mqa_at_" not in body.decode("utf-8", "replace"),
               "overview 泄露 OAuth token 前缀")
        print("[b56-oauth-flow] http: GET 直签全链/7 工具/doctor/双轨双态/refresh/revoke ok")
    finally:
        _stop(p)
        if old_env is not None:
            env.subenv[PUBLIC_ORIGIN_ENV] = old_env


def case_b56_mcp_oauth_flow(env) -> None:
    if not _webui_ready():
        from matrix.core import skip
        skip("webui_server.py 尚未就绪")
    saved = os.environ.pop(PUBLIC_ORIGIN_ENV, None)
    try:
        _leg_store(env)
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
        case_b56_mcp_oauth_flow(_env)
        print("[b56-oauth-flow] PASS")
    finally:
        _env.cleanup()
