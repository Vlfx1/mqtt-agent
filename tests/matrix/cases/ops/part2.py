"""ops 领域 case 第 2 块（按 CASES 原序切分）。"""
from __future__ import annotations

import matrix.core as _core

import sys
from pathlib import Path
import json
import subprocess
import time
import uuid
from matrix.core import CaseError, SCRATCH_NS, _cfg_of, expect
from matrix.env import Env, SeedMqtt
from matrix.paths import APP_DIR, HERE
from matrix.ports import _free_port
from matrix.webui_support import _A6B_NS, _a6a_http, _a6a_token, _a6b_json, _a6b_namespaces, _acquire_webui, _auth_headers, _seed_mqtt_agent_ns, _spawn_webui, _wait_card_archived, _spawn_webui_port


def _b62_v2e(obj, code, legacy=None):
    from v2_contract import V2_ERROR_CATALOG
    e = obj.get("error") if isinstance(obj, dict) and obj.get("ok") is False and set(obj) == {"ok", "error"} else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return (isinstance(e, dict) and e.get("code") == code and code in V2_ERROR_CATALOG and isinstance(e.get("message"), str) and bool(e["message"])
            and isinstance(e.get("hint"), str) and bool(e["hint"]) and e.get("retryable") is V2_ERROR_CATALOG[code]["retryable"]
            and (legacy is None or d.get("legacy_error") == legacy))

def _b62_v2leg(obj):
    e = obj.get("error") if isinstance(obj, dict) else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return d.get("legacy_error")




def case_a6a_auth_write(env: Env) -> None:
    """A-6a ②：写路径——无 token 401（先于 CSRF）；带 token 后 CSRF 仍生效。

    顺序断言是本格核心：401 先判、403 后判（人裁冲突① 全保护的必然结果）。
    """
    port = _free_port()
    _p, port, data_dir = _acquire_webui(env, port=port)
    tok = _a6a_token(data_dir)
    bearer = {"Authorization": f"Bearer {tok}"}
    origin = f"http://127.0.0.1:{port}"
    csrf = {"X-WebUI": "1", "Origin": origin, "Content-Type": "application/json"}
    body = json.dumps({"ns": "mqtt-agent", "to": "nobody", "body": "x"}).encode()

    # ① 无 token（CSRF 头齐全）⇒ 401 —— 证明鉴权先于 CSRF
    st, _ = _a6a_http(port, "/api/send", method="POST", headers=csrf, body=body)
    expect(st == 401, f"无 token POST /api/send（CSRF 齐全）应 401，实得 {st}")

    # ② 无 token POST /read ⇒ 401
    st, _ = _a6a_http(port, "/api/ns/mqtt-agent/read", method="POST",
                      headers=csrf, body=b"{}")
    expect(st == 401, f"无 token POST /read 应 401，实得 {st}")

    # ③ 带 token 但缺 CSRF ⇒ 403（CSRF 防线未被鉴权替代）
    st, _ = _a6a_http(port, "/api/send", method="POST",
                      headers={**bearer, "Content-Type": "application/json"},
                      body=body)
    expect(st == 403, f"带 token 但缺 CSRF 头应 403，实得 {st}")

    # ④ 带 token + 坏 Origin ⇒ 403
    st, _ = _a6a_http(port, "/api/send", method="POST",
                      headers={**bearer, **csrf, "Origin": "http://evil.example"},
                      body=body)
    expect(st == 403, f"带 token 但坏 Origin 应 403，实得 {st}")

    # ⑤ 带 token + 合法 CSRF ⇒ 不再是 401/403（业务层判定，可能 409 no-card）
    st, text = _a6a_http(port, "/api/send", method="POST",
                         headers={**bearer, **csrf}, body=body)
    expect(st not in (401, 403),
           f"带 token + 合法 CSRF 不应再是鉴权/CSRF 拒绝，实得 {st}: {text[:160]}")

    # ⑥ 审计：auth_denied 已落事件，且不含 token 明文
    st, text = _a6a_http(port, "/api/events?kind=admin&limit=50", headers=bearer)
    expect(st == 200, f"读 admin 事件应 200，实得 {st}")
    expect(tok not in text, "admin 审计事件不得含 token 明文！")
    expect("auth_denied" in text,
           f"无 token 请求应落 auth_denied 审计：{text[:200]}")




def case_a6a_auth_rotate(env: Env) -> None:
    """A-6a ③：轮换——HTTP 端点（需已认证 + CSRF）与 CLI 双路径；旧 token 即刻失效。"""
    port = _free_port()
    _p, port, data_dir = _acquire_webui(env, port=port)
    tok0 = _a6a_token(data_dir)
    bearer0 = {"Authorization": f"Bearer {tok0}"}
    origin = f"http://127.0.0.1:{port}"
    csrf = {"X-WebUI": "1", "Origin": origin}

    # ① 无 token 调 rotate ⇒ 401（轮换端点本身也受保护）
    st, _ = _a6a_http(port, "/api/admin/rotate", method="POST", headers=csrf, body=b"{}")
    expect(st == 401, f"无 token POST /api/admin/rotate 应 401，实得 {st}")

    # ② 有 token 但缺 CSRF ⇒ 403
    st, _ = _a6a_http(port, "/api/admin/rotate", method="POST", headers=bearer0, body=b"{}")
    expect(st == 403, f"rotate 缺 CSRF 应 403，实得 {st}")

    # ③ 合法轮换 ⇒ 200，响应不含新 token 明文
    st, text = _a6a_http(port, "/api/admin/rotate", method="POST",
                         headers={**bearer0, **csrf}, body=b"{}")
    expect(st == 200, f"合法 rotate 应 200，实得 {st}: {text[:160]}")
    tok1 = _a6a_token(data_dir)
    expect(tok1 != tok0, "轮换后 token 文件应变化")
    expect(tok1 not in text, "rotate 响应不得回显新 token 明文")
    expect("token_id" in text, f"rotate 响应应含 token_id：{text[:160]}")

    # ④ 旧 token 即刻失效（无需重启）
    st, _ = _a6a_http(port, "/api/overview", headers=bearer0)
    expect(st == 401, f"轮换后旧 Bearer 应 401，实得 {st}")

    # ⑤ 新 token 生效
    st, _ = _a6a_http(port, "/api/overview",
                      headers={"Authorization": f"Bearer {tok1}"})
    expect(st == 200, f"轮换后新 Bearer 应 200，实得 {st}")

    # ⑥ 审计落 token_rotate，且不含任一 token 明文
    st, text = _a6a_http(port, "/api/events?kind=admin&limit=50",
                         headers={"Authorization": f"Bearer {tok1}"})
    expect(st == 200, f"读 admin 事件应 200，实得 {st}")
    expect("token_rotate" in text, f"轮换应落 token_rotate 审计：{text[:200]}")
    expect(tok0 not in text and tok1 not in text,
           "审计事件不得含任何 token 明文！")

    # ⑦ CLI 轮换路径：--rotate-admin-token 应退出 0 且文件变化（不启 HTTP）
    import subprocess
    r = subprocess.run(
        [env.python, str(APP_DIR / "webui_server.py"), "--data", str(data_dir),
         "--rotate-admin-token"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=env.subenv, timeout=30)
    expect(r.returncode == 0,
           f"CLI --rotate-admin-token 应 exit 0，实得 {r.returncode}：{(r.stdout + r.stderr)[:300]}")
    tok2 = _a6a_token(data_dir)
    expect(tok2 != tok1, "CLI 轮换后 token 应再次变化")
    expect(tok2 not in (r.stdout + r.stderr),
           "CLI 轮换输出不得回显新 token 明文")
    st, _ = _a6a_http(port, "/api/overview",
                      headers={"Authorization": f"Bearer {tok2}"})
    expect(st == 200, f"CLI 轮换后新 token 应生效（200），实得 {st}")




# ---------------------------------------------------------------- v0.5.0 S-G 双态格

def case_a6a_auth_mode_dual(env: Env) -> None:
    """S-G：鉴权开关双态格——**单实例热切换**（off 断言 → POST on → on 断言）。

    隔离嵌套 Env（自家 broker + home）防 retained status 互踩；同一 webui 进程
    全程不重启，验证 marker 每请求读盘的热生效。覆盖需求单 §一 1.4：
    缺省 off / admin 端点族 404 / CSRF 独立 / off→on 密码制 / on→off 需认证 /
    复用旧凭据 / reset 回落 / 审计 from/to 且密码零明文。
    """
    prev_legacy = _core._LEGACY_HOME
    # ⓪ 闸纯函数单测（S-G 快速层；不启子进程）
    from webui_server import (_auth_env_mode, _derive_password_token, _password_problem,
                       _read_auth_mode_raw, _token_id, _write_auth_mode)
    ud = env.tmp / "auth-gate-units"
    ud.mkdir(parents=True, exist_ok=True)
    expect(_auth_env_mode("0") is False and _auth_env_mode("1") is True,
           "闸单测：_auth_env_mode 0/1 映射错误")
    expect(_auth_env_mode("") is None, "闸单测：env 空串应视为未设")
    try:
        _auth_env_mode("yes")
        expect(False, "闸单测：env 非法值应抛 ValueError")
    except ValueError:
        pass
    expect(_read_auth_mode_raw(ud) is None, "闸单测：marker 缺失应返回 None")
    _write_auth_mode(ud, True, by="unit")
    m = _read_auth_mode_raw(ud)
    expect(m is not None and m.get("enabled") is True,
           f"闸单测：marker 原子写/回读失败：{m}")
    (ud / "auth-mode.json").write_text("{bad", encoding="utf-8")
    try:
        _read_auth_mode_raw(ud)
        expect(False, "闸单测：marker 损坏应抛 ValueError（不得静默 off）")
    except ValueError:
        pass
    (ud / "auth-mode.json").write_text('{"enabled": "yes"}', encoding="utf-8")
    try:
        _read_auth_mode_raw(ud)
        expect(False, "闸单测：marker 形状非法应抛 ValueError")
    except ValueError:
        pass
    expect(_password_problem("short") == "password-too-short",
           "闸单测：短密码应 password-too-short")
    expect(_password_problem("x" * 12) is None, "闸单测：12 字符密码应合法")
    expect(_password_problem("x" * 1025) == "password-too-long",
           "闸单测：超长密码应 password-too-long")
    salt = "ab" * 16
    d1 = _derive_password_token("unit-password", salt, 100_000)
    d2 = _derive_password_token("unit-password", salt, 100_000)
    d3 = _derive_password_token("unit-password", "cd" * 16, 100_000)
    expect(d1 == d2 and d1 != d3, "闸单测：派生应确定性且随 salt 变化")
    expect(len(d1) == 64 and all(c in "0123456789abcdef" for c in d1),
           "闸单测：派生值应为 64 hex（与 admin-token 同构）")
    expect(len(_token_id("abc")) == 8, "闸单测：token_id 应为 8 位")

    env2 = Env(_free_port(), env.python)
    env2.fails_sink = env.fails_sink
    port = None
    try:
        env2.start_broker()
        port = _free_port()
        _p, port, data_dir = _spawn_webui_port(env2, port=port, auth_mode="off")
        origin = f"http://127.0.0.1:{port}"
        csrf = {"X-WebUI": "1", "Origin": origin}

        def jload(text: str) -> dict:
            try:
                return json.loads(text)
            except ValueError:
                return {}

        def post(path: str, obj: dict, hdrs: dict) -> tuple[int, str]:
            return _a6a_http(port, path, method="POST",
                             headers={**hdrs, "Content-Type": "application/json"},
                             body=json.dumps(obj).encode("utf-8"))

        def health_auth() -> dict:
            st, text = _a6a_http(port, "/api/health")
            expect(st == 200, f"health 应 200，实得 {st}")
            return jload(text).get("auth") or {}

        # ① off 态：health / 无 token / 端点族 404 / CSRF 独立
        a = health_auth()
        expect(a.get("enabled") is False and a.get("source") == "panel",
               f"初始 off/panel，实得 {a}")
        expect(not (data_dir / "admin-token").exists(),
               "off 态不得生成 admin-token")
        st, _ = _a6a_http(port, "/api/overview")
        expect(st == 200, f"off 态 GET overview 应 200，实得 {st}")
        for path in ("/api/admin/login", "/api/admin/logout", "/api/admin/rotate"):
            st, _ = _a6a_http(port, path, method="POST", headers=csrf, body=b"{}")
            expect(st == 404, f"off 态 {path} 应 404，实得 {st}")
        st, _ = _a6a_http(port, "/api/send", method="POST",
                          headers={"Origin": origin},
                          body=b'{"ns":"x","to":"y","body":"z"}')
        expect(st == 403, f"off 态缺 X-WebUI 应 403（CSRF 独立），实得 {st}")
        st, _ = _a6a_http(port, "/api/send", method="POST",
                          headers={"X-WebUI": "1", "Origin": "http://evil.example"},
                          body=b'{"ns":"x","to":"y","body":"z"}')
        expect(st == 403, f"off 态坏 Origin 应 403（CSRF 独立），实得 {st}")
        st, _ = post("/api/admin/auth-mode", {"enabled": True, "password": "x" * 12},
                     {"Origin": origin})
        expect(st == 403, f"auth-mode 缺 CSRF 应 403，实得 {st}")

        # ② 密码制校验
        st, text = post("/api/admin/auth-mode", {"enabled": True, "password": "short"}, csrf)
        expect(st == 400 and _b62_v2e(jload(text), "invalid_args", "password-too-short"),
               f"短密码应 400 invalid_args（password-too-short），实得 {st}: {text[:160]}")
        st, text = post("/api/admin/auth-mode", {"enabled": True}, csrf)
        expect(st == 400 and _b62_v2e(jload(text), "invalid_args", "password-required"),
               f"无密码无 token 应 400 invalid_args（password-required），实得 {st}: {text[:160]}")

        # ③ off→on（密码制）：单实例热生效
        PW = "dual-state-password"
        st, text = post("/api/admin/auth-mode", {"enabled": True, "password": PW}, csrf)
        j = jload(text)
        expect(st == 200 and j.get("enabled") is True and j.get("source") == "panel",
               f"off→on 应 200 on/panel，实得 {st}: {text[:160]}")
        expect(PW not in text, "off→on 响应不得回显密码")
        tok = _a6a_token(data_dir)
        expect(32 <= len(tok) <= 128 and not any(c.isspace() for c in tok),
               f"派生 token 形状非法（len={len(tok)}）")
        a = health_auth()
        expect(a.get("enabled") is True and a.get("has_token") is True,
               f"热切换后 health 应 on+has_token，实得 {a}")
        st, _ = _a6a_http(port, "/api/overview")
        expect(st == 401, f"on 态无 token GET 应 401，实得 {st}")
        st, _ = _a6a_http(port, "/api/overview", headers={"Authorization": f"Bearer {tok}"})
        expect(st == 200, f"on 态带 token GET 应 200，实得 {st}")
        st, _ = _a6a_http(port, "/api/admin/login", method="POST",
                          headers={"Authorization": f"Bearer {PW}"})
        expect(st == 200, f"on 态密码登录应 200，实得 {st}")

        # ④ on→off：无认证 401 / 带 token 缺 CSRF 403 / 认证+CSRF 200
        st, _ = post("/api/admin/auth-mode", {"enabled": False}, csrf)
        expect(st == 401, f"on→off 无认证应 401，实得 {st}")
        st, _ = post("/api/admin/auth-mode", {"enabled": False},
                     {"Authorization": f"Bearer {tok}", "Origin": origin})
        expect(st == 403, f"on→off 带 token 缺 CSRF 应 403，实得 {st}")
        st, text = post("/api/admin/auth-mode", {"enabled": False},
                        {"Authorization": f"Bearer {tok}", **csrf})
        expect(st == 200 and jload(text).get("enabled") is False,
               f"on→off 应 200 off，实得 {st}: {text[:160]}")
        expect((data_dir / "admin-token").exists(), "on→off 后 token 文件应保留")
        st, _ = _a6a_http(port, "/api/overview")
        expect(st == 200, f"切回 off 后 GET overview 应 200，实得 {st}")

        # ⑤ off→on 复用旧凭据（无密码）+ 旧密码仍可登录
        st, text = post("/api/admin/auth-mode", {"enabled": True}, csrf)
        expect(st == 200 and jload(text).get("enabled") is True,
               f"off→on 复用旧凭据应 200，实得 {st}: {text[:160]}")
        st, _ = _a6a_http(port, "/api/admin/login", method="POST",
                          headers={"Authorization": f"Bearer {PW}"})
        expect(st == 200, f"复用后旧密码应仍可登录，实得 {st}")

        # ⑥ reset：回落 env/default（本 Env 无 WEBUI_AUTH ⇒ default）
        st, text = post("/api/admin/auth-mode", {"reset": True},
                        {"Authorization": f"Bearer {tok}", **csrf})
        j = jload(text)
        expect(st == 200 and j.get("enabled") is False and j.get("source") == "default",
               f"reset 应回落 default off，实得 {st}: {text[:160]}")
        expect(not (data_dir / "auth-mode.json").exists(), "reset 后 marker 应删除")

        # ⑦ 审计：auth_mode_change 含 from/to，密码/ token 零明文
        st, text = _a6a_http(port, "/api/events?kind=admin&limit=50")
        expect(st == 200, f"读 admin 事件应 200，实得 {st}")
        modes = []
        for e in jload(text).get("events", []):
            det = e.get("detail")
            if isinstance(det, str):
                try:
                    det = json.loads(det)
                except ValueError:
                    det = {}
            if isinstance(det, dict) and det.get("action") == "auth_mode_change":
                modes.append(det)
        expect(bool(modes) and all("from" in x and "to" in x for x in modes),
               f"审计缺 auth_mode_change/from/to：{text[:200]}")
        expect(PW not in text and tok not in text,
               "审计事件不得含密码或 token 明文")
    finally:
        if port is not None:
            try:
                env2.cleanup()
            finally:
                _core._LEGACY_HOME = prev_legacy




def case_a6b_space_auth(env: Env) -> None:
    """A-6b ①：管理面鉴权与 CSRF 顺序（401 先于 403）+ 读预检也受保护。"""
    port = _free_port()
    _p, port, data_dir = _acquire_webui(env, port=port)
    tok = _a6a_token(data_dir)
    origin = f"http://127.0.0.1:{port}"
    csrf = {"X-WebUI": "1", "Origin": origin, "Content-Type": "application/json"}
    body = json.dumps({"name": _A6B_NS}).encode()

    # ① 无 token：POST /api/spaces（CSRF 头齐全）⇒ 401（鉴权先于 CSRF）
    st, _ = _a6a_http(port, "/api/spaces", method="POST", headers=csrf, body=body)
    expect(st == 401, f"无 token POST /api/spaces 应 401，实得 {st}")
    # ② 无 token：DELETE /api/spaces/<ns> ⇒ 401
    st, _ = _a6a_http(port, f"/api/spaces/{_A6B_NS}", method="DELETE", headers=csrf)
    expect(st == 401, f"无 token DELETE /api/spaces 应 401，实得 {st}")
    # ③ 无 token：DELETE /api/cards/<id>?ns= ⇒ 401
    st, _ = _a6a_http(port, f"/api/cards/nobody?ns={_A6B_NS}", method="DELETE",
                      headers=csrf)
    expect(st == 401, f"无 token DELETE /api/cards 应 401，实得 {st}")
    # ④ 无 token：GET purge-preview ⇒ 401（读预检同样受保护）
    st, _ = _a6a_http(port, f"/api/spaces/{_A6B_NS}/purge-preview")
    expect(st == 401, f"无 token GET purge-preview 应 401，实得 {st}")

    bearer = {"Authorization": f"Bearer {tok}"}
    # ⑤ 带 token 但缺 CSRF：POST /api/spaces ⇒ 403（CSRF 未被鉴权替代）
    st, _ = _a6a_http(port, "/api/spaces", method="POST", headers=bearer, body=body)
    expect(st == 403, f"带 token 缺 CSRF POST /api/spaces 应 403，实得 {st}")
    # ⑥ 带 token 缺 CSRF：DELETE /api/spaces ⇒ 403
    st, _ = _a6a_http(port, f"/api/spaces/{_A6B_NS}", method="DELETE", headers=bearer)
    expect(st == 403, f"带 token 缺 CSRF DELETE /api/spaces 应 403，实得 {st}")
    # ⑦ 带 token 缺 CSRF：DELETE /api/cards ⇒ 403
    st, _ = _a6a_http(port, f"/api/cards/nobody?ns={_A6B_NS}", method="DELETE",
                      headers=bearer)
    expect(st == 403, f"带 token 缺 CSRF DELETE /api/cards 应 403，实得 {st}")




def case_a6b_space_create(env: Env) -> None:
    """A-6b ②：增 space——非法名 422、保留名 422、重复 409、成功 201 + 列表出现。"""
    port = _free_port()
    _p, port, data_dir = _acquire_webui(env, port=port)
    tok = _a6a_token(data_dir)
    origin = f"http://127.0.0.1:{port}"
    base = {"Authorization": f"Bearer {tok}",
            "X-WebUI": "1", "Origin": origin, "Content-Type": "application/json"}

    def post(name: str) -> tuple[int, dict]:
        # timeout=30：新 ns 创建含 broker 扫描（8s 级），
        # _a6a_http 默认 4s 会假红（本用例初版实测）。
        st, text = _a6a_http(port, "/api/spaces", method="POST", headers=base,
                             body=json.dumps({"name": name}).encode(),
                             timeout=30)
        try:
            return st, json.loads(text) if text else {}
        except ValueError:
            return st, {"_raw": text}

    # 非法名：空 / 通配符 / 空白 / 连续斜杠 / $ 保留
    for bad in ("", "a+b", "a b", "a//b", "$SYS", "/lead"):
        st, data = post(bad)
        expect(st == 400 and _b62_v2e(data, "invalid_args", "invalid-name"),
               f"非法名 {bad!r} 应 400 invalid_args（invalid-name），实得 {st} {data}")

    # 成功创建新空间 → 201 + sp_<8hex> space_id + revived=false + seats 空
    st, data = post(_A6B_NS)
    expect(st == 201, f"合法创建 {_A6B_NS} 应 201，实得 {st} {data}")
    sp_id = str(data.get("space_id") or "")
    expect(data.get("ok") is True and sp_id.startswith("sp_") and len(sp_id) == 11
           and data.get("ns") == sp_id and data.get("name") == _A6B_NS,
           f"创建成功体不符（须 sp_8hex space_id/ns + name）：{data}")
    expect(data.get("revived") is False, f"新建应 revived=false：{data}")
    expect(data.get("seats") == [],
           f"创建成功体 seats 应为空（单池只进观测集）：{data}")

    # /api/namespaces 按不可变 space_id 列出
    names = _a6b_namespaces(port, tok)
    expect(sp_id in names, f"创建后 /api/namespaces 应含 {sp_id}：{names}")

    # 重复创建 → 409 semantic_conflict（name_conflict，hint 指路）
    st, data = post(_A6B_NS)
    expect(st == 409 and _b62_v2e(data, "semantic_conflict"),
           f"重复创建应 409 semantic_conflict，实得 {st} {data}")
    expect((data["error"].get("details") or {}).get("reason") == "name_conflict",
           f"重复创建 details.reason 应为 name_conflict：{data}")
    expect(bool(data["error"].get("hint")), f"409 应带非空 error.hint：{data}")

    # 审计落 space_create：events.ns 精确为不可变 space_id，且不含 token 明文
    st, data = _a6b_json(port, f"/api/events?kind=space_create&ns={sp_id}&limit=50", tok)
    expect(st == 200 and any(e.get("ns") == sp_id and e.get("kind") == "space_create"
                             for e in (data.get("events") or [])),
           f"space_create 审计 events.ns 未精确落 space_id={sp_id}：{data}")
    raw = json.dumps(data)
    expect(tok not in raw, "space_create 审计不得含 token 明文！")

    # 清理：hide 本用例新建的空间（避免影响同 run 后续用例的枚举/计数）
    st, _ = _a6b_json(port, f"/api/spaces/{_A6B_NS}", tok, method="DELETE", csrf=True)
    expect(st == 200, f"用例收尾 hide 应 200，实得 {st}")




def case_a6b_space_hide_revive(env: Env) -> None:
    """A-6b ③：删 space 默认档（墓碑）——列表立刻摘除、rescan 不复活、同名 POST 复活。

    spawn 时 --rescan 1：把「墓碑防复活」从 60s 缩到 1s 周期，断言可在秒级完成。
    """
    port = _free_port()
    _p, port, data_dir = _spawn_webui_port(env, port=port, extra_args=["--rescan", "1"])
    tok = _a6a_token(data_dir)
    ns = _A6B_NS + "-hide"

    st, data = _a6b_json(port, "/api/spaces", tok, method="POST", csrf=True,
                         body={"name": ns})
    sp_id = str(data.get("space_id") or "")
    expect(st == 201 and sp_id.startswith("sp_") and data.get("ns") == sp_id
           and data.get("name") == ns,
           f"前置创建 {ns} 应 201 + sp_8hex，实得 {st} {data}")

    # ① hide ⇒ 200 mode=hide reversible=true
    st, data = _a6b_json(port, f"/api/spaces/{ns}", tok, method="DELETE", csrf=True)
    expect(st == 200 and data.get("mode") == "hide"
           and data.get("reversible") is True,
           f"hide 成功体不符：{st} {data}")

    # ② 立刻从 /api/namespaces 消失（同请求内摘除，前端行摘除断言）
    expect(sp_id not in _a6b_namespaces(port, tok),
           f"hide 后 /api/namespaces 应立即无 {sp_id}（{ns}）")

    # ③ rescan 1s 跑 ≥2 轮后仍不复活（墓碑前置过滤；身份 toml/归档历史仍在）
    time.sleep(2.6)
    expect(sp_id not in _a6b_namespaces(port, tok),
           f"墓碑失效：rescan 后 {sp_id}（{ns}）复活了！")

    # ④ 同名 POST ⇒ 200 revived=true（撤销隐藏）
    st, data = _a6b_json(port, "/api/spaces", tok, method="POST", csrf=True,
                         body={"name": ns})
    expect(st == 200 and data.get("revived") is True and data.get("space_id") == sp_id,
           f"同名重建应 200 revived=true，实得 {st} {data}")
    expect(sp_id in _a6b_namespaces(port, tok),
           f"复活后 /api/namespaces 应重新含 {sp_id}（{ns}）")

    # ⑤ hide/revive 审计：events.ns 均精确等于不可变 space_id
    for kind in ("space_hide", "space_revive"):
        st, data = _a6b_json(port, f"/api/events?kind={kind}&ns={sp_id}&limit=50", tok)
        expect(st == 200 and any(e.get("ns") == sp_id and e.get("kind") == kind
                                 for e in (data.get("events") or [])),
               f"{kind} 审计 events.ns 非 space_id {sp_id}：{json.dumps(data)[:200]}")

    # 收尾 hide
    _a6b_json(port, f"/api/spaces/{ns}", tok, method="DELETE", csrf=True)




def case_a6b_space_purge(env: Env) -> None:
    """A-6b ④：删 space 不可逆档——预检计数 → confirm 不匹配 422 → purge 清归档/池库。"""
    port = _free_port()
    _p, port, data_dir = _spawn_webui_port(env, port=port)
    tok = _a6a_token(data_dir)
    ns = _A6B_NS + "-purge"

    st, data = _a6b_json(port, "/api/spaces", tok, method="POST", csrf=True,
                         body={"name": ns})
    sp_id = str(data.get("space_id") or "")
    expect(st == 201 and sp_id.startswith("sp_") and data.get("ns") == sp_id
           and data.get("name") == ns,
           f"前置创建 {ns} 应 201 + sp_8hex，实得 {st} {data}")

    # 造归档数据：sp_id 内 seed 一个席位 card → 等归档；再从面板发一封信
    env.seed(sp_id, "purge-seat", {"id": "purge-seat", "name": "purge-seat",
                                   "worktree": "selftest", "capabilities": []}, None)
    _wait_card_archived(port, sp_id, "purge-seat")
    st, _ = _a6b_json(port, "/api/send", tok, method="POST", csrf=True,
                      body={"ns": sp_id, "to": "purge-seat", "body": "purge-probe"})
    expect(st == 200, f"前置发信应 200，实得 {st}")
    time.sleep(1.0)                       # 等网关收自己那封（inbox 通配订阅）

    # ① 预检：计数形状/位（messages>=1；单池下非 public ns 无池库）
    st, data = _a6b_json(port, f"/api/spaces/{sp_id}/purge-preview", tok)
    expect(st == 200, f"purge-preview 应 200，实得 {st}")
    counts = data.get("counts") or {}
    for k in ("messages", "seats", "events", "pool_db_exists", "pool_db_rows"):
        expect(k in counts, f"purge-preview counts 缺 {k}：{data}")
    expect(counts["messages"] >= 1, f"预检 messages 应 ≥1：{counts}")
    expect(counts["pool_db_rows"] == 0,
           f"单池下非 public ns 池库行数应为 0：{counts}")
    expect(counts["pool_db_exists"] is False,
           f"单池下非 public ns 无池库文件：{counts}")
    expect(data.get("hidden") is False, f"未 hide 的 ns hidden 应为 false：{data}")

    # ② confirm 不匹配 ⇒ 400 confirm-mismatch（expect 回显不可变 space_id）
    st, data = _a6b_json(port, f"/api/spaces/{sp_id}?mode=purge", tok,
                         method="DELETE", csrf=True, body={"confirm": "wrong-ns"})
    expect(st == 400 and _b62_v2e(data, "invalid_args", "confirm-mismatch"),
           f"confirm 不匹配应 400 invalid_args（confirm-mismatch），实得 {st} {data}")
    expect((data["error"].get("details") or {}).get("expect") == sp_id,
           f"错误 details 应带 expect={sp_id}：{data}")

    # ③ 正确 purge ⇒ 200，deleted 计数（单池下无池库文件）
    st, data = _a6b_json(port, f"/api/spaces/{sp_id}?mode=purge", tok,
                         method="DELETE", csrf=True, body={"confirm": sp_id})
    expect(st == 200 and data.get("mode") == "purge",
           f"purge 应 200 mode=purge，实得 {st} {data}")
    deleted = data.get("deleted") or {}
    expect(deleted.get("messages", 0) >= 1,
           f"purge 应删掉消息行：{deleted}")
    expect(deleted.get("pool_db_exists") is False,
           f"单池下非 public ns 不应有池库文件：{deleted}")

    # ④ 归档归零 + 池库文件消失 + 列表摘除
    #   ⚠️ events 不可能为 0：purge 成功后**审计事件本身**（kind=space_purge,
    #   ns=本 ns）是在 prune 之后追加落账的——它必须留档，删掉它等于删证据。
    #   断言口径：messages/seats 归零；events 恰剩 1 条且就是 space_purge。
    time.sleep(0.3)
    st, data = _a6b_json(port, f"/api/spaces/{sp_id}/purge-preview", tok)
    expect(st == 200, f"purge 后 preview 仍应 200（hidden 可查），实得 {st}")
    counts = data.get("counts") or {}
    expect(counts.get("messages") == 0 and counts.get("seats") == 0,
           f"purge 后消息/席位归档应归零：{counts}")
    expect(counts.get("events") == 1,
           f"purge 后 events 应恰剩 1 条（space_purge 审计自身）：{counts}")
    st, data = _a6b_json(port, f"/api/events?kind=space_purge&ns={sp_id}&limit=10", tok)
    expect(st == 200 and len(data.get("events") or []) == 1,
           f"留下的那条 events 应为 space_purge 审计：{data}")
    expect(counts.get("pool_db_exists") is False,
           f"purge 后池库文件应删除：{counts}")
    expect(sp_id not in _a6b_namespaces(port, tok),
           f"purge 后 /api/namespaces 应无 {sp_id}（{ns}）")
    st, ev_all = _a6b_json(port, "/api/events?limit=200", tok)
    own_ev = [e for e in (ev_all.get("events") or []) if e.get("ns") in (sp_id, ns)]
    expect(st == 200 and len(own_ev) == 1 and own_ev[0].get("kind") == "space_purge"
           and own_ev[0].get("ns") == sp_id,
           f"purge 后本空间 events 应恰剩 1 条 space_purge 且无孤儿：{own_ev}")




def case_a6b_card_delete(env: Env) -> None:
    """A-6b ⑤：删 card——retained 清空（peers 不再见）+ 审计 kind=card_delete。"""
    port = _free_port()
    _p, port, data_dir = _acquire_webui(env, port=port)
    tok = _a6a_token(data_dir)
    aid = "a6b-card-x"
    ns = SCRATCH_NS

    # 种一张 retained card，确认 peers 可见
    env.seed(ns, aid, {"id": aid, "name": aid, "worktree": "selftest",
                       "capabilities": []}, None)
    time.sleep(0.5)
    # 批25 T1：跨格夹具自足化——本格不依赖前序 webui 格是否已注册 w-seed
    # （--jobs 4 分块随 CASES 权重变化，隐式跨格顺序不再是可靠前提）。
    _seed_mqtt_agent_ns(env)
    cfg = _cfg_of(env, "w-seed", ns="mqtt-agent")   # 任意已注册身份即可扫总线
    from dataclasses import replace as _dcr
    from common_proto import card_topic as _card_topic
    from common_config import load_config as _lc_c
    _t_c = _card_topic(_dcr(_lc_c(str(cfg), mkdir=False), namespace=ns), aid)
    _ms = SeedMqtt("127.0.0.1", env.port, f"a6b-card-pre-{uuid.uuid4().hex[:6]}")
    try:
        _got_pre = _ms.read_retained([_t_c], timeout=0.8)
    finally:
        _ms.close()
    expect(_t_c in _got_pre, f"前置：retained card 应存在 {aid}")

    # ① 非法 ns ⇒ 422 invalid-ns
    st, data = _a6b_json(port, f"/api/cards/{aid}", tok, method="DELETE", csrf=True)
    expect(st == 400 and _b62_v2e(data, "invalid_args", "invalid-ns"),
           f"缺 ns 应 400 invalid_args（invalid-ns），实得 {st} {data}")
    # ② 非法 id（含 / 的编码形态）⇒ 422 invalid-id
    st, data = _a6b_json(port, f"/api/cards/{aid}%2Fx?ns={ns}", tok,
                         method="DELETE", csrf=True)
    expect(st == 400 and _b62_v2e(data, "invalid_args", "invalid-id"),
           f"非法 id 应 400 invalid_args（invalid-id），实得 {st} {data}")

    # ③ 正常删 card ⇒ 200 ok + note
    st, data = _a6b_json(port, f"/api/cards/{aid}?ns={ns}", tok,
                         method="DELETE", csrf=True)
    expect(st == 200 and data.get("ok") is True,
           f"删 card 应 200 ok，实得 {st} {data}")
    expect(data.get("ns") == ns and data.get("id") == aid, f"成功体不符：{data}")
    expect("note" in data, f"成功体应带 note（瞬态语义）：{data}")

    # ④ retained 已清：peers 不再见该 card（空 payload 覆盖）
    time.sleep(0.6)
    _ms2 = SeedMqtt("127.0.0.1", env.port, f"a6b-card-post-{uuid.uuid4().hex[:6]}")
    try:
        _got_post = _ms2.read_retained([_t_c], timeout=0.8)
    finally:
        _ms2.close()
    expect(_t_c not in _got_post,
           f"删 card 后 retained card 应已清 {aid}")

    # ⑤ 审计 kind=card_delete（含 ns/id/token_id，无 token 明文）
    st, data = _a6b_json(port, "/api/events?kind=card_delete&limit=50", tok)
    expect(st == 200, f"读 card_delete 事件应 200，实得 {st}")
    raw = json.dumps(data)
    expect(aid in raw and ns in raw, f"card_delete 审计应含 ns/id：{raw[:200]}")
    expect("token_id" in raw, f"card_delete 审计应带 token_id：{raw[:200]}")
    expect(tok not in raw, "card_delete 审计不得含 token 明文！")




def case_s_d_updater_502(env: Env) -> None:
    """v0.5.2 批6 W2（S-D 502/A7 场景格）：边车不可达真进程复现 + 门不过零转发。

    批5 S-D P3-4 登记：`502 updater-unreachable` 与「A7 门不过零转发」此前只有
    纯函数/字段级断言，缺真 webui 进程黑盒格。本格起真 gateway 打 HTTP：
      A) `--updater-sock` 指向**不存在**的路径（坏 sock）⇒ 无 token 先 401
         （A-6a 全局闸先于代理）；带 token GET /api/admin/update/status ⇒
         **502 且 {"error":"updater-unreachable"}**（真代理失败分支）。
      B) 不配 `--updater-sock`（产品缺省空路径）⇒ 带 token 同样 502/
         updater-unreachable。
      C) 仍在 **A 的坏 sock 进程**上打四个写端点：confirm 与 tag 不逐字相等 /
         任意 ref（master）/ 非受限枚举 image / 注入形态 image——全部 **422**
         （confirm-mismatch / bad-tag / image-not-allowed）。sock 已坏：若 A7
         后端门未先挡住，请求必走 `_updater_proxy` 并落 502；实测 422 ⇒
         **门在转发前短路 = A7 零转发**。门是后端权威判定（前端 disabled 只是
         体验，不可信）。
      D) T1 断言统一落：直跑 `deploy/test_updater.py` 必须 rc=0 + `ALL PASS`。
         S-A 六项由 T1 在 test_updater 内扩展，本格一次性守住（产品槽不碰矩阵）。
         S-C 死参 / S-B 文案无行为矩阵断言，属 T1 走查面——不为它们在矩阵里写
         源码字符串断言。

    ⚠️ 平台边界：Windows 的 Python 不暴露 `socket.AF_UNIX`（本机实测
    `hasattr(socket, "AF_UNIX") is False`）⇒ webui 的 `_updater_proxy` 对任何
    sock 配置都返回 None。因此 B1/B2 正向透传腿（边车 202/状态原样回传）在
    Windows 无法实测，这是平台边界而非用例缺口；A/B 的 502 与 C 的零转发门
    两条分支在 Windows 上仍真实可达，**不 skip 任何断言**。
    """

    def _stop(p: subprocess.Popen) -> None:
        p.terminate()
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:        # 理论不达：防杀进程慢挂住场景
            p.kill()
            p.wait(timeout=5)

    def _post(port: int, path: str, obj: dict) -> tuple[int, str]:
        """带 token + CSRF 三件套（Origin host==Host 头 + X-WebUI:1）的写请求。"""
        h = _auth_headers(port, {
            "Content-Type": "application/json",
            "X-WebUI": "1",
            "Origin": f"http://127.0.0.1:{port}",
        })
        return _a6a_http(port, path, method="POST", headers=h,
                         body=json.dumps(obj).encode("utf-8"))

    obs: list[str] = []

    # ── A：坏 sock ⇒ 带 token GET status 502/updater-unreachable ──
    port_a = _free_port()
    data_a = env.tmp / "s-d-502-a-bad-sock"
    data_a.mkdir(parents=True, exist_ok=True)
    # 批16 T2：文件名去旧 socket 名字面，配合全仓 socket 零残留审计
    # （--updater-sock 参数保留壳，见 spec 可驳回清单 #3）。
    bad_sock = env.tmp / "no-such-updater-sock"
    expect(not bad_sock.exists(), f"A 前置：坏 sock 路径不应存在：{bad_sock}")
    p_a, port_a, _ = _acquire_webui(env, port=port_a, data_dir=data_a,
                          extra_args=["--updater-sock", str(bad_sock)])
    try:
        st_no_token, body = _a6a_http(port_a, "/api/admin/update/status")
        expect(st_no_token == 401,
               f"A 无 token GET status 应 401（全局鉴权闸先于代理），"
               f"实得 {st_no_token}: {body[:160]}")
        st_a, body = _a6a_http(port_a, "/api/admin/update/status",
                               headers=_auth_headers(port_a))
        expect(st_a == 502,
               f"A 坏 sock 带 token GET status 应 502，实得 {st_a}: {body[:160]}")
        try:
            payload = json.loads(body)
        except ValueError:
            raise CaseError(f"A 502 响应应 JSON，实得：{body[:200]!r}")
        expect(_b62_v2e(payload, "internal_error") and payload["error"]["retryable"] is True
               and _b62_v2leg(payload) == "updater-unreachable",
               f"A 502 响应应 internal_error(retryable=true)（updater-unreachable），实得 {payload}")
        obs.append(f"A 坏sock no_token={st_no_token} token={st_a} "
                   f"error={payload.get('error')}")

        # ── C：同进程坏 sock 上四个写端点 ⇒ 422（门先于转发 = 零转发） ──
        gates = [
            ("/api/admin/update/rebuild",
             {"tag": "v0.5.1", "confirm": "v9.9.9"},
             "confirm-mismatch", "confirm 与 tag 不逐字相等"),
            ("/api/admin/update/rebuild",
             {"tag": "master", "confirm": "master"},
             "bad-tag", "任意 ref（非 vX.Y.Z）"),
            ("/api/admin/update/rollback",
             {"image": "v0.4.0"},
             "image-not-allowed", "非 rollback-<ts> 受限枚举"),
            ("/api/admin/update/cleanup",
             {"image": "rollback-x; rm -rf /"},
             "image-not-allowed", "注入形态 image"),
        ]
        c_obs: list[str] = []
        for path, obj, want_err, what in gates:
            st_c, body = _post(port_a, path, obj)
            # sock 已坏：若门未先挡住必走代理并落 502；实测 422 ⇒ 门在
            # 转发前短路 = A7 零转发（不是代理返回的 422）。
            expect(st_c == 400,
                   f"C {what} POST {path} {obj} 应 400（sock 已坏，走代理必 502；"
                   f"400 ⇒ 门在转发前短路），实得 {st_c}: {body[:160]}")
            try:
                perr_obj = json.loads(body)
            except ValueError:
                raise CaseError(f"C {path} 400 响应应 JSON，实得：{body[:200]!r}")
            expect(_b62_v2e(perr_obj, "invalid_args", want_err),
                   f"C {what} 应 400 invalid_args（{want_err}），实得 {perr_obj!r}: {body[:160]}")
            c_obs.append(f"{path.rsplit('/', 1)[-1]}/{want_err}={st_c}")
        obs.append("C " + " ".join(c_obs) + "（零转发）")
    finally:
        _stop(p_a)

    # ── B：未配 --updater-sock（产品缺省）⇒ 502/updater-unreachable ──
    port_b = _free_port()
    data_b = env.tmp / "s-d-502-b-no-sock"
    data_b.mkdir(parents=True, exist_ok=True)
    p_b, port_b, _ = _acquire_webui(env, port=port_b, data_dir=data_b)   # 不带 --updater-sock
    try:
        st_b, body = _a6a_http(port_b, "/api/admin/update/status",
                               headers=_auth_headers(port_b))
        expect(st_b == 502,
               f"B 未配 sock 带 token GET status 应 502，实得 {st_b}: {body[:160]}")
        try:
            payload_b = json.loads(body)
        except ValueError:
            raise CaseError(f"B 502 响应应 JSON，实得：{body[:200]!r}")
        expect(_b62_v2e(payload_b, "internal_error") and payload_b["error"]["retryable"] is True
               and _b62_v2leg(payload_b) == "updater-unreachable",
               f"B 未配 sock 502 响应应 internal_error（updater-unreachable），实得 {payload_b}")
        obs.append(f"B 未配sock status={st_b} error={payload_b.get('error')}")
    finally:
        _stop(p_b)

    # ── D：T1 断言统一落（S-A 六项在 test_updater 内扩展，产品槽不碰矩阵） ──
    #     S-C 死参 / S-B 文案无行为矩阵断言，属 T1 走查面——不为它们写源码
    #     字符串断言（那只会测到文案拼写，测不到行为）。
    r = subprocess.run(
        [env.python, "-X", "utf8", "-I", str(HERE / "deploy/test_updater.py")],
        cwd=str(HERE), env=env.subenv, capture_output=True,
        text=True, encoding="utf-8", errors="replace", timeout=120)
    out = (r.stdout or "")
    expect(r.returncode == 0,
           f"D T1 test_updater 应 rc=0，实得 {r.returncode}："
           f"{(r.stderr or out)[-300:]!r}")
    expect("ALL PASS" in out,
           f"D T1 输出应含 ALL PASS，实得尾部：{out[-300:]!r}")
    obs.append(f"D t1_rc={r.returncode} ALL_PASS=True")

    print("[s-d-updater-502] " + " | ".join(obs)
          + "｜真进程：2×gateway Popen+1×T1 subprocess（Windows 无 AF_UNIX："
            "B1/B2 正向透传腿不测）")
