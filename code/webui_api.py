"""webui API 面：Handler ApiMixin（POST/DELETE/auth-mode）。"""
from __future__ import annotations

import re
from urllib.parse import parse_qs, unquote, urlparse

from webui_auth import (ADMIN_COOKIE, _password_problem, _read_admin_token,
                        _remove_auth_mode, _set_admin_password, _token_id,
                        _write_auth_mode, log, rotate_admin_token)
from webui_http import _check_api_ns, _validate_room   # /api/ns 命名空间与群 room 校验同源
from webui_mcp import (handle_mcp_delete, handle_mcp_post,
                       is_mcp_path)
from webui_mcp_oauth_flow import handle_oauth_post   # 批56 T1：OAuth 协议面
import webui_mcp_oauth_admin as oauth_admin          # 批56 T1：契约 C 管理面
from webui_wake import (handle_wake_delete, handle_wake_post,
                        is_wake_path)
from webui_mcp_auth import (McpAuthError, approve_machine_record,
                            audit_mcp, issue_machine_token,
                            list_machine_tokens, rename_machine_token,
                            revoke_machine_token, rotate_machine_token)
import webui_update
import webui_seat_admin as seat_admin
from webui_seat_admin import safe_publish_seat, safe_seat_kind
from webui_api_mcp import _ApiMcpMixin


class ApiMixin(_ApiMcpMixin):
    """批12 R-5b 拆分；方法只搬不改。"""
    def do_POST(self) -> None:
        self._body_consumed = False
        gw = self.gw
        parsed = urlparse(self.path)
        path = parsed.path
        base = gw.args.base
        if base and path.startswith(base):
            path = path[len(base):] or "/"
        # 批38 T1（P-1）：/mcp 在 _require_auth / CSRF / admin 闸之前拦截。
        if is_mcp_path(path):
            return handle_mcp_post(self, gw)
        if is_wake_path(path):
            return handle_wake_post(self, gw, path)
        # 批56 T1：OAuth 协议面在 _require_auth 之前拦截（禁用态路由 404，
        # 含 POST /.well-known/oauth-* —— 绝不落鉴权闸变 401/403）。
        if path.startswith("/oauth/") or path.startswith("/.well-known/oauth-"):
            return handle_oauth_post(self, gw, path)
        # ⭐ v0.4.0 A-6a：写端点**先鉴权后 CSRF**（人裁 2026-11-12 冲突① 全保护）。
        #   顺序理由：401 是「你是谁」、403 是「这个请求可不可信」——身份未证
        #   之前谈 CSRF 无意义；且 401 先判可让前端统一走注入流程。
        #   `/api/admin/login` 例外：它的**目的就是拿凭据**，只要求 Bearer 形态
        #   有效（不需要 cookie），故单独在下面处理，不走本闸。
        rseg = [unquote(s) for s in path.split("/") if s]
        is_login = (path == "/api/admin/login")
        auth_on = gw.auth_enabled()
        # v0.5.0 S-B：off 态 admin 端点族全 404（login/logout/rotate）——必须在
        # 鉴权/CSRF 之前，确保不是 401/403；唯一活跃 admin 端点只剩 auth-mode。
        if (not auth_on) and path in ("/api/admin/login", "/api/admin/logout",
                                      "/api/admin/rotate"):
            self._drain_body()
            return self._json(404, {"error": "not-found"})
        if not is_login:
            if not self._require_auth(path):
                return

        # 批62 R-2：中心 CSRF 路由门（fail-closed，在 _require_auth 之后统一执行；
        # 内部按段边界匹配 V2_CSRF_EXEMPT_PREFIXES 豁免 login/oauth/mcp/wake）。
        if not self._csrf_route_gate(path, "POST"):
            return

        # v0.5.0 S-B：鉴权开关端点（off 态免认证但过 CSRF；on 态已过通用闸，
        # 中心门已过 CSRF，handler 内不再重复手写 CSRF门）。
        if path == "/api/admin/auth-mode":
            return self._handle_auth_mode(gw, path)

        # ---------- 批48 T1：席位 ID CRUD / MCP 登记（薄路由分发） ----------
        if seat_admin.handle_post(self, gw, path, parsed, rseg):
            return

        # ---------- 批39 T1（契约 A）：MCP 机器准入管理面 ----------
        if path == "/api/admin/mcp/tokens" or path.startswith("/api/admin/mcp/"):
            return self._handle_mcp_admin_post(gw, path)

        # ---------- 批56 T1（契约 C）：OAuth Client 管理面 ----------
        if path.startswith("/api/admin/oauth/"):
            return oauth_admin.handle_post(self, gw, path)

        # ---------- v0.4.0 A-6a：admin 端点 ----------
        if is_login:
            # 一次性注入：请求带 Bearer ⇒ 校验通过则 Set-Cookie（无感载体）。
            # 免 CSRF：Bearer 请求无环境凭据（浏览器不会自动携带），CSRF 不适用。
            self._drain_body()
            # 批9 R-3：password 模式先过 KDF 前置桶（锁窗内连正确密码也 429；
            # admin token 模式不设桶=既有行为不动）。
            remote = self._remote_real()
            token_ok = gw._auth_ok(self.headers)
            # 红线：admin token 路径不动——有效 token 不受限速桶影响。
            if gw.password_mode() and not token_ok:
                allowed, retry = gw.login_limiter.check(remote)
                if not allowed:
                    # 子代理 P2：429 审计走既有 60s/remote 节流（防刷库/刷 SSE）
                    gw._audit_denied_throttled(remote, path, "login-rate-limited")
                    return self._json(429, {"error": "rate-limited"},
                                      extra_headers={"Retry-After": str(retry)})
            # v0.5.0 S-B：on 态 login 接受「密码」作 Bearer（派生比对，仅此端点；
            # 之后一律用 cookie/派生 token，普通请求不跑 KDF）。
            if not token_ok and not gw._password_login_ok(self.headers):
                if gw.password_mode():
                    gw.login_limiter.fail(remote)
                gw._audit_denied_throttled(remote, path, "login-bad-token")
                return self._json(401, {"error": "unauthorized"},
                                  extra_headers={"WWW-Authenticate": "Bearer"})
            gw.login_limiter.reset(remote)
            gw._audit_admin("login", remote, path)
            return self._json(200, {"ok": True, "token_id": _token_id(
                gw._admin_token_current() or "")},
                extra_headers={"Set-Cookie": self._auth_cookie_header()})
        if path == "/api/admin/logout":
            self._drain_body()
            gw._audit_admin("logout", self._remote(), path)
            # 清 cookie：同名 + Max-Age=0 + 同 Path/SameSite
            return self._json(200, {"ok": True}, extra_headers={
                "Set-Cookie": f"{ADMIN_COOKIE}=; HttpOnly; SameSite=Strict; "
                              f"Path=/; Max-Age=0"})
        if path == "/api/admin/rotate":
            # 人裁冲突② 裁定：HTTP 轮换端点**仅在已认证时可用**（上面已过闸），
            # 且必须 CSRF（浏览器可发起的写动作）。旧 token 即刻失效。
            self._drain_body()
            # v0.5.0 S-B：密码模式下直接轮换 token 会让 kdf 与 token 脱钩 ⇒
            # 指路 auth-mode 重设密码（避免「rot 完密码登录即坏」）。
            if gw.password_mode():
                return self._json(409, {
                    "error": "password-mode",
                    "hint": "当前为密码模式；请 POST /api/admin/auth-mode "
                            "带新 password 轮换（或 CLI --auth-mode on --password-stdin）"})
            old_id = _token_id(gw._admin_token_current() or "")
            _new, new_id = rotate_admin_token(gw.data)
            gw._audit_admin("token_rotate", self._remote(), path,
                            via="http", old_token_id=old_id, new_token_id=new_id)
            # 新 token 不回显（响应体里给明文等于把它写进浏览器历史/日志）
            return self._json(200, {"ok": True, "token_id": new_id,
                                    "note": "旧 token 已失效，需重新注入"})
    
        # ---------- v0.5.0 批5 S-D：更新件写端点（webui→边车代理） ----------
        # 闸序同 A-6a：已过全局 _require_auth，此处再 CSRF门（浏览器写动作）。
        # **后端权威门**（沿 A-6b purge 纪律：前端 disabled 只是体验，不可信）：
        #   rebuild 需 body.confirm 与 tag 逐字相等（§二2.3「版本号逐字确认」）；
        #   rollback/cleanup 的 image 必须匹配 rollback-<ts> 受限枚举（§229）。
        # 门不过 ⇒ 422 且不转发边车（计数断言：零 POST 出网）。
        if path.startswith("/api/admin/update/"):
            action = path[len("/api/admin/update/"):]
            if action not in ("rebuild", "rollback", "cleanup", "retention"):
                return self._json(404, {"error": "not-found", "path": path})
            obj, err = self._read_json_checked()
            if err:
                return self._json(err[0], {"error": err[1]})
            if not isinstance(obj, dict):
                return self._json(400, {"error": "bad-json"})
            # 批8 R-5：保留策略 N（rollback 保留个数，1..10）——双门已过
            # （admin token 全局闸 + 上方 CSRF），此处后端权威校验：
            # 接受 keep_n（与 updater 边车约定字段）或 retention_days 别名；
            # bool 是 int 子类须显式排除（{"keep_n": true} 不得放行）。
            if action == "retention":
                keep_n = obj.get("keep_n")
                if keep_n is None:
                    keep_n = obj.get("retention_days")
                if (isinstance(keep_n, bool) or not isinstance(keep_n, int)
                        or not 1 <= keep_n <= 10):
                    gw._audit_admin(
                        "update_retention_set", self._remote(), path,
                        result="bad-keep-n",
                        keep_n=(keep_n if isinstance(keep_n, int)
                                and not isinstance(keep_n, bool) else None))
                    return self._json(422, {"error": "keep_n must be int 1..10"})
                if gw.updater_sock:
                    r = self._updater_proxy("POST", "/config", {"keep_n": keep_n})
                    if r is None:
                        gw._audit_admin("update_retention_set", self._remote(), path,
                                        result="updater-unreachable", keep_n=keep_n)
                        return self._json(502, {"error": "updater-unreachable"})
                    code, payload = r
                    gw._audit_admin("update_retention_set", self._remote(), path,
                                    result="ok" if code < 400 else str(code),
                                    keep_n=keep_n)
                    return self._json(code, payload)
                # 批16 T2 host 形态：卷内 keep-n.txt（host update.sh 读取执行
                # 自动清理）；卷目录不存在=host 执行体未安装 ⇒ 502（旧口径）。
                if not webui_update.installed(gw):
                    gw._audit_admin("update_retention_set", self._remote(), path,
                                    result="updater-unreachable", keep_n=keep_n)
                    return self._json(502, {"error": "updater-unreachable"})
                webui_update.write_keep_n(gw, keep_n)
                gw._audit_admin("update_retention_set", self._remote(), path,
                                result="ok", keep_n=keep_n)
                return self._json(200, {"keep_n": keep_n, "mode": "host"})
            if action == "rebuild":
                tag = str(obj.get("tag") or "")
                confirm = str(obj.get("confirm") or "")
                if not re.fullmatch(r"v\d+\.\d+\.\d+", tag):
                    gw._audit_admin("container_update", self._remote(), path,
                                    result="bad-tag", to_ver=tag[:40])
                    return self._json(422, {"error": "bad-tag"})
                if confirm != tag:
                    gw._audit_admin("container_update", self._remote(), path,
                                    result="confirm-mismatch", to_ver=tag)
                    return self._json(422, {"error": "confirm-mismatch"})
                fwd, fwd_body = "/rebuild", {"tag": tag}
            else:
                image = str(obj.get("image") or "")
                if not re.fullmatch(r"rollback-\d{8}-\d{6}", image):
                    gw._audit_admin("container_update", self._remote(), path,
                                    result="bad-image", action_name=action,
                                    image=image[:40])
                    return self._json(422, {"error": "image-not-allowed"})
                fwd, fwd_body = f"/{action}", {"image": image}

            # 批16 T2（②host 形态）：写 /data/update-request.json → 202 受理（异步，
            # host update.sh 由 systemd path unit 拉起）。卷目录不存在 ⇒ 502
            # updater-unreachable（=host 执行体未安装，与旧边车不可达同口径）；
            # 锁/现有请求占用 ⇒ 409 busy。--updater-sock 非空仍走旧代理（兼容壳）。
            if not gw.updater_sock:
                if not webui_update.installed(gw):
                    gw._audit_admin("container_update", self._remote(), path,
                                    result="updater-unreachable", action_name=action)
                    return self._json(502, {"error": "updater-unreachable"})
                if action != "rebuild":
                    # 回滚/清理目标必须仍在卷内候选清单（旧边车留存断言前置；
                    # 失效即 404，避免 host 侧空跑）。
                    tags = [c["tag"] for c in webui_update.rollback_candidates(gw)]
                    if fwd_body["image"] not in tags:
                        gw._audit_admin("container_update", self._remote(), path,
                                        result="rollback_image_missing",
                                        action_name=action,
                                        image=fwd_body["image"])
                        return self._json(404, {"error": "rollback_image_missing"})
                ok, err = webui_update.write_request(
                    gw, action=action, tag=fwd_body.get("tag"),
                    image=fwd_body.get("image"))
                if not ok:
                    gw._audit_admin("container_update", self._remote(), path,
                                    result=(err or "updater-unreachable"),
                                    action_name=action,
                                    **({"to_ver": fwd_body.get("tag")}
                                       if action == "rebuild"
                                       else {"image": fwd_body.get("image")}))
                    if err == "busy":
                        return self._json(409, {"error": "busy"})
                    return self._json(502, {"error": "updater-unreachable"})
                from_ver = webui_update.current_version(gw)
                gw._audit_admin("container_update", self._remote(), path,
                                result="ok", action_name=action,
                                **({"to_ver": fwd_body.get("tag"),
                                    "from_ver": from_ver}
                                   if action == "rebuild"
                                   else {"image": fwd_body.get("image")}))
                if action == "rebuild":
                    return self._json(202, {"accepted": True, "tag": tag,
                                            "from_ver": from_ver,
                                            "mode": "host"})
                return self._json(202, {"accepted": True,
                                        "image": fwd_body["image"],
                                        "mode": "host"})
            r = self._updater_proxy("POST", fwd, fwd_body)
            if r is None:
                gw._audit_admin("container_update", self._remote(), path,
                                result="updater-unreachable", action_name=action)
                return self._json(502, {"error": "updater-unreachable"})
            code, payload = r
            gw._audit_admin("container_update", self._remote(), path,
                            result="ok" if code < 400 else str(code),
                            action_name=action,
                            **({"to_ver": fwd_body.get("tag"),
                                "from_ver": payload.get("from_ver")}
                               if action == "rebuild"
                               else {"image": fwd_body.get("image")}))
            return self._json(code, payload)
    
        # R7（v0.2.1）：POST /api/ns/<ns>/read——浏览即读端点（三席预审一致：
        # 不挂 GET，GET 无副作用是本仓设计约束）。403 CSRF 复用 CSRF门 零新代码。
        if (len(rseg) == 4 and rseg[0] == "api" and rseg[1] == "ns"
                and rseg[3] == "read"):
            ns_err = _check_api_ns(rseg[2])
            # 排空请求体（接缝契约：前端 POST {}）——不读会在 keep-alive
            # 连接上留下未消费字节，下一请求解析错位（含 400 提前返回分支）
            self._drain_body()
            if ns_err is not None:
                return self._json(400, {"error": "bad_namespace", "detail": ns_err})
            code, resp = gw.mark_ns_read(rseg[2])
            return self._json(code, resp)
        # v0.4.0 A-6b：POST /api/spaces —— 增 space（建池身份对）
        if path == "/api/spaces":
            obj, err = self._read_json_checked()
            if err:
                return self._json(err[0], {"error": err[1]})
            if not isinstance(obj, dict):
                return self._json(400, {"error": "bad-json"})
            name = obj.get("name")
            if name is None:
                name = obj.get("ns")
            code, resp = gw.space_create(str(name or ""))
            gw._audit_manage("space_revive" if resp.get("revived") else "space_create",
                             resp.get("space_id") or resp.get("ns") or (str(name or "") or None),
                             self._remote(), path,
                             result="ok" if code < 400 else str(resp.get("error")),
                             http_status=code, name=resp.get("name") or str(name or ""))
            return self._json(code, resp)
        # 批26 R-3（T3）：POST /api/group/send——面板进群发言（固定 webui-gateway@public）。
        #   闸序：全局 _require_auth（do_POST 最前）→ CSRF门 → body/sender/ns/room/空正文。
        if path == "/api/group/send":
            obj, err = self._read_json_checked()
            if err:
                return self._json(err[0], {"error": err[1]})
            if not isinstance(obj, dict):
                return self._json(400, {"error": "bad-json"})
            if "sender" in obj:        # 服务端硬编码发件人，拒任何伪造
                return self._json(400, {"error": "sender-not-allowed"})
            ns = str(obj.get("ns") or "")
            if ns not in (gw._known_ns | set(gw.pool)):
                return self._json(400, {"error": "ns-unknown", "ns": ns})
            try:
                room = _validate_room(obj.get("room") or "default")
            except ValueError:
                return self._json(400, {"error": "bad-room",
                                        "room": str(obj.get("room") or "")})
            raw_body = obj.get("body")
            if not isinstance(raw_body, str):
                return self._json(400, {"error": "bad-body"})
            body = raw_body
            if not body.strip():
                return self._json(400, {"error": "empty-body"})
            mentions = obj.get("mentions")
            if mentions is not None and not isinstance(mentions, list):
                return self._json(400, {"error": "bad-mentions"})
            if isinstance(mentions, list) and any(
                    not isinstance(x, str) for x in mentions):
                return self._json(400, {"error": "bad-mentions"})
            reply_to = obj.get("reply_to")
            if reply_to is not None and not isinstance(reply_to, str):
                return self._json(400, {"error": "bad-reply-to"})
            # 批33 T2（spec §三 契约 5）：可选 bool wake/track，非 bool ⇒ 400。
            #   bool 是 int 子类 ⇒ 必须 isinstance(x, bool) 判，0/1 不得放行。
            wake = obj.get("wake", True)
            if not isinstance(wake, bool):
                return self._json(400, {"error": "bad-wake"})
            track = obj.get("track", False)
            if not isinstance(track, bool):
                return self._json(400, {"error": "bad-track"})
            code, resp = gw.send_group(ns, body, room=room,
                                       mentions=mentions,
                                       reply_to=reply_to or None,
                                       wake=wake, track=track)
            return self._json(code, resp)
        # 批47 R-3：POST /api/seats/<id>/archive|restore?ns=<ns>
        if (len(rseg) == 4 and rseg[0] == "api" and rseg[1] == "seats"
                and rseg[3] in ("archive", "restore")):
            ns = (parse_qs(parsed.query).get("ns", [""])[0] or "")
            self._drain_body()
            act = rseg[3]
            code, resp = (gw.seat_archive if act == "archive" else gw.seat_restore)(
                ns, rseg[2])
            gw._audit_manage("seat_archive" if act == "archive" else "seat_restore",
                             ns or None, self._remote(), path,
                             result="ok" if code < 400 else str(resp.get("error")),
                             http_status=code, seat_id=rseg[2])
            if code < 400:
                safe_publish_seat(gw, {"ns": ns, "id": rseg[2],
                                       "kind": safe_seat_kind(gw, ns, rseg[2]),
                                       "archived": act == "archive",
                                       "restored": act == "restore"})
            return self._json(code, resp)
        if path != "/api/send":
            return self._json(404, {"error": "not-found"})
        obj, err = self._read_json_checked()
        if err:
            return self._json(err[0], {"error": err[1]})
        if not isinstance(obj, dict):
            return self._json(400, {"error": "bad-json"})
        if "sender" in obj:            # coord 防线：服务端硬编码发件人
            return self._json(400, {"error": "sender-not-allowed"})
        # 批33 T2（spec §三 契约 5）：可选 bool wake(缺省 True)/track(缺省 True)。
        wake = obj.get("wake", True)
        if not isinstance(wake, bool):
            return self._json(400, {"error": "bad-wake"})
        track = obj.get("track", True)
        if not isinstance(track, bool):
            return self._json(400, {"error": "bad-track"})
        reply_to = obj.get("reply_to")
        if reply_to is not None and not isinstance(reply_to, str):
            return self._json(400, {"error": "bad-reply-to"})
        code, resp = gw.send(str(obj.get("ns") or ""), str(obj.get("to") or ""),
                             str(obj.get("body") or ""),
                             reply_to or None,
                             wake=wake, track=track)
        self._json(code, resp)


    def _handle_auth_mode(self, gw, path: str) -> None:
        """POST /api/admin/auth-mode：off↔on / reset（asymmetric 保护在此二次落实）。
    
        顺序：当前 on ⇒ 必须已认证（401）→ CSRF（403）→ body 校验（400/422）。
        off 态免认证但 CSRF 不豁免（需求单 §一 1.2/裁定 1）。
        """
        cur = gw.auth_enabled()
        if cur and not gw._auth_ok(self.headers):
            gw._audit_denied_throttled(self._remote(), path, "auth-mode-unauth")
            return self._json(401, {"error": "unauthorized"},
                              extra_headers={"WWW-Authenticate": "Bearer"})
        obj, err = self._read_json_checked()
        if err:
            return self._json(err[0], {"error": err[1]})
        if not isinstance(obj, dict):
            return self._json(400, {"error": "bad-json"})
        password = obj.get("password")
        if password is not None and not isinstance(password, str):
            return self._json(400, {"error": "bad-password-field"})
        try:
            if obj.get("reset") is True:
                return self._auth_mode_reset(gw, path, cur, password)
            enabled = obj.get("enabled")
            if not isinstance(enabled, bool):
                return self._json(400, {"error": "invalid-enabled"})
            return self._auth_mode_set(gw, path, cur, enabled, password)
        except OSError as exc:
            log(f"⚠ auth-mode 写盘失败：{type(exc).__name__}: {exc}")
            gw._audit_auth_mode(cur, cur, self._remote(), path,
                                result="write-failed", reason="write-failed")
            return self._json(500, {"error": "write-failed"})
    def _auth_mode_reply(self, gw, status: dict, set_cookie: bool) -> None:
        headers = {"Set-Cookie": self._auth_cookie_header()} if set_cookie else None
        return self._json(200, {"ok": True, "enabled": status["enabled"],
                                "source": status["source"],
                                "has_token": status["has_token"]},
                          extra_headers=headers)
    def _auth_mode_set(self, gw, path: str, cur: bool, enabled: bool,
                       password) -> None:
        token_id = None
        if enabled:
            prob = _password_problem(password) if password is not None else None
            if password is not None and prob:
                return self._json(422, {"error": prob})
            has_tok = _read_admin_token(gw.admin_token_path) is not None
            if password is not None:
                _tok, token_id = _set_admin_password(gw.data, password)
            elif not has_tok:
                # 不把服务置于「on 但无任何凭据」的死锁态（CLI 可重设）
                return self._json(422, {"error": "password-required"})
        _write_auth_mode(gw.data, enabled, by="panel")
        status = gw.auth_status()
        gw._audit_auth_mode(cur, enabled, self._remote(), path,
                            source=status["source"], new_token_id=token_id)
        return self._auth_mode_reply(gw, status, set_cookie=enabled)
    def _auth_mode_reset(self, gw, path: str, cur: bool, password) -> None:
        """删除 marker ⇒ 回落 env>default（「恢复跟随 env」）。"""
        target = bool(gw._auth_env_enabled) if gw._auth_env_enabled is not None else False
        token_id = None
        if target:
            prob = _password_problem(password) if password is not None else None
            if password is not None and prob:
                return self._json(422, {"error": prob})
            has_tok = _read_admin_token(gw.admin_token_path) is not None
            if password is not None:
                _tok, token_id = _set_admin_password(gw.data, password)
            elif not has_tok:
                return self._json(422, {"error": "password-required"})
        _remove_auth_mode(gw.data)
        status = gw.auth_status()
        gw._audit_auth_mode(cur, status["enabled"], self._remote(), path,
                            source=status["source"], via="reset",
                            new_token_id=token_id)
        return self._auth_mode_reply(gw, status, set_cookie=status["enabled"])
    def do_DELETE(self) -> None:
        """v0.4.0 A-6b：删 space / 删 card。
    
        · DELETE /api/spaces/<name>                —— 默认档 hide（墓碑，可逆）
        · DELETE /api/spaces/<name>?mode=purge     —— 归档清理（不可逆；body
          {"confirm": "<ns>"} 必须逐字相等）
        · DELETE /api/cards/<id>?ns=<ns>           —— 清 retained card+status
        闸序同 do_POST：先鉴权（401）后 CSRF（403）。
        """
        self._body_consumed = False
        gw = self.gw
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)
        base = gw.args.base
        if base and path.startswith(base):
            path = path[len(base):] or "/"
        # 批38 T1（P-1）：/mcp 在任何 WebUI 鉴权/CSRF 之前拦截（恒 405）。
        if is_mcp_path(path):
            return handle_mcp_delete(self)
        if is_wake_path(path):
            return handle_wake_delete(self, gw, path)
        rseg = [unquote(s) for s in path.split("/") if s]
        if not self._require_auth(path):
            return
        # 批62 R-2：DELETE 同样先鉴权后过中心 CSRF 路由门（手写 CSRF门 清零）。
        if not self._csrf_route_gate(path, "DELETE"):
            return
        # ---------- 批48 T1：席位 ID CRUD / MCP 登记（薄路由分发） ----------
        if seat_admin.handle_delete(self, gw, parsed, qs, rseg):
            return
        # 批39 T1（契约 A）：DELETE /api/admin/mcp/tokens/<machine>
        if len(rseg) == 5 and rseg[:4] == ["api", "admin", "mcp", "tokens"]:
            self._drain_body()
            return self._mcp_revoke(gw, path, rseg[4])
        # 批56 T1（契约 C）：DELETE /api/admin/oauth/clients/<client_id>
        if rseg[:3] == ["api", "admin", "oauth"]:
            self._drain_body()
            code, body = oauth_admin.handle_delete(self, gw, path)
            return self._json(code, body)
        # DELETE /api/spaces/<name>
        if len(rseg) == 3 and rseg[0] == "api" and rseg[1] == "spaces":
            name = rseg[2]
            arch = getattr(gw, "archive", None)
            resolver = getattr(arch, "resolve_space", None)
            if callable(resolver):
                try:
                    row = resolver(name, prefer_id=True)
                except Exception:
                    row = None
                if isinstance(row, dict) and row.get("space_id"):
                    name = str(row["space_id"])
            mode = (qs.get("mode", ["hide"])[0] or "hide").lower()
            if mode == "hide":
                self._drain_body()
                code, resp = gw.space_hide(name)
                gw._audit_manage("space_hide", name, self._remote(), path,
                                 result="ok" if code < 400 else str(resp.get("error")),
                                 http_status=code)
                if code < 400:
                    wake = getattr(gw, "wake", None)
                    if wake is not None:
                        wake.revoke_ns(name)
                return self._json(code, resp)
            if mode == "purge":
                obj, err = self._read_json_checked()
                if err:
                    return self._json(err[0], {"error": err[1]})
                confirm = str((obj or {}).get("confirm") or "") \
                    if isinstance(obj, dict) else ""
                code, resp = gw.space_purge(name, confirm)
                gw._audit_manage("space_purge", name, self._remote(), path,
                                 result="ok" if code < 400 else str(resp.get("error")),
                                 http_status=code,
                                 deleted=resp.get("deleted") if code < 400 else None)
                if code < 400:
                    wake = getattr(gw, "wake", None)
                    if wake is not None:
                        wake.revoke_ns(name)
                return self._json(code, resp)
            return self._json(422, {"error": "bad-mode", "mode": mode})
        # DELETE /api/seats/<id>/archive?ns=<ns>（批47 R-3）
        if len(rseg) == 4 and rseg[:2] == ["api", "seats"] and rseg[3] == "archive":
            ns = (qs.get("ns", [""])[0] or "")
            self._drain_body()
            code, resp = gw.seat_archive_delete(ns, rseg[2])
            gw._audit_manage("seat_archive_delete", ns or None,
                             self._remote(), path,
                             result="ok" if code < 400 else str(resp.get("error")),
                             http_status=code, seat_id=rseg[2])
            if code < 400:
                safe_publish_seat(gw, {"ns": ns, "id": rseg[2],
                                       "kind": safe_seat_kind(gw, ns, rseg[2]),
                                       "deleted": True})
            return self._json(code, resp)
        # DELETE /api/cards/<id>?ns=<ns>
        if len(rseg) == 3 and rseg[0] == "api" and rseg[1] == "cards":
            ns = (qs.get("ns", [""])[0] or "")
            self._drain_body()
            code, resp = gw.card_delete(ns, rseg[2])
            gw._audit_manage("card_delete", ns or None, self._remote(), path,
                             result="ok" if code < 400 else str(resp.get("error")),
                             http_status=code, card_id=rseg[2])
            return self._json(code, resp)
        return self._json(404, {"error": "not-found", "path": path})
