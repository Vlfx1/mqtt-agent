"""webui HTTP 基座：HTTPServer + Handler HttpBase（鉴权/CSRF/静态/SSE/updater）。"""
from __future__ import annotations

import json
import re
import socket
import ssl
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse
from pathlib import Path

from common_config import MQTT_AGENT_VERSION, _validate_namespace
from common_proto import dumps
from webui_auth import ADMIN_COOKIE, ADMIN_COOKIE_MAX_AGE, _xff_real_remote
from webui_delivery import _EVENT_KINDS
from webui_mcp import handle_mcp_get, is_mcp_path
from webui_mcp_oauth_core import is_oauth_get_path, match_well_known
from webui_mcp_oauth_flow import handle_oauth_get
from webui_seat_view import message_name_fields
from webui_wake import handle_wake_get, is_wake_path
import webui_update
from webui_http_pages import HttpPagesMixin


# 批26 R-3（T3）：群聊 room 校验单一入口（T1 已合流，垫片清零）。
from common_proto import validate_room as _validate_room

from webui_http_pages import (handler_route_path, is_csrf_exempt_path,
                              legacy_error_to_code, normalize_json_error_payload,
                              normalize_route_path)
from v2_contract import make_error_envelope

MAX_JSON_BODY = 1024 * 1024



def _flag(qs, name: str) -> bool:
    """批40 T2：可选查询开关——仅 "1"/"true"（大小写不敏感）为真，缺省为假。
    不传参时响应逐字节不变（P-2）。"""
    return str(qs.get(name, ["0"])[0] or "").lower() in ("1", "true")


def _check_api_ns(ns) -> str | None:
    """批57 R-2（契约 C）：`/api/ns/` HTTP 入口局部 namespace 校验。

    合法返 None、非法返短错因；不动全局 `_validate_namespace`（保 `a.b/c` 兼容）。
    """
    if not isinstance(ns, str) or not ns:
        return "namespace 须为非空字符串"
    if len(ns.encode("utf-8", "surrogatepass")) > 128:
        return "namespace 超过 128B 上限"
    if any(ord(c) < 0x20 or ord(c) == 0x7f for c in ns):
        return "namespace 不许含控制字符"
    if "\\" in ns:
        return "namespace 不许含反斜杠"
    if ns.startswith("$"):
        return "namespace 不许以 $ 开头（broker 系统主题保留）"
    try:
        _validate_namespace(ns)
    except ValueError as exc:
        return str(exc)
    return None


def _resolve_api_ns(gw, raw: str) -> tuple[str | None, str | None]:
    """批68：`/api/ns/<ref>/...` 先按不可变 `space_id` 精查，再按 `name_ci` 兜底；无表走旧校验。"""
    arch = getattr(gw, "archive", None)
    if arch is not None and callable(getattr(arch, "has_name_map_tables", None)):
        try:
            if arch.has_name_map_tables():
                row = arch.resolve_space(raw, prefer_id=True)
                if row is not None:
                    return row["space_id"], None
        except Exception:
            pass
    err = _check_api_ns(raw)
    return (None, err) if err is not None else (raw, None)


def _mcp_flags_map(gw) -> dict:
    """批49 T1：单次取 mcp_agents 登记表 → {(ns, seat_id): broadcast}。"""
    try:
        rows = gw.archive.mcp_agent_list()
    except Exception:
        rows = []
    out = {}
    for row in rows or []:
        if isinstance(row, dict):
            out[(str(row.get("ns")), str(row.get("seat_id")))] = bool(row.get("broadcast"))
    return out


def _mcp_flags(mcp_map: dict, ns: str, seat_id: str) -> tuple:
    key = (str(ns), str(seat_id))
    return (True, mcp_map[key]) if key in mcp_map else (False, False)


def _seat_view_with_mcp(gw, ns: str, sid: str, mcp_map: dict) -> dict:
    """传 mcp_map 避免 /seats O(N×M) 查表；兼容未收该参数的测试桩。"""
    try:
        return gw.seat_view(ns, sid, mcp_map=mcp_map)
    except TypeError:
        return gw.seat_view(ns, sid)


def _federation_bridge_running(bridge_obj) -> bool:
    """桥运行态真源：布尔 running 属性/方法优先，其次 _started 且未 stop，未知一律 False。"""
    if bridge_obj is None:
        return False
    if hasattr(bridge_obj, "running"):
        try:
            rv = getattr(bridge_obj, "running")
            rv = rv() if callable(rv) else rv
        except Exception:                   # noqa: BLE001 — 运行态查询异常按未运行
            return False
        if isinstance(rv, bool):
            return rv
    started = getattr(bridge_obj, "_started", None)
    stop_ev = getattr(bridge_obj, "_stop_event", None)
    is_set = getattr(stop_ev, "is_set", None)
    if isinstance(started, bool) and callable(is_set):
        try:
            return started and not bool(is_set())
        except Exception:                   # noqa: BLE001
            return False
    return False


def _federation_status_payload(gw) -> dict:
    """GET /api/v2/federation/status 的显式白名单投影（零密钥/零监听地址）。"""
    from webui_mcp_helpers import (_federation_bridge_of, _federation_config_of,
                                   _federation_router_of)
    local_iid = str(getattr(gw, "instance_id", None) or "local")
    cfg = _federation_config_of(gw)
    if cfg is None or not getattr(cfg, "enabled", False):
        return {"ok": True, "local_instance_id": local_iid, "enabled": False,
                "mode": "single", "peers": [], "bridge": None}
    router = _federation_router_of(gw, cfg)
    peers = []
    for pid in sorted(getattr(cfg, "peers", {}) or {}):
        row = {"instance_id": pid, "online": False, "transport": None,
               "error": None}
        if router is not None:
            try:
                sel = router.select_transport(pid)
                row["online"] = True
                row["transport"] = str(sel)
            except Exception as exc:        # noqa: BLE001 — 只回错误码不泄内部
                row["error"] = str(getattr(exc, "code", "") or type(exc).__name__)
        peers.append(row)
    bridge_obj = _federation_bridge_of(gw)
    running = _federation_bridge_running(bridge_obj)
    configured = bool(getattr(cfg, "bridge_username", "")
                      and (getattr(cfg, "bridge_password", "")
                           or getattr(cfg, "bridge_password_file", "")))
    return {"ok": True, "local_instance_id": local_iid, "enabled": True,
            "mode": "federated", "peers": peers,
            "bridge": {"configured": configured, "running": running}}


class HttpBase(HttpPagesMixin, BaseHTTPRequestHandler):
    """批12 R-5b 拆分；批62 起在 `_json` 统一归口 v2 错误信封与中心 CSRF 门。"""
    def _route_path(self) -> str:
        gw = getattr(self, "gw", None)
        base = getattr(getattr(gw, "args", None), "base", "") or ""
        return normalize_route_path(getattr(self, "path", "") or "", base)
    def _csrf_route_gate(self, path: str, method: str) -> bool:
        """中心 CSRF 路由门（V-2-1）：非安全方法默认 fail-closed，段边界匹配豁免表。

        返回 False 时已写出统一 403 `forbidden` v2 信封，调用方必须立即 `return`。
        由 `do_POST`/`do_DELETE` 在 `_require_auth`（及 off 态 404）之后调用。
        """
        if str(method or "").upper() in ("GET", "HEAD", "OPTIONS"):
            return True
        gw = getattr(self, "gw", None)
        base = getattr(getattr(gw, "args", None), "base", "") or ""
        norm = normalize_route_path(path, base)
        if is_csrf_exempt_path(norm):
            return True
        if self._csrf_ok():
            return True
        self._json(403, make_error_envelope(
            "forbidden", "CSRF/来源校验未通过",
            hint="请刷新页面会话并确认携带同源 Origin 与 X-WebUI: 1 头后重试"))
        return False
    def _json(self, code: int, obj, extra_headers: dict | None = None) -> None:
        code, obj, extra_headers = normalize_json_error_payload(
            handler_route_path(self), code, obj, extra_headers)
        if code in (401, 403) and not getattr(self, "_body_consumed", False):
            self._drain_body()
        body = dumps(obj).encode("utf-8")
        headers = dict(extra_headers or {})
        if getattr(self, "close_connection", False):
            headers.setdefault("Connection", "close")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)
    def _text(self, code: int, text: str, ctype: str) -> None:
        body = text.encode("utf-8", "replace")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        # v1.0.1（人裁实看 v1.0.0 踩到旧缓存）：静态资源（html/css/js/svg）补
        # no-cache —— 云端升版后浏览器刷新立刻拿到新前端，不撞旧 JS/CSS。
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, fmt, *a):    # 静音默认 stderr 噪音（同 agentd 策略）
        pass
    def _remote(self) -> str:
        return str(self.client_address[0]) if self.client_address else "?"
    def _remote_real(self) -> str:
        """批9 R-3：login 限速用的真源 remote（受信代理才采信 XFF 末跳）。"""
        return _xff_real_remote(self.client_address, self.headers,
                                self.gw.trusted_proxies)
    def _unauthorized(self, path: str, reason: str = "missing-or-invalid") -> None:
        """统一 401（不区分「缺失/错误」——防探测）；审计限速落 auth_denied。"""
        self.gw._audit_denied_throttled(self._remote(), path, reason)
        self._json(401, {"error": "unauthorized"},
                   extra_headers={"WWW-Authenticate": "Bearer"})
    def _require_auth(self, path: str) -> bool:
        """返回 True = 放行；False = 已写出 401。
    
        v0.5.0 S-B：off 态短路（CSRF 仍由各写端点独立执行，不受开关影响）。
        """
        if not self.gw.auth_enabled():
            return True
        if self.gw._auth_ok(self.headers):
            return True
        self._unauthorized(path)
        return False
    def _drain_body(self) -> None:
        """有界排空请求体——keep-alive 下未消费字节会错位；超限/异常直接断连。"""
        if getattr(self, "_body_consumed", False):
            return
        self._body_consumed = True
        if "chunked" in (self.headers.get("Transfer-Encoding") or "").lower():
            self.close_connection = True
            return
        raw_cl = self.headers.get("Content-Length")
        if raw_cl is None or raw_cl == "":
            return
        try:
            n = int(raw_cl)
        except (TypeError, ValueError):
            self.close_connection = True
            return
        if n < 0 or n > MAX_JSON_BODY:
            self.close_connection = True
            return
        if n:
            try:
                self.rfile.read(n)
            except OSError:
                self.close_connection = True
    def _cookie_secure(self) -> bool:
        """Cookie Secure：仅直连 HTTPS 或受信代理透传 X-Forwarded-Proto=https。"""
        try:
            if isinstance(getattr(self, "connection", None), ssl.SSLSocket):
                return True
        except Exception:                   # noqa: BLE001
            pass
        try:
            ip = str(self.client_address[0]) if getattr(self, "client_address", None) else ""
        except Exception:                   # noqa: BLE001
            ip = ""
        proxies = getattr(getattr(self, "gw", None), "trusted_proxies", ()) or ()
        proto = (self.headers.get("X-Forwarded-Proto") or "").lower()
        return ip in proxies and proto == "https"
    def _auth_cookie_header(self) -> str:
        """Set-Cookie 值（Secure 绑受信代理或直连 HTTPS，防伪造 XFP 恒开）。"""
        parts = [f"{ADMIN_COOKIE}={self.gw._admin_token_current() or ''}",
                 "HttpOnly", "SameSite=Strict", "Path=/",
                 f"Max-Age={ADMIN_COOKIE_MAX_AGE}"]
        if self._cookie_secure():
            parts.append("Secure")
        return "; ".join(parts)
    def _csrf_ok(self) -> bool:
        origin = self.headers.get("Origin") or ""
        host = self.headers.get("Host") or ""
        if not origin or not host:
            return False
        try:
            netloc = urlparse(origin).netloc
        except ValueError:
            return False
        if netloc != host:
            return False
        return self.headers.get("X-WebUI") == "1"
    def _updater_proxy(self, method: str, subpath: str, body: dict | None = None):
        """经 AF_UNIX 转发到边车；返回 (status, payload) 或 None（边车不可达）。
    
        边车端点=白名单即路由表（v0.5.0 四端点 + 批8 R-5 /config）；webui
        只转固定子路径，**不透传任意 path/argv**（§七裁定2②：禁 shell 拼接的
        代理面等价物）。超时：GET 10s（含检查更新的 git 腿），POST 15s（受理即 202）。
        """
        gw = self.gw
        sock_path = gw.updater_sock
        if not sock_path or not hasattr(socket, "AF_UNIX"):
            return None
        timeout = 10.0 if method == "GET" else 15.0
        try:
            s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            s.settimeout(timeout)
            s.connect(sock_path)
            data = b""
            if body is not None:
                data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            head = (f"{method} {subpath} HTTP/1.1\r\nHost: updater\r\n"
                    f"Content-Type: application/json\r\nContent-Length: {len(data)}\r\n"
                    f"Connection: close\r\n\r\n").encode("ascii")
            s.sendall(head + data)
            chunks = []
            while True:
                b = s.recv(65536)
                if not b:
                    break
                chunks.append(b)
            s.close()
            raw = b"".join(chunks)
            head_blob, _, body_blob = raw.partition(b"\r\n\r\n")
            status_line = head_blob.split(b"\r\n", 1)[0].decode("ascii", "replace")
            code = int(status_line.split(" ")[1]) if len(status_line.split(" ")) > 1 else 502
            # 边车响应不超 1MB（状态机事件截 20 条）；防御性截断读
            payload = json.loads(body_blob.decode("utf-8")) if body_blob else {}
            return code, payload
        except (OSError, ValueError, IndexError):
            return None
    def do_GET(self):
        self._body_consumed = False
        gw = self.gw
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)
        base = gw.args.base
        if base and path.startswith(base):
            path = path[len(base):] or "/"
        # 批56 T1：OAuth 发现/授权 GET（禁用态 handler 内 404，绝不落 _static）。
        if is_oauth_get_path(path) or match_well_known(path, base):
            return handle_oauth_get(self, gw, path, qs)
        # 批38 T1（P-1）：/mcp 必须在 /api/ 与静态路由之前拦截（GET 恒 405）。
        if is_mcp_path(path):
            return handle_mcp_get(self)
        if is_wake_path(path):
            return handle_wake_get(self, gw, path, qs)
        if path.startswith("/api/"):
            return self._api(path, qs)
        return self._static(path)
    def _api(self, path: str, qs) -> None:
        gw = self.gw
        # ⭐ v0.4.0 A-6a（人裁 2026-11-12 冲突① 裁定）：**除 /api/health 全保护**。
        #   闸放在最前 = fail-closed：未来新增 /api/* 分支默认受保护，不会因
        #   忘记加检查而裸奔。health 豁免是因为它是容器 healthcheck（probe.sh）
        #   与 deploy_smoke ⑤ 的断言源，且不含信件正文。
        if path != "/api/health":
            if not self._require_auth(path):
                return
        # 批49 T1（S1 P3-4）：GET /api/admin/seats 归位基座，统一走上方鉴权闸。
        if path == "/api/admin/seats":
            from webui_seat_admin import seat_admin_list
            code, body = seat_admin_list(gw, qs)
            return self._json(code, body)
        # 批56 T1（契约 C）：OAuth 总览——读端点仅过 _require_auth。
        if path == "/api/admin/oauth/overview":
            from webui_mcp_oauth_admin import handle_get
            code, body = handle_get(gw, path)
            return self._json(code, body)
        # 批39 T1（契约 A）：MCP 机器准入总览——读端点仅过 _require_auth。
        if path == "/api/admin/mcp/overview":
            return self._json(200, self._mcp_snapshot(gw))
        if path == "/api/health":
            # 契约增补 1（主裁 2861f9d4 给死形状）：{ok,mqtt,pool,archive_rows,last_update}
            return self._json(200, {
                # R4（v0.3.0 P0-2）：version 是 deploy_smoke ⑤ 的断言源
                # （镜像 tag 去 v 比对），来源唯一=common.MQTT_AGENT_VERSION
                "version": MQTT_AGENT_VERSION,
                # v0.5.0 S-B：鉴权开关机器可判（面板/矩阵/deploy_smoke 共用）。
                "auth": gw.auth_status(),
                "ok": gw.connected.is_set(),
                "mqtt": "connected" if gw.connected.is_set() else "disconnected",
                "broker": f"{gw.args.broker_host}:{gw.args.broker_port}",
                "holder": gw.holder, "client_id": gw.client_id,
                # B4：实例身份（与 holder 同源，单进程稳定/重连不变）——
                # B3-② 双实例并发的「各跑各的」断言源，不另造第二随机源。
                "instance_id": gw.holder,
                # 批12 M1b：pool 恒为 public/webui-gateway 一条。
                "pool": [{"ns": ns, "id": m.agent_cfg.agent_id}
                         for ns, m in sorted(gw.pool.items())],
                "archive_rows": gw.archive.counts(),
                "last_update": gw.last_update,
                "last_event_id": gw.hub.current_seq(),
                "last_event_epoch": gw.hub.epoch,
                # 可观测性（coord 整改版 webui-topic-pattern 的断言源）：
                # 实际订阅清单原样暴露，供 V7 负向断言逐段比对
                "subscriptions": sorted(gw._subscribed)})   # P1-6（1e03cc12）：SSE 续传观测点
        if path == "/api/v2/federation/status":
            return self._json(200, _federation_status_payload(gw))
        if path == "/api/overview":
            # 契约增补 2（主裁 2861f9d4「namespaces 计数/顶层 seats{online,total}」
            # + exp 0745f85e 准契约，7a12d3d2/f3a98335 联调收口）：
            # overview=全局统计卡（NewAPI 范式）；逐 ns 明细走 /api/namespaces。
            from datetime import datetime, timedelta, timezone
            since = (datetime.now(timezone.utc).astimezone()
                     - timedelta(hours=24)).isoformat(timespec="seconds")
            stats = [gw.ns_stats(ns) for ns in sorted(gw._known_ns | set(gw.pool))]
            return self._json(200, {
                "health": {"ok": gw.connected.is_set(),
                           "mqtt": "connected" if gw.connected.is_set() else "disconnected",
                           "last_update": gw.last_update},
                "namespaces": len(stats),
                "seats": {"online": sum(s["seats_online"] for s in stats),
                          "total": sum(s["seats_total"] for s in stats)},
                "pending": gw.pending_open(),
                "unread": sum(s["unread"] for s in stats),
                "messages_24h": gw.archive.count_since(since),
                "events": gw.archive.recent_events(10, ("sample",))})
        if path == "/api/namespaces":
            body = {"namespaces": [
                gw.ns_stats(ns) for ns in sorted(gw._known_ns | set(gw.pool))]}
            # 批40 T2（R-2c）：可选只读——折叠区清单（隐藏且未彻底删除）。不传参
            # 响应逐字节不变；全局 _require_auth 已守门（未登录 401）。
            if _flag(qs, "include_hidden"):
                body["hidden"] = gw.hidden_names()
            return self._json(200, body)
        if path == "/api/metrics":
            return self._metrics(qs)
        if path == "/api/events":
            before = qs.get("before", [None])[0]
            try:
                before_i = int(before) if before else None
            except ValueError:
                return self._json(400, {"error": "before must be int"})
            # 批8 R-4：anchor/offset/exclude 可选分页参数（不带=旧行为兼容）。
            # anchor=页边界基准 id（缺省由 events_page 取 max id）；offset=从
            # anchor 往回跳过条数；exclude=逗号分隔 kind 列表（白名单校验）。
            try:
                anchor_raw = qs.get("anchor", [None])[0]
                anchor_i = int(anchor_raw) if anchor_raw not in (None, "") else None
            except ValueError:
                return self._json(400, {"error": "anchor must be int"})
            try:
                offset_raw = qs.get("offset", [None])[0]
                offset_i = int(offset_raw) if offset_raw not in (None, "") else 0
            except ValueError:
                return self._json(400, {"error": "bad_param"})
            if offset_i < 0 or offset_i > 10000:
                return self._json(400, {"error": "bad_param"})
            allowed_kinds = _EVENT_KINDS | {
                "seat_create", "seat_edit", "mcp_seat_allow", "mcp_seat_revoke",
                "space_rename", "seat_rename"}
            exclude_i: tuple = ()
            exclude_raw = qs.get("exclude", [None])[0]
            if exclude_raw:
                exclude_i = tuple(p.strip() for p in exclude_raw.split(",")
                                  if p.strip())
                if any(p not in allowed_kinds for p in exclude_i):
                    return self._json(
                        400, {"error": "exclude must be comma-separated kinds"})
            kind_raw = qs.get("kind", [None])[0]
            kind_i = kind_raw if kind_raw not in (None, "") else None
            if kind_i is not None and kind_i not in allowed_kinds:
                return self._json(400, {"error": "bad_param"})
            ns_i = None
            if "ns" in qs:
                ns_i = unquote(qs.get("ns", [""])[0] or "")
                ns_err = _check_api_ns(ns_i)
                if ns_err is not None:
                    return self._json(400, {"error": "bad_namespace",
                                            "detail": ns_err})
            # #4（修复批）：limit 非整数不得炸工作线程——同 before 守卫形态
            try:
                limit = int(qs.get("limit", ["50"])[0])
            except ValueError:
                return self._json(400, {"error": "limit must be int"})
            if limit <= 0:
                return self._json(400, {"error": "limit must be > 0"})
            limit = min(limit, 200)
            return self._json(200, gw.archive.events_page(
                before_i, limit, kind_i, ns_i,
                anchor=anchor_i, offset=offset_i, exclude=exclude_i))
        if path == "/api/events/stream":
            return self._sse()
        seg = [unquote(s) for s in path.split("/") if s]
        # v0.5.0 批5 S-D：GET /api/admin/update/status —— 更新状态（只读）
        # 批16 T2（②host 形态）：缺省卷读 /data/updater 的 stamp/result；
        # --updater-sock 非空保留旧边车代理（第三方部署兼容壳，spec 可驳回#3）。
        if path == "/api/admin/update/status":
            if gw.updater_sock:
                r = self._updater_proxy("GET", "/status")
                if r is None:
                    return self._json(502, {"error": "updater-unreachable"})
                return self._json(r[0], r[1])
            if not webui_update.installed(gw):
                return self._json(502, {"error": "updater-unreachable"})
            return self._json(200, webui_update.status_payload(gw))
        # 批8 R-5：GET /api/admin/update/retention —— 保留策略 N 只读
        # （边车形态代理 /config；host 形态读卷内 keep-n.txt，缺省 3）。
        if path == "/api/admin/update/retention":
            if gw.updater_sock:
                r = self._updater_proxy("GET", "/config")
                if r is None:
                    return self._json(502, {"error": "updater-unreachable"})
                return self._json(r[0], r[1])
            if not webui_update.installed(gw):
                return self._json(502, {"error": "updater-unreachable"})
            n = webui_update.read_keep_n(gw)
            return self._json(200, {
                "keep_n": n if n is not None else webui_update.DEFAULT_KEEP_N})
        # v0.4.0 A-6b：GET /api/spaces/<name>/purge-preview —— purge 预检计数
        if (len(seg) == 4 and seg[0] == "api" and seg[1] == "spaces"
                and seg[3] == "purge-preview"):
            ns, ns_err = _resolve_api_ns(gw, seg[2])
            if ns_err is not None or ns is None:
                return self._json(400, {"error": "bad_namespace",
                                        "detail": ns_err})
            code, resp = gw.space_purge_preview(ns)
            return self._json(code, resp)
        # /api/ns/<ns>/seats | /api/ns/<ns>/seats/<id> | /api/ns/<ns>/messages
        if len(seg) >= 3 and seg[0] == "api" and seg[1] == "ns":
            ns, ns_err = _resolve_api_ns(gw, seg[2])
            if ns_err is not None or ns is None:
                return self._json(400, {"error": "bad_namespace", "detail": ns_err})
            if len(seg) == 4 and seg[3] == "seats":
                mcp_map = _mcp_flags_map(gw)
                def _with_mcp(view, sid=None):
                    v = dict(view or {})
                    reg, bcast = _mcp_flags(mcp_map, ns, str(sid if sid is not None else v.get("id") or ""))
                    return {**v, "mcp_registered": reg, "mcp_broadcast": bcast}
                views = [_with_mcp(_seat_view_with_mcp(gw, ns, sid, mcp_map), sid)
                         for sid in sorted({s for s, _k, _p in gw.archive.list_seats(ns)})]
                # v0.3.8 批2（A-5 三口径收敛）：响应带后端聚合计数——space 页
                # 头部「AI x/y」改消费此值（单一真源，与左栏徽标 ns_stats 同源），
                # 不再前端 liveness 现算（旧口径把 ghost/unknown 算进在线）。
                st = gw.ns_stats(ns)
                body = {"ns": ns, "seats": views,
                        "seats_online": st["seats_online"],
                        "seats_total": st["seats_total"],
                        "is_public": st["is_public"]}
                # 批40 T2（R-2b）：可选只读折叠区——已软归档席位强制 offline 口径
                # （原始 status 可能滞留 online），不进 seats/seats_total。
                if _flag(qs, "include_archived"):
                    archived = [_with_mcp({**_seat_view_with_mcp(gw, ns, sid, mcp_map),
                                 "online": False, "liveness": "offline",
                                 "archived_at": at}, sid)
                                for sid, at in gw.archive.list_archived_seats(ns)]
                    body["archived"] = archived
                    body["archived_total"] = len(archived)
                return self._json(200, body)
            if len(seg) == 5 and seg[3] == "seats":
                # 契约增补 4：{card,status,liveness} 三键（弹层全字段+判读同源）
                card = gw.archive.get_seat(ns, seg[4], "card")
                if card is None:
                    return self._json(404, {"error": "no-card"})
                v = gw.seat_view(ns, seg[4])
                reg, bcast = _mcp_flags(_mcp_flags_map(gw), ns, seg[4])
                return self._json(200, {
                    "card": card,
                    "status": gw.archive.get_seat(ns, seg[4], "status"),
                    "liveness": {k: v[k] for k in
                                 ("liveness", "liveness_detail", "ghost",
                                  "machine", "machine_local", "online",
                                  "instance_id", "node_name", "connection_mode",
                                  "heartbeat_age_s", "holder")},
                    "mcp_registered": reg,
                    "mcp_broadcast": bcast})
            if len(seg) == 5 and seg[3] == "routes" and seg[4] == "graph":
                days_raw = qs.get("days")
                if days_raw is None:
                    days = 30
                elif len(days_raw) != 1 or days_raw[0] not in ("7", "30"):
                    return self._json(400, {"error": "invalid_days"})
                else:
                    days = int(days_raw[0])
                lim_raw = qs.get("limit")
                if lim_raw is None:
                    limit = 600
                elif len(lim_raw) != 1:
                    return self._json(400, {"error": "invalid_limit"})
                else:
                    try:
                        limit = int(lim_raw[0])
                    except (TypeError, ValueError):
                        return self._json(400, {"error": "invalid_limit"})
                    if not (1 <= limit <= 600):
                        return self._json(400, {"error": "invalid_limit"})
                seat_ids = sorted({str(s) for s, _k, _p
                                   in gw.archive.list_seats(ns)})
                graph = gw.archive.routes_graph(ns, days, limit, seat_ids)
                views = {sid: gw.seat_view(ns, sid) for sid in seat_ids}
                for sid, st in (graph.get("seat_stats") or {}).items():
                    v = views.get(sid)
                    st["online"] = bool(v.get("online")) if v else False
                    st["liveness"] = ((v.get("liveness") or "offline")
                                      if v else "offline")
                return self._json(200, graph)
            if len(seg) == 5 and seg[3] == "messages":
                mid = seg[4]
                if not re.fullmatch(r"[A-Za-z0-9._:-]{4,128}", mid):
                    return self._json(400, {"error": "invalid_msg_id"})
                msg = gw.archive.get_message_in_ns(ns, mid)
                if msg is None:
                    return self._json(404, {"error": "message_not_found"})
                return self._json(200, message_name_fields(gw, ns, msg))
            if len(seg) == 4 and seg[3] == "messages":
                # #4（修复批）：limit 非整数不得炸工作线程
                try:
                    limit = int(qs.get("limit", ["50"])[0])
                except ValueError:
                    return self._json(400, {"error": "limit must be int"})
                if limit <= 0:
                    return self._json(400, {"error": "limit must be > 0"})
                limit = min(limit, 200)
                origin_instance = qs.get("origin_instance", [None])[0] or None
                page = gw.archive.messages_page(
                    ns, qs.get("before", [None])[0], limit,
                    origin_instance=origin_instance)
                page["messages"] = [message_name_fields(gw, ns, m)
                                    for m in page.get("messages") or []]
                return self._json(200, page)
            # 批26 R-3（T3）：GET /api/ns/<ns>/group/messages——群聊只读分页。
            #   独立表/独立口径；此路由与私信 `messages` 分支互不影响。
            #   批27 T2：space_purge 经 archive.prune_ns 一并删除 group_messages，
            #   故 purge 前的历史群聊不会经本路由回读（旧数据零残留）。
            if len(seg) == 5 and seg[3] == "group" and seg[4] == "messages":
                try:
                    room = _validate_room(qs.get("room", ["default"])[0]
                                          or "default")
                except ValueError:
                    return self._json(400, {"error": "bad-room"})
                cursor = qs.get("cursor", [None])[0] or None
                before_seq = None
                if cursor is None:
                    before_raw = qs.get("before", [None])[0]
                    try:
                        before_seq = (int(before_raw)
                                      if before_raw not in (None, "") else None)
                    except ValueError:
                        return self._json(400, {"error": "before must be int"})
                    if before_seq is not None and before_seq <= 0:
                        return self._json(400, {"error": "before must be > 0"})
                try:
                    limit = int(qs.get("limit", ["50"])[0])
                except ValueError:
                    return self._json(400, {"error": "limit must be int"})
                if limit <= 0:
                    return self._json(400, {"error": "limit must be > 0"})
                origin_instance = qs.get("origin_instance", [None])[0] or None
                try:
                    page = gw.archive.group_messages_page(
                        ns, room=room, before_seq=before_seq, cursor=cursor,
                        limit=min(limit, 200), origin_instance=origin_instance)
                except ValueError:
                    return self._json(400, {"error": "bad-cursor"})
                page["messages"] = [message_name_fields(gw, ns, m)
                                    for m in page.get("messages") or []]
                return self._json(200, page)
        self._json(404, {"error": "not-found", "path": path})
    def _sse(self) -> None:
        gw = self.gw
        hub = gw.hub
        acquire = getattr(hub, "acquire_stream", None)
        if callable(acquire) and not acquire():
            if hasattr(self, "_json"):
                return self._json(503, {"error": "too_many_streams"})
            return None
        try:
            raw = (self.headers.get("Last-Event-ID")
                   or parse_qs(urlparse(self.path).query).get("lastEventId", [""])[0]
                   or "").strip()
            epoch = hub.epoch
            same_epoch = False
            if not raw:
                last_id = 0
            else:
                prefix = f"{epoch}-"
                seq_s = raw[len(prefix):] if raw.startswith(prefix) else ""
                if seq_s.isdigit():
                    last_id = min(int(seq_s), hub.current_seq())
                    same_epoch = True
                else:
                    last_id = gw.hub.current_seq()
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("X-Accel-Buffering", "no")     # nginx 侧免关 buffering
            self.end_headers()
            while not gw._stop.is_set():
                floor = int(getattr(hub, "evicted_floor", 0) or 0)
                batch = []
                if not (same_epoch and last_id < floor):
                    batch = hub.wait_new(last_id, 15.0)
                    floor = int(getattr(hub, "evicted_floor", 0) or 0)
                if same_epoch and last_id < floor:
                    resync_seq = hub.current_seq()
                    frame = (f"id: {epoch}-{resync_seq}\nevent: resync\n"
                             f"data: {dumps({'epoch': epoch, 'evicted_floor': floor})}\n\n")
                    self.wfile.write(frame.encode("utf-8"))
                    self.wfile.flush()
                    last_id = resync_seq
                    continue
                if not batch:
                    self.wfile.write(b": ping\n\n")     # keepalive 穿反代
                    self.wfile.flush()
                    continue
                for eid, event, data in batch:
                    payload = f"id: {epoch}-{eid}\nevent: {event}\ndata: {dumps(data)}\n\n"
                    self.wfile.write(payload.encode("utf-8"))
                    last_id = eid
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError, ValueError):
            pass
        finally:
            release = getattr(hub, "release_stream", None)
            if callable(release):
                release()
    def _read_json_checked(self, limit: int | None = None):
        """有界读 JSON body：成功 (obj, None)；失败 (None, (status, error))。"""
        self._body_consumed = True
        if "chunked" in (self.headers.get("Transfer-Encoding") or "").lower():
            self.close_connection = True
            return None, (400, "bad-json")
        raw_cl = self.headers.get("Content-Length")
        n = 0
        if raw_cl not in (None, ""):
            try:
                n = int(raw_cl)
            except (TypeError, ValueError):
                self.close_connection = True
                return None, (400, "bad-json")
            if n < 0:
                self.close_connection = True
                return None, (400, "bad-json")
        cap = MAX_JSON_BODY if limit is None else min(int(limit), MAX_JSON_BODY)
        if n > cap:
            self.close_connection = True
            return None, (413, "payload-too-large")
        try:
            raw = self.rfile.read(n) if n else b""
        except OSError:
            self.close_connection = True
            return None, (400, "bad-json")
        if not raw:
            return {}, None
        try:
            return json.loads(raw.decode("utf-8")), None
        except (ValueError, UnicodeDecodeError):
            return None, (400, "bad-json")

    def _read_json_body(self, limit: int | None = None):
        """兼容包装：返回解析值或 None（新调用方请用 _read_json_checked 取状态）。"""
        obj, _err = self._read_json_checked(limit)
        return obj


class _SingleBindHTTPServer(ThreadingHTTPServer):
    """B4：堵 Windows 的 SO_REUSEADDR 双绑假绿通道。

    ThreadingHTTPServer 默认 allow_reuse_address=True。**Windows** 下 SO_REUSEADDR
    允许两个进程绑同一端口且都 bind/listen 成功——第二个实例静默「启动成功」，
    但请求全被先绑者接走（2026-11-06 coord 双实例实测 60/63 互相串库）。
    **POSIX** 的 SO_REUSEADDR 不允许双监听，只用于避开 TIME_WAIT 重绑失败；
    若一并关掉，容器/服务快速重启会偶发 EADDRINUSE ⇒ 仅 Windows 禁用。
    """
    allow_reuse_address = os.name != "nt"
    request_queue_size = 64
