"""批 60 T2：HttpBase 页面/指标 Mixin（自 webui_http.py 拆出，守 ≤680L）。

边界：仅依赖 self.gw / self._json / self._text / self.headers / self.wfile；
`_sse`/`_api`/`ssl` 留在 webui_http.py（b44/b59 锚位与 monkeypatch 面不动）。
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from urllib.parse import urlparse

from common_proto import dumps
from v2_contract import (OLD_TO_NEW_ERROR_MAP, V2_ERROR_CATALOG,
                         V2_CSRF_EXEMPT_PREFIXES, make_error_envelope)

_GENERIC_HINT = "请核对请求方法、参数格式与权限后重试；必要时应先刷新页面会话"
_DEFAULT_ERR_MSG = {
    "bad_request": "请求语法或 HTTP/JSON 格式非法",
    "invalid_args": "请求参数格式或取值非法",
    "semantic_conflict": "请求语义或目标当前状态冲突",
    "unauthorized": "未认证或凭据无效/已过期",
    "forbidden": "当前会话或凭据无权执行该操作",
    "not_found": "请求的目标资源不存在",
    "ambiguous_target": "目标匹配到多个候选，需消歧",
    "lease_conflict": "资源暂时被占用或锁冲突，可稍后重试",
    "invalid_ack_token": "保留错误码（v2.2.0 起 bus_brief 自动标读，不再使用 ack_token）",
    "payload_too_large": "请求体或消息载荷超过大小上限",
    "rate_limited": "请求触发应用层限速，请稍后重试",
    "unknown_tool": "请求的工具名不存在",
    "broker_unavailable": "MQTT broker 暂不可用，写操作未投递",
    "internal_error": "服务端内部错误（摘要已脱敏记录）",
}
_DEFAULT_HINTS = {
    "bad_request": "请检查请求体是否为合法 JSON 对象及 HTTP 头是否齐全",
    "invalid_args": "请按接口字段说明修正参数名、类型或格式后重试",
    "semantic_conflict": "目标当前状态或参数组合不允许该操作，请先调整状态或参数组合",
    "unauthorized": "请重新注入有效管理凭据或完成登录后重试",
    "forbidden": "请刷新页面会话并确认携带同源 Origin 与 X-WebUI: 1 头，或确认有操作权限",
    "not_found": "请核对目标 space、席位或资源 ID 是否正确后重试",
    "ambiguous_target": "请提供完整 32hex msg_id 或指定唯一目标消歧",
    "lease_conflict": "请等待当前占用/锁释放后按 Retry-After 提示重试",
    "invalid_ack_token": "bus_brief 调用即自动标读，无需传 ack_token",
    "payload_too_large": "请缩小请求体或分批提交后重试",
    "rate_limited": "请按响应 Retry-After 头的秒数退避后再重试",
    "unknown_tool": "请查看 tools/list 返回的合法工具列表",
    "broker_unavailable": "请确认 MQTT broker 恢复连接后再重试写操作",
    "internal_error": "请稍后重试；若持续出现请联系运维查看服务端审计日志",
}
_SENSITIVE_DETAIL_KEYS = frozenset({
    "password", "token", "secret", "client_secret", "authorization",
    "cookie", "access_token", "refresh_token", "csrf",
})


def normalize_route_path(raw_path: str, base: str = "") -> str:
    """去 `?query`/`#fragment` 并剥离 `base` 前缀（与路由分发同一口径）。"""
    p = urlparse(str(raw_path or "")).path
    if base and p.startswith(base):
        p = p[len(base):] or "/"
    return p or "/"


def handler_route_path(handler) -> str:
    """模块级路由 path 提取（对非 `HttpBase` 实例的 fake handler 亦安全）。"""
    gw = getattr(handler, "gw", None)
    base = getattr(getattr(gw, "args", None), "base", "") or ""
    return normalize_route_path(getattr(handler, "path", "") or "", base)


def is_csrf_exempt_path(path: str) -> bool:
    """按段边界匹配 `V2_CSRF_EXEMPT_PREFIXES`（仅 `/.well-known/oauth-` 为串前缀）。"""
    for p in V2_CSRF_EXEMPT_PREFIXES:
        if p.endswith("-"):
            if path.startswith(p):
                return True
        elif path == p or path.startswith(p.rstrip("/") + "/"):
            return True
    return False


_EXACT_LEGACY_CODE = dict(OLD_TO_NEW_ERROR_MAP)
_EXACT_LEGACY_CODE.update({
    # 契约 C.3 显式覆盖与传输细码
    "busy": "rate_limited", "too_many_streams": "rate_limited",
    "method_not_allowed": "bad_request", "length-required": "bad_request",
    "unsupported-media-type": "bad_request", "not-acceptable": "bad_request",
    "payload-too-large": "payload_too_large", "body-too-large": "payload_too_large",
    "too-large": "payload_too_large", "oversize": "payload_too_large",
    # 语法 / body 类 400 bad_request
    "bad_json": "bad_request", "invalid-json": "bad_request",
    "bad-body": "bad_request", "empty-body": "bad_request", "missing-body": "bad_request",
    # 业务参数格式 400 invalid_args
    "bad-format": "invalid_args", "bad-cursor": "invalid_args",
    "bad-param": "invalid_args", "bad-query": "invalid_args",
    "invalid-name": "invalid_args", "bad-name": "invalid_args",
    "bad-machine": "invalid_args", "bad-mention": "invalid_args",
    "bad-mentions": "invalid_args", "bad-room": "invalid_args",
    "bad-ns": "invalid_args", "bad-namespace": "invalid_args",
    "bad_namespace": "invalid_args", "invalid-ns": "invalid_args",
    "bad-seat": "invalid_args", "bad-id": "invalid_args", "invalid-id": "invalid_args",
    "bad-url": "invalid_args", "bad-mode": "invalid_args", "invalid-mode": "invalid_args",
    "password-too-short": "invalid_args", "password-too-long": "invalid_args",
    "password-required": "invalid_args", "confirm-mismatch": "invalid_args",
    "image-not-allowed": "invalid_args", "empty-name": "invalid_args",
    "bad-tag": "invalid_args", "bad-wake": "invalid_args", "bad-track": "invalid_args",
    "bad-reply-to": "invalid_args", "bad-password-field": "invalid_args",
    "invalid-enabled": "invalid_args", "invalid-redirect-uri": "invalid_args",
    "invalid-origin": "invalid_args", "keep_n must be int 1..10": "invalid_args",
    "invalid_days": "invalid_args", "invalid_limit": "invalid_args",
    "bad-keep-n": "invalid_args", "invalid-args": "invalid_args",
    "window must be <int>h or <int>d": "invalid_args",
    "window too large (max 90d)": "invalid_args",
    "window too wide for hour granularity (max 7d)": "invalid_args",
    "granularity must be hour|day": "invalid_args",
    "limit must be int": "invalid_args", "limit must be > 0": "invalid_args",
    "before must be int": "invalid_args", "before must be > 0": "invalid_args",
    "anchor must be int": "invalid_args",
    "exclude must be comma-separated kinds": "invalid_args",
    # 403 forbidden
    "forbidden-origin": "forbidden", "forbidden_origin": "forbidden",
    "sender-not-allowed": "forbidden", "reserved_seat": "forbidden",
    "reserved_name": "forbidden",
    "reserved-name": "forbidden", "public-ns-protected": "forbidden",
    "human-user-protected": "forbidden", "not-allowed": "forbidden",
    "broadcast-required": "forbidden", "auth-disabled-write": "forbidden",
    "forbidden：跨 ns 无 broadcast": "forbidden",
    # 404 not_found
    "ns-unknown": "not_found", "unknown-route": "not_found",
    "invalid-token": "unauthorized", "token-revoked": "unauthorized",
    "login-failed": "unauthorized", "too-many-requests": "rate_limited",
    "seat_not_found": "not_found", "space_not_found": "not_found",
    "message-not-found": "not_found", "pending-gone": "not_found",
    "machine-unknown": "not_found", "unknown-machine": "not_found",
    "unknown-client": "not_found", "unknown-token": "not_found",
    "unknown-msg": "not_found", "admin-disabled": "not_found",
    # 422 semantic_conflict / 409 ambiguous_target
    "seat_exists": "semantic_conflict", "seat_online": "semantic_conflict",
    "seat_archived": "semantic_conflict", "seat_not_archived": "semantic_conflict",
    "machine-exists": "semantic_conflict", "ns-not-in-pool": "semantic_conflict",
    "already-exists": "semantic_conflict", "exists": "semantic_conflict",
    "same-mode": "semantic_conflict", "already-running": "semantic_conflict",
    "cannot-delete-online": "semantic_conflict", "ambiguous": "ambiguous_target",
    # 409 lease_conflict / 503 broker_unavailable / 500 internal_error
    "tokens-locked": "lease_conflict", "locked": "lease_conflict",
    "broker-disconnected": "broker_unavailable",
    "broker_disconnected": "broker_unavailable", "mqtt-disconnected": "broker_unavailable",
    "broker-unavailable": "broker_unavailable", "publish-failed": "broker_unavailable",
    "publish_failed": "broker_unavailable", "send-failed": "broker_unavailable",
    "internal-error": "internal_error", "tokens-corrupt": "internal_error",
    "corrupt": "internal_error", "store-error": "internal_error",
    "pending-record-failed": "internal_error", "pool-failed": "internal_error",
    "clear_retained_failed": "internal_error", "full": "semantic_conflict",
})


def legacy_error_to_code(raw: str, status: int) -> str:
    """旧字符串错误标识/状态码 → 14 权威码（`code ∈ V2_ERROR_CATALOG` 优先）。"""
    if raw in V2_ERROR_CATALOG:
        return raw
    if raw in _EXACT_LEGACY_CODE:
        return _EXACT_LEGACY_CODE[raw]
    s = raw.strip()
    if s.startswith("window ") or " must be " in s:
        return "invalid_args"
    by_status = {
        400: "invalid_args", 401: "unauthorized", 403: "forbidden", 404: "not_found",
        405: "bad_request", 406: "bad_request", 409: "semantic_conflict",
        411: "bad_request", 413: "payload_too_large", 415: "bad_request",
        422: "semantic_conflict", 429: "rate_limited", 502: "internal_error",
        503: "broker_unavailable",
    }
    if status in by_status:
        return by_status[status]
    return "internal_error" if status >= 500 else "invalid_args"


def is_error_envelope_exempt_path(path: str) -> bool:
    """契约 C.1 三类豁免 + `/mcp` 精确路径（与 is_mcp_path/is_wake_path 同定义）。"""
    return (path == "/api/health" or path == "/mcp" or path.startswith("/mcp/wake/")
            or path == "/oauth" or path.startswith("/oauth/")
            or path.startswith("/.well-known/oauth-"))


def normalize_json_error_payload(path: str, code: int, obj, extra_headers: dict | None):
    """纯函数：受管 `/api/*` 错误 `(code, obj, headers)` → v2 信封三元组。

    HTTP status 一律取 `V2_ERROR_CATALOG[v2_code]["http_status"]`，仅 D-8 传输位
    `405/406/411/415/502` 豁免保留原状态码；`hint` 恒非空、顶层无 `message` 双轨键。
    """
    if is_error_envelope_exempt_path(path):
        return code, obj, extra_headers
    is_err = code >= 400 or (isinstance(obj, dict) and obj.get("ok") is False
                             and "error" in obj)
    if not is_err:
        return code, obj, extra_headers
    headers = dict(extra_headers or {})
    obj_d = obj if isinstance(obj, dict) else {}
    raw_e = obj_d.get("error")
    details: dict = {}
    if isinstance(raw_e, dict):
        raw_c = str(raw_e.get("code") or "")
        v2_code = (raw_c if raw_c in V2_ERROR_CATALOG
                   else legacy_error_to_code(raw_c, code))
        msg = str(raw_e.get("message") or _DEFAULT_ERR_MSG[v2_code])
        h = raw_e.get("hint")
        hint = (h if isinstance(h, str) and h.strip()
                else _DEFAULT_HINTS.get(v2_code, _GENERIC_HINT))
        if isinstance(raw_e.get("details"), dict):
            details.update(raw_e["details"])
    else:
        raw_s = raw_e if isinstance(raw_e, str) else ""
        v2_code = legacy_error_to_code(raw_s, code)
        explicit_msg = obj_d.get("message")
        if isinstance(explicit_msg, str) and explicit_msg.strip():
            msg = explicit_msg.strip()
        elif raw_s and (" " in raw_s.strip() or len(raw_s) > 28 or "：" in raw_s):
            msg = raw_s
        else:
            msg = _DEFAULT_ERR_MSG[v2_code]
        if raw_s and raw_s != v2_code:
            details["legacy_error"] = raw_s
        h = obj_d.get("hint")
        hint = (h if isinstance(h, str) and h.strip()
                else _DEFAULT_HINTS.get(v2_code, _GENERIC_HINT))
    if isinstance(obj_d.get("details"), dict):
        for dk, dv in obj_d["details"].items():
            if str(dk).lower() not in _SENSITIVE_DETAIL_KEYS:
                details[dk] = dv
    for k, v in obj_d.items():
        if k in ("ok", "error", "message", "hint", "details"):
            continue
        if k.lower() in _SENSITIVE_DETAIL_KEYS:
            continue
        details[k] = v
    details = {k: v for k, v in details.items()
               if str(k).lower() not in _SENSITIVE_DETAIL_KEYS}
    if details:
        try:
            dumps(details)
        except (TypeError, ValueError):
            details = {}
    env = make_error_envelope(
        v2_code, msg, hint=hint, details=(details or None))
    if code in (405, 406, 411, 415):
        out_code = code
        env = make_error_envelope(
            "bad_request", msg, hint=hint, details=(details or None))
    elif code == 502:
        out_code = 502
        env = make_error_envelope(
            "internal_error", msg, hint=hint, details=(details or None))
    elif v2_code == "semantic_conflict" and details.get("reason") == "name_conflict":
        out_code = 409
    else:
        out_code = int(V2_ERROR_CATALOG[v2_code]["http_status"])
    if out_code == 429 and not any(k.lower() == "retry-after" for k in headers):
        headers["Retry-After"] = "1"
    return out_code, env, (headers or None)


def _first_of(dct: dict, *keys: str):
    """sample detail 双键安全选值（批14 T5 P2-1，exp 代审 eeca8158）：
    新键优先；None 视为缺失不吞（JSON null≠0，`or 0` 会把 null 吞成 0
    跳过旧键回落）；全缺时兜 0。"""
    for k in keys:
        v = dct.get(k)
        if v is not None:
            return v
    return 0



class HttpPagesMixin:
    """指标/静态页段（HttpBase 的 pages mixin）。"""

    def _metrics(self, qs) -> None:
        gw = self.gw
        window = qs.get("window", ["24h"])[0]
        # R4（v0.2.1）：window 参数化升级——正则 ^(\d+)([hd])$（1d=24h 别名）。
        # 话术保持含 "window must be"（修复批 #4 断言 key 兼容，matrix/smoke 不破）。
        m = re.fullmatch(r"(\d+)([hd])", window)
        if not m:
            return self._json(400, {"error": "window must be <int>h or <int>d"})
        n, unit = int(m.group(1)), m.group(2)
        if n <= 0:
            return self._json(400, {"error": "window must be <int>h or <int>d"})
        hours = n * 24 if unit == "d" else n
        # exp 互审 P1（ab7c6e2c）：day 窗口无上限可被超大 window 打崩——
        # 1000000000d 在 timedelta 处 OverflowError 炸穿 #4 守卫契约（空回复
        # 而非 400 JSON），100000d 返回 10 万桶 3.6MB。统一上限 90d（2160h）：
        # UI 最大窗口 30d 留 3 倍余量，且上限检查在 timedelta 之前，溢出不可达。
        if hours > 24 * 90:
            return self._json(400, {"error": "window too large (max 90d)"})
        # R4：granularity=auto|hour|day（缺省 auto）。auto：1d/24h 及以内→hour，
        # 更宽→day（主裁终裁 ②：7d+hour ✓ 168 桶；30d+hour ✗ 400 显式失败）。
        gran = qs.get("granularity", ["auto"])[0]
        if gran not in ("auto", "hour", "day"):
            return self._json(400, {"error": "granularity must be hour|day"})
        if gran == "auto":
            gran = "hour" if hours <= 24 else "day"
        # 主裁终裁 ②：1d/24h+hour ✓、7d+hour ✓（168 桶）、30d+hour ✗400 显式失败
        if gran == "hour" and hours > 168:
            return self._json(400, {"error": "window too wide for hour granularity (max 7d)"})
        from datetime import datetime, timedelta, timezone
        now_dt = datetime.now(timezone.utc).astimezone()
        since = (now_dt - timedelta(hours=hours)).isoformat(timespec="seconds")
        # R4：聚合下推到 SQL GROUP BY substr（替代 Python 逐行分桶）；
        # received_at 恒为 now_iso() 本地 ISO 定宽格式（common.py:39），
        # substr(ts,1,13)/(1,10) 与 Python 切片键逐字节一致。
        buckets: dict[str, int] = {}
        for k, c in gw.archive.msg_buckets(since, gran):
            buckets[k] = c
        # A-3（v0.3.8 批 3）：按 (时间桶, ns) 平表——堆叠柱/多线分色消费。
        # 旧 buckets 字段原样保留（兼容零风险）。SQL 已 ORDER BY 1,2，
        # Python 端再排一次把「t 升序、同 t 内 ns 升序」钉进契约。
        rows_by_ns = gw.archive.msg_buckets_by_ns(since, gran)
        buckets_by_ns = [{"t": t, "ns": ns, "messages": c}
                         for t, ns, c in sorted(rows_by_ns,
                                                key=lambda r: (r[0], r[1]))]
        # R4：零填充——窗口起点（按粒度向下取整）到当前桶逐桶补 0，前端
        # 柱/曲线不再猜缺桶。键格式与 msg_buckets 切片输出严格一致
        # （strftime 不带时区后缀——isoformat 会多出 +08:00，两种键型分裂是坑）。
        if gran == "hour":
            keyfmt, step = "%Y-%m-%dT%H:00:00", timedelta(hours=1)
            trim = dict(minute=0, second=0, microsecond=0)
        else:
            keyfmt, step = "%Y-%m-%d", timedelta(days=1)
            trim = dict(hour=0, minute=0, second=0, microsecond=0)
        first_dt = (now_dt - timedelta(hours=hours)).replace(**trim)
        last_dt = now_dt.replace(**trim)
        cursor = first_dt
        while cursor <= last_dt:
            buckets.setdefault(cursor.strftime(keyfmt), 0)
            cursor = cursor + step
        # R4 口径（主裁终裁）：online_rate=当前在线率（窗口末端）——取每 ns
        # 最新一条 sample，窗口起点仅作兜底过滤；文案字段 online_rate_meaning
        # 供前端标注（前端 zcode-exp 消费）。**语义=通用口径**（人裁轮4
        # 「席位通用处理」§4.4 D-10）：全部 card 席位同权（residual 墓碑除外）。
        # 批8 R-2：活跃集过滤——ghost ns（如已删 space 的历史 sample）不得
        # 出现在在线率键里。active 口径与 sample() 写入口（:1570）同源：
        # gw._known_ns | set(gw.pool)（hidden 已在 enumerate_ns 前置过滤），
        # 仅计算侧过滤，历史 sample 行不删（bucket/审计源，prune 100d 收走）。
        # 批14 R-6：sample detail 新键 online_seats/total_seats；旧格式行
        # （online_ai/total_ai，批10 AI 口径）由**服务端回落**逐键读取——
        # 前端不感知双轨，窗口末端最新行 60s 内即新格式、旧行随 100d prune
        # 自老化。AI/全席双轨契约（批10 R-1 D-4 A 案）随之退役。
        rate: dict[str, float] = {}
        active = gw._known_ns | set(gw.pool)
        purged = set(getattr(gw, "_purged_ns", set()) or ())
        if purged:
            active = {ns for ns in active if ns not in purged}
        canon_cache: dict[str, str] = {}

        def _canon_ns(val: str) -> str:
            if val in canon_cache:
                return canon_cache[val]
            out = val
            if hasattr(gw.archive, "resolve_space"):
                try:
                    res = gw.archive.resolve_space(val, prefer_id=True)
                    if isinstance(res, dict) and res.get("space_id"):
                        out = str(res["space_id"])
                except Exception:
                    out = val
            canon_cache[val] = out
            return out

        seat_states: dict[str, tuple[int, int]] | None = None
        removal_at: dict[str, str] = {}
        if hasattr(gw.archive, "card_seat_state_counts"):
            try:
                from webui_pool import GATEWAY_ID as _GW_ID
            except Exception:
                _GW_ID = "webui-gateway"
            raw_states = gw.archive.card_seat_state_counts(
                public_ns=getattr(gw, "public_ns", "public"),
                gateway_id=_GW_ID)
            seat_states = {}
            for k, (act_n, arc_n) in raw_states.items():
                ck = _canon_ns(k)
                pa, pr = seat_states.get(ck, (0, 0))
                seat_states[ck] = (pa + act_n, pr + arc_n)
            if hasattr(gw.archive, "latest_seat_removal_at"):
                for k, ts in gw.archive.latest_seat_removal_at(since).items():
                    ck = _canon_ns(k)
                    prev_ts = removal_at.get(ck)
                    if prev_ts is None or ts > prev_ts:
                        removal_at[ck] = ts
        for row in gw.archive.latest_samples_since(since):
            ns = row["ns"]
            if ns not in active:
                continue
            if seat_states is not None:
                cns = _canon_ns(ns)
                act_n, arc_n = seat_states.get(cns, (0, 0))
                rem_ts = removal_at.get(cns)
                if act_n == 0 and (arc_n > 0 or (rem_ts is not None and rem_ts >= row["at"])):
                    rate[ns] = 0.0
                    continue
            try:
                d = json.loads(row["detail"])
            except ValueError:
                continue
            total = _first_of(d, "total_seats", "total_ai")
            online = _first_of(d, "online_seats", "online_ai")
            rate[ns] = round(online / total, 3) if total else 0.0
        agg = gw.archive.msg_count_since(since)
        return self._json(200, {
            "window": window,
            "window_echo": window,       # R4 接缝契约：原样回显
            "granularity": gran,
            "online_rate_meaning": "当前在线率（窗口末端最新 sample）",
            "buckets": [{"t": k, "messages": v} for k, v in sorted(buckets.items())],
            "buckets_by_ns": buckets_by_ns,
            "by_ns": agg["by_ns"], "by_seat": agg["by_seat"],
            "online_rate": rate})
    def _static(self, path: str) -> None:
        root = Path(self.gw.args.assets)
        rel = "index.html" if path in ("/", "") else path.lstrip("/")
        target = (root / rel).resolve()
        # is_relative_to：语义化且免疫 Windows 大小写漂移（coord 审查建议-1）
        root_r = root.resolve()
        if target != root_r and not target.is_relative_to(root_r) \
                or not target.is_file():
            return self._text(404, "not found", "text/plain; charset=utf-8")
        ctype = {".html": "text/html; charset=utf-8",
                 ".css": "text/css; charset=utf-8",
                 ".js": "text/javascript; charset=utf-8",
                 ".svg": "image/svg+xml", ".png": "image/png",
                 ".ico": "image/x-icon"}.get(target.suffix, "application/octet-stream")
        # P1-1（exp 5bcbea8d）：二进制后缀 read_bytes，防 UnicodeDecodeError→500
        if target.suffix in (".png", ".ico") or ctype == "application/octet-stream":
            body = target.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            # v1.0.1：静态资源同样 no-cache（图片也可能被升版替换）
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(body)
            return
        self._text(200, target.read_text(encoding="utf-8"), ctype)
