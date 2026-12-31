"""批 64 T1：Wake 专用 IN-02 4+1 错误信封（不走上层 14 码 mapper）。

冻结口径见 spec §T1：`error` 恒含 `code/message/retryable/hint` 四键，仅允许
可选第 5 键 `details`；Wake 细码保持 `too_many_streams`/`message_not_found`/
`unknown_lease` 等原码，禁止折叠进 `v2_contract.V2_ERROR_CODES`。
"""
from __future__ import annotations
import re

_SECRET_64_RE = re.compile(r"[0-9a-fA-F]{64}")
_BAD_DETAIL_KEYS = frozenset({"token", "authorization", "bearer", "password", "secret",
                              "csrf", "csrf_token", "hmac", "key", "secret_key"})


def _scrub(value):
    if isinstance(value, str):
        return _SECRET_64_RE.sub("[REDACTED]", value)
    if isinstance(value, dict):
        return {k: _scrub(v) for k, v in value.items()
                if str(k).lower() not in _BAD_DETAIL_KEYS}
    if isinstance(value, list):
        return [_scrub(v) for v in value]
    return value


LEASE_CONFLICT_HINT = "请先停止旧 agentd/释放旧租约，或传 force=true 显式接管"

# code -> (http_status, retryable, default_message)
_WAKE_ERRORS: dict[str, tuple[int, bool, str]] = {
    "bad_json": (400, False, "请求体不是合法 JSON 对象"),
    "bad_version": (400, False, "请求协议版本不受支持"),
    "bad_seats": (400, False, "seats 参数非法"),
    "bad_lease_id": (400, False, "lease_id 格式非法"),
    "bad_caps": (400, False, "caps 参数非法"),
    "bad_machine": (400, False, "machine 参数非法"),
    "bad_seat": (400, False, "seat 参数非法"),
    "bad_msg_id": (400, False, "msg_id 格式非法"),
    "bad_kind": (400, False, "kind 参数非法"),
    "bad_delivery": (400, False, "delivery 参数非法"),
    "bad_since": (400, False, "since 参数非法"),
    "bad_limit": (400, False, "limit 参数非法"),
    "bad_cursor": (400, False, "cursor 参数非法"),
    "unauthorized": (401, False, "鉴权失败"),
    "forbidden_origin": (403, False, "Origin 不被允许"),
    "reserved_seat": (403, False, "保留席位不可申请租约"),
    "hidden_namespace": (403, False, "命名空间已隐藏"),
    "seat_archived": (403, False, "席位已归档"),
    "seat_not_in_lease": (403, False, "席位不在当前租约内"),
    "seat_not_active": (403, False, "席位当前非活跃态"),
    "lease_forbidden": (403, True, "租约凭据不匹配，需清理后重连"),
    "unknown_seat": (404, False, "席位不存在"),
    "not_found": (404, False, "资源不存在"),
    "lease_offline": (404, True, "租约已离线，请重新建立租约"),
    "unknown_lease": (404, True, "租约不存在或已失效"),
    "message_not_found": (404, False, "消息已过期或不存在"),
    "method_not_allowed": (405, False, "HTTP 方法不允许"),
    "lease_conflict": (409, True, "租约被其他持有方占用"),
    "payload_too_large": (413, False, "请求体超过上限"),
    "rate_limited": (429, True, "请求过于频繁，请稍后重试"),
    "too_many_streams": (429, True, "并发唤醒流达到上限"),
    "broker_unavailable": (503, True, "MQTT broker 暂不可用"),
    "wake_unavailable": (503, True, "Wake 服务暂不可用"),
}

_WAKE_HINTS = {
    "lease_conflict": LEASE_CONFLICT_HINT,
    "too_many_streams": "请释放旧 SSE 连接或按 Retry-After 退避后重试",
    "rate_limited": "请按 Retry-After 退避后重试",
    "message_not_found": "清理本地待确认项并保留当前租约",
    "unknown_lease": "请重新获取租约",
    "lease_forbidden": "请丢弃旧租约凭据并按退避重建",
    "unknown_seat": "请检查席位是否已登记",
    "forbidden_origin": "请使用受信 WebUI Origin 或移除 Origin 头",
    "method_not_allowed": "请改用允许的 HTTP 方法",
}


def wake_status(code: str) -> int:
    return _WAKE_ERRORS.get(str(code), (500, True, "Wake 内部错误"))[0]


def wake_retryable(code: str) -> bool:
    return bool(_WAKE_ERRORS.get(str(code), (500, True, "Wake 内部错误"))[1])


def wake_message(code: str) -> str:
    return _WAKE_ERRORS.get(str(code), (500, True, "Wake 内部错误"))[2]


def wake_hint(code: str) -> str:
    return _WAKE_HINTS.get(str(code), "")


def clean_details(fields: dict | None) -> dict | None:
    """把旧 `_bad(..., fields=...)` 顶层字段收进 `details`，剔除保留键。"""
    if not isinstance(fields, dict):
        return None
    out = {k: _scrub(v) for k, v in fields.items()
           if k not in ("ok", "error", "hint")
           and str(k).lower() not in _BAD_DETAIL_KEYS}
    return out or None


def envelope(code: str, *, message: str | None = None, hint: str | None = None,
             details: dict | None = None, retry_after_ms: int | None = None) -> dict:
    """构造 Wake 4+1 信封；`details` 可合并 `retry_after_ms`，绝不改码。"""
    code = str(code or "not_found")
    msg = _scrub(str(message) if isinstance(message, str) and message else wake_message(code))
    h = _scrub(hint if isinstance(hint, str) else wake_hint(code))
    det = _scrub(dict(details)) if isinstance(details, dict) else {}
    det.pop("ok", None)
    det.pop("error", None)
    det.pop("hint", None)
    if retry_after_ms is not None:
        try:
            det["retry_after_ms"] = max(0, int(retry_after_ms))
        except (TypeError, ValueError):
            pass
    err: dict = {"code": code, "message": msg,
                 "retryable": wake_retryable(code), "hint": h}
    if det:
        err["details"] = det
    return {"ok": False, "error": err}


def bad_payload(code: str, *, fields: dict | None = None,
                hint: str | None = None, retry_after_ms: int | None = None) -> dict:
    """HTTP 出口快捷构造：兼容旧 `_bad(fields=...)`，并把 hint 提升到 error.hint。"""
    hint_val = hint if isinstance(hint, str) else (
        fields.get("hint") if isinstance(fields, dict) and isinstance(fields.get("hint"), str)
        else None)
    return envelope(code, hint=hint_val, details=clean_details(fields),
                    retry_after_ms=retry_after_ms)
