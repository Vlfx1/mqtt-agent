"""批 63 T2：联邦路由头、HMAC-SHA256 完整性与入站防环/降权安全核。

契约（spec §3.0.4 / IN-07 / IN-08）：
  · 内层不可变业务信封：canonical JSON（除 `sig` 外全部顶层键）HMAC-SHA256，
    支持 `kid` 双钥轮换/撤销，并校验 `kid` 被授权签署 `expected_origin`；
  · 外层路由头：MQTT5 单一 `UserProperty mqtt-agent-route` / WSS/HTTPS 顶层 `route`；
    重复同名属性、重复 JSON 键、缺字段/坏类型一律 fail-closed；
  · 入站严格 7 步序：联邦已启 → 路由头合法 → origin 一致 → 克隆冲突 →
    hops<=max_hops → seen 防环 → HMAC + kid/桥身份授权映射；
  · 跨联邦群消息：`mention_all` 原字节不动，本地策略强制 false、不扫正文 @all、
    仅全限定 `<local_instance>:<ns>/<seat>` 精确匹配 + `(origin,room_key)` 令牌桶。

本模块只做纯安全计算，不触网、不写业务表、不打印原始载荷/密钥。
"""
from __future__ import annotations

import hmac
import hashlib
import json
import re
import threading
import time
from collections import OrderedDict
from collections.abc import Mapping
from typing import Any

from v2_addressing import (
    AddressError, format_address, parse_address, validate_instance_id,
    validate_federation_hop, validate_ns, validate_room,
)

ROUTE_PROPERTY_KEY = "mqtt-agent-route"
ROUTE_KEYS = ("origin_instance", "hops", "max_hops", "seen_instances",
              "origin_arrival_ms")
_ROUTE_KEY_SET = frozenset(ROUTE_KEYS)
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_MSG_ID_RE = re.compile(r"^[0-9a-f]{32}$")


class FederationCryptoError(ValueError):
    """联邦路由/HMAC/入站校验失败（`code` 供桥/调用方写脱敏审计）。"""

    def __init__(self, code: str, message: str, *, hint: str = ""):
        super().__init__(message)
        self.code = str(code)
        self.message = str(message)
        self.hint = str(hint)


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def canonical_json_bytes(obj: Any) -> bytes:
    """契约冻结 canonical JSON：UTF-8 / sort_keys / 无多余空白。"""
    return json.dumps(obj, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":")).encode("utf-8")


def _pairs_no_dup(pairs: list[tuple[str, Any]]) -> dict:
    out: dict = {}
    for key, value in pairs:
        if key in out:
            raise FederationCryptoError(
                "route_duplicate_key", f"JSON 重复键：{key!r}",
                hint="路由头/信封禁止重复 JSON 键")
        out[key] = value
    return out


def loads_no_duplicate_keys(raw: str | bytes, *, label: str = "route") -> Any:
    """严格 JSON 解析：任意层重复键 fail-closed（防解析器取首/取末歧义）。"""
    try:
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        return json.loads(text, object_pairs_hook=_pairs_no_dup)
    except FederationCryptoError:
        raise
    except Exception as exc:  # noqa: BLE001 — 错误只报类型/标签，不回显原始载荷
        raise FederationCryptoError(
            f"{label}_invalid", f"{label} 不是合法 UTF-8 JSON（{type(exc).__name__}）",
            hint="请检查紧凑 JSON 与编码") from exc


def sign_inner_payload(inner: dict, *, secret: bytes, kid: str) -> dict:
    """返回带 `sig_alg/kid/sig` 的内层副本；签名覆盖除 `sig` 外全部顶层键。"""
    if not isinstance(inner, dict):
        raise FederationCryptoError("invalid_payload", "inner 必须是 JSON 对象")
    if not isinstance(secret, (bytes, bytearray)) or not bytes(secret):
        raise FederationCryptoError("invalid_secret", "签名密钥必须是非空 bytes")
    if not isinstance(kid, str) or not kid:
        raise FederationCryptoError("invalid_kid", "kid 必须是非空字符串")
    out = dict(inner)
    out.pop("sig", None)
    out["sig_alg"] = "hmac-sha256"
    out["kid"] = kid
    sig = hmac.new(bytes(secret), canonical_json_bytes(out), hashlib.sha256).hexdigest()
    out["sig"] = sig
    return out


def verify_inner_payload(inner: dict, *, keys_by_kid: dict[str, tuple[bytes, set[str]]],
                         expected_origin: str) -> None:
    """常量时间验签 + `kid` 授权 origin 校验；失败抛 `FederationCryptoError`。"""
    if not isinstance(inner, dict):
        raise FederationCryptoError("invalid_payload", "inner 必须是 JSON 对象")
    try:
        origin = validate_instance_id(expected_origin)
    except AddressError as exc:
        raise FederationCryptoError("invalid_origin", exc.message) from exc
    if "origin_instance" in inner and inner.get("origin_instance") != origin:
        raise FederationCryptoError("origin_mismatch", "内层 origin_instance 与 expected_origin 不一致")
    from_instance = inner.get("from_instance")
    if from_instance is not None and from_instance != origin:
        raise FederationCryptoError("origin_mismatch", "内层 from_instance 与 origin 不一致")
    from_obj = inner.get("from")
    if isinstance(from_obj, dict) and from_obj.get("instance") not in (None, origin):
        raise FederationCryptoError("origin_mismatch", "内层 from.instance 与 origin 不一致")
    if inner.get("sig_alg") != "hmac-sha256":
        raise FederationCryptoError("invalid_sig_alg", "仅支持 sig_alg=hmac-sha256")
    kid = inner.get("kid")
    sig = inner.get("sig")
    if not isinstance(kid, str) or not kid:
        raise FederationCryptoError("invalid_kid", "内层缺少合法 kid")
    if not isinstance(sig, str) or not _HEX64_RE.fullmatch(sig):
        raise FederationCryptoError("invalid_signature", "sig 必须为 64 位小写 hex")
    entry = keys_by_kid.get(kid) if isinstance(keys_by_kid, Mapping) else None
    if entry is None:
        raise FederationCryptoError("unknown_kid", f"未知或已撤销 kid：{kid!r}")
    try:
        secret, origins = entry
    except (TypeError, ValueError) as exc:
        raise FederationCryptoError("unknown_kid", f"kid {kid!r} 密钥项形状非法") from exc
    if not isinstance(secret, (bytes, bytearray)) or not bytes(secret):
        raise FederationCryptoError("unknown_kid", f"kid {kid!r} 密钥为空")
    if isinstance(origins, str) or not isinstance(origins, (set, frozenset, list, tuple)):
        raise FederationCryptoError("unknown_kid", f"kid {kid!r} origins 形状非法")
    if origin not in origins:
        raise FederationCryptoError(
            "kid_not_authorized", f"kid {kid!r} 未被授权签署 origin={origin!r}",
            hint="kid→origin_instance 白名单拒绝")
    body = dict(inner)
    body.pop("sig", None)
    want = hmac.new(bytes(secret), canonical_json_bytes(body), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(want, sig):
        raise FederationCryptoError("invalid_signature", "内层 HMAC-SHA256 验签失败")


def _normalize_route(route: Any) -> dict:
    if not isinstance(route, dict):
        raise FederationCryptoError("route_invalid", "路由头必须是 JSON 对象")
    missing = [k for k in ROUTE_KEYS if k not in route]
    if missing:
        raise FederationCryptoError("route_missing_field", f"路由头缺字段：{missing}")
    extra = sorted(set(route) - _ROUTE_KEY_SET)
    if extra:
        raise FederationCryptoError("route_unknown_field", f"路由头含未知字段：{extra}")
    try:
        origin = validate_instance_id(route["origin_instance"])
    except AddressError as exc:
        raise FederationCryptoError("route_invalid", exc.message) from exc
    hops, max_hops = route["hops"], route["max_hops"]
    if not _is_int(hops) or hops < 0:
        raise FederationCryptoError("route_invalid", "hops 必须是非负整数（非 bool）")
    if not _is_int(max_hops) or max_hops < 0:
        raise FederationCryptoError("route_invalid", "max_hops 必须是非负整数（非 bool）")
    seen_raw = route["seen_instances"]
    if isinstance(seen_raw, (str, bytes)) or not isinstance(seen_raw, list):
        raise FederationCryptoError("route_invalid", "seen_instances 必须是 instance_id 数组")
    seen: list[str] = []
    for item in seen_raw:
        try:
            seen.append(validate_instance_id(item))
        except AddressError as exc:
            raise FederationCryptoError("route_invalid", f"seen_instances 非法：{exc.message}") from exc
    arrival = route["origin_arrival_ms"]
    if not _is_int(arrival) or arrival < 0:
        raise FederationCryptoError("route_invalid", "origin_arrival_ms 必须是非负整数（非 bool）")
    return {"origin_instance": origin, "hops": hops, "max_hops": max_hops,
            "seen_instances": seen, "origin_arrival_ms": arrival}


def encode_route_header(route: dict) -> str:
    """紧凑 UTF-8 JSON 路由头（唯一字段顺序，无空格）。"""
    norm = _normalize_route(route)
    return json.dumps(norm, ensure_ascii=False, separators=(",", ":"))


def _extract_user_properties(props_or_env: Any) -> list[tuple[str, Any]]:
    obj = props_or_env
    if not isinstance(obj, dict) and getattr(obj, "UserProperty", None) is None:
        nested = getattr(obj, "properties", None)
        if nested is not None:
            obj = nested
    if obj is None:
        return []
    if isinstance(obj, dict):
        up = obj.get("UserProperty", obj.get("user_property"))
        if up is None:
            return []
        if isinstance(up, dict):
            return list(up.items())
        if isinstance(up, (list, tuple)):
            return [(str(x[0]), x[1]) for x in up if isinstance(x, (list, tuple)) and len(x) == 2]
        return []
    up = getattr(obj, "UserProperty", None)
    if up is None:
        return []
    if isinstance(up, dict):
        return list(up.items())
    if isinstance(up, (list, tuple)):
        return [(str(x[0]), x[1]) for x in up if isinstance(x, (list, tuple)) and len(x) == 2]
    return []


def decode_route_header(props_or_env: Any, *, transport: str) -> dict:
    """按载体解析并校验路由头；MQTT5 重复 `mqtt-agent-route`/重复 JSON 键 fail-closed。"""
    mode = str(transport or "").strip().lower()
    if mode in ("mqtt5", "mqtt", "mqttv5", "userproperty", "user_property"):
        pairs = _extract_user_properties(props_or_env)
        hits = [v for k, v in pairs if k == ROUTE_PROPERTY_KEY]
        if not hits:
            raise FederationCryptoError(
                "route_missing", "MQTT5 PUBLISH 缺少 mqtt-agent-route 属性",
                hint="跨域 v2 入站必须携带唯一路由头；绝不默认 hops=0")
        if len(hits) > 1:
            raise FederationCryptoError(
                "route_duplicate", "MQTT5 PUBLISH 含多个 mqtt-agent-route 同名属性",
                hint="重复 UserProperty 禁止 append，必须覆盖重写唯一项")
        raw = hits[0]
        if not isinstance(raw, str):
            raise FederationCryptoError("route_invalid", "mqtt-agent-route 属性值必须是字符串")
        parsed = loads_no_duplicate_keys(raw, label="route")
        return _normalize_route(parsed)
    if mode in ("wss", "https", "http", "relay", "envelope", "tls"):
        if isinstance(props_or_env, str):
            parsed = loads_no_duplicate_keys(props_or_env, label="route")
            if isinstance(parsed, dict) and "route" in parsed and len(parsed) == 1:
                return _normalize_route(parsed["route"])
            return _normalize_route(parsed)
        if isinstance(props_or_env, dict):
            if "route" not in props_or_env:
                raise FederationCryptoError("route_missing", "HTTPS/WSS 信封缺少顶层 route")
            raw_route = props_or_env["route"]
            if isinstance(raw_route, str):
                return _normalize_route(loads_no_duplicate_keys(raw_route, label="route"))
            return _normalize_route(raw_route)
        raw_route = getattr(props_or_env, "route", None)
        if raw_route is None:
            raise FederationCryptoError("route_missing", "HTTPS/WSS 信封缺少顶层 route")
        return _normalize_route(raw_route)
    raise FederationCryptoError("route_invalid", f"未知 route transport：{transport!r}")


def new_route_header(origin_instance: str, *, max_hops: int = 4,
                     origin_arrival_ms: int | None = None) -> dict:
    """origin 首发路由头（hops=0 / seen=[]）。"""
    try:
        origin = validate_instance_id(origin_instance)
    except AddressError as exc:
        raise FederationCryptoError("route_invalid", exc.message) from exc
    if not _is_int(max_hops) or max_hops < 0:
        raise FederationCryptoError("route_invalid", "max_hops 必须是非负整数")
    arrival = int(time.time() * 1000) if origin_arrival_ms is None else origin_arrival_ms
    return _normalize_route({"origin_instance": origin, "hops": 0,
                             "max_hops": max_hops, "seen_instances": [],
                             "origin_arrival_ms": arrival})


def advance_route_header(route: dict, current_instance: str) -> dict:
    """转发前推进：hops+1、seen+[self]，内层字节不在此处改动。"""
    norm = _normalize_route(route)
    try:
        cur = validate_instance_id(current_instance)
    except AddressError as exc:
        raise FederationCryptoError("route_invalid", exc.message) from exc
    if norm["hops"] + 1 > norm["max_hops"]:
        raise FederationCryptoError("hop_limit", "转发后跳数超过 max_hops")
    if cur in norm["seen_instances"]:
        raise FederationCryptoError("loop_detected", "当前实例已在 seen_instances 中")
    return _normalize_route({
        "origin_instance": norm["origin_instance"],
        "hops": norm["hops"] + 1,
        "max_hops": norm["max_hops"],
        "seen_instances": norm["seen_instances"] + [cur],
        "origin_arrival_ms": norm["origin_arrival_ms"],
    })


def _reject(reason: str, detail: str = "") -> dict:
    """统一拒收结果（不含原始载荷/密钥；调用方据此写脱敏审计）。"""
    return {"ok": False, "rejected": True, "reason": reason,
            "detail": str(detail)[:240]}


def _parse_inner(raw_inner_bytes: bytes) -> dict:
    if not isinstance(raw_inner_bytes, (bytes, bytearray)):
        raise FederationCryptoError("invalid_payload", "内层载荷必须是原始 bytes")
    try:
        obj = loads_no_duplicate_keys(bytes(raw_inner_bytes), label="inner")
    except FederationCryptoError as exc:
        raise FederationCryptoError("invalid_payload", exc.message) from exc
    if not isinstance(obj, dict):
        raise FederationCryptoError("invalid_payload", "内层载荷必须是 JSON 对象")
    origin = obj.get("origin_instance")
    try:
        validate_instance_id(origin)
    except AddressError as exc:
        raise FederationCryptoError("origin_mismatch", f"内层 origin_instance 非法：{exc.message}") from exc
    if "v" in obj and obj.get("v") != 2:
        raise FederationCryptoError("unsupported_version", "内层 v 必须为 2")
    if "id" in obj and (not isinstance(obj["id"], str) or not _MSG_ID_RE.fullmatch(obj["id"])):
        raise FederationCryptoError("invalid_payload", "内层 id 必须为 32 位小写 hex")
    return obj


def validate_inbound_federated(raw_inner_bytes: bytes, route: dict, *,
                               cfg: Any, bridge_principal: str) -> dict:
    """严格 7 步入站校验；成功返回 `{ok:True, inner, route, ...}`，失败返回拒收原因。

    失败绝不抛到调用方、绝不回发报错私信；调用方负责静默丢弃 + 脱敏审计。
    """
    if cfg is None or not bool(getattr(cfg, "enabled", False)):
        return _reject("federation_disabled", "联邦未启用")
    try:
        norm_route = _normalize_route(route)
    except FederationCryptoError as exc:
        return _reject(exc.code, exc.message)
    try:
        inner = _parse_inner(raw_inner_bytes)
    except FederationCryptoError as exc:
        return _reject(exc.code, exc.message)
    origin = inner["origin_instance"]
    if norm_route["origin_instance"] != origin:
        return _reject("origin_mismatch", "外层路由 origin_instance 与内层不一致")
    local_iid = str(getattr(cfg, "instance_id", "") or "")
    if origin == local_iid:
        return _reject("clone_conflict",
                       "外层/内层 origin_instance 等于本实例，但来自外部桥/非授权源")
    hard_max = int(getattr(cfg, "max_hops", norm_route["max_hops"]) or 0)
    limit = min(norm_route["max_hops"], hard_max)
    if norm_route["hops"] > limit:
        return _reject("hop_limit",
                       f"hops={norm_route['hops']} 超过 max_hops={limit}")
    try:
        validate_federation_hop(norm_route["hops"], limit,
                                norm_route["seen_instances"], local_iid)
    except AddressError as exc:
        code = "loop_detected" if "环" in str(exc) else "route_invalid"
        return _reject(code, exc.message)
    try:
        verify_inner_payload(inner, keys_by_kid=getattr(cfg, "keys_by_kid", {}) or {},
                             expected_origin=origin)
    except FederationCryptoError as exc:
        return _reject(exc.code, exc.message)
    principal = bridge_principal if isinstance(bridge_principal, str) else ""
    if not principal:
        return _reject("bridge_principal_denied", "缺少桥身份 principal")
    if not callable(getattr(cfg, "principal_allows", None)) or not cfg.principal_allows(principal, origin):
        return _reject("bridge_principal_denied",
                       f"桥身份 {principal!r} 未被授权代表 origin={origin!r}")
    return {"ok": True, "inner": inner, "route": norm_route,
            "origin_instance": origin, "kid": inner.get("kid"),
            "bridge_principal": principal}


class FederatedMentionLimiter:
    """`(origin_instance, room_key)` 令牌桶（跨联邦群唤醒防风暴）。"""

    def __init__(self, capacity: float = 10.0, refill_per_s: float = 1.0, *,
                 clock=None, burst: float | None = None, refill: float | None = None,
                 max_buckets: int = 4096, ttl_s: float = 3600.0):
        if burst is not None:
            capacity = burst
        if refill is not None:
            refill_per_s = refill
        self.capacity = max(0.0, float(capacity))
        self.refill_per_s = max(0.0, float(refill_per_s))
        self._clock = clock or time.monotonic
        self._lock = threading.Lock()
        self.max_buckets = max(1, int(max_buckets))
        self.ttl_s = max(0.0, float(ttl_s))
        self._buckets: OrderedDict[tuple[str, str], tuple[float, float]] = OrderedDict()

    def allow(self, origin_instance: str, room_key: str, *, cost: float = 1.0) -> bool:
        key = (str(origin_instance), str(room_key))
        now = float(self._clock())
        cost = max(0.0, float(cost))
        with self._lock:
            while self._buckets:
                oldest_key = next(iter(self._buckets))
                if self.ttl_s > 0 and now - self._buckets[oldest_key][1] > self.ttl_s:
                    self._buckets.popitem(last=False)
                else:
                    break
            entry = self._buckets.get(key)
            if entry is None:
                while len(self._buckets) >= self.max_buckets:
                    self._buckets.popitem(last=False)
                tokens, last = self.capacity, now
            else:
                self._buckets.pop(key)
                tokens, last = entry
            elapsed = max(0.0, now - last)
            tokens = min(self.capacity, tokens + elapsed * self.refill_per_s)
            ok = tokens >= cost
            tokens = tokens - cost if ok else tokens
            self._buckets[key] = (tokens, now)
            return ok

    def check(self, origin_instance: str, room_key: str) -> bool:
        return self.allow(origin_instance, room_key)

    def reset(self) -> None:
        with self._lock:
            self._buckets.clear()


def _room_key_of(inner: dict) -> str:
    raw = inner.get("room_key")
    origin = str(inner.get("origin_instance") or "")
    ns = str(inner.get("ns") or inner.get("from_ns") or "")
    room = str(inner.get("room") or "default")
    if isinstance(raw, str) and raw:
        home, sep, rest = raw.partition(":")
        rns, sep2, rroom = rest.rpartition("/")
        if sep and sep2 and rns == ns and rroom == room:
            try:
                validate_instance_id(home)
                validate_ns(rns)
                validate_room(rroom)
                return raw
            except AddressError:
                pass
    return f"{origin}:{ns}/{room}"


_DEFAULT_MENTION_LIMITER = None


def apply_federated_group_policy_detail(inner: dict, *, local_instance_id: str,
                                        limiter: FederatedMentionLimiter | None = None
                                        ) -> dict:
    """跨联邦群消费降权明细；强制 mention_all=False、仅全限定本地地址、不修改 inner。"""
    out = {"wake_allowed": False, "effective_mentions": [],
           "rate_limited": False, "mention_all": False}
    if not isinstance(inner, dict):
        return out
    try:
        local_iid = validate_instance_id(local_instance_id)
    except AddressError:
        return out
    mentions = inner.get("mentions")
    if not isinstance(mentions, list):
        mentions = []
    matched: list[str] = []
    for item in mentions:
        if not isinstance(item, str) or not item.startswith(local_iid + ":"):
            continue
        try:
            addr = parse_address(item, local_instance=local_iid, allow_bare_seat=False)
        except AddressError:
            continue
        full = format_address(addr, local_instance=None)
        if addr.instance == local_iid and full == item and item not in matched:
            matched.append(item)
    if not matched:
        return out
    global _DEFAULT_MENTION_LIMITER
    if limiter is None:
        if _DEFAULT_MENTION_LIMITER is None:
            _DEFAULT_MENTION_LIMITER = FederatedMentionLimiter()
        limiter = _DEFAULT_MENTION_LIMITER
    origin = str(inner.get("origin_instance") or "")
    if not limiter.allow(origin, _room_key_of(inner)):
        out["rate_limited"] = True
        return out
    out["wake_allowed"] = True
    out["effective_mentions"] = matched
    return out


def apply_federated_group_policy(inner: dict, *, local_instance_id: str,
                                 limiter: FederatedMentionLimiter | None = None
                                 ) -> tuple[bool, list[str]]:
    """跨联邦群消费策略：返回 `(wake_allowed, matched_full_addresses)`；不改 inner。"""
    detail = apply_federated_group_policy_detail(
        inner, local_instance_id=local_instance_id, limiter=limiter)
    return detail["wake_allowed"], detail["effective_mentions"]


__all__ = [
    "ROUTE_PROPERTY_KEY", "ROUTE_KEYS", "FederationCryptoError",
    "FederatedMentionLimiter", "canonical_json_bytes", "loads_no_duplicate_keys",
    "sign_inner_payload", "verify_inner_payload", "encode_route_header",
    "decode_route_header", "new_route_header", "advance_route_header",
    "validate_inbound_federated", "apply_federated_group_policy",
    "apply_federated_group_policy_detail",
]
