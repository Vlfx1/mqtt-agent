"""批 63 T2：联邦显式路由表、名片能力向量与 doctor 脱敏视图（IN-09 / D-5=A）。

契约（spec §3.0.4 / V-4-1 / V-4-2）：
  · `FederationRouter` 只信显式配置/白名单，绝不拿名片 URL 拨号（防 SSRF）；
    `select_transport(peer_id)` 按 `tailscale → wss → relay` 择优、永不自动选
    `direct_v6`；未知实例抛 `not_found`，全离线抛 `broker_unavailable(retryable=True)`；
  · `build_federation_card` 在名片 endpoints 增加 `instance` 与 5 冻结键
    `transport_caps`（relay/wss/tailscale/direct_v4/direct_v6），零密钥/密码/token；
  · `federation_doctor_view` 只读脱敏视图，零密钥、零写入。

本模块只保留联邦路由/名片/doctor 与联邦私聊信封构造；MCP 工具层共享纯 helper
已迁至 `webui_mcp_helpers.py`（批 64 T2，防 800L 文件膨胀与反向依赖）。
"""
from __future__ import annotations

import copy
import json
import re
from types import SimpleNamespace
from urllib.parse import urlsplit, urlunsplit

from v2_contract import make_error_envelope
from federation_config import (
    DEFAULT_TRANSPORT_PRIORITY, TRANSPORT_CAP_KEYS, FederationConfig,
)
from federation_crypto import FederationCryptoError


class FederationRouteError(ValueError):
    """路由选择错误：`code` 为 not_found / broker_unavailable / forbidden。"""

    def __init__(self, code: str, message: str, *, retryable: bool = False,
                 hint: str = ""):
        super().__init__(message)
        self.code = str(code)
        self.message = str(message)
        self.retryable = bool(retryable)
        self.hint = str(hint)

    def to_error(self) -> dict:
        return make_error_envelope(self.code, self.message, hint=self.hint)


class TransportAdapter:
    """可注入传输适配器；只暴露能力名/在线态/安全发送回调，不携带凭据。"""

    def __init__(self, name: str = "", *, online: bool = True,
                 endpoint: str = "", send=None, config: dict | None = None):
        self.name = str(name or "")
        self.online = bool(online)
        self.endpoint = str(endpoint or "")
        self._send = send
        self.config = dict(config or {})

    def is_online(self) -> bool:
        return bool(self.online)

    def send(self, envelope: dict) -> dict:
        if callable(self._send):
            return self._send(envelope)
        fn = self.config.get("send")
        if callable(fn):
            return fn(envelope)
        raise FederationRouteError("broker_unavailable",
                                   f"transport {self.name!r} 无显式 send 回调",
                                   retryable=True)


class TransportSelection(str):
    """既是能力名（`== "wss"`）又携带所选 adapter/name 属性。"""

    def __new__(cls, capability: str, adapter=None):
        obj = str.__new__(cls, capability)
        obj.name = capability
        obj.capability = capability
        obj.adapter = adapter
        return obj


def _adapter_online(adapter) -> bool:
    if adapter is None:
        return False
    if isinstance(adapter, bool):
        return adapter
    if isinstance(adapter, dict):
        for key in ("online", "available", "enabled", "healthy"):
            if key in adapter:
                val = adapter[key]
                return bool(val() if callable(val) else val)
        return bool(adapter.get("endpoint") or adapter.get("url")
                    or adapter.get("broker_host"))
    for key in ("online", "available", "enabled", "is_online", "is_available"):
        if hasattr(adapter, key):
            val = getattr(adapter, key)
            return bool(val() if callable(val) else val)
    return callable(getattr(adapter, "send", None))


def _wrap_adapter(value, name: str):
    if isinstance(value, dict):
        return TransportAdapter(
            name, online=_adapter_online(value),
            endpoint=str(value.get("endpoint") or value.get("url") or ""),
            config=value)
    if isinstance(value, bool):
        return TransportAdapter(name, online=value)
    if value is not None:
        return value
    return TransportAdapter(name, online=False)


class FederationRouter:
    """显式路由表；`transports` 可注入 `{capability: adapter}` 或 `{peer_id: {...}}`。"""

    def __init__(self, cfg: FederationConfig,
                 transports: dict[str, object] | None = None):
        self.cfg = cfg
        self.transports = transports

    def _adapter_value(self, peer_id: str, capability: str):
        if self.transports is None:
            peer = self.cfg.peer(peer_id) if self.cfg else None
            if peer is None:
                return None
            return peer.transports.get(capability)
        if not isinstance(self.transports, dict):
            return None
        per_peer = self.transports.get(peer_id)
        if isinstance(per_peer, dict) and capability in per_peer:
            return per_peer[capability]
        peers_map = self.transports.get("peers")
        if isinstance(peers_map, dict):
            p = peers_map.get(peer_id)
            if isinstance(p, dict) and capability in p:
                return p[capability]
        if capability in self.transports:
            return self.transports[capability]
        return None

    def select_transport(self, peer_id: str) -> TransportSelection:
        if not self.cfg or not getattr(self.cfg, "enabled", False):
            raise FederationRouteError("not_found", "联邦未启用，无跨实例路由",
                                       hint="确认 federation.enabled=true 且实例已持久化")
        peer = self.cfg.peer(peer_id) if callable(getattr(self.cfg, "peer", None)) else None
        if peer is None:
            raise FederationRouteError("not_found", f"未知对端实例：{peer_id!r}",
                                       hint="仅允许显式对端白名单内的实例")
        priority = tuple(getattr(peer, "transport_priority", ()) or ()) or \
            tuple(getattr(self.cfg, "transport_priority", ()) or ()) or DEFAULT_TRANSPORT_PRIORITY
        for cap in priority:
            if cap == "direct_v6" or cap not in TRANSPORT_CAP_KEYS:
                continue
            raw = self._adapter_value(peer_id, cap)
            if _adapter_online(raw):
                return TransportSelection(cap, _wrap_adapter(raw, cap))
        raise FederationRouteError(
            "broker_unavailable", f"对端 {peer_id!r} 所有传输通道均离线",
            retryable=True, hint="稍后重试；不会降级到本地同名 ns 或 direct_v6")

    def send_envelope(self, peer_id: str, envelope: dict) -> dict:
        """经所选 transport 发送顶层 route envelope；无 send 回调则返回离线错误。"""
        sel = self.select_transport(peer_id)
        adapter = getattr(sel, "adapter", None)
        if adapter is None:
            raise FederationRouteError("broker_unavailable", f"对端 {peer_id!r} 无可用 transport",
                                       retryable=True)
        fn = getattr(adapter, "send", None)
        if callable(fn):
            out = fn(envelope)
            return out if isinstance(out, dict) else {"ok": True, "transport": str(sel)}
        if callable(getattr(adapter, "forward", None)):
            out = adapter.forward(envelope)
            return out if isinstance(out, dict) else {"ok": True, "transport": str(sel)}
        raise FederationRouteError("broker_unavailable", f"transport {str(sel)!r} 不可发送",
                                   retryable=True)


def _safe_endpoint(value) -> str:
    """名片端点脱敏：去 userinfo/query/fragment，防凭据与查询串 token 泄露。"""
    text = str(value or "").strip()
    if not text:
        return ""
    if "://" not in text:
        return text if "@" not in text and "?" not in text else ""
    try:
        parts = urlsplit(text)
    except ValueError:
        return ""
    host = parts.hostname or ""
    if not host:
        return ""
    try:
        port = parts.port
    except ValueError:
        port = None
    netloc = host + (f":{port}" if port is not None else "")
    return urlunsplit((parts.scheme, netloc, parts.path, "", ""))


_SENSITIVE_KEY_RE = re.compile(
    r"(secret|password|passwd|token|private[_-]?key|api[_-]?key|credential|authorization)",
    re.IGNORECASE)
_CREDENTIAL_FORM_RE = re.compile(
    r"(?i)\bbearer\s+\S+|(?:password|passwd|token|secret)\s*=")
_ALLOWED_AUTH_MODES = frozenset({"bearer", "mtls", "broker", "none", "oauth"})


def _strip_secret_fields(obj):
    if isinstance(obj, dict):
        return {k: _strip_secret_fields(v) for k, v in obj.items()
                if not (isinstance(k, str) and _SENSITIVE_KEY_RE.search(k))}
    if isinstance(obj, list):
        return [_strip_secret_fields(x) for x in obj]
    return obj


def _secret_strings(cfg: FederationConfig) -> list[str]:
    out: list[str] = []
    for val in (getattr(cfg, "bridge_password", ""),):
        if isinstance(val, str) and val:
            out.append(val)
    for peer in (getattr(cfg, "peers", {}) or {}).values():
        for val in (getattr(peer, "bridge_password", ""),):
            if isinstance(val, str) and val:
                out.append(val)
    for key in getattr(cfg, "bridge_keys", ()) or ():
        sec = getattr(key, "secret", b"")
        if isinstance(sec, (bytes, bytearray)) and sec:
            try:
                out.append(bytes(sec).decode("utf-8"))
            except UnicodeDecodeError:
                pass
            out.append(bytes(sec).hex())
    return [s for s in out if len(s) >= 4]


def _safe_transport_caps(caps: dict | None) -> dict[str, dict]:
    out: dict[str, dict] = {}
    caps = caps if isinstance(caps, dict) else {}
    for key in TRANSPORT_CAP_KEYS:
        raw = caps.get(key)
        if isinstance(raw, dict):
            item = dict(raw)
        elif isinstance(raw, bool):
            item = {"available": raw}
        else:
            item = {"available": False}
        safe: dict = {"available": bool(item.get("available", False))}
        if key == "direct_v6":
            safe["available"] = False
        for field in ("endpoint", "auth", "type", "priority", "port", "protocol"):
            if field in item and isinstance(item[field], (str, int, float, bool)):
                val = item[field]
                if field == "endpoint":
                    val = _safe_endpoint(val)
                    if not val:
                        continue
                if field == "auth" and val not in _ALLOWED_AUTH_MODES:
                    continue
                if isinstance(val, str) and len(val) > 200:
                    val = val[:200]
                safe[field] = val
        out[key] = safe
    return out


def build_federation_card(base_card: dict, cfg: FederationConfig) -> dict:
    """名片 v2 包装：增加 `endpoints.instance` 与 5 冻结键 `transport_caps`。"""
    if not isinstance(base_card, dict):
        raise FederationCryptoError("invalid_card", "base_card 必须是 dict")
    card = copy.deepcopy(base_card)
    endpoints = card.get("endpoints")
    endpoints = dict(endpoints) if isinstance(endpoints, dict) else {}
    label = (getattr(cfg, "instance_label", "") or card.get("instance_label")
             or card.get("name") or getattr(cfg, "instance_id", ""))
    endpoints["instance"] = {"instance_id": cfg.instance_id,
                             "instance_label": str(label)}
    endpoints["transport_caps"] = _safe_transport_caps(getattr(cfg, "transport_caps", {}))
    card["endpoints"] = endpoints
    card = _strip_secret_fields(card)
    text = json.dumps(card, ensure_ascii=False, sort_keys=True)
    for secret in _secret_strings(cfg):
        if secret in text:
            raise FederationCryptoError("card_secret_leak",
                                        "名片序列化结果疑似包含桥密钥/凭据，拒绝输出")
    if _CREDENTIAL_FORM_RE.search(text):
        raise FederationCryptoError("card_secret_leak",
                                    "名片含 bearer/password=/token=/secret= 凭据形态，拒绝输出")
    return card


def federation_doctor_view(cfg: FederationConfig | None,
                           router: FederationRouter | None,
                           local_instance_id: str) -> dict:
    """bus_doctor 联邦段：实时、脱敏、零写入；关闭态保持既有 single 形状。"""
    if cfg is None or not getattr(cfg, "enabled", False):
        return {"enabled": False, "mode": "single",
                "instance_id": local_instance_id}
    peers: list[dict] = []
    for pid in sorted(getattr(cfg, "peers", {}) or {}):
        row: dict = {"instance_id": pid, "online": False, "transport": None}
        if router is not None:
            try:
                sel = router.select_transport(pid)
                row["online"] = True
                row["transport"] = str(sel)
            except FederationRouteError as exc:
                row["error"] = exc.code
        peers.append(row)
    return {
        "enabled": True,
        "mode": "federated",
        "instance_id": cfg.instance_id,
        "peers": peers,
        "bridge": {
            "configured": bool(getattr(cfg, "bridge_username", "")
                               and (getattr(cfg, "bridge_password", "")
                                    or getattr(cfg, "bridge_password_file", ""))),
            "listen_host": getattr(cfg, "listen_host", "127.0.0.1"),
            "listen_port": getattr(cfg, "listen_port", 0),
        },
        "transport_priority": list(getattr(cfg, "transport_priority", ())
                                   or DEFAULT_TRANSPORT_PRIORITY),
        "keys": {"active": len(cfg.active_keys()) if callable(getattr(cfg, "active_keys", None)) else 0},
    }


def build_federated_private_inner(actor, target, body: str, *, kind: str = "notice",
                                  reply_to: str | None = None, wake: bool = True,
                                  track: bool = True, fanout: bool = False,
                                  msg_id: str | None = None) -> dict:
    """构造跨实例私聊内层信封（保留 origin_instance；由 bridge 签名/路由）。"""
    import time
    from common_proto import build_message
    cfg = SimpleNamespace(agent_id=actor.seat, namespace=actor.ns)
    msg = build_message(cfg, target.seat, body, reply_to=reply_to, wake=wake,
                        track=None if track else False, kind=kind,
                        chat="broadcast" if fanout else None, msg_id=msg_id)
    msg.update({
        "v": 2,
        "origin_instance": actor.instance,
        "from_instance": actor.instance,
        "to_instance": target.instance,
        "ns": target.ns,
        "to_ns": target.ns,
        "to_seat": target.seat,
        "ts_ms": int(time.time() * 1000),
    })
    return msg


__all__ = [
    "FederationRouteError", "TransportAdapter", "TransportSelection",
    "FederationRouter", "build_federation_card", "federation_doctor_view",
    "build_federated_private_inner",
]
