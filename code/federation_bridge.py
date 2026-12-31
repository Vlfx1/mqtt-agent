"""批 63 T2：独立联邦桥（MQTT5 来源前缀拓扑 + HTTPS/WSS route 信封；严格 v2 6 段业务主题）。"""
from __future__ import annotations
import argparse
import base64
import json
import os
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable
import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties
from v2_addressing import (AddressError, _NON_ROUTABLE_SEATS,
                           build_v2_business_topic, parse_v2_business_topic,
                           validate_instance_id, validate_ns, validate_room,
                           validate_seat_id)
from federation_config import FederationConfig, PeerConfig, load_federation_config
from federation_crypto import (
    FederatedMentionLimiter, FederationCryptoError, ROUTE_PROPERTY_KEY, advance_route_header,
    apply_federated_group_policy_detail, canonical_json_bytes, decode_route_header,
    encode_route_header, loads_no_duplicate_keys, new_route_header,
    validate_inbound_federated, verify_inner_payload,
)
from federation_router import FederationRouteError, FederationRouter, TransportAdapter
def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")
def encode_federation_envelope(raw_inner: bytes, route: dict) -> dict:
    """HTTPS/WSS 信封：顶层 `route` 与 base64 内层原始字节分离。"""
    if not isinstance(raw_inner, (bytes, bytearray)):
        raise FederationCryptoError("invalid_payload", "raw_inner 必须是 bytes")
    norm = decode_route_header({"route": route}, transport="https")
    return {"route": norm, "payload": _b64(bytes(raw_inner))}
def decode_federation_envelope(envelope: Any) -> tuple[bytes, dict]:
    """解析 HTTPS/WSS 信封；支持原始 JSON bytes/str（重复顶层键 fail-closed）或 dict。"""
    if isinstance(envelope, (bytes, bytearray, str)):
        envelope = loads_no_duplicate_keys(
            envelope if isinstance(envelope, str) else bytes(envelope), label="envelope")
    if not isinstance(envelope, dict):
        raise FederationCryptoError("invalid_envelope", "信封必须是 JSON 对象")
    route = decode_route_header(envelope, transport="https")
    raw = envelope.get("payload")
    if isinstance(raw, str):
        if not raw:
            raise FederationCryptoError("invalid_payload", "信封 payload 为空")
        try:
            inner = base64.b64decode(raw.encode("ascii"), validate=True)
        except Exception as exc:  # noqa: BLE001
            raise FederationCryptoError("invalid_payload", "信封 payload 非合法 base64") from exc
    elif isinstance(raw, dict):
        inner = canonical_json_bytes(raw)
    elif isinstance(raw, (bytes, bytearray)):
        inner = bytes(raw)
    else:
        raise FederationCryptoError("invalid_payload", "信封缺少 payload 字节")
    if not inner:
        raise FederationCryptoError("invalid_payload", "信封 payload 为空")
    return inner, route
def _rc_num(rc: Any) -> int:
    if rc is None:
        return 0
    if isinstance(rc, int):
        return rc
    val = getattr(rc, "value", None)
    if isinstance(val, int):
        return val
    text = str(rc)
    if text in ("Success", "0") or "SUCCESS" in text.upper():
        return 0
    try:
        return int(text)
    except ValueError:
        return 128
def _split_subscribe(result: Any) -> tuple[Any, Any]:
    if isinstance(result, tuple) and len(result) == 2:
        return result[0], result[1]
    return result, None
def _require_mqtt5(protocol: Any) -> None:
    if str(protocol or "mqtt5") not in ("mqtt5", "MQTTv5", "5"):
        raise FederationRouteError(
            "forbidden", "仅支持 MQTT5（MQTT 3.1.1 会丢 UserProperty，必须拒握手）",
            hint="请使用 MQTTv5 桥连接")
class FederationBridge:
    """单实例联邦桥：本端桥账号订阅白名单来源前缀，出站走目标 Broker 前缀主题。"""
    def __init__(self, cfg: FederationConfig, *, archive=None,
                 on_deliver: Callable[[dict, dict], None] | None = None,
                 limiter: FederatedMentionLimiter | None = None):
        self.cfg = cfg
        self.archive = archive
        self.on_deliver = on_deliver
        self.limiter = limiter if limiter is not None else FederatedMentionLimiter()
        self.router = FederationRouter(cfg)
        self.audit_events: list[dict] = []
        self.delivered: list[dict] = []
        self._lock = threading.RLock()
        self._ack_lock = threading.Lock()
        self._started = False
        self._local_client = None
        self._local_event = None
        self._target_clients: dict[tuple[str, int, str], tuple[Any, threading.Event]] = {}
        self._stop_event = threading.Event()
        self._pub_acks: dict[tuple[int, int], tuple[threading.Event, list]] = {}
        self._sub_acks: dict[tuple[int, int], tuple[threading.Event, list]] = {}
    # ── 审计（脱敏：只记原因码/实例/principal 截断；绝不记载荷/签名/密钥）
    def _audit(self, event: str, *, reason: str = "", origin: str = "",
               principal: str = "", transport: str = "") -> None:
        row = {"event": str(event), "reason": str(reason)[:64],
               "origin": str(origin)[:64], "principal": str(principal)[:64],
               "transport": str(transport)[:32], "at": int(time.time() * 1000)}
        with self._lock:
            self.audit_events.append(row)
            if len(self.audit_events) > 2000:
                self.audit_events = self.audit_events[-1000:]
        try:
            from webui_auth import log
            log(f"federation {row['event']} reason={row['reason']} origin={row['origin']} "
                f"principal={row['principal']} transport={row['transport']}")
        except Exception:  # noqa: BLE001 — 日志失败不影响安全丢弃
            pass
    def _audit_reject(self, reason: str, *, origin: str = "", principal: str = "",
                      transport: str = "") -> None:
        self._audit("reject", reason=reason, origin=origin, principal=principal,
                    transport=transport)
    # ── 密码读取（只用于 MQTT CONNECT，不进入日志/异常）
    @staticmethod
    def _resolve_password(password: str, password_file: str) -> str:
        if password:
            return password
        if password_file:
            try:
                text = Path(password_file).read_text(encoding="utf-8")
            except OSError as exc:
                raise FederationRouteError(
                    "broker_unavailable", f"桥凭据密码文件不可读（{type(exc).__name__}）") from exc
            if text.endswith("\r\n"):
                text = text[:-2]
            elif text.endswith("\n"):
                text = text[:-1]
            if text:
                return text
        raise FederationRouteError("broker_unavailable", "桥凭据密码缺失")
    def _ack_mark(self, store: dict, client, mid, reason_code) -> None:
        try:
            mid_i = int(mid)
        except (TypeError, ValueError):
            return
        key = (id(client), mid_i)
        with self._ack_lock:
            slot = store.get(key)
            if slot is None:
                slot = (threading.Event(), [None])
                store[key] = slot
            slot[1][0] = reason_code
            slot[0].set()
    def _wait_ack(self, store: dict, client, mid, timeout: float, label: str) -> None:
        attr = "on_publish" if store is self._pub_acks else "on_subscribe"
        if mid is None or getattr(client, attr, None) is None:
            return
        try:
            mid_i = int(mid)
        except (TypeError, ValueError):
            raise FederationRouteError("broker_unavailable", f"{label} mid 非法", retryable=True)
        key = (id(client), mid_i)
        with self._ack_lock:
            slot = store.get(key)
            if slot is None:
                slot = (threading.Event(), [None])
                store[key] = slot
        ev, box = slot
        got = ev.wait(timeout)
        with self._ack_lock:
            store.pop(key, None)
        if not got:
            raise FederationRouteError("broker_unavailable", f"{label} 超时（{timeout:g}s）",
                                       retryable=True)
        rc = box[0]
        if store is self._sub_acks:
            if not isinstance(rc, (list, tuple)) or not rc:
                raise FederationRouteError("broker_unavailable", f"{label} 缺少授权码",
                                           retryable=True)
            bad = any(_rc_num(code) >= 128 for code in rc)
        else:
            bad = _rc_num(rc) >= 128
        if bad:
            raise FederationRouteError("broker_unavailable", f"{label} 被 broker 拒绝",
                                       retryable=True)
    def _connect_mqtt(self, host: str, port: int, username: str, password: str,
                      *, client_id: str, on_message=None) -> tuple[Any, threading.Event]:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                             client_id=client_id, protocol=mqtt.MQTTv5)
        event = threading.Event()
        def _on_connect(_c, _u, _flags, reason_code, properties=None):
            if _rc_num(reason_code) < 128:
                event.set()
        def _on_disconnect(_c, _u, _flags, reason_code, properties=None):
            pass
        def _on_publish(c, _u, mid, reason_code=None, properties=None):
            self._ack_mark(self._pub_acks, c, mid, reason_code)
        def _on_subscribe(c, _u, mid, reason_code_list=None, properties=None):
            self._ack_mark(self._sub_acks, c, mid, reason_code_list)
        client.on_connect = _on_connect
        client.on_disconnect = _on_disconnect
        client.on_publish = _on_publish
        client.on_subscribe = _on_subscribe
        if on_message is not None:
            client.on_message = on_message
        if username:
            client.username_pw_set(username, password or None)
        try:
            client.connect(host, int(port), keepalive=30)
            client.loop_start()
        except OSError as exc:
            raise FederationRouteError(
                "broker_unavailable", f"无法连接 broker（{type(exc).__name__}）") from exc
        if not event.wait(timeout=5.0):
            try:
                client.loop_stop()
                client.disconnect()
            except Exception:  # noqa: BLE001
                pass
            raise FederationRouteError("broker_unavailable", "broker CONNACK 超时")
        return client, event
    def _local_sub_topics(self) -> list[str]:
        origins = sorted(self.cfg.allowed_origins()) if callable(getattr(self.cfg, "allowed_origins", None)) else []
        return [f"v2/{origin}/#" for origin in origins]
    def start(self) -> "FederationBridge":
        """连接本地 broker 并订阅白名单来源前缀；失败 fail-closed。"""
        if not getattr(self.cfg, "enabled", False):
            raise FederationRouteError("forbidden", "联邦未启用，桥拒绝启动")
        _require_mqtt5(getattr(self.cfg, "protocol", "mqtt5"))
        with self._lock:
            if self._started:
                return self
            password = self._resolve_password(self.cfg.bridge_password,
                                              self.cfg.bridge_password_file)
            client_id = f"fed-{self.cfg.instance_id}-{uuid.uuid4().hex[:8]}"
            client, event = self._connect_mqtt(
                self.cfg.broker_host, self.cfg.broker_port,
                self.cfg.bridge_username, password, client_id=client_id,
                on_message=self._on_mqtt_message)
            topics = self._local_sub_topics()
            try:
                if topics:
                    rc, mid = _split_subscribe(client.subscribe([(t, 1) for t in topics]))
                    if _rc_num(rc) != 0:
                        raise FederationRouteError("broker_unavailable", "SUBSCRIBE 请求失败",
                                                   retryable=True)
                    self._wait_ack(self._sub_acks, client, mid, 5.0, "SUBACK")
            except Exception:
                try:
                    client.disconnect()
                    client.loop_stop()
                except Exception:  # noqa: BLE001
                    pass
                raise
            self._local_client, self._local_event = client, event
            self._started = True
            self._stop_event.clear()
        return self
    def stop(self) -> None:
        with self._lock:
            clients = []
            if self._local_client is not None:
                clients.append(self._local_client)
                self._local_client = None
            for client, _event in self._target_clients.values():
                clients.append(client)
            self._target_clients.clear()
            self._started = False
            self._stop_event.set()
        for client in clients:
            try:
                client.disconnect()
            except Exception:  # noqa: BLE001
                pass
            try:
                client.loop_stop()
            except Exception:  # noqa: BLE001
                pass
    def _peer_transport_target(self, peer: PeerConfig | None, adapter) -> tuple[str, int, str, str, str]:
        cfg = adapter.config if isinstance(adapter, TransportAdapter) else (
            adapter if isinstance(adapter, dict) else {})
        host = (getattr(peer, "broker_host", "") if peer else "") or \
            str(cfg.get("broker_host") or cfg.get("host") or self.cfg.broker_host)
        port = (getattr(peer, "broker_port", 0) if peer else 0) or \
            int(cfg.get("broker_port") or cfg.get("port") or self.cfg.broker_port)
        username = (getattr(peer, "bridge_username", "") if peer else "") or \
            str(cfg.get("bridge_username") or cfg.get("username") or self.cfg.bridge_username)
        password = (getattr(peer, "bridge_password", "") if peer else "") or \
            str(cfg.get("bridge_password") or cfg.get("password") or self.cfg.bridge_password)
        password_file = (getattr(peer, "bridge_password_file", "") if peer else "") or \
            str(cfg.get("bridge_password_file") or cfg.get("password_file") or self.cfg.bridge_password_file)
        if not host or not port:
            raise FederationRouteError("broker_unavailable", "目标 peer 缺少 broker 地址",
                                       retryable=True)
        return host, int(port), username, password, password_file
    def _target_client(self, peer: PeerConfig | None, adapter, *, peer_id: str):
        host, port, username, password, password_file = self._peer_transport_target(peer, adapter)
        key = (host, port, username)
        with self._lock:
            existing = self._target_clients.get(key)
            if existing is not None:
                client, event = existing
                if event.is_set():
                    return client
                try:
                    client.loop_stop()
                    client.disconnect()
                except Exception:  # noqa: BLE001
                    pass
                self._target_clients.pop(key, None)
        password = self._resolve_password(password, password_file)
        client_id = f"fed-out-{self.cfg.instance_id}-{peer_id}-{uuid.uuid4().hex[:8]}"
        client, event = self._connect_mqtt(host, port, username, password, client_id=client_id)
        with self._lock:
            self._target_clients[key] = (client, event)
        return client
    def _topic_for(self, inner: dict, topic_kind: str, target_instance: str) -> str:
        origin = str(inner.get("origin_instance") or "")
        kind = str(topic_kind or "").strip().lower()
        ns_raw = inner.get("ns") or inner.get("to_ns") or inner.get("from_ns") or ""
        try:
            ns = validate_ns(str(ns_raw))
        except AddressError as exc:
            raise FederationCryptoError("topic_invalid", f"联邦主题 ns 非法：{exc.message}") from exc
        if "/" in str(topic_kind or ""):
            parts = tuple(p for p in str(topic_kind).strip("/").split("/") if p)
        elif kind in ("private", "dm", "inbox", "message", "notice", "reply", "task", "tasks"):
            seat = inner.get("to_seat")
            if not isinstance(seat, str) or not seat:
                raise FederationCryptoError("topic_invalid", "私聊联邦消息缺少 to_seat")
            parts = ("tasks", seat, "inbox")
        elif kind in ("group", "group_message", "groups", "group_send"):
            room_raw = inner.get("room") or "default"
            try:
                room = validate_room(str(room_raw))
            except AddressError as exc:
                raise FederationCryptoError("topic_invalid", f"联邦群 room 非法：{exc.message}") from exc
            parts = ("groups", room, "messages")
        elif kind in ("card", "status"):
            seat = inner.get("from") if kind == "card" else inner.get("from")
            if not isinstance(seat, str) or not seat:
                raise FederationCryptoError("topic_invalid", f"名片/状态缺少 seat")
            parts = ("agents", seat, kind)
        else:
            raise FederationCryptoError("topic_invalid", f"未知 topic_kind：{topic_kind!r}")
        try:
            return build_v2_business_topic(origin, ns, *parts)
        except AddressError as exc:
            raise FederationCryptoError("topic_invalid", exc.message) from exc
    def _publish_mqtt(self, peer_id: str, peer: PeerConfig | None, adapter,
                      topic: str, raw_inner: bytes, route: dict) -> dict:
        client = self._target_client(peer, adapter, peer_id=peer_id)
        props = Properties(PacketTypes.PUBLISH)
        props.UserProperty = [(ROUTE_PROPERTY_KEY, encode_route_header(route))]
        try:
            info = client.publish(topic, raw_inner, qos=1, properties=props)
            rc = getattr(info, "rc", None)
            if rc is not None and _rc_num(rc) != 0:
                raise FederationRouteError("broker_unavailable", "MQTT5 publish 返回错误码",
                                           retryable=True)
            mid = getattr(info, "mid", None)
            if mid is not None and getattr(client, "on_publish", None) is not None:
                self._wait_ack(self._pub_acks, client, mid, 5.0, "PUBACK")
            else:
                info.wait_for_publish(timeout=5)
        except FederationRouteError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise FederationRouteError(
                "broker_unavailable", f"MQTT5 发布失败（{type(exc).__name__}）",
                retryable=True) from exc
        return {"ok": True, "topic": topic, "transport": "mqtt5"}
    def _adapter_custom_send(self, adapter) -> bool:
        if adapter is None:
            return False
        if isinstance(adapter, TransportAdapter):
            return callable(getattr(adapter, "_send", None)) or callable(adapter.config.get("send"))
        return callable(getattr(adapter, "send", None)) or callable(getattr(adapter, "forward", None))
    def _send_via_adapter(self, adapter, raw_inner: bytes, route: dict) -> dict:
        envelope = encode_federation_envelope(raw_inner, route)
        fn = getattr(adapter, "send", None) if not isinstance(adapter, TransportAdapter) else None
        if not callable(fn):
            fn = getattr(adapter, "forward", None)
        if not callable(fn):
            fn = getattr(adapter, "_send", None)
        if not callable(fn):
            fn = adapter.config.get("send") if isinstance(adapter, TransportAdapter) else None
        if not callable(fn):
            raise FederationRouteError("broker_unavailable", "transport adapter 无 send 回调",
                                       retryable=True)
        out = fn(envelope)
        if isinstance(out, dict):
            return out
        return {"ok": True}
    def _forward_bytes(self, target_instance: str, topic_kind: str, raw_inner: bytes,
                       route: dict, signed_inner: dict, *, peer_id: str | None = None) -> dict:
        if not getattr(self.cfg, "enabled", False):
            raise FederationRouteError("forbidden", "联邦未启用，禁止跨实例转发")
        _require_mqtt5(getattr(self.cfg, "protocol", "mqtt5"))
        peer_id = peer_id or target_instance
        selection = self.router.select_transport(peer_id)
        peer = self.cfg.peer(peer_id) if callable(getattr(self.cfg, "peer", None)) else None
        adapter = getattr(selection, "adapter", None)
        topic = self._topic_for(signed_inner, topic_kind, target_instance)
        if self._adapter_custom_send(adapter):
            result = self._send_via_adapter(adapter, raw_inner, route)
            result.setdefault("ok", True)
            result.setdefault("transport", str(selection))
            result.setdefault("topic", topic)
        else:
            result = self._publish_mqtt(peer_id, peer, adapter, topic, raw_inner, route)
            result.setdefault("transport", str(selection))
        result.setdefault("target_instance", target_instance)
        result.setdefault("origin_instance", signed_inner.get("origin_instance"))
        result.setdefault("msg_id", signed_inner.get("id"))
        result.setdefault("route", route)
        return result
    def forward_outbound(self, target_instance: str, topic_kind: str, inner: dict,
                         *, route: dict | None = None, raw_inner=None,
                         raw_inner_bytes=None) -> dict:
        """本地出站/中继：签名（若本地源）→ 路由头 → 目标 Broker 前缀主题。
        `raw_inner`/`raw_inner_bytes` 供中继透传入站原始字节；验签先于任何改键。
        """
        if raw_inner is None and raw_inner_bytes is not None:
            raw_inner = raw_inner_bytes
        raw_bytes: bytes | None = None
        if raw_inner is not None:
            if not isinstance(raw_inner, (bytes, bytearray)):
                raise FederationCryptoError("invalid_payload", "raw_inner 必须是 bytes")
            if not isinstance(inner, dict):
                raise FederationCryptoError("invalid_payload", "inner 必须是 dict")
            try:
                parsed = loads_no_duplicate_keys(bytes(raw_inner), label="inner")
            except FederationCryptoError:
                raise
            if not isinstance(parsed, dict) or parsed != inner:
                raise FederationCryptoError("invalid_payload", "raw_inner 与 inner 不一致")
            signed = parsed
            raw_bytes = bytes(raw_inner)
        else:
            if not isinstance(inner, dict):
                raise FederationCryptoError("invalid_payload", "inner 必须是 dict")
            signed = dict(inner)
        has_sig = signed.get("sig") is not None
        if has_sig and not isinstance(signed.get("origin_instance"), str):
            raise FederationCryptoError("invalid_origin", "已签名内层缺少 origin_instance")
        origin_raw = signed.get("origin_instance") if has_sig else (
            signed.get("origin_instance") or self.cfg.instance_id)
        try:
            origin = validate_instance_id(str(origin_raw))
        except AddressError as exc:
            raise FederationCryptoError("invalid_origin", exc.message) from exc
        if has_sig:
            verify_inner_payload(signed, keys_by_kid=self.cfg.keys_by_kid,
                                 expected_origin=origin)
            if "v" in signed and signed.get("v") != 2:
                raise FederationCryptoError("unsupported_version", "内层 v 必须为 2")
            from v2_addressing import MSG_ID_RE
            if "id" in signed and (not isinstance(signed.get("id"), str)
                                   or not MSG_ID_RE.fullmatch(signed["id"])):
                raise FederationCryptoError("invalid_payload", "内层 id 必须为 32 位小写 hex")
        else:
            signed["origin_instance"] = origin
            signed.setdefault("v", 2)
            if signed.get("v") != 2:
                raise FederationCryptoError("unsupported_version", "内层 v 必须为 2")
            signed.setdefault("id", uuid.uuid4().hex)
            from v2_addressing import MSG_ID_RE
            if not isinstance(signed.get("id"), str) or not MSG_ID_RE.fullmatch(signed["id"]):
                raise FederationCryptoError("invalid_payload", "内层 id 必须为 32 位小写 hex")
            if origin == self.cfg.instance_id:
                signed.setdefault("from_instance", origin)
                key = self.cfg.signing_key()
                if key is None:
                    raise FederationCryptoError("no_signing_key", "缺少可签署本实例的桥密钥")
                from federation_crypto import sign_inner_payload
                signed = sign_inner_payload(signed, secret=key.secret, kid=key.kid)
            else:
                verify_inner_payload(signed, keys_by_kid=self.cfg.keys_by_kid,
                                     expected_origin=origin)
        if route is None:
            if origin != self.cfg.instance_id:
                raise FederationCryptoError("route_missing", "中继远端消息必须显式提供 route")
            route_norm = new_route_header(origin, max_hops=self.cfg.max_hops)
        else:
            route_norm = decode_route_header({"route": route}, transport="https")
            if route_norm["origin_instance"] != origin:
                raise FederationCryptoError("origin_mismatch", "route origin 与内层不一致")
            if origin != self.cfg.instance_id:
                route_norm = advance_route_header(route_norm, self.cfg.instance_id)
        if raw_bytes is None:
            raw_bytes = canonical_json_bytes(signed)
        return self._forward_bytes(target_instance, topic_kind, raw_bytes, route_norm,
                                   signed, peer_id=target_instance)
    # ── 入站
    def _canonical_room_key(self, raw, ns: str, room: str, origin: str) -> str:
        if raw in (None, ""):
            return f"{origin}:{ns}/{room}"
        if not isinstance(raw, str):
            return ""
        home, sep, rest = raw.partition(":")
        if not sep:
            return ""
        rns, sep2, rroom = rest.rpartition("/")
        if not sep2 or rns != ns or rroom != room:
            return ""
        try:
            home = validate_instance_id(home)
            validate_ns(rns)
            validate_room(rroom)
        except AddressError:
            return ""
        allowed = set(self.cfg.allowed_origins()) if callable(getattr(self.cfg, "allowed_origins", None)) else set()
        allowed.add(str(getattr(self.cfg, "instance_id", "")))
        if home not in allowed:
            return ""
        return f"{home}:{rns}/{rroom}"
    def _deliver(self, inner: dict, meta: dict) -> None:
        row = {"inner": inner, "meta": meta}
        with self._lock:
            self.delivered.append(row)
            if len(self.delivered) > 2000:
                self.delivered = self.delivered[-1000:]
        if callable(self.on_deliver):
            self.on_deliver(inner, meta)
        if self.archive is None:
            return
        kind = str(meta.get("topic_kind") or "")
        origin = str(inner.get("origin_instance") or "")
        try:
            if kind == "group":
                ns = str(inner.get("ns") or meta.get("ns") or inner.get("from_ns") or "")
                room = str(inner.get("room") or meta.get("room") or "default")
                fn = getattr(self.archive, "add_group_message", None)
                if callable(fn) and ns:
                    kw = {"ns": ns, "room": room, "origin_instance": origin}
                    if meta.get("room_key"):
                        kw["room_key"] = str(meta["room_key"])
                    try:
                        fn(inner, **kw)
                    except TypeError as exc:
                        if "room_key" not in str(exc) and "origin_instance" not in str(exc):
                            raise
                        fn(inner, ns=ns, room=room)
            elif kind == "private":
                ns = str(inner.get("to_ns") or inner.get("ns") or meta.get("ns")
                         or inner.get("from_ns") or "")
                topic = str(meta.get("topic") or "")
                if not topic:
                    seat = str(inner.get("to_seat") or "")
                    topic = (build_v2_business_topic(origin, ns, "tasks", seat, "inbox")
                             if origin and ns and seat else "")
                fn = getattr(self.archive, "add_message", None)
                if callable(fn) and ns and topic:
                    kw = dict(ns=ns, topic=topic, direction="inbox",
                              from_ns=inner.get("from_ns"))
                    try:
                        fn(inner, origin_instance=origin, **kw)
                    except TypeError as exc:
                        if "origin_instance" not in str(exc):
                            raise
                        fn(inner, **kw)
        except Exception as exc:  # noqa: BLE001 — 投递异常只记类型，不泄载荷
            self._audit("deliver_error", reason=type(exc).__name__, origin=origin,
                        principal=str(meta.get("principal") or ""),
                        transport=str(meta.get("transport") or ""))
    def _inbound_principal_for_origin(self, origin: str) -> str:
        """MQTT 入站 principal 仅取显式配置映射；绝不回落顶层 bridge_principal。"""
        fn = getattr(self.cfg, "principal_for_origin", None)
        if callable(fn):
            val = fn(origin)
            if isinstance(val, str):
                return val
        return ""
    def _inbound_reject(self, reason: str, detail: str, *, origin: str = "",
                        principal: str = "", transport: str = "") -> dict:
        self._audit_reject(reason, origin=origin, principal=principal, transport=transport)
        return {"ok": False, "rejected": True, "reason": reason, "detail": str(detail)[:240]}
    def _handle_inbound(self, raw_inner: bytes, route: dict, *, transport: str,
                        topic: str = "", principal: str = "") -> dict:
        origin_hint = str(route.get("origin_instance") or "") if isinstance(route, dict) else ""
        if not isinstance(principal, str) or not principal.strip():
            return self._inbound_reject("bridge_principal_denied", "缺少桥身份 principal",
                                        origin=origin_hint, transport=transport)
        if getattr(self.cfg, "enabled", False):
            fn_allowed = getattr(self.cfg, "allowed_origins", None)
            allowed = set(fn_allowed()) if callable(fn_allowed) else set()
            if origin_hint and origin_hint not in allowed:
                return self._inbound_reject("origin_not_allowed", "origin 不在白名单",
                                            origin=origin_hint, principal=principal,
                                            transport=transport)
        res = validate_inbound_federated(raw_inner, route, cfg=self.cfg,
                                         bridge_principal=principal)
        if not res.get("ok"):
            self._audit_reject(str(res.get("reason") or "rejected"), origin=origin_hint,
                               principal=principal, transport=transport)
            return res
        inner = res["inner"]
        origin = res["origin_instance"]
        local_id = str(getattr(self.cfg, "instance_id", "") or "")
        topic_kind, topic_ns, topic_room, topic_seat = "", "", "", ""
        if topic:
            try:
                topic_origin, tns, parts = parse_v2_business_topic(topic)
            except AddressError:
                return self._inbound_reject("topic_invalid", "v2 业务主题非法",
                                            origin=origin, principal=principal,
                                            transport=transport)
            if topic_origin != origin:
                return self._inbound_reject("topic_origin_mismatch", "主题前缀与 origin 不一致",
                                            origin=origin, principal=principal,
                                            transport=transport)
            if parts[0] == "groups" and parts[2] == "messages":
                topic_kind, topic_ns, topic_room = "group", tns, parts[1]
            elif parts[0] == "tasks" and parts[2] == "inbox":
                topic_kind, topic_ns, topic_seat = "private", tns, parts[1]
            elif parts[0] == "agents" and parts[2] in ("card", "status"):
                topic_kind, topic_ns = "agent", tns
            else:
                return self._inbound_reject("topic_kind_invalid", "未知 v2 业务主题",
                                            origin=origin, principal=principal,
                                            transport=transport)
        else:
            if inner.get("chat") == "group" or (
                    inner.get("room") is not None and inner.get("to") is None
                    and inner.get("to_seat") is None):
                topic_kind = "group"
            else:
                topic_kind = "private"
        meta = {"transport": transport, "topic": topic, "route": res["route"],
                "principal": principal, "raw_inner_bytes": bytes(raw_inner),
                "topic_kind": topic_kind}
        if topic_kind == "group":
            ns_raw = inner.get("ns") or inner.get("to_ns") or inner.get("from_ns") or topic_ns
            room_raw = inner.get("room") or topic_room or "default"
            try:
                ns = validate_ns(str(ns_raw))
                room = validate_room(str(room_raw))
            except AddressError as exc:
                return self._inbound_reject("topic_invalid", exc.message, origin=origin,
                                            principal=principal, transport=transport)
            if topic_ns and ns != topic_ns:
                return self._inbound_reject("ns_mismatch", "主题 ns 与内层不一致",
                                            origin=origin, principal=principal,
                                            transport=transport)
            if topic_room and room != topic_room:
                return self._inbound_reject("room_mismatch", "主题 room 与内层不一致",
                                            origin=origin, principal=principal,
                                            transport=transport)
            rk = self._canonical_room_key(inner.get("room_key"), ns, room, origin)
            if not rk:
                return self._inbound_reject("room_key_invalid", "room_key 非规范或与 ns/room 不一致",
                                            origin=origin, principal=principal,
                                            transport=transport)
            to_inst = inner.get("to_instance")
            if to_inst not in (None, "") and str(to_inst) != local_id:
                return self._inbound_reject("target_instance_mismatch", "目标实例非本实例",
                                            origin=origin, principal=principal,
                                            transport=transport)
            policy = apply_federated_group_policy_detail(
                {**inner, "room_key": rk}, local_instance_id=local_id, limiter=self.limiter)
            meta.update({"ns": ns, "room": room, "room_key": rk,
                         "mention_all": False,
                         "wake_allowed": policy["wake_allowed"],
                         "effective_mentions": policy["effective_mentions"],
                         "rate_limited": policy["rate_limited"],
                         "limiter_applied": True})
        elif topic_kind == "private":
            ns_raw = inner.get("to_ns") or inner.get("ns") or inner.get("from_ns") or topic_ns
            try:
                ns = validate_ns(str(ns_raw))
            except AddressError as exc:
                return self._inbound_reject("topic_invalid", exc.message, origin=origin,
                                            principal=principal, transport=transport)
            if topic_ns and ns != topic_ns:
                return self._inbound_reject("ns_mismatch", "主题 ns 与内层不一致",
                                            origin=origin, principal=principal,
                                            transport=transport)
            to_inst = inner.get("to_instance")
            if to_inst not in (None, "") and str(to_inst) != local_id:
                return self._inbound_reject("target_instance_mismatch", "目标实例非本实例",
                                            origin=origin, principal=principal,
                                            transport=transport)
            target_seat = inner.get("to_seat")
            if not isinstance(target_seat, str) or not target_seat.strip():
                return self._inbound_reject("target_seat_missing", "私聊入站缺少 to_seat",
                                            origin=origin, principal=principal,
                                            transport=transport)
            target_seat = target_seat.strip()
            if target_seat in _NON_ROUTABLE_SEATS:
                return self._inbound_reject(
                    "topic_invalid", f"非可路由保留席不能作为私聊 to_seat：{target_seat!r}",
                    origin=origin, principal=principal, transport=transport)
            try:
                validate_seat_id(target_seat, allow_reserved=True)
            except AddressError as exc:
                return self._inbound_reject("topic_invalid", exc.message, origin=origin,
                                            principal=principal, transport=transport)
            if topic_seat and target_seat != topic_seat:
                return self._inbound_reject("target_seat_mismatch", "主题席位与内层 to_seat 不一致",
                                            origin=origin, principal=principal,
                                            transport=transport)
            meta.update({"ns": ns, "target_seat": target_seat})
        self._deliver(inner, meta)
        return {**res, "delivered": True, "meta": meta}
    def _on_mqtt_message(self, _client, _userdata, msg) -> None:
        topic = str(getattr(msg, "topic", "") or "")
        if not topic.startswith("v2/"):
            return
        try:
            topic_origin, _ns, _parts = parse_v2_business_topic(topic)
        except AddressError:
            self._audit_reject("topic_invalid", transport="mqtt5")
            return
        try:
            route = decode_route_header(getattr(msg, "properties", None), transport="mqtt5")
        except FederationCryptoError as exc:
            self._audit_reject(exc.code, origin=topic_origin, transport="mqtt5")
            return
        if route.get("origin_instance") != topic_origin:
            self._audit_reject("topic_origin_mismatch", origin=topic_origin,
                               transport="mqtt5")
            return
        if topic_origin not in self.cfg.allowed_origins():
            self._audit_reject("origin_not_allowed", origin=topic_origin,
                               transport="mqtt5")
            return
        principal = self._inbound_principal_for_origin(topic_origin)
        if not principal:
            self._audit_reject("bridge_principal_denied", origin=topic_origin,
                               transport="mqtt5")
            return
        self._handle_inbound(bytes(msg.payload), route, transport="mqtt5",
                             topic=topic, principal=principal)
    def receive_envelope(self, envelope, *, bridge_principal: str | None = None) -> dict:
        """HTTPS/WSS 信封入口；接受 dict 或原始 bytes/str，必须显式给 bridge_principal。"""
        principal = bridge_principal if isinstance(bridge_principal, str) else ""
        if not principal.strip():
            self._audit_reject("bridge_principal_denied", transport="https")
            return {"ok": False, "rejected": True, "reason": "bridge_principal_denied",
                    "detail": "缺少桥身份 principal"}
        try:
            raw_inner, route = decode_federation_envelope(envelope)
        except FederationCryptoError as exc:
            self._audit_reject(exc.code, transport="https")
            return {"ok": False, "rejected": True, "reason": exc.code,
                    "detail": exc.message}
        return self._handle_inbound(raw_inner, route, transport="https",
                                    principal=principal)
    def receive_envelope_raw(self, raw_envelope, *, bridge_principal: str | None = None) -> dict:
        """HTTPS/WSS 原始字节入口：严格解析重复顶层键后走统一入站校验。"""
        if not isinstance(raw_envelope, (bytes, bytearray, str)):
            self._audit_reject("invalid_envelope", transport="https")
            return {"ok": False, "rejected": True, "reason": "invalid_envelope",
                    "detail": "raw_envelope 必须是 bytes 或 str"}
        return self.receive_envelope(raw_envelope, bridge_principal=bridge_principal)
def _load_json(path: str) -> dict:
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise FederationRouteError("not_found", f"配置文件不可读（{type(exc).__name__}）") from exc
    try:
        obj = loads_no_duplicate_keys(text, label="config")
    except FederationCryptoError as exc:
        raise FederationRouteError("forbidden", exc.message) from exc
    if not isinstance(obj, dict):
        raise FederationRouteError("forbidden", "配置文件必须是 JSON 对象")
    return obj
def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="mqtt-agent federation bridge")
    ap.add_argument("--config", required=True, help="federation JSON config path")
    ap.add_argument("--instance-id", default=None, help="override local instance_id")
    args = ap.parse_args(argv)
    raw = _load_json(args.config)
    local_id = args.instance_id or os.environ.get("MQTT_AGENT_INSTANCE_ID") or \
        str(raw.get("instance_id") or "") or "local"
    try:
        cfg = load_federation_config(raw, local_instance_id=local_id)
        bridge = FederationBridge(cfg)
        bridge.start()
    except (Exception, SystemExit) as exc:
        print(f"[federation] 启动失败：{type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    print(f"[federation] started instance={cfg.instance_id} "
          f"listen={cfg.listen_host}:{cfg.listen_port}", file=sys.stderr)
    try:
        while not bridge._stop_event.wait(0.5):
            pass
    except KeyboardInterrupt:
        pass
    finally:
        bridge.stop()
    return 0
if __name__ == "__main__":
    raise SystemExit(main())
