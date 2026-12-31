"""批 63 T2：联邦配置加载与 fail-closed 预检（IN-07 / IN-09 / D-5=A / D-6=A）。

契约（spec §3.0.4）：
  · `load_federation_config(raw, *, local_instance_id) -> FederationConfig`
  · 默认关闭（`enabled=False`）；开启态一次性列齐全部缺失/非法项抛
    `FederationConfigError`；
  · 开启态禁止 `instance_id == "local"`；对端白名单非空；桥凭据与密钥齐全；
    监听地址仅允许 `127.0.0.1` 或显式 tailnet 地址（禁 `0.0.0.0` / `::`）；
  · 仅 MQTT5（MQTT 3.1.1 丢 UserProperty 必须拒握手）。

本模块只做纯配置解析/校验，不触网、不写盘、不打印凭据。
"""
from __future__ import annotations

import base64
import ipaddress
import re
from dataclasses import dataclass, field
from typing import Any

from v2_addressing import AddressError, validate_instance_id

TRANSPORT_CAP_KEYS = ("relay", "wss", "tailscale", "direct_v4", "direct_v6")
DEFAULT_TRANSPORT_PRIORITY = ("tailscale", "wss", "relay")
DEFAULT_MAX_HOPS = 4
_TAILNET_V4 = ipaddress.ip_network("100.64.0.0/10")
_TAILNET_V6 = ipaddress.ip_network("fd7a:115c:a1e0::/48")
_KID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")


class FederationConfigError(ValueError):
    """联邦配置 fail-closed 错误：`errors` 汇总全部缺失/非法项（不含密钥值）。"""

    def __init__(self, errors: list[str] | tuple[str, ...] | str):
        self.errors = tuple(str(e) for e in ([errors] if isinstance(errors, str) else errors))
        super().__init__("federation config invalid: " + "；".join(self.errors))


@dataclass(frozen=True)
class BridgeKey:
    """桥 HMAC 密钥：`origins` 是允许该 kid 签署的 origin_instance 白名单。"""

    kid: str
    secret: bytes = b""
    origins: frozenset[str] = frozenset()
    revoked: bool = False


@dataclass(frozen=True)
class PeerConfig:
    """单个联邦对端：白名单/桥身份/传输配置；不保存任何可拨号名片 URL。"""

    instance_id: str
    allowed_origins: frozenset[str] = frozenset()
    bridge_principal: str = ""
    transport_priority: tuple[str, ...] = DEFAULT_TRANSPORT_PRIORITY
    transports: dict[str, Any] = field(default_factory=dict)
    broker_host: str = ""
    broker_port: int = 0
    bridge_username: str = ""
    bridge_password: str = ""
    bridge_password_file: str = ""
    protocol: str = "mqtt5"

    def allows_origin(self, origin: str) -> bool:
        return origin in self.allowed_origins


@dataclass(frozen=True)
class FederationConfig:
    """已校验联邦配置；`keys_by_kid` 仅含未撤销 key（值 `(secret, allowed_origins)`）。"""

    enabled: bool = False
    instance_id: str = "local"
    instance_label: str = ""
    peers: dict[str, PeerConfig] = field(default_factory=dict)
    bridge_keys: tuple[BridgeKey, ...] = ()
    keys_by_kid: dict[str, tuple[bytes, set[str]]] = field(default_factory=dict)
    principal_origins: dict[str, frozenset[str]] = field(default_factory=dict)
    bridge_username: str = ""
    bridge_password: str = ""
    bridge_password_file: str = ""
    bridge_principal: str = ""
    listen_host: str = "127.0.0.1"
    listen_port: int = 0
    ws_listen_port: int = 0
    broker_host: str = "127.0.0.1"
    broker_port: int = 1883
    max_hops: int = DEFAULT_MAX_HOPS
    transport_priority: tuple[str, ...] = DEFAULT_TRANSPORT_PRIORITY
    transport_caps: dict[str, dict] = field(default_factory=dict)
    protocol: str = "mqtt5"

    def peer(self, peer_id: str) -> PeerConfig | None:
        return self.peers.get(peer_id)

    def principal_allows(self, principal: str, origin: str) -> bool:
        if not isinstance(principal, str) or not principal:
            return False
        origins = self.principal_origins.get(principal)
        return bool(origins and origin in origins)

    def principal_for_origin(self, origin: str) -> str:
        for principal, origins in self.principal_origins.items():
            if origin in origins:
                return principal
        return ""

    def allowed_origins(self) -> set[str]:
        out: set[str] = set()
        for peer in self.peers.values():
            out.update(peer.allowed_origins)
        return out

    def signing_key(self) -> BridgeKey | None:
        for key in self.bridge_keys:
            if not key.revoked and key.secret and self.instance_id in key.origins:
                return key
        return None

    def active_keys(self) -> list[BridgeKey]:
        return [k for k in self.bridge_keys if not k.revoked and k.secret]


def _err(errors: list[str], path: str, message: str) -> None:
    errors.append(f"{path}: {message}")


def _bool_value(value: Any, path: str, errors: list[str], *, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    _err(errors, path, f"必须是布尔值（实得 {type(value).__name__}）")
    return default


def _int_value(value: Any, path: str, errors: list[str], *, default: int,
               lo: int, hi: int) -> int:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int) or not lo <= value <= hi:
        _err(errors, path, f"必须是 {lo}..{hi} 的整数（实得 {value!r}）")
        return default
    return value


def _instance(value: Any, path: str, errors: list[str]) -> str:
    if not isinstance(value, str) or not value:
        _err(errors, path, "必须是非空 instance_id 字符串")
        return ""
    try:
        return validate_instance_id(value)
    except AddressError as exc:
        _err(errors, path, exc.message)
        return ""


_CONNECT_HOST_RE = re.compile(r"(?=.{1,253}\Z)[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?\Z")


def _connect_host(value: Any, path: str, errors: list[str], *, default: str = "127.0.0.1") -> str:
    """出站 broker 目标主机：允许合法主机名/localhost/IP，禁空白、控制符与通配地址。"""
    if value is None or value == "":
        return default
    if not isinstance(value, str) or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in value):
        _err(errors, path, "连接主机必须是合法主机名或 IP（禁空白/控制字符）")
        return default
    host = value
    if host in ("*", "0.0.0.0", "::", "0:0:0:0:0:0:0:0"):
        _err(errors, path, f"禁止通配连接地址 {host!r}")
        return default
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        if ".." in host or not _CONNECT_HOST_RE.fullmatch(host):
            _err(errors, path, f"连接主机必须是合法主机名或 IP，实得 {host!r}")
            return default
        return host
    if ip.is_unspecified:
        _err(errors, path, f"禁止通配连接地址 {host!r}")
        return default
    return host


def _bind_host(value: Any, path: str, errors: list[str], *, default: str = "127.0.0.1") -> str:
    if value is None or value == "":
        return default
    if not isinstance(value, str) or any(ch.isspace() for ch in value):
        _err(errors, path, "监听地址必须是显式 IP 字符串（禁空白）")
        return default
    host = value.strip()
    if host in ("0.0.0.0", "::", "*", "0:0:0:0:0:0:0:0"):
        _err(errors, path, f"禁止通配绑定 {host!r}（仅允许 127.0.0.1 或显式 tailnet 地址）")
        return default
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        _err(errors, path, f"监听地址必须为 IP（127.0.0.1 或显式 tailnet 地址），实得 {host!r}")
        return default
    if ip.version == 4 and ip == ipaddress.ip_address("127.0.0.1"):
        return host
    if ip.version == 4 and ip in _TAILNET_V4:
        return host
    if ip.version == 6 and ip in _TAILNET_V6:
        return host
    _err(errors, path, f"监听地址只允许 127.0.0.1 或显式 tailnet 地址，实得 {host!r}")
    return default


def _parse_secret(value: Any, path: str, errors: list[str]) -> bytes:
    if isinstance(value, (bytes, bytearray)):
        secret = bytes(value)
    elif isinstance(value, str):
        secret = value.encode("utf-8")
    else:
        _err(errors, path, "密钥必须是字符串或 bytes")
        return b""
    if not secret:
        _err(errors, path, "密钥不得为空")
    return secret


def _parse_secret_b64(value: Any, path: str, errors: list[str]) -> bytes:
    if not isinstance(value, str) or not value:
        _err(errors, path, "secret_b64 必须是非空 base64 字符串")
        return b""
    try:
        secret = base64.b64decode(value.encode("ascii"), validate=True)
    except Exception:  # noqa: BLE001 — 错误只报字段名，绝不回显值
        _err(errors, path, "secret_b64 不是合法 base64")
        return b""
    if not secret:
        _err(errors, path, "secret_b64 解码为空")
    return secret


def _origins(raw: Any, path: str, errors: list[str], *, default: list[str]) -> frozenset[str]:
    items = default if raw is None else raw
    if isinstance(items, str):
        items = [items]
    if not isinstance(items, (list, tuple, set, frozenset)):
        _err(errors, path, "origins 必须是 instance_id 列表")
        return frozenset()
    out: set[str] = set()
    for i, item in enumerate(items):
        iid = _instance(item, f"{path}[{i}]", errors)
        if iid:
            out.add(iid)
    if not out:
        _err(errors, path, "至少需要一个合法 origin_instance")
    return frozenset(out)


def _normalize_caps(raw: Any, path: str, errors: list[str]) -> dict[str, dict]:
    out: dict[str, dict] = {k: {"available": False} for k in TRANSPORT_CAP_KEYS}
    if raw is None:
        return out
    if isinstance(raw, list):
        items = []
        for i, item in enumerate(raw):
            if isinstance(item, dict) and isinstance(item.get("type"), str):
                items.append((item["type"], {k: v for k, v in item.items() if k != "type"}))
            else:
                _err(errors, f"{path}[{i}]", "transport_caps 列表项须为带 type 的对象")
        raw = dict(items)
    if not isinstance(raw, dict):
        _err(errors, path, "transport_caps 必须是对象或带 type 的列表")
        return out
    for key, value in raw.items():
        if key not in TRANSPORT_CAP_KEYS:
            continue
        if isinstance(value, bool):
            out[key] = {"available": value}
        elif isinstance(value, dict):
            out[key] = dict(value)
        elif value is None:
            out[key] = {"available": False}
        else:
            _err(errors, f"{path}.{key}", "能力项必须是对象或布尔值")
    return out


def _parse_transports(raw: Any, path: str, errors: list[str]) -> dict[str, Any]:
    if raw is None:
        return {}
    if isinstance(raw, list):
        out: dict[str, Any] = {}
        for i, item in enumerate(raw):
            if isinstance(item, dict) and isinstance(item.get("type"), str):
                out[item["type"]] = {k: v for k, v in item.items() if k != "type"}
            else:
                _err(errors, f"{path}[{i}]", "transports 列表项须为带 type 的对象")
        return out
    if not isinstance(raw, dict):
        _err(errors, path, "transports 必须是对象或列表")
        return {}
    return dict(raw)


def _peer_items(raw_peers: Any, errors: list[str]) -> list[tuple[str, dict]]:
    if raw_peers is None:
        _err(errors, "peers", "开启联邦必须显式配置非空对端白名单")
        return []
    if isinstance(raw_peers, dict):
        items: list[tuple[str, dict]] = []
        for key, val in raw_peers.items():
            if isinstance(val, dict):
                d = dict(val)
                d.setdefault("instance_id", key)
            elif isinstance(val, str):
                d = {"instance_id": val}
            else:
                _err(errors, f"peers.{key}", "对端配置必须是对象或 instance_id 字符串")
                continue
            items.append((str(key), d))
        return items
    if isinstance(raw_peers, (list, tuple)):
        items = []
        for i, val in enumerate(raw_peers):
            if isinstance(val, str):
                items.append((val, {"instance_id": val}))
            elif isinstance(val, dict):
                pid = val.get("instance_id") or val.get("id") or f"#{i}"
                items.append((str(pid), dict(val)))
            else:
                _err(errors, f"peers[{i}]", "对端配置必须是对象或 instance_id 字符串")
        return items
    _err(errors, "peers", "peers 必须是对象或列表")
    return []


def _parse_peers(raw: dict, local_id: str, errors: list[str],
                 default_priority: tuple[str, ...]) -> tuple[dict[str, PeerConfig], dict[str, frozenset[str]]]:
    peers: dict[str, PeerConfig] = {}
    principals: dict[str, set[str]] = {}
    for key, item in _peer_items(raw.get("peers"), errors):
        pid = _instance(item.get("instance_id"), f"peers.{key}.instance_id", errors)
        if not pid:
            continue
        if pid == local_id:
            _err(errors, f"peers.{key}.instance_id", "对端不能是本实例自身")
            continue
        if pid in peers:
            _err(errors, f"peers.{key}.instance_id", f"重复对端 {pid!r}")
            continue
        origins = _origins(item.get("allowed_origins", item.get("origins")),
                           f"peers.{key}.allowed_origins", errors, default=[pid])
        principal = item.get("bridge_principal") or item.get("principal") or ""
        if not isinstance(principal, str):
            _err(errors, f"peers.{key}.bridge_principal", "必须是字符串")
            principal = ""
        priority = item.get("transport_priority", default_priority)
        if isinstance(priority, str):
            priority = (priority,)
        if not isinstance(priority, (list, tuple)):
            _err(errors, f"peers.{key}.transport_priority", "必须是字符串列表")
            priority = default_priority
        prio = tuple(str(x) for x in priority if str(x) in TRANSPORT_CAP_KEYS and str(x) != "direct_v6")
        if not prio:
            prio = default_priority
        host = _connect_host(item.get("broker_host") or item.get("target_broker_host") or "",
                             f"peers.{key}.broker_host", errors, default="")
        port = _int_value(item.get("broker_port", item.get("target_broker_port")),
                          f"peers.{key}.broker_port", errors, default=0, lo=0, hi=65535)
        protocol = str(item.get("protocol") or raw.get("protocol") or "mqtt5")
        if protocol not in ("mqtt5", "MQTTv5", "5"):
            _err(errors, f"peers.{key}.protocol", "仅支持 MQTT5（MQTT 3.1.1 丢 UserProperty 必须拒握手）")
            protocol = "mqtt5"
        peer = PeerConfig(
            instance_id=pid,
            allowed_origins=origins,
            bridge_principal=principal,
            transport_priority=prio,
            transports=_parse_transports(item.get("transports", item.get("transport_caps")),
                                         f"peers.{key}.transports", errors),
            broker_host=host,
            broker_port=port,
            bridge_username=str(item.get("bridge_username") or item.get("username") or ""),
            bridge_password=str(item.get("bridge_password") or item.get("password") or ""),
            bridge_password_file=str(item.get("bridge_password_file") or item.get("password_file") or ""),
            protocol="mqtt5",
        )
        peers[pid] = peer
        # 仅对端显式 bridge_principal 绑定其 origins；不再生成 pid/bridge-<pid> 自证别名。
        if principal:
            principals.setdefault(principal, set()).update(origins)
    # 顶层 bridge_principals 映射（principal -> origins）
    bp = raw.get("bridge_principals")
    if isinstance(bp, dict):
        for principal, origins_raw in bp.items():
            if not isinstance(principal, str) or not principal:
                _err(errors, "bridge_principals", "principal 必须是非空字符串")
                continue
            origins = _origins(origins_raw, f"bridge_principals.{principal}", errors,
                               default=[])
            if origins:
                principals.setdefault(principal, set()).update(origins)
    elif bp is not None:
        _err(errors, "bridge_principals", "必须是 principal -> origins 映射")
    top_principal = raw.get("bridge_principal")
    if top_principal not in (None, "") and not isinstance(top_principal, str):
        _err(errors, "bridge_principal", "必须是字符串")
    if not peers:
        _err(errors, "peers", "开启联邦至少需要一个合法对端")
    return peers, {k: frozenset(v) for k, v in principals.items()}


def _key_items(raw: dict, errors: list[str]) -> list[tuple[str, Any, str]]:
    """收集顶层与 peer 级密钥：(path, raw_item, default_origin)."""
    out: list[tuple[str, Any, str]] = []
    top = raw.get("bridge_keys", raw.get("keys"))
    if isinstance(top, dict):
        for kid, val in top.items():
            out.append((f"bridge_keys.{kid}", val if isinstance(val, dict) else {"secret": val}, ""))
    elif isinstance(top, list):
        for i, val in enumerate(top):
            out.append((f"bridge_keys[{i}]", val, ""))
    elif top is not None:
        _err(errors, "bridge_keys", "必须是列表或 kid->secret 映射")
    peers_raw = raw.get("peers")
    if isinstance(peers_raw, list):
        peer_entries = [(str((p or {}).get("instance_id") or (p or {}).get("id") or i), p)
                        for i, p in enumerate(peers_raw) if isinstance(p, dict)]
    elif isinstance(peers_raw, dict):
        peer_entries = [(str(k), v) for k, v in peers_raw.items() if isinstance(v, dict)]
    else:
        peer_entries = []
    for pid, p in peer_entries:
        keys = p.get("bridge_keys", p.get("keys"))
        if isinstance(keys, dict):
            for kid, val in keys.items():
                out.append((f"peers.{pid}.bridge_keys.{kid}",
                            val if isinstance(val, dict) else {"secret": val}, pid))
        elif isinstance(keys, list):
            for i, val in enumerate(keys):
                out.append((f"peers.{pid}.bridge_keys[{i}]", val, pid))
    return out


def _parse_keys(raw: dict, local_id: str, errors: list[str]) -> tuple[tuple[BridgeKey, ...], dict[str, tuple[bytes, set[str]]]]:
    keys: list[BridgeKey] = []
    by_kid: dict[str, tuple[bytes, set[str]]] = {}
    for path, item, default_origin in _key_items(raw, errors):
        if not isinstance(item, dict):
            _err(errors, path, "密钥项必须是对象")
            continue
        kid = item.get("kid")
        if not isinstance(kid, str) or not _KID_RE.fullmatch(kid):
            _err(errors, f"{path}.kid", "kid 必须匹配 ^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")
            continue
        secret = b""
        if item.get("secret_b64") is not None:
            secret = _parse_secret_b64(item.get("secret_b64"), f"{path}.secret_b64", errors)
        elif item.get("secret") is not None:
            secret = _parse_secret(item.get("secret"), f"{path}.secret", errors)
        revoked_raw, active_raw = item.get("revoked"), item.get("active")
        if revoked_raw is not None and not isinstance(revoked_raw, bool):
            _err(errors, f"{path}.revoked", "必须是布尔值")
        if active_raw is not None and not isinstance(active_raw, bool):
            _err(errors, f"{path}.active", "必须是布尔值")
        revoked = bool(revoked_raw is True or active_raw is False)
        if not secret and not revoked:
            _err(errors, f"{path}.secret", "未撤销密钥必须提供非空 secret")
        origins_raw = item.get("origins", item.get("allowed_origins"))
        default = [default_origin] if default_origin else [local_id]
        origins = _origins(origins_raw, f"{path}.origins", errors, default=default)
        if any(k.kid == kid for k in keys):
            _err(errors, f"{path}.kid", f"重复 kid {kid!r}")
            continue
        key = BridgeKey(kid=kid, secret=secret, origins=origins, revoked=revoked)
        keys.append(key)
        if not revoked and secret and origins:
            by_kid[kid] = (secret, set(origins))
    active = [k for k in keys if not k.revoked and k.secret]
    if not active:
        _err(errors, "bridge_keys", "至少需要一个未撤销且带 secret 的桥密钥")
    return tuple(keys), by_kid


def _extract_bridge_creds(raw: dict, errors: list[str]) -> tuple[str, str, str, str]:
    creds = raw.get("bridge_credentials")
    creds = creds if isinstance(creds, dict) else {}
    bridge = raw.get("bridge")
    bridge = bridge if isinstance(bridge, dict) else {}
    username = (raw.get("bridge_username") or creds.get("username")
                or bridge.get("username") or "")
    password = (raw.get("bridge_password") or creds.get("password")
                or bridge.get("password") or "")
    password_file = (raw.get("bridge_password_file") or creds.get("password_file")
                     or bridge.get("password_file") or "")
    principal = (raw.get("bridge_principal") or creds.get("principal")
                 or bridge.get("principal") or "")
    if not isinstance(username, str) or not username.strip():
        _err(errors, "bridge_credentials.username", "桥凭据用户名缺失或为空")
        username = ""
    if not isinstance(password, str):
        _err(errors, "bridge_credentials.password", "必须是字符串")
        password = ""
    if not isinstance(password_file, str):
        _err(errors, "bridge_credentials.password_file", "必须是字符串")
        password_file = ""
    if not password and not password_file:
        _err(errors, "bridge_credentials.password", "桥凭据密码缺失（password 或 password_file 至少其一）")
    if password == "" and password_file == "":
        pass
    elif password == "" and password_file.strip() == "":
        _err(errors, "bridge_credentials.password_file", "密码文件路径不得为空")
    if not isinstance(principal, str):
        _err(errors, "bridge_principal", "必须是字符串")
        principal = ""
    return username, password, password_file, principal


def load_federation_config(raw: dict, *, local_instance_id: str) -> FederationConfig:
    """加载并严格校验联邦配置；关闭态不要求对端/密钥/凭据。"""
    if raw is None:
        raw = {}
    if not isinstance(raw, dict):
        raise FederationConfigError(["config: 必须是 JSON 对象"])
    errors: list[str] = []
    enabled = _bool_value(raw.get("enabled"), "enabled", errors, default=False)
    local_id = local_instance_id if isinstance(local_instance_id, str) else ""
    if not local_id:
        _err(errors, "local_instance_id", "必须是非空 instance_id")
        local_id = "local"
    label = raw.get("instance_label") or raw.get("label") or ""
    if not isinstance(label, str):
        _err(errors, "instance_label", "必须是字符串")
        label = ""
    if not enabled:
        # 默认关闭：保留安全缺省，不做对端/密钥/凭据强制校验；但已解析字段的错误不得被吞。
        listen_off = _bind_host(raw.get("listen_host", raw.get("bind_host")),
                                "listen_host", errors) if raw.get("listen_host") is not None else "127.0.0.1"
        caps_off = _normalize_caps(raw.get("transport_caps"), "transport_caps", errors)
        if errors:
            raise FederationConfigError(errors)
        return FederationConfig(
            enabled=False,
            instance_id=local_id if local_id else "local",
            instance_label=label,
            listen_host=listen_off,
            transport_caps=caps_off,
        )
    iid = _instance(local_id, "local_instance_id", errors)
    if iid == "local":
        _err(errors, "local_instance_id", "联邦开启态禁止 instance_id='local'（须持久化 inst-<12hex> 或显式合法 id）")
    raw_iid = raw.get("instance_id")
    if raw_iid is not None:
        ri = _instance(raw_iid, "instance_id", errors)
        if ri and iid and ri != iid:
            _err(errors, "instance_id", f"与 local_instance_id 不一致（{ri!r} != {iid!r}）")
    priority_raw = raw.get("transport_priority", DEFAULT_TRANSPORT_PRIORITY)
    if isinstance(priority_raw, str):
        priority_raw = (priority_raw,)
    if not isinstance(priority_raw, (list, tuple)):
        _err(errors, "transport_priority", "必须是字符串列表")
        priority_raw = DEFAULT_TRANSPORT_PRIORITY
    priority = tuple(str(x) for x in priority_raw
                     if str(x) in TRANSPORT_CAP_KEYS and str(x) != "direct_v6")
    if not priority:
        priority = DEFAULT_TRANSPORT_PRIORITY
    max_hops = _int_value(raw.get("max_hops"), "max_hops", errors, default=DEFAULT_MAX_HOPS,
                          lo=1, hi=16)
    listen_host = _bind_host(raw.get("listen_host", raw.get("bind_host", raw.get("listen_address"))),
                             "listen_host", errors)
    listen_port = _int_value(raw.get("listen_port", raw.get("bridge_port")),
                             "listen_port", errors, default=0, lo=0, hi=65535)
    ws_port = _int_value(raw.get("ws_listen_port", raw.get("ws_port")),
                         "ws_listen_port", errors, default=0, lo=0, hi=65535)
    broker_host = _connect_host(raw.get("broker_host", raw.get("local_broker_host")),
                                "broker_host", errors)
    broker_port = _int_value(raw.get("broker_port", raw.get("local_broker_port")),
                             "broker_port", errors, default=1883, lo=1, hi=65535)
    protocol = str(raw.get("protocol") or raw.get("mqtt_protocol") or "mqtt5")
    if protocol not in ("mqtt5", "MQTTv5", "5"):
        _err(errors, "protocol", "仅支持 MQTT5（MQTT 3.1.1 丢 UserProperty 必须拒握手）")
        protocol = "mqtt5"
    peers, principals = _parse_peers(raw, iid or local_id, errors, priority)
    keys, by_kid = _parse_keys(raw, iid or local_id, errors)
    if iid and not any((not k.revoked) and k.secret and iid in k.origins for k in keys):
        _err(errors, "bridge_keys", f"开启联邦至少需要一把未撤销且 origins 含本实例 {iid!r} 的签名密钥")
    username, password, password_file, principal = _extract_bridge_creds(raw, errors)
    caps = _normalize_caps(raw.get("transport_caps"), "transport_caps", errors)
    if errors:
        raise FederationConfigError(errors)
    return FederationConfig(
        enabled=True,
        instance_id=iid,
        instance_label=label,
        peers=peers,
        bridge_keys=keys,
        keys_by_kid=by_kid,
        principal_origins=principals,
        bridge_username=username,
        bridge_password=password,
        bridge_password_file=password_file,
        bridge_principal=principal,
        listen_host=listen_host,
        listen_port=listen_port,
        ws_listen_port=ws_port,
        broker_host=broker_host,
        broker_port=broker_port,
        max_hops=max_hops,
        transport_priority=priority,
        transport_caps=caps,
        protocol="mqtt5",
    )


__all__ = [
    "TRANSPORT_CAP_KEYS", "DEFAULT_TRANSPORT_PRIORITY", "DEFAULT_MAX_HOPS",
    "FederationConfigError", "BridgeKey", "PeerConfig", "FederationConfig",
    "load_federation_config",
]
