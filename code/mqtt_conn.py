"""统一 MQTT 连接工厂（批31 T2 / 契约 B）。

席位侧所有连接/扫描/诊断的唯一入口：URL 解析、凭据读取、严格 TLS/mTLS、
异步 CONNACK 四态分类。本模块只依赖 stdlib + paho-mqtt==2.1.0（零新增依赖）。

设计边界：
  · 不 import common_config（避免环）：Config 以 duck-typing 消费；
  · 密码与私钥只在内存中传给 paho，绝不进入日志/异常文本/doctor 输出；
  · `connect_and_wait` 把 paho 的「TCP/WS 已连上但 CONNACK 拒绝」显式归类，
    不让鉴权失败退化成 10s 超时。
"""
from __future__ import annotations

import os
import ssl
import threading
import uuid
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

CONN_OK = "OK"
CONN_NET_UNREACHABLE = "NET_UNREACHABLE"
CONN_TLS_CERT_INVALID = "TLS_CERT_INVALID"
CONN_AUTH_REJECTED = "AUTH_REJECTED"

_SCHEMES = ("tcp", "ws", "wss", "tls", "mqtts")
_DEFAULT_PORTS = {"tcp": 1883, "ws": 80, "wss": 443, "tls": 8883, "mqtts": 8883}
_TLS_SCHEMES = ("wss", "tls", "mqtts")
_ENC_BEGIN = "-----BEGIN ENCRYPTED PRIVATE KEY-----"


@dataclass(frozen=True)
class BrokerEndpoint:
    scheme: str
    host: str
    port: int
    ws_path: str = ""


@dataclass
class ConnectResult:
    ok: bool
    code: str
    detail: str
    reason: str = ""


def _url_hint(text: str) -> str:
    """报错用脱敏提示：只保留 scheme://host，绝不回显 userinfo/query/path 原串。"""
    try:
        parts = urlsplit(str(text))
        scheme = (parts.scheme or "?").lower()
        host = parts.hostname or "?"
        if scheme in _SCHEMES and host != "?":
            return f"{scheme}://{host}"
    except Exception:  # noqa: BLE001 畸形 URL 一律走通用脱敏提示
        pass
    return "broker url（已脱敏）"


def parse_broker_url(url: str) -> BrokerEndpoint:
    """解析 tcp/ws/wss/tls/mqtts URL；非法即 ValueError（load_config 会转成 rc2）。"""
    text = str(url or "").strip()
    if not text:
        raise ValueError("broker url 为空")
    try:
        parts = urlsplit(text)
    except ValueError:
        raise ValueError(
            f"broker url 无法解析（{_url_hint(text)}）——检查 scheme/host/端口格式") from None
    scheme = parts.scheme.lower()
    if scheme not in _SCHEMES:
        raise ValueError(
            f"broker url 的 scheme 非法：{scheme or '（空）'!r}——"
            "只支持 tcp:// / ws:// / wss:// / tls:// / mqtts://")
    if parts.username is not None or parts.password is not None:
        raise ValueError("broker url 禁止携带 userinfo（username/password@host）——"
                         "凭据请走 username/password_file/password_env 字段")
    host = parts.hostname
    if not host:
        raise ValueError(f"broker url 缺少主机（{_url_hint(text)}）")
    if any(ch.isspace() for ch in host):
        raise ValueError(f"broker url 主机含空白：{host!r}")
    try:
        port = parts.port
    except ValueError:
        raise ValueError(f"broker url 端口非法（{_url_hint(text)}）") from None
    if port is None:
        port = _DEFAULT_PORTS[scheme]
    if not (1 <= int(port) <= 65535):
        raise ValueError(f"broker url 端口越界：{port}（允许 1..65535）")
    if parts.query or parts.fragment:
        raise ValueError(f"broker url 不允许 query/fragment（{_url_hint(text)}）")
    path = parts.path or ""
    if scheme in ("tcp", "tls", "mqtts"):
        if path not in ("", "/"):
            raise ValueError(f"{scheme}:// 不支持 path（{_url_hint(text)}）")
        ws_path = ""
    else:
        ws_path = path or "/mqtt"
        if not ws_path.startswith("/"):
            ws_path = "/" + ws_path
    return BrokerEndpoint(scheme, host, int(port), ws_path)


def effective_endpoint(cfg) -> BrokerEndpoint:
    """cfg 当前生效的连接端点；profile 未解析时显式失败（不静默回落 1883）。"""
    url = str(getattr(cfg, "broker_url", "") or "").strip()
    if url:
        return parse_broker_url(url)
    profile = str(getattr(cfg, "broker_profile", "") or "").strip()
    if profile:
        raise ValueError(
            f"broker profile={profile!r} 尚未解析（批31 T3 环境区落地后生效）")
    host = str(getattr(cfg, "host", "127.0.0.1") or "127.0.0.1")
    try:
        port = int(getattr(cfg, "port", 1883))
    except (TypeError, ValueError):
        raise ValueError(f"broker port 非法：{getattr(cfg, 'port', None)!r}") from None
    return BrokerEndpoint("tcp", host, port, "")


def _expand_secret_path(cfg, path: str) -> Path:
    """凭据/证书相对路径基准 = config_base_dir（绝不相对 CWD）。"""
    p = Path(str(path)).expanduser()
    if p.is_absolute():
        return p
    base = getattr(cfg, "config_base_dir", None)
    if base is None:
        raise ValueError(f"相对路径 {path!r} 缺少配置目录基准（config_base_dir）")
    return Path(base) / p


def _read_text_secret(cfg, path: str, label: str) -> str:
    real = _expand_secret_path(cfg, path)
    try:
        # 用 read_bytes+decode：避免 read_text 的通用换行把孤立 \r 吞成 \n。
        raw = real.read_bytes().decode("utf-8")
    except (OSError, UnicodeError) as exc:
        raise ValueError(f"{label} 读取失败：{real}（{type(exc).__name__}）") from None
    if raw.startswith("\ufeff"):
        raw = raw[1:]
    # 只剥末尾一个换行：不能用 .strip()——含首尾空格的合法密码必须原样保留。
    if raw.endswith("\r\n"):
        raw = raw[:-2]
    elif raw.endswith("\n"):
        raw = raw[:-1]
    if raw == "":
        raise ValueError(f"{label} 为空：{real}")
    return raw


def read_password(cfg) -> str:
    """读取账密；只报字段/变量名，不含密码原文。"""
    file_ref = str(getattr(cfg, "broker_password_file", "") or "").strip()
    env_ref = str(getattr(cfg, "broker_password_env", "") or "").strip()
    if file_ref and env_ref:
        raise ValueError("password_file 与 password_env 不能同时配置（同层双真源）")
    if env_ref:
        val = os.environ.get(env_ref)
        if val is None or val == "":
            raise ValueError(f"环境变量 {env_ref} 未设置或为空")
        return val
    if file_ref:
        return _read_text_secret(cfg, file_ref, "password_file")
    return ""


def _assert_file(cfg, ref: str, label: str) -> Path:
    real = _expand_secret_path(cfg, ref)
    if not real.is_file():
        raise ValueError(f"{label} 不存在：{real}")
    return real


def _assert_client_key_usable(cfg) -> None:
    ref = str(getattr(cfg, "broker_client_key", "") or "").strip()
    if not ref:
        return
    real = _assert_file(cfg, ref, "client_key")
    try:
        head = real.read_text(encoding="utf-8", errors="replace")[:4096]
    except OSError as exc:
        raise ValueError(f"client_key 读取失败：{real}（{exc}）") from None
    if _ENC_BEGIN in head:
        raise ValueError(
            "client_key 是加密私钥（BEGIN ENCRYPTED PRIVATE KEY）——"
            "paho 无法交互解密，请改用未加密私钥或系统证书库方式")


def make_client(cfg, *, client_id: str, protocol=mqtt.MQTTv5,
                reconnect_on_failure: bool = True,
                manual_ack: bool = False,
                connect_timeout: float | None = None) -> mqtt.Client:
    """按 cfg 生效端点创建 paho Client（不连接）；可选设置 socket connect_timeout。"""
    ep = effective_endpoint(cfg)
    transport = "websockets" if ep.scheme in ("ws", "wss") else "tcp"
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
        protocol=protocol,
        transport=transport,
        reconnect_on_failure=reconnect_on_failure,
    )
    # paho 2.1.0 无构造参数 suppress_exceptions：实例属性兜底防回调异常杀死
    # 网络线程；入站回调仍有显式 isinstance/try 守卫（不依赖本属性吞错）。
    client.suppress_exceptions = True
    if manual_ack:
        # 连接全生命周期固定 manual_ack=True（配合统一默认 ack 包装器，禁来回切换）
        client.manual_ack_set(True)
    if connect_timeout is not None:
        client.connect_timeout = float(connect_timeout)
    if transport == "websockets":
        client.ws_set_options(path=ep.ws_path or "/mqtt")

    ca = str(getattr(cfg, "broker_ca_cert", "") or "").strip()
    cert = str(getattr(cfg, "broker_client_cert", "") or "").strip()
    key = str(getattr(cfg, "broker_client_key", "") or "").strip()
    if bool(cert) != bool(key):
        raise ValueError("client_cert 与 client_key 必须成对配置")
    if ep.scheme not in _TLS_SCHEMES:
        if ca or cert or key:
            raise ValueError(
                f"TLS/mTLS 字段仅支持 wss:// / tls:// / mqtts://（当前 scheme={ep.scheme}）——"
                "明文 tcp/ws 上配置证书会被拒绝，请显式改加密 scheme")
    else:
        ca_path = str(_assert_file(cfg, ca, "ca_cert")) if ca else None
        cert_path = str(_assert_file(cfg, cert, "client_cert")) if cert else None
        key_path = str(_assert_file(cfg, key, "client_key")) if key else None
        _assert_client_key_usable(cfg)
        try:
            client.tls_set(ca_certs=ca_path, certfile=cert_path, keyfile=key_path,
                           cert_reqs=ssl.CERT_REQUIRED)
        except (ssl.SSLError, OSError, ValueError) as exc:
            # 不回显证书内容/私钥路径细节；调用方统一按配置错误 rc3。
            raise ValueError(
                f"TLS 证书/私钥加载失败（{type(exc).__name__}）——"
                "检查 ca_cert/client_cert/client_key 格式与权限") from None
        client.tls_insecure_set(False)

    username = str(getattr(cfg, "broker_username", "") or "").strip()
    password = read_password(cfg)
    if username:
        client.username_pw_set(username, password or None)
    elif password:
        raise ValueError("配置了 password_file/password_env 但缺少 username")
    return client


def _reason_ok(reason_code) -> bool:
    if isinstance(reason_code, int):
        return reason_code == 0
    return str(reason_code) in ("Success", "0")


def _abort(client) -> None:
    """连接前/握手失败路径的兜底关闭（paho 未进入 loop，disconnect 不适用）。"""
    sock = getattr(client, "_sock", None)
    if sock is not None:
        try:
            sock.close()
        except Exception:  # noqa: BLE001
            pass
        try:
            client._sock = None
        except Exception:  # noqa: BLE001
            pass


def _shutdown(client, started: bool) -> None:
    try:
        client.disconnect()
    except Exception:  # noqa: BLE001 未连上/已断开时不阻塞失败路径
        pass
    if started:
        try:
            client.loop_stop()
        except Exception:  # noqa: BLE001
            pass


def connect_and_wait(client, cfg, *, keepalive: float | None = None,
                     clean_start: bool = True, properties=None,
                     timeout: float = 5.0) -> ConnectResult:
    """连接并同步等待 CONNACK；返回四态结果。

    成功时 loop 已启动、`on_connect` 已恢复为调用方原回调，client 保持连接；
    失败时已断开/停 loop，并给出稳定 code（不抛裸 socket 异常）。
    """
    ep = effective_endpoint(cfg)
    display = redact_broker_display(cfg)
    ka = int(keepalive if keepalive is not None
             else getattr(cfg, "keepalive", 30))
    orig = client.on_connect
    state: dict = {}
    done = threading.Event()

    def _invoke_orig(*args) -> None:
        if not callable(orig):
            return
        try:
            orig(*args)
        except Exception:  # noqa: BLE001 用户回调异常不得破坏连接判定
            pass

    def _on_connect(cl, userdata, flags, reason_code, *rest) -> None:
        props = rest[0] if rest else None
        if not done.is_set():
            state["ok"] = _reason_ok(reason_code)
            state["reason"] = str(reason_code)
            done.set()
        _invoke_orig(cl, userdata, flags, reason_code, props)
    client.on_connect = _on_connect

    # 批60 PRE-06：把 timeout 下传至 socket connect（paho `connect_timeout` 属性），
    # 使 TCP SYN 黑洞在建连阶段即有界失败，而非先卡 paho 默认 5s。禁改全局默认超时。
    ct = max(0.05, float(timeout))
    try:
        client.connect_timeout = ct
    except (RuntimeError, ValueError):
        pass

    try:
        rc = client.connect(ep.host, ep.port, keepalive=ka,
                            clean_start=clean_start, properties=properties)
    except ssl.SSLCertVerificationError as exc:
        client.on_connect = orig
        _abort(client)
        return ConnectResult(False, CONN_TLS_CERT_INVALID,
                             f"{display}：证书校验失败（{type(exc).__name__}）")
    except ssl.SSLError as exc:
        client.on_connect = orig
        _abort(client)
        text = str(exc).lower()
        code = (CONN_TLS_CERT_INVALID
                if ("certificate verify failed" in text
                    or "hostname mismatch" in text
                    or "self-signed" in text)
                else CONN_NET_UNREACHABLE)
        return ConnectResult(False, code,
                             f"{display}：TLS 失败（{type(exc).__name__}）")
    except (OSError, ValueError) as exc:
        client.on_connect = orig
        _abort(client)
        return ConnectResult(False, CONN_NET_UNREACHABLE,
                             f"{display}：{type(exc).__name__}: {exc}")
    if rc is not None and int(rc) != 0:
        client.on_connect = orig
        _abort(client)
        return ConnectResult(False, CONN_NET_UNREACHABLE,
                             f"{display}：connect rc={int(rc)}")

    started = False
    try:
        client.loop_start()
        started = True
        done.wait(timeout)
    except Exception as exc:  # noqa: BLE001
        client.on_connect = orig
        _shutdown(client, started)
        return ConnectResult(False, CONN_NET_UNREACHABLE,
                             f"{display}：连接线程异常（{type(exc).__name__}）")
    client.on_connect = orig
    if not done.is_set():
        _shutdown(client, started)
        return ConnectResult(False, CONN_NET_UNREACHABLE,
                             f"{display}：CONNACK 超时（{timeout:g}s）")
    if not state.get("ok"):
        _shutdown(client, started)
        return ConnectResult(False, CONN_AUTH_REJECTED,
                             f"{display}：CONNACK 拒绝（{state.get('reason')}）",
                             state.get("reason", ""))
    return ConnectResult(True, CONN_OK,
                         f"{display}：CONNACK Success（{state.get('reason')}）")


def probe_broker(cfg, timeout: float = 5.0) -> ConnectResult:
    """只读探活：临时 client_id、clean_start、SEI=0；不订阅/不发 card/不抢 holder。"""
    client = make_client(cfg, client_id=f"agentc-probe-{uuid.uuid4().hex[:10]}",
                         reconnect_on_failure=False)
    props = Properties(PacketTypes.CONNECT)
    props.SessionExpiryInterval = 0
    result = connect_and_wait(client, cfg, keepalive=getattr(cfg, "keepalive", 30),
                              clean_start=True, properties=props, timeout=timeout)
    if result.ok:
        _shutdown(client, True)
    return result


def broker_group_key(cfg) -> tuple:
    """菜单/状态扫描分组键：同端点同组；不含凭据，避免把密码拼进键。"""
    try:
        ep = effective_endpoint(cfg)
    except ValueError:
        return ("invalid", str(getattr(cfg, "broker_profile", "") or ""),
                str(getattr(cfg, "host", "")), int(getattr(cfg, "port", 0) or 0))
    return (ep.scheme, ep.host, ep.port, ep.ws_path)


def redact_broker_display(cfg) -> str:
    """可展示的 broker 摘要：无 userinfo、无密码；ws/wss/tls/mqtts 带 scheme，裸 TCP 不拼 /mqtt。"""
    try:
        ep = effective_endpoint(cfg)
    except ValueError:
        return f"{getattr(cfg, 'host', '?')}:{getattr(cfg, 'port', '?')}"
    if ep.scheme == "tcp":
        return f"{ep.host}:{ep.port}"
    if ep.scheme in ("tls", "mqtts"):
        return f"{ep.scheme}://{ep.host}:{ep.port}"
    return f"{ep.scheme}://{ep.host}:{ep.port}{ep.ws_path or '/mqtt'}"
