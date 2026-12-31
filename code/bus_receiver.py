"""批 60 共享入站接收内核（T1 落地）：载荷解析/回调护栏/回执/manual_ack 与重连。

仅依赖 stdlib + paho + `common_config`/`common_proto`（不 import 旧守护/facade），
`agentd_receiver.py` 保留薄 re-export 兼容旧导入路径。
"""
from __future__ import annotations

import json
import sys
import threading
from dataclasses import replace

from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

from common_config import (Config, _validate_agent_id, _validate_namespace,
                           now_iso)
from common_proto import (PersistError, build_message, dumps, results_topic,
                          validate_response_topic)
from node_identity import resolve_instance_id

# stdout 原子写锁：paho 网络线程与主线程并发输出时防止「块内插行」。
_OUT_LOCK = threading.Lock()


def emit_block(lines: list[str]) -> None:
    """整块单次原子写：一次 `write` + 一次 `flush`（末尾显式 `\n`）。"""
    with _OUT_LOCK:
        sys.stdout.write("\n".join(lines) + "\n")
        sys.stdout.flush()


def log(cfg: Config, text: str) -> None:
    line = f"{now_iso()} {text}"
    emit_block([line])
    try:
        with open(cfg.log_path(), "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    except OSError:
        pass


def parse_object_payload(raw, *, topic: str = "", on_error=None):
    """入站 JSON → dict；非 UTF-8/坏 JSON/非对象一律记录并返回 None（fail-closed）。"""
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        if on_error is not None:
            on_error(f"坏消息已丢弃 topic={topic} err={exc}")
        return None
    if not isinstance(payload, dict):
        if on_error is not None:
            on_error(f"非对象消息已丢弃 topic={topic} type={type(payload).__name__}")
        return None
    return payload


def sender_id_of(payload: dict, *, result_default: bool = False):
    """入站信封 from 校验；非法返回 None（result 分支允许缺省为 result）。"""
    raw = payload.get("from")
    if result_default and not raw:
        raw = "result"
    try:
        return _validate_agent_id(str(raw or ""))
    except ValueError:
        return None


def guard_message_callback(callback, on_error=None):
    """paho on_message 顶层兜底：任何异常记日志不逃逸到网络线程。"""
    def _safe(client, userdata, message):
        try:
            return callback(client, userdata, message)
        except Exception as exc:  # noqa: BLE001 — 回调异常绝不杀死收件线程
            if on_error is not None:
                try:
                    on_error(f"消息处理异常已丢弃 topic={getattr(message, 'topic', '?')}"
                             f" err={type(exc).__name__}: {exc}")
                except Exception:  # noqa: BLE001
                    pass
    return _safe


def publish_reply(client, cfg: Config, raw, original: dict, body: str) -> None:
    """向正确的 topic 发应答（agentd / pull / webui 共用一份实现）。

    优先级：MQTT5 Response Topic 属性（经 `validate_response_topic` 白名单校验，
    非法/跨请求重定向回落对端标准 results）> 对端 results topic。
    """
    resp_topic = None
    try:
        resp_topic = getattr(raw.properties, "ResponseTopic", None)
    except AttributeError:
        resp_topic = None
    if not isinstance(original, dict):
        log(cfg, "回执已跳过：原信不是对象")
        return
    try:
        from_id = _validate_agent_id(str(original.get("from") or ""))
    except ValueError as exc:
        log(cfg, f"回执已跳过：原信 from 非法（{exc}）")
        return
    target_ns = str(original.get("from_ns") or cfg.namespace)
    if target_ns != cfg.namespace:
        try:
            _validate_namespace(target_ns)
        except ValueError:
            target_ns = cfg.namespace
    default_target = (results_topic(replace(cfg, namespace=target_ns), from_id)
                      if target_ns != cfg.namespace else results_topic(cfg, from_id))
    target = validate_response_topic(
        resp_topic, local_ns=cfg.namespace, from_ns=target_ns,
        msg_id=str(original.get("id") or ""), sender_id=from_id,
        local_instance=resolve_instance_id(cfg),
        from_instance=original.get("origin_instance") or original.get("from_instance")
    ) or default_target
    msg = build_message(cfg, from_id, body,
                        reply_to=original.get("id"),
                        kind=("ack" if str(body).startswith("ack:") else None))
    props = None
    try:
        corr = getattr(raw.properties, "CorrelationData", None)
        if corr:
            props = Properties(PacketTypes.PUBLISH)
            props.CorrelationData = corr
    except AttributeError:
        props = None
    client.publish(target, dumps(msg), qos=1, properties=props)


def wrap_manual_ack(handler, *, on_persist_error=None, on_error=None):
    """manual_ack 统一默认 ack 包装器（连接全生命周期固定 manual_ack=True）。

    正常返回 / 非 `PersistError` 异常 ⇒ 出口调 `client.ack`；仅 `PersistError`
    跳过 ack 并回调 `on_persist_error` 通知外部 supervisor。
    """
    def _wrapped(client, userdata, msg):
        should_ack = True
        try:
            handler(client, userdata, msg)
        except PersistError:
            should_ack = False
            if on_persist_error is not None:
                try:
                    on_persist_error()
                except Exception:  # noqa: BLE001
                    pass
        except Exception as exc:  # noqa: BLE001 — 非落库异常照常丢弃并 ack
            if on_error is not None:
                try:
                    on_error(f"消息处理异常已丢弃 topic={getattr(msg, 'topic', '?')}"
                             f" err={type(exc).__name__}: {exc}")
                except Exception:  # noqa: BLE001
                    pass
        ack_fn = getattr(client, "ack", None)
        if should_ack and callable(ack_fn):
            try:
                ack_fn(msg.mid, msg.qos)
            except Exception as exc:  # noqa: BLE001
                if on_error is not None:
                    try:
                        on_error(f"manual_ack 发送异常：{type(exc).__name__}")
                    except Exception:  # noqa: BLE001
                        pass
    return _wrapped


class ReconnectSupervisor:
    """`PersistError` 外部重连执行器：后台守护线程串行断连 → 停 loop → 持久会话重连。"""

    def __init__(self, client, connect_fn, *, on_log=None,
                 base_delay: float = 0.5, max_delay: float = 5.0):
        self.client = client
        self.connect_fn = connect_fn
        self.on_log = on_log or (lambda _s: None)
        self.base_delay = float(base_delay)
        self.max_delay = float(max_delay)
        self.reconnects = 0
        self._stop = threading.Event()
        self._trigger = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()

    def _say(self, text: str) -> None:
        try:
            self.on_log(text)
        except Exception:  # noqa: BLE001
            pass

    def request_reconnect(self) -> None:
        """非阻塞触发入口（供 manual_ack 包装器在网络回调线程内调用）。"""
        with self._lock:
            if self._stop.is_set():
                return
            self._trigger.set()
            if self._thread is None or not self._thread.is_alive():
                t = threading.Thread(
                    target=self._run, name="persist-ack-reconnect", daemon=True)
                t.start()
                self._thread = t

    def _run(self) -> None:
        while not self._stop.is_set():
            if not self._trigger.wait(0.2):
                continue
            self._trigger.clear()
            if self._stop.is_set():
                return
            self._cycle()

    def _cycle(self) -> None:
        delay = self.base_delay
        while not self._stop.is_set():
            for action in (self.client.disconnect, self.client.loop_stop):
                try:
                    action()
                except Exception:  # noqa: BLE001
                    pass
            if self._stop.is_set():
                return
            try:
                ok = self.connect_fn()
                ok = self.client.is_connected() if ok is None else bool(ok)
            except Exception as exc:  # noqa: BLE001
                ok = False
                self._say(f"持久化拒 ack 重连尝试异常：{type(exc).__name__}")
            if self._stop.is_set():
                return
            if ok:
                self.reconnects += 1
                # 不在此 clear _trigger：触发清除只在 _run 的 wait 醒来后、_cycle 之前做，
                # 本轮重连期间新到的 PersistError 触发保留到下一轮立即再跑一轮重连
                self._say("持久化失败拒 ack：外部持久会话重连完成，等待 broker 重投")
                return
            self._stop.wait(delay)
            delay = min(self.max_delay, max(0.05, delay * 2))

    def stop(self, timeout: float = 8.0) -> None:
        with self._lock:
            self._stop.set()
            self._trigger.set()
            t = self._thread
        if t is not None and t.is_alive() and threading.current_thread() is not t:
            try:
                t.join(timeout=timeout)
            except RuntimeError:
                pass


def attach_manual_ack(client, handler, *, connect_fn, on_log=None) -> ReconnectSupervisor:
    """为消费端 client 开启固定 manual_ack 并挂上默认 ack 包装器与外部 supervisor。"""
    set_ma = getattr(client, "manual_ack_set", None)
    if callable(set_ma):
        set_ma(True)
    sup = ReconnectSupervisor(client, connect_fn, on_log=on_log)
    client.on_message = wrap_manual_ack(
        handler, on_persist_error=sup.request_reconnect, on_error=on_log)
    return sup


__all__ = [
    "ReconnectSupervisor",
    "attach_manual_ack",
    "emit_block",
    "guard_message_callback",
    "log",
    "parse_object_payload",
    "publish_reply",
    "sender_id_of",
    "wrap_manual_ack",
]
