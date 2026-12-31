"""极薄测试层 MQTT 收信夹具（批 65 T1 / V-1-1 / D-1=A）。

纯测试层实现：零 import 退役模块（不依赖 `common`/`pull`/`agentd`/`hooks`），
只使用现行 `common_config`、`common_proto`、`common_store`、`bus_receiver`、
`mqtt_conn` 与 `v2_addressing`。支持 `v2/` 与过渡 1.x 主题参数化（`both` 兼容两边），
用于替换 T1 保留矩阵格的旧 `pull` 子进程与 T2 合流后的收信夹具。

作为脚本运行（子进程）：
    python tests/matrix/v2_test_receiver.py -c <toml> [--deliver]
        [--timeout 45] [--topic-mode both|v2|1x] [--persistent]
"""
from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

_HERE = Path(__file__).resolve()
_TESTS = _HERE.parent.parent
for _p in (str(_TESTS), str(_TESTS.parent / "code")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

_RUNTIME_LOADED = False


def _load_runtime() -> None:
    """惰性加载 code/ 运行期模块（防无 code/ 的隔离矩阵入口导入 CASEST 报错）。"""
    global _RUNTIME_LOADED
    if _RUNTIME_LOADED:
        return
    global mqtt, PacketTypes, Properties
    global parse_object_payload, publish_reply, sender_id_of, load_config
    global card_payload, card_topic, confirmed_ids_from, dumps, group_replied_ids_from
    global inbox_topic, kind_tag, parse_group_topic, presence_refresh, replied_ids_from
    global resolve_kind, results_topic, status_payload, status_props, status_topic
    global Store, connect_and_wait, make_client
    global build_v2_business_topic, encode_ns_topic, parse_v2_business_topic
    import paho.mqtt.client as mqtt  # noqa: E402
    from paho.mqtt.packettypes import PacketTypes  # noqa: E402
    from paho.mqtt.properties import Properties  # noqa: E402
    from bus_receiver import (  # noqa: E402
        parse_object_payload, publish_reply, sender_id_of,
    )
    from common_config import load_config  # noqa: E402
    from common_proto import (  # noqa: E402
        card_payload, card_topic, confirmed_ids_from, dumps, group_replied_ids_from,
        inbox_topic, kind_tag, parse_group_topic, presence_refresh, replied_ids_from,
        resolve_kind, results_topic, status_payload, status_props, status_topic,
    )
    from common_store import Store  # noqa: E402
    from mqtt_conn import connect_and_wait, make_client  # noqa: E402
    from v2_addressing import (  # noqa: E402
        build_v2_business_topic, encode_ns_topic, parse_v2_business_topic,
    )
    _RUNTIME_LOADED = True


def _instance_of(cfg) -> str:
    try:
        from node_identity import resolve_instance_id  # 批65 T2 单源解析
    except ImportError:
        resolve_instance_id = None
    if resolve_instance_id is not None:
        return resolve_instance_id(cfg)
    raw = str(getattr(cfg, "instance_id", "") or "").strip()
    if not raw:
        raw = os.environ.get("MQTT_AGENT_INSTANCE_ID", "").strip() or "local"
    if len(raw) < 2:
        raw = "local"
    return raw


def _v2_topic(cfg, *parts: str) -> str:
    _load_runtime()
    return build_v2_business_topic(_instance_of(cfg), cfg.namespace, *parts)


def topics_for(cfg, mode: str = "both") -> dict:
    """返回 `{inbox, results, groups, card, status}` 主题（按模式取并集）。"""
    _load_runtime()
    modes = ("v2", "1x") if mode == "both" else (mode,)
    topics = {
        "inbox": set(), "results": set(), "groups": set(),
        "card": set(), "status": set(),
    }
    for m in modes:
        if m == "v2":
            topics["inbox"].add(_v2_topic(cfg, "tasks", cfg.agent_id, "inbox"))
            topics["results"].add(_v2_topic(cfg, "tasks", cfg.agent_id, "results"))
            ns_enc = encode_ns_topic(cfg.namespace)
            topics["groups"].add(
                f"v2/{_instance_of(cfg)}/{ns_enc}/groups/+/messages")
            topics["card"].add(_v2_topic(cfg, "agents", cfg.agent_id, "card"))
            topics["status"].add(_v2_topic(cfg, "agents", cfg.agent_id, "status"))
        else:
            topics["inbox"].add(inbox_topic(cfg))
            topics["results"].add(results_topic(cfg))
            topics["groups"].add(f"{cfg.namespace}/groups/+/messages")
            topics["card"].add(card_topic(cfg))
            topics["status"].add(status_topic(cfg))
    # both 模式额外纳入 canonical（相持期由 common_proto 决定默认），
    # 单模式严格按参数订阅，防 v2/1x 参数化退化成混订阅。
    if mode == "both":
        topics["inbox"].add(inbox_topic(cfg))
        topics["results"].add(results_topic(cfg))
        topics["groups"].add(f"{cfg.namespace}/groups/+/messages")
        topics["card"].add(card_topic(cfg))
        topics["status"].add(status_topic(cfg))
    return topics


def group_room_of(topic: str, cfg) -> str | None:
    """topic 若属本 ns 群聊则返回 room，否则 None（兼容 1.x 与 v2 6 段）。"""
    _load_runtime()
    room = parse_group_topic(topic, cfg.namespace)
    if room is not None:
        return room
    try:
        inst, ns, parts = parse_v2_business_topic(topic)
    except Exception:
        return None
    if ns != cfg.namespace or parts != ("groups",) + parts[1:]:
        return None
    if len(parts) == 3 and parts[0] == "groups" and parts[2] == "messages":
        return parts[1]
    return None


def _confirm_group_replied(store, cfg, payload: dict) -> int:
    """群消息携带 reply_to 且非本席自发时，仅核销群聊账（不 ack/不入私信）。"""
    _load_runtime()
    try:
        ids = group_replied_ids_from(payload, cfg.agent_id, cfg.namespace)
    except Exception:
        return 0
    if not ids:
        return 0
    mid = str(payload.get("id") or "")
    keep = []
    for rid in ids:
        try:
            row = store.pending_row(rid)
        except Exception:
            row = None
        if row is not None and str(row[0]).startswith("group:"):
            keep.append(rid)
    return store.mark_replied([(rid, mid) for rid in keep]) if keep else 0


class TestReceiver:
    """单席位极薄收信器（测试层）：收信落库/回执/核销/呈递。"""

    def __init__(self, cfg, *, deliver: bool = False, timeout: float | None = 45.0,
                 topic_mode: str = "both", exit_on_message: bool = True,
                 out=None, quiet: bool = False):
        _load_runtime()
        self.cfg = cfg
        self.deliver = bool(deliver)
        self.timeout = timeout
        self.topic_mode = topic_mode
        self.exit_on_message = bool(exit_on_message)
        self.out = out if out is not None else sys.stdout
        self.quiet = bool(quiet)
        self.store = Store(cfg.inbox_db())
        self.topics = topics_for(cfg, topic_mode)
        self.client = None
        self.presented = threading.Event()
        self.stop_event = threading.Event()
        self.ready = threading.Event()
        self._pending_subs: dict[int, str] = {}
        self._done_subs = 0
        self._lock = threading.Lock()

    def log(self, text: str) -> None:
        if self.quiet:
            return
        try:
            self.out.write(text + "\n")
            self.out.flush()
        except Exception:
            pass

    def _subscribe_all(self) -> None:
        self._pending_subs.clear()
        for label in ("inbox", "results", "groups"):
            for topic in sorted(self.topics[label]):
                _, mid = self.client.subscribe(topic, qos=1)
                self._pending_subs[mid] = label
        self._done_subs = 0

    def _announce(self, online: bool) -> None:
        try:
            payloads = {
                "card": dumps(card_payload(self.cfg)),
                "status": dumps(status_payload(
                    self.cfg, online=online,
                    holder=f"{os.getpid()}-v2rx")),
            }
            props = status_props(self.cfg)
            for label in ("card", "status"):
                for topic in sorted(self.topics[label]):
                    self.client.publish(topic, payloads[label], qos=1,
                                        retain=True, properties=props)
        except Exception:
            pass

    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        if str(reason_code) not in ("Success", "0"):
            self.log(f"连接被拒：{reason_code}")
            return
        self._subscribe_all()

    def _on_subscribe(self, client, userdata, mid, reason_codes=None, properties=None):
        with self._lock:
            self._pending_subs.pop(mid, None)
            self._done_subs += 1
            all_done = not self._pending_subs and self._done_subs > 0
        if all_done and not self.ready.is_set():
            self.ready.set()
            self._announce(True)
            self.log(f"pull 已挂起：{self.cfg.agent_id} @ "
                     f"{self.cfg.host}:{self.cfg.port}（v2_test_receiver）")

    def _present(self, payload: dict, *, label: str = "") -> None:
        mid = str(payload.get("id") or "")
        ts = payload.get("ts") or ""
        body = str(payload.get("body") or "")
        if self.deliver:
            try:
                self.store.mark_read([mid])
                self.store.mark_delivered([mid])
            except Exception:
                pass
        p = dict(payload)
        p.setdefault("ts", ts)
        self.log(f"[{ts}] {mid[:8] or '?'} {p.get('from')} -> "
                 f"{self.cfg.agent_id}{label}")
        for line in body.splitlines() or [""]:
            self.log(f"    {line}")
        if mid:
            self.log(f"完整 id: {mid}（reply 可直接用前 8 位）")
        self.presented.set()

    def _on_message(self, client, userdata, m):
        try:
            self._handle_message(client, m)
        except Exception as exc:  # noqa: BLE001 — 测试夹具记日志不炸网络线程
            self.log(f"接收异常：{type(exc).__name__}: {exc}")

    def _handle_message(self, client, m) -> None:
        topic = str(getattr(m, "topic", "") or "")
        payload = parse_object_payload(
            m.payload, topic=topic, on_error=self.log)
        if payload is None:
            return
        # 群聊：独立表，绝不入 messages/不 ack 私信
        room = group_room_of(topic, self.cfg)
        if room is not None:
            if sender_id_of(payload) is None:
                return
            try:
                self.store.add_group_message(payload, room=room)
                _confirm_group_replied(self.store, self.cfg, payload)
            except Exception as exc:  # noqa: BLE001
                self.log(f"群聊落库失败 room={room}：{exc}")
            return
        sender = sender_id_of(payload, result_default=(topic in self.topics["results"]))
        if sender is None:
            return
        if topic in self.topics["results"]:
            self.store.add({**payload, "from": sender}, via="result")
            self.store.confirm_pending(confirmed_ids_from(payload))
            return
        if topic not in self.topics["inbox"]:
            return
        if not str(payload.get("id") or "").strip():
            return
        if payload.get("from") == self.cfg.agent_id:
            mid = str(payload.get("id") or "")
            row = None
            try:
                row = self.store.pending_row(mid)
            except Exception:
                row = None
            if row is None or row[0] != self.cfg.agent_id or row[2] != 1:
                return
            is_new = self.store.add(payload, via="inbox")
            self.store.confirm_pending([mid])
            if not is_new or payload.get("wake") is False:
                return
            self._present(payload, label="〔交接信〕")
            return
        is_new = self.store.add(payload, via="inbox")
        self.store.confirm_pending(confirmed_ids_from(payload))
        replied = replied_ids_from(payload)
        if replied:
            self.store.mark_replied(
                [(rid, str(payload.get("id") or "")) for rid in replied])
        if getattr(self.cfg, "ack_on_receipt", True):
            try:
                publish_reply(client, self.cfg, m, payload,
                              f"ack:{payload.get('id')}")
            except Exception as exc:  # noqa: BLE001
                self.log(f"回执失败：{type(exc).__name__}: {exc}")
        if not is_new:
            return
        if payload.get("wake") is False:
            return
        label = kind_tag(resolve_kind(
            payload.get("kind"), via="inbox",
            body=str(payload.get("body") or ""),
            reply_to=payload.get("reply_to")))
        self._present(payload, label=label)

    def run(self) -> int:
        c = make_client(
            self.cfg,
            client_id=getattr(self.cfg, "daemon_client_id", "") or
            f"v2rx-{self.cfg.agent_id}",
            protocol=mqtt.MQTTv5, reconnect_on_failure=True)
        c.on_connect = self._on_connect
        c.on_subscribe = self._on_subscribe
        c.on_message = self._on_message
        self.client = c
        pidfile = None
        try:
            dd = Path(self.cfg.data_dir)
            dd.mkdir(parents=True, exist_ok=True)
            pidfile = dd / "receiver.pid"
            pidfile.write_text(f"{os.getpid()}|v2rx", encoding="utf-8")
        except Exception:
            pidfile = None
        props = Properties(PacketTypes.CONNECT)
        props.SessionExpiryInterval = int(
            getattr(self.cfg, "session_expiry_days", 7) * 86400)
        res = None
        try:
            res = connect_and_wait(
                c, self.cfg, keepalive=getattr(self.cfg, "keepalive", 30),
                clean_start=False, properties=props, timeout=6.0)
            if not res.ok:
                print(f"✗ 连不上 broker（{res.code}）：{res.detail}", file=sys.stderr)
                return 3
            deadline = (None if self.timeout in (None, float("inf"))
                        else time.monotonic() + float(self.timeout))
            rc = 4
            # 等订阅就绪（on_subscribe）后再进入循环；超时/退出二选一。
            while not self.stop_event.is_set():
                if self.exit_on_message and self.presented.is_set() and \
                        self.ready.is_set():
                    rc = 0
                    break
                if deadline is not None and time.monotonic() >= deadline:
                    rc = 4
                    break
                time.sleep(0.05)
            if self.stop_event.is_set() and self.presented.is_set():
                rc = 0
            return rc
        finally:
            if res is not None and res.ok:
                try:
                    self._announce(False)
                    time.sleep(0.05)
                except Exception:
                    pass
            try:
                c.disconnect()
            except Exception:
                pass
            try:
                c.loop_stop()
            except Exception:
                pass
            try:
                self.store.db.close()
            except Exception:
                pass
            if pidfile is not None:
                try:
                    if pidfile.read_text(encoding="utf-8").strip().startswith(f"{os.getpid()}|"):
                        pidfile.unlink()
                except Exception:
                    pass


def _parse_timeout(raw: str) -> float | None:
    text = str(raw).strip().lower()
    if text in ("inf", "infinite", "none", ""):
        return None
    val = float(text)
    return None if val == float("inf") else val


def main(argv: list[str] | None = None) -> int:
    _load_runtime()
    ap = argparse.ArgumentParser(add_help=True)
    ap.add_argument("-c", "--config", required=True)
    ap.add_argument("--deliver", action="store_true")
    ap.add_argument("--timeout", default="45")
    ap.add_argument("--topic-mode", choices=("both", "v2", "1x"), default="both")
    ap.add_argument("--persistent", action="store_true",
                    help="收到消息不退出（常驻收信，直至超时/终止）")
    ap.add_argument("--quiet", action="store_true")
    ns = ap.parse_args(argv)
    cfg = load_config(ns.config)
    rx = TestReceiver(
        cfg, deliver=ns.deliver, timeout=_parse_timeout(ns.timeout),
        topic_mode=ns.topic_mode, exit_on_message=not ns.persistent,
        quiet=ns.quiet)
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, lambda *_: rx.stop_event.set())
        except Exception:
            pass
    return rx.run()


# ── 矩阵测试层 helper（与旧 fixtures._pair_* 同签名，供 T1 保留格调用） ──

def receiver_command(env, cfg: Path, *, timeout: str = "45",
                     exit_on_message: bool = True, topic_mode: str = "both",
                     deliver: bool = True) -> list[str]:
    cmd = [
        env.python, str(_HERE), "-c", str(cfg), "--timeout", str(timeout),
        "--topic-mode", topic_mode,
    ]
    if deliver:
        cmd.append("--deliver")
    if not exit_on_message:
        cmd.append("--persistent")
    return cmd


def spawn_receiver(env, cfg: Path, *, timeout: str = "45",
                   exit_on_message: bool = True, topic_mode: str = "both",
                   deliver: bool = True, out_path: Path | None = None,
                   quiet: bool = False) -> subprocess.Popen:
    """后台拉起测试收信器（登记进 env.procs；默认落文件防无人读 PIPE 阻塞）。"""
    cmd = receiver_command(
        env, cfg, timeout=timeout, exit_on_message=exit_on_message,
        topic_mode=topic_mode, deliver=deliver)
    if quiet:
        cmd.append("--quiet")
    if out_path is None:
        out_path = env.tmp / f"v2rx-{Path(cfg).stem}-{os.getpid()}-{uuid.uuid4().hex[:6]}.log"
    fh = open(out_path, "w", encoding="utf-8")
    env.pending_files.append(fh)
    p = subprocess.Popen(
        cmd, stdout=fh, stderr=subprocess.STDOUT, text=True,
        encoding="utf-8", errors="replace", cwd=str(_TESTS.parent),
        env=env.subenv)
    p._v2_log_path = out_path
    env.procs.append(p)
    return p


def wait_receiver_ready(log_path: Path, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if "pull 已挂起" in log_path.read_text(encoding="utf-8", errors="replace"):
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"v2_test_receiver 未在 {timeout:g}s 内就绪（{log_path}）")


def _pair_receiver_pull(env, aid: str, cfg: Path, timeout: str = "45") -> subprocess.Popen:
    """兼容旧 fixtures 签名：挂一个单封呈递/退出收信器。"""
    p = spawn_receiver(env, cfg, timeout=timeout)
    _wait_online(env, cfg, aid)
    return p


def _wait_online(env, cfg: Path, aid: str, timeout: float = 20.0) -> None:
    from matrix.core import mqtt_peer_state
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if mqtt_peer_state(env, cfg, aid, settle=0.5) == "online":
                return
        except Exception:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"{aid} 在 {timeout}s 内未上线")


def _pair_keep_sender_alive(env, aid: str, cfg: Path, stop: list) -> None:
    """兼容旧 fixtures 签名：常驻收信器维持发信席能持续收 results ack。"""
    ready = threading.Event()

    def loop() -> None:
        while not stop:
            p = spawn_receiver(
                env, cfg, timeout="300", exit_on_message=False, deliver=True)
            try:
                _wait_online(env, cfg, aid, timeout=15)
            except Exception:
                pass
            ready.set()
            deadline = time.monotonic() + 300
            while not stop and time.monotonic() < deadline:
                if p.poll() is not None:
                    break
                time.sleep(0.2)
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except Exception:
                    p.kill()
            time.sleep(0.2)

    t = threading.Thread(target=loop, daemon=True)
    t.start()
    ready.wait(timeout=30)


def _pair_drain(proc: subprocess.Popen, timeout: float = 30) -> str:
    """兼容旧 fixtures 签名：等收信器退出并取回输出。"""
    log_path = getattr(proc, "_v2_log_path", None)
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
    if log_path is not None:
        try:
            return Path(log_path).read_text(encoding="utf-8", errors="replace")
        except OSError:
            return ""
    return proc.communicate()[0] or ""


if __name__ == "__main__":
    raise SystemExit(main())
