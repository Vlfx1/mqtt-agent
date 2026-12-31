"""批63 T3：双 Broker + ACL 联邦测试夹具（`FULL_ONLY` 合并复用）。

真实启动本机 `mosquitto 2.1.x` 两实例（独立随机高位端口/临时目录/账密/ACL），
供 `b63_v2_federation_e2e.py` 同时跑 `V-3-4` ACL 越权腿与（T2 合流后）
`FederationBridge` 跨实例端到端腿。所有临时文件落 `env.tmp` 子目录；
缺 mosquitto 显式抛 `CaseError` 不 skip；`stop()` 杀进程树并等待退出。
"""
from __future__ import annotations

import base64
import hashlib
import os
import shutil
import socket
import subprocess
import time
from pathlib import Path

from matrix.core import CaseError

FORBIDDEN_PORTS = {1883, 9001, 8619}
DEFAULT_USERS = {
    "observer": "obs-pass",
    "seat-a": "seat-a-pass",
    "seat-b": "seat-b-pass",
    "bridge-a": "bridge-a-pass",
    "bridge-b": "bridge-b-pass",
}
INST_A = "inst-a"
INST_B = "inst-b"


def find_mosquitto() -> str:
    cand = shutil.which("mosquitto")
    if cand:
        return cand
    for p in (r"C:\Program Files\mosquitto\mosquitto.exe",
              "/usr/sbin/mosquitto", "/usr/local/sbin/mosquitto"):
        if Path(p).is_file():
            return p
    raise CaseError("找不到 mosquitto 可执行文件（V-6-3 要求 mosquitto 2.1.x，严禁 skip）")


def find_passwd() -> str | None:
    cand = shutil.which("mosquitto_passwd")
    if cand:
        return cand
    for p in (r"C:\Program Files\mosquitto\mosquitto_passwd.exe",
              "/usr/bin/mosquitto_passwd", "/usr/local/bin/mosquitto_passwd"):
        if Path(p).is_file():
            return p
    return None


def free_port() -> int:
    for _ in range(40):
        s = socket.socket()
        try:
            s.bind(("127.0.0.1", 0))
            port = int(s.getsockname()[1])
        finally:
            s.close()
        if port not in FORBIDDEN_PORTS and port >= 20000:
            return port
    raise CaseError("无法分配高位空闲端口（严避 1883/9001/8619）")


def _hash_password(pw: str) -> str:
    salt = os.urandom(12)
    dk = hashlib.pbkdf2_hmac("sha512", pw.encode("utf-8"), salt, 1000, dklen=64)
    return (f"$7$1000${base64.b64encode(salt).decode('ascii')}"
            f"${base64.b64encode(dk).decode('ascii')}")


def write_passwd(path: Path, users: dict[str, str] | None = None) -> Path:
    users = dict(users or DEFAULT_USERS)
    exe = find_passwd()
    if exe:
        first = True
        for user, pw in users.items():
            argv = [exe, "-b"] + (["-c"] if first else []) + [str(path), user, pw]
            r = subprocess.run(argv, capture_output=True, text=True, timeout=30)
            if r.returncode != 0:
                raise CaseError(f"mosquitto_passwd 失败：{r.returncode} {r.stderr[-300:]}")
            first = False
    else:
        lines = [f"{u}:{_hash_password(pw)}" for u, pw in users.items()]
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    raw = path.read_bytes().replace(b"\r\n", b"\n")
    if raw.startswith(b"\xef\xbb\xbf"):
        raw = raw[3:]
    path.write_bytes(raw)
    return path


def acl_text() -> str:
    return f"""# 批63 V-3-4 最小权限 ACL（匿名无任何业务主题权限）
user observer
topic read v2/#

user seat-a
topic readwrite v2/{INST_A}/ns%2Fspace/tasks/seat-a/#
topic read v2/{INST_A}/ns%2Fspace/agents/+/card
topic read v2/{INST_A}/ns%2Fspace/groups/+/messages

user seat-b
topic readwrite v2/{INST_B}/ns%2Fspace/tasks/seat-b/#
topic read v2/{INST_B}/ns%2Fspace/agents/+/card
topic read v2/{INST_B}/ns%2Fspace/groups/+/messages

user bridge-a
topic write v2/{INST_A}/#
topic read v2/{INST_B}/#

user bridge-b
topic write v2/{INST_B}/#
topic read v2/{INST_A}/#
"""


def acl_errors(text: str) -> list[str]:
    """静态 ACL 模板守门（供红锚使用；真实权限另由 Mosquitto 实机断言）。"""
    errs = []
    for needle in ("user bridge-a", f"topic write v2/{INST_A}/#",
                   f"topic read v2/{INST_B}/#", "user seat-a",
                   f"topic readwrite v2/{INST_A}/ns%2Fspace/tasks/seat-a/#"):
        if needle not in text:
            errs.append(f"ACL 缺 {needle}")
    for bad in ("topic write #", "topic write v2/#", "topic readwrite #"):
        if bad in text:
            errs.append(f"ACL 过度授权：{bad}")
    return errs


def _write_conf(path: Path, port: int, passwd: Path, acl: Path, log_path: Path) -> None:
    path.write_text(
        f"listener {port} 127.0.0.1\n"
        "allow_anonymous true\n"
        f"password_file {passwd.as_posix()}\n"
        f"acl_file {acl.as_posix()}\n"
        "persistence false\n"
        f"log_dest file {log_path.as_posix()}\n",
        encoding="utf-8")


def _wait_port(port: int, timeout: float = 8.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.3):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def _paho():
    import paho.mqtt.client as mqtt
    return mqtt


def _new_client(tag: str):
    mqtt = _paho()
    return mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                       client_id=f"b63-fed-{tag}-{time.time_ns() % 100000000}",
                       protocol=mqtt.MQTTv5)


def _connect(port: int, user: str | None, password: str | None,
             tag: str, timeout: float = 3.0):
    c = _new_client(tag)
    got = {}
    c.on_connect = lambda cl, u, f, rc, props=None: got.setdefault(
        "rc", getattr(rc, "value", rc))
    if user is not None:
        c.username_pw_set(user, password)
    try:
        c.connect("127.0.0.1", port, keepalive=10)
    except Exception as exc:
        raise CaseError(f"MQTT 连接异常（{tag}）：{type(exc).__name__}: {exc}") from exc
    c.loop_start()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and "rc" not in got:
        time.sleep(0.03)
    if "rc" not in got:
        try: c.disconnect()
        except Exception: pass
        try: c.loop_stop()
        except Exception: pass
        raise CaseError(f"MQTT CONNACK 超时（{tag}）")
    if got.get("rc") != 0:
        try: c.disconnect()
        except Exception: pass
        try: c.loop_stop()
        except Exception: pass
        raise CaseError(f"MQTT 连接失败（{tag}）：rc={got.get('rc')}")
    return c


def _publish(port: int, user: str | None, password: str | None,
             topic: str, payload: str, tag: str) -> dict:
    c = _connect(port, user, password, tag)
    result = {"ok": False, "timeout": False, "error": ""}
    try:
        info = c.publish(topic, payload, qos=1)
        try:
            info.wait_for_publish(timeout=0.5)
            result["ok"] = bool(info.is_published())
        except Exception as exc:
            result["timeout"] = True
            result["error"] = type(exc).__name__
        time.sleep(0.04)
    except Exception as exc:
        result["error"] = type(exc).__name__
    finally:
        try: c.disconnect()
        except Exception: pass
        try: c.loop_stop()
        except Exception: pass
    return result


class DualBrokerFixture:
    """双 Mosquitto + 账密 + ACL；context manager 保证 stop/cleanup。"""

    def __init__(self, base_tmp: Path, *, users: dict[str, str] | None = None):
        self.base_tmp = Path(base_tmp)
        self.users = dict(users or DEFAULT_USERS)
        self.dir = self.base_tmp / f"b63-fed-{time.time_ns() % 1000000}"
        self.ports: list[int] = []
        self.procs: list[subprocess.Popen] = []
        self.logs: list[Path] = []
        self.passwd: Path | None = None
        self.acl: Path | None = None
        self._started = False

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.stop()
        self.cleanup()
        return False

    def start(self) -> "DualBrokerFixture":
        exe = find_mosquitto()
        self.dir.mkdir(parents=True, exist_ok=True)
        self.passwd = write_passwd(self.dir / "passwd", self.users)
        self.acl = self.dir / "acl"
        self.acl.write_text(acl_text(), encoding="utf-8")
        try:
            for idx, inst in enumerate((INST_A, INST_B)):
                port = free_port()
                while port in self.ports:
                    port = free_port()
                self.ports.append(port)
                conf = self.dir / f"broker-{idx}.conf"
                log_path = self.dir / f"broker-{idx}.log"
                _write_conf(conf, port, self.passwd, self.acl, log_path)
                fh = open(log_path, "wb")
                proc = subprocess.Popen([exe, "-c", str(conf)], cwd=str(self.dir),
                                        stdout=fh, stderr=subprocess.STDOUT)
                fh.close()
                self.procs.append(proc)
                self.logs.append(log_path)
                if not _wait_port(port):
                    raise CaseError(f"mosquitto 实例 {inst} 未在端口 {port} 就绪")
        except Exception:
            self.stop()
            self.cleanup()
            raise
        self._started = True
        return self

    def stop(self) -> None:
        for proc in self.procs:
            if proc.poll() is None:
                try:
                    proc.terminate()
                except OSError:
                    pass
        deadline = time.monotonic() + 3.0
        for proc in self.procs:
            while proc.poll() is None and time.monotonic() < deadline:
                time.sleep(0.05)
            if proc.poll() is None:
                try:
                    proc.kill()
                except OSError:
                    pass
                try:
                    proc.wait(timeout=2.0)
                except Exception:
                    pass
        self._started = False

    def cleanup(self) -> None:
        shutil.rmtree(self.dir, ignore_errors=True)

    def assert_no_orphans(self) -> None:
        live = [p.pid for p in self.procs if p.poll() is None]
        if live:
            raise CaseError(f"双 Broker 夹具残留孤儿进程：{live}")


def _observer(port: int, users: dict[str, str]):
    c = _connect(port, "observer", users["observer"], f"obs-{port}")
    seen: list[tuple[str, bytes]] = []
    c.on_message = lambda cl, u, m: seen.append((m.topic, bytes(m.payload)))
    c.subscribe("v2/#", qos=1)
    time.sleep(0.08)
    return c, seen


def _seen(seen, topic: str, payload: str, timeout: float = 1.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if any(t == topic and p == payload.encode("utf-8") for t, p in seen):
            return True
        time.sleep(0.02)
    return False


def run_acl_leg(fx: DualBrokerFixture) -> dict:
    """V-3-4：真实 Mosquitto+ACL 越权拒绝/合法放行断言。"""
    users = fx.users
    port_a, port_b = fx.ports
    obs_a, seen_a = _observer(port_a, users)
    obs_b, seen_b = _observer(port_b, users)
    def pub(*args):
        res = _publish(*args)
        if res.get("timeout") or res.get("error"):
            raise CaseError(f"ACL 腿发布异常/超时（防假绿）：{args[-1]} {res}")
        return res
    try:
        own_a = f"v2/{INST_A}/ns%2Fspace/tasks/seat-a/inbox"
        other_card = f"v2/{INST_A}/ns%2Fspace/agents/seat-b/card"
        cross_b = f"v2/{INST_B}/ns%2Fspace/tasks/seat-b/inbox"
        same_prefix = f"v2/{INST_A}2/ns%2Fspace/tasks/seat-a/inbox"
        own_b = f"v2/{INST_B}/ns%2Fspace/tasks/seat-b/inbox"
        pub(port_a, None, None, own_a, "bad-anon", "anon-a")
        pub(port_a, "seat-a", users["seat-a"], own_a, "ok-seat-a", "seat-a")
        if not _seen(seen_a, own_a, "ok-seat-a"):
            raise CaseError("ACL 合法 seat-a 发布未被观察者收到")
        pub(port_a, "seat-a", users["seat-a"], other_card, "bad-card", "seat-a-card")
        pub(port_a, "seat-a", users["seat-a"], cross_b, "bad-cross", "seat-a-cross")
        pub(port_a, "bridge-a", users["bridge-a"], same_prefix, "bad-prefix", "bridge-prefix")
        pub(port_a, "bridge-a", users["bridge-a"], cross_b, "bad-bridge-write", "bridge-write")
        pub(port_a, "bridge-a", users["bridge-a"], own_a, "ok-bridge-a", "bridge-a")
        if not _seen(seen_a, own_a, "ok-bridge-a"):
            raise CaseError("ACL 合法 bridge-a 发布未被观察者收到")
        pub(port_b, "seat-b", users["seat-b"], own_b, "ok-seat-b", "seat-b")
        if not _seen(seen_b, own_b, "ok-seat-b"):
            raise CaseError("ACL 合法 seat-b 发布未被观察者收到")
        pub(port_b, "seat-b", users["seat-b"], own_a, "bad-seat-b-cross", "seat-b-cross")
        time.sleep(0.15)
        bad = [p for t, p in seen_a if p in (b"bad-anon", b"bad-card", b"bad-cross",
                                             b"bad-prefix", b"bad-bridge-write")]
        bad += [p for t, p in seen_b if p in (b"bad-seat-b-cross",)]
        if bad:
            raise CaseError(f"ACL 越权发布被放行：{[p.decode() for p in bad]}")
        return {"allowed": 3, "denied": 6}
    finally:
        for c in (obs_a, obs_b):
            try: c.disconnect()
            except Exception: pass
            try: c.loop_stop()
            except Exception: pass


def run_bridge_leg(fx: DualBrokerFixture, tmp: Path, *, archive=None) -> dict:
    """T2 合流后跑 FederationBridge 双 Broker 端到端腿；未合流时由调用方决定是否允许缺失。"""
    try:
        import federation_config as fc
        import federation_bridge as fb
    except Exception as exc:  # noqa: BLE001
        raise CaseError(f"FederationBridge 模块不可用：{type(exc).__name__}: {exc}")
    import inspect
    ctor = list(inspect.signature(fb.FederationBridge).parameters)
    fwd = list(inspect.signature(fb.FederationBridge.forward_outbound).parameters)
    if "archive" not in ctor or "on_deliver" not in ctor:
        raise CaseError(f"FederationBridge 构造签名不符：{ctor}")
    if fwd[:4] != ["self", "target_instance", "topic_kind", "inner"]:
        raise CaseError(f"FederationBridge.forward_outbound 签名不符：{fwd}")
    users = fx.users
    port_a, port_b = fx.ports
    keys = [
        {"kid": "k-a", "secret": "secret-a", "origins": [INST_A]},
        {"kid": "k-b", "secret": "secret-b", "origins": [INST_B]},
    ]
    def _raw(local_id, local_port, local_user, peer_id, peer_port, peer_user,
             peer_principal):
        return {
            "enabled": True, "instance_id": local_id,
            "broker_host": "127.0.0.1", "broker_port": local_port,
            "bridge_username": local_user,
            "bridge_password": users[local_user],
            "bridge_principal": local_user,
            "bridge_keys": keys,
            "peers": [{
                "instance_id": peer_id,
                "broker_host": "127.0.0.1", "broker_port": peer_port,
                "bridge_username": peer_user,
                "bridge_password": users[peer_user],
                "bridge_principal": peer_principal,
                "allowed_origins": [peer_id],
                "transport_priority": ["relay"],
                "transports": {"relay": {"online": True,
                                          "broker_host": "127.0.0.1",
                                          "broker_port": peer_port}},
            }],
        }
    cfg_a = fc.load_federation_config(
        _raw(INST_A, port_a, "bridge-a", INST_B, port_b, "bridge-a", "bridge-b"),
        local_instance_id=INST_A)
    cfg_b = fc.load_federation_config(
        _raw(INST_B, port_b, "bridge-b", INST_A, port_a, "bridge-b", "bridge-a"),
        local_instance_id=INST_B)
    delivered_b = []
    delivered_a = []
    bridge_a = fb.FederationBridge(cfg_a, archive=archive,
                                   on_deliver=lambda inner, meta: delivered_a.append((inner, meta)))
    bridge_b = fb.FederationBridge(cfg_b, archive=archive,
                                   on_deliver=lambda inner, meta: delivered_b.append((inner, meta)))
    try:
        bridge_b.start()
        bridge_a.start()
        inner = {"v": 2, "id": "a" * 32, "origin_instance": INST_A,
                 "from": "seat-a", "from_ns": "ns/space", "to": "seat-b",
                 "to_seat": "seat-b", "ns": "ns/space",
                 "body": "hello", "ts_ms": 1700000000000}
        res = bridge_a.forward_outbound(INST_B, "tasks", inner)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not delivered_b:
            time.sleep(0.05)
        if not delivered_b:
            raise CaseError(f"FederationBridge 跨实例投递未到达：{res} audit={bridge_a.audit_events[-3:]}")
        got_inner = delivered_b[0][0]
        if got_inner.get("origin_instance") != INST_A or got_inner.get("id") != inner["id"]:
            raise CaseError(f"跨实例投递丢失 origin/id：{got_inner}")
        # 群聊跨实例投递（room_key/mentions 保留）
        inner_g = {"v": 2, "id": "c" * 32, "origin_instance": INST_A,
                   "from": "seat-a", "from_ns": "ns/space", "room": "default",
                   "ns": "ns/space", "body": "group hello", "ts_ms": 1700000000002,
                   "mentions": [f"{INST_B}:ns/space/seat-b"], "mention_all": False}
        bridge_a.forward_outbound(INST_B, "group", inner_g)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and len(delivered_b) < 2:
            time.sleep(0.05)
        if len(delivered_b) < 2 or delivered_b[1][0].get("id") != inner_g["id"]:
            raise CaseError(f"跨实例群聊投递未到达：delivered={len(delivered_b)}")
        # 验签失败 + 防环：不得进入业务投递
        import federation_crypto as fcr
        signed = fcr.sign_inner_payload(inner, secret=b"secret-a", kid="k-a")
        route = fcr.new_route_header(INST_A, max_hops=4)
        before_b = len(delivered_b)
        bad_inner = dict(signed, body="tampered")
        bad_env = fb.encode_federation_envelope(fcr.canonical_json_bytes(bad_inner), route)
        res_bad = bridge_b.receive_envelope(bad_env, bridge_principal="bridge-a")
        if res_bad.get("ok") or len(delivered_b) != before_b:
            raise CaseError(f"验签失败消息被投递：{res_bad}")
        loop_route = dict(route, seen_instances=[INST_B])
        loop_env = fb.encode_federation_envelope(fcr.canonical_json_bytes(signed), loop_route)
        res_loop = bridge_b.receive_envelope(loop_env, bridge_principal="bridge-a")
        if res_loop.get("ok") or len(delivered_b) != before_b:
            raise CaseError(f"环路消息被投递：{res_loop}")
        # 重连后继续投递
        bridge_b.stop()
        bridge_b.start()
        time.sleep(0.2)
        inner_r = {"v": 2, "id": "d" * 32, "origin_instance": INST_A,
                   "from": "seat-a", "from_ns": "ns/space", "to": "seat-b",
                   "to_seat": "seat-b", "ns": "ns/space",
                   "body": "after reconnect", "ts_ms": 1700000000003}
        bridge_a.forward_outbound(INST_B, "tasks", inner_r)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and len(delivered_b) < before_b + 1:
            time.sleep(0.05)
        if len(delivered_b) < before_b + 1:
            raise CaseError("FederationBridge 重连后投递未恢复")
        # 反方向（B -> A）验证双向桥订阅与 ACL 白名单
        inner_b = {"v": 2, "id": "b" * 32, "origin_instance": INST_B,
                   "from": "seat-b", "from_ns": "ns/space", "to": "seat-a",
                   "to_seat": "seat-a", "ns": "ns/space",
                   "body": "pong", "ts_ms": 1700000000001}
        res2 = bridge_b.forward_outbound(INST_A, "tasks", inner_b)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not delivered_a:
            time.sleep(0.05)
        if not delivered_a:
            raise CaseError(f"FederationBridge 反向投递未到达：{res2} audit={bridge_b.audit_events[-3:]}")
        from v2_addressing import advance_vector_cursor
        advances = {}
        for inner_msg, _meta in delivered_b + delivered_a:
            origin = str(inner_msg.get("origin_instance") or "")
            advances[origin] = advances.get(origin, 0) + 1
        vec = {}
        for origin, seq in advances.items():
            vec = advance_vector_cursor(vec, origin, seq)
        if set(vec) != {INST_A, INST_B} or vec.get(INST_A, 0) < 1 or vec.get(INST_B, 0) < 1:
            raise CaseError(f"跨实例游标推进不符：{vec}")
        if advance_vector_cursor(vec, INST_A, 0).get(INST_A) != vec[INST_A]:
            raise CaseError(f"跨实例游标回退：{vec}")
        return {"delivered": len(delivered_b) + len(delivered_a), "cursor": vec}
    finally:
        try:
            bridge_a.stop()
        except Exception:
            pass
        try:
            bridge_b.stop()
        except Exception:
            pass
