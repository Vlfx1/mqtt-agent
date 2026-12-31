#!/usr/bin/env python3
"""批31 T1 单测：真 mosquitto 跑 fail-closed 三组红锚。

覆盖（冻结契约 A / V-1-1）：
  1) passwd 缺失：生成器只产 1883-only conf，1883 匿名可连、WS 端口未监听；
  2) passwd 空文件：同上（空文件绝不能被当成"已配置"而放行 WS）；
  3) passwd 合法：WS 匿名与错密均被拒、正确账密可连、WS 与 1883 互通、
     裸 WebSocket Upgrade（带 Sec-WebSocket-Protocol: mqtt）返回 101；
  4) 批32 T1：conf 不含 per_listener_settings，含 listener_allow_anonymous
     true/false 与全局 password_file，且 mosquitto stderr 无 deprecated；
  5) 批32 T1：WS MQTTv5 延迟遗嘱 + hard kill ≤7s 翻 offline（LWT 回归）；
  6) 批32 T1：WS 持久会话优雅断开期间 1883 发 QoS1，重连完整补投且仅一次。

本文件不依赖 pytest；`python -m unittest tests.unit.test_b31_broker_conf` 可跑。
密码哈希由 deploy/broker_passwd.py 生成（$7$1000$ PBKDF2-SHA512），并经真实
mosquitto 验证；本测试同时充当 broker_passwd.py 的端到端自证。
"""

from __future__ import annotations

import base64
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = TESTS_DIR.parent
DEPLOY = REPO_ROOT / "deploy"
GEN_CONF = DEPLOY / "gen_broker_conf.py"
PASSWD_TOOL = DEPLOY / "broker_passwd.py"
PASSWD_TEXT = "b31-sentinel-pass"


def _find_mosquitto() -> str | None:
    env_exe = os.environ.get("MOSQUITTO_EXE")
    if env_exe and Path(env_exe).is_file():
        return env_exe
    found = shutil.which("mosquitto") or shutil.which("mosquitto.exe")
    if found:
        return found
    program_files = os.environ.get("ProgramFiles")
    if program_files:
        cand = Path(program_files) / "mosquitto" / "mosquitto.exe"
        if cand.is_file():
            return str(cand)
    for cand in ("/usr/sbin/mosquitto", "/usr/local/sbin/mosquitto"):
        if Path(cand).is_file():
            return cand
    return None


EXE = _find_mosquitto()


def _free_port(exclude: set[int]) -> int:
    """bind(0) 取号 + 双宿主复核；避开 Windows 保留口与调用方排除集。"""
    for _ in range(30):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        finally:
            s.close()
        if port in exclude or port in (1883, 1884, 1886, 11883):
            continue
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            probe.bind(("0.0.0.0", port))
        except OSError:
            continue
        finally:
            probe.close()
        return port
    raise RuntimeError("cannot allocate a free port")


def _wait_port(port: int, proc: subprocess.Popen, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise AssertionError(f"mosquitto exited rc={proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.4):
                return
        except OSError:
            time.sleep(0.1)
    raise AssertionError(f"mosquitto did not listen on {port}")


def _start_broker(conf: Path, tcp_port: int, log_path: Path):
    log = open(log_path, "wb")
    proc = subprocess.Popen(
        [EXE, "-c", str(conf)], stdout=log, stderr=subprocess.STDOUT)
    try:
        _wait_port(tcp_port, proc)
    except Exception:
        proc.kill()
        log.close()
        raise
    return proc, log


def _stop_broker(proc, log) -> str:
    try:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)
    finally:
        log.close()
    try:
        return log.name and Path(log.name).read_text(
            encoding="utf-8", errors="replace")
    except OSError:
        return ""


def _run(cmd: list[str], stdin: str | bytes | None = None) -> subprocess.CompletedProcess:
    if isinstance(stdin, bytes):
        stdin = stdin.decode("utf-8")
    return subprocess.run(
        cmd, input=stdin, capture_output=True, text=True,
        encoding="utf-8", errors="replace", timeout=60)


def _gen(auth: Path, out: Path, ws_port: int, tcp_port: int, data: Path) -> subprocess.CompletedProcess:
    return _run([sys.executable, str(GEN_CONF),
                 "--auth-dir", str(auth), "--out", str(out),
                 "--ws-port", str(ws_port), "--tcp-port", str(tcp_port),
                 "--data-dir", str(data), "--no-chown"])


def _paho():
    import paho.mqtt.client as mqtt
    return mqtt


def _connect_rc(port: int, transport: str = "tcp",
                username: str | None = None, password: str | None = None,
                timeout: float = 2.5):
    """Return (reason_code, error_text). reason_code None = never CONNACKed."""
    mqtt = _paho()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id=f"b31-{uuid.uuid4().hex[:10]}",
                         transport=transport, protocol=mqtt.MQTTv5)
    seen: dict = {}
    done = threading.Event()
    client.on_connect = (
        lambda cl, u, f, rc, props=None:
        (seen.setdefault("rc", getattr(rc, "value", rc)), done.set()))
    if username is not None:
        client.username_pw_set(username, password)
    try:
        client.connect("127.0.0.1", port, keepalive=5)
    except Exception as exc:                       # noqa: BLE001
        return None, f"{type(exc).__name__}: {exc}"
    client.loop_start()
    done.wait(timeout)
    client.loop_stop()
    try:
        client.disconnect()
    except Exception:                              # noqa: BLE001
        pass
    if "rc" not in seen:
        return None, "no CONNACK"
    return seen["rc"], None


def _upgrade_101(port: int) -> str:
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    req = (
        "GET /mqtt HTTP/1.1\r\n"
        "Host: 127.0.0.1\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        "Sec-WebSocket-Protocol: mqtt\r\n"
        "\r\n"
    )
    with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
        sock.sendall(req.encode("ascii"))
        return sock.recv(4096).split(b"\r\n", 1)[0].decode("ascii", "replace")


def _wait_line(proc, timeout: float = 8.0) -> str:
    """Read one stdout line from a child with a hard timeout (Windows pipes)."""
    box: list[str] = []
    t = threading.Thread(target=lambda: box.append(proc.stdout.readline() or ""),
                         daemon=True)
    t.start()
    t.join(timeout)
    return box[0] if box else ""


_WILL_CHILD = r'''
import sys, time
import paho.mqtt.client as mqtt
from paho.mqtt.properties import Properties
from paho.mqtt.packettypes import PacketTypes

port, user, pw = int(sys.argv[1]), sys.argv[2], sys.argv[3]
c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="b31-lwt-child",
                protocol=mqtt.MQTTv5, transport="websockets")
c.username_pw_set(user, pw)
wp = Properties(PacketTypes.WILLMESSAGE)
wp.WillDelayInterval = 2
wp.PayloadFormatIndicator = 1
c.will_set("b31/lwt", '{"status":"offline"}', qos=1, retain=True, properties=wp)
props = Properties(PacketTypes.CONNECT)
props.SessionExpiryInterval = 300
c.on_connect = lambda *a: print("UP", flush=True)
c.connect("127.0.0.1", port, keepalive=10, clean_start=True, properties=props)
c.loop_start()
time.sleep(300)
'''


def _mqtt_props():
    from paho.mqtt.properties import Properties
    from paho.mqtt.packettypes import PacketTypes
    return Properties, PacketTypes


@unittest.skipUnless(EXE, "mosquitto executable not found (environment gap)")
class BrokerConfFailClosedTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(self.enterContext(
            tempfile.TemporaryDirectory(prefix="b31-t1-unit-")))
        self.auth = self.tmp / "broker-auth"
        self.auth.mkdir(parents=True, exist_ok=True)
        self.data = self.tmp / "broker-data"
        self.out = self.tmp / "runtime.conf"
        self.state = self.auth / ".ws-enabled"
        self.tcp_port = _free_port(set())
        self.ws_port = _free_port({self.tcp_port})

    # -- 三组红锚 ---------------------------------------------------------

    def _assert_fail_closed(self, label: str, passwd_setup) -> None:
        passwd_setup(self.auth / "passwd")
        res = _gen(self.auth, self.out, self.ws_port, self.tcp_port, self.data)
        self.assertEqual(res.returncode, 0, f"{label}: gen rc={res.returncode}\n{res.stderr}")
        conf = self.out.read_text(encoding="utf-8")
        self.assertNotIn("protocol websockets", conf,
                         f"{label}: WS listener must not be generated:\n{conf}")
        self.assertNotIn("password_file", conf,
                         f"{label}: password_file must not be referenced:\n{conf}")
        self.assertFalse(self.state.exists(),
                         f"{label}: state file must be absent")
        self.assertIn("WS disabled:", res.stderr, f"{label}: missing reason log")
        proc, log = _start_broker(self.out, self.tcp_port, self.tmp / "mosq.log")
        try:
            rc, err = _connect_rc(self.tcp_port)
            self.assertEqual(rc, 0, f"{label}: 1883 anonymous must stay up: {rc} {err}")
            try:
                socket.create_connection(("127.0.0.1", self.ws_port), timeout=1).close()
                self.fail(f"{label}: WS port {self.ws_port} must not be listening")
            except OSError:
                pass
        finally:
            _stop_broker(proc, log)

    def test_missing_passwd_keeps_1883_and_no_ws(self) -> None:
        self._assert_fail_closed("missing-passwd", lambda p: None)

    def test_empty_passwd_keeps_1883_and_no_ws(self) -> None:
        self._assert_fail_closed(
            "empty-passwd", lambda p: p.write_text("", encoding="utf-8"))

    def test_bom_passwd_is_fail_closed(self) -> None:
        self._assert_fail_closed(
            "bom-passwd",
            lambda p: p.write_bytes(b"\xef\xbb\xbfalice:hash\n"))

    def test_crlf_passwd_is_fail_closed(self) -> None:
        self._assert_fail_closed(
            "crlf-passwd", lambda p: p.write_bytes(b"alice:hash\r\n"))

    def test_malformed_passwd_is_fail_closed(self) -> None:
        self._assert_fail_closed(
            "malformed-passwd",
            lambda p: p.write_bytes(b"no-colon\n"))

    def test_bad_hash_is_fail_closed(self) -> None:
        # P1 红锚：非空但 mosquitto 无法解码的 digest 必须被预检拦下，
        # 否则 mosquitto 会 rc3 全退并把 1883 一起带走。
        self._assert_fail_closed(
            "bad-hash", lambda p: p.write_bytes(b"alice:not-a-hash\n"))

    def test_short_base64_hash_is_fail_closed(self) -> None:
        self._assert_fail_closed(
            "short-b64-hash",
            lambda p: p.write_bytes(b"alice:$7$101$AAAA$BBBB\n"))
        # 批31 V-5-1 生产实证红锚：mosquitto 2.0.21 仅认 12B salt（PW_SALT_LEN=12），
        # 64B salt 会被 mosquitto 2.0.21 丢弃导致全部 WS 鉴权失败，必须预检拒。
        s64 = base64.b64encode(b"S" * 64).decode("ascii")
        d64 = base64.b64encode(b"D" * 64).decode("ascii")
        self._assert_fail_closed(
            "64b-salt-rejected",
            lambda p: p.write_bytes(f"alice:$7$1000${s64}${d64}\n".encode()))

    def test_unicode_or_overlong_iterations_fail_closed(self) -> None:
        # P1-2 红锚：mosquitto 只认 ASCII 十进制迭代数；Unicode 数字会让
        # mosquitto rc3（1883 陪葬），>4300 位会撞 Python int 字符串上限
        # （生成器 rc1，broker 根本不起）。三种都必须 fail-closed。
        salt = base64.b64encode(b"S" * 12).decode("ascii")
        dig = base64.b64encode(b"D" * 64).decode("ascii")
        cases = {
            "fullwidth-iter": f"alice:$7$１２３${salt}${dig}\n".encode(),
            "superscript-iter": f"alice:$7$²${salt}${dig}\n".encode(),
            "4301digit-iter": f"alice:$7${'1' * 4301}${salt}${dig}\n".encode(),
            "over-cap-iter": f"alice:$7$999999999${salt}${dig}\n".encode(),
        }
        for label, payload in cases.items():
            self._assert_fail_closed(
                label, lambda p, _b=payload: p.write_bytes(_b))

    def test_ws_port_equals_tcp_port_is_rc2(self) -> None:
        self.auth.mkdir(parents=True, exist_ok=True)
        res = _run([sys.executable, str(GEN_CONF),
                    "--auth-dir", str(self.auth), "--out", str(self.out),
                    "--ws-port", str(self.tcp_port),
                    "--tcp-port", str(self.tcp_port),
                    "--data-dir", str(self.data), "--no-chown"])
        self.assertEqual(res.returncode, 2, res.stderr)
        self.assertIn("不得相同", res.stderr)

    def test_bad_env_ws_port_is_fail_closed(self) -> None:
        """A bad BROKER_WS_PORT must not stop 1883; it only disables WS."""
        res = _run([sys.executable, str(PASSWD_TOOL),
                    "--passwd-file", str(self.auth / "passwd"),
                    "--user", "alice", "--password-stdin"],
                   stdin=PASSWD_TEXT + "\n")
        self.assertEqual(res.returncode, 0, res.stderr)
        env = dict(os.environ, BROKER_WS_PORT="not-a-number")
        gen = subprocess.run(
            [sys.executable, str(GEN_CONF), "--auth-dir", str(self.auth),
             "--out", str(self.out), "--tcp-port", str(self.tcp_port),
             "--data-dir", str(self.data), "--no-chown"],
            capture_output=True, text=True, encoding="utf-8",
            errors="replace", env=env, timeout=30)
        self.assertEqual(gen.returncode, 0, gen.stderr)
        self.assertIn("BROKER_WS_PORT", gen.stderr)
        conf = self.out.read_text(encoding="utf-8")
        self.assertNotIn("protocol websockets", conf)
        self.assertFalse(self.state.exists())

    def _assert_lwt_hard_kill(self) -> None:
        """WS MQTTv5 delayed will + hard kill: retained status must flip offline."""
        mqtt = _paho()
        seen: dict = {}
        msg_evt = threading.Event()
        sub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                          client_id=f"b31-lwt-sub-{uuid.uuid4().hex[:6]}",
                          protocol=mqtt.MQTTv5)
        sub.on_message = lambda cl, u, m: (seen.setdefault("payload", m.payload),
                                           msg_evt.set())
        suback = threading.Event()
        sub.on_subscribe = lambda *a, **k: suback.set()
        sub.connect("127.0.0.1", self.tcp_port, keepalive=10)
        sub.loop_start()
        sub.subscribe("b31/lwt", qos=1)
        self.assertTrue(suback.wait(5), "LWT 订阅未收到 SUBACK")
        child = subprocess.Popen(
            [sys.executable, "-c", _WILL_CHILD, str(self.ws_port), "alice",
             PASSWD_TEXT], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True)
        err_tail = ""
        try:
            line = _wait_line(child, 8)
            if "UP" not in line:
                child.kill()
                child.wait(timeout=5)
                err_tail = (child.stderr.read() or "")[:400]
            self.assertIn("UP", line, f"will child failed: {line!r} {err_tail}")
            child.kill()          # hard kill: no DISCONNECT, will must fire
            child.wait(timeout=5)
            self.assertTrue(msg_evt.wait(7),
                            "delayed will not delivered within 7s (LWT regression)")
            self.assertEqual(json.loads(seen["payload"])["status"], "offline")
            # S1 P2-1：新订阅者复读 retained，防只测实时投递漏测 retain=True。
            check: dict = {}
            re_evt = threading.Event()
            re = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                             client_id=f"b31-lwt-ret-{uuid.uuid4().hex[:6]}",
                             protocol=mqtt.MQTTv5)
            re.on_message = lambda cl, u, m: (check.setdefault("payload",
                                                              m.payload), re_evt.set())
            try:
                re.connect("127.0.0.1", self.tcp_port, keepalive=10)
                re.loop_start()
                re.subscribe("b31/lwt", qos=1)
                self.assertTrue(re_evt.wait(4), "retained will 不可复读")
                self.assertEqual(json.loads(check["payload"])["status"],
                                 "offline")
            finally:
                re.loop_stop()
                try:
                    re.disconnect()
                except Exception:  # noqa: BLE001
                    pass
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)
            for pipe in (child.stdout, child.stderr):
                try:
                    pipe.close()
                except Exception:      # noqa: BLE001
                    pass
            sub.loop_stop()
            try:
                sub.disconnect()
            except Exception:      # noqa: BLE001
                pass

    def _assert_offline_qos1(self) -> None:
        """WS persistent session: QoS1 published while offline is delivered once."""
        mqtt = _paho()
        Properties, PacketTypes = _mqtt_props()
        cid = f"b31-off-{uuid.uuid4().hex[:6]}"
        topic = "b31/offline"

        def _ws_client(clean: bool, suback: threading.Event | None = None):
            c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=cid,
                            transport="websockets", protocol=mqtt.MQTTv5)
            c.username_pw_set("alice", PASSWD_TEXT)
            got: list[str] = []
            msg_evt = threading.Event()

            def _on_message(cl, u, m):
                got.append(m.payload.decode())
                msg_evt.set()
            c.on_message = _on_message
            if suback is not None:
                c.on_subscribe = lambda *a, **k: suback.set()
            props = Properties(PacketTypes.CONNECT)
            props.SessionExpiryInterval = 300
            c.connect("127.0.0.1", self.ws_port, keepalive=10,
                      clean_start=clean, properties=props)
            c.loop_start()
            return c, got, msg_evt

        suback = threading.Event()
        s1, _got1, _evt1 = _ws_client(True, suback)
        disc1 = threading.Event()
        s1.on_disconnect = lambda *a, **k: disc1.set()
        try:
            s1.subscribe(topic, qos=1)
            self.assertTrue(suback.wait(5), "no SUBACK for offline-QoS1 session")
            s1.disconnect()
            self.assertTrue(disc1.wait(3), "s1 disconnect timeout")
        finally:
            s1.loop_stop()

        pub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                          client_id=f"b31-offpub-{uuid.uuid4().hex[:6]}",
                          protocol=mqtt.MQTTv5)
        pub.connect("127.0.0.1", self.tcp_port, keepalive=10)
        pub.loop_start()
        try:
            info = pub.publish(topic, "offline-msg", qos=1)
            info.wait_for_publish(timeout=5)
        finally:
            pub.loop_stop()
            pub.disconnect()

        s2, got, got_evt = _ws_client(False)
        disc2 = threading.Event()
        s2.on_disconnect = lambda *a, **k: disc2.set()
        try:
            self.assertTrue(got_evt.wait(6), "offline QoS1 not delivered within 6s")
            self.assertEqual(got, ["offline-msg"],
                             f"offline QoS1 not delivered exactly once: {got!r}")
        finally:
            s2.disconnect()
            disc2.wait(2)
            s2.loop_stop()

    def test_valid_passwd_ws_auth_interop_and_upgrade(self) -> None:
        passwd = self.auth / "passwd"
        res = _run([sys.executable, str(PASSWD_TOOL),
                    "--passwd-file", str(passwd), "--user", "alice",
                    "--password-stdin"], stdin=(PASSWD_TEXT + "\n").encode())
        self.assertEqual(res.returncode, 0, res.stderr)
        lines = passwd.read_text(encoding="utf-8").strip().splitlines()
        self.assertEqual(len(lines), 1)
        user, _, digest = lines[0].partition(":")
        self.assertEqual(user, "alice")
        parts = digest.split("$")
        self.assertEqual(parts[1], "7")
        self.assertEqual(parts[2], "1000")
        self.assertEqual(len(base64.b64decode(parts[3])), 12)
        self.assertEqual(len(base64.b64decode(parts[4])), 64)
        if os.name == "posix":
            self.assertEqual(passwd.stat().st_mode & 0o777, 0o600)

        gen = _gen(self.auth, self.out, self.ws_port, self.tcp_port, self.data)
        self.assertEqual(gen.returncode, 0, gen.stderr)
        conf = self.out.read_text(encoding="utf-8")
        self.assertNotIn("per_listener_settings", conf)
        self.assertIn(f"password_file {passwd}", conf)
        self.assertIn("listener_allow_anonymous true", conf)
        self.assertIn("listener_allow_anonymous false", conf)
        self.assertIn("protocol websockets", conf)
        self.assertTrue(self.state.exists())
        self.assertEqual(self.state.read_text(encoding="utf-8").strip(),
                         str(self.ws_port))

        proc, log = _start_broker(self.out, self.tcp_port, self.tmp / "mosq.log")
        log_text = ""
        try:
            # 匿名与错密必须被拒（CONNACK rc != 0），不是"连上再说"
            rc_anon, err = _connect_rc(self.ws_port, "websockets")
            self.assertNotEqual(rc_anon, 0, f"anonymous WS must be rejected: {err}")
            rc_bad, err = _connect_rc(self.ws_port, "websockets", "alice", "wrong-pass")
            self.assertNotEqual(rc_bad, 0, f"wrong password must be rejected: {err}")
            rc_ok, err = _connect_rc(self.ws_port, "websockets", "alice", PASSWD_TEXT)
            self.assertEqual(rc_ok, 0, f"correct password must connect: {err}")

            # WS -> 1883 互通（订阅在 1883，发布走 WS）
            mqtt = _paho()
            seen: dict = {}
            seen_evt = threading.Event()
            sub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                              client_id=f"b31-sub-{uuid.uuid4().hex[:6]}",
                              protocol=mqtt.MQTTv5)
            sub.on_message = lambda cl, u, m: (seen.setdefault("body",
                                                               m.payload.decode()),
                                               seen_evt.set())
            suback = threading.Event()
            sub.on_subscribe = lambda *a, **k: suback.set()
            sub.connect("127.0.0.1", self.tcp_port, keepalive=10)
            sub.loop_start()
            sub.subscribe("b31/interop", qos=1)
            self.assertTrue(suback.wait(5), "interop 订阅未收到 SUBACK")
            pub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                              client_id=f"b31-pub-{uuid.uuid4().hex[:6]}",
                              transport="websockets", protocol=mqtt.MQTTv5)
            pub.username_pw_set("alice", PASSWD_TEXT)
            pub.connect("127.0.0.1", self.ws_port, keepalive=10)
            pub.loop_start()
            pub.publish("b31/interop", "ws-to-tcp", qos=1).wait_for_publish(timeout=5)
            self.assertTrue(seen_evt.wait(5), "WS publish must reach the 1883 subscriber")
            pub.loop_stop()
            pub.disconnect()
            sub.loop_stop()
            sub.disconnect()
            self.assertEqual(seen.get("body"), "ws-to-tcp",
                             "WS publish must reach the 1883 subscriber")

            first = _upgrade_101(self.ws_port)
            self.assertIn("101", first,
                          f"WS Upgrade must return 101, got {first!r}")
            self._assert_lwt_hard_kill()
            self._assert_offline_qos1()
        finally:
            log_text = _stop_broker(proc, log)
        self.assertNotIn("deprecated", log_text.lower(),
                         f"mosquitto contains deprecated warning:\n{log_text[-1200:]}")
        self.assertNotIn(PASSWD_TEXT, self.state.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
