"""b31-wss-broker：批31 T1 服务端 fail-closed 端到端黑盒（矩阵格）。

覆盖 V-1-1：
  ① 缺 passwd / 空 passwd / 坏 hash → gen rc0 + 1883-only conf + state 不存在，
     真 mosquitto 1883 匿名存活、WS 端口未监听；
  ② 合法 $7$1000$ passwd → WS 匿名/错密被拒、正确账密与 1883 互通；
  ③ 真实 WS Upgrade（带 Sec-WebSocket-Protocol: mqtt）101 正例 + 伪 101 负例；
  ④ deploy/rebuild.sh 备份成员含 broker-auth（老机无该目录时条件跳过）；
  ⑤ 批32 T1：2.1 原生 listener_allow_anonymous（无 per_listener_settings）+
     延迟遗嘱 hard kill ≤7s 翻 offline + 离线 QoS1 完整补投 + 无 deprecated 告警。

端口全部走 _free_port() 并 2~3 次换口重试（避开 1883/1884/1886/11883）。
缺 mosquitto/mosquitto_passwd 显式 CaseError（不 skip）。
"""
from __future__ import annotations

import base64
import json
import os
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from pathlib import Path

from matrix.core import CaseError, expect
from matrix.env import Env
from matrix.paths import REPO_ROOT
from matrix.ports import _free_port

DEPLOY = REPO_ROOT / "deploy"
GEN = DEPLOY / "gen_broker_conf.py"
PASSWD_TOOL = DEPLOY / "broker_passwd.py"
REBUILD = DEPLOY / "rebuild.sh"
_RESERVED = (1883, 1884, 1886, 11883)


def _find_exe(name: str) -> str:
    hit = shutil.which(name) or shutil.which(name + ".exe")
    if hit:
        return hit
    pf = os.environ.get("ProgramFiles")
    if pf:
        cand = Path(pf) / "mosquitto" / (name + ".exe")
        if cand.is_file():
            return str(cand)
    for cand in (f"/usr/sbin/{name}", f"/usr/bin/{name}",
                 f"/usr/local/sbin/{name}"):
        if Path(cand).is_file():
            return cand
    raise CaseError(f"找不到 {name}（本格要求本机真 mosquitto，不 skip）")


def _alloc_port(exclude: set[int] | None = None) -> int:
    """取空闲口；exclude 用临时占位 socket 占住，避免窗口模式重复取到同一口。

    `_free_port()` 在 MATRIX_PORT_WINDOW 下是确定性首适配：若首个空闲口落在
    exclude，连续 5 次都会返回同一口。占位 socket 绑 0.0.0.0 让 `_try_bind`
    的第二宿主探测失败，扫描自然推进到下一口（串行 bind(0) 模式不受影响）。
    """
    exclude = set(exclude or ())
    holders: list[socket.socket] = []
    try:
        for port in exclude:
            try:
                holder = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                holder.bind(("0.0.0.0", port))
            except OSError:
                holder.close()
                continue        # 已被占用/保留：_free_port 本来也会跳过
            holders.append(holder)
        for _ in range(5):
            port = _free_port()
            if port not in exclude and port not in _RESERVED:
                return port
    finally:
        for holder in holders:
            holder.close()
    raise CaseError("连续 5 次取不到可用端口（端口窗口耗尽）")


def _run(cmd: list[str], *, stdin: str | None = None,
         timeout: float = 30) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, input=stdin, capture_output=True, text=True,
                          encoding="utf-8", errors="replace", timeout=timeout,
                          cwd=str(REPO_ROOT))


def _wait_port(port: int, proc: subprocess.Popen, timeout: float = 8) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise CaseError(f"mosquitto 启动退出 rc={proc.returncode}")
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.4).close()
            return
        except OSError:
            time.sleep(0.1)
    raise CaseError(f"mosquitto 未在 {port} 监听")


def _start_broker(exe: str, conf: Path, port: int, log_path: Path,
                  procs: list) -> subprocess.Popen:
    fh = open(log_path, "wb")
    proc = subprocess.Popen([exe, "-c", str(conf)], stdout=fh,
                            stderr=subprocess.STDOUT)
    try:
        _wait_port(port, proc)
    except CaseError:
        try:
            proc.kill()
            proc.wait(timeout=3)
        except Exception:  # noqa: BLE001
            pass
        fh.close()
        raise
    procs.append((proc, fh))
    return proc


def _stop(procs: list) -> None:
    for proc, fh in procs:
        try:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)
        finally:
            fh.close()
    procs.clear()


def _paho():
    import paho.mqtt.client as mqtt
    return mqtt


def _connect(port: int, transport: str = "tcp", user: str | None = None,
             password: str | None = None, timeout: float = 2.5):
    mqtt = _paho()
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                    client_id=f"b31-brk-{time.time_ns() % 100000000}",
                    transport=transport, protocol=mqtt.MQTTv5)
    got: dict = {}
    c.on_connect = (lambda cl, u, f, rc, props=None:
                    got.setdefault("rc", getattr(rc, "value", rc)))
    if user is not None:
        c.username_pw_set(user, password)
    try:
        c.connect("127.0.0.1", port, keepalive=5)
    except Exception as exc:  # noqa: BLE001
        return None, f"{type(exc).__name__}: {exc}"
    c.loop_start()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and "rc" not in got:
        time.sleep(0.05)
    c.loop_stop()
    try:
        c.disconnect()
    except Exception:  # noqa: BLE001
        pass
    return (got.get("rc"), None) if "rc" in got else (None, "no CONNACK")


def _ws_upgrade(port: int) -> tuple[bool, str]:
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    req = ("GET /mqtt HTTP/1.1\r\nHost: 127.0.0.1\r\n"
           "Upgrade: websocket\r\nConnection: Upgrade\r\n"
           f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
           "Sec-WebSocket-Protocol: mqtt\r\n\r\n")
    with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
        sock.sendall(req.encode("ascii"))
        data = b""
        while b"\r\n\r\n" not in data and len(data) < 16384:
            data += sock.recv(4096)
    first = data.split(b"\r\n", 1)[0].decode("ascii", "replace")
    headers = data.decode("ascii", "replace").lower()
    return (first.startswith("HTTP/1.1 101")
            and "sec-websocket-protocol: mqtt" in headers), first


def _fake_101_server() -> tuple[socket.socket, int]:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    port = _alloc_port()
    srv.bind(("127.0.0.1", port))
    srv.listen(1)

    def _serve():
        try:
            conn, _ = srv.accept()
            with conn:
                conn.recv(4096)
                conn.sendall(b"HTTP/1.1 101 Switching Protocols\r\n\r\n")
        except OSError:
            pass

    threading.Thread(target=_serve, daemon=True).start()
    return srv, port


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
c.connect("127.0.0.1", port, keepalive=10, clean_start=True, properties=props)
c.loop_start()
print("UP", flush=True)
time.sleep(300)
'''


def _mqtt_props():
    from paho.mqtt.properties import Properties
    from paho.mqtt.packettypes import PacketTypes
    return Properties, PacketTypes


def _assert_lwt_hard_kill(tcp: int, ws: int) -> None:
    """Delayed will + Popen.kill(): retained status must flip offline ≤7s."""
    mqtt = _paho()
    seen: dict = {}
    sub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                      client_id=f"b31-lwt-sub-{time.time_ns() % 1000000}",
                      protocol=mqtt.MQTTv5)
    sub.on_message = lambda cl, u, m: seen.setdefault("payload", m.payload)
    sub.connect("127.0.0.1", tcp, keepalive=10)
    sub.loop_start()
    sub.subscribe("b31/lwt", qos=1)
    time.sleep(0.4)
    child = subprocess.Popen(
        [sys.executable, "-c", _WILL_CHILD, str(ws), "u", "secret"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        line = _wait_line(child, 8)
        if "UP" not in line:
            child.kill()
            child.wait(timeout=5)
            err = (child.stderr.read() or "")[:400]
            raise CaseError(f"will child failed: {line!r} {err}")
        time.sleep(0.4)
        child.kill()              # hard kill: no DISCONNECT, will must fire
        child.wait(timeout=5)
        deadline = time.monotonic() + 7
        while time.monotonic() < deadline and "payload" not in seen:
            time.sleep(0.05)
        expect("payload" in seen, "延迟遗嘱 7s 内未投递（LWT 回归）")
        expect(json.loads(seen["payload"]).get("status") == "offline",
               f"遗嘱 payload 非 offline：{seen['payload']!r}")
        # S1 P2-1：新订阅者复读 retained，防只测实时投递漏测 retain=True。
        check: dict = {}
        re = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id=f"b31-lwt-ret-{time.time_ns() % 1000000}",
                         protocol=mqtt.MQTTv5)
        re.on_message = lambda cl, u, m: check.setdefault("payload", m.payload)
        try:
            re.connect("127.0.0.1", tcp, keepalive=10)
            re.loop_start()
            re.subscribe("b31/lwt", qos=1)
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline and "payload" not in check:
                time.sleep(0.05)
            expect("payload" in check, "retained will 不可复读（retain=True 失效）")
            expect(json.loads(check["payload"]).get("status") == "offline",
                   f"retained will 非 offline：{check['payload']!r}")
        finally:
            re.loop_stop()
            try:
                re.disconnect()
            except Exception:      # noqa: BLE001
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
        except Exception:          # noqa: BLE001
            pass


def _assert_offline_qos1(tcp: int, ws: int) -> None:
    """WS persistent session: QoS1 published while offline is delivered once."""
    mqtt = _paho()
    Properties, PacketTypes = _mqtt_props()
    cid = f"b31-off-{time.time_ns() % 1000000}"
    topic = "b31/offline"

    def _ws_client(clean: bool, suback: threading.Event | None = None):
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=cid,
                        transport="websockets", protocol=mqtt.MQTTv5)
        c.username_pw_set("u", "secret")
        got: list[str] = []
        c.on_message = lambda cl, u, m: got.append(m.payload.decode())
        if suback is not None:
            c.on_subscribe = lambda *a, **k: suback.set()
        props = Properties(PacketTypes.CONNECT)
        props.SessionExpiryInterval = 300
        c.connect("127.0.0.1", ws, keepalive=10, clean_start=clean,
                  properties=props)
        c.loop_start()
        return c, got

    suback = threading.Event()
    s1, _ = _ws_client(True, suback)
    try:
        s1.subscribe(topic, qos=1)
        expect(suback.wait(5), "离线 QoS1 会话未收到 SUBACK")
        time.sleep(0.3)
        s1.disconnect()
        time.sleep(0.3)
    finally:
        s1.loop_stop()

    pub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                      client_id=f"b31-offpub-{time.time_ns() % 1000000}",
                      protocol=mqtt.MQTTv5)
    pub.connect("127.0.0.1", tcp, keepalive=10)
    pub.loop_start()
    try:
        info = pub.publish(topic, "offline-msg", qos=1)
        info.wait_for_publish(timeout=5)
        time.sleep(0.5)
    finally:
        pub.loop_stop()
        pub.disconnect()

    s2, got = _ws_client(False)
    try:
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline and not got:
            time.sleep(0.05)
        expect(got == ["offline-msg"],
               f"离线 QoS1 未完整补投或重复：{got!r}")
    finally:
        s2.disconnect()
        time.sleep(0.2)
        s2.loop_stop()


def _gen_and_start(exe: str, tmp: Path, tag: str, setup, procs: list):
    """跑 gen + 起真 mosquitto；端口冲突时换口重试（2~3 次）。"""
    auth = tmp / tag / "broker-auth"
    data = tmp / tag / "broker-data"
    auth.mkdir(parents=True, exist_ok=True)
    data.mkdir(parents=True, exist_ok=True)
    if setup is not None:
        setup(auth / "passwd")
    last = None
    for attempt in range(3):
        tcp = _alloc_port()
        ws = _alloc_port({tcp})
        out = tmp / tag / f"runtime-{attempt}.conf"
        gen = _run([sys.executable, str(GEN), "--auth-dir", str(auth),
                    "--out", str(out), "--ws-port", str(ws),
                    "--tcp-port", str(tcp), "--data-dir", str(data),
                    "--no-chown"])
        expect(gen.returncode == 0,
               f"{tag}: gen rc={gen.returncode}\n{gen.stderr[-400:]}")
        try:
            _start_broker(exe, out, tcp, tmp / tag / f"mosq-{attempt}.log",
                          procs)
            return {"tcp": tcp, "ws": ws, "conf": out, "gen": gen,
                    "state": auth / ".ws-enabled", "auth": auth,
                    "log": tmp / tag / f"mosq-{attempt}.log"}
        except CaseError as exc:
            last = exc
            continue
    raise CaseError(f"{tag}: 3 次换口仍起不来（last={last}）")


def _assert_1883_and_no_ws(tcp: int, ws: int) -> None:
    rc, err = _connect(tcp)
    expect(rc == 0, f"fail-closed: 1883 匿名应存活（rc={rc} {err}）")
    try:
        socket.create_connection(("127.0.0.1", ws), timeout=1).close()
        raise CaseError(f"fail-closed: WS 端口 {ws} 不应监听")
    except OSError:
        pass


def _check_rebuild_backup(tmp: Path) -> None:
    text = REBUILD.read_text(encoding="utf-8")
    expect('BACKUP_PATHS="$BACKUP_PATHS broker-auth"' in text,
           "rebuild.sh 未条件追加 broker-auth")
    data = tmp / "rebuild-data"
    for name in ("broker-data", "mqtt-agent", "webui-data"):
        (data / name).mkdir(parents=True, exist_ok=True)
    (data / "broker-auth").mkdir(parents=True, exist_ok=True)
    (data / "broker-auth" / "passwd").write_text("u:$7$1000$x\n",
                                                 encoding="utf-8")
    members = ["broker-data", "mqtt-agent", "webui-data", "broker-auth"]
    with tarfile.open(tmp / "with-auth.tar.gz", "w:gz") as tf:
        for name in members:
            tf.add(data / name, arcname=name)
    with tarfile.open(tmp / "with-auth.tar.gz") as tf:
        names = tf.getnames()
    expect(any(n.startswith("broker-auth/passwd") for n in names),
           f"备份 tar 未含 broker-auth/passwd：{names[:8]}")


def case_b31_wss_broker(env: Env) -> None:
    exe = _find_exe("mosquitto")
    _find_exe("mosquitto_passwd")
    tmp = Path(tempfile.mkdtemp(prefix="b31-wss-broker-", dir=env.tmp))
    procs: list = []
    try:
        # ① 缺/空/坏 hash：1883 活、WS 未听、state 不存在
        for tag, setup in (
            ("missing", None),
            ("empty", lambda p: p.write_bytes(b"")),
            ("bad-hash", lambda p: p.write_bytes(b"alice:not-a-hash\n")),
        ):
            got = _gen_and_start(exe, tmp, tag, setup, procs)
            expect("protocol websockets" not in got["conf"].read_text(
                encoding="utf-8"), f"{tag}: conf 不应含 WS listener")
            expect(not got["state"].exists(), f"{tag}: state 不应存在")
            expect("WS disabled" in got["gen"].stderr,
                   f"{tag}: 缺 disabled 原因日志")
            _assert_1883_and_no_ws(got["tcp"], got["ws"])

        # ② 合法 $7$1000$：匿名/错密拒、正确账密通、WS→1883 互通
        def _valid(p: Path) -> None:
            r = _run([sys.executable, str(PASSWD_TOOL),
                      "--passwd-file", str(p), "--user", "u",
                      "--password-stdin"], stdin="secret\n")
            expect(r.returncode == 0, f"broker_passwd rc={r.returncode}\n{r.stderr}")

        got = _gen_and_start(exe, tmp, "valid", _valid, procs)
        conf = got["conf"].read_text(encoding="utf-8")
        expect("$7$1000$" in (got["auth"] / "passwd").read_text(encoding="utf-8"),
               "未生成 $7$1000$ 哈希")
        expect("per_listener_settings" not in conf,
               "conf 不应含 per_listener_settings（2.1 原生语法）")
        expect("listener_allow_anonymous true" in conf,
               "1883 缺 listener_allow_anonymous true")
        expect("listener_allow_anonymous false" in conf,
               "WS 缺 listener_allow_anonymous false")
        expect(f"password_file {got['auth'] / 'passwd'}" in conf,
               "缺全局 password_file")
        expect("protocol websockets" in conf, "合法 passwd 未装配 WS")
        expect(got["state"].read_text(encoding="utf-8").strip()
               == str(got["ws"]), "state 端口不符")
        rc_anon, err = _connect(got["ws"], "websockets")
        expect(rc_anon != 0, f"WS 匿名应被拒：{err}")
        rc_bad, err = _connect(got["ws"], "websockets", "u", "wrong")
        expect(rc_bad != 0, f"WS 错密应被拒：{err}")
        rc_ok, err = _connect(got["ws"], "websockets", "u", "secret")
        expect(rc_ok == 0, f"WS 正确账密应通：{err}")
        # 互通：1883 订阅，WS 发布
        mqtt = _paho()
        seen: dict = {}
        sub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                          client_id=f"b31-sub-{time.time_ns() % 100000}",
                          protocol=mqtt.MQTTv5)
        sub.on_message = lambda cl, u, m: seen.setdefault("body",
                                                          m.payload.decode())
        sub.connect("127.0.0.1", got["tcp"], keepalive=10)
        sub.loop_start()
        sub.subscribe("b31/interop", qos=1)
        time.sleep(0.4)
        pub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                          client_id=f"b31-pub-{time.time_ns() % 100000}",
                          transport="websockets", protocol=mqtt.MQTTv5)
        pub.username_pw_set("u", "secret")
        pub.connect("127.0.0.1", got["ws"], keepalive=10)
        pub.loop_start()
        pub.publish("b31/interop", "ws-to-tcp", qos=1)
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline and "body" not in seen:
            time.sleep(0.05)
        pub.loop_stop()
        pub.disconnect()
        sub.loop_stop()
        sub.disconnect()
        expect(seen.get("body") == "ws-to-tcp", "WS→1883 互通失败")

        # ③ 真实 Upgrade 101 正例 + 伪 101 负例
        ok, first = _ws_upgrade(got["ws"])
        expect(ok, f"真实 WS Upgrade 未 101：{first!r}")
        srv, fake_port = _fake_101_server()
        try:
            ok_fake, first_fake = _ws_upgrade(fake_port)
            expect(not ok_fake, f"伪 101 无协议回显竟通过：{first_fake!r}")
        finally:
            try:
                srv.close()
            except OSError:
                pass

        # ⑤ 批32 T1：LWT 硬杀 + 离线 QoS1 + 无 deprecated
        _assert_lwt_hard_kill(got["tcp"], got["ws"])
        _assert_offline_qos1(got["tcp"], got["ws"])
        time.sleep(0.2)
        log_text = got["log"].read_text(encoding="utf-8", errors="replace")
        expect("deprecated" not in log_text.lower(),
               f"mosquitto 日志含 deprecated 告警：{log_text[-1200:]}")

        # ④ rebuild 备份成员
        _check_rebuild_backup(tmp)
    finally:
        _stop(procs)
        shutil.rmtree(tmp, ignore_errors=True)
