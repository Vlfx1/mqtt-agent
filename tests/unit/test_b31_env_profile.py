"""批31 T3 单测：仓外统一环境区 + `agentc env` + register/adopt 五组红锚。

组 1：双 broker 真切切换——席位 toml 零改动，profile 改端口后两席真连新 broker 收发；
组 2：明文 `password` 拒（席位 toml / profile / CLI argv 均 rc2 且不泄漏哨兵）；
组 3：缺 profile 时 `-c <id>@<ns>` 短名仍可解析，保留运维命令（prune dry-run）不崩溃；
组 4：`agentc env adopt` 把存量 host/port 席位迁移为 profile 且可解析；
组 5：无 env.toml 时 register 逐字节回退旧 config.example.toml 行为。

运行：`python tests/unit/test_b31_env_profile.py -v`（要求本机 mosquitto）。
"""
from __future__ import annotations

import hashlib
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
from unittest import mock
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code"))

import confsel_config  # noqa: E402
import confsel_identity  # noqa: E402
import common_config  # noqa: E402
import env_store  # noqa: E402
from common_config import Config, load_config  # noqa: E402
from mqtt_conn import connect_and_wait, make_client, probe_broker  # noqa: E402

SENTINEL = "b31-env-sentinel-pass"
TLS_FIX = ROOT / "tests" / "fixtures" / "tls"
CA_CERT = TLS_FIX / "ca.crt"
SRV_CERT = TLS_FIX / "srv.crt"
SRV_KEY = TLS_FIX / "srv.key"


def _mosquitto() -> str | None:
    for cand in (shutil.which("mosquitto"), shutil.which("mosquitto.exe"),
                 r"C:\Program Files\mosquitto\mosquitto.exe",
                 "/usr/sbin/mosquitto", "/usr/local/sbin/mosquitto"):
        if cand and Path(cand).is_file():
            return cand
    return None


MOSQ = _mosquitto()


def _free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])
    finally:
        s.close()


def _wait_port(port: int, timeout: float = 6.0) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.4):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def _start_broker(tmp: Path, port: int):
    conf = tmp / f"mosq-{port}.conf"
    conf.write_text(
        f"listener {port} 127.0.0.1\nallow_anonymous true\n"
        "persistence false\nlog_dest stdout\n", encoding="utf-8")
    log = open(tmp / f"mosq-{port}.log", "w", encoding="utf-8")
    proc = subprocess.Popen([MOSQ, "-c", str(conf)],
                            stdout=log, stderr=subprocess.STDOUT)
    if not _wait_port(port):
        proc.terminate()
        proc.wait(timeout=5)
        log.close()
        raise AssertionError(f"mosquitto 未在 {port} 监听")
    log.close()
    return proc


def _start_wss_broker(tmp: Path, port: int):
    conf = tmp / f"mosq-wss-{port}.conf"
    conf.write_text(
        f"listener {port} 127.0.0.1\nprotocol websockets\n"
        "allow_anonymous true\npersistence false\nlog_dest stdout\n"
        f"cafile {CA_CERT}\ncertfile {SRV_CERT}\nkeyfile {SRV_KEY}\n",
        encoding="utf-8")
    log = open(tmp / f"mosq-wss-{port}.log", "w", encoding="utf-8")
    proc = subprocess.Popen([MOSQ, "-c", str(conf)],
                            stdout=log, stderr=subprocess.STDOUT)
    if not _wait_port(port):
        proc.terminate()
        proc.wait(timeout=5)
        log.close()
        raise AssertionError(f"TLS/WS mosquitto 未在 {port} 监听")
    log.close()
    return proc


def _stop_broker(proc) -> None:
    try:
        proc.terminate()
        proc.wait(timeout=5)
    except Exception:  # noqa: BLE001
        proc.kill()


def _transceive(cfg_pub: Config, cfg_sub: Config, body: str) -> None:
    topic = f"b31/env/{time.time_ns()}"
    seen: dict = {}
    pub = make_client(cfg_pub, client_id=f"b31-pub-{time.time_ns()}")
    sub = make_client(cfg_sub, client_id=f"b31-sub-{time.time_ns()}")
    r1 = connect_and_wait(pub, cfg_pub, timeout=4)
    r2 = connect_and_wait(sub, cfg_sub, timeout=4)
    if not (r1.ok and r2.ok):
        raise AssertionError(f"connect failed: pub={r1.detail} sub={r2.detail}")
    seen_evt = threading.Event()
    sub.on_message = lambda cl, u, m: (seen.setdefault("body", m.payload.decode()),
                                       seen_evt.set())
    suback = threading.Event()
    sub.on_subscribe = lambda *a, **k: suback.set()
    sub.subscribe(topic, qos=1)
    if not suback.wait(5):
        raise AssertionError("subscribe 未收到 SUBACK")
    pub.publish(topic, body, qos=1).wait_for_publish(timeout=4)
    if not seen_evt.wait(4):
        raise AssertionError(f"收发超时：期望 {body!r} 实得 {seen!r}")
    for client in (pub, sub):
        try:
            client.disconnect()
            client.loop_stop()
        except Exception:  # noqa: BLE001
            pass
    if seen.get("body") != body:
        raise AssertionError(f"收发失败：期望 {body!r} 实得 {seen!r}")


class EnvProfileTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(
            tempfile.TemporaryDirectory(prefix="b31-t3-unit-")))
        self.home = self.tmp / "home"
        self.home.mkdir()
        self.enterContext(mock.patch.dict(
            os.environ, {"MQTT_AGENT_HOME": str(self.home)}))
        self.enterContext(
            mock.patch.object(common_config, "DEFAULT_HOME", self.home))
        self.procs = []

    def tearDown(self):
        for proc in self.procs:
            _stop_broker(proc)

    # -- helpers ----------------------------------------------------------
    def _cli(self, args, stdin: str | None = None, env_extra=None):
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1",
                   PYTHONIOENCODING="utf-8", **(env_extra or {}))
        return subprocess.run([sys.executable, str(ROOT / "code" / "agentc.py"),
                               *args], input=stdin, capture_output=True,
                              text=True, encoding="utf-8", errors="replace",
                              env=env, cwd=str(ROOT), timeout=60)

    def _seat(self, name: str = "seat-a") -> Path:
        return self.home / "identities" / "ns31" / f"{name}.toml"

    # -- 组 1：双 broker 真切切换 -------------------------------------
    @unittest.skipUnless(MOSQ, "mosquitto executable not found")
    def test_01_profile_switch_two_real_brokers_seat_unchanged(self):
        p1, p2 = _free_port(), _free_port()
        r = self._cli(["env", "init", "prod", "--host", "127.0.0.1",
                       "--port", str(p1), "--default"])
        self.assertEqual(r.returncode, 0, r.stderr)
        for seat in ("seat-a", "seat-b"):
            r = self._cli(["register", "--id", seat, "--namespace", "ns31",
                           "--worktree", "master"])
            self.assertEqual(r.returncode, 0, r.stderr)
            text = self._seat(seat).read_text(encoding="utf-8")
            self.assertIn('profile = "prod"', text)
            self.assertNotIn("host =", text)
            self.assertNotIn("port =", text)
        before = {s: hashlib.sha256(self._seat(s).read_bytes()).hexdigest()
                  for s in ("seat-a", "seat-b")}

        proc = _start_broker(self.tmp, p1)
        self.procs.append(proc)
        cfg_a = load_config(str(self._seat("seat-a")), mkdir=False)
        cfg_b = load_config(str(self._seat("seat-b")), mkdir=False)
        self.assertEqual((cfg_a.host, cfg_a.port), ("127.0.0.1", p1))
        self.assertTrue(probe_broker(cfg_a).ok)
        self.assertTrue(probe_broker(cfg_b).ok)
        _transceive(cfg_a, cfg_b, "before-switch")
        _stop_broker(proc)
        self.procs.remove(proc)

        switched = self._cli(["env", "set", "prod", "--port", str(p2)])
        self.assertEqual(switched.returncode, 0, switched.stderr)
        proc2 = _start_broker(self.tmp, p2)
        self.procs.append(proc2)
        cfg_a2 = load_config(str(self._seat("seat-a")), mkdir=False)
        cfg_b2 = load_config(str(self._seat("seat-b")), mkdir=False)
        self.assertEqual((cfg_a2.host, cfg_a2.port), ("127.0.0.1", p2))
        self.assertTrue(probe_broker(cfg_a2).ok)
        self.assertTrue(probe_broker(cfg_b2).ok)
        _transceive(cfg_a2, cfg_b2, "after-switch")
        for seat in ("seat-a", "seat-b"):
            self.assertEqual(
                hashlib.sha256(self._seat(seat).read_bytes()).hexdigest(),
                before[seat], "切换 profile 不得改动席位 toml")

    # -- 组 1b：WSS profile 解析（T2 接缝双单测） ----------------------
    @unittest.skipUnless(MOSQ and CA_CERT.is_file() and SRV_CERT.is_file(),
                         "mosquitto/TLS fixtures unavailable")
    def test_01b_wss_profile_resolves_and_probes(self):
        port = _free_port()
        r = self._cli(["env", "init", "wss", "--url",
                       f"wss://127.0.0.1:{port}/mqtt", "--ca-cert",
                       str(CA_CERT)])
        self.assertEqual(r.returncode, 0, r.stderr)
        r = self._cli(["register", "--id", "seat-wss", "--namespace", "ns31",
                       "--worktree", "master", "--profile", "wss"])
        self.assertEqual(r.returncode, 0, r.stderr)
        cfg = load_config(str(self._seat("seat-wss")), mkdir=False)
        self.assertTrue(cfg.broker_url.startswith("wss://"))
        self.assertEqual((cfg.host, cfg.port), ("127.0.0.1", port))
        self.assertEqual(cfg.broker_ca_cert, str(CA_CERT))
        self.assertEqual(cfg.broker_source, "profile")
        self.assertEqual(cfg.config_base_dir,
                         env_store.profile_path("wss").parent)
        proc = _start_wss_broker(self.tmp, port)
        self.procs.append(proc)
        self.assertTrue(probe_broker(cfg, timeout=6).ok)
        bad = self._cli(["register", "--id", "seat-bad", "--namespace", "ns31",
                         "--worktree", "master", "--profile", "wss",
                         "--host", "127.0.0.1"])
        self.assertEqual(bad.returncode, 2, bad.stderr)

    # -- 组 2：明文 password 拒 ---------------------------------------
    def test_02_plaintext_password_rejected_everywhere(self):
        seat = self._seat("plain")
        seat.parent.mkdir(parents=True)
        seat.write_text(
            '[broker]\nhost = "127.0.0.1"\nport = 1883\n'
            f'password = "{SENTINEL}"\nnamespace = "ns31"\n\n'
            '[agent]\nid = "plain"\nworktree = "master"\n', encoding="utf-8")
        with self.assertRaises(ValueError) as cm:
            load_config(str(seat), mkdir=False)
        self.assertIn("password", str(cm.exception))
        self.assertNotIn(SENTINEL, str(cm.exception))

        prof = env_store.profile_path("badpw")
        prof.parent.mkdir(parents=True, exist_ok=True)
        prof.write_text(f'host = "127.0.0.1"\nport = 1883\n'
                        f'password = "{SENTINEL}"\n', encoding="utf-8")
        with self.assertRaises(ValueError) as cm2:
            env_store.load_profile("badpw")
        self.assertIn("password", str(cm2.exception))
        self.assertNotIn(SENTINEL, str(cm2.exception))
        r = self._cli(["env", "use", "badpw"])
        self.assertEqual(r.returncode, 2, r.stderr)
        self.assertNotIn(SENTINEL, r.stdout + r.stderr)

        bad_forms = [
            ["env", "init", "bad", "--host", "127.0.0.1",
             "--password", SENTINEL],
            ["--password", SENTINEL, "env", "init", "bad2"],
            ["env", "init", "bad3", "--pass=" + SENTINEL],
            ["env", "init", "bad4", "--password-stdin=" + SENTINEL],
            ["env", "init", "bad5", "--password-stdin", SENTINEL],
            ["--password-stdin", SENTINEL, "env", "init", "bad6"],
            ["env", "list", "--password-stdin", SENTINEL],
            ["env", "adopt", "id", "--profile", "p",
             "--password-stdin", SENTINEL],
            ["env", "list", SENTINEL],
        ]
        for args in bad_forms:
            r = self._cli(args)
            self.assertEqual(r.returncode, 2, f"{args}: {r.stderr}")
            self.assertNotIn(SENTINEL, r.stdout + r.stderr,
                             f"{args}: 不得回显哨兵")

        r = self._cli(["env", "init", "good", "--host", "127.0.0.1",
                       "--port", "1883", "--username", "u",
                       "--password-stdin"], stdin=SENTINEL + "\n")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertNotIn(SENTINEL, r.stdout + r.stderr)
        shown = self._cli(["env", "show", "good", "--json"])
        self.assertEqual(shown.returncode, 0, shown.stderr)
        self.assertNotIn(SENTINEL, shown.stdout + shown.stderr)

        escape = env_store.profile_path("escape")
        escape.write_text('host = "127.0.0.1"\nport = 1883\n'
                          'password_file = "../../../../etc/passwd"\n',
                          encoding="utf-8")
        with self.assertRaises(ValueError):
            env_store.load_profile("escape")
        r = self._cli(["env", "show", "escape", "--json"])
        self.assertEqual(r.returncode, 2, r.stderr)

        webui = env_store.profile_path("webui-bad")
        webui.write_text('host = "127.0.0.1"\nport = 1883\n'
                         f'webui_url = "https://user:{SENTINEL}@example/x"\n',
                         encoding="utf-8")
        r = self._cli(["env", "show", "webui-bad", "--json"])
        self.assertEqual(r.returncode, 2, r.stderr)
        self.assertNotIn(SENTINEL, r.stdout + r.stderr)
        r = self._cli(["env", "init", "webui-bad2", "--host", "127.0.0.1",
                       "--webui-url", f"https://user:{SENTINEL}@example/x"])
        self.assertEqual(r.returncode, 2, r.stderr)
        self.assertNotIn(SENTINEL, r.stdout + r.stderr)

        env_store.env_path().write_text('default_profile = "good"\n'
                                        'password = "x"\n', encoding="utf-8")
        r = self._cli(["env", "list"])
        self.assertEqual(r.returncode, 2, r.stderr)
        self.assertNotIn("Traceback", r.stderr)

    # -- 组 3：缺 profile 短名仍可解析 ---------------------------------
    def test_03_missing_profile_shortname_still_resolves(self):
        seat = self._seat("seat-m")
        seat.parent.mkdir(parents=True)
        seat.write_text(
            '[broker]\nprofile = "missing"\nnamespace = "ns31"\n\n'
            '[agent]\nid = "seat-m"\nworktree = "master"\n', encoding="utf-8")
        resolved = confsel_config.resolve_shortname("seat-m")
        self.assertEqual(Path(resolved), seat)
        entries = confsel_identity.discover()
        match = [c for p, c, _ in entries if p == seat]
        self.assertEqual(len(match), 1)
        self.assertIsNotNone(match[0], "resolve_broker=False 枚举不应把身份判死")
        with self.assertRaises(ValueError):
            load_config(str(seat), mkdir=False, resolve_broker=True)
        self.assertEqual(Path(confsel_identity.resolve("seat-m")), Path(resolved))
        self.assertEqual(Path(confsel_identity.resolve("seat-m@ns31")), Path(resolved))
        for local_args in (["-c", "seat-m@ns31", "prune", "--namespace", "ns31"],
                           ["-c", "seat-m", "prune", "--namespace", "ns31"],
                           ["-c", "seat-m@ns31", "prune", "--namespace", "ns31", "--policy", "none"]):
            r = self._cli(local_args)
            self.assertEqual(r.returncode, 0, f"{local_args}: {r.stderr}")
        for retired_args in (["-c", "seat-m@ns31", "peers", "--local"],
                             ["-c", "seat-m@ns31", "inbox"],
                             ["-c", "seat-m@ns31", "outbox"]):
            r = self._cli(retired_args)
            self.assertEqual(r.returncode, 2, f"{retired_args}: {r.stdout}")

    # -- 组 3b：未解析 profile 的 destructive prune 拒绝 ----------------
    def test_03b_prune_destructive_refused_without_profile(self):
        seat = self._seat("seat-m")
        seat.parent.mkdir(parents=True)
        seat.write_text(
            '[broker]\nprofile = "missing"\nnamespace = "ns31"\n\n'
            '[agent]\nid = "seat-m"\nworktree = "master"\n', encoding="utf-8")
        data = self.home / "agents" / "ns31" / "seat-m"
        data.mkdir(parents=True)
        old = time.time() - 120 * 86400
        os.utime(data, (old, old))
        r = self._cli(["-c", "seat-m@ns31", "prune", "--policy", "delete",
                       "--yes", "--stale-after", "0"])
        self.assertEqual(r.returncode, 2, r.stderr)
        self.assertIn("profile", r.stderr)
        self.assertTrue(seat.is_file(), "拒绝 destructive prune 后席位 toml 必须完好")
        self.assertTrue(data.is_dir(), "拒绝 destructive prune 后数据目录必须完好")
        dry = self._cli(["-c", "seat-m@ns31", "prune", "--policy", "delete",
                         "--stale-after", "0"])
        self.assertEqual(dry.returncode, 0, dry.stderr)

    # -- 组 4：adopt 迁移 ----------------------------------------------
    def test_04_adopt_migrates_legacy_seat(self):
        p = _free_port()
        r = self._cli(["env", "init", "prod", "--host", "127.0.0.1",
                       "--port", str(p)])
        self.assertEqual(r.returncode, 0, r.stderr)
        r = self._cli(["register", "--id", "legacy", "--namespace", "ns31",
                       "--worktree", "master", "--host", "127.0.0.1",
                       "--port", "1883"])
        self.assertEqual(r.returncode, 0, r.stderr)
        seat = self._seat("legacy")
        self.assertIn('host = "127.0.0.1"', seat.read_text(encoding="utf-8"))
        adopted = self._cli(["env", "adopt", "legacy", "--profile", "prod"])
        self.assertEqual(adopted.returncode, 0, adopted.stderr)
        text = seat.read_text(encoding="utf-8")
        self.assertIn('profile = "prod"', text)
        self.assertNotIn("host =", text)
        self.assertNotIn("port =", text)
        cfg = load_config(str(seat), mkdir=False)
        self.assertEqual((cfg.host, cfg.port), ("127.0.0.1", p))
        self.assertIn("legacy", text)          # [agent] 段保留

    # -- 组 6：registration_broker 惰性 fallback（P3-3） ----------------
    def test_06_registration_broker_lazy_fallback(self):
        p = _free_port()
        r = self._cli(["env", "init", "lazy", "--host", "127.0.0.1",
                       "--port", str(p), "--default"])
        self.assertEqual(r.returncode, 0, r.stderr)
        calls: list = []

        def _boom():
            calls.append("fallback")
            raise AssertionError("fallback 不应被调用")

        sel = env_store.registration_broker(fallback=_boom)
        self.assertEqual(sel["mode"], "profile")
        self.assertEqual(sel["profile"], "lazy")
        self.assertEqual(calls, [])
        sel2 = env_store.registration_broker(host="127.0.0.1", port=p,
                                             fallback=_boom)
        self.assertEqual(sel2["mode"], "tcp")
        self.assertEqual((sel2["host"], sel2["port"]), ("127.0.0.1", p))
        self.assertEqual(calls, [])
        # 只有缺端口等真正需要兜底时才调 fallback
        sel3 = env_store.registration_broker(
            host="127.0.0.1", fallback=lambda: (calls.append("fb") or
                                                ("127.0.0.1", 1883)))
        self.assertEqual((sel3["host"], sel3["port"]), ("127.0.0.1", 1883))
        self.assertEqual(calls, ["fb"])

    # -- 组 5：无 env.toml 逐字节回退 ----------------------------------
    def test_05_no_env_falls_back_to_example_template(self):
        self.assertFalse(env_store.env_path().exists())
        r = self._cli(["register", "--id", "fallback", "--namespace", "ns31",
                       "--worktree", "master"])
        self.assertEqual(r.returncode, 0, r.stderr)
        text = self._seat("fallback").read_text(encoding="utf-8")
        self.assertIn('host = "127.0.0.1"', text)
        self.assertIn("port = 1883", text)
        self.assertNotIn("profile =", text)
        cfg = load_config(str(self._seat("fallback")), mkdir=False)
        self.assertEqual((cfg.host, cfg.port), ("127.0.0.1", 1883))


if __name__ == "__main__":
    unittest.main(verbosity=2)
