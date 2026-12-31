"""批31 T2 单元测试：真 mosquitto TLS + WS + mTLS + CONNACK 四态红锚。

运行：`python -m unittest tests.unit.test_b31_wss_client -v`
（要求本机有 mosquitto 与 mosquitto_passwd；Windows 默认路径
`C:\\Program Files\\mosquitto`）。
"""
from __future__ import annotations

import os
import json
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code"))

from common_config import Config, load_config  # noqa: E402
from mqtt_conn import (  # noqa: E402
    CONN_AUTH_REJECTED, CONN_OK, CONN_TLS_CERT_INVALID, connect_and_wait,
    make_client, parse_broker_url, probe_broker,
)

FIX = ROOT / "tests" / "fixtures" / "tls"
CA = FIX / "ca.crt"
SRV = FIX / "srv.crt"
SRV_KEY = FIX / "srv.key"
SRV_HOSTONLY = FIX / "srv-hostonly.crt"
SRV_HOSTONLY_KEY = FIX / "srv-hostonly.key"
CLI_CERT = FIX / "cli.crt"
CLI_KEY = FIX / "cli.key"


def _find_exe(*names: str) -> str:
    for name in names:
        hit = shutil.which(name)
        if hit:
            return hit
    for cand in (r"C:\Program Files\mosquitto\mosquitto.exe",
                 r"C:\Program Files\mosquitto\mosquitto_passwd.exe",
                 "/usr/sbin/mosquitto", "/usr/bin/mosquitto_passwd"):
        if Path(cand).name in names and Path(cand).exists():
            return cand
    raise RuntimeError(f"找不到 {'/'.join(names)}（本测试要求真 mosquitto）")


MOSQ = _find_exe("mosquitto", "mosquitto.exe")
PASSWD = _find_exe("mosquitto_passwd", "mosquitto_passwd.exe")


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


def _make_passwd(tmp: Path, user: str = "u", password: str = "secret") -> Path:
    pw = tmp / f"passwd-{user}-{time.time_ns()}"
    r = subprocess.run([PASSWD, "-c", "-b", str(pw), user, password],
                       capture_output=True, text=True)
    if r.returncode:
        raise RuntimeError(f"mosquitto_passwd 失败：{r.stderr}")
    return pw


def _start_broker(tmp: Path, port: int, *, passwd: Path, certfile: Path,
                  keyfile: Path, require_cert: bool = False) -> subprocess.Popen:
    conf = tmp / f"mosq-{port}.conf"
    conf.write_text(
        f"listener {port} 127.0.0.1\n"
        "protocol websockets\n"
        "allow_anonymous false\n"
        f"password_file {passwd}\n"
        f"cafile {CA}\n"
        f"certfile {certfile}\n"
        f"keyfile {keyfile}\n"
        f"require_certificate {'true' if require_cert else 'false'}\n",
        encoding="utf-8",
    )
    log = open(tmp / f"mosq-{port}.log", "w", encoding="utf-8")
    proc = subprocess.Popen([MOSQ, "-c", str(conf), "-v"],
                            stdout=log, stderr=subprocess.STDOUT)
    if not _wait_port(port):
        proc.terminate()
        proc.wait(timeout=5)
        log.close()
        raise AssertionError(f"mosquitto 未在 {port} 监听：\n"
                             + (tmp / f"mosq-{port}.log").read_text(encoding="utf-8"))
    log.close()
    return proc


def _stop(proc: subprocess.Popen) -> None:
    try:
        proc.terminate()
        proc.wait(timeout=5)
    except Exception:  # noqa: BLE001
        proc.kill()


def _cfg(url: str, tmp: Path, *, ca: str | None = str(CA), user: str = "u",
         passwd_file: str | None = None, cert: str | None = None,
         key: str | None = None) -> Config:
    cfg = Config()
    cfg.broker_url = url
    cfg.broker_ca_cert = "" if ca is None else ca
    cfg.broker_username = user
    if passwd_file is not None:
        cfg.broker_password_file = passwd_file
    cfg.broker_client_cert = cert or ""
    cfg.broker_client_key = key or ""
    cfg.config_base_dir = tmp
    return cfg


class TlsFixtureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        for p in (CA, SRV, SRV_KEY, SRV_HOSTONLY, SRV_HOSTONLY_KEY, CLI_CERT, CLI_KEY):
            if not p.is_file():
                raise RuntimeError(f"TLS 测试夹具缺失：{p}")

    def setUp(self):
        self.tmp = Path(self.enterContext(
            tempfile.TemporaryDirectory(prefix="b31-t2-")))
        self.pw = _make_passwd(self.tmp)
        self.secret = self.tmp / "client.secret"
        self.secret.write_text("secret\n", encoding="utf-8")
        self.procs: list[subprocess.Popen] = []

    def tearDown(self):
        for proc in self.procs:
            _stop(proc)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _broker(self, port: int, *, certfile=SRV, keyfile=SRV_KEY,
                require_cert=False) -> int:
        proc = _start_broker(self.tmp, port, passwd=self.pw,
                             certfile=certfile, keyfile=keyfile,
                             require_cert=require_cert)
        self.procs.append(proc)
        return port

    # ── 红锚 1：未配 CA / 错 CA 必拒 ─────────────────────────────
    def test_no_ca_is_rejected(self):
        port = self._broker(_free_port())
        cfg = _cfg(f"wss://localhost:{port}", self.tmp,
                   ca=None, passwd_file=str(self.secret))
        res = probe_broker(cfg, timeout=5.0)
        self.assertFalse(res.ok, res.detail)
        self.assertEqual(res.code, CONN_TLS_CERT_INVALID, res.detail)

    def test_wrong_ca_is_rejected(self):
        port = self._broker(_free_port())
        cfg = _cfg(f"wss://localhost:{port}", self.tmp,
                   ca=str(FIX / "wrong-ca.crt"), passwd_file=str(self.secret))
        res = probe_broker(cfg, timeout=5.0)
        self.assertFalse(res.ok, res.detail)
        self.assertEqual(res.code, CONN_TLS_CERT_INVALID, res.detail)

    # ── 红锚 2：错主机名必拒（证书 SAN 不含 IP）──────────────────
    def test_wrong_hostname_is_rejected(self):
        port = self._broker(_free_port(), certfile=SRV_HOSTONLY,
                            keyfile=SRV_HOSTONLY_KEY)
        cfg = _cfg(f"wss://127.0.0.1:{port}", self.tmp,
                   passwd_file=str(self.secret))
        res = probe_broker(cfg, timeout=5.0)
        self.assertFalse(res.ok, res.detail)
        self.assertEqual(res.code, CONN_TLS_CERT_INVALID, res.detail)

    # ── 红锚 3：账密态（正确 OK / 错密 AUTH_REJECTED 且不等超时）──
    def test_auth_states(self):
        port = self._broker(_free_port())
        good = _cfg(f"wss://localhost:{port}", self.tmp,
                    passwd_file=str(self.secret))
        res = probe_broker(good, timeout=5.0)
        self.assertTrue(res.ok, res.detail)
        self.assertEqual(res.code, CONN_OK, res.detail)

        bad_pw = self.tmp / "bad.pass"
        bad_pw.write_text("wrong-password", encoding="utf-8")
        bad = _cfg(f"wss://localhost:{port}", self.tmp, passwd_file=str(bad_pw))
        t0 = time.monotonic()
        res = probe_broker(bad, timeout=10.0)
        elapsed = time.monotonic() - t0
        self.assertFalse(res.ok, res.detail)
        self.assertEqual(res.code, CONN_AUTH_REJECTED, res.detail)
        self.assertLess(elapsed, 6.0, f"错密应立返，不应等超时（{elapsed:.2f}s）")

    # ── 红锚 4：mTLS 无证被拒、有证连通 ──────────────────────────
    def test_mtls_requires_client_cert(self):
        port = self._broker(_free_port(), require_cert=True)
        no_cert = _cfg(f"wss://localhost:{port}", self.tmp,
                       passwd_file=str(self.secret))
        res = probe_broker(no_cert, timeout=5.0)
        self.assertFalse(res.ok, res.detail)

        with_cert = _cfg(f"wss://localhost:{port}", self.tmp,
                         passwd_file=str(self.secret),
                         cert=str(CLI_CERT), key=str(CLI_KEY))
        res = probe_broker(with_cert, timeout=5.0)
        self.assertTrue(res.ok, res.detail)
        self.assertEqual(res.code, CONN_OK, res.detail)

    # ── 红锚 5：BOM/单行尾换行归一；密码原文不落 doctor 输出 ─────
    def test_password_bom_and_sentinel_never_leaks(self):
        port = self._broker(_free_port())
        sentinel = "SENTINEL_b31_2f9c"
        pw = self.tmp / "sentinel.pass"
        pw.write_bytes(("\ufeff" + sentinel + "\r\n").encode("utf-8"))
        cfg = _cfg(f"wss://localhost:{port}", self.tmp, passwd_file=str(pw))
        # 密码文件里是 sentinel；broker 侧用户密码是 secret ⇒ AUTH_REJECTED，
        # 但读取必须剥 BOM/CRLF 后原样提交（错误信息不得包含 sentinel）。
        res = probe_broker(cfg, timeout=5.0)
        self.assertEqual(res.code, CONN_AUTH_REJECTED, res.detail)
        self.assertNotIn(sentinel, res.detail)

        # 用真实 secret（带 BOM/CRLF）连上：证明 BOM/CRLF 归一正确
        pw2 = self.tmp / "good-bom.pass"
        pw2.write_bytes(("\ufeffsecret\r\n").encode("utf-8"))
        cfg2 = _cfg(f"wss://localhost:{port}", self.tmp, passwd_file=str(pw2))
        res2 = probe_broker(cfg2, timeout=5.0)
        self.assertTrue(res2.ok, res2.detail)

    # ── 附加红锚：URL/同层双真源/明文口令/代理收窄/加密私钥 ─────
    def test_proxy_value_never_echoed(self):
        sentinel = "SENTINEL_b31_proxy_71c4"
        path = self.tmp / "bad-proxy.toml"
        path.write_text(
            '[broker]\nnamespace = "ns"\nproxy = "http://user:%s@proxy:8080"\n'
            '[agent]\nid = "b31-p"\nworktree = "master"\n' % sentinel,
            encoding="utf-8",
        )
        with self.assertRaises(ValueError) as cm:
            load_config(str(path), mkdir=False)
        self.assertNotIn(sentinel, str(cm.exception))

    def test_bad_ca_is_config_error(self):
        cfg = _cfg("wss://localhost:1", self.tmp, passwd_file=str(self.secret),
                   ca=str(FIX / "README.md"))
        with self.assertRaises(ValueError, msg="非 PEM CA 必须归一为 ValueError"):
            make_client(cfg, client_id="b31-bad-ca")

    def test_url_parser_rejects_userinfo_and_bad_scheme(self):
        with self.assertRaises(ValueError):
            parse_broker_url("wss://user:pass@localhost/mqtt")
        with self.assertRaises(ValueError):
            parse_broker_url("mqtt://localhost:1883")
        ep_tls = parse_broker_url("tls://localhost")
        self.assertEqual((ep_tls.scheme, ep_tls.port, ep_tls.ws_path), ("tls", 8883, ""))
        ep_mqtts = parse_broker_url("mqtts://localhost:8883")
        self.assertEqual((ep_mqtts.scheme, ep_mqtts.port, ep_mqtts.ws_path), ("mqtts", 8883, ""))
        ep = parse_broker_url("wss://localhost/mqtt")
        self.assertEqual((ep.scheme, ep.port, ep.ws_path), ("wss", 443, "/mqtt"))

    def test_url_error_never_leaks_sentinel(self):
        """P1-1 红锚：含 query token / 畸形 userinfo 的 URL 错误文本零回显。"""
        sentinel = "SENTINEL_b31_url_6d1f"
        bad_urls = (
            f"wss://broker.example/mqtt?token={sentinel}",
            f"wss://user:{sentinel}@[::1",
        )
        for i, bad in enumerate(bad_urls):
            with self.assertRaises(ValueError) as cm:
                parse_broker_url(bad)
            self.assertNotIn(sentinel, str(cm.exception),
                             f"parse_broker_url 回显了哨兵：{cm.exception}")
            seat = self.tmp / f"url-leak-{i}.toml"
            seat.write_text(
                f'[broker]\nurl = {json.dumps(bad)}\nnamespace = "ns"\n'
                '[agent]\nid = "b31-url-seat"\nworktree = "master"\n',
                encoding="utf-8",
            )
            env = dict(os.environ, MQTT_AGENT_HOME=str(self.tmp / "home"))
            r = subprocess.run(
                [sys.executable, str(ROOT / "code/agentc.py"), "-c", str(seat), "doctor"],
                cwd=str(ROOT), env=env, capture_output=True, text=True,
                encoding="utf-8", errors="replace", timeout=30)
            self.assertNotIn(sentinel, r.stdout + r.stderr,
                             f"agentc stderr 回显了哨兵：{r.stdout}{r.stderr}")

    def test_empty_url_and_profile_rejected(self):
        """P2-1 红锚：空 url / 空 profile 必须 rc2，绝不静默回落 127.0.0.1:1883。"""
        base = """[broker]
namespace = "ns"
{broker}
[agent]
id = "b31-empty"
worktree = "master"
"""
        for name, broker in (("url", 'url = ""'), ("profile", 'profile = ""')):
            path = self.tmp / f"empty-{name}.toml"
            path.write_text(base.format(broker=broker), encoding="utf-8")
            with self.assertRaises(ValueError, msg=name) as cm:
                load_config(str(path), mkdir=False)
            self.assertIn("为空", str(cm.exception), f"{name} 空值必须显式拒绝")
            env = dict(os.environ, MQTT_AGENT_HOME=str(self.tmp / "home"))
            r = subprocess.run(
                [sys.executable, str(ROOT / "code/agentc.py"), "-c", str(path), "doctor"],
                cwd=str(ROOT), env=env, capture_output=True, text=True,
                encoding="utf-8", errors="replace", timeout=30)
            self.assertEqual(r.returncode, 2, f"{name} 空值 agentc 必须 rc2：{r.stdout}{r.stderr}")

    def test_load_config_same_layer_conflicts(self):
        base = """[broker]
namespace = "ns"
{broker}
[agent]
id = "b31-t"
worktree = "master"
"""
        cases = {
            "url+host": 'host = "127.0.0.1"\nurl = "wss://localhost:1"',
            "profile+host": 'profile = "p"\nhost = "127.0.0.1"',
            "plaintext password": 'host = "127.0.0.1"\nport = 1\npassword = "x"',
            "proxy env": 'host = "127.0.0.1"\nport = 1\nproxy = "env"',
            "cert/key pair": 'host = "127.0.0.1"\nport = 1\nclient_cert = "a"',
        }
        for name, broker in cases.items():
            path = self.tmp / f"bad-{abs(hash(name))}.toml"
            path.write_text(base.format(broker=broker), encoding="utf-8")
            with self.assertRaises(ValueError, msg=name):
                load_config(str(path), mkdir=False)

    def test_encrypted_client_key_rejected(self):
        key = self.tmp / "enc.key"
        key.write_text("-----BEGIN ENCRYPTED PRIVATE KEY-----\nAAAA\n"
                       "-----END ENCRYPTED PRIVATE KEY-----\n", encoding="utf-8")
        cfg = _cfg("wss://localhost:1", self.tmp, passwd_file=str(self.secret),
                   cert=str(CLI_CERT), key=str(key))
        with self.assertRaises(ValueError, msg="加密私钥必须拒绝"):
            make_client(cfg, client_id="b31-enc-key")

    def test_connect_and_wait_returns_net_unreachable(self):
        port = _free_port()  # 无人监听
        cfg = _cfg(f"wss://localhost:{port}", self.tmp, passwd_file=str(self.secret))
        client = make_client(cfg, client_id="b31-net", reconnect_on_failure=False)
        res = connect_and_wait(client, cfg, timeout=2.0)
        self.assertEqual(res.code, "NET_UNREACHABLE", res.detail)


if __name__ == "__main__":
    unittest.main(verbosity=2)
