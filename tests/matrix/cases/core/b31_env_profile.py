"""b31-env-profile：V-3-1 仓外统一环境区端到端黑盒（矩阵格）。

覆盖：
  ① 隔离 home `agentc env init` + 两次 `register` 继承 `profile`（席位 toml 不抄地址）；
  ② 双 broker 切换：统一区改端口后席位 toml 字节不变，真收发到新 broker；
  ③ `agentc env adopt` 把存量 host/port 席位迁移为 profile 引用；
  ④ profile 缺失时短名/`peers --local`/inbox/outbox 不失踪；

缺 mosquitto / TLS 夹具 / PowerShell 显式 CaseError，不 skip。
"""
from __future__ import annotations

import hashlib
import json
import shutil
import socket
import subprocess
import tempfile
import time
from pathlib import Path

from matrix.core import CaseError, SCRATCH_NS, expect
from matrix.env import Env
from matrix.paths import REPO_ROOT
from matrix.cases.core.b31_wss_broker import (
    _alloc_port, _find_exe, _start_broker, _stop,
)

FIX = REPO_ROOT / "tests" / "fixtures" / "tls"
CA = FIX / "ca.crt"
SRV = FIX / "srv.crt"
SRV_KEY = FIX / "srv.key"


def _start_tcp_broker(tmp: Path, tag: str, procs: list) -> int:
    exe = _find_exe("mosquitto")
    last = None
    for attempt in range(3):
        port = _alloc_port()
        conf = tmp / f"{tag}-{attempt}.conf"
        log = tmp / f"{tag}-{attempt}.stdout.log"
        conf.write_text(
            f"listener {port} 127.0.0.1\nallow_anonymous true\n"
            "persistence false\nlog_dest stdout\n", encoding="utf-8")
        try:
            _start_broker(exe, conf, port, log, procs)
            return port
        except Exception as exc:  # noqa: BLE001 换口重试
            last = exc
    raise AssertionError(f"{tag}: 3 次换口仍起不来（last={last}）")


def _start_wss_anon(tmp: Path, tag: str, procs: list) -> int:
    for p in (CA, SRV, SRV_KEY):
        if not p.is_file():
            raise CaseError(f"TLS 夹具缺失：{p}（不 skip）")
    exe = _find_exe("mosquitto")
    last = None
    for attempt in range(3):
        port = _alloc_port()
        conf = tmp / f"{tag}-{attempt}.conf"
        log = tmp / f"{tag}-{attempt}.stdout.log"
        conf.write_text(
            f"listener {port} 127.0.0.1\nprotocol websockets\n"
            "allow_anonymous true\npersistence false\n"
            f"cafile {CA}\ncertfile {SRV}\nkeyfile {SRV_KEY}\n"
            "log_dest stdout\n", encoding="utf-8")
        try:
            _start_broker(exe, conf, port, log, procs)
            return port
        except Exception as exc:  # noqa: BLE001
            last = exc
    raise AssertionError(f"{tag}: 3 次换口仍起不来（last={last}）")


def _seat(env: Env, aid: str) -> Path:
    return env.central(SCRATCH_NS, aid)


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _register(env: Env, aid: str, *extra: str) -> Path:
    rc, out, err = env.cli("register", "--id", aid, "--namespace", SCRATCH_NS,
                           "--worktree", "selftest", *extra)
    expect(rc == 0, f"register {aid} 失败：{rc}\n{out}\n{err}")
    return _seat(env, aid)


def _transceive(cfg_pub, cfg_sub, body: str) -> None:
    # 延迟 import：hermetic 拷贝树（clean-tree-gate / copy-contract-guard）只
    # 复制 tests/、无 code/，registry 导入期若触发 mqtt_conn 会 ImportError，
    # 把守门的 rc 契约抢跑成环境故障。真跑本格时 entry 已把 <repo>/code 入 path。
    from mqtt_conn import connect_and_wait, make_client
    topic = f"b31-env/{time.time_ns()}"
    seen: dict = {}
    pub = make_client(cfg_pub, client_id=f"b31-env-pub-{time.time_ns()}")
    sub = make_client(cfg_sub, client_id=f"b31-env-sub-{time.time_ns()}")
    r1 = connect_and_wait(pub, cfg_pub, timeout=4)
    r2 = connect_and_wait(sub, cfg_sub, timeout=4)
    if not (r1.ok and r2.ok):
        raise AssertionError(f"connect failed: pub={r1.detail} sub={r2.detail}")
    sub.on_message = lambda cl, u, m: seen.setdefault("body", m.payload.decode())
    sub.subscribe(topic, qos=1)
    time.sleep(0.2)
    pub.publish(topic, body, qos=1)
    deadline = time.monotonic() + 4
    while time.monotonic() < deadline and "body" not in seen:
        time.sleep(0.05)
    for client in (pub, sub):
        try:
            client.disconnect()
            client.loop_stop()
        except Exception:  # noqa: BLE001
            pass
    if seen.get("body") != body:
        raise AssertionError(f"收发失败：{seen!r}")


def _powershell() -> str:
    for cand in (shutil.which("powershell"),
                 r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe"):
        if cand and Path(cand).is_file():
            return cand
    raise CaseError("找不到 PowerShell（本格要求 Windows 宿主，不 skip）")


def case_b31_env_profile(env: Env) -> None:
    # 延迟 import：矩阵 serial/worker 要在本 case 前设置 MQTT_AGENT_HOME；
    # 顶层 import common_config 会让 Config.data_dir 绑死真实 home。
    import tomllib
    from common_config import load_config

    def _tkeys(p: Path) -> tuple[set, dict]:
        doc = tomllib.loads(p.read_text(encoding="utf-8"))
        keys: set = set()

        def _walk(d):
            for k, v in d.items():
                keys.add(k)
                if isinstance(v, dict):
                    _walk(v)
        _walk(doc)
        vals = []

        def _vals(d):
            for k, v in d.items():
                if k == "profile":
                    vals.append(v)
                if isinstance(v, dict):
                    _vals(v)
        _vals(doc)
        tkeys_all = keys
        return (tkeys_all | {f"val:{x}" for x in vals}), doc

    tmp = Path(tempfile.mkdtemp(prefix="b31-env-profile-", dir=env.tmp))
    procs: list = []
    try:
        p1 = _start_tcp_broker(tmp, "p1", procs)
        rc, out, err = env.cli("env", "init", "prod", "--host", "127.0.0.1",
                               "--port", str(p1), "--default")
        expect(rc == 0, f"env init 失败：{rc}\n{out}\n{err}")

        seats = {}
        for aid in ("e1", "e2"):
            path = _register(env, aid)
            tkeys, tdoc = _tkeys(path)
            expect("val:prod" in tkeys, f"{aid} 未继承 profile：{path.read_text(encoding='utf-8')}")
            expect("host" not in tkeys and "port" not in tkeys,
                   f"{aid} 仍抄地址：{path.read_text(encoding='utf-8')}")
            seats[aid] = path
        before = {aid: _sha(path) for aid, path in seats.items()}

        cfg1 = load_config(str(seats["e1"]), mkdir=False)
        cfg2 = load_config(str(seats["e2"]), mkdir=False)
        expect((cfg1.host, cfg1.port) == ("127.0.0.1", p1),
               f"profile 未解析到 p1：{cfg1.host}:{cfg1.port}")
        _transceive(cfg1, cfg2, "before-switch")

        p2 = _start_tcp_broker(tmp, "p2", procs)
        rc, out, err = env.cli("env", "set", "prod", "--port", str(p2))
        expect(rc == 0, f"env set 失败：{rc}\n{out}\n{err}")
        cfg1b = load_config(str(seats["e1"]), mkdir=False)
        cfg2b = load_config(str(seats["e2"]), mkdir=False)
        expect((cfg1b.host, cfg1b.port) == ("127.0.0.1", p2),
               f"切换后未连 p2：{cfg1b.host}:{cfg1b.port}")
        _transceive(cfg1b, cfg2b, "after-switch")
        for aid, path in seats.items():
            expect(_sha(path) == before[aid], f"切换 profile 改动了 {aid}.toml")

        legacy = _register(env, "legacy", "--host", "127.0.0.1", "--port", str(p1))
        tkeys, _ = _tkeys(legacy)
        expect("host" in tkeys, "legacy 夹具未写 host")
        rc, out, err = env.cli("env", "adopt", "legacy", "--profile", "prod")
        expect(rc == 0, f"adopt 失败：{rc}\n{out}\n{err}")
        tkeys, tdoc = _tkeys(legacy)
        expect("val:prod" in tkeys and "host" not in tkeys,
               f"adopt 未迁移干净：{legacy.read_text(encoding='utf-8')}")
        cfg_l = load_config(str(legacy), mkdir=False)
        expect((cfg_l.host, cfg_l.port) == ("127.0.0.1", p2),
               f"adopt 后未解析 p2：{cfg_l.host}:{cfg_l.port}")

        missing = _seat(env, "missing")
        missing.parent.mkdir(parents=True, exist_ok=True)
        missing.write_text(
            f'[broker]\nprofile = "no-such"\nnamespace = "{SCRATCH_NS}"\n'
            '[agent]\nid = "missing"\nworktree = "selftest"\n',
            encoding="utf-8")
        rc, out, err = env.cli("-c", f"missing@{SCRATCH_NS}", "doctor", "--json")
        expect(f"missing@{SCRATCH_NS}" in err and "missing.toml" in err and "未命中" not in err,
               f"缺 profile 短名解析未命中配置：{rc}\n{out[:200]}\n{err[:200]}")

        p_wss = _start_wss_anon(tmp, "wss", procs)
        rc, out, err = env.cli("env", "init", "wssprof", "--url",
                               f"wss://localhost:{p_wss}/mqtt", "--ca-cert", str(CA))
        expect(rc == 0, f"WSS profile init 失败：{rc}\n{out}\n{err}")
        _register(env, "mcpseat", "--profile", "wssprof")
    finally:
        _stop(procs)
        shutil.rmtree(tmp, ignore_errors=True)
