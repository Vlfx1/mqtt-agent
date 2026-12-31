"""b65-v2-build-and-acl：批 65 T3 单源守门 + 隔离 ACL/权限 + 烟测与回滚门 + 真实 Mosquitto MQTTv5。

无 skip 硬断言覆盖：单源变异（隔离副本）、5 角色 ACL、P2-7 空 user 段、--require-acl fail-closed、
uid=100/gid=101 文件 r 与父目录 x 权限、真实 Mosquitto MQTTv5 隔离/`v2/+` granted/写 `0x87`/越界 0 泄露、
deploy_smoke v2 判据正反、entrypoint 严格枚举与 rebuild 跨 major 回滚（mock docker + 真实 SQLite/HTTP）。
"""
from __future__ import annotations
import ast
import http.server
import importlib.util
import json
import os
import re
import secrets
import shutil
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest import mock
if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)
from matrix import db_seed as ds
from matrix.core import expect
from matrix.env import Env
REPO_ROOT = Path(__file__).resolve().parents[4]
DEPLOY = REPO_ROOT / "deploy"
def _load_mod(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod
CB = GEN = BP = SMOKE = None
import paho.mqtt.client as mqtt
from paho.mqtt.enums import MQTTProtocolVersion
MCP_4 = {"bus_send", "bus_brief", "bus_query", "bus_doctor"}
def _find_shell_exe(name: str) -> str:
    """跨 Git Bash / PowerShell 解析 sh/bash：PATH → 注册表 GitForWindows → git 路径推导 → 常见目录。"""
    for cand in (shutil.which(name), shutil.which(name + ".exe")):
        if cand and Path(cand).is_file():
            return str(Path(cand).resolve())
    roots = []
    if os.name == "nt":
        try:
            import winreg
            for hive in (winreg.HKEY_LOCAL_MACHINE, winreg.HKEY_CURRENT_USER):
                try:
                    with winreg.OpenKey(hive, r"SOFTWARE\GitForWindows") as k:
                        roots.append(Path(winreg.QueryValueEx(k, "InstallPath")[0]))
                except OSError:
                    pass
        except ImportError:
            pass
    git_exe = shutil.which("git") or shutil.which("git.exe")
    if git_exe:
        gp = Path(git_exe).resolve().parent; roots += [gp, gp.parent]
    for r in (os.environ.get("ProgramFiles", "C:/Program Files"), os.environ.get("ProgramFiles(x86)", "C:/Program Files (x86)")):
        roots.append(Path(r) / "Git")
    if os.environ.get("LOCALAPPDATA"):
        roots.append(Path(os.environ["LOCALAPPDATA"]) / "Programs" / "Git")
    for c in [root / sub / f"{name}.exe" for root in roots for sub in (Path("usr/bin"), Path("bin"))]:
        if c.is_file():
            return str(c.resolve())
    raise AssertionError(f"找不到 {name}（PATH、Git 注册表与常见路径均无，禁止 skip）")
def _free_port(exclude: set[int]) -> int:
    for _ in range(40):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        if port in exclude or port in (1883, 1884, 1886, 9001, 11883):
            continue
        p2 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            p2.bind(("0.0.0.0", port))
            return port
        except OSError:
            continue
        finally:
            p2.close()
    raise RuntimeError("无法分配空闲测试端口")
def _mosquitto_exe() -> str:
    found = shutil.which("mosquitto") or shutil.which("mosquitto.exe")
    pf = os.environ.get("ProgramFiles", "C:/Program Files")
    for c in ([found] if found else []) + [str(Path(pf) / "mosquitto" / "mosquitto.exe"), "/usr/sbin/mosquitto", "/usr/local/sbin/mosquitto"]:
        if c and Path(c).is_file():
            return c
    raise AssertionError("未找到本机 mosquitto（b65 须真实 broker 实测，禁止 skip）")
def _shim_env(shim_dir: Path) -> dict:
    """临时 PATH：提供 python3/python 指向当前解释器与可执行 shell 工具目录，兼容 PowerShell。"""
    shim_dir.mkdir(parents=True, exist_ok=True)
    py_posix = Path(sys.executable).as_posix()
    for name in ("python3", "python"):
        s = shim_dir / name
        s.write_text(f'#!/bin/sh\nexec "{py_posix}" "$@"\n', encoding="utf-8", newline="\n")
        os.chmod(s, 0o755)
    sh_exe = _find_shell_exe("sh")
    env = dict(os.environ)
    extra_paths = [str(shim_dir), str(Path(sh_exe).resolve().parent)]
    env["PATH"] = os.pathsep.join(extra_paths) + os.pathsep + env.get("PATH", "")
    return env
def _rmtree_strict(p: Path) -> None:
    def _on(func, path, _exc):
        try: os.chmod(path, stat.S_IWRITE); func(path)
        except OSError: pass
    for attempt in range(5):
        if not p.exists(): return
        shutil.rmtree(p, onexc=_on)
        if not p.exists(): return
        time.sleep(0.25 * (attempt + 1))
    expect(not p.exists(), f"临时目录未清理干净（残留）: {p}")

# ------------------------------------------------------------------ 1. 单源守门
def _check_single_source(tmp: Path) -> None:
    tmp.mkdir(parents=True, exist_ok=True)
    real_df = DEPLOY / "Dockerfile"
    real_txt = real_df.read_text(encoding="utf-8")
    cur_errs = CB.check_dockerfile_manifest_sync(real_df, CB.BUNDLE_MANIFEST)
    if "COPY code/hooks/" in real_txt:
        expect(any("code/hooks/" in e for e in cur_errs), f"仓内仍含 hooks 整树 COPY 应捕获：{cur_errs}")
    else:
        expect(cur_errs == [], f"W2 摘除 hooks 整树 COPY 后仓内真实 Dockerfile 应 0 errs：{cur_errs}")
    clean_df = "\n".join(ln for ln in real_txt.splitlines() if "COPY code/hooks/" not in ln) + "\n"
    clean_man = {k: v for k, v in CB.BUNDLE_MANIFEST.items() if not str(v).startswith("code/hooks/")}
    p = tmp / "Dockerfile"
    p.write_text(clean_df, encoding="utf-8")
    expect(CB.check_dockerfile_manifest_sync(p, clean_man) == [], "W2 目标态干净副本应 0 drift")
    # 批66：等价替换为对 agentc_cmds_bus.py 的单行/独占源行校验
    bus_rel = "code/agentc_cmds_bus.py"
    def _strip_src(df_txt: str) -> str:
        out, cur = [], []
        for ln in df_txt.splitlines(keepends=True):
            cur.append(ln)
            if not ln.rstrip().endswith("\\"):
                txt = "".join(cur); cur = []
                if bus_rel in txt and txt.lstrip().startswith("COPY"):
                    toks = [tk for tk in txt.replace("\\\n", " ").replace("\\", " ").split() if tk != bus_rel]
                    if len(toks) >= 3:
                        out.append(" ".join(toks) + "\n")
                else:
                    out.append(txt)
        return "".join(out)
    base_df = _strip_src(clean_df)
    s_df = base_df + f"COPY {bus_rel} /app/agentc_cmds_bus.py\n"
    p.write_text(s_df, encoding="utf-8")
    expect(CB.check_dockerfile_manifest_sync(p, clean_man) == [], f"合法单行 COPY bus 模块应放行：{CB.check_dockerfile_manifest_sync(p, clean_man)}")
    (tmp / "code").mkdir(exist_ok=True)
    (tmp / "code" / "rogue_new.py").write_text("# unregistered\n", encoding="utf-8")
    m6 = base_df + f"COPY {bus_rel} code/agentc.py /app/\n"
    mutations = [ ("M1 未登记显式 py COPY", clean_df + "\nCOPY code/rogue_new.py /app/rogue_new.py\n"), ("M2 hooks 整树目录 COPY 旁路", clean_df.replace(
            "COPY code/config.example.toml /app/config.example.toml", "COPY code/hooks/ /app/hooks/\nCOPY code/config.example.toml /app/config.example.toml", 1)),
        ("M3 漏 COPY 已登记模块", clean_df.replace("code/agentc.py ", "", 1)), ("M4 COPY 目标路径错配", clean_df.replace("code/agentc.py ", "", 1) + "\nCOPY code/agentc.py /app/wrong_agentc.py\n"),
        ("M5 非白名单 deploy py 混入", clean_df + "\nCOPY deploy/evil.py /app/evil.py\n"), ("M6 agentc_cmds_bus 未独占行也无独立 COPY", m6), ("M7 --from 绕过 /app py 校验", clean_df + "\nCOPY --from=evil code/agentc.py /app/agentc.py\n"), ]
    for label, text in mutations:
        expect(text != clean_df, f"{label} 变异未生效")
        p.write_text(text, encoding="utf-8")
        expect(bool(CB.check_dockerfile_manifest_sync(p, clean_man)), f"单源变异应判红：{label}")
    # M8 放行目录 code/webui/ 内藏 .py 必须被抓
    rroot = tmp / "rroot"; (rroot / "deploy").mkdir(parents=True, exist_ok=True); (rroot / "code" / "webui").mkdir(parents=True, exist_ok=True)
    (rroot / "code" / "webui" / "evil.py").write_text("# hidden py\n", encoding="utf-8"); rp = rroot / "deploy" / "Dockerfile"; rp.write_text(clean_df, encoding="utf-8")
    expect(any("code/webui/" in e and ".py" in e for e in CB.check_dockerfile_manifest_sync(rp, clean_man)), "code/webui/ 目录混入 .py 未判红")
    (rroot / "code" / "webui" / "evil.py").unlink()
    expect(CB.check_dockerfile_manifest_sync(rp, clean_man) == [], "清除 webui/.py 后未回绿")
    # bundle_check 单源钩子行为：mock 校验返回哨兵错误 → 真实 bundle_check 透传并 rc=1
    import contextlib as _cl, io as _io
    b_root = tmp / "bundle-hook"
    for _sub in ("repo", "proj", "user"):
        _r0 = b_root / _sub; (_r0 / "references").mkdir(parents=True, exist_ok=True); (_r0 / "scripts").mkdir(parents=True, exist_ok=True); (_r0 / "references" / "README.md").write_text("x\n", encoding="utf-8"); (_r0 / "SKILL.md").write_text("x\n", encoding="utf-8")
    for _k, _rel in CB.BUNDLE_MANIFEST.items():
        for _path in (b_root / "repo" / _rel, b_root / "proj" / "scripts" / _k, b_root / "user" / "scripts" / _k):
            _path.parent.mkdir(parents=True, exist_ok=True); _path.write_text("x\n", encoding="utf-8")
    _repo = b_root / "repo"; _sentinel = ["sentinel-drift-1"]
    with mock.patch.object(CB, "discover_bundle_anchors", return_value=(_repo, _repo / "code", b_root / "proj", b_root / "user")), \
         mock.patch.object(CB, "_dangling_dir_link", return_value=False), \
         mock.patch.object(CB, "_same_source", return_value=False), \
         mock.patch.object(CB, "_repo_unlisted_files", return_value=[]), \
         mock.patch.object(CB, "check_dockerfile_manifest_sync", return_value=_sentinel) as _chk_d:
        _buf = _io.StringIO()
        with _cl.redirect_stdout(_buf):
            _rc = CB.bundle_check(strict=True, here=_repo, docker_sync=True)
    expect(_rc == 1 and "DOCKER-SYNC sentinel-drift-1" in _buf.getvalue() and _chk_d.call_args[0][0] == _repo / "deploy" / "Dockerfile" and _chk_d.call_args[0][1] == CB.BUNDLE_MANIFEST, f"bundle_check 未透传单源钩子错误：rc={_rc} out={_buf.getvalue()[-300:]!r}")

# ------------------------------------------------------------------ 2. 5 角色与严格 ACL/权限
def _check_roles_and_acl_text() -> None:
    spec = { "gateways": [{"username": "webui-gateway"}], "seats": [{"instance": "inst-a", "ns": "org/proj", "seat": "alice", "username": "seat-a"}], "human_users": [{"username": "hu-1", "instance": "inst-a"}], "observers": [{"username": "agent-bus", "ns": "public", "seat": "human-user"}], "bridges": [{"username": "br-a", "read_origins": ["inst-b"], "write_origins": ["inst-a"]}], }
    text = GEN._generate_acl_text(spec)
    expect(GEN._validate_acl_text(text) is None, f"5 角色 ACL 文本校验失败：{text}")
    def section(user):
        lines = text.splitlines()
        out = []
        for ln in lines[lines.index(f"user {user}") + 1:]:
            if not ln:
                if out:
                    break
                continue
            if ln.startswith("user "):
                break
            if not ln.startswith("#"):
                out.append(ln)
        return out
    gw = section("webui-gateway")
    expect("topic read v2/#" in gw and "topic write v2/#" in gw and not any("$SYS" in ln for ln in gw), f"gw 异常 {gw}")
    seat, base = section("seat-a"), "v2/inst-a/org%2Fproj"
    for req in (f"topic read {base}/tasks/alice/inbox", f"topic read {base}/tasks/alice/results", f"topic read {base}/agents/+/card", f"topic write {base}/tasks/+/inbox",
                f"topic write {base}/tasks/+/results", f"topic write {base}/tasks/+/result"):
        expect(req in seat, f"seat 缺 {req}")
    expect(not any(ln.startswith("topic read ") and ln.endswith("/#") for ln in seat), f"seat 宽读未收紧：{seat}")
    expect(set(section("hu-1")) == { "topic write v2/inst-a/+/tasks/+/inbox", "topic write v2/inst-a/+/groups/+/messages", "topic write v2/inst-a/+/tasks/+/results", "topic write v2/inst-a/+/tasks/+/result"}, "human-user ACL 异常")
    expect(section("agent-bus") == ["topic read v2/+/public/tasks/human-user/inbox", "topic read v2/+/public/groups/+/messages"], "observer 非严格同形只读")
    br = section("br-a")
    expect("topic read v2/inst-b/#" in br and "topic write v2/inst-a/#" in br and "topic write v2/inst-b/#" not in br, "bridge 方向异常")
    # human_users 禁止隐式默认 "+"（缺 instance 或显式 "+" 均抛 ValueError）
    for bad_hu in ([{"username": "hu-x"}], [{"username": "hu-x", "instance": "+"}]):
        try:
            GEN._generate_acl_text({"human_users": bad_hu})
            raise AssertionError(f"human_users 隐式 + 未拒绝：{bad_hu}")
        except ValueError:
            pass
    expect(GEN._validate_acl_text("user a\ntopic read v2/a\nuser b\ntopic read v2/b\n") is None, "合法两段误判")
    for b in ("user a\nuser b\ntopic read v2/b\n", "user a\ntopic read v2/a\nuser b\n", "user a\ntopic read v2/a\nuser b\n\n  # c\n", "user a\n\n \nuser b\ntopic read v2/b\n", "user a\n"):
        expect(GEN._validate_acl_text(b) is not None, f"空 user 段漏检：{b!r}")
def _check_strict_modes_and_perms(tmp: Path) -> None:
    auth, data = tmp / "strict-auth", tmp / "strict-data"
    auth.mkdir(parents=True)
    data.mkdir(parents=True)
    saved_pw = f"agent-bus:{BP._hash_password('s3cret-observe-pw')}\n".encode()
    (auth / "passwd").write_bytes(saved_pw)
    out, acl = tmp / "strict.conf", tmp / "acl.9001"
    base_argv = ["--auth-dir", str(auth), "--out", str(out), "--ws-port", "19591", "--tcp-port", "19592", "--data-dir", str(data), "--no-chown"]
    def run_strict(extra):
        out.write_text("listener 1883\nallow_anonymous true\n", encoding="utf-8")
        rc = GEN.main(base_argv + list(extra))
        return rc, out.exists()
    expect(run_strict(["--require-acl"]) == (2, False), "--require-acl 无 ACL 未拒")
    acl.write_text("user ghost-user\ntopic read v2/#\n", encoding="utf-8", newline="\n")
    expect(run_strict(["--require-acl", "--acl-file", str(acl)]) == (2, False), "ACL user 不在 passwd 未拒")
    for bad_text in ("user agent-bus\n", "user agent-bus\ntopic read a\nuser dangling\n"):
        acl.write_text(bad_text, encoding="utf-8", newline="\n")
        expect(run_strict(["--require-acl", "--acl-file", str(acl)]) == (2, False), f"坏 ACL 未拒：{bad_text!r}")
    acl.write_text("user agent-bus\ntopic read v2/+/public/tasks/agent-bus/inbox\n", encoding="utf-8", newline="\n")
    for bad_pw in (b"", b"\xef\xbb\xbf" + saved_pw, b"agent-bus:badhash\n"):
        (auth / "passwd").write_bytes(bad_pw)
        expect(run_strict(["--require-acl", "--acl-file", str(acl)]) == (2, False), f"坏 passwd 未拒：{bad_pw[:8]!r}")
    (auth / "passwd").write_bytes(saved_pw)
    # 文件 r + 父目录链 x 逐级实判
    file_st = lambda m: SimpleNamespace(st_mode=stat.S_IFREG | m, st_uid=0, st_gid=0)
    dir_st = lambda m: SimpleNamespace(st_mode=stat.S_IFDIR | m, st_uid=0, st_gid=0)
    dummy = Path("/data/broker-auth/dummy.pass")
    for m, ok in [(0o600, False), (0o644, True), (0o604, True), (0o400, False)]:
        with mock.patch.object(GEN, "_stat_path", side_effect=lambda p, _m=m: file_st(_m) if p == dummy else dir_st(0o755)):
            expect((GEN._check_broker_readable(dummy) is None) == ok, f"文件权限判定错 {oct(m)} ok={ok}")
    # 属主 100 文件可读但父目录 0700 root 无 x 穿越 → 必拒；父目录 0711 → 放行
    own_file = SimpleNamespace(st_mode=stat.S_IFREG | 0o600, st_uid=100, st_gid=100)
    for dmode, ok in [(0o700, False), (0o711, True), (0o710, False)]:
        with mock.patch.object(GEN, "_stat_path", side_effect=lambda p: own_file if p == dummy else dir_st(dmode)):
            res = GEN._check_broker_readable(dummy, 100, 101)
            expect((res is None) == ok, f"父目录 x 权限判定错 dmode={oct(dmode)} ok={ok} res={res}")
    real_stat = Path.stat
    for target_name in ("passwd", "acl.9001"):
        def fake_stat(self, _tn=target_name):
            if self.name == _tn:
                return SimpleNamespace(st_mode=stat.S_IFREG | 0o600, st_uid=0, st_gid=0)
            return real_stat(self)
        with mock.patch.object(GEN, "_stat_path", fake_stat):
            expect(run_strict(["--require-acl", "--acl-file", str(acl)]) == (2, False), f"0600 root on {target_name} 未拒")
    expect(run_strict(["--require-acl", "--acl-file", str(acl)]) == (0, True), "权限恢复后未回绿")
    # gateway.pass 原子写全程 0600（fchmod 在 replace 前）与复用分支收紧 0600（模块级注入假 os，不污染全局 os.name）
    r_fd, w_fd = os.pipe()
    fake_os = SimpleNamespace(**{k: getattr(os, k) for k in dir(os) if not k.startswith("__")})
    fake_os.name = "posix"
    fake_os.open = mock.Mock(return_value=w_fd)
    fake_os.fchmod, fake_os.chmod, fake_os.replace = mock.Mock(), mock.Mock(), mock.Mock()
    try:
        with mock.patch.object(GEN, "os", fake_os):
            GEN._write_atomic(Path(tmp / "gp.sim"), "x" * 24 + "\n", mode=0o600)
            expect(fake_os.fchmod.called and fake_os.fchmod.call_args[0][1] == 0o600, "原子写未 fchmod 0600")
            gp = tmp / "gp-existing"
            gp.write_bytes(b"y" * 32 + b"\n")
            pw, err = GEN._ensure_gateway_password(gp)
            expect(err is None and pw == "y" * 32, "复用 gateway.pass 内容错误")
            expect(fake_os.chmod.called and fake_os.chmod.call_args[0][1] == 0o600, "复用分支未收紧 chmod 0600")
    finally:
        os.close(r_fd)

# ------------------------------------------------------------------ 3. 真实 Mosquitto MQTTv5
class _V5Client:
    def __init__(self, cid, port, user=None, pw=None, transport="tcp"):
        self.cid, self.conn_rc = cid, None
        self.subs: list[list[int]] = []
        self.pubs: list[list[int]] = []
        self.msgs: list[tuple[str, str]] = []
        self.cv = threading.Condition()
        self.c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=cid, protocol=MQTTProtocolVersion.MQTTv5, transport=transport)
        if user is not None:
            self.c.username_pw_set(user, pw or "")
        self.c.on_connect, self.c.on_subscribe = self._on_connect, self._on_sub
        self.c.on_publish, self.c.on_message = self._on_pub, self._on_msg
        self.c.connect("127.0.0.1", port, keepalive=15)
        self.c.loop_start()
    def _on_connect(self, cl, ud, fl, rc, pr=None):
        with self.cv:
            self.conn_rc = int(getattr(rc, "value", rc)); self.cv.notify_all()
    def _on_sub(self, cl, ud, mid, rcs, pr=None):
        with self.cv:
            self.subs.append([int(getattr(r, "value", r)) for r in rcs]); self.cv.notify_all()
    def _on_pub(self, cl, ud, mid, rcs, pr=None):
        lst = rcs if isinstance(rcs, list) else [rcs]
        with self.cv:
            self.pubs.append([int(getattr(r, "value", r)) for r in lst]); self.cv.notify_all()
    def _on_msg(self, cl, ud, m):
        with self.cv:
            self.msgs.append((m.topic, m.payload.decode("utf-8", "replace"))); self.cv.notify_all()
    def wait_conn(self, timeout=6.0) -> int:
        deadline = time.monotonic() + timeout
        with self.cv:
            while self.conn_rc is None and time.monotonic() < deadline:
                self.cv.wait(0.1)
        expect(self.conn_rc is not None, f"[{self.cid}] CONNACK 超时")
        return int(self.conn_rc)
    def subscribe(self, topic: str, qos: int = 1) -> list[int]:
        n = len(self.subs)
        self.c.subscribe(topic, qos=qos)
        deadline = time.monotonic() + 5.0
        with self.cv:
            while len(self.subs) == n and time.monotonic() < deadline:
                self.cv.wait(0.1)
        expect(len(self.subs) > n, f"[{self.cid}] SUBACK 超时 {topic}")
        return self.subs[-1]
    def publish(self, topic: str, payload: str) -> int:
        n = len(self.pubs)
        self.c.publish(topic, payload.encode("utf-8"), qos=1)
        deadline = time.monotonic() + 5.0
        with self.cv:
            while len(self.pubs) == n and time.monotonic() < deadline:
                self.cv.wait(0.1)
        expect(len(self.pubs) > n, f"[{self.cid}] PUBACK 超时 {topic}")
        return int(self.pubs[-1][0])
    def wait_msg_with(self, token: str, timeout=4.0) -> bool:
        deadline = time.monotonic() + timeout
        with self.cv:
            while time.monotonic() < deadline:
                if any(token in body for _t, body in self.msgs):
                    return True
                self.cv.wait(0.1)
        return False
    def close(self):
        try:
            self.c.disconnect()
        except Exception:
            pass
        time.sleep(0.05)
        try:
            self.c.loop_stop()
        except Exception:
            pass
def _check_real_mosquitto_isolated(tmp: Path) -> None:
    tmp.mkdir(parents=True, exist_ok=True)
    exe = _mosquitto_exe()
    auth, data = tmp / "iso-auth", tmp / "iso-data"
    auth.mkdir(parents=True)
    data.mkdir(parents=True)
    obs_pw = "obs-" + secrets.token_hex(12)
    (auth / "passwd").write_text(f"agent-bus:{BP._hash_password(obs_pw)}\n", encoding="utf-8", newline="\n")
    p_tcp, p_ws = _free_port(set()), _free_port(set())
    while p_ws == p_tcp:
        p_ws = _free_port({p_tcp})
    conf = tmp / "isolated.runtime.conf"; base_argv = ["--auth-dir", str(auth), "--data-dir", str(data), "--out", str(conf), "--tcp-port", str(p_tcp), "--ws-port", str(p_ws)]
    # 隔离模式 9001 passwd 若混入 gateway_user 必须 fail-closed（先测拒绝再清掉回绿）
    (auth / "passwd").write_text( f"agent-bus:{BP._hash_password(obs_pw)}\nwebui-gateway:{BP._hash_password('evil')}\n", encoding="utf-8", newline="\n")
    rc_mix = GEN.main(base_argv + ["--isolated", "--require-acl", "--no-chown"])
    expect(rc_mix == 2, "9001 passwd 混入 gateway_user 未 fail-closed")
    (auth / "passwd").write_text(f"agent-bus:{BP._hash_password(obs_pw)}\n", encoding="utf-8", newline="\n")
    rc = GEN.main(base_argv + ["--isolated", "--require-acl", "--no-chown", "--observer-user", "agent-bus", "--observer-ns", "public", "--observer-seat", "human-user"])
    expect(rc == 0 and conf.is_file(), f"隔离配置生成失败 rc={rc}")
    conf_txt = conf.read_text(encoding="utf-8"); gw_pw = (auth / "gateway.pass").read_text(encoding="utf-8").strip()
    expect(len(gw_pw) >= 32, "gateway.pass 非高熵长密码")
    expect(gw_pw not in conf_txt and gw_pw not in (auth / "acl.1883").read_text(encoding="utf-8") and gw_pw not in (auth / "acl.9001").read_text(encoding="utf-8"), "gateway 密码明文泄露到 conf/ACL")
    expect("per_listener_settings true" in conf_txt, "隔离 conf 缺 per_listener_settings true")
    pw_int_txt = (auth / "passwd.1883").read_text(encoding="utf-8").strip()
    expect(pw_int_txt.startswith("webui-gateway:") and len(pw_int_txt.splitlines()) == 1, "1883 passwd 非仅 webui-gateway")
    rc2 = GEN.main(base_argv + ["--isolated", "--require-acl", "--no-chown"])
    expect(rc2 == 0 and (auth / "gateway.pass").read_text(encoding="utf-8").strip() == gw_pw, "gateway.pass 未幂等复用")
    # 自定义 --gateway-user 参数生效验证（独立子目录生成，不影响主 broker）
    sub_auth = tmp / "sub-auth"
    (sub_auth).mkdir(exist_ok=True)
    (sub_auth / "passwd").write_text(f"agent-bus:{BP._hash_password(obs_pw)}\n", encoding="utf-8", newline="\n")
    sub_out = tmp / "sub.conf"
    rc_sub = GEN.main(["--auth-dir", str(sub_auth), "--data-dir", str(data), "--out", str(sub_out), "--tcp-port", str(p_tcp), "--ws-port", str(p_ws), "--isolated", "--require-acl", "--no-chown", "--gateway-user", "custom-gw"])
    expect(rc_sub == 0 and (sub_auth / "passwd.1883").read_text(encoding="utf-8").startswith("custom-gw:") and "user custom-gw\n" in (sub_auth / "acl.1883").read_text(encoding="utf-8"), "--gateway-user custom-gw 未生效到 1883 passwd/ACL")
    log_f = open(tmp / "mosq.log", "wb"); proc = subprocess.Popen([exe, "-c", str(conf)], stdout=log_f, stderr=subprocess.STDOUT)
    clients: list[_V5Client] = []
    def new_client(cid, port, user=None, pw=None, transport="tcp"):
        c = _V5Client(cid, port, user, pw, transport)
        clients.append(c)
        return c
    try:
        deadline, up = time.monotonic() + 10.0, False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                log_f.flush()
                raise AssertionError(f"mosquitto 启动即退出 rc={proc.returncode}: {(tmp / 'mosq.log').read_text(errors='replace')[-800:]}")
            try:
                with socket.create_connection(("127.0.0.1", p_tcp), timeout=0.3):
                    up = True
                    break
            except OSError:
                time.sleep(0.1)
        expect(up, "mosquitto 1883 监听超时")
        gw = new_client("b65-gw", p_tcp, "webui-gateway", gw_pw); obs = new_client("b65-obs", p_ws, "agent-bus", obs_pw, "websockets")
        expect(gw.wait_conn() == 0 and obs.wait_conn() == 0, "gateway@1883 或 observer@9001 正常连接失败")
        expect(new_client("b65-anon1", p_tcp).wait_conn() != 0, "匿名连 1883 未被拒")
        expect(new_client("b65-anon2", p_ws, transport="websockets").wait_conn() != 0, "匿名连 9001 未被拒")
        expect(new_client("b65-gw-cross", p_ws, "webui-gateway", gw_pw, "websockets").wait_conn() == 135, "gateway 登 9001 应 135")
        expect(new_client("b65-obs-cross", p_tcp, "agent-bus", obs_pw).wait_conn() == 135, "observer 登 1883 应 135")
        for i in range(2):
            r = new_client(f"b65-rescan-{i}-{secrets.token_hex(3)}", p_tcp, "webui-gateway", gw_pw)
            expect(r.wait_conn() == 0, "rescan 短连失败")
            codes = r.subscribe("v2/#", qos=1)
            expect(codes and all(0 <= x <= 2 for x in codes), f"rescan 订阅未 granted {codes}")
            r.close()
        sub1 = obs.subscribe("v2/+/public/tasks/human-user/inbox", qos=1); sub2 = obs.subscribe("v2/+/public/groups/+/messages", qos=1)
        expect(sub1 and all(0 <= x <= 2 for x in sub1) and sub2 and all(0 <= x <= 2 for x in sub2), f"observer v2/+ 未 granted：{sub1},{sub2}")
        gw.publish("v2/inst-alpha/public/tasks/human-user/inbox", "HELLO-INBOX-A")
        gw.publish("v2/inst-beta/public/groups/r1/messages", "HELLO-GROUP-B")
        expect(obs.wait_msg_with("HELLO-INBOX-A") and obs.wait_msg_with("HELLO-GROUP-B"), "observer 未收到跨实例合法推送")
        expect(obs.publish("v2/inst-alpha/public/tasks/human-user/inbox", "WD1") == 135 and obs.publish("v2/inst-alpha/public/groups/r1/messages", "WD2") == 135, "observer PUBLISH 未返 0x87(135)")
        obs.subscribe("v2/+/public/tasks/other-seat/inbox", qos=1)
        obs.subscribe("v2/#", qos=1)
        gw.publish("v2/inst-alpha/public/tasks/other-seat/inbox", "SECRET-LEAK-SEAT")
        gw.publish("v2/inst-alpha/secretns/tasks/human-user/inbox", "SECRET-LEAK-NS")
        gw.publish("v2/inst-alpha/public/tasks/human-user/inbox", "CONTROL-LIVE-OK")
        expect(obs.wait_msg_with("CONTROL-LIVE-OK"), "合法对照消息未收到（流不活）")
        time.sleep(0.8)
        leaked = [b for _t, b in obs.msgs if b.startswith("SECRET-LEAK-")]
        expect(not leaked, f"越界消息泄露给 observer：{leaked}")
        print("[b65-acl-mosq] 隔离登录/匿名拒/rescan 短连/v2/+ granted/写 0x87(135)/越界投递 0 泄露 全部实测通过")
    finally:
        for c in clients:
            c.close()
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        log_f.close()
        _rmtree_strict(tmp)

# ------------------------------------------------------------------ 4. deploy_smoke 探针
def _check_deploy_smoke_probes(tmp: Path) -> None:
    src = (REPO_ROOT / "tests" / "deploy_smoke.py").read_text(encoding="utf-8")
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Import):
            expect(all(a.name.split(".")[0] != "common" for a in node.names), "deploy_smoke 仍 import common")
        elif isinstance(node, ast.ImportFrom):
            expect((node.module or "").split(".")[0] != "common", "deploy_smoke 仍 from common import")
    _tz_cap = {}
    with mock.patch.object(SMOKE, "sh", side_effect=lambda cmd, timeout=60: (_tz_cap.update(cmd=cmd) or (0, "+08:00\n", ""))), \
         mock.patch.object(SMOKE, "check", return_value=True):
        SMOKE.probe_7_container_tz(SimpleNamespace(compose="docker compose", compose_dir=str(DEPLOY)))
    expect("from common_config import now_iso" in _tz_cap.get("cmd", ""), "deploy_smoke ⑦ 未在容器命令中走 now_iso 源码真源")
    # P1-3：直接调真实 _probe_timeout_sse（mock _exec_webui_py 捕获其内层驱动代码并在本地真实 GatewayCore 执行）
    sys_path_added = str(REPO_ROOT / "code")
    if sys_path_added not in sys.path:
        sys.path.insert(0, sys_path_added)
    import io, contextlib
    captured = {}
    def fake_exec(a, c):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            exec(c, {"__name__": "__main__"})
        captured["out"] = buf.getvalue()
        return 0, buf.getvalue(), ""
    args_t = SimpleNamespace()
    with mock.patch.object(SMOKE, "_exec_webui_py", side_effect=fake_exec), mock.patch.object(SMOKE, "check", return_value=True) as chk:
        SMOKE._probe_timeout_sse(args_t)
        out_json = json.loads(captured["out"].strip().splitlines()[-1]); pl = out_json.get("payload")
        # 本地真实 GatewayCore 产出 timeout 事件即证明类名/fake 兼容；探针判定须与 timeout_sse_payload_ok 严格一致
        expect(pl is not None and pl.get("state") == "timeout", f"本地 GatewayCore 未产出 timeout 事件：{out_json}")
        expect(chk.called and chk.call_args[0][1] == SMOKE.timeout_sse_payload_ok(pl), f"timeout 探针判定与判据函数不一致：{chk.call_args} pl={pl}")
    # 若已合流 T2（payload 带 origin_instance），探针必须判 True
    if SMOKE.timeout_sse_payload_ok(pl):
        expect(chk.call_args[0][1] is True, "T2 已合流但 timeout 探针未判绿")
    good_to = {"ns": "public", "msg_id": "m1", "state": "timeout", "instance_id": "inst-a", "origin_instance": "inst-a"}
    expect(SMOKE.timeout_sse_payload_ok(good_to), "合法 timeout SSE 误判")
    for bad in ({"ns": "public", "state": "timeout"}, {**good_to, "origin_instance": ""}):
        expect(not SMOKE.timeout_sse_payload_ok(bad), f"残缺 timeout SSE 漏判 {bad}")
    ok_sse = 'event: message\ndata: {"origin_instance":"inst-x","instance_id":"inst-x","msg":{"body":"p-body-1"}}\n\n'
    expect(SMOKE.sse_message_origin_ok(ok_sse, "p-body-1"), "含 origin SSE 误判")
    expect(not SMOKE.sse_message_origin_ok('event: message\ndata: {"msg":{"body":"p-body-1"}}\n\n', "p-body-1"), "缺 origin SSE 漏判")
    expect(SMOKE._mcp_tools_ok(list(MCP_4)) and not SMOKE._mcp_tools_ok(list(MCP_4 | {"bus_reply"})), "4 工具判据异常")
    expect(SMOKE._nested_error_ok({"isError": True, "structuredContent": {"error": {"code": "x"}}}), "嵌套错误误判")
    expect(not SMOKE._nested_error_ok({"isError": True, "structuredContent": {"error_code": "x"}}), "扁平 error_code 漏判")
    # P2① _probe_mcp_4tools 外层 finally 兜底清理确认正反（含调用失败仍执行兜底清理）
    args_m, calls_m = SimpleNamespace(webui_port=8619), []
    def fake_exec_m(a, c):
        calls_m.append(c)
        return (0, "CLEAN\n", "") if "LEFTOVER" in c else (1, "", "boom")
    fails_m = list(SMOKE.FAIL)
    try:
        with mock.patch.object(SMOKE, "_exec_webui_py", side_effect=fake_exec_m):
            SMOKE._probe_mcp_4tools(args_m)
        nf = SMOKE.FAIL[len(fails_m):]
    finally:
        del SMOKE.FAIL[len(fails_m):]
    expect(len(calls_m) == 2 and len(nf) >= 1, f"主探针失败时未跑外层兜底清理或未记主探针红：calls={len(calls_m)} nf={nf}")
    # cleanup 本身失败时 Token 清理检查必须记红
    with mock.patch.object(SMOKE, "_exec_webui_py", side_effect=lambda a, c: (1, "LEFTOVER", "") if "LEFTOVER" in c else (0, json.dumps({"st1": 200, "names": sorted(MCP_4), "st2": 200, "r2": {"isError": True, "structuredContent": {"error": {"code": "x"}}}}), "")):
        bf = list(SMOKE.FAIL)
        SMOKE._probe_mcp_4tools(args_m)
        nf2 = SMOKE.FAIL[len(bf):]
        del SMOKE.FAIL[len(bf):]
    expect(any("Token" in f for f in nf2), f"清理失败未在 Token 项记红：{nf2}")
    # 主探针抛异常路径同样必须走外层 finally 兜底清理
    calls_m.clear()
    with mock.patch.object(SMOKE, "_exec_webui_py", side_effect=lambda a, c: (calls_m.append(c), (_ for _ in ()).throw(RuntimeError("crash")) if "LEFTOVER" not in c else (0, "CLEAN\n", ""))[1]):
        try:
            SMOKE._probe_mcp_4tools(args_m)
        except RuntimeError:
            pass
    expect(len(calls_m) == 2, f"主探针抛异常未触发外层 finally 兜底清理：{calls_m}")
    # P2②/④ _probe_acl_negative 参数透传与 %r 防注入（broker_username 与独立 observer_ns）
    pw_f = tmp / "obs.pass"
    pw_f.write_text("obs-secret-pass\n", encoding="utf-8")
    args_n = SimpleNamespace(broker_port=1883, ws_port=9001, container_password_file="/x/gw.pass", observer_ns="org/ns", observer_seat="human-user", broker_username="custom-gw", observer_password_file=str(pw_f), observer_username="agent-bus", sse_ns="wrong-ns")
    cap_n = {}
    with mock.patch.object(SMOKE, "_exec_webui_py", side_effect=lambda a, c, stdin_text=None: (cap_n.update(c=c, s=stdin_text) or (0, '{"anon_tcp":135,"anon_ws":135,"gw_on_ws":135,"obs_on_ws":0,"obs_sub":[[1]],"obs_pub":[135]}', ""))):
        fails_n0 = list(SMOKE.FAIL)
        SMOKE._probe_acl_negative(args_n)
        del SMOKE.FAIL[len(fails_n0):]
    expect("custom-gw" in cap_n["c"] and "org%2Fns" in cap_n["c"] and "wrong-ns" not in cap_n["c"], "_probe_acl_negative 未使用 broker_username/独立 observer_ns")
    expect(cap_n["s"] == "obs-secret-pass\n" and "obs-secret-pass" not in cap_n["c"], "observer 密码未走 stdin 而泄进代码串")
    # P1-2 probe_6 --entrypoint python + 镜像后 -c + 库哈希不变正反
    data_dir = tmp / "smoke-data"
    (data_dir / "webui-data").mkdir(parents=True)
    db = data_dir / "webui-data" / "archive.db"; con = sqlite3.connect(str(db))
    con.execute("CREATE TABLE t(x TEXT)")
    ds.raw_sql(con, "INSERT INTO t VALUES('orig')", reason="sqlite-snapshot-probe")
    con.execute("PRAGMA user_version=3")
    con.commit()
    con.close()
    args6 = SimpleNamespace(data_dir=str(data_dir), old_tag=None, legacy_tag="v1.17.0", tmp_dir=str(tmp))
    def run_p6(ret, hash_change=False):
        bf = list(SMOKE.FAIL); calls = []
        with mock.patch.object(SMOKE, "run", side_effect=lambda cmd, timeout=90: (calls.append(cmd) or ret)), \
             mock.patch.object(SMOKE, "_sha256_of", side_effect=[ "A"*64, ("B"*64) if hash_change else ("A"*64) ]) if hash_change else mock.patch.object(SMOKE, "_sha256_of", return_value="A"*64):
            SMOKE.probe_6_forward_compat(args6)
        nf = SMOKE.FAIL[len(bf):]
        del SMOKE.FAIL[len(bf):]
        return nf, calls
    nf, calls = run_p6((42, "archive.db user_version=3 高于 CURRENT_SCHEMA_VERSION=2，拒绝", ""))
    expect(not nf, f"probe_6 正向误判：{nf}")
    cmd = calls[0]; img_idx = cmd.index("mqtt-agent:v1.17.0")
    expect("--entrypoint" in cmd and cmd[cmd.index("--entrypoint") + 1] == "python" and cmd[img_idx + 1] == "-c" and cmd[cmd.index("-v") + 1].endswith(":/data:ro"), f"probe_6 docker run 参数未按 --entrypoint python 契约构造：{cmd[:10]}")
    nf_open, _ = run_p6((0, "OPEN_OK_UNEXPECTED", ""))
    expect(any("版本门拒读" in f for f in nf_open), "probe_6 旧版可开新库未判红")
    nf_hash, _ = run_p6((42, "user_version 拒绝", ""), hash_change=True)
    expect(any("SHA-256" in f for f in nf_hash), "probe_6 库哈希变化未判红")
    # P2③ probe_5 未装 updater 502 兼容 + 旧戳必红
    args5 = SimpleNamespace(api_base="http://127.0.0.1:8619", expected_version="2.0.0", image_tag=None, data_dir=str(tmp), compose_dir=str(DEPLOY), admin_token_file=None)
    def run_p5(st_u, html):
        bf = list(SMOKE.FAIL)
        def hj(url, timeout=10, headers=None, **kw):
            return (200, {"version": "2.0.0"}) if url.endswith("/api/health") else (st_u, {})
        with mock.patch.object(SMOKE, "http_json", side_effect=hj), mock.patch.object(SMOKE, "_http_text", return_value=(200, html)), mock.patch.object(SMOKE, "_probe_5_host_form"):
            SMOKE.probe_5_version_match(args5)
        nf = SMOKE.FAIL[len(bf):]
        del SMOKE.FAIL[len(bf):]
        return nf
    expect(run_p5(502, "<html>ok</html>") == [], "probe_5 502 未装 updater 应兼容却判红")
    expect(run_p5(200, "<html>v1.16.0</html>") != [], "probe_5 页面含 v1.16.0 旧戳未判红")
    expect(run_p5(500, "<html>ok</html>") != [], "probe_5 update/status 500 非预期错误未判红")

# ------------------------------------------------------------------ 5. shell / compose / rebuild
def _check_shell_and_rebuild(tmp: Path) -> None:
    sh_exe, bash_exe = _find_shell_exe("sh"), _find_shell_exe("bash")
    shim = tmp / "shim-bin"; env = _shim_env(shim); compose_txt = (DEPLOY / "docker-compose.yml").read_text(encoding="utf-8")
    ep_txt = (DEPLOY / "entrypoint.sh").read_text(encoding="utf-8")
    expect(compose_txt.count('BROKER_ACL_ENABLED: "${BROKER_ACL_ENABLED:-1}"') == 2, "compose 两服务未默认 BROKER_ACL_ENABLED=1")
    expect(compose_txt.count('MQTT_BROKER_USERNAME: "${MQTT_BROKER_USERNAME:-webui-gateway}"') == 2, "compose broker 与 webui 未同时传 MQTT_BROKER_USERNAME")
    expect("MQTT_BROKER_PASSWORD_FILE: /data/broker-auth/gateway.pass" in compose_txt and "MQTT_BROKER_PASSWORD:" not in compose_txt and "--broker-password " not in ep_txt, "凭据未走文件路径 env")
    for cmd in ([sh_exe, "-n", "entrypoint.sh"], [bash_exe, "-n", "rebuild.sh"]):
        r = subprocess.run(cmd, cwd=str(DEPLOY), env=env, capture_output=True, text=True, timeout=30)
        expect(r.returncode == 0, f"shell 语法失败 {cmd[1]}：{r.stderr}")
    # PATH shim：整份真实 entrypoint.sh / rebuild.sh（不切源码片段）
    py_shim = ('#!/bin/sh\n'
        'if [ "$1" = "/app/gen_broker_conf.py" ]; then echo "GEN_ARGS: $*"; exit 0; fi\n'
        'if [ "$1" = "/app/webui_server.py" ]; then printf \'{"u":"%s","pf":"%s"}\\n\' "$MQTT_BROKER_USERNAME" "$MQTT_BROKER_PASSWORD_FILE"; exit 0; fi\n'
        'if [ "$1" = "-c" ]; then case "$2" in *connect*) exit 0;; esac; fi\n'
        f'exec "{Path(sys.executable).as_posix()}" "$@"\n')
    mosq_shim = '#!/bin/sh\necho \'MOSQ_EXEC \' "$@"\n'
    docker_sh = ('#!/usr/bin/env bash\n'
        'if [ "${1:-}" = "compose" ]; then exit 1; fi\n'
        'if [ "${1:-}" = "ps" ]; then echo fake-cid-1; exit 0; fi\n'
        'if [ "${1:-}" = "inspect" ] || { [ "${1:-}" = "image" ] && [ "${2:-}" = "inspect" ]; }; then if [ -f "$MOCK_RUN_IMG_FILE" ]; then cat "$MOCK_RUN_IMG_FILE"; else printf \'%s\\n\' "${MOCK_CUR_IMAGE:-mqtt-agent:v2.0.0}"; fi; exit 0; fi\n'
        'if [ "${1:-}" = "images" ]; then printf \'%s\\n\' "${2#mqtt-agent:}"; exit 0; fi\nexit 0\n')
    dc_sh = ('#!/usr/bin/env bash\n'
        'printf \'ARGS=%s ACL=%s\\n\' "$*" "${BROKER_ACL_ENABLED:-unset}" >> "$MOCK_CALL_LOG"\n'
        'for a in "$@"; do if [ "$a" = "up" ]; then tag=$(sed -n \'s/^IMAGE_TAG=//p\' .env 2>/dev/null | head -n1); [ -n "$tag" ] || tag="${IMAGE_TAG:-v2.0.0}"; printf \'mqtt-agent:%s\\n\' "$tag" > "$MOCK_RUN_IMG_FILE"; break; fi; done; exit 0\n')
    for _name, _body in (("python", py_shim), ("python3", py_shim), ("mosquitto", mosq_shim), ("docker", docker_sh), ("docker-compose", dc_sh)): _p = shim / _name; _p.write_text(_body, encoding="utf-8", newline="\n"); os.chmod(_p, 0o755)
    gw_pass = tmp / "gw.pass"; gw_pass.write_text("dummy-high-entropy-token-123456\n", encoding="utf-8")
    def run_ep(role, val, extra=None):
        e = {**env, "BROKER_TCP_PORT": str(_free_port(set())), "BROKER_WS_PORT": "", "BROKER_ACL_ENABLED": val, "MQTT_BROKER_PASSWORD_FILE": gw_pass.as_posix()}
        if extra: e.update(extra)
        return subprocess.run([bash_exe, str(DEPLOY / "entrypoint.sh"), role], cwd=str(DEPLOY), env=e, capture_output=True, text=True, timeout=30)
    for val in ("1", "0", "true", "yes", "2"):
        rw = run_ep("webui", val); rb = run_ep("broker", val, {"MQTT_BROKER_USERNAME": "custom-gw"})
        if val in ("true", "yes", "2"):
            expect(rw.returncode == 2 and rb.returncode == 2 and "MOSQ_EXEC" not in rb.stdout, f"BROKER_ACL_ENABLED={val} 未在两分支 fail-closed（rw={rw.returncode}, rb={rb.returncode}）")
        elif val == "1":
            jw = json.loads(rw.stdout.strip().splitlines()[-1]); expect(rw.returncode == 0 and jw["u"] == "webui-gateway" and rb.returncode == 0 and "--isolated" in rb.stdout and "--gateway-user custom-gw" in rb.stdout, f"val=1 分支异常：{rw.stdout} {rb.stdout} {rb.stderr}")
        else:
            jw = json.loads(rw.stdout.strip().splitlines()[-1]); expect(rw.returncode == 0 and jw["u"] == "" and jw["pf"] == "" and "--isolated" not in rb.stdout, f"val=0 回滚未清凭据或未关隔离：{jw} {rb.stdout}")
    rw_c = run_ep("webui", "1", {"MQTT_BROKER_USERNAME": "custom-gw"}); expect(json.loads(rw_c.stdout.strip().splitlines()[-1])["u"] == "custom-gw", "webui 未透传自定义 gateway username")
    # rebuild.sh 整份真实执行（隔离 git 仓 + PATH shim + 本地健康服务）
    src = tmp / "rb-src"; dep = src / "deploy"; (src / "code").mkdir(parents=True); dep.mkdir(parents=True)
    (src / "code" / "webui_archive.py").write_text("CURRENT_SCHEMA_VERSION = 3\n", encoding="utf-8")
    shutil.copyfile(DEPLOY / "rebuild.sh", dep / "rebuild.sh")
    for _cmd in (["git", "init", "-q"], ["git", "add", "-A"], ["git", "-c", "user.email=t@t", "-c", "user.name=t", "commit", "-qm", "init"], ["git", "tag", "v2.0.0"]):
        _r = subprocess.run(_cmd, cwd=str(src), capture_output=True, text=True, timeout=30)
        expect(_r.returncode == 0, f"rebuild 沙箱 git 夹具失败 {_cmd}: {_r.stderr}")
    droot = tmp / "rb-data"; (droot / "data" / "broker-data").mkdir(parents=True); (droot / "data" / "mqtt-agent").mkdir(); (droot / "data" / "webui-data").mkdir()
    _c = sqlite3.connect(str(droot / "data" / "webui-data" / "archive.db")); _c.execute("CREATE TABLE m(id TEXT)"); ds.raw_sql(_c, "INSERT INTO m VALUES(?)", ("live",), reason="rebuild-live-marker"); _c.execute("PRAGMA user_version=3"); _c.commit(); _c.close()
    class _H(http.server.BaseHTTPRequestHandler):
        def do_GET(self): body = json.dumps({"ok": True, "mqtt": "connected", "version": "2.0.0"}).encode(); self.send_response(200); self.send_header("Content-Type", "application/json"); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
        def log_message(self, *a): pass
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _H); threading.Thread(target=srv.serve_forever, daemon=True).start()
    run_img = tmp / "rb-run-img"; call_log = tmp / "rb-calls.log"
    def run_rebuild(cur_img, old_env, extra=None, allow_major=False, pre_state=None):
        (dep / ".env").write_bytes(old_env.encode("utf-8"))
        st = droot / "data" / ".pre-major-snapshot"
        st.unlink(missing_ok=True) if pre_state is None else st.write_text(pre_state, encoding="utf-8")
        run_img.write_bytes(cur_img.encode("utf-8"))
        e = {k: v for k, v in env.items() if k not in ("BROKER_ACL_ENABLED", "BROKER_WS_PORT", "BROKER_TCP_PORT", "COMPOSE_PROJECT_NAME", "MQTT_AGENT_INSTANCE_ID", "MQTT_AGENT_REBUILD_LOCK_HELD")}
        e.update({"PATH": str(shim) + os.pathsep + env.get("PATH", ""), "DATA_ROOT": droot.as_posix(), "BACKUP_DIR": (tmp / "rb-backups").as_posix(), "MQTT_AGENT_REBUILD_LOCK_HELD": "1", "WILL_WAIT": "0", "HEALTH_WINDOW": "5", "WEBUI_HEALTH_URL": f"http://127.0.0.1:{srv.server_address[1]}/api/health", "WEBUI_PORT": str(_free_port(set())), "COMPOSE_PROJECT_NAME": "mockproj", "MOCK_RUN_IMG_FILE": run_img.as_posix(), "MOCK_CUR_IMAGE": cur_img, "MOCK_CALL_LOG": call_log.as_posix(), "TAR_OPTIONS": "--force-local"})
        if extra: e.update(extra)
        argv = [bash_exe, str(dep / "rebuild.sh"), "--no-fetch"] + (["--allow-major"] if allow_major else []) + ["v2.0.0"]
        r = subprocess.run(argv, cwd=str(src), env=e, capture_output=True, text=True, timeout=90)
        return r, (dep / ".env").read_text(encoding="utf-8")
    try:
        for old_dot, shell_acl, exp_line in [("IMAGE_TAG=v1.17.0\nBROKER_ACL_ENABLED=0\n", None, "BROKER_ACL_ENABLED=0"), ("IMAGE_TAG=v1.17.0\nBROKER_ACL_ENABLED=1\n", "0", "BROKER_ACL_ENABLED=0"), ("IMAGE_TAG=v1.17.0\n", None, None)]:
            r, dot = run_rebuild("mqtt-agent:v2.0.0", old_dot, {} if shell_acl is None else {"BROKER_ACL_ENABLED": shell_acl})
            expect(r.returncode == 0 and ("BROKER_ACL_ENABLED=" not in dot if exp_line is None else exp_line in dot),
                   f"rebuild .env ACL 保留错误（rc={r.returncode} err={r.stderr[-400:]!r} old={old_dot!r} shell={shell_acl}）：\n{dot}")
        sentinel = "SENTINEL-KEEP\n"
        r_s, _ = run_rebuild("mqtt-agent:v2.0.0", "IMAGE_TAG=v1.17.0\n", pre_state=sentinel)
        st = droot / "data" / ".pre-major-snapshot"
        expect(r_s.returncode == 0 and st.read_text(encoding="utf-8") == sentinel, "同 major 升级覆写了 .pre-major-snapshot（P2-1）")
        r_x, _ = run_rebuild("mqtt-agent:v1.17.0", "IMAGE_TAG=v1.17.0\n", allow_major=True)
        st_txt = st.read_text(encoding="utf-8") if st.is_file() else ""
        snap_dir = next((ln[9:].strip() for ln in st_txt.splitlines() if ln.startswith("SNAP_DIR=")), "")
        expect(r_x.returncode == 0 and "FROM_VER=v1.17.0" in st_txt and bool(snap_dir) and Path(snap_dir).is_dir() and any(Path(snap_dir).glob("*.db*")), f"跨 major 升级未记录/更新 .pre-major-snapshot：rc={r_x.returncode} state={st_txt!r} err={r_x.stderr[-300:]}")
    finally:
        srv.shutdown(); srv.server_close()
    _check_rebuild_rollback_e2e(tmp, bash_exe, env)
def _check_rebuild_rollback_e2e(tmp: Path, bash_exe: str, env: dict) -> None:
    """手工 --rollback 全链路模拟：mock docker/HTTP 健康服务 + 真实 rebuild.sh/SQLite 快照与恢复。"""
    shim_dir = tmp / "shim-bin"; flag_file = tmp / "health_flag"; flag_file.write_text("1", encoding="utf-8")
    run_img_file = tmp / "run_image"; run_img_file.write_text("mqtt-agent:v2.0.0", encoding="utf-8")
    call_log = tmp / "compose_calls.log"; map_file = tmp / "repo_map.txt"
    # 本地 HTTP 健康服务（读 flag_file 返回健康状态，供 rebuild.sh health_ok 真实请求）
    class _H(http.server.BaseHTTPRequestHandler):
        def do_GET(self): ok = flag_file.read_text().strip() == "1"; body = json.dumps({"ok": ok, "mqtt": "connected" if ok else "disconnected", "version": "1.17.0"}).encode(); self.send_response(200); self.send_header("Content-Type", "application/json"); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
        def log_message(self, *a): pass
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _H); threading.Thread(target=srv.serve_forever, daemon=True).start()
    health_url = f"http://127.0.0.1:{srv.server_address[1]}/api/health"
    # mock docker：RepoTags / label 来自 map_file（格式 ref|tag1,tag2|label），运行容器 image 来自 run_img_file
    docker_sh = shim_dir / "docker"
    docker_sh.write_text( '#!/usr/bin/env bash\nif [ "${1:-}" = "compose" ]; then exit 1; fi\nif [ "${1:-}" = "image" ] && [ "${2:-}" = "inspect" ]; then ref="$3"; fmt="$*"; line=$(grep -F "$ref|" "$MOCK_MAP_FILE" 2>/dev/null | head -n1 || true); tags=$(printf \'%s\' "$line" | cut -d\'|\' -f2); lbl=$(printf \'%s\' "$line" | cut -d\'|\' -f3); if printf \'%s\' "$fmt" | grep -q \'RepoTags\'; then IFS=\',\'; for t in $tags; do [ -n "$t" ] && printf \'%s\\n\' "$t"; done; unset IFS; else printf \'%s\\n\' "${lbl:-<no value>}"; fi; exit 0; fi\nif [ "${1:-}" = "inspect" ]; then cat "$MOCK_RUN_IMG_FILE"; printf \'\\n\'; exit 0; fi\nif [ "${1:-}" = "images" ]; then printf \'%s\\n\' "${2#mqtt-agent:}"; exit 0; fi\nif [ "${1:-}" = "ps" ]; then printf \'fake-cid-1\\n\'; fi; exit 0\n', encoding="utf-8", newline="\n")
    dc_sh = shim_dir / "docker-compose"
    dc_sh.write_text( '#!/usr/bin/env bash\nprintf \'ARGS=%s IMAGE_TAG=%s ACL=%s\\n\' "$*" "${IMAGE_TAG:-}" "${BROKER_ACL_ENABLED:-unset}" >> "$MOCK_CALL_LOG"\nfor a in "$@"; do if [ "$a" = "up" ]; then printf \'mqtt-agent:%s\' "${IMAGE_TAG:-default}" > "$MOCK_RUN_IMG_FILE"; echo \'1\' > "$MOCK_FLAG_FILE"; break; fi; done\nexit 0\n', encoding="utf-8", newline="\n")
    os.chmod(docker_sh, 0o755); os.chmod(dc_sh, 0o755)
    src_copy = tmp / "mock-src"; (src_copy / "deploy").mkdir(parents=True, exist_ok=True); shutil.copyfile(DEPLOY / "rebuild.sh", src_copy / "deploy" / "rebuild.sh")
    def mk_db(path: Path, uv: int, marker: str):
        path.parent.mkdir(parents=True, exist_ok=True); path.unlink(missing_ok=True)
        c = sqlite3.connect(str(path)); c.execute("CREATE TABLE m(id TEXT)"); ds.raw_sql(c, "INSERT INTO m VALUES(?)", (marker,), reason="sqlite-snapshot-probe"); c.execute(f"PRAGMA user_version={uv}"); c.commit(); c.close()
    rb_root = tmp / "rb-e2e-data"; wdata = rb_root / "data" / "webui-data"
    def run_rollback(cur_img, target_tags, rb_ver_label="", rb_major_env=None, state_snap=True, valid_bak=True, pre_snap_uv=1, initial_healthy=True, hook=None):
        (src_copy / "deploy" / ".env").write_bytes(b"IMAGE_TAG=v2.0.0\n")
        run_img_file.write_text(cur_img, encoding="utf-8")
        rb_ref = "mqtt-agent:rollback-20261228-233000"; cur_orig = (cur_img.split(":", 1)[1] if "rollback-" not in cur_img else "v2.0.0")
        map_file.write_bytes(f"{cur_img}|mqtt-agent:{cur_orig},{cur_img}|\n{rb_ref}|{target_tags}|{rb_ver_label}\n".encode("utf-8"))
        # 当前库均为 user_version=2（v2 运行数据标记 LIVE-V2）
        mk_db(wdata / "archive.db", 2, "LIVE-V2")
        mk_db(wdata / "humanuser" / "public.db", 2, "POOL-LIVE-V2")
        if valid_bak:
            mk_db(wdata / "archive.db.pre-v2.bak", 1, "BAK-V1")
            mk_db(wdata / "humanuser" / "public.db.pre-v2.bak", 1, "POOL-BAK-V1")
        else:
            for p in (wdata / "archive.db.pre-v2.bak", wdata / "humanuser" / "public.db.pre-v2.bak"):
                if p.exists():
                    p.unlink()
        pre_dir = tmp / "persisted-pre-major-snap"
        mk_db(pre_dir / "archive.db", pre_snap_uv, "PRE-SNAP-V1" if pre_snap_uv == 1 else "BAD-V2-SNAP")
        mk_db(pre_dir / "pool-public.db", pre_snap_uv, "POOL-PRE-SNAP-V1" if pre_snap_uv == 1 else "BAD-V2-POOL")
        state_file = rb_root / "data" / ".pre-major-snapshot"
        if state_snap:
            state_file.write_bytes(f"SNAP_DIR={pre_dir.as_posix()}\nFROM_VER=v1.17.0\n".encode("utf-8"))
        else:
            state_file.unlink(missing_ok=True)
        flag_file.write_bytes(b"1" if initial_healthy else b"0")
        if call_log.exists():
            call_log.unlink()
        rb_major_arg = rb_major_env; e = {k: v for k, v in env.items() if k not in ("LAST_SNAP_DIR",)}
        e.update({ "PATH": str(shim_dir) + os.pathsep + env.get("PATH", ""), "MOCK_MAP_FILE": map_file.as_posix(), "MOCK_RUN_IMG_FILE": run_img_file.as_posix(), "MOCK_CALL_LOG": call_log.as_posix(), "MOCK_FLAG_FILE": flag_file.as_posix(), "DATA_ROOT": rb_root.as_posix(), "BACKUP_DIR": (tmp / "rb-backups").as_posix(), "MQTT_AGENT_REBUILD_LOCK_HELD": "1", "WILL_WAIT": "0", "HEALTH_WINDOW": "10", "WEBUI_HEALTH_URL": health_url, "WEBUI_PORT": str(_free_port(set())), "COMPOSE_PROJECT_NAME": "mockproj", })
        if rb_major_arg is not None: e["ROLLBACK_MAJOR"] = rb_major_arg
        if hook is not None: hook()
        r = subprocess.run([bash_exe, str(src_copy / "deploy" / "rebuild.sh"), "--rollback", "rollback-20261228-233000"], cwd=str(src_copy), env=e, capture_output=True, text=True, timeout=90)
        calls = call_log.read_text(encoding="utf-8") if call_log.exists() else ""
        def read_marker(p):
            if not p.is_file():
                return None, None
            c = sqlite3.connect(str(p))
            try:
                return c.execute("PRAGMA user_version").fetchone()[0], c.execute("SELECT id FROM m LIMIT 1").fetchone()[0]
            finally:
                c.close()
        return r, calls, read_marker(wdata / "archive.db"), read_marker(wdata / "humanuser" / "public.db"), state_file
    try:
        # 场景 A：真跨 major v2→v1，且必须忽略「本次刚拍的 pre-rollback v2 快照」（即使环境预置 LAST_SNAP_DIR 污染）
        r, calls, arc_m, pool_m, _ = run_rollback("mqtt-agent:v2.0.0", "mqtt-agent:v1.17.0,mqtt-agent:rollback-20261228-233000")
        expect(r.returncode == 0, f"跨 major rollback 应成功（不得被 pre-rollback v2 快照卡死）：\n{r.stdout[-1200:]}\n{r.stderr[-800:]}")
        expect(arc_m[0] == 1 and pool_m[0] == 1, f"跨 major rollback 主库/池库未恢复 v1：{arc_m} {pool_m}")
        expect("BROKER_ACL_ENABLED=0" in (src_copy / "deploy" / ".env").read_text(encoding="utf-8"), "跨 major 回滚后 .env 未写 BROKER_ACL_ENABLED=0")
        up_lines = [ln for ln in calls.splitlines() if "up -d" in ln]
        expect(up_lines and "ACL=0" in up_lines[-1], f"跨 major 回滚 up 未带 ACL=0：{up_lines[-1:]}")
        # 场景 A2：候选 pre-major 快照若是 v2（不合规）→ 自动回退 .pre-v2.bak（uv=1）
        r2b, _, arc2b, pool2b, _ = run_rollback("mqtt-agent:v2.0.0", "mqtt-agent:v1.17.0", pre_snap_uv=2)
        expect(r2b.returncode == 0 and arc2b[1] == "BAK-V1" and pool2b[1] == "POOL-BAK-V1", f"候选快照非 v1 时未回退 .pre-v2.bak：rc={r2b.returncode} {arc2b} {pool2b} {r2b.stderr[-300:]}")
        # 场景 B：同主版本 v2→v2 的 rollback-<ts> 别名 → CROSS_ROLLBACK_MAJOR=0，绝不回退库、不改 ACL
        r3, calls3, arc3, _, _ = run_rollback("mqtt-agent:rollback-20261228-222222", "mqtt-agent:v2.0.0,mqtt-agent:rollback-20261228-233000")
        expect(r3.returncode == 0 and arc3[0] == 2 and arc3[1] == "LIVE-V2", f"同主版本 rollback-<ts> 误判跨 major 而回退了新数据：rc={r3.returncode} {arc3}")
        up3 = [ln for ln in calls3.splitlines() if "up -d" in ln]
        expect(up3 and all("ACL=0" not in ln for ln in up3), f"同主版本回滚误改 BROKER_ACL_ENABLED=0：{up3}")
        # 场景 C：目标版本无法解析 → 停机前 fail-closed（compose log 不含 stop）
        r4, calls4, _, _, _ = run_rollback("mqtt-agent:v2.0.0", "", rb_ver_label="", rb_major_env=None)
        expect(r4.returncode != 0 and "stop" not in calls4, f"版本解析失败未在停机前 fail-closed：rc={r4.returncode} calls={calls4}")
        # 场景 D：真跨 major 但无任何 v1 合规备份源 → 恢复失败、库未被半改、调用 recover_prev_containers 且输出人工步骤
        r5, calls5, arc5, pool5, _ = run_rollback("mqtt-agent:v2.0.0", "mqtt-agent:v1.17.0", state_snap=False, valid_bak=False, initial_healthy=False)
        expect(r5.returncode != 0 and "人工恢复步骤" in r5.stderr and "recover" not in "", f"无合规备份时未报错并输出人工步骤：rc={r5.returncode} err={r5.stderr[-400:]}")
        expect(arc5 == (2, "LIVE-V2") and pool5 == (2, "POOL-LIVE-V2"), f"两阶段预检失败却半改了数据库：{arc5} {pool5}")
        expect(any("up -d" in ln for ln in calls5.splitlines()), f"恢复失败未尝试拉起恢复容器：{calls5}")
        # P1-1 整组同源负向 A：主快照有效但池快照缺失 → 不混源，整组回退 .pre-v2.bak
        pre_dir = tmp / "persisted-pre-major-snap"; state_p = rb_root / "data" / ".pre-major-snapshot"
        r6, _, a6, p6, _ = run_rollback("mqtt-agent:v2.0.0", "mqtt-agent:v1.17.0", hook=lambda: (pre_dir / "pool-public.db").unlink())
        expect(r6.returncode == 0 and a6[1] == "BAK-V1" and p6[1] == "POOL-BAK-V1", f"池快照缺失时发生混源（未整组回退 .bak）：rc={r6.returncode} {a6} {p6}")
        # P1-1 负向 B：主快照有效但池快照损坏且池 .bak 缺失 → 整组拒绝且主库零污染（旧混源会先污染主库）
        r7, _, a7, p7, _ = run_rollback("mqtt-agent:v2.0.0", "mqtt-agent:v1.17.0", hook=lambda: ((pre_dir / "pool-public.db").write_bytes(b"broken"), (wdata / "humanuser" / "public.db.pre-v2.bak").unlink()))
        expect(r7.returncode != 0 and a7 == (2, "LIVE-V2") and p7 == (2, "POOL-LIVE-V2"), f"快照缺池未整组拒绝或混源污染主库：rc={r7.returncode} {a7} {p7}")
        # P1-1 FROM_VER 主版本校验：FROM_VER=v2.0.0 与目标回滚主版本 1 不符 → 不采快照，整组走 .pre-v2.bak
        fv_hook = lambda: state_p.write_bytes(f"SNAP_DIR={pre_dir.as_posix()}\nFROM_VER=v2.0.0\n".encode("utf-8"))
        _, _, a_fv, p_fv, _ = run_rollback("mqtt-agent:v2.0.0", "mqtt-agent:v1.17.0", hook=fv_hook)
        expect(a_fv[1] == "BAK-V1" and p_fv[1] == "POOL-BAK-V1", f"FROM_VER 主版本不匹配却采了快照：{a_fv} {p_fv}")
        # P1-2 回归腿：隔离执行 restore_pre_major_dbs（避开回滚前置 make_consistent_snapshot 对孤儿 -wal 的 checkpoint）
        from matrix.support_b10 import sh_func_block; fn_sh = sh_func_block((DEPLOY / "rebuild.sh").read_text(encoding="utf-8"), "restore_pre_major_dbs")
        s1_root = tmp / "stage1-data"; s1_w = s1_root / "data" / "webui-data"; s1_snap = tmp / "stage1-snap-empty"
        mk_db(s1_w / "archive.db", 1, "V1-KEEP"); mk_db(s1_w / "humanuser" / "public.db", 2, "POOL-V2")
        wal_py = "import os,sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('PRAGMA journal_mode=WAL'); c.execute('CREATE TABLE w(x)'); c.commit(); os._exit(0)"
        subprocess.run([sys.executable, "-c", wal_py, str(s1_w / "archive.db")], check=True)
        wal_side = Path(str(s1_w / "archive.db") + "-wal"); assert wal_side.is_file(), "前置 -wal 未生成"
        (s1_root / "data" / ".pre-major-snapshot").write_bytes(f"SNAP_DIR={s1_snap.as_posix()}\nFROM_VER=v1.17.0\n".encode("utf-8"))
        r8 = subprocess.run([bash_exe, "-c", fn_sh + "\nrestore_pre_major_dbs\n"], cwd=str(tmp), env={**env, "DATA_ROOT": s1_root.as_posix(), "RB_IMAGE_MAJOR": "1"}, capture_output=True, text=True, timeout=30)
        expect(r8.returncode != 0 and wal_side.is_file(), f"预检失败却删了第一 target 的 -wal（阶段 1 写盘）：rc={r8.returncode} wal_exists={wal_side.is_file()} err={r8.stderr[-200:]}")
    finally:
        srv.shutdown()
        srv.server_close()
def case_b65_v2_build_and_acl(env: Env) -> None:
    global CB, GEN, BP, SMOKE
    if CB is None:
        CB, GEN, BP, SMOKE = _load_mod("b65_confsel_bundle", REPO_ROOT / "code" / "confsel_bundle.py"), _load_mod("b65_gen_broker_conf", DEPLOY / "gen_broker_conf.py"), _load_mod("b65_broker_passwd", DEPLOY / "broker_passwd.py"), _load_mod("b65_deploy_smoke", REPO_ROOT / "tests" / "deploy_smoke.py")
    tmp = Path(tempfile.mkdtemp(prefix="b65-build-acl-"))
    try:
        _check_single_source(tmp / "sync")
        _check_roles_and_acl_text()
        _check_strict_modes_and_perms(tmp)
        _check_deploy_smoke_probes(tmp)
        _check_shell_and_rebuild(tmp)
        _check_real_mosquitto_isolated(tmp / "iso")
    finally:
        _rmtree_strict(tmp)
    print("[b65-v2-build-and-acl] 单源变异/5 角色/P2-7/--require-acl/r+x 权限/真实 Mosquitto MQTTv5/烟测正反/entrypoint 枚举/rebuild 回滚 全绿")
run = case_b65_v2_build_and_acl
if __name__ == "__main__":
    _env = Env(int(os.environ.get("B65_PORT") or __import__("matrix.ports", fromlist=["_free_port"])._free_port()), sys.executable)
    try:
        case_b65_v2_build_and_acl(_env)
        print("[b65-v2-build-and-acl] PASS")
    finally:
        _env.cleanup()
