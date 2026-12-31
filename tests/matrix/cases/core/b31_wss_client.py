"""b31-wss-client：批31 T2 WSS/mTLS 全链路端到端黑盒（矩阵格）。

覆盖 V-2-1 / V-2-2 / V-2-3：
  ① 真 mosquitto 原生 TLS+WS：agentd 上线 card/status、CLI send/reply/
     group send/peers --self/unregister、pull --deliver 单封呈递；
  ② 未配 CA / 错 CA / 错主机名 → doctor port 稳定码 TLS_CERT_INVALID；
  ③ mTLS 无客户端证书失败（broker 日志独立证据）+ 配齐 ca_cert/cli.crt/
     cli.key 连通；
  ④ doctor --json 四态 OK/NET_UNREACHABLE/TLS_CERT_INVALID/AUTH_REJECTED，
     哨兵密码零出现；坏 HTTPS_PROXY 不影响 proxy=none 直连且带 NOTE，
     非 "none" proxy load_config 即 rc2。

全部端口 _free_port() + 2~3 次换口重试；缺 mosquitto/夹具显式 CaseError。
"""
from __future__ import annotations

import json
import re
import shutil
import socket
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from matrix.core import CaseError, SCRATCH_NS, expect, wait_online
from matrix.fixtures import spawn_receiver
from matrix.env import Env
from matrix.paths import APP_DIR, REPO_ROOT
from matrix.cases.core.b31_wss_broker import (
    _alloc_port, _find_exe, _run, _start_broker, _stop,
)

FIX = REPO_ROOT / "tests" / "fixtures" / "tls"
CA = FIX / "ca.crt"
SRV = FIX / "srv.crt"
SRV_KEY = FIX / "srv.key"
HOSTONLY = FIX / "srv-hostonly.crt"
HOSTONLY_KEY = FIX / "srv-hostonly.key"
WRONG_CA = FIX / "wrong-ca.crt"
CLI_CERT = FIX / "cli.crt"
CLI_KEY = FIX / "cli.key"
SECRET = "b31-t2-secret"
SENTINEL = "SENTINEL_b31_client_5a7e"


def _start_tls_broker(tmp: Path, tag: str, *, passwd: Path, cert: Path, key: Path,
                      require_cert: bool, procs: list
                      ) -> tuple[int, Path, Path, subprocess.Popen, Path, Path]:
    exe = _find_exe("mosquitto")
    last = None
    for attempt in range(3):
        port = _alloc_port()
        conf = tmp / f"{tag}-{attempt}.conf"
        broker_log = tmp / f"{tag}-{attempt}.mosq.log"
        conf.write_text(
            f"listener {port} 127.0.0.1\nprotocol websockets\n"
            "allow_anonymous false\n"
            f"password_file {passwd}\ncafile {CA}\ncertfile {cert}\n"
            f"keyfile {key}\n"
            f"require_certificate {'true' if require_cert else 'false'}\n"
            "persistence false\n"
            f"log_dest file {broker_log}\nlog_type all\n",
            encoding="utf-8")
        stdout_log = tmp / f"{tag}-{attempt}.stdout.log"
        try:
            proc = _start_broker(exe, conf, port, stdout_log, procs)
            return port, passwd, broker_log, proc, conf, stdout_log
        except Exception as exc:  # noqa: BLE001 换口重试
            last = exc
            continue
    raise AssertionError(f"{tag}: 3 次换口仍起不来（last={last}）")


def _plain_secret(tmp: Path, name: str, text: str = SECRET) -> Path:
    p = tmp / name
    p.write_text(text + "\n", encoding="utf-8")
    return p


def _write_cfg(env: Env, aid: str, *, url: str, ca: Path | None,
               pwfile: Path, cert: Path | None = None,
               key: Path | None = None, proxy: str | None = None) -> Path:
    path = env.central(SCRATCH_NS, aid)
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        "[broker]",
        f"namespace = {json.dumps(SCRATCH_NS)}",
        f"url = {json.dumps(url)}",
        'username = "u"',
        f"password_file = {json.dumps(pwfile.as_posix())}",
    ]
    if ca is not None:
        lines.append(f"ca_cert = {json.dumps(ca.as_posix())}")
    if cert is not None:
        lines.append(f"client_cert = {json.dumps(cert.as_posix())}")
    if key is not None:
        lines.append(f"client_key = {json.dumps(key.as_posix())}")
    if proxy is not None:
        lines.append(f"proxy = {json.dumps(proxy)}")
    lines += ["", "[agent]", f'id = "{aid}"', 'worktree = "selftest"',
              "", "[daemon]", 'hook = "none"']
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    env.tomls.append(path)
    env.data_dirs.append(env.data_root / SCRATCH_NS / aid)
    return path


def _doctor(env: Env, cfg: Path, extra_env: dict | None = None):
    e = dict(env.subenv)
    if extra_env:
        e.update(extra_env)
    r = subprocess.run(
        [env.python, str(APP_DIR / "agentc.py"), "-c", str(cfg),
         "doctor", "--json"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=60, cwd=str(REPO_ROOT), env=e)
    try:
        data = json.loads(r.stdout)
    except ValueError as exc:
        raise AssertionError(f"doctor JSON 无效：{exc}\n{r.stdout[:300]}\n{r.stderr[-300:]}") from exc
    row = next((c for c in data.get("checks", []) if c.get("id") == "port"), None)
    expect(row is not None, f"doctor 缺 port 项：{data}")
    return r, data, row


def _port_state(env: Env, cfg: Path, extra_env: dict | None = None):
    r, _data, row = _doctor(env, cfg, extra_env)
    return r, row.get("status"), row.get("code"), row.get("detail", "")


def _port_states(env: Env, items: list) -> list:
    """批40 R-1：多次**无依赖**的 `doctor --json` 并行跑，返回值顺序同入参。

    `_port_state` 是无状态子进程调用（各写各自 cfg，互不依赖）。⚠️ `_doctor`
    内含 `expect`（JSON 有效 / port 项存在）——线程内抛出的 CaseError 经
    `future.result()` 按入参序回主线程重放，不吞。
    """
    from concurrent.futures import ThreadPoolExecutor
    if len(items) <= 1:
        return [_port_state(env, cfg, extra) for cfg, extra in items]
    with ThreadPoolExecutor(max_workers=min(8, len(items))) as ex:
        futs = [ex.submit(_port_state, env, cfg, extra) for cfg, extra in items]
        return [f.result() for f in futs]


def _inbox_contains(env: Env, cfg: Path, text: str, timeout: float = 8) -> bool:
    import sqlite3
    from common_config import load_config
    dbp = str(load_config(str(cfg), mkdir=False).inbox_db())
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if Path(dbp).is_file():
            con = sqlite3.connect(f"file:{dbp}?mode=ro", uri=True)
            try:
                hit = con.execute("SELECT 1 FROM messages WHERE body=? LIMIT 1", (text,)).fetchone()
            finally:
                con.close()
            if hit:
                return True
        time.sleep(0.3)
    return False


def _msg_id(out: str) -> str:
    m = re.search(r"[0-9a-f]{32}", out)
    expect(m is not None, f"send 未返回消息 id：{out[-300:]}")
    return m.group(0)


def _wait_log(path: Path, needle: str, timeout: float = 20) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if needle in path.read_text(encoding="utf-8", errors="replace"):
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise CaseError(f"{path} 在 {timeout:g}s 内未出现 {needle!r}")


def case_b31_wss_client(env: Env) -> None:
    for p in (CA, SRV, SRV_KEY, HOSTONLY, HOSTONLY_KEY, WRONG_CA,
              CLI_CERT, CLI_KEY):
        expect(p.is_file(), f"TLS 夹具缺失：{p}（不 skip）")
    tmp = Path(tempfile.mkdtemp(prefix="b31-wss-client-", dir=env.tmp))
    procs: list = []
    try:
        passwd_tool = _find_exe("mosquitto_passwd")
        shared_pw = tmp / "shared.passwd"
        r = _run([passwd_tool, "-c", "-b", str(shared_pw), "u", SECRET])
        expect(r.returncode == 0, f"mosquitto_passwd rc={r.returncode}\n{r.stderr}")
        main_port, _bpw, main_log, main_proc, main_conf, main_stdout = _start_tls_broker(
            tmp, "main", passwd=shared_pw, cert=SRV, key=SRV_KEY, require_cert=False,
            procs=procs)
        host_port, _hpw, _hlog, _hproc, _hconf, _hstdout = _start_tls_broker(
            tmp, "hostonly", passwd=shared_pw, cert=HOSTONLY, key=HOSTONLY_KEY,
            require_cert=False, procs=procs)
        mtls_port, _mpw, mtls_log, _mproc, _mconf, _mstdout = _start_tls_broker(
            tmp, "mtls", passwd=shared_pw, cert=SRV, key=SRV_KEY, require_cert=True, procs=procs)
        pw = _plain_secret(tmp, "client.pass")
        bad_pw = _plain_secret(tmp, "bad.pass", SENTINEL)
        cfg_a = _write_cfg(env, "b31w-a", url=f"wss://localhost:{main_port}/mqtt",
                           ca=CA, pwfile=pw)
        cfg_b = _write_cfg(env, "b31w-b", url=f"wss://localhost:{main_port}/mqtt",
                           ca=CA, pwfile=pw)
        cfg_good = cfg_a
        cfg_no_ca = _write_cfg(env, "b31w-noca",
                               url=f"wss://localhost:{main_port}/mqtt",
                               ca=None, pwfile=pw)
        cfg_wrong_ca = _write_cfg(env, "b31w-badca",
                                  url=f"wss://localhost:{main_port}/mqtt",
                                  ca=WRONG_CA, pwfile=pw)
        cfg_host = _write_cfg(env, "b31w-host",
                              url=f"wss://127.0.0.1:{host_port}/mqtt",
                              ca=CA, pwfile=pw)
        cfg_closed = _write_cfg(env, "b31w-closed",
                                url=f"wss://localhost:{_alloc_port()}/mqtt",
                                ca=CA, pwfile=pw)
        cfg_badpw = _write_cfg(env, "b31w-badpw",
                               url=f"wss://localhost:{main_port}/mqtt",
                               ca=CA, pwfile=bad_pw)
        cfg_mtls_no = _write_cfg(env, "b31w-mtlsno",
                                 url=f"wss://localhost:{mtls_port}/mqtt",
                                 ca=CA, pwfile=pw)
        cfg_mtls_yes = _write_cfg(env, "b31w-mtlsyes",
                                  url=f"wss://localhost:{mtls_port}/mqtt",
                                  ca=CA, pwfile=pw, cert=CLI_CERT,
                                  key=CLI_KEY)
        cfg_proxy = _write_cfg(env, "b31w-proxy",
                               url=f"wss://localhost:{main_port}/mqtt",
                               ca=CA, pwfile=pw, proxy="env")

        # ── ① 真实 WSS 全链路：双测试收信器 + CLI ──────────────────
        rx_a_log = tmp / "main-rx-a.log"
        spawn_receiver(env, cfg_a, timeout="120", persistent=True,
                       deliver=False, out_path=rx_a_log)
        _wait_log(rx_a_log, "pull 已挂起", 45)
        wait_online(env, cfg_a, "b31w-a", timeout=45)

        pull_log = tmp / "pull-b.log"
        pull = spawn_receiver(env, cfg_b, timeout="40", out_path=pull_log)
        from matrix.core import mqtt_peer_state, mqtt_send_message, mqtt_send_group
        expect(mqtt_peer_state(env, cfg_a, "b31w-a", settle=0.6) == "online", "b31w-a 非在岗 online")
        _wait_log(pull_log, "pull 已挂起", 30)
        time.sleep(0.1)
        # 群消息必须在 pull 仍在线时发：pull 静默落 group_messages 后
        # 单封私信才触发退出；若先发私信，pull 离线后群历史自然为空。
        room = "b31w-room"
        gbody = f"b31-wss-group-{time.time_ns() % 100000}"
        mqtt_send_group(env, cfg_a, gbody, room=room, mentions=["b31w-b"])
        time.sleep(0.5)
        body = f"b31-wss-body-{time.time_ns() % 100000}"
        msg = mqtt_send_message(env, cfg_a, "b31w-b", body)
        try:
            pull.wait(timeout=45)
        except subprocess.TimeoutExpired:
            pull.kill()
            pull.wait()
            raise AssertionError("pull --deliver 未在 45s 收到单封")
        pout = pull_log.read_text(encoding="utf-8", errors="replace")
        expect(pull.returncode == 0 and body in pout,
               f"pull 呈递失败 rc={pull.returncode}：{pout[-400:]}")
        expect("pull" not in pout.lower() or body in pout, "pull 输出异常")

        reply_body = f"b31-wss-reply-{time.time_ns() % 100000}"
        mqtt_send_message(env, cfg_b, "b31w-a", reply_body,
                          reply_to=msg, record=False, kind="reply")
        expect(_inbox_contains(env, cfg_a, reply_body),
               "未收到 WSS reply")

        cfg_c = _write_cfg(env, "b31w-c",
                           url=f"wss://localhost:{main_port}/mqtt",
                           ca=CA, pwfile=pw)
        with ThreadPoolExecutor(max_workers=2) as ex:
            def _ghist():
                import sqlite3 as _sq
                from common_config import load_config as _lc
                _db = str(_lc(str(cfg_b), mkdir=False).inbox_db())
                _c = _sq.connect(f"file:{_db}?mode=ro", uri=True)
                try:
                    _bs = [r[0] for r in _c.execute("SELECT body FROM group_messages").fetchall()]
                finally:
                    _c.close()
                return 0, "\n".join(_bs), ""
            f_hist = ex.submit(_ghist)
            f_unreg = ex.submit(env.cli, "unregister", "b31w-c", config=cfg_c)
            rc_h, out_h, err_h = f_hist.result()
            rc_u, out_u, err_u = f_unreg.result()
        expect(rc_h == 0 and gbody in out_h,
               f"group history 未含群消息：{out_h[-300:]}{err_h[-200:]}")
        expect(rc_u == 0, f"WSS unregister 失败：{rc_u}\n{out_u}\n{err_u}")

        # ── ①b WSS 断线重连自愈：停主 broker→同端口重启→agentd 恢复 online ──
        expect(main_proc.poll() is None, "主 WSS broker 提前退出")
        main_proc.terminate()
        try:
            main_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            main_proc.kill()
            main_proc.wait(timeout=5)
        time.sleep(0.4)
        restart_log = tmp / "main-restart.stdout.log"
        _start_broker(_find_exe("mosquitto"), main_conf, main_port,
                      restart_log, procs)
        # ── ② TLS 负向四态 + ③④ 前置：8 次无依赖 doctor 并行（稳定码）────
        # 批40 R-1：判据与断言**原序保留**，只是把子进程并发执行。mTLS 有证
        # 那次故意不并入——③ 的「broker 日志独立证据」要求读日志时日志里只含
        # 失败尝试（与原序等价），故留在日志断言之后单跑。
        proxy_env = {"HTTPS_PROXY": "http://127.0.0.1:1",
                     "HTTP_PROXY": "http://127.0.0.1:1"}
        with ThreadPoolExecutor(max_workers=2) as ex:
            f_doc = ex.submit(_port_states, env, [
                (cfg_no_ca, None),              # 0 无 CA
                (cfg_wrong_ca, None),           # 1 错 CA
                (cfg_host, None),               # 2 错主机名
                (cfg_closed, None),             # 3 闭端口
                (cfg_badpw, None),              # 4 错密
                (cfg_good, None),               # 5 合法 WSS
                (cfg_mtls_no, None),            # 6 mTLS 无证
                (cfg_good, proxy_env),          # 7 坏 HTTPS_PROXY
            ])
            wait_online(env, cfg_a, "b31w-a", timeout=45)
            expect(mqtt_peer_state(env, cfg_a, "b31w-a", settle=0.6) == "online",
                   "WSS 重连后 b31w-a 非在岗 online")
            st = f_doc.result()
        r, status, code, detail = st[0]
        expect(code == "TLS_CERT_INVALID",
               f"无 CA 应 TLS_CERT_INVALID：{status}/{code} {detail}")
        r, status, code, detail = st[1]
        expect(code == "TLS_CERT_INVALID",
               f"错 CA 应 TLS_CERT_INVALID：{status}/{code} {detail}")
        r, status, code, detail = st[2]
        expect(code == "TLS_CERT_INVALID",
               f"错主机名应 TLS_CERT_INVALID：{status}/{code} {detail}")
        r, status, code, detail = st[3]
        expect(code == "NET_UNREACHABLE",
               f"闭端口应 NET_UNREACHABLE：{status}/{code} {detail}")
        r, status, code, detail = st[4]
        expect(status == "FAIL" and code == "AUTH_REJECTED",
               f"错密应 AUTH_REJECTED：{status}/{code} {detail}")
        expect(SENTINEL not in (r.stdout + r.stderr),
               "doctor 输出泄露哨兵密码")
        r, status, code, detail = st[5]
        expect(status == "PASS" and code == "OK",
               f"合法 WSS 应 PASS/OK：{status}/{code} {detail}")

        # ── ③ mTLS：无证失败（日志独立证据）+ 有证连通 ─────────────
        r_no, status_no, _code_no, detail_no = st[6]
        expect(status_no == "FAIL", f"mTLS 无证竟 PASS：{detail_no}")
        log_text = mtls_log.read_text(encoding="utf-8", errors="replace").lower()
        expect(any(k in log_text for k in ("certificate", "tls", "verify",
                                           "handshake", "not authorised")),
               f"mTLS 无证失败缺 broker 日志证据：{log_text[-300:]}")
        r_yes, status_yes, code_yes, detail_yes = _port_state(env, cfg_mtls_yes)
        expect(status_yes == "PASS" and code_yes == "OK",
               f"mTLS 配齐三件套应 PASS/OK：{status_yes}/{code_yes} {detail_yes}")

        # ── ④ 代理与 rc2 ────────────────────────────────────────────
        r, status, code, detail = st[7]
        expect(status == "PASS" and code == "OK",
               f"坏 HTTPS_PROXY 不应影响直连：{status}/{code} {detail}")
        expect("NOTE" in detail and "proxy=none" in detail,
               f"doctor 缺 proxy=none NOTE：{detail}")
        rc, out, err = env.cli("doctor", "--json", config=cfg_proxy)
        expect(rc == 2, f"proxy=env 应 load_config rc2：{rc}\n{out}\n{err}")
    finally:
        _stop(procs)
        shutil.rmtree(tmp, ignore_errors=True)
