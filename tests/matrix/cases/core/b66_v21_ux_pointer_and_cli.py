"""b66-v21-ux-pointer-and-cli：批66 v2.1.0 UX/指针/CLI 减法与 wake wait 综合验收格。

覆盖：V-1-2（events(ns,id) 索引 + 旧 v2 库重开 + 离线 --migrate 幂等）、
V-2-1/V-2-3（超长指针 ≤512 UTF-16 无截断正文 + 指引真实调通读回原文 + group msg_id 单查 D-7=A）、
V-3-1/V-3-2（6 旧令 exit 2 迁移提示不触网 + agentc bus 薄 /mcp 代理契约与脱敏）、
V-4-1/V-4-2（agentc wake wait SSE 闭环、短 TTL 续租、queued ack 零标读、409→5 不踢人、超时 124、--no-ack），
以及测试判据自身的不依赖外部源码变异红锚自检（组 A/组 B，必红必绿可区分）。
"""
from __future__ import annotations

import http.server
import json
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.parse
from pathlib import Path
from types import SimpleNamespace

from matrix import db_seed as ds
from matrix.core import CaseError, expect
from matrix.env import Env
from matrix.paths import APP_DIR, REPO_ROOT

_NS, _SEAT = "ns-b66", "alice"
_AGENT = f"{_NS}/{_SEAT}"
_SEAT_AT = f"{_SEAT}@{_NS}"
_TOKEN = "0123456789abcdef" * 4
_OLD_CMDS = ("send", "reply", "inbox", "peers", "outbox", "group")
_WANT_CMDS = {
    "register", "unregister", "prune", "bundle-check", "sync",
    "reconcile", "doctor", "env", "wake", "bus",
}


def _u16(s: str) -> int:
    return len(str(s).encode("utf-16-le")) // 2


def _prep_path() -> None:
    for p in (str(APP_DIR), str(REPO_ROOT / "tests")):
        if p not in sys.path:
            sys.path.insert(0, p)


def _child_env(base: dict | None, home: Path) -> dict:
    env = dict(base or os.environ)
    env.update({
        "PYTHONIOENCODING": "utf-8", "PYTHONUTF8": "1", "PYTHONDONTWRITEBYTECODE": "1",
        "HOME": str(home), "USERPROFILE": str(home), "MQTT_AGENT_HOME": str(home / ".mqtt-agent"),
    })
    env.pop("MQTT_AGENT_TOKEN", None)
    home.mkdir(parents=True, exist_ok=True)
    return env


def _run_agent(args: list[str], home: Path, *, input_text: str | None = None,
               timeout: float = 20, base_env: dict | None = None) -> subprocess.CompletedProcess:
    cmd = [sys.executable, "-B", str(APP_DIR / "agentc.py"), *[str(a) for a in args]]
    return subprocess.run(
        cmd, input=input_text, capture_output=True, text=True,
        encoding="utf-8", errors="replace", timeout=timeout,
        cwd=str(home), env=_child_env(base_env, home))


def _no_inbox_db(home: Path) -> bool:
    return not any(home.rglob("inbox.db"))


class _MockHttp:
    """本机随机端口多线程 HTTP mock（daemon 线程，响应统一 Connection: close 防挂起）。"""

    def __init__(self, fn):
        self.fn = fn
        self.requests: list[dict] = []
        self.lock = threading.Lock()
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):  # 静默，防 token/请求噪声进日志
                return

            def _handle(self, method):
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                obj = None
                if raw:
                    try:
                        obj = json.loads(raw.decode("utf-8"))
                    except Exception:
                        obj = None
                rec = {"t": time.monotonic(), "method": method, "path": self.path,
                       "headers": {k.lower(): v for k, v in self.headers.items()},
                       "raw": raw, "json": obj}
                with outer.lock:
                    outer.requests.append(rec)
                outer.fn(self, rec)

            def do_GET(self):
                self._handle("GET")

            def do_POST(self):
                self._handle("POST")

        class Server(http.server.ThreadingHTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self.srv = Server(("127.0.0.1", 0), Handler)
        self.port = self.srv.server_address[1]
        self.thread = threading.Thread(target=self.srv.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.srv.shutdown()
        self.srv.server_close()
        self.thread.join(timeout=5)
        return False

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"


def _json_resp(h, code: int, obj: dict, extra_headers: dict | None = None) -> None:
    data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
    h.send_response(code)
    h.send_header("Content-Type", "application/json; charset=utf-8")
    h.send_header("Content-Length", str(len(data)))
    h.send_header("Connection", "close")
    for k, v in (extra_headers or {}).items():
        h.send_header(k, v)
    h.end_headers()
    h.wfile.write(data)
    h.close_connection = True


def _sse_write(h, event: str, data: dict) -> None:
    h.wfile.write(f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n".encode("utf-8"))
    h.wfile.flush()


# ───────────────────────────── V-1-2 索引与离线 --migrate ─────────────────────────────

def _assert_events_index(conn: sqlite3.Connection, label: str) -> None:
    uv = int(conn.execute("PRAGMA user_version").fetchone()[0])
    expect(uv == 3, f"{label} user_version 应恒为 3，实得 {uv}")
    idx = {r[1] for r in conn.execute("PRAGMA index_list('events')").fetchall()}
    expect("idx_events_ns_id" in idx and "idx_events_at" in idx,
           f"{label} 缺 idx_events_ns_id 或误删 idx_events_at：{sorted(idx)}")
    cols = [r[2] for r in conn.execute("PRAGMA index_info('idx_events_ns_id')").fetchall()]
    expect(cols == ["ns", "id"],
           f"{label} idx_events_ns_id 列序应精确 ['ns', 'id']（防单列 events(ns) 假绿）：{cols}")
    plan = [str(r[3]) for r in conn.execute(
        "EXPLAIN QUERY PLAN SELECT id, at, kind, ns, detail FROM events "
        "WHERE ns=? ORDER BY id DESC LIMIT 20", (_NS,)).fetchall()]
    expect(any("idx_events_ns_id" in p and "USING" in p for p in plan),
           f"{label} EXPLAIN 未走 idx_events_ns_id：{plan}")
    expect(not any(p.startswith("SCAN events") and "USING" not in p for p in plan),
           f"{label} EXPLAIN 仍全表 SCAN events：{plan}")


def _drop_new_index(db: Path) -> None:
    con = sqlite3.connect(str(db))
    try:
        con.execute("DROP INDEX IF EXISTS idx_events_ns_id")
        con.commit()
    finally:
        con.close()
    for suf in ("-wal", "-shm"):
        Path(str(db) + suf).unlink(missing_ok=True)
    con = sqlite3.connect(str(db))
    try:
        assert "idx_events_ns_id" not in {r[1] for r in con.execute("PRAGMA index_list('events')")}
    finally:
        con.close()


def _check_events_index(env: Env) -> None:
    _prep_path()
    from webui_archive import Archive
    inst = "inst-b66"
    db = env.tmp / f"b66-idx-{os.getpid()}" / "archive.db"
    db.parent.mkdir(parents=True, exist_ok=True)
    arch = Archive(db, instance_id=inst)
    for i in range(25):
        ds.seed_event(arch.db, "k", _NS, f"d{i}",
                      at=f"2026-12-29T00:{i:02d}:00+08:00", instance_id=inst)
    _assert_events_index(arch.db, "新建库")
    arch.close()

    _drop_new_index(db)
    arch = Archive(db, instance_id=inst)
    try:
        _assert_events_index(arch.db, "旧 v2 库重开")
    finally:
        arch.close()

    _drop_new_index(db)
    for attempt in (1, 2):
        r = subprocess.run(
            [env.python, "-B", str(APP_DIR / "webui_archive_migrate.py"),
             "--db", str(db), "--migrate", "--instance-id", inst, "--offline-confirmed"],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=60, cwd=str(REPO_ROOT), env=_child_env(env.subenv, env.tmp / "b66-home"))
        expect(r.returncode == 0, f"--migrate 第 {attempt} 次退出码 {r.returncode}：{r.stderr[-400:]} {r.stdout[-500:]}")
        out = json.loads(r.stdout)
        expect(out.get("ok") is True, f"--migrate JSON ok!=True：{out}")
        con = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True)
        try:
            _assert_events_index(con, f"--migrate 第 {attempt} 次后")
        finally:
            con.close()
    r2 = subprocess.run(
        [env.python, "-B", str(APP_DIR / "webui_archive_migrate.py"),
         "--db", str(db), "--verify-only", "--instance-id", inst],
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60, env=_child_env(env.subenv, env.tmp / "b66-home"))
    expect(r2.returncode == 0, f"--verify-only 未通过：{r2.stdout[-400:]}")


# ─────────────────── V-2-1 / V-2-3 超长指针、手查全文与群 msg_id 单查 ───────────────────

def _assert_private_pointer(prompt: str, mid: str, bad_frag: str) -> None:
    expect(bad_frag not in prompt and "正文截断" not in prompt,
           f"私信指针仍含正文切片或截断尾标：{prompt[:300]!r}")
    expect(_u16(prompt) <= 512, f"私信单条 prompt UTF-16 单元应 ≤512，实得 {_u16(prompt)}")
    expect(mid in prompt and "bus_query" in prompt, f"私信指针缺完整 msg_id 或 bus_query 指引：{prompt!r}")
    m = re.search(r"bus_query\(([^)]*)\)", prompt)
    expect(m is not None, f"指针未给出可提取的 bus_query(...) 调用：{prompt!r}")


def _extract_bus_query_args(prompt: str) -> dict:
    m = re.search(r"bus_query\(([^)]*)\)", prompt)
    expect(m is not None, f"prompt 无 bus_query(...)：{prompt!r}")
    out = {k: v for k, v in re.findall(r"""(\w+)\s*=\s*['"]([^'"]+)['"]""", m.group(1))}
    expect("scope" in out and "msg_id" in out, f"bus_query 指引缺 scope/msg_id：{out}")
    return out


def _check_pointer_and_group_query(env: Env) -> None:
    _prep_path()
    import webui_mcp_tools as mt
    import webui_wake_silent as ws
    from v2_contract import ContractError, validate_bus_query_args
    from wake_render import render_group_wake_block
    from webui_archive import Archive
    from webui_wake_hub import WakeHub

    expect(ws.SILENT_BUDGET_UNITS == 30000, "SILENT_BUDGET_UNITS 多消息合批预算被改动")
    gtxt = render_group_wake_block("default", [], truncated_count=2)[1]
    expect("agentc group history" not in gtxt and "bus_query" in gtxt,
           f"群省略提示未改 bus_query：{gtxt!r}")

    hub = WakeHub.__new__(WakeHub); hub.gw = SimpleNamespace(instance_id="local", archive=None)
    mid_p = "a1" * 16
    sent_p = ("SENT_P_HEAD_7c91e", "SENT_P_MID_4f02a", "SENT_P_TAIL_88bd3")
    body_p = sent_p[0] + "甲" * 15200 + sent_p[1] + "甲" * 15200 + sent_p[2]
    p_priv = hub._render_private_prompt(_NS, {
        "id": mid_p, "ts": "2026-12-29T12:00:00+08:00", "from": "bob", "body": body_p,
        "seat": _SEAT, "chat": "", "kind": "", "track": True, "wake": True})
    _assert_private_pointer(p_priv, mid_p, "甲" * 32)
    expect(all(s not in p_priv for s in sent_p),
           f"私信指针泄露头/中/尾专属哨兵（疑短预览切片）：{p_priv!r}")
    mid_emoji = "b2" * 16
    p_emoji = hub._render_private_prompt(_NS, {
        "id": mid_emoji, "ts": "2026-12-29T12:01:00+08:00", "from": "bob", "body": "😀" * 16000,
        "seat": _SEAT, "chat": "", "kind": "", "track": True, "wake": True})
    expect("😀" not in p_emoji and _u16(p_emoji) <= 512 and mid_emoji in p_emoji,
           f"emoji 代理对超长（UTF-16 32000 > 28000）未按 UTF-16 判指针：u16={_u16(p_emoji)}")

    room = "opsroom"
    mid_g = "c3" * 16
    sent_g = ("SENT_G_HEAD_3d55b", "SENT_G_TAIL_9e17c")
    p_grp = hub._render_group_prompt(_NS, room, {"msg_id": mid_g, "ts": "2026-12-29T12:02:00+08:00", "seat": _SEAT},
                                     {"id": mid_g, "ts": "2026-12-29T12:02:00+08:00", "from": "bob",
                                      "body": sent_g[0] + "乙" * 30500 + sent_g[1],
                                      "mentions": [], "mention_all": False})
    expect(all(s not in p_grp for s in sent_g),
           f"群聊指针泄露头/尾专属哨兵（疑短预览切片）：{p_grp!r}")
    expect("乙" * 32 not in p_grp and "正文截断" not in p_grp and _u16(p_grp) <= 512,
           f"群聊指针仍含正文切片或超 512：u16={_u16(p_grp)} {p_grp[:200]!r}")
    expect(mid_g in p_grp and "bus_query" in p_grp and room in p_grp,
           f"群聊指针缺 msg_id/room/bus_query：{p_grp!r}")

    # group+msg_id 契约放开 + 安全负向不削弱
    qv = validate_bus_query_args({"scope": "group", "msg_id": mid_g})
    expect(qv.get("scope") == "group", f"group msg_id 契约校验返回异常：{qv}")
    for bad_args, code in (
            ({"scope": "group", "msg_id": "xyz"}, "invalid_args"),
            ({"scope": "group", "msg_id": mid_g, "peer_ns": "*"}, "semantic_conflict"),
            ({"scope": "group", "msg_id": mid_g, "since": "1h"}, "semantic_conflict")):
        try:
            validate_bus_query_args(bad_args)
            raise CaseError(f"group+msg_id 负向未拒：{bad_args}")
        except ContractError as exc:
            expect(getattr(exc, "code", None) == code, f"拒绝码不符 {exc.code} != {code}：{bad_args}")

    # 手查/指引真实调通读回完整 35k 原文（V-2-3 + 指针闭环）
    arch = Archive(env.tmp / f"b66-q-{os.getpid()}" / "archive.db", instance_id="inst-b66")
    arch.ensure_space_if_absent(_NS, name=_NS)
    arch.ensure_seat_if_absent(_NS, _SEAT, name=_SEAT)
    db = arch.db
    now_s = "2026-12-29T12:00:00+08:00"
    long_body = "长正文原文段Z" * 4400  # 30800 码点
    ds.seed_message(db, msg_id=mid_p, ns=_NS, topic="t", direction="inbox", from_id="bob",
                    to_id=_SEAT, body=long_body, ts=now_s, received_at=now_s, kind="")
    gdbody = "群长文原文G" * 6000
    ds.seed_group_message(db, msg_id=mid_g, ns=_NS, room=room, from_id="bob",
                          body=gdbody, ts=now_s, received_at=now_s,
                          room_key=f"local:{_NS}:{room}")
    gw = SimpleNamespace(archive=arch, instance_id="local", _hidden_ns=set())
    try:
        raw_payload, raw_err = mt.dispatch_cloud_tool(gw, {}, "bus_query", _extract_bus_query_args(p_priv))
        expect(not raw_err and raw_payload.get("ok") is True and raw_payload["items"][0]["body"] == long_body,
           f"私信指针指引原样调用 bus_query 未一次成功读回原文：ok={raw_payload.get('ok')} keys={list(raw_payload)}")
        graw, gerr = mt.dispatch_cloud_tool(gw, {}, "bus_query", _extract_bus_query_args(p_grp))
        expect(not gerr and graw.get("ok") is True and graw["items"][0]["body"] == gdbody,
           f"群指针指引原样调用未一次读回群原文：ok={graw.get('ok')} keys={list(graw)}")
        g1, g1e = mt.dispatch_cloud_tool(gw, {}, "bus_query", {
            "agent": _AGENT, "scope": "group", "room": room, "msg_id": mid_g[:8]})
        expect(not g1e and g1.get("ok") is True and len(g1["items"]) == 1
               and g1["items"][0].get("msg_id") == mid_g and g1["items"][0]["body"] == gdbody,
               f"group msg_id 精确单查未返回完整原文：{str(g1)[:300]}")
    finally:
        arch.close()


# ───────────────────── V-3-1 / V-3-2 旧令退役与 bus 薄代理 ─────────────────────

def _check_cli_retire(env: Env) -> None:
    home = env.tmp / f"b66-retire-home-{os.getpid()}"
    code = "import json,sys; sys.path.insert(0, sys.argv[1]); import agentc; print(json.dumps(sorted(agentc._known_command_names())))"
    r = subprocess.run([env.python, "-B", "-c", code, str(APP_DIR)], capture_output=True, text=True,
                       encoding="utf-8", errors="replace", timeout=30, env=_child_env(env.subenv, home))
    expect(r.returncode == 0, f"导入 agentc 失败：{r.stderr[-400:]}")
    got = set(json.loads(r.stdout.strip().splitlines()[-1]))
    expect(got == _WANT_CMDS, f"agentc 子命令应精确 10 项：got={sorted(got)}")
    for old in _OLD_CMDS:
        for prefix in ([], ["-c", str(home / "nonexistent.toml")]):
            r = _run_agent([*prefix, old, "x"], home, timeout=10)
            expect(r.returncode == 2, f"旧令 {prefix + [old]} 应 exit 2，实得 {r.returncode}")
            expect("agentc bus" in r.stderr or "wake wait" in r.stderr,
                   f"旧令 {old} stderr 缺迁移指引：{r.stderr[:300]!r}")
            expect("ConnectionRefused" not in r.stderr and "Connection refused" not in r.stderr
                   and "WinError 10061" not in r.stderr and "Errno 111" not in r.stderr,
                   f"旧令 {old} 疑似发生真实端口连接拒绝错误：{r.stderr[:300]!r}")
    expect(_no_inbox_db(home), "旧令退役调用后产生了本地 inbox.db")


def _check_bus_proxy(env: Env) -> None:
    home = env.tmp / f"b66-bus-home-{os.getpid()}"
    seen_tools: list[str] = []
    leak_token = False

    def responder(h, rec):
        nonlocal leak_token
        hdrs = rec["headers"]
        if hdrs.get("origin") is not None or hdrs.get("content-type", "").split(";")[0] != "application/json":
            _json_resp(h, 400, {"error": "bad headers"})
            return
        body = rec["json"] or {}
        if hdrs.get("authorization") != f"Bearer {_TOKEN}" or "content-length" not in hdrs:
            _json_resp(h, 401, {"error": f"unauthorized token={_TOKEN}"})
            return
        if body.get("method") != "tools/call" or not str(rec["path"]).endswith("/mcp"):
            _json_resp(h, 400, {"error": "bad rpc"})
            return
        name = body["params"]["name"]
        seen_tools.append(name)
        if name == "bus_doctor" and leak_token:
            _json_resp(h, 502, {"detail": f"upstream rejected token={_TOKEN} inner={_TOKEN[:32]}"})
            return
        _json_resp(h, 200, {"jsonrpc": "2.0", "id": body.get("id"), "result": {
            "structuredContent": {"ok": True, "tool": name, "items": []},
            "content": [{"type": "text", "text": "ok"}]}})

    with _MockHttp(responder) as srv:
        for url in (srv.base_url, srv.base_url + "/mcp/", srv.base_url + "/mcp"):
            four_ops = (
                (["brief"], "bus_brief"),
                (["doctor"], "bus_doctor"),
                (["send", "b66-bus-send-probe", "--to", "ns-b66/bob"], "bus_send"),
                (["query", "messages", "--msg-id", "a1" * 16], "bus_query"),
            )
            for op_args, want_tool in four_ops:
                label = op_args[0]
                r = _run_agent(["bus", *op_args, "--url", url, "--token-stdin", "--agent", _AGENT, "--json"],
                               home, input_text=_TOKEN + "\n")
                expect(r.returncode == 0 and want_tool in (r.stdout or ""),
                       f"agentc bus {label}（url={url}）失败：rc={r.returncode} {r.stdout[-300:]} {r.stderr[-300:]}")
                expect(_TOKEN not in r.stdout and _TOKEN not in r.stderr and _TOKEN not in " ".join(r.args),
                       "token 泄露到输出或进程参数")
        paths = [q["path"] for q in srv.requests]
        expect(all(p == "/mcp" for p in paths), f"URL 拼接错误出现 /mcp/mcp：{set(paths)}")
        expect({"bus_send", "bus_brief", "bus_query", "bus_doctor"} <= set(seen_tools)
               and all(q["method"] == "POST" for q in srv.requests),
               f"bus 四操作未 1:1 走 POST /mcp tools/call：{sorted(set(seen_tools))}")

        # 配置单席自动推导 agent（seats 键 id@ns → <ns>/<seat>）
        leak_token = False
        cfg_dir = home / ".mqtt-agent"
        cfg_dir.mkdir(parents=True, exist_ok=True)
        cfg_p = cfg_dir / "zcode-wake-cloud.json"
        cfg_p.write_text(json.dumps({"version": 1, "url": srv.base_url + "/", "token": _TOKEN,
                                    "machine": "m-b66", "seats": {_SEAT_AT: {}}}), encoding="utf-8")
        os.chmod(cfg_p, 0o600)
        r = _run_agent(["bus", "brief", "--target", "zcode", "--json"], home, timeout=15)
        expect(r.returncode == 0 and "bus_brief" in r.stdout and _TOKEN not in (r.stdout + r.stderr),
               f"bus --target 配置读取/单席 agent 推导失败：rc={r.returncode} {r.stderr[-400:]}")
        sent_agents = [q["json"]["params"].get("arguments", {}).get("agent") for q in srv.requests
                       if q["json"] and q["json"].get("params", {}).get("name") == "bus_brief"]
        expect(sent_agents[-1] == _AGENT, f"单席 seat@ns 未自动转 <ns>/<seat>：{sent_agents[-3:]}")

        # 0 席配置未传 --agent → exit 2
        cfg_p.write_text(json.dumps({"version": 1, "url": srv.base_url, "token": _TOKEN,
                                    "machine": "m-b66", "seats": {}}), encoding="utf-8")
        r0 = _run_agent(["bus", "brief", "--target", "zcode", "--json"], home, timeout=15)
        expect(r0.returncode == 2, f"0 席未传 --agent 应 exit 2，实得 {r0.returncode}：{r0.stderr[:200]}")

        # 错误路径 token 递归脱敏
        leak_token = True
        rl = _run_agent(["bus", "doctor", "--url", srv.base_url, "--token-stdin", "--agent", _AGENT, "--json"],
                        home, input_text=_TOKEN + "\n")
        expect(rl.returncode != 0 and _TOKEN not in (rl.stdout + rl.stderr) and _TOKEN[:32] not in (rl.stdout + rl.stderr),
               f"错误路径泄露 token 明文：rc={rl.returncode} out={rl.stdout[-200:]!r} err={rl.stderr[-200:]!r}")
    expect(_no_inbox_db(home), "agentc bus 产生了本地 inbox.db")


# ─────────────────── V-4-1 / V-4-2 wake wait SSE 仿真服务端 ───────────────────

class _WakeSim:
    """按真实 webui_wake 契约模拟租约 TTL/续租、SSE 帧与 ack/offline 审计。"""

    def __init__(self, *, ttl_s: float = 30.0, hb_s: float = 20.0, delay_s: float = 0.0,
                 conflict: bool = False, events: list[dict] | None = None):
        self.ttl_s, self.hb_s, self.delay_s = ttl_s, hb_s, delay_s
        self.conflict = conflict
        self.events = events if events is not None else []
        self.state = "none"
        self.lease_id = ""
        self.known_lids: set[str] = set()
        self.exp_at = 0.0
        self.last_renew_mono: list[float] = []
        self.renew_bodies: list[dict] = []
        self.expired_without_renew = False
        self.expired_push_attempted = False
        self.trace: list[tuple[str, dict]] = []
        self.lock = threading.RLock()

    def _exp_check_locked(self) -> bool:
        with self.lock:
            if self.state == "active" and time.monotonic() > self.exp_at:
                self.state = "expired"
                self.expired_without_renew = True
                return False
            return self.state == "active"

    def __call__(self, h, rec):
        path = rec["path"].split("?", 1)[0]
        obj = rec["json"] or {}
        with self.lock:
            self.trace.append((path, obj))
        if rec["method"] == "POST" and path.endswith("/lease"):
            force = obj.get("force") is True
            lid = str(obj.get("lease_id") or "")
            with self.lock:
                self._exp_check_locked()
                if self.conflict and not force:
                    code, body = 409, {"ok": False, "error": {
                        "code": "lease_conflict", "message": "seat held", "hint": "held by plugin"}}
                else:
                    if lid and lid in self.known_lids:
                        self.last_renew_mono.append(time.monotonic())
                        self.renew_bodies.append(obj)
                    else:
                        self.lease_id = lid or ("ab" * 16)
                        self.known_lids.add(self.lease_id)
                    self.state = "active"
                    self.exp_at = time.monotonic() + float(self.ttl_s)
                    code, body = 200, {
                        "ok": True, "v": 1, "lease_id": self.lease_id,
                        "holder": "cloud-" + self.lease_id[:8], "machine": "m",
                        "ttl_s": self.ttl_s, "heartbeat_s": self.hb_s, "epoch": "0badf00d",
                        "last_event_id": "0badf00d-1", "seats": [{"ns": _NS, "id": _SEAT, "state": "active"}],
                        "warnings": [], "caps": ["ack", "group"]}
            _json_resp(h, code, body)
            return
        if path.endswith("/stream"):
            if not self._exp_check_locked():
                _json_resp(h, 404, {"ok": False, "error": {"code": "unknown_lease", "message": "gone"}})
                return
            h.send_response(200)
            h.send_header("Content-Type", "text/event-stream; charset=utf-8")
            h.send_header("Cache-Control", "no-store")
            h.send_header("Connection", "close")
            h.end_headers()
            h.close_connection = True
            try:
                _sse_write(h, "ready", {"v": 1, "epoch": "0badf00d", "lease_id": self.lease_id,
                                       "resync_required": False, "seats": [{"ns": _NS, "id": _SEAT, "state": "active"}]})
                deadline = time.monotonic() + self.delay_s
                while time.monotonic() < deadline:
                    if not self._exp_check_locked():
                        self.expired_push_attempted = True
                        return
                    h.wfile.write(b": ping\n\n")
                    h.wfile.flush()
                    time.sleep(min(0.2, max(0.01, deadline - time.monotonic())))
                for i, ev in enumerate(self.events):
                    self._exp_check_locked()
                    data = dict(ev)
                    data.setdefault("v", 1)
                    data.setdefault("event_id", f"0badf00d-{i + 2}")
                    data.setdefault("ns", _NS)
                    data.setdefault("seat", _SEAT)
                    kind = data.get("kind", "message")
                    _sse_write(h, kind, data)
                end = time.monotonic() + 30
                while time.monotonic() < end:
                    self._exp_check_locked()
                    h.wfile.write(b": ping\n\n")
                    h.wfile.flush()
                    time.sleep(0.2)
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            return
        if path.endswith("/backlog"):
            _json_resp(h, 200, {"ok": True, "v": 1, "epoch": "0badf00d", "last_event_id": "0badf00d-1",
                                "items": [], "has_more": False, "next_cursor": None})
            return
        if path.endswith("/ack"):
            if not self._exp_check_locked():
                _json_resp(h, 404, {"ok": False, "error": {"code": "unknown_lease", "message": "expired"}})
                return
            _json_resp(h, 200, {"ok": True, "v": 1, "acked": True})
            return
        if path.endswith("/offline"):
            with self.lock:
                self.state = "offline"
            _json_resp(h, 200, {"ok": True, "v": 1, "released": [_SEAT_AT]})
            return
        _json_resp(h, 404, {"ok": False, "error": {"code": "not_found", "message": path}})

    def audit(self, mode: str) -> dict:
        acks = [(t, b) for t, b in self.trace if t.endswith("/ack")]
        offs = [t for t, _ in self.trace if t.endswith("/offline")]
        paths_seq = [t for t, _ in self.trace if t.endswith(("/ack", "/offline"))]
        return {"acks": [b for _, b in acks], "offline_count": len(offs), "tail": paths_seq,
                "expired_without_renew": self.expired_without_renew}


def _check_wake_audit(aud: dict, *, ack_count: int, require_queued: bool = True) -> None:
    expect(len(aud["acks"]) == ack_count, f"ack 次数应 {ack_count} 实得 {len(aud['acks'])}：{aud}")
    for a in aud["acks"]:
        expect(a.get("seat") == _SEAT_AT and a.get("kind") == "message",
               f"ack seat/kind 契约不符（须 id@ns 且仅私信）：{a}")
        expect(re.fullmatch(r"[0-9a-f]{32}", str(a.get("msg_id") or "")) is not None,
               f"ack msg_id 须完整 32 位 hex：{a.get('msg_id')}")
        if require_queued:
            expect(a.get("delivery") == "queued",
                   f"ack delivery 必须 queued 确保 mcp_read 零新增，实得 {a.get('delivery')}")
    expect(aud["offline_count"] >= 1, "退出未调用 offline 释放 lease")
    expect(not aud["tail"] or aud["tail"][-1].endswith("/offline"), f"offline 之后仍发 ack：{aud['tail']}")


def _run_wake_wait(home: Path, port: int, extra: list[str], timeout: float = 30):
    return _run_agent(["wake", "wait", "--url", f"http://127.0.0.1:{port}",
                       "--token-stdin", "--seat", _AGENT, *extra],
                      home, input_text=_TOKEN + "\n", timeout=timeout)


def _check_wake_wait(env: Env) -> None:
    home = env.tmp / f"b66-ww-home-{os.getpid()}"
    mid1, mid2 = "11" * 16, "22" * 16
    long_raw = "RAWBODY_LEAK_ME_" * 2500
    p1 = f"[12:00] bob (私聊) #11a1 超长指针 bus_query msg_id={mid1}"
    p2 = f"[12:01] bob (群聊) #22b2 群指针 msg_id={mid2}"

    # 1) 正向闭环：只输出 prompt、queued ack、先 ack 后 offline、rc=0（单事件推送防批次竞态）
    evs = [{"kind": "message", "msg_id": mid1, "from": "bob", "prompt": p1, "body": long_raw}]
    sim = _WakeSim(events=evs)
    with _MockHttp(sim) as srv:
        r = _run_wake_wait(home, srv.port, ["--timeout", "15"])
    aud = sim.audit("ok")
    expect(r.returncode == 0, f"wake wait 收信应 exit 0，实得 {r.returncode}：{r.stderr[-400:]}")
    expect(p1 in r.stdout and "RAWBODY_LEAK_ME_" not in r.stdout,
           f"wake wait 未仅输出 prompt 或泄露 35k body：{r.stdout[:400]!r}")
    _check_wake_audit(aud, ack_count=1)
    expect(all(b.get("force") is not True for t, b in sim.trace if t.endswith("/lease")),
           "wake wait 默认不应携带 force=true 踢常驻插件")

    # 1b) 群消息事件：输出 prompt、跳过 ack（无群 ack）、offline 释放、rc=0
    simg = _WakeSim(events=[{"kind": "group_message", "msg_id": mid2, "from": "bob", "room": "default",
                             "prompt": p2, "body": "群原始长文不应出现"}])
    with _MockHttp(simg) as srv:
        rg = _run_wake_wait(home, srv.port, ["--timeout", "15"])
    expect(rg.returncode == 0 and p2 in rg.stdout and "群原始长文不应出现" not in rg.stdout,
           f"wake wait 群消息事件处理不符：rc={rg.returncode} out={rg.stdout[:300]!r}")
    _check_wake_audit(simg.audit("g"), ack_count=0)

    # --json 结构
    simj = _WakeSim(events=evs)
    with _MockHttp(simj) as srv:
        rj = _run_wake_wait(home, srv.port, ["--timeout", "15", "--json"])
    obj = json.loads(rj.stdout.strip())
    expect(rj.returncode == 0 and obj.get("ok") is True and obj.get("timed_out") is False
           and len(obj.get("events") or []) == 1 and obj["events"][0].get("prompt") == p1
           and "body" not in obj["events"][0] and obj["events"][0].get("msg_id") == mid1,
           f"wake wait --json 输出结构不符：{rj.stdout[:300]}")

    # 2) 短 TTL 续租：ttl=2.0s、hb=1.5s，3.4s 后才推事件；不续租必过期导致失败
    sim2 = _WakeSim(ttl_s=2.0, hb_s=1.5, delay_s=3.4, events=evs[:1])
    with _MockHttp(sim2) as srv:
        r2 = _run_wake_wait(home, srv.port, ["--timeout", "20"])
    expect(r2.returncode == 0, f"短 TTL 续租场景未收信成功：rc={r2.returncode} err={r2.stderr[-400:]}")
    expect(len(sim2.last_renew_mono) >= 1 and not sim2.expired_without_renew and not sim2.expired_push_attempted,
           f"短 TTL 期间未发生有效续租（renews={len(sim2.last_renew_mono)}, expired={sim2.expired_without_renew}）")
    _check_wake_audit(sim2.audit("ok"), ack_count=1)

    # 3) 409 冲突不静默 force 踢人 → exit 5
    sim3 = _WakeSim(conflict=True)
    with _MockHttp(sim3) as srv:
        r3 = _run_wake_wait(home, srv.port, ["--timeout", "8"])
    expect(r3.returncode == 5, f"409 lease_conflict 应 exit 5，实得 {r3.returncode}：{r3.stderr[-300:]}")
    expect(all(b.get("force") is not True for t, b in sim3.trace if t.endswith("/lease")),
           "409 冲突时客户端擅自传 force=true 踢人")
    expect(_TOKEN not in (r3.stdout + r3.stderr), "409 输出泄露 token")

    # 4) 超时 → exit 124 + offline + --json timed_out
    sim4 = _WakeSim()
    with _MockHttp(sim4) as srv:
        r4 = _run_wake_wait(home, srv.port, ["--timeout", "1", "--json"], timeout=20)
    expect(r4.returncode == 124, f"超时无事件应 exit 124，实得 {r4.returncode}：{r4.stdout[-200:]}")
    o4 = json.loads(r4.stdout.strip())
    expect(o4.get("timed_out") is True and o4.get("events") == [], f"超时 JSON 不符：{o4}")
    expect(sim4.audit("t")["offline_count"] == 1, "超时退出未调 offline")

    # 5) --no-ack 跳过 ack 仍释放 lease
    sim5 = _WakeSim(events=evs)
    with _MockHttp(sim5) as srv:
        r5 = _run_wake_wait(home, srv.port, ["--timeout", "15", "--no-ack"])
    expect(r5.returncode == 0 and sim5.audit("n")["acks"] == [] and sim5.audit("n")["offline_count"] == 1,
           f"--no-ack 行为不符：rc={r5.returncode} aud={sim5.audit('n')}")
    expect(_no_inbox_db(home), "wake wait 产生了本地 inbox.db")


# ─────────────────── 格内自包含判据红锚自检（必红/必绿对照） ───────────────────

def _self_red_anchors() -> None:
    mid = "a1" * 16
    good_p = f'[12:00] bob (私聊) #{mid[:8]} 超长指针 bus_query(scope="messages", msg_id="{mid}")'
    _assert_private_pointer(good_p, mid, "正文段")
    bad_cases = [
        ("含截断尾标", good_p + "\n…（正文截断）"),
        ("含正文切片", good_p + "甲" * 40),
        ("超 512 单元", good_p + "字" * 520),
        ("缺 msg_id", "bus_query(scope=\"messages\")"),
    ]
    for name, bad in bad_cases:
        try:
            _assert_private_pointer(bad, mid, "甲" * 32)
        except CaseError:
            pass
        else:
            raise CaseError(f"红锚组A（指针判据变异）未翻红：{name} 被误判为合法指针")

    base_trace = [
        ("/mcp/wake/lease", {"lease_id": "1" * 32}),
        ("/mcp/wake/ack", {"seat": _SEAT_AT, "kind": "message", "msg_id": "1" * 32, "delivery": "queued"}),
        ("/mcp/wake/offline", {"lease_id": "1" * 32}),
    ]

    class _T(_WakeSim):
        def __init__(self, trace):
            super().__init__()
            self.trace = trace

    good_aud = _T(list(base_trace)).audit("g")
    _check_wake_audit(good_aud, ack_count=1)
    t_direct = list(base_trace)
    t_direct[1] = ("/mcp/wake/ack", dict(t_direct[1][1], delivery="direct"))
    t_no_off = list(base_trace[:2])
    t_bad_mid = list(base_trace)
    t_bad_mid[1] = ("/mcp/wake/ack", dict(t_bad_mid[1][1], msg_id="1" * 8))
    for name, tr in (("direct ack 误标读", t_direct), ("漏调 offline 租约残留", t_no_off),
                     ("8 位短 msg_id ack", t_bad_mid)):
        try:
            _check_wake_audit(_T(tr).audit("r"), ack_count=1)
        except CaseError:
            pass
        else:
            raise CaseError(f"红锚组B（wake 审计判据变异）未翻红：{name} 被误判为合法")


def case_b66_v21_ux_pointer_and_cli(env: Env) -> None:
    _self_red_anchors()
    print("      · [红锚自检] 组A（截断尾标/正文切片/>512/缺 msg_id 4 变异全红、正例绿）"
          "与组B（direct ack/漏 offline/短 msg_id 3 变异全红、正例绿）通过")
    _check_events_index(env)
    print("      · [V-1-2] events(ns,id) 新建/旧 v2 重开/--migrate 两次幂等 + user_version=3 + EXPLAIN 全绿")
    _check_pointer_and_group_query(env)
    print("      · [V-2-1/V-2-3] 私信/群/emoji 指针 ≤512 无切片 + 指引调通读回原文 + group msg_id 单查全绿")
    _check_cli_retire(env)
    print("      · [V-3-1] 10 子命令精确集 + 6 旧令（含前置 -c）exit 2 + 迁移提示不触 1883 全绿")
    _check_bus_proxy(env)
    print("      · [V-3-2] bus 薄 /mcp 代理无 Origin/URL 归一/单席推导/token 脱敏/零 inbox.db 全绿")
    _check_wake_wait(env)
    print("      · [V-4-1/V-4-2] wake wait 闭环/queued ack/短 TTL 续租/409→5/超时 124/--no-ack 全绿")
    print("[b66-v21-ux-pointer-and-cli] 批66 综合验收全绿")


run = case_b66_v21_ux_pointer_and_cli

if __name__ == "__main__":
    _env = Env(int(os.environ.get("B66_PORT", "18967")), sys.executable)
    try:
        case_b66_v21_ux_pointer_and_cli(_env)
        print("[b66-v21-ux-pointer-and-cli] PASS")
    finally:
        _env.cleanup()
