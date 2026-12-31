"""b49-astrbot-cloud-wake：AstrBot 2.1.0 云端 /mcp/wake/* 客户端 + mode 互斥
（批49 T3 / V-3-1..V-3-3 / 批51 T3 D-3=A 墓碑自愈与竞态压力）。
纯 Python stdlib asyncio stub 云端（chunked SSE / TLS / lease / backlog / ack / offline）
+ 真实 `cloud_wake.py` / `main.py` / `adapter.py`，覆盖完整生命周期、自签 CA 正/错/
主机名、3xx 不跟随、冷启动 backlog、reload 同 PID 复用/墓碑换新租、409 fail-closed、
503 零 ack、mode 互斥、token 脱敏、持久 lease PID 防双活、在途 lease+stop 压力；
含 7 条真红变异。
"""
from __future__ import annotations
import ast, textwrap
import os
import shutil
import subprocess
import sys
from pathlib import Path
_HERE = Path(__file__).resolve()
_SAVED_PATH = list(sys.path)
if str(_HERE.parents[3]) not in sys.path:
    sys.path.insert(0, str(_HERE.parents[3]))
from matrix.core import expect  # noqa: E402
from matrix.env import Env  # noqa: E402
from matrix.paths import REPO_ROOT  # noqa: E402
from matrix.tiers import skip_mutations  # noqa: E402
sys.path[:] = _SAVED_PATH
_PLUGIN = REPO_ROOT / "code" / "hooks" / "astrbot" / "plugin"
_PROBE = r'''import asyncio, importlib.util, json, os, re, ssl, subprocess, sys, time
from pathlib import Path
from types import SimpleNamespace
_SAVED_PATH = list(sys.path)
_SAVED_MODS = dict(sys.modules)

REPO, PLUGIN_DIR, STUB, HOME = map(Path, sys.argv[1:5])
sys.dont_write_bytecode = True
STUB.mkdir(parents=True, exist_ok=True)
sys.path.insert(0, str(STUB))
sys.path.insert(0, str(REPO / "code"))
sys.path.insert(0, str(REPO / "tests"))
from matrix.cases.hooks.b49_stub_hub import (
    BRIDGE_TOKEN, Enq, FAST, Hub, NS, SEAT, SEAT2, TOKEN, UMO, UMO_G,
    ev_msg, make_client, run_d3a_checks, run_inflight_stop_stress,
    run_lease_offline_404_checks, wait_for, write_cfg,
)

def check(cond, msg):
    if not cond:
        raise AssertionError(msg)
_mv = re.search(r"^\s*version\s*:\s*[^\s#]+", (PLUGIN_DIR / "metadata.yaml").read_text(encoding="utf-8"), re.M)
check(_mv is not None, "metadata.yaml 缺 version 字段")
_META_VER = _mv.group(0).split(":", 1)[1].strip().strip(chr(39) + chr(34))
try:
    from matrix.test_isolation import env_patch
except ImportError:
    import contextlib
    @contextlib.contextmanager
    def env_patch(**updates):
        old = {k: os.environ.get(k) for k in updates}
        try:
            for k, v in updates.items():
                if v is None: os.environ.pop(k, None)
                else: os.environ[k] = str(v)
            yield
        finally:
            for k, v in old.items():
                if v is None: os.environ.pop(k, None)
                else: os.environ[k] = v

def make_stub():
    files = {
        "astrbot/__init__.py": "",
        "astrbot/api/__init__.py": "",
        "astrbot/api/event/__init__.py": "",
        "astrbot/api/event/filter.py": "class EventMessageType:\n    ALL='ALL'\ndef event_message_type(_t):\n    return lambda fn: fn\n",
        "astrbot/api/star.py": """from types import SimpleNamespace
class Star:
    def __init__(self, context): self.context = context
class StarTools:
    _context = object()
    calls = []
    event_error = None
    @classmethod
    async def create_message(cls, **kwargs):
        cls.calls.append(("message", kwargs)); return SimpleNamespace(**kwargs)
    @classmethod
    async def create_event(cls, abm, platform="aiocqhttp", is_wake=True):
        cls.calls.append(("event", {"abm": abm, "platform": platform, "is_wake": is_wake}))
        if cls.event_error is not None: raise cls.event_error
        return None
""",
        "astrbot/api/platform.py": "class MessageMember:\n    def __init__(self, user_id, nickname=None):\n        self.user_id=user_id; self.nickname=nickname\n",
        "astrbot/api/message_components.py": "class At:\n    def __init__(self, qq=None, **kw): self.qq=qq\nclass Plain:\n    def __init__(self, text='', **kw): self.text=text\n",
        "astrbot/core/__init__.py": "",
        "astrbot/core/computer/__init__.py": "",
        "astrbot/core/computer/booters/__init__.py": "",
        "astrbot/core/computer/booters/local.py": "class LocalShellComponent:\n    async def exec_managed(self, command, **kw): return {'ok': True}\n",
    }
    for rel, text in files.items():
        p = STUB / rel; p.parent.mkdir(parents=True, exist_ok=True); p.write_text(text, encoding="utf-8")
    importlib.invalidate_caches()

def load_mod(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec); sys.modules[name] = mod
    spec.loader.exec_module(mod); return mod

async def _scenario_body():
    make_stub()
    cw = load_mod(PLUGIN_DIR / "cloud_wake.py", "b49_cw"); H = cw._h
    check(cw._hp is H._HELPERS and sys.modules.get("astrbot_cloud_wake_helpers") is H._HELPERS
          and cw._hp._LineReader is H._LineReader, "helpers 被重复加载为双实例")
    home = HOME / "h"; home.mkdir(parents=True, exist_ok=True)
    # ── 1) 配置/持久化/PID 防双活 ─────────────────────────────
    check(H.load_cloud_config(home / "missing.json", {})["ok"] is True, "缺配置应 off（无错误）")
    check(H.load_cloud_config(home / "missing.json", {})["mode"] == "off", "缺配置默认 off")
    bad = home / "bad.json"
    bad.write_text(json.dumps({"mode": "cloud", "url": "https://u:p@h/x", "token": TOKEN,
                               "seats": {SEAT: {"umo": UMO, "cid": "c1"}}}), encoding="utf-8")
    check(H.load_cloud_config(bad, {})["error"] == "config_bad_url", "URL userinfo 必须拒")
    bad.write_text(json.dumps({"mode": "cloud", "url": "http://127.0.0.1:1", "token": "zz",
                               "seats": {SEAT: {"umo": UMO, "cid": "c1"}}}), encoding="utf-8")
    check(H.load_cloud_config(bad, {})["error"] == "config_bad_token", "坏 token 必拒")
    bad.write_text(json.dumps({"mode": "cloud", "url": "http://127.0.0.1:1", "token": TOKEN,
                               "seats": {SEAT: {"umo": UMO, "cid": ""}}}), encoding="utf-8")
    check(H.load_cloud_config(bad, {})["error"] == "config_seat_cid_required", "strict 缺 cid 必拒")
    env_cfg = {"ASTRBOT_WAKE_MODE": "cloud", "ASTRBOT_WAKE_URL": "http://127.0.0.1:9",
               "ASTRBOT_WAKE_TOKEN": TOKEN}
    lc = H.load_cloud_config(home / "missing.json", env_cfg)
    check(lc["ok"] is False and lc["mode"] == "cloud", "env 覆盖 mode=cloud 且缺 seats 应报错不回落")
    cfg_ok = home / "cfgok.json"
    cfg_ok.write_text(json.dumps({"mode": "cloud", "url": "http://127.0.0.1:1", "token": TOKEN,
                                  "seats": {SEAT: {"umo": UMO, "cid": "c1"}}}), encoding="utf-8")
    check(H.resolve_mode(cfg_ok, {}) == "cloud", "resolve_mode cloud")
    check(H.resolve_mode(home / "missing.json", {}) == "off", "resolve_mode default off")
    corrupt = home / "corrupt.json"; corrupt.write_text("{bad", encoding="utf-8")
    check(H.resolve_mode(corrupt, {}) == "off", "坏 JSON 配置必须 fail-closed off")
    badc = H.load_cloud_config(corrupt, {})
    check(badc["ok"] is False and badc["error"] == "config_bad_json" and badc["mode"] == "off", f"坏配置应 off 错误：{badc}")
    rec = {"v": 1, "lease_id": "a" * 32, "url": "http://x", "token_id": H.token_id(TOKEN),
           "pid": os.getpid(), "updated_at": "t"}
    lf = home / "astrbot-wake-lease.json"
    H.atomic_write_json(lf, rec)
    if os.name != "nt":
        check((lf.stat().st_mode & 0o777) == 0o600, "lease 文件应 0600")
    c0 = make_client(cw, home, Enq(), []); c0.config = {"url": "http://x", "token": TOKEN, "seats": {SEAT: {"umo": UMO, "cid": "c1"}}}
    c0.lease_path = lf
    check(c0.load_persisted_lease_id() == "a" * 32, "同 pid 应复用持久 lease")
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        H.atomic_write_json(lf, {**rec, "pid": child.pid})
        check(c0.load_persisted_lease_id() is None, "异 pid 存活不得复用")
    finally:
        child.kill(); child.wait(timeout=5)
    check(c0.load_persisted_lease_id() == "a" * 32, "异 pid 已死应可复用")
    H.atomic_write_json(lf, {**rec, "url": "http://other"})
    check(c0.load_persisted_lease_id() is None and not lf.exists(), "url 变更应清 lease")
    H.atomic_write_json(lf, rec)
    check(H.clear_lease_record(lf, "b" * 32) is False and lf.exists(), "expected 不匹配不得删")
    check(H.clear_lease_record(lf, "a" * 32) is True and not lf.exists(), "expected 匹配应删")
    check(H.advance_last_event_id("e1-9", "e1-3") == "e1-9", "同 epoch 旧 seq 不得回退")
    check(H.advance_last_event_id("e1-9", "e1-10") == "e1-10", "同 epoch 新 seq 应推进")
    check(H.advance_last_event_id("e1-9", "e2-1") == "e2-1" and H.advance_last_event_id(None, "e1-1") == "e1-1",
          "换 epoch / 空值应接受新快照")
    await c0.stop(notify_offline=False)
    # ── 2) 传输/SSE/TLS/3xx/脱敏 ──────────────────────────────
    hub = Hub(); port = await hub.start(); base = f"http://127.0.0.1:{port}"
    # 3xx 不得跟随
    hub.redirect_lease = True
    r302 = await cw.http_json(base + "/mcp/wake/lease", method="POST",
                              headers={"Authorization": f"Bearer {TOKEN}"}, body={"v": 1, "seats": [SEAT]})
    check(r302["status"] == 302 and hub.redirect_hits == 0, f"3xx 不得跟随：{r302} hits={hub.redirect_hits}")
    hub.redirect_lease = False
    # 自签 CA 正/错/主机名（tests/fixtures/tls）
    tlsdir = REPO / "tests" / "fixtures" / "tls"
    def tls_ctx(cert, key):
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.load_cert_chain(str(cert), str(key)); return ctx
    thub = Hub(); tport = await thub.start(tls=tls_ctx(tlsdir / "srv.crt", tlsdir / "srv.key"))
    tbase = f"https://127.0.0.1:{tport}"; ok_cfg = {"url": tbase, "ca_cert": str(tlsdir / "ca.crt")}
    r_tls = await cw.http_json(tbase + "/mcp/wake/lease", method="POST",
        headers={"Authorization": f"Bearer {TOKEN}"}, body={"v": 1, "seats": [SEAT]},
        ssl_ctx=H.build_ssl_context(ok_cfg))
    check(r_tls["status"] == 200, f"自签 CA 应通过：{r_tls}")
    r_wrong = await cw.http_json(tbase + "/mcp/wake/lease", method="POST",
        headers={"Authorization": f"Bearer {TOKEN}"}, body={"v": 1, "seats": [SEAT]},
        ssl_ctx=H.build_ssl_context({"url": tbase, "ca_cert": str(tlsdir / "wrong-ca.crt")}))
    check(r_wrong["status"] == 0 and str(r_wrong["error"]).startswith("tls_"), f"错 CA 必拒：{r_wrong}")
    r_noca = await cw.http_json(tbase + "/mcp/wake/lease", method="POST",
        headers={"Authorization": f"Bearer {TOKEN}"}, body={"v": 1, "seats": [SEAT]},
        ssl_ctx=H.build_ssl_context({"url": tbase}))
    check(r_noca["status"] == 0 and str(r_noca["error"]).startswith("tls_"), f"未配 CA 必拒：{r_noca}")
    hhub = Hub(); hport = await hhub.start(tls=tls_ctx(tlsdir / "srv-hostonly.crt", tlsdir / "srv-hostonly.key"))
    r_host = await cw.http_json(f"https://127.0.0.1:{hport}/mcp/wake/lease", method="POST",
        headers={"Authorization": f"Bearer {TOKEN}"}, body={"v": 1, "seats": [SEAT]},
        ssl_ctx=H.build_ssl_context({"url": f"https://127.0.0.1:{hport}", "ca_cert": str(tlsdir / "ca.crt")}))
    check(r_host["status"] == 0 and str(r_host["error"]).startswith("tls_"), f"主机名不匹配必拒：{r_host}")
    await thub.close(); await hhub.close()
    # 冷启动 backlog + chunked SSE + 入队/ack
    chome = home / "cold"; write_cfg(chome, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
    enq = Enq(); logs = []
    hub.backlog_items = [ev_msg(SEAT, "b" * 32, "cold-start-item")]
    cl = make_client(cw, chome, enq, logs); cl.start()
    await wait_for(lambda: cl.state == "connected" and cl.lease and cl.lease.get("lease_id"), label="cold connect")
    await wait_for(lambda: len(hub.backlog_calls) >= 1 and len(enq.calls) >= 1, label="cold backlog")
    check(hub.backlog_calls[0]["lease_id"] == cl.lease["lease_id"], "冷启动 backlog 必带 lease_id")
    await wait_for(lambda: any(a["msg_id"] == "b" * 32 for a in hub.acks), label="cold ack")
    lid = cl.lease["lease_id"]; m1 = "1" * 32
    await hub.push_event("message", ev_msg(SEAT, m1, "hello"), lease_id=lid)
    await wait_for(lambda: any(a["msg_id"] == m1 for a in hub.acks), label="live ack")
    ack = next(a for a in hub.acks if a["msg_id"] == m1)
    check(ack["delivery"] == "direct" and ack["seat"] == SEAT and ack["kind"] == "message", f"ack 字段错：{ack}")
    # token 脱敏（client.log_line / status last_error）
    cl.log_line(f"debug token={TOKEN} bridge={BRIDGE_TOKEN}")
    cl.set_error(f"boom {TOKEN} {BRIDGE_TOKEN}")
    check(TOKEN not in "\n".join(logs) and BRIDGE_TOKEN not in "\n".join(logs), "日志未脱敏双 token")
    check(TOKEN not in json.dumps(cl.status(), ensure_ascii=False), "status 泄漏 token")
    cl.log_line(f"debug token={TOKEN} bridge={BRIDGE_TOKEN}")
    newer = f"{hub.epoch}-9"; cl.lease["last_event_id"] = newer
    hub.backlog_eid_override = f"{hub.epoch}-2"
    await cl._sync_backlog()
    check(cl.lease["last_event_id"] == newer, "乱序 backlog 快照不得回退 last_event_id")
    hub.backlog_eid_override = None
    # 批59 T3：续租失败不刷新 last_renew_at；200 非 JSON 安全失败不杀主循环
    before_renew = cl.lease["last_renew_at"]; hub.lease_error_once = (500, {"ok": False, "error": "server_error"})
    ok_renew = await cl._renew_lease()
    check(ok_renew is False and cl.lease and cl.lease["last_renew_at"] == before_renew,
          "续租失败不得刷新 last_renew_at")
    orig_lease_request = cl.lease_request
    async def _bad_json_lease(*args, **kwargs):
        return {"status": 200, "json": None, "text": "not-json", "error": None}
    cl.lease_request = _bad_json_lease
    try:
        ok_bad = await cl._renew_lease()
        check(ok_bad is False and cl.lease is not None, "200 非 JSON 应安全失败且不杀主循环")
    finally:
        cl.lease_request = orig_lease_request
    before_ok = cl.lease["last_renew_at"]
    await asyncio.sleep(0.02)
    ok_ok = await cl._renew_lease()
    check(ok_ok is True and cl.lease["last_renew_at"] > before_ok, "成功续租必须刷新 last_renew_at")
    await cl.stop(); await wait_for(lambda: len(hub.offlines) >= 1, label="offline")
    check(lid not in hub.leases, "offline 应释放 lease")
    hub.backlog_items = []
    # 403 lease_forbidden 清持久 lease
    fhome = home / "forbid"; write_cfg(fhome, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
    flf = fhome / "astrbot-wake-lease.json"
    H.atomic_write_json(flf, {"v": 1, "lease_id": "c" * 32, "url": base,
                              "token_id": H.token_id(TOKEN), "pid": os.getpid(), "updated_at": "t"})
    hub.forbid_lease = True
    fc = make_client(cw, fhome, Enq(), []); fc.start()
    await wait_for(lambda: not flf.exists() and fc.lease is None, label="forbid clear")
    hub.forbid_lease = False
    await fc.stop()
    # 409 conversation_switched fail-closed + 503 零 ack + duplicate 补 ack（direct client）
    shome = home / "state"; write_cfg(shome, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
    senq = Enq(); slog = []
    sc = make_client(cw, shome, senq, slog); sc.start()
    await wait_for(lambda: sc.state == "connected" and sc.lease, label="state connect")
    senq.behavior = lambda seat, p: (409, {"ok": False, "code": "conversation_switched",
                                          "expected_cid": "cid-1", "current_cid": "cid-2"})
    m409 = "4" * 32
    await hub.push_event("message", ev_msg(SEAT, m409, "409msg"), lease_id=sc.lease["lease_id"])
    await wait_for(lambda: sc.seats_state.get(SEAT) == "conversation_switched", label="409 state")
    check(m409 not in sc.recent_msg_ids, "409 后 recent_msg_ids 未移除 m409")
    calls_409 = len(senq.calls)
    await asyncio.sleep(0.1)
    check(len(senq.calls) == calls_409, f"conversation_switched 不得无限重试：{calls_409}->{len(senq.calls)}")
    check(not any(a["msg_id"] == m409 for a in hub.acks), "409 不得提前 ack")
    check("sess1" not in (sc.last_error or "") and "sess1" not in "\n".join(slog), "日志须掩码 umo")
    # 409 后立刻补拉 backlog 原 m409，不得因 recent_msg_ids 跳过
    senq.behavior = None; hub.backlog_items = [ev_msg(SEAT, m409, "409msg")]
    await sc._sync_backlog()
    await wait_for(lambda: any(a["msg_id"] == m409 for a in hub.acks), label="409 backlog 立即补拉")
    hub.backlog_items = []; senq.behavior = lambda seat, p: (503, {"ok": False, "code": "unavailable", "message": "platform offline"})
    m503 = "5" * 32
    await hub.push_event("message", ev_msg(SEAT, m503, "503msg"), lease_id=sc.lease["lease_id"])
    await asyncio.sleep(0.15)
    check(not any(a["msg_id"] == m503 for a in hub.acks), "503 不得提前 ack")
    senq.behavior = None
    await wait_for(lambda: any(a["msg_id"] == m503 for a in hub.acks), label="503 recover ack")
    await sc.stop()
    # 冲突探针：部分冲突必带活跃席 + 无 force；401 停探
    phome = home / "probe"; write_cfg(phome, base, {SEAT: {"umo": UMO, "cid": "cid-1"},
                                                   SEAT2: {"umo": UMO, "cid": "cid-1"}})
    pc = make_client(cw, phome, Enq(), []); pc.start()
    await wait_for(lambda: pc.state == "connected" and pc.lease, label="probe connect")
    hub.conflict_seats.add(SEAT2)
    await hub.push_lease_lost("holder_overwritten", seat=SEAT2, lease_id=pc.lease["lease_id"], close=False)
    await wait_for(lambda: pc.seats_state.get(SEAT2) == "conflict", label="probe conflict")
    before_req = len(hub.lease_requests)
    await wait_for(lambda: len(hub.lease_requests) > before_req, label="probe request")
    await asyncio.sleep(0.1)
    probes = [r for r in hub.lease_requests[before_req:] if SEAT2 in (r.get("seats") or [])]
    check(probes and all(r.get("force") is not True for r in probes), f"探针不得 force：{probes}")
    check(any(SEAT in (r.get("seats") or []) for r in probes), "部分探针必带活跃席")
    hub.conflict_seats.clear()
    await wait_for(lambda: pc.seats_state.get(SEAT2) == "active", label="probe recover")
    # 401 停探
    hub.conflict_seats.add(SEAT2)
    await hub.push_lease_lost("holder_overwritten", seat=SEAT2, lease_id=pc.lease["lease_id"], close=False)
    await wait_for(lambda: pc.seats_state.get(SEAT2) == "conflict", label="probe conflict2")
    hub.force_401 = True
    await wait_for(lambda: pc.state == "auth_error", label="probe 401")
    n401 = len(hub.lease_requests)
    await asyncio.sleep(0.16)
    check(len(hub.lease_requests) == n401, "401 后必须停探")
    hub.force_401 = False; hub.conflict_seats.clear()
    await pc.stop()
    # 全冲突初始 409 → 探针恢复
    fchome = home / "fullconf"; write_cfg(fchome, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
    hub.conflict_seats.add(SEAT)
    fc2 = make_client(cw, fchome, Enq(), []); fc2.start()
    await wait_for(lambda: fc2.seats_state.get(SEAT) == "conflict", label="full conflict")
    nf = len(hub.lease_requests)
    await wait_for(lambda: len(hub.lease_requests) > nf, label="full probe")
    check(all(r.get("force") is not True for r in hub.lease_requests), "全冲突探针不得 force")
    hub.conflict_seats.clear()
    await wait_for(lambda: fc2.state == "connected" and fc2.seats_state.get(SEAT) == "active", label="full recover")
    await fc2.stop()
    # 404 unknown_lease 后清 lastEventId + backlog 补洞
    uhome = home / "unknown"; write_cfg(uhome, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
    hub.stream_status_once = 404
    uc = make_client(cw, uhome, Enq(), []); uc.start()
    await wait_for(lambda: uc.state == "connected" and uc.lease, label="404 recover")
    check(len(hub.backlog_calls) >= 1, "404 重连后应补 backlog")
    await uc.stop()
    # ── 3) main.py 集成：mode 互斥 / 共享 StarTools 回调 / 409 / 503 / duplicate / group ──
    main_mod = load_mod(PLUGIN_DIR / "main.py", "b49_main")
    from astrbot.api.message_components import At, Plain
    from astrbot.api.star import StarTools
    class Platform:
        def __init__(self): self._meta = SimpleNamespace(id="weixin_personal", name="weixin_personal"); self.status = "RUNNING"
        def meta(self): return self._meta
    class PMgr:
        def __init__(self): self.inst = Platform()
        def get_insts(self): return [self.inst]
    class ConvMgr:
        def __init__(self): self.cid = "cid-1"
        async def get_curr_conversation_id(self, umo): return self.cid
    class Ctx:
        def __init__(self): self.platform_manager = PMgr(); self.conversation_manager = ConvMgr()
        def get_config(self, umo=None): return {"platform_settings": {}}
    mhome = home / "main"; seats = {
        SEAT: {"umo": UMO, "cid": "cid-1", "strict_cid": True},
        SEAT2: {"umo": UMO_G, "cid": "cid-1", "strict_cid": True, "group_id": "g1", "self_id": "bot1"},
    }
    write_cfg(mhome, base, seats)
    with env_patch(**{"MQTT_AGENT_HOME": str(mhome)}):
        ctx = Ctx(); plugin = main_mod.MqttAgentHookPlugin(ctx)
        await plugin.initialize()
        plugin._cloud.options.update(FAST)
        bpath = mhome / "astrbot-wake-bridge.json"; binfo = json.loads(bpath.read_text(encoding="utf-8"))
        check(binfo.get("mode") == "cloud" and binfo.get("plugin_version") == _META_VER, f"桥文件 mode/版本错：{binfo}")
        bbase = f"http://127.0.0.1:{binfo['port']}"; auth = {"Authorization": f"Bearer {binfo['token']}"}
        r_unauth = await cw.http_json(bbase + "/cloud/status")
        check(r_unauth["status"] == 401, f"/cloud/status 未鉴权应 401：{r_unauth}")
        st = await cw.http_json(bbase + "/cloud/status", headers=auth)
        check(st["status"] == 200 and st["json"]["mode"] == "cloud"
              and st["json"]["token_id"] == H.token_id(TOKEN) and TOKEN not in st["text"], f"cloud status 错：{st}")
        for method, ep in (("POST", "/wake"), ("GET", "/wake"), ("GET", "/status"),
                           ("POST", "/status")):
            gone = await cw.http_json(bbase + ep, method=method, headers=auth,
                                      body={"request_id": "x", "umo": UMO, "text": "hi"} if method == "POST" else None)
            check(gone["status"] == 404, f"{method} {ep} 旧本地路由必须 404（非 409 占位）：{gone}")
        post_status = await cw.http_json(bbase + "/cloud/status", method="POST", headers=auth)
        check(post_status["status"] == 405, f"POST /cloud/status 应 405：{post_status}")
        await wait_for(lambda: plugin._cloud.state == "connected" and plugin._cloud.lease, label="plugin connect")
        mlid = plugin._cloud.lease["lease_id"]
        StarTools.calls.clear()
        m_main = "a" * 32
        await hub.push_event("message", ev_msg(SEAT, m_main, "main-hello"), lease_id=mlid)
        await wait_for(lambda: any(a["msg_id"] == m_main for a in hub.acks), label="main ack")
        msg_call = next(kw for kind, kw in StarTools.calls if kind == "message")
        ev_call = next(kw for kind, kw in StarTools.calls if kind == "event")
        check(msg_call["type"] == "FriendMessage" and msg_call["message_str"] == "main-hello"
              and isinstance(msg_call["message"][0], Plain) and ev_call["is_wake"] is True, f"StarTools 回调错：{msg_call}")
        # duplicate 重放：不重复入队但补 ack
        n_event = len([1 for k, _ in StarTools.calls if k == "event"])
        await hub.push_event("message", ev_msg(SEAT, m_main, "main-hello"), lease_id=mlid)
        await wait_for(lambda: len([a for a in hub.acks if a["msg_id"] == m_main]) >= 2, label="dup ack")
        check(len([1 for k, _ in StarTools.calls if k == "event"]) == n_event, "duplicate 不得重复入队")
        # 409 conversation_switched fail-closed → 恢复后原 m_cs 重投并 ack
        ctx.conversation_manager.cid = "cid-2"; m_cs = "c" * 32
        hub.backlog_items = [ev_msg(SEAT, m_cs, "cs-msg")]
        await hub.push_event("message", ev_msg(SEAT, m_cs, "cs-msg"), lease_id=mlid)
        await wait_for(lambda: plugin._cloud.seats_state.get(SEAT) == "conversation_switched", label="main 409")
        await asyncio.sleep(0.12)
        check(not any(a["msg_id"] == m_cs for a in hub.acks), "main 409 不得 ack")
        check("sess1" not in (plugin._cloud.last_error or ""), "main 409 日志未掩码 umo")
        ctx.conversation_manager.cid = "cid-1"
        await wait_for(lambda: any(a["msg_id"] == m_cs for a in hub.acks), label="main 409 原信重投 ack")
        check(sum(1 for a in hub.acks if a["msg_id"] == m_cs) == 1
              and sum(1 for k, kw in StarTools.calls if k == "message" and kw.get("message_str") == "cs-msg") == 1,
              "main 409 恢复后应仅投递/ack 原 m_cs")
        hub.backlog_items = []
        # 503 zero ack → 恢复
        StarTools.event_error = ValueError("boom"); m_503 = "d" * 32
        await hub.push_event("message", ev_msg(SEAT, m_503, "e503"), lease_id=mlid)
        await asyncio.sleep(0.18)
        check(not any(a["msg_id"] == m_503 for a in hub.acks), "main 503 不得 ack")
        StarTools.event_error = None
        await wait_for(lambda: any(a["msg_id"] == m_503 for a in hub.acks), label="main 503 recover")
        # 群聊：At(self_id) + group_no_ack
        m_g = "9" * 32
        await hub.push_event("group_message", ev_msg(SEAT2, m_g, "group-hello", kind="group_message"), lease_id=mlid)
        await wait_for(lambda: any(a["msg_id"] == m_g for a in hub.acks), label="group ack")
        gmsg = [kw for k, kw in StarTools.calls if k == "message" and kw["type"] == "GroupMessage"][-1]
        check(isinstance(gmsg["message"][0], At) and str(gmsg["message"][0].qq) == "bot1", "群聊链缺 At(self_id)")
        gack = next(a for a in hub.acks if a["msg_id"] == m_g)
        check(gack["kind"] == "group_message" and gack["delivery"] == "direct", f"群 ack 错：{gack}")
        await plugin.terminate()
        check(not bpath.exists(), "terminate 应删桥")
        check(not (mhome / "astrbot-wake-cloud.json").read_text().startswith("{bad"), "配置未被破坏")
    # ── 5) 损坏模块降级 / 坏 mode / 队列满分页补拉去重 / 续租 / backlog 重试 ──
    dhome = home / "degraded"; write_cfg(dhome, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
    plug2 = home / "corrupt_plugin"; plug2.mkdir(parents=True, exist_ok=True)
    (plug2 / "main.py").write_text((PLUGIN_DIR / "main.py").read_text(encoding="utf-8"), encoding="utf-8")
    (plug2 / "cloud_wake.py").write_text("def broken(:\n", encoding="utf-8")
    with env_patch(**{"MQTT_AGENT_HOME": str(dhome), "ASTRBOT_WAKE_MODE": None}):
        cmain = load_mod(plug2 / "main.py", "b49_main_corrupt")
        cplug = cmain.MqttAgentHookPlugin(Ctx()); await cplug.initialize()
        cb = json.loads((dhome / "astrbot-wake-bridge.json").read_text(encoding="utf-8"))
        check(cb.get("mode") == "cloud" and cb.get("plugin_version") == _META_VER, f"降级桥文件错：{cb}")
        cst = await cw.http_json(f"http://127.0.0.1:{cb['port']}/cloud/status",
                                 headers={"Authorization": f"Bearer {cb['token']}"})
        jst = cst["json"]
        check(cst["status"] == 200 and jst.get("mode") == "cloud" and jst.get("state") == "degraded"
              and str(jst.get("last_error")).startswith("cloud_module_unavailable:"), f"损坏模块降级状态错：{cst}")
        await cplug.terminate(); check(not (dhome / "astrbot-wake-bridge.json").exists(), "降级插件 terminate 应删桥")
        bhome = home / "badmode"; bhome.mkdir(parents=True, exist_ok=True)
        bcfg = bhome / "astrbot-wake-cloud.json"
        bcfg.write_text(json.dumps({"mode": "weird", "url": base, "token": TOKEN,
                                    "seats": {SEAT: {"umo": UMO, "cid": "cid-1"}}}), encoding="utf-8")
        with env_patch(**{"MQTT_AGENT_HOME": str(bhome)}):
            check(cmain._peek_mode() == "off" and H.resolve_mode(bcfg, {}) == "off", "坏 mode 必须 fail-closed off")
            bm = H.load_cloud_config(bcfg, {})
            check(bm["ok"] is False and bm["error"] == "config_bad_mode" and bm["mode"] == "off", f"坏 mode 配置判定错：{bm}")
        sys.modules.pop("b49_main_corrupt", None)
    # 256 队列满（被丢弃消息位于 >50 位）分页补拉恰好投递一次 + sender_id
    qhome = home / "qfull"
    write_cfg(qhome, base, {SEAT: {"umo": UMO, "cid": "cid-1", "sender_id": "cfg-sender"}})
    qlogs = []; gate = asyncio.Event()
    class BlockEnq:
        def __init__(self): self.calls = []
        async def __call__(self, seat, payload):
            self.calls.append(payload)
            if len(self.calls) == 1: await gate.wait()
            return 200, {"ok": True, "code": "queued", "request_id": payload["request_id"],
                         "duplicate": False, "platform": "weixin_personal", "message_type": "FriendMessage"}
    benq = BlockEnq(); qc = make_client(cw, qhome, benq, qlogs)
    orig_qget = qc._get
    async def _paged_qget(pathname, timeout=None):
        if "/mcp/wake/backlog" not in pathname:
            return await orig_qget(pathname, timeout=timeout)
        m = re.search(r"[?&]cursor=([^&]+)", pathname); start = int(m.group(1)) if m else 0
        unacked = [it for it in hub.backlog_items if it.get("msg_id") not in hub.acked]; page = unacked[start:start + 50]
        hub.backlog_calls.append({"lease_id": qc.lease.get("lease_id") if qc.lease else "", "limit": 50})
        hub.backlog_last_count = len(page); nxt = start + 50
        body = {"ok": True, "v": 1, "epoch": hub.epoch,
                "high_water_event_id": f"{hub.epoch}-{hub.seq}",
                "last_event_id": f"{hub.epoch}-{hub.seq}",
                "items": page, "has_more": nxt < len(unacked)}
        if nxt < len(unacked):
            body["next_cursor"] = str(nxt)
        return {"status": 200, "json": body, "text": "", "error": None}
    qc._get = _paged_qget
    qc.start()
    await wait_for(lambda: qc.state == "connected" and qc.lease, label="qfull connect")
    qlid = qc.lease["lease_id"]; first = "7" * 32
    await hub.push_event("message", ev_msg(SEAT, first, "sender-check"), lease_id=qlid)
    await wait_for(lambda: len(benq.calls) == 1, label="sender first enqueue")
    check(benq.calls[0]["sender_id"] == "cfg-sender", f"sender_id 配置未生效：{benq.calls[0]}")
    check(cw._h.build_event_payload({"umo": UMO}, ev_msg(SEAT, "0" * 32, "x"), SEAT)["sender_id"] == "peer",
          "sender_id 缺省未回退事件 from")
    ids = [f"{i:032x}" for i in range(1, 258)]; all_ids = [first] + ids
    hub.backlog_items = [ev_msg(SEAT, mid, f"q-{mid}") for mid in all_ids]; seq0, backlog_before = hub.seq, len(hub.backlog_calls)
    for mid in ids: await hub.push_event("message", ev_msg(SEAT, mid, f"q-{mid}"), lease_id=qlid)
    await wait_for(lambda: any("queue_full" in x for x in qlogs) and len(hub.backlog_calls) > backlog_before,
                   timeout=8.0, label="qfull resync")
    await wait_for(lambda: len(hub.backlog_calls) >= backlog_before + 2, timeout=4.0, label="qfull page")
    check(qc.need_backlog and str(qc.lease.get("last_event_id") or "").startswith(hub.epoch + "-"),
          f"队列满停止补拉时必须保持 need_backlog 且游标不得越界：{qc.need_backlog} {qc.lease.get('last_event_id')}")
    await asyncio.sleep(0.12); gate.set()
    await wait_for(lambda: len(benq.calls) >= len(all_ids), timeout=10.0, label="qfull drain")
    await asyncio.sleep(0.2)
    reqs = [p["request_id"] for p in benq.calls]
    check(len(benq.calls) == len(all_ids) and len(set(reqs)) == len(all_ids),
          f"队列满补拉丢信或重投：calls={len(benq.calls)} uniq={len(set(reqs))}")
    all_set = set(all_ids)
    await wait_for(lambda: sum(1 for a in hub.acks if a.get("msg_id") in all_set) == len(all_ids),
                   timeout=10.0, label="qfull acks")
    await wait_for(lambda: not qc.need_backlog, timeout=6.0, label="qfull clear")
    await qc.stop(); hub.backlog_items = []
    # backlog 瞬时 500 保持 need_backlog 退避重试至成功；401 终态停拉
    rhome = home / "bl-retry"; write_cfg(rhome, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
    hub.backlog_items = [ev_msg(SEAT, "8" * 32, "retry-item")]
    hub.backlog_status_once = 500; hub.next_resync = True
    renq = Enq(); rc = make_client(cw, rhome, renq, []); rc.start()
    await wait_for(lambda: rc.state == "connected" and rc.lease, label="blretry connect")
    await wait_for(lambda: len(renq.calls) >= 1 and any(a["msg_id"] == "8" * 32 for a in hub.acks),
                   timeout=8.0, label="blretry deliver")
    await wait_for(lambda: not rc.need_backlog, timeout=6.0, label="blretry clear")
    await rc.stop(); hub.backlog_items = []
    ahome = home / "bl-auth"; write_cfg(ahome, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
    hub.backlog_status_once = 401; hub.next_resync = True
    ac = make_client(cw, ahome, Enq(), []); ac.start()
    await wait_for(lambda: ac.state == "auth_error", timeout=6.0, label="bl401")
    n401 = len(hub.backlog_calls); await asyncio.sleep(0.15)
    check(len(hub.backlog_calls) == n401, "auth_error 后不得继续拉 backlog")
    await ac.stop()
    await run_lease_offline_404_checks(cw, home, H)
    await run_inflight_stop_stress(cw, home)
    await run_d3a_checks(cw, home)
    # 批59 T3：/backlog 分页（cursor 续页 + 首页 high_water 锁定）
    phome = home / "page"; write_cfg(phome, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
    pc = make_client(cw, phome, Enq(), [])
    check(pc.load() is True, "分页客户端 load 失败")
    pc.lease = {"lease_id": "a" * 32, "epoch": "e1", "last_event_id": "e1-0",
                "last_renew_at": time.monotonic(), "ttl_s": 120}
    page_calls, page_seen = [], []
    async def _fake_get(pathname, timeout=None):
        page_calls.append(pathname)
        if "cursor=" not in pathname:
            return {"status": 200, "json": {"ok": True, "v": 1, "epoch": "e1",
                "high_water_event_id": "e1-9", "last_event_id": "e1-9",
                "items": [ev_msg(SEAT, "a" * 32, "p1")], "has_more": True,
                "next_cursor": "c2"}}
        return {"status": 200, "json": {"ok": True, "v": 1, "epoch": "e1",
            "high_water_event_id": "e1-99", "last_event_id": "e1-99",
            "items": [ev_msg(SEAT, "b" * 32, "p2")], "has_more": False}}
    pc._get = _fake_get; pc._on_wake_event = lambda item, kind, from_backlog=False: page_seen.append(item["msg_id"])
    await pc._sync_backlog()
    check(len(page_calls) == 2 and "cursor=c2" in page_calls[1],
          f"backlog 未按 next_cursor 翻页：{page_calls}")
    check(page_seen == ["a" * 32, "b" * 32], f"backlog 分页漏项：{page_seen}")
    check(pc.lease["last_event_id"] == "e1-9", f"游标必须锁定首页 high_water：{pc.lease}")
    check(pc.need_backlog is False, "分页成功后应清 need_backlog")
    await pc.stop(notify_offline=False)
    # 批59 L3：缺 has_more 即末页（满页也不重试）+ seen_cursors 防 A→B→A 环
    lhome = home / "page-rule"; write_cfg(lhome, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
    lc = make_client(cw, lhome, Enq(), [], backlogLimit=1)
    check(lc.load() is True, "分页规则客户端 load 失败")
    lc._on_wake_event = lambda *a, **k: None; kicks = []
    lc._kick_backlog = lambda: kicks.append(1)
    lc.lease = {"lease_id": "e" * 32, "epoch": "e1", "last_event_id": "e1-0",
                "last_renew_at": time.monotonic(), "ttl_s": 120}
    miss_calls = []
    async def _get_missing(pathname, timeout=None):
        miss_calls.append(pathname)
        return {"status": 200, "json": {"ok": True, "v": 1, "epoch": "e1",
            "last_event_id": "e1-7", "items": [ev_msg(SEAT, "f" * 32, "full-page")]}}
    lc._get = _get_missing
    await lc._sync_backlog()
    check(len(miss_calls) == 1 and not lc.need_backlog and not kicks
          and lc.lease["last_event_id"] == "e1-7",
          f"缺 has_more 满页必须按末页处理并推游标：calls={len(miss_calls)} need={lc.need_backlog} kicks={kicks} lease={lc.lease}")
    lc.lease = {"lease_id": "f" * 32, "epoch": "e1", "last_event_id": "e1-0",
                "last_renew_at": time.monotonic(), "ttl_s": 120}
    loop_calls = []
    async def _get_loop(pathname, timeout=None):
        loop_calls.append(pathname)
        if len(loop_calls) > 8:
            raise AssertionError("cursor A->B->A 死循环")
        nxt = "cA" if len(loop_calls) in (1, 3) else "cB"
        return {"status": 200, "json": {"ok": True, "v": 1, "epoch": "e1",
            "last_event_id": "e1-9", "items": [], "has_more": True, "next_cursor": nxt}}
    lc._get = _get_loop
    await lc._sync_backlog()
    check(len(loop_calls) == 3 and lc.need_backlog and kicks
          and lc.lease["last_event_id"] == "e1-0",
          f"A->B->A 游标必须截停且不推游标：calls={len(loop_calls)} need={lc.need_backlog} kicks={kicks} lease={lc.lease}")
    await lc.stop(notify_offline=False)
    # 批59 T3：SSE >64KiB 单行不再毒丸；超限行正则捞 event_id 跳帧并推进游标
    async def _sse_server(send_big, send_poison):
        async def handle(reader, writer):
            await reader.readuntil(b"\r\n\r\n")
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                         b"Transfer-Encoding: chunked\r\n\r\n")
            async def chunk(text):
                data = text.encode("utf-8")
                writer.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")
                await writer.drain()
            await chunk("retry: 1000\n\n")
            if send_big:
                await chunk("id: deadbeef-1\nevent: message\ndata: " + json.dumps(
                    {"event_id": "deadbeef-1", "body": "x" * 70000}) + "\n\n")
            if send_poison:
                await chunk("event: message\ndata: " + json.dumps(
                    {"event_id": "deadbeef-3", "body": "y" * 5000}) + "\n\n")
            await chunk("id: deadbeef-2\nevent: message\ndata: " + json.dumps(
                {"event_id": "deadbeef-2", "body": "ok"}) + "\n\n")
            writer.write(b"0\r\n\r\n"); await writer.drain(); writer.close()
        srv = await asyncio.start_server(handle, "127.0.0.1", 0); port = srv.sockets[0].getsockname()[1]
        return srv, f"http://127.0.0.1:{port}/sse"
    warns = []; srv, url = await _sse_server(True, False)
    blocks = []
    try:
        async for b in H.sse_events(url, warn=warns.append):
            blocks.append((b.get("event"), b.get("id"), len(b.get("data") or "")))
    finally:
        srv.close(); await srv.wait_closed()
    check(any(i == "deadbeef-1" for _, i, _ in blocks), f">64KiB 合法行被误杀：{blocks}")
    check(any("sse_line_large" in w for w in warns), f">64KiB 缺 warning 日志：{warns}")
    old_sse_line = H.MAX_SSE_LINE; H.MAX_SSE_LINE = 2048
    srv, url = await _sse_server(False, True); blocks2, warns2 = [], []
    try:
        async for b in H.sse_events(url, warn=warns2.append):
            blocks2.append((b.get("event"), b.get("id")))
    finally:
        H.MAX_SSE_LINE = old_sse_line
        srv.close(); await srv.wait_closed()
    check(("oversized_skip", "deadbeef-3") in blocks2 and ("message", "deadbeef-2") in blocks2,
          f"超限毒丸行未跳帧/未续读：{blocks2}")
    # 批59 L3：多行 data 超限时合并已缓存前缀捞 event_id（前一行含 event_id）
    old_limits = (H.MAX_SSE_LINE, H.MAX_JSON)
    for mode in ("data", "line"):
        H.MAX_SSE_LINE, H.MAX_JSON = old_limits
        if mode == "data":
            H.MAX_JSON = 200
        else:
            H.MAX_SSE_LINE = 200; H.MAX_JSON = 4096
        async def _multi_handle(reader, writer):
            await reader.readuntil(b"\r\n\r\n")
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                         b"Transfer-Encoding: chunked\r\n\r\n")
            async def chunk(text):
                data = text.encode("utf-8")
                writer.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")
                await writer.drain()
            await chunk("event: message\ndata: {\"event_id\":\"deadbeef-10\",\n")
            await chunk("data: \"body\":\"" + ("x" * 600) + "\"}\n\n")
            await chunk("id: deadbeef-20\nevent: message\ndata: {\"event_id\":\"deadbeef-20\",\"body\":\"ok\"}\n\n")
            writer.write(b"0\r\n\r\n"); await writer.drain(); writer.close()
        msrv = await asyncio.start_server(_multi_handle, "127.0.0.1", 0); murl = f"http://127.0.0.1:{msrv.sockets[0].getsockname()[1]}/sse"
        got = []
        try:
            async for b in H.sse_events(murl):
                got.append((b.get("event"), b.get("id")))
        finally:
            H.MAX_SSE_LINE, H.MAX_JSON = old_limits
            msrv.close(); await msrv.wait_closed()
        check(("oversized_skip", "deadbeef-10") in got and ("message", "deadbeef-20") in got,
              f"多行 data 超限({mode}) 未合并前缀捞 event_id：{got}")
    # 批59 S3：SSE 权威 id 不得被嵌套 event_id 覆盖；无 id 时仅根合法 epoch-seq 可捞
    async def _sse_frame(body):
        async def handle(reader, writer):
            await reader.readuntil(b"\r\n\r\n")
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
            async def chunk(text):
                data = text.encode("utf-8")
                writer.write(f"{len(data):x}\r\n".encode() + data + b"\r\n"); await writer.drain()
            await chunk(body)
            await chunk("id: deadbeef-40\nevent: message\ndata: {\"event_id\":\"deadbeef-40\",\"body\":\"ok\"}\n\n")
            writer.write(b"0\r\n\r\n"); await writer.drain(); writer.close()
        srv = await asyncio.start_server(handle, "127.0.0.1", 0); got = []
        try:
            async for b in H.sse_events(f"http://127.0.0.1:{srv.sockets[0].getsockname()[1]}/sse"):
                got.append((b.get("event"), b.get("id")))
        finally:
            srv.close(); await srv.wait_closed()
        return got
    big = json.dumps({"meta": {"event_id": "deadbeef-777"}, "body": "z" * 600})
    for mode in ("data", "line"):
        H.MAX_SSE_LINE, H.MAX_JSON = old_limits
        if mode == "data":
            H.MAX_JSON = 200
        else:
            H.MAX_SSE_LINE = 200; H.MAX_JSON = 4096
        got = await _sse_frame(f"id: deadbeef-30\nevent: message\ndata: {big}\n\n")
        check(("oversized_skip", "deadbeef-30") in got and not any("deadbeef-777" in str(x) for x in got)
              and ("message", "deadbeef-40") in got, f"SSE 权威 id 被覆盖({mode})：{got}")
        got = await _sse_frame(f"event: message\ndata: {big}\n\n")
        check(not any(e == "oversized_skip" for e, _ in got) and not any("deadbeef-777" in str(x) for x in got)
              and ("message", "deadbeef-40") in got, f"SSE 嵌套 event_id 被误捞({mode})：{got}")
    H.MAX_SSE_LINE, H.MAX_JSON = old_limits
    # 批67 V-3-4：原始 read_sync 字节帧（无 id:/event_id/kind）静默忽略、零入队、零游标变化、正常 EOF
    enq_rs = []; rs_cl = make_client(cw, home, lambda *a, **k: enq_rs.append((a, k)), [])
    rs_lid = "b" * 32; rs_cl.lease = {"lease_id": rs_lid, "epoch": "deadbeef", "last_event_id": "deadbeef-5"}
    async def _rs_handle(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
        for txt in ('event: read_sync\ndata: {"ns":"mqtt-agent","seat":"alice","items":[{"msg_id":"11111111111111111111111111111111","origin_instance":"inst-origin-1"}]}\n\n',
                    'event: read_sync\ndata: {"ns":"mqtt-agent","seat":"alice","items":[{"msg_id":"33333333333333333333333333333333","origin_instance":"inst-origin-1"}]}\n\n'):
            bb = txt.encode("utf-8"); writer.write(f"{len(bb):x}\r\n".encode() + bb + b"\r\n"); await writer.drain()
        writer.write(b"0\r\n\r\n"); await writer.drain(); writer.close()
    rs_srv = await asyncio.start_server(_rs_handle, "127.0.0.1", 0)
    try:
        rs_cl.config = {"url": f"http://127.0.0.1:{rs_srv.sockets[0].getsockname()[1]}", "token": TOKEN,
                        "seats": {SEAT: {"umo": UMO, "cid": "c1"}}}
        rs_res = await rs_cl._stream_runner(rs_cl.stream_gen, rs_lid, "deadbeef-5")
    finally:
        rs_srv.close(); await rs_srv.wait_closed()
    check(rs_res.get("status") == 200 and rs_res.get("ended_by") == "eof" and not enq_rs
          and rs_cl.lease["last_event_id"] == "deadbeef-5",
          f"read_sync 未静默忽略/游标变化/误投递：{rs_res} cur={rs_cl.lease.get('last_event_id')} enq={enq_rs}")
    await hub.close()
    print("B49-OK")

async def scenario():
    with env_patch(**{"MQTT_AGENT_HOME": None, "ASTRBOT_WAKE_MODE": None}): await _scenario_body()
try:
    asyncio.run(scenario())
finally:
    sys.path[:] = _SAVED_PATH
    for _n in list(sys.modules):
        if _n not in _SAVED_MODS: sys.modules.pop(_n, None)
    for _n, _m in _SAVED_MODS.items():
        if sys.modules.get(_n) is not _m: sys.modules[_n] = _m
'''
_MUTATIONS = (
    ("M1-ack-before-enqueue", Path("cloud_wake.py"), "        payload = self._event_payload(key, ev)\n        delay = self._opt_s(\"retryBaseMs\")", "        await self._ack(key, ev, kind)\n        payload = self._event_payload(key, ev)\n        delay = self._opt_s(\"retryBaseMs\")"),
    ("M2-probe-force", Path("cloud_wake_helpers.py"), "res = await client.lease_request(seats, force=False)", "res = await client.lease_request(seats, force=True)"),
    ("M3-pid-guard", Path("cloud_wake.py"), "        if rec[\"pid\"] != os.getpid() and pid_alive(rec[\"pid\"]):\n            return None", "        if False and pid_alive(rec[\"pid\"]):\n            return None"),
    ("M4-token-unredacted", Path("cloud_wake.py"), "        return redact_secrets(text, self.redact_tokens())", "        return str(text)"),
    ("M5-cold-start-backlog", Path("cloud_wake.py"), "        if source == \"lease\" and not prev_id:\n            self.need_backlog = True", "        if False:\n            self.need_backlog = True"),
    ("M6-lease-offline-cleanup", Path("cloud_wake_lease.py"), "        self.drop_reusable_lease(old_id)\n", "        pass\n"),
    ("M7-closed-lease-auto-offline", Path("cloud_wake_lease.py"), "            if self.closed:\n                await self._release_closed_lease_response(res)\n", "            if False:\n                await self._release_closed_lease_response(res)\n"),
)
def _run_probe(env: Env, plugin_dir: Path, tag: str):
    probe = env.tmp / f"b49_probe_{tag}.py"; probe.write_text(_PROBE, encoding="utf-8")
    stub, home = env.tmp / f"b49_stub_{tag}", env.tmp / f"b49_home_{tag}"
    subenv = dict(env.subenv, MQTT_AGENT_HOME=str(home), PYTHONDONTWRITEBYTECODE="1")
    return subprocess.run([env.python, "-B", str(probe), str(REPO_ROOT), str(plugin_dir), str(stub), str(home)],
                          cwd=str(REPO_ROOT), env=subenv, capture_output=True, text=True,
                          encoding="utf-8", errors="replace", timeout=180)
def _ast_mutate_src(src: str, tag: str, old: str, new: str) -> str:
    """AST 定位连续语句序列并改写生产源码（禁止整段文本 replace）。"""
    tree = ast.parse(src); old_stmts = ast.parse(textwrap.dedent(old).strip() + "\n").body
    new_stmts = ast.parse(textwrap.dedent(new).strip() + "\n").body; sigs = [ast.unparse(s) for s in old_stmts]
    hits = []
    def visit(node):
        for _f, value in ast.iter_fields(node):
            if isinstance(value, list):
                if value and all(isinstance(x, ast.stmt) for x in value):
                    for i in range(len(value) - len(sigs) + 1):
                        if [ast.unparse(s) for s in value[i:i + len(sigs)]] == sigs: hits.append((value, i))
                for item in value:
                    if isinstance(item, ast.AST): visit(item)
            elif isinstance(value, ast.AST): visit(value)
    visit(tree)
    expect(len(hits) == 1, f"{tag} 变异 AST 锚点缺失/不唯一：{len(hits)}")
    lst, i = hits[0]; lst[i:i + len(sigs)] = new_stmts
    ast.fix_missing_locations(tree)
    out = ast.unparse(tree)
    expect(out != src, f"{tag} 变异 AST 改写未产生变化")
    return out
def _mutated_plugin(env: Env, tag: str, rel: Path, old: str, new: str) -> Path:
    src, dst = _PLUGIN, env.tmp / f"b49-mut-{tag}"
    if dst.exists(): shutil.rmtree(dst, ignore_errors=True)
    shutil.copytree(src, dst, ignore=shutil.ignore_patterns("__pycache__"))
    target = dst / rel; text = target.read_text(encoding="utf-8")
    changed = _ast_mutate_src(text, tag, old, new)
    target.write_text(changed, encoding="utf-8")
    chk = subprocess.run([env.python, "-B", "-m", "py_compile", str(target)],
                         capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=30)
    expect(chk.returncode == 0, f"{tag} 变异副本语法非法：{chk.stderr[-400:]}")
    return dst
def case_b49_astrbot_cloud_wake(env: Env) -> None:
    expect((_PLUGIN / "cloud_wake.py").is_file(), "缺 cloud_wake.py")
    expect((_PLUGIN / "cloud_wake_http.py").is_file(), "缺 cloud_wake_http.py")
    r = _run_probe(env, _PLUGIN, "base")
    expect(r.returncode == 0 and "B49-OK" in (r.stdout or ""),
           f"b49 astrbot 探针失败 rc={r.returncode}\nSTDOUT尾：{(r.stdout or '')[-2500:]}\nSTDERR尾：{(r.stderr or '')[-4000:]}")
    print("    [b49-astrbot-cloud-wake] 生命周期/TLS/chunked/409/503/mode 互斥/墓碑自愈/在途压力/7 变异 全绿")
    if skip_mutations(): return
    for tag, rel, old, new in _MUTATIONS:
        mut = _mutated_plugin(env, tag, rel, old, new); mr = _run_probe(env, mut, tag)
        red = mr.returncode != 0 or "B49-OK" not in (mr.stdout or "")
        expect(red, f"{tag} 变异未翻红（假绿）：rc={mr.returncode} stdout尾={(mr.stdout or '')[-500:]}")
        print(f"    [b49-astrbot-cloud-wake] {tag} 真红 OK")
if __name__ == "__main__":
    _env = Env(18940, sys.executable)
    try:
        case_b49_astrbot_cloud_wake(_env)
    finally:
        _env.cleanup()
