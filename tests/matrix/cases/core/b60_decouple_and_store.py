"""b60-decouple-and-store：批60 T1 域验收格（V-1-1/2/3 非 webui 侧、V-1-4①②③、V-3-1①②③、V-6-1①–⑤，3 组轻量红锚）。"""
from __future__ import annotations

import ast
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
from pathlib import Path

from matrix.core import expect
from matrix.paths import APP_DIR, REPO_ROOT

_P_KERNEL = r"""
import sys
from datetime import datetime, timezone
from types import SimpleNamespace as NS
code_dir = sys.argv[1]
sys.path.insert(0, code_dir)
import mcp_tool_common as mtc
gone = {"mcp_" + "stdio", "mcp_" + "stdio_bus", "mcp_" + "stdio_tools",
        "hoo" + "ks", "agentd_" + "receiver", "agentc_" + "cmds_mcp",
        "comm" + "on", "conf" + "sel", "pu" + "ll", "agentd"}
assert not (gone & set(sys.modules)), f"mcp_tool_common 拉入禁用模块 {gone & set(sys.modules)}"
err = mtc.ToolError("invalid_args", "m")
assert err.code == "invalid_args" and err.message == "m" and str(err) == "m"
assert not hasattr(mtc, "BusError") and not hasattr(mtc, "TOOLS") and not hasattr(mtc, "TOOL_NAMES")
assert mtc._int_arg({"limit": 0}, "limit", 20, 0, 2000) == 0
assert callable(mtc.brief_payload) and callable(mtc._trim)
import bus_receiver as br, wake_render as wr
from common_proto import results_topic, PersistError
from common_config import Config
cfgp = NS(heartbeat_seconds=300, status_ttl_hours=24)
ts = datetime.now(timezone.utc).isoformat()
keys = {"id", "namespace", "state", "liveness", "ghost", "heartbeat_age_s", "machine", "worktree"}
v = mtc._peer_view(cfgp, ("n", "x"), {"machine": "old-card", "worktree": "wt"},
                   {"status": "online", "timestamp": ts, "machine": "new-live"})
assert set(v) == keys and v["machine"] == "new-live", v
assert mtc._peer_view(cfgp, ("n", "x"), {"machine": "card-m"},
                      {"status": "online", "timestamp": ts})["machine"] == "card-m"
assert set(mtc._peer_view(cfgp, ("n", "x"), None, None)) == keys
assert br.parse_object_payload(b'[1,2]') is None
assert br.parse_object_payload(b'{"a":1}') == {"a": 1}
errs = []
br.parse_object_payload(b'[1]', topic="t", on_error=errs.append)
assert errs
called = []
br.guard_message_callback(lambda c, u, m: 1 / 0, on_error=called.append)(None, None, NS(topic="t"))
assert len(called) == 1
rcfg = Config(namespace="ns1", agent_id="me")
pub = NS(got=[], publish=lambda t, p, qos=0, properties=None: pub.got.append((t, p, properties)))
raw = NS(properties=NS(ResponseTopic="otherns/tasks/victim/inbox", CorrelationData=b"corr-1"))
br.publish_reply(pub, rcfg, raw, {"id": "m" * 32, "from": "peer", "from_ns": "ns1"}, "ack:" + "m" * 32)
assert pub.got, "publish_reply 未发送"
t, payload, props_out = pub.got[0]
assert t == results_topic(rcfg, "peer") and "victim" not in t, t
import json as _json
assert _json.loads(payload)["reply_to"] == "m" * 32 and props_out.CorrelationData == b"corr-1"
acked, trig = [], []
fake_c = NS(ack=lambda mid, qos: acked.append((mid, qos)))
br.wrap_manual_ack(lambda c, u, m: None)(fake_c, None, NS(mid=1, qos=1))
br.wrap_manual_ack(lambda c, u, m: (_ for _ in ()).throw(PersistError("x")),
                   on_persist_error=lambda: trig.append(1))(fake_c, None, NS(mid=2, qos=1))
assert acked == [(1, 1)] and trig == [1], (acked, trig)
assert wr._im_label("group", "default") == "(群聊)"
assert wr._im_label("group", "ops") == "(群聊:ops)"
assert wr._im_label("broadcast", "") == "(多目标私信)" and wr._im_label("private", "") == "(私聊)"
now_local = datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc).astimezone()
items, text = wr.render_im_items([
    {"id": "m" * 32, "ts": "2026-12-26T10:00:00+08:00", "from": "peer", "from_ns": "ns1",
     "body": "hello", "chat": "private"},
    {"id": "g" * 32, "ts": "2026-12-26T10:01:00+08:00", "from": "peer", "from_ns": "other",
     "body": "group-hi", "chat": "group", "room": "ops"},
], now_local=now_local, local_ns="ns1")
assert len(items) == 2 and items[0]["from"] == "peer" and items[1]["from"] == "peer@other"
assert "(群聊:ops)" in text and "(1/2)" in text and "(2/2)" in text
gitems, gtext = wr.render_group_wake_block(
    "ops", [{"id": "x" * 32, "ts": "2026-12-26T10:00:00+08:00", "from": "peer", "body": "hi"}],
    truncated_count=2, truncated_body_ids={"x" * 32}, now_local=now_local, local_ns="ns1")
assert len(gitems) == 1 and "正文截断" in gtext and "已省略更早 2 条" in gtext and "bus_query" in gtext and "ops" in gtext and "--room" not in gtext
print("B60_KERNEL_OK")
"""

_P_HOME = r'''
import io, contextlib, os, re, subprocess, sys
from pathlib import Path
code_dir, work = sys.argv[1], Path(sys.argv[2])
sys.path.insert(0, code_dir)
import common_config as cc, confsel_identity
home_a, home_b = work / "ha", work / "hb"
home_a.mkdir(parents=True, exist_ok=True)
os.environ["MQTT_AGENT_HOME"] = str(home_a)
cfg = cc.Config(namespace="ns1", agent_id="a1")  # 无 home 键
assert cfg.data_dir.is_relative_to(home_a) and cc.identities_root().is_relative_to(home_a)
cc.machine_id()
assert (home_a / "machine-id").is_file()
os.environ["MQTT_AGENT_HOME"] = str(home_b)
assert cfg.data_dir.is_relative_to(home_b) and cfg.home_root.is_relative_to(home_b), cfg.data_dir
assert cc.identities_root().is_relative_to(home_b)
mb = cc.machine_id()
assert (home_b / "machine-id").is_file() and mb == (home_b / "machine-id").read_text().strip()
# 多进程并发首写：2 个全新空 home × 8 并发进程，全部返回值 == 盘上最终 8-hex
for r in range(2):
    h = work / f"race_{r}"
    h.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, MQTT_AGENT_HOME=str(h), PYTHONDONTWRITEBYTECODE="1")
    snip = "import sys; sys.path.insert(0, sys.argv[1]); import common_config as c; print(c.machine_id(), flush=True)"
    procs = [subprocess.Popen([sys.executable, "-B", "-I", "-c", snip, code_dir],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True, env=env) for _ in range(8)]
    outs = []
    for p in procs:
        o, e = p.communicate(timeout=25)
        assert p.returncode == 0, f"race child rc={p.returncode}: {e}"
        outs.append(o.strip())
    disk = (h / "machine-id").read_text(encoding="utf-8").strip()
    assert re.fullmatch(r"[0-9a-f]{8}", disk) and set(outs) == {disk}, (outs, disk)
    assert not [p for p in h.iterdir() if p.name != "machine-id"], list(h.iterdir())
# 中心身份库 discover/resolve：无效 toml 显式列错、非 TTY 不自动挑多个/零候选，唯一有效候选才自动采用
hleg = work / "home_leg"
hleg.mkdir(parents=True, exist_ok=True)
os.environ["MQTT_AGENT_HOME"] = str(hleg)
leg_dir = work / "bundle_agents"
leg_dir.mkdir(parents=True, exist_ok=True)
toml_text = ('[broker]\nhost = "127.0.0.1"\nport = 1883\nnamespace = "nsl"\n\n'
             '[agent]\nid = "leg1"\nworktree = "w"\n')
(leg_dir / "leg1.toml").write_text(toml_text, encoding="utf-8")
assert (leg_dir / "leg1.toml").is_file()
def _quiet_resolve():
    err = io.StringIO()
    try:
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            return confsel_identity.resolve(None), None, err.getvalue()
    except SystemExit as exc:
        return None, exc.code, err.getvalue()
got, code, err = _quiet_resolve()
assert got is None and code == 2 and "未指定 -c" in err, (got, code, err)
cdir = hleg / "identities" / "nsl"
cdir.mkdir(parents=True, exist_ok=True)
cfile = cdir / "center1.toml"
cfile.write_text(toml_text, encoding="utf-8")
ents = confsel_identity.discover()
assert len(ents) == 1 and Path(ents[0][0]).resolve() == cfile.resolve() and ents[0][1] is not None, ents
got, code, err = _quiet_resolve()
assert code is None and Path(got).resolve() == cfile.resolve(), (got, code, err)
(cdir / "broken.toml").write_text("not = [toml", encoding="utf-8")
ents2 = confsel_identity.discover()
assert len(ents2) == 2 and sum(1 for _, cfg2, e2 in ents2 if cfg2 is None and e2) == 1, ents2
got, code, err = _quiet_resolve()
assert code is None and Path(got).resolve() == cfile.resolve(), (got, code, err)
(cdir / "center2.toml").write_text(toml_text, encoding="utf-8")
got, code, err = _quiet_resolve()
assert got is None and code == 2 and "未指定 -c" in err, (got, code, err)
print("B60_HOME_OK")
'''

_P_JAN_SEND_REG = r'''
import ast, contextlib, io, os, sys, types
from pathlib import Path
from types import SimpleNamespace as NS
code_dir, work = sys.argv[1], Path(sys.argv[2])
sys.path.insert(0, code_dir)
calls = []
spy_jan = types.ModuleType("janitor")
spy_jan.run = lambda *a, **k: calls.append((a, k)) or ([], [])
orig_jan = sys.modules.get("janitor", "__ABSENT__")
sys.modules["janitor"] = spy_jan
try:
    from common_config import Config
    pcfg = Config(host="127.0.0.1", port=1, namespace="pj", agent_id="pj1", worktree="w",
                  home=work / "home")
    # ① 保留模块不通过 janitor.<attr> 属性调用热路径 janitor.run
    for fname in ("agentc_cmds_peers.py", "bus_receiver.py", "confsel_identity.py"):
        _t = ast.parse((Path(code_dir) / fname).read_text(encoding="utf-8"))
        assert not [n for n in ast.walk(_t) if isinstance(n, ast.Attribute)
                    and isinstance(n.value, ast.Name) and n.value.id == "janitor"], fname
    assert calls == [], f"热路径 janitor.run 被调用 {len(calls)} 次"
finally:
    if orig_jan == "__ABSENT__":
        sys.modules.pop("janitor", None)
    else:
        sys.modules["janitor"] = orig_jan
# ③ 交互 register() 撞总线已存在身份 SystemExit(2) 且零文件落盘；正控写入成功
import confsel_register as cr, env_store as es
orig_rb, orig_scan, orig_ask = es.registration_broker, cr._scan_raw, cr._ask_line
try:
    es.registration_broker = lambda **k: {"host": "127.0.0.1", "port": 1, "lines": None,
                                          "profile": "prof", "scan_cfg": pcfg}
    clash_cards = {("ns-uniq", "dup-id"): {"worktree": "other-wt"}}
    cr._scan_raw = lambda sc: (clash_cards, {})
    os.environ["MQTT_AGENT_HOME"] = str(work / "reg_home")
    answers = iter(["ns-uniq", "wt1", "dup-id"])
    cr._ask_line = lambda prompt: next(answers)
    raised = None
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        try:
            cr.register()
        except SystemExit as e:
            raised = e.code
    assert raised == 2, f"交互 register 撞总线未拒: {raised}"
    assert not (cr._identity_target_dir("ns-uniq") / "dup-id.toml").exists()
    cr._scan_raw = lambda sc: ({("ns-uniq", "other-one"): {"worktree": "w2"}}, {})
    answers2 = iter(["ns-uniq", "wt1", "ok-id", "", "", ""])
    cr._ask_line = lambda prompt: next(answers2)
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        p = cr.register()
    assert Path(p).is_file() and Path(p).parent.is_relative_to(work / "reg_home"), p
finally:
    es.registration_broker, cr._scan_raw, cr._ask_line = orig_rb, orig_scan, orig_ask
print("B60_JAN_SEND_REG_OK")
'''

_P_STORE = r'''
import hashlib, sqlite3, sys
from datetime import datetime, timezone
from pathlib import Path
code_dir, work = sys.argv[1], Path(sys.argv[2])
sys.path.insert(0, code_dir)
import store_migrate as sm, common_store as cs
specs = (
    ("_ensure_kind_column", "messages", ("kind",)),
    ("_ensure_full_body_column", "pending_outbox", ("full_body",)),
    ("_ensure_from_ns_column", "messages", ("from_ns",)),
    ("_ensure_delivered_column", "messages", ("delivered_at",)),
    ("_ensure_explicit_column", "pending_outbox", ("explicit",)),
    ("_ensure_settle_columns", "pending_outbox", ("settle_at", "settle_evidence", "settle_source")),
    ("_ensure_pending_phase_columns", "pending_outbox", ("replied_at", "reply_msg_id", "kind")),
)
class Flaky:
    def __init__(self, con, fails): self.con, self.fails, self.alters = con, fails, 0
    def execute(self, sql, *p):
        if sql.lstrip().upper().startswith("ALTER TABLE"):
            self.alters += 1
            if self.fails > 0 or self.fails == -1:
                if self.fails > 0: self.fails -= 1
                raise sqlite3.OperationalError("database is locked")
        return self.con.execute(sql, *p)
    def commit(self): self.con.commit()
def mk_mig_db(tag):
    c = sqlite3.connect(str(work / f"mig-{tag}.db"))
    c.execute("CREATE TABLE messages (id TEXT PRIMARY KEY, received_at TEXT, read INTEGER)")
    c.execute("CREATE TABLE pending_outbox (msg_id TEXT PRIMARY KEY)")
    c.commit(); return c
for i, (fn_name, table, cols) in enumerate(specs):
    fn = getattr(sm, fn_name)
    c = mk_mig_db(f"ok{i}"); fl = Flaky(c, 3); sl = []
    fn(fl, sleep=sl.append)
    got = {r[1] for r in c.execute(f"PRAGMA table_info({table})")}
    assert set(cols) <= got and len(sl) == 3 and fl.alters == 3 + len(cols), (fn_name, sl, fl.alters)
    c.close()
    c2 = mk_mig_db(f"bad{i}"); fl2 = Flaky(c2, -1); sl2 = []
    try:
        fn(fl2, sleep=sl2.append); raise AssertionError("no raise " + fn_name)
    except sqlite3.OperationalError as exc:
        assert fl2.alters == 50 and len(sl2) == 50 and "50" in str(exc), (fn_name, fl2.alters, exc)
    c2.close()
class StubDup:
    def __init__(self, real): self.real, self.calls = real, []
    def execute(self, sql, *p):
        u = sql.upper()
        self.calls.append(u.split()[0] if u.split() else "")
        if u.startswith("PRAGMA"):
            return iter([("id", 0), ("read", 8)])
        if u.startswith("ALTER"):
            raise sqlite3.OperationalError("duplicate column name: delivered_at")
        return self.real.execute(sql, *p)
    def commit(self): self.real.commit()
c = sqlite3.connect(str(work / "dup.db"))
c.execute("CREATE TABLE messages (id TEXT PRIMARY KEY, delivered_at TEXT, received_at TEXT, read INTEGER)")
c.execute("INSERT INTO messages VALUES ('inc', NULL, '2026-01-01T00:00:00', 1)")
c.commit()
st = StubDup(c)
sm._ensure_delivered_column(st, sleep=lambda s: None)
assert "ALTER" in st.calls and "UPDATE" not in st.calls, st.calls
c.close()
st_ok = cs.Store(work / "own" / "inbox.db")
idxs = [[r[2] for r in st_ok.db.execute(f"PRAGMA index_info({r[1]})")]
        for r in st_ok.db.execute("PRAGMA index_list(messages)")]
assert any(c and c[0] == "received_at" for c in idxs), idxs
spec = [("m1", "2026-12-26T11:59:59+08:00", "inbox"), ("m2", "2026-12-26T12:00:00+08:00", "inbox"),
        ("m3", "2026-12-26T04:00:01Z", "inbox"), ("m4", "2026-12-26T05:00:00Z", "result"),
        ("m5", "2026-12-26T06:00:00+00:00", "inbox")]
for mid, ra, via in spec:
    st_ok.db.execute("INSERT INTO messages (id, ts, sender, recipient, body, via, received_at, read)"
                     " VALUES (?,?,?,?,?,?,?,0)", (mid, ra, "p", "me", mid, via, ra))
st_ok.db.commit()
got, total, ni, nr = st_ok.since(datetime(2026, 12, 26, 4, 0, tzinfo=timezone.utc), limit=2)
assert [r[0] for r in got] == ["m4", "m5"] and (total, ni, nr) == (4, 3, 1), (got, total, ni, nr)
for mid, ra in [("g1", "2026-12-26T11:59:59+08:00"), ("g2", "2026-12-26T12:00:00+08:00"),
                ("g3", "2026-12-26T04:30:00Z")]:
    st_ok.add_group_message({"id": mid * 11, "body": mid, "ts": ra, "from": "p"}, room="default")
    st_ok.db.execute("UPDATE group_messages SET received_at=? WHERE id=?", (ra, mid * 11))
st_ok.db.commit()
h, ht = st_ok.group_history("default", limit=1, since="2026-12-26T04:00:00Z")
assert ht == 2 and [x["body"] for x in h] == ["g3"], (ht, h)
h2, ht2 = st_ok.group_history("default", limit=10, since="2026-12-26T04:00:00Z")
assert [x["body"] for x in h2] == ["g2", "g3"] and ht2 == 2, (ht2, h2)
st_ok.close()
legacy = work / "legacy_old.db"
c = sqlite3.connect(str(legacy))
c.execute("CREATE TABLE messages (id TEXT PRIMARY KEY)")
c.commit(); c.close()
snap = lambda: (hashlib.sha256(legacy.read_bytes()).hexdigest(),
                {p.name for p in legacy.parent.iterdir() if p.name.startswith(legacy.name)})
s0 = snap()
st0 = cs.Store(legacy, migrate=False)
try:
    st0.advance_group_cursor("default", 3)
    raise AssertionError("advance_group_cursor 缺表仍假成功")
except sqlite3.OperationalError:
    pass
assert st0.get_group_cursor("default") == 0
assert st0.group_messages_after("default", 0) == []
assert st0.count_group_messages_after("default", 0) == 0
assert st0.group_history("default") == ([], 0)
assert st0.lookup_group_message("a" * 32) is None
assert st0.add_group_message({"id": "a" * 32, "body": "x"}) == (False, 0)
assert st0.prune_group_messages() == 0
st0.close()
assert snap() == s0, "migrate=False 改了库文件/旁车文件"
print("B60_STORE_OK")
'''

_P_MQTT_TLS = r'''
import os, socket, ssl, subprocess, sys, time
from pathlib import Path
from types import SimpleNamespace as NS
import paho.mqtt.client as mqtt_mod
code_dir = sys.argv[1]
sys.path.insert(0, code_dir)
import mqtt_conn as mc, env_store as es
for u, exp in (("tls://localhost", ("tls", 8883, "")), ("mqtts://localhost", ("mqtts", 8883, "")),
               ("tls://localhost:9999", ("tls", 9999, ""))):
    ep = mc.parse_broker_url(u)
    assert (ep.scheme, ep.port, ep.ws_path) == exp, (u, ep)
for bad in ("tls://localhost/mqtt", "mqtts://localhost/m", "tls://localhost?a=1"):
    try:
        mc.parse_broker_url(bad)
        raise AssertionError(f"非法 URL 未拒: {bad}")
    except ValueError:
        pass
os.environ["MQTT_AGENT_HOME"] = str(Path(sys.argv[2]) / "env_home")
FIX = Path(sys.argv[3])
CA = str(FIX / "ca.crt")
base_cfg = dict(host="localhost", port=8883, broker_profile="", broker_url="tls://localhost:8883",
                broker_ca_cert=CA, broker_client_cert="", broker_client_key="",
                broker_username="", broker_password_file="", broker_password_env="", keepalive=30)
cfg = NS(**base_cfg)
c = mc.make_client(cfg, client_id="t1")
ctx = getattr(c, "_ssl_context", None)
assert ctx is not None and ctx.verify_mode == ssl.CERT_REQUIRED and getattr(c, "_tls_insecure", True) is False
disp = mc.redact_broker_display(cfg)
assert "/mqtt" not in disp and disp.startswith("tls://"), disp
c_sysca = mc.make_client(NS(**{**base_cfg, "broker_ca_cert": ""}), client_id="t2")
ctx2 = getattr(c_sysca, "_ssl_context", None)
assert ctx2 is not None and ctx2.verify_mode == ssl.CERT_REQUIRED and c_sysca._tls_insecure is False
for sch in ("tcp", "ws"):
    try:
        mc.make_client(NS(**{**base_cfg, "broker_url": f"{sch}://localhost:1883"}), client_id="bad")
        raise AssertionError(f"{sch} 传证书未拒")
    except ValueError:
        pass
assert es._validate_profile({"url": "tls://localhost:8883", "ca_cert": CA}, "ptls")["port"] == 8883
assert es._validate_profile({"url": "mqtts://localhost:8883", "ca_cert": CA}, "pm")["ca_cert"] == CA
try:
    es._validate_profile({"url": "tcp://localhost:1883", "ca_cert": CA}, "ptcp")
    raise AssertionError("env_store tcp 带证书未拒")
except ValueError:
    pass
seen_to = []
real_sc = mqtt_mod.socket.create_connection
def spy_sc(addr, timeout=None, *a, **k):
    seen_to.append(timeout)
    raise socket.timeout("simulated SYN blackhole")
mqtt_mod.socket.create_connection = spy_sc
try:
    bh_cfg = NS(**{**base_cfg, "broker_url": "tcp://192.0.2.1:1883", "broker_ca_cert": ""})
    c2 = mc.make_client(bh_cfg, client_id="bh")
    t0 = time.monotonic()
    res = mc.connect_and_wait(c2, bh_cfg, timeout=1.2)
    dt = time.monotonic() - t0
    assert res.code == mc.CONN_NET_UNREACHABLE and not res.ok, res
    assert seen_to and abs(seen_to[0] - 1.2) < 1e-6, f"connect_timeout 未下传 1.2: {seen_to}"
    assert dt < 2.5, f"建连超时耗时不达标: {dt:.3f}s"
finally:
    mqtt_mod.socket.create_connection = real_sc
assert socket.getdefaulttimeout() is None, "禁改全局 socket 默认超时"
port = int(sys.argv[5])
conf_p = Path(sys.argv[6])
conf_p.write_text(f"listener {port} 127.0.0.1\nprotocol mqtt\nallow_anonymous true\n"
                  f"certfile {FIX / 'srv.crt'}\nkeyfile {FIX / 'srv.key'}\n", encoding="utf-8")
lf = open(conf_p.with_suffix(".log"), "w", encoding="utf-8")
proc = subprocess.Popen([sys.argv[4], "-c", str(conf_p), "-v"], stdout=lf, stderr=subprocess.STDOUT)
try:
    end, up = time.monotonic() + 6, False
    while time.monotonic() < end and not up:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.3):
                up = True
        except OSError:
            time.sleep(0.05)
    assert up, "mosquitto TLS listener 未启动"
    for sch in ("tls", "mqtts"):
        c_cfg = NS(**{**base_cfg, "broker_url": f"{sch}://localhost:{port}"})
        cl = mc.make_client(c_cfg, client_id=f"ok-{sch}-{port}", reconnect_on_failure=False)
        r = mc.connect_and_wait(cl, c_cfg, timeout=4.0)
        assert r.ok and r.code == mc.CONN_OK, (sch, r)
        cl.disconnect(); cl.loop_stop()
    noca_cfg = NS(**{**base_cfg, "broker_url": f"tls://localhost:{port}", "broker_ca_cert": ""})
    ncl = mc.make_client(noca_cfg, client_id="noca-1", reconnect_on_failure=False)
    nr = mc.connect_and_wait(ncl, noca_cfg, timeout=4.0)
    assert not nr.ok and nr.code == mc.CONN_TLS_CERT_INVALID, nr
finally:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except Exception:
        proc.kill(); proc.wait(timeout=5)
    lf.close()
print("B60_TLS_OK")
'''

_P_PRE21 = r'''
import contextlib, hashlib, io, json, os, subprocess, sys, threading, uuid
from pathlib import Path
from types import SimpleNamespace as NS
code_dir, work = sys.argv[1], Path(sys.argv[2])
sys.path.insert(0, code_dir)
import contextlib, hashlib, io, json, os, subprocess, sys, threading, uuid
from pathlib import Path
from types import SimpleNamespace as NS
code_dir, work = sys.argv[1], Path(sys.argv[2])
sys.path.insert(0, code_dir)
import confsel_identity as ci
import common_store as cs
from common_config import Config
cfg = Config(host="127.0.0.1", port=int(sys.argv[3]), namespace="pn", agent_id="me21",
             worktree="w", home=work / "h21")
toml_dir = Path(cfg.home) / "identities" / cfg.namespace
toml_dir.mkdir(parents=True, exist_ok=True)
tfile = toml_dir / "me21.toml"
tfile.write_text('home = "' + str(cfg.home).replace("\\", "/") + '"\n\n'
                 '[broker]\nhost = "127.0.0.1"\nport = ' + str(cfg.port) + '\nnamespace = "pn"\n\n'
                 '[agent]\nid = "me21"\nworktree = "w"\nmode = "pull"\n', encoding="utf-8")
sig0 = (hashlib.sha256(tfile.read_bytes()).hexdigest(), tfile.stat().st_mtime_ns)
_env_ro = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", MQTT_AGENT_HOME=str(cfg.home))
_env_ro.pop("PYTHONPATH", None)
r = subprocess.run([sys.executable, "-B", str(Path(code_dir) / "agentc.py"),
                    "-c", str(tfile), "doctor", "--json"], cwd=str(work), capture_output=True, text=True, timeout=30, env=_env_ro)
assert "Traceback" not in (r.stderr or ""), (r.returncode, (r.stderr or "")[-300:])
assert (hashlib.sha256(tfile.read_bytes()).hexdigest(), tfile.stat().st_mtime_ns) == sig0, "只读 CLI 改写了 TOML"
ci.reconcile_machine_snapshot(tfile, quiet=True)
assert 'machine = "' in tfile.read_text(encoding="utf-8"), "reconcile_machine_snapshot 本体写回丢失"
assert not list(toml_dir.glob(".machine-snap-*")), "原子写临时文件未清"
# 保留并发核查：共享 Store 多线程重复投递（同 id）去重且零异常
s2 = cs.Store(work / "conc_db" / "inbox.db")
cids = [uuid.uuid4().hex for _ in range(4)]
cerr = []
def worker_conc():
    try:
        for _ in range(4):
            for mid in cids:
                s2.add({"id": mid, "ts": "2026-12-26T10:00:00+08:00",
                        "from": "p", "to": "me21", "body": "b"}, via="inbox")
    except Exception as exc:
        cerr.append(repr(exc))
ths = [threading.Thread(target=worker_conc) for _ in range(8)]
for t in ths:
    t.start()
for t in ths:
    t.join(20)
assert not cerr and not any(t.is_alive() for t in ths), cerr
cnts = s2.db.execute("SELECT id, COUNT(*) FROM messages GROUP BY id").fetchall()
assert len(cnts) == 4 and all(c == 1 for _, c in cnts), cnts
s2.close()
print("B60_PRE21_OK")
'''


def _run_probe(code_dir: Path, src: str, work: Path, extra: tuple = (),
               timeout: float = 90.0) -> tuple[int, str]:
    work.mkdir(parents=True, exist_ok=True)
    private_tmp = work / "tmp"
    private_tmp.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", PYTHONIOENCODING="utf-8",
               TEMP=str(private_tmp), TMP=str(private_tmp), MQTT_AGENT_HOME=str(work / "_mhome"))
    env.pop("PYTHONPATH", None)
    r = subprocess.run(
        [sys.executable, "-B", "-I", "-X", "utf8", "-c", src, str(code_dir), str(work), *[str(x) for x in extra]],
        cwd=str(work), env=env, capture_output=True, text=True,
        encoding="utf-8", errors="replace", timeout=timeout, input="")
    return r.returncode, (r.stdout or "") + (r.stderr or "")


def _static_guards() -> None:
    # V-1-1① 非豁免模块 AST 0 旧栈倒挂（webui_* 侧归 T2 合流后终验）
    forbidden = {"mcp_" + "stdio", "mcp_" + "stdio_bus", "mcp_" + "stdio_tools",
                 "hoo" + "ks", "agentd_" + "receiver", "agentc_" + "cmds_mcp",
                 "comm" + "on", "conf" + "sel", "pu" + "ll", "agent" + "d"}
    retained = ("bus_receiver.py", "wake_render.py", "mcp_tool_common.py", "bus_ops.py",
                "agentc_cmds_bus.py", "agentc_wake_wait.py", "agentc_cmds_peers.py",
                "common_store.py", "common_config.py",
                "common_proto.py", "confsel_bundle.py", "confsel_identity.py",
                "store_migrate.py", "store_group.py", "store_pending.py")
    for rel in retained:
        assert (APP_DIR / rel).is_file(), f"保留模块缺失 {rel}"
        tree = ast.parse((APP_DIR / rel).read_text(encoding="utf-8"))
        mods = set()
        for n in ast.walk(tree):
            if isinstance(n, ast.ImportFrom) and n.level == 0 and n.module:
                mods.add(n.module.split(".")[0])
            elif isinstance(n, ast.Import):
                mods.update(a.name.split(".")[0] for a in n.names)
        assert not (mods & forbidden), f"{rel} 仍倒挂引用 {sorted(mods & forbidden)}"
    mtc_tree = ast.parse((APP_DIR / "mcp_tool_common.py").read_text(encoding="utf-8"))
    mtc_mods = {n.module.split(".")[0] for n in ast.walk(mtc_tree)
                if isinstance(n, ast.ImportFrom) and n.level == 0 and n.module}
    assert not (mtc_mods & forbidden) and not any(m.startswith("v2_") for m in mtc_mods), mtc_mods

    # V-1-2④ T1 侧（非 webui_*.py）全 AST（含函数体）ImportFrom("common") == 0
    for p in APP_DIR.rglob("*.py"):
        if p.name.startswith("webui_"):
            continue
        old_facade = "comm" + "on"
        cnt = sum(1 for n in ast.walk(ast.parse(p.read_text(encoding="utf-8")))
                  if isinstance(n, ast.ImportFrom) and n.module == old_facade and n.level == 0)
        assert cnt == 0, f"{p.name} 仍有 {cnt} 处旧 facade import"

    def _ast_defs(path: Path):
        t = ast.parse(path.read_text(encoding="utf-8"))
        fns = {n.name for n in ast.walk(t) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
        cls = {n.name for n in ast.walk(t) if isinstance(n, ast.ClassDef)}
        stores = {n.id for n in ast.walk(t) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
        return fns, cls, stores
    br_fns, _, _ = _ast_defs(APP_DIR / "bus_receiver.py")
    assert {"parse_object_payload", "publish_reply", "wrap_manual_ack", "guard_message_callback"} <= br_fns, br_fns
    wr_fns, _, _ = _ast_defs(APP_DIR / "wake_render.py")
    assert {"_im_label", "render_im_items", "render_group_wake_block"} <= wr_fns, wr_fns
    mtc_fns, mtc_cls, mtc_stores = _ast_defs(APP_DIR / "mcp_tool_common.py")
    assert {"_peer_view", "brief_payload", "_trim"} <= mtc_fns and "ToolError" in mtc_cls, (mtc_fns, mtc_cls)
    assert "TOOLS" not in mtc_stores and "BusError" not in mtc_cls, (sorted(mtc_stores), mtc_cls)
    # 行为等价断言（替代源码字面量锚；原三处字面量均落于下列真实调用）
    import bus_receiver as _br_mod, wake_render as _wr_mod, mcp_tool_common as _mtc_mod
    _errs: list[str] = []
    assert _br_mod.parse_object_payload(b'{"a": 1}', topic="t", on_error=_errs.append) == {"a": 1} and not _errs
    assert _br_mod.parse_object_payload(b"[1,2]", topic="t", on_error=_errs.append) is None and _errs and "非对象" in _errs[-1]
    _items, _txt = _wr_mod.render_im_items([{"id": "a" * 32, "from": "p", "body": "b", "chat": "broadcast"}])
    assert "(多目标私信)" in _txt, _txt
    from datetime import datetime as _dt, timedelta as _td, timezone as _tz
    from types import SimpleNamespace as _NS
    _pv = _mtc_mod._peer_view(_NS(heartbeat_seconds=300, status_ttl_hours=24), ("n", "x"),
                              {"name": "x", "machine": "old-card"},
                              {"status": "online", "machine": "live-new",
                               "timestamp": (_dt.now(_tz.utc) + _td(seconds=120)).isoformat()})
    assert _pv["heartbeat_age_s"] == 0 and _pv["machine"] == "live-new", _pv
    cs_src = (APP_DIR / "common_store.py").read_text(encoding="utf-8")
    import common_store as _cs_mod, store_pending as _sp_mod
    assert issubclass(_cs_mod.Store, _sp_mod.StorePendingMixin)
    import tempfile as _tf
    with _tf.TemporaryDirectory(prefix="b60-wal-") as _td:
        _st_w = _cs_mod.Store(Path(_td) / "wal-behavior.db")
        try:
            assert str(_st_w.db.execute("PRAGMA journal_mode").fetchone()[0]).lower() == "wal"
            _st_w.add({"id": "wal-b1", "ts": "t", "from": "x", "body": "b", "received_at": "t", "via": "inbox"})
            assert _st_w.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 1
        finally:
            _st_w.db.close()
        _wdb = Path(_td) / "no-migrate.db"
        _c = sqlite3.connect(str(_wdb)); _c.execute("CREATE TABLE messages (id TEXT PRIMARY KEY)"); _c.commit(); _c.close()
        _st_nm = _cs_mod.Store(_wdb, migrate=False)
        try:
            assert [r[1] for r in _st_nm.db.execute("PRAGMA table_info(messages)")] == ["id"]
        finally:
            _st_nm.db.close()
    import common_config as _cc
    assert hasattr(_cc, "DEFAULT_HOME") and isinstance(getattr(_cc, "MQTT_AGENT_VERSION", None), str) and _cc.MQTT_AGENT_VERSION

    nlines = lambda p: len(Path(p).read_bytes().splitlines())
    assert nlines(Path(__file__)) <= 800

    import confsel_bundle as cb
    vals = set(cb.BUNDLE_MANIFEST.values())
    df_text = (REPO_ROOT / "deploy" / "Dockerfile").read_text(encoding="utf-8")
    for m in ("bus_receiver.py", "wake_render.py", "mcp_tool_common.py"):
        assert f"code/{m}" in vals and f"code/{m}" in df_text, f"预登记漏 {m}"


def _ast_mut_tool_common(src: str) -> tuple[str, int]:
    tree = ast.parse(src); hits = 0
    for fn in ast.walk(tree):
        if isinstance(fn, ast.FunctionDef) and fn.name == "_peer_view":
            for node in ast.walk(fn):
                if isinstance(node, ast.Dict):
                    for i, k in enumerate(node.keys):
                        if isinstance(k, ast.Constant) and k.value == "machine":
                            node.values[i] = ast.parse('(card or {}).get("machine") or ""', mode="eval").body
                            hits += 1
    ast.fix_missing_locations(tree)
    return ast.unparse(tree), hits


def _ast_mut_store_migrate(src: str) -> tuple[str, int]:
    tree = ast.parse(src); hits = 0
    for node in ast.walk(tree):
        if (isinstance(node, ast.If) and isinstance(node.test, ast.BoolOp)
                and isinstance(node.test.op, ast.And) and len(node.test.values) == 2):
            names = {v.id for v in node.test.values if isinstance(v, ast.Name)}
            if names == {"altered_first", "post_sql"}:
                node.test = ast.Name(id="post_sql", ctx=ast.Load()); hits += 1
    ast.fix_missing_locations(tree)
    return ast.unparse(tree), hits


def _ast_mut_mqtt_conn(src: str) -> tuple[str, int]:
    class _T(ast.NodeTransformer):
        hits = 0

        def visit_Assign(self, node):
            self.generic_visit(node)
            t = node.targets[0] if len(node.targets) == 1 else None
            if (isinstance(t, ast.Attribute) and isinstance(t.value, ast.Name)
                    and t.value.id == "client" and t.attr == "connect_timeout"
                    and isinstance(node.value, ast.Name) and node.value.id == "ct"):
                self.hits += 1
                return ast.copy_location(ast.Pass(), node)
            return node
    tree = ast.parse(src); tf = _T(); tf.visit(tree)
    ast.fix_missing_locations(tree)
    return ast.unparse(tree), tf.hits


def _red_anchors(env) -> None:
    """3 组轻量未门控红锚：基线绿 → AST 变异必红 → 还原必绿（纯 Python 子进程）。"""
    mut_code = Path(env.tmp) / "b60_ra_code"
    if mut_code.exists():
        shutil.rmtree(mut_code)
    shutil.copytree(APP_DIR, mut_code, ignore=shutil.ignore_patterns("__pycache__"))
    probes = [
        ("mcp_tool_common.py", _ast_mut_tool_common,
         "import sys; sys.path.insert(0, sys.argv[1])\n"
         "import mcp_tool_common as m\n"
         "from types import SimpleNamespace as NS\n"
         "from datetime import datetime, timezone\n"
         "cfg = NS(heartbeat_seconds=300, status_ttl_hours=24)\n"
         "v = m._peer_view(cfg, ('n', 'x'), {'machine': 'old-card'},"
         " {'status': 'online', 'machine': 'live-new', 'timestamp': datetime.now(timezone.utc).isoformat()})\n"
         "assert v['machine'] == 'live-new', v\n"
         "assert set(v) == set('id namespace state liveness ghost heartbeat_age_s machine worktree'.split())\n"),
        ("store_migrate.py", _ast_mut_store_migrate,
         "import sys, sqlite3, tempfile\nfrom pathlib import Path\n"
         "sys.path.insert(0, sys.argv[1])\n"
         "import store_migrate as sm\n"
         "tmp = Path(tempfile.mkdtemp(dir=sys.argv[2]))\n"
         "c = sqlite3.connect(str(tmp / 'd.db'))\n"
         "c.execute('CREATE TABLE messages (id TEXT PRIMARY KEY, delivered_at TEXT, received_at TEXT, read INTEGER)')\n"
         "c.execute(\"INSERT INTO messages VALUES ('i', NULL, '2026-01-01', 1)\")\n"
         "c.commit()\nseen = []\n"
         "class S:\n"
         "    def execute(self, sql, *p):\n"
         "        u = sql.upper()\n"
         "        if u.startswith('PRAGMA'): return iter([('id', 0)])\n"
         "        seen.append(u.split()[0])\n"
         "        if u.startswith('ALTER'): raise sqlite3.OperationalError('duplicate column name: delivered_at')\n"
         "        return c.execute(sql, *p)\n"
         "    def commit(self): c.commit()\n"
         "sm._ensure_delivered_column(S(), sleep=lambda s: None)\n"
         "assert 'UPDATE' not in seen, seen\n"),
        ("mqtt_conn.py", _ast_mut_mqtt_conn,
         "import sys, socket\nsys.path.insert(0, sys.argv[1])\n"
         "import mqtt_conn as mc, paho.mqtt.client as m\n"
         "from types import SimpleNamespace as NS\nseen = []\n"
         "real_sc = m.socket.create_connection\n"
         "def fake_sc(addr, timeout=None, *a, **k):\n"
         "    seen.append(timeout)\n"
         "    raise socket.timeout('t')\n"
         "m.socket.create_connection = fake_sc\n"
         "cfg = NS(broker_url='tcp://192.0.2.1:1883', host='192.0.2.1', port=1883, broker_profile='',"
         " broker_ca_cert='', broker_client_cert='', broker_client_key='', broker_username='',"
         " broker_password_file='', broker_password_env='', keepalive=30)\n"
         "try:\n"
         "    c = mc.make_client(cfg, client_id='ra3')\n"
         "    r = mc.connect_and_wait(c, cfg, timeout=1.2)\n"
         "finally:\n"
         "    m.socket.create_connection = real_sc\n"
         "assert r.code == mc.CONN_NET_UNREACHABLE and seen and abs(seen[0] - 1.2) < 1e-6, (r.code, seen)\n"),
    ]
    try:
        for idx, (fname, mfn, probe) in enumerate(probes):
            target = mut_code / fname
            orig = (APP_DIR / fname).read_text(encoding="utf-8")
            mutated, hits = mfn(orig)
            assert hits == 1 and mutated != orig, f"{fname} AST 变异未命中（hits={hits}）"
            wdir = Path(env.tmp) / f"ra{idx}_w"
            rc, out = _run_probe(mut_code, probe, wdir)
            expect(rc == 0, f"{fname} 红锚基线未绿: {out[-500:]}")
            try:
                target.write_text(mutated, encoding="utf-8")
                rc, _ = _run_probe(mut_code, probe, wdir)
                expect(rc != 0, f"{fname} 变异后未翻红（改错不红）")
            finally:
                target.write_text(orig, encoding="utf-8")
            rc, out = _run_probe(mut_code, probe, wdir)
            expect(rc == 0, f"{fname} 还原后未回绿: {out[-400:]}")
    finally:
        shutil.rmtree(mut_code, ignore_errors=True)


def case_b60_decouple_and_store(env) -> None:
    work = Path(env.tmp) / "b60-ds-work"
    work.mkdir(parents=True, exist_ok=True)
    _static_guards()

    for probe, sub, tag, marker in (
        (_P_KERNEL, "kernel", "V-1-1", "B60_KERNEL_OK"),
        (_P_HOME, "home", "V-1-2", "B60_HOME_OK"),
        (_P_JAN_SEND_REG, "jan_send_reg", "V-1-3", "B60_JAN_SEND_REG_OK"),
        (_P_STORE, "store", "V-1-4", "B60_STORE_OK"),
    ):
        rc, out = _run_probe(APP_DIR, probe, work / sub)
        expect(rc == 0 and marker in out, f"{tag} 探针失败: {out[-1500:]}")

    mosq = shutil.which("mosquitto") or shutil.which("mosquitto.exe")
    if not mosq:
        for cand in (r"C:\Program Files\mosquitto\mosquitto.exe", "/usr/sbin/mosquitto", "/usr/bin/mosquitto"):
            if Path(cand).is_file():
                mosq = cand
                break
    expect(bool(mosq), "未找到 mosquitto（V-3-1 本地 TLS 桩测试需要）")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        tls_port = s.getsockname()[1]
    fix = REPO_ROOT / "tests" / "fixtures" / "tls"
    twork = work / "tls"
    twork.mkdir(parents=True, exist_ok=True)
    rc, out = _run_probe(APP_DIR, _P_MQTT_TLS, twork,
                         extra=(fix, mosq, tls_port, twork / "tls.conf"))
    expect(rc == 0 and "B60_TLS_OK" in out, f"V-3-1 TLS/超时探针失败: {out[-1500:]}")

    rc, out = _run_probe(APP_DIR, _P_PRE21, work / "pre21", extra=(env.port,))
    expect(rc == 0 and "B60_PRE21_OK" in out, f"V-6-1 PRE-21 探针失败: {out[-1800:]}")

    _red_anchors(env)
    print("[b60-decouple-and-store] V-1-1/2/3(T1侧)/V-1-4①②③/V-3-1①②③/V-6-1①–⑤ + 3 组红锚全绿")
