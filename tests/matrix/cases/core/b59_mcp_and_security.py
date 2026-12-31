"""b59-mcp-and-security：批59 T2/T3 契约（MCP include_read/msg_id + _TO + 脱敏；
OAuth probe/revoke 桶；events/purge-preview 校验；SSE 上限/resync；Cookie Secure）。"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR, ASSETS_DIR, HERE
from matrix.ports import _free_port

_PROBE = r'''
import io, json, os, ssl, sys, threading
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlencode

code = sys.argv[1]
sys.path.insert(0, code)


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


def err_code(o):
    e = o.get("error") if isinstance(o, dict) else None
    return e.get("code") if isinstance(e, dict) else e


tmp = Path(sys.argv[2]); tmp.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------- R-3 MCP
from webui_archive import Archive
from webui_mcp_tools import CLOUD_TOOLS, dispatch_cloud_tool
import mcp_tool_common as MT
import webui_delivery as WD
from common_proto import PersistError

arc = Archive(tmp / "archive.db"); arc.upsert_seat("demo", "alice", "card", '{"name":"alice"}'); arc.upsert_seat("demo", "bob", "card", '{"name":"bob"}')
arc.ensure_seat_if_absent("demo", "alice"); arc.ensure_seat_if_absent("demo", "bob")
A1, A2, BOB = "a" * 32, "b" * 32, "c" * 32
arc.add_message({"id": A1, "ts": "t1", "from": "peer", "to": "alice",
                 "body": "ALICE-1"}, ns="demo", topic="t", direction="inbox",
                from_ns="demo")
arc.add_message({"id": A2, "ts": "t2", "from": "peer", "to": "alice",
                 "body": "ALICE-2"}, ns="demo", topic="t", direction="inbox",
                from_ns="demo")
arc.add_message({"id": BOB, "ts": "t3", "from": "peer", "to": "bob",
                 "body": "BOB-SECRET"}, ns="demo", topic="t", direction="inbox",
                from_ns="demo")
arc.mcp_mark_read("demo", "alice", A2)


class Connected:
    def is_set(self):
        return True


class FailClient:
    def publish(self, *a, **k):
        raise RuntimeError("SECRET /tmp/leak")


gw_c = SimpleNamespace(archive=arc, _hidden_ns=set(), connected=Connected(),
                       _client=FailClient(), instance_id="local", wake=None,
                       args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1))


def cloud(name, args, ctx=None):
    merged = dict(args or {})
    merged.setdefault("agent", "demo/alice")
    return dispatch_cloud_tool(gw_c, ctx or {}, name, merged)


# 4 工具强 Schema（消费 v2_contract.V2_MCP_TOOLS）
to_schema = {"type": "array", "items": {"type": "string"},
             "description": "收件人数组（禁空）；同 space 可省 `<ns>/`，`self` 指本席；与 `room` 互斥。"}
expect(len(CLOUD_TOOLS) == 4
       and [t["name"] for t in CLOUD_TOOLS] == ["bus_send", "bus_brief",
                                                "bus_query", "bus_doctor"],
       f"cloud schema 工具面错：{[t.get('name') for t in CLOUD_TOOLS]}")
bus_send_s = next(t for t in CLOUD_TOOLS if t["name"] == "bus_send")
bus_query_s = next(t for t in CLOUD_TOOLS if t["name"] == "bus_query")
expect(all("agent" in (t["inputSchema"].get("required") or [])
           and "outputSchema" not in t and t.get("description")
           for t in CLOUD_TOOLS), "cloud schema agent/description/outputSchema 漂移")
expect(bus_send_s["inputSchema"]["properties"]["to"]["type"] == "array"
       and bus_send_s["inputSchema"]["properties"]["to"].get("items") == {"type": "string"}
       and bus_query_s["inputSchema"]["properties"]["scope"]["enum"]
       == ["messages", "group", "seats", "outbox"]
       and "ack_token" not in bus_query_s["inputSchema"]["properties"],
       "cloud schema to/scope 漂移")
# 共享内核 mcp_tool_common：1.x 旧 7 工具壳已物理删除，保留纯内核函数且零 v2_* 反向 import
import ast as _ast
expect(not hasattr(MT, "TOOLS") and not hasattr(MT, "TOOL_NAMES") and not hasattr(MT, "BusError")
       and all(callable(getattr(MT, fn, None)) for fn in ("brief_payload", "_peer_view", "_trim")),
       "mcp_tool_common 未按批67删 1.x 旧壳或缺保留内核函数")
_mtc_ast = _ast.parse(Path(MT.__file__).read_text(encoding="utf-8"))
expect(not any((isinstance(n, _ast.ImportFrom) and (n.module or "").startswith("v2_"))
               or (isinstance(n, _ast.Import) and any(a.name.startswith("v2_") for a in n.names))
               for n in _ast.walk(_mtc_ast)), "mcp_tool_common 严禁反向 import v2_*")
expect(bus_send_s["inputSchema"]["properties"]["to"] == to_schema, "bus_send.to schema 漂移")

# bus_brief 固定精简（传 compact 报 invalid_args；调用即自动标读 A1）
r_bad, err_bad = cloud("bus_brief", {"compact": True})
expect(err_bad and r_bad["error"]["code"] == "invalid_args", f"已删 compact 未拒：{r_bad}")
r, err = cloud("bus_brief", {})
expect(not err and r["ok"] is True and r["unread"]["count"] == 1
       and [i["id"] for i in r["unread"]["items"]] == [A1]
       and "ack_token" not in r and "ack_applied" not in r, f"cloud brief regression: {r}")
expect(set(r["self"]) == {"name", "space"} and r["self"]["name"] == "alice" and r["self"]["space"] == "demo",
       f"cloud brief self: {r['self']}")

# bus_query messages：只读、include_read、limit、msg_id 无侧信道、多命中（A1 已被 brief 标读）
q, err = cloud("bus_query", {"scope": "messages", "include_read": True})
expect(not err and q["ok"] is True and q["count"] == 2
       and {i["id"]: i["read"] for i in q["items"]} == {A1: True, A2: True},
       f"cloud query include_read: {q}")
q_nr, err = cloud("bus_query", {"scope": "messages", "include_read": False})
expect(not err and q_nr["count"] == 0 and q_nr["items"] == [],
       f"cloud query include_read=false（brief 已自动标读）：{q_nr}")
q_lim, err = cloud("bus_query", {"scope": "messages", "limit": 1})
expect(not err and len(q_lim["items"]) == 1 and q_lim["count"] == 2
       and q_lim["items"][0]["id"] == A2, f"cloud query limit: {q_lim}")
for mid in (A2, A2[:8]):
    q1, err = cloud("bus_query", {"scope": "messages", "msg_id": mid})
    expect(not err and q1["single"] is True and q1["count"] == 1
           and q1["items"][0]["id"] == A2 and q1["items"][0]["read"] is True
           and "SECRET" not in json.dumps(q1),
           f"cloud msg_id {mid[:8]}: {q1}")
q_other, _ = cloud("bus_query", {"scope": "messages", "msg_id": BOB})
q_none, _ = cloud("bus_query", {"scope": "messages", "msg_id": "f" * 32})
expect(q_other == q_none and q_other["items"] == [] and q_other["count"] == 0,
       f"cloud cross-seat existence side channel: {q_other} vs {q_none}")
AMB1, AMB2 = "deadbeef" + "0" * 24, "deadbeef" + "1" * 24
for mid in (AMB1, AMB2):
    arc.add_message({"id": mid, "ts": "t9", "from": "peer", "to": "alice",
                     "body": mid}, ns="demo", topic="t", direction="inbox")
arc.db.commit()
amb, amb_err = cloud("bus_query", {"scope": "messages", "msg_id": "deadbeef"})
expect(amb_err and amb["error"]["code"] == "ambiguous_target"
       and amb["error"].get("hint"), f"cloud ambiguous msg_id: {amb}")

# 云 send 脱敏（逐项失败仍零明文）
sout, serr = cloud("bus_send", {"to": ["demo/bob"], "body": "hi"})
expect(serr and sout.get("ok") is False
       and sout.get("error", {}).get("code") == "broker_unavailable"
       and sout.get("results") and "SECRET" not in json.dumps(sout),
       f"cloud send redaction: {sout}")

# bus_doctor auth_ctx 透传（OAuth 模式 / client_id 真实）
doc, derr = cloud("bus_doctor", {}, ctx={
    "machine": "m1", "token_id": "t1", "auth_mode": "oauth",
    "client_id": "cid-x", "node_name": "n1"})
expect(not derr and doc["auth"]["mode"] == "oauth"
       and doc["auth"]["client_id"] == "cid-x"
       and doc["seat"]["agent"] == "demo/alice"
       and not __import__("re").search(r"[0-9a-f]{64}", json.dumps(doc)),
       f"cloud doctor auth_ctx: {doc}")
# webui_delivery 脱敏 + PersistError 透传
class Info:
    def wait_for_publish(self, timeout=None):
        pass


class PubFail:
    def publish(self, *a, **k):
        raise RuntimeError("SECRET /tmp/leak")


class PubOk:
    def publish(self, *a, **k):
        return Info()


class BadStore:
    def record_pending(self, *a, **k):
        raise RuntimeError("SECRET /tmp/leak")


d = object.__new__(WD.DeliveryMixin)
d.public_ns = "public"
d.pool = {"public": SimpleNamespace(
    agent_cfg=SimpleNamespace(agent_id="webui-gateway", namespace="public"),
    store=BadStore())}
d.connected = threading.Event(); d.connected.set()
d.args = SimpleNamespace(broker_host="127.0.0.1", broker_port=1883)
d._known_ns = {"demo"}
d.archive = SimpleNamespace(get_seat=lambda *a: {}, get_message=lambda *a: None)
d.hub = SimpleNamespace(publish=lambda *a, **k: None)
d._client = PubFail()
code1, o1 = d.send("demo", "bob", "hi", None)
expect(code1 == 500 and err_code(o1) == "publish-failed"
       and "SECRET" not in json.dumps(o1), f"send publish redaction: {o1}")
d._client = PubOk()
code2, o2 = d.send("demo", "bob", "hi", None)
expect(code2 == 500 and err_code(o2) == "pending-record-failed"
       and "SECRET" not in json.dumps(o2), f"send pending redaction: {o2}")
dg = object.__new__(WD.DeliveryMixin)
dg.public_ns = "public"
dg.pool = {"public": SimpleNamespace(
    agent_cfg=SimpleNamespace(agent_id="webui-gateway", namespace="public"))}
dg.connected = threading.Event(); dg.connected.set()
dg._known_ns = {"demo"}
dg._client = PubFail()
code3, o3 = dg.send_group("demo", "hi")
expect(code3 == 500 and err_code(o3) == "publish-failed"
       and "SECRET" not in json.dumps(o3), f"group publish redaction: {o3}")

dp = object.__new__(WD.DeliveryMixin)
dp._on_message_inner = lambda *a: (_ for _ in ()).throw(PersistError("persist"))
try:
    DP = WD.DeliveryMixin._on_message
    DP(dp, None, None, SimpleNamespace(topic="x"))
    raise AssertionError("PersistError swallowed")
except PersistError:
    pass
dp._on_message_inner = lambda *a: (_ for _ in ()).throw(RuntimeError("bad"))
WD.DeliveryMixin._on_message(dp, None, None, SimpleNamespace(topic="x"))

# ---------------------------------------------------------------- R-4 OAuth
import webui_mcp_oauth_flow as flow
import webui_mcp_oauth_store as ostore

os.environ["MCP_OAUTH_PUBLIC_ORIGIN"] = "https://oauth.test"
rec, secret = ostore.client_create(tmp, "b59-client", "b59-mach",
                                   ["http://127.0.0.1/cb"])
cid = rec["client_id"]


class OH:
    def __init__(self, form=None, remote="1.2.3.4"):
        raw = urlencode(form or {}).encode("utf-8")
        self.headers = {"Content-Type": "application/x-www-form-urlencoded",
                        "Content-Length": str(len(raw))}
        self.rfile = io.BytesIO(raw)
        self.wfile = io.BytesIO()
        self.close_connection = False
        self._body_consumed = False
        self._remote = remote
        self.status = 0
        self.hdrs = {}
        self.body = b""
    def _remote_real(self):
        return self._remote
    def _drain_body(self):
        pass
    def send_response(self, code):
        self.status = int(code)
    def send_header(self, k, v):
        self.hdrs[k.lower()] = v
    def end_headers(self):
        pass


class OG:
    def __init__(self, **kw):
        self.data = tmp
        self.args = SimpleNamespace(base="")
        for k, v in kw.items():
            setattr(self, k, v)


def oauth_call(path, gw, form=None, remote="1.2.3.4"):
    h = OH(form, remote)
    flow.handle_oauth_post(h, gw, path)
    try:
        raw = h.wfile.getvalue()
        return h.status, h.hdrs, (json.loads(raw.decode("utf-8")) if raw else {})
    except Exception:
        return h.status, h.hdrs, {}


# per-IP probe bucket keyed only by remote IP
p_gw = SimpleNamespace()
pa = flow._probe_rate(p_gw, OH(remote="10.0.0.1"))
pb = flow._probe_rate(p_gw, OH(remote="10.0.0.1"))
pc = flow._probe_rate(p_gw, OH(remote="10.0.0.2"))
expect(pa is pb and pa is not pc, "oauth_probe_rate not per-IP")

# probe 表容量有界：1024 上限 + 过期/最久未用淘汰（P2 回归）
class RGH:
    def __init__(self, ip):
        self.ip = ip
    def _remote_real(self):
        return self.ip


g_mem = SimpleNamespace()
for i in range(1030):
    flow._probe_rate(g_mem, RGH(f"10.1.{i // 256}.{i % 256}"))
tbl = g_mem.oauth_probe_rate
expect(len(tbl) == 1024 and "10.1.0.0" not in tbl and "10.1.4.5" in tbl,
       f"oauth probe table cap: {len(tbl)}")
old_bucket = flow._probe_rate(g_mem, RGH("192.0.2.1"))
old_bucket._last = 0.0
flow._probe_rate(g_mem, RGH("192.0.2.2"))
expect(len(tbl) <= 1024 and "192.0.2.1" not in tbl and "192.0.2.2" in tbl,
       f"oauth probe table expiry: {len(tbl)}")

# valid/invalid client_id share same bucket; 429 slow_down + Retry-After 10
g_probe = OG(oauth_probe_rate=flow.OAuthRateBucket(1.0, 0.0),
             oauth_token_rate=flow.OAuthRateBucket(100.0, 0.0))
st1, _, o1 = oauth_call("/oauth/token", g_probe,
                        {"client_id": "mqa_cid_" + "0" * 32,
                         "client_secret": "x" * 64,
                         "grant_type": "refresh_token",
                         "refresh_token": "mqa_rt_x"})
st2, h2, o2 = oauth_call("/oauth/token", g_probe,
                         {"client_id": cid, "client_secret": secret,
                          "grant_type": "refresh_token",
                          "refresh_token": "mqa_rt_x"})
expect(st1 == 401 and st2 == 429 and o2.get("error") == "slow_down"
       and h2.get("retry-after") == "10",
       f"oauth probe bucket/gating: {st1} {st2} {o2} {h2}")

# revoke 独立桶：429 slow_down + Retry-After 10
g_rev = OG(oauth_probe_rate=flow.OAuthRateBucket(100.0, 0.0),
           oauth_revoke_rate=flow.OAuthRateBucket(1.0, 0.0))
r1, _, ro1 = oauth_call("/oauth/revoke", g_rev,
                        {"client_id": cid, "client_secret": secret})
r2, rh2, ro2 = oauth_call("/oauth/revoke", g_rev,
                          {"client_id": cid, "client_secret": secret})
expect(r1 == 200 and r2 == 429 and ro2.get("error") == "slow_down"
       and rh2.get("retry-after") == "10",
       f"oauth revoke bucket: {r1} {r2} {ro2} {rh2}")

# ---------------------------------------------------------------- R-4 events / purge / SSE
import webui_http
import webui_pool
import webui_sse


class AH(webui_http.HttpBase):
    def __init__(self, gw):
        self.gw = gw
        self.resp = None
        self._body_consumed = True
        self.close_connection = False
    def _require_auth(self, path):
        return True
    def _json(self, code, obj, extra_headers=None):
        self.resp = (code, obj)


class ArcE:
    def __init__(self):
        self.calls = []
    def events_page(self, *a, **k):
        self.calls.append((a, k))
        return {"events": [], "next_before": None, "has_more": False,
                "total": 0, "anchor_used": 0}


arc_e = ArcE()
purge_calls = []
gw_h = SimpleNamespace(archive=arc_e,
                       space_purge_preview=lambda name: (purge_calls.append(name) or (200, {"ns": name})))

for kind in ("seat_create", "seat_edit", "mcp_seat_allow", "mcp_seat_revoke", "offline"):
    h = AH(gw_h); h._api("/api/events", {"kind": [kind], "ns": ["demo"], "offset": ["200"]})
    expect(h.resp and h.resp[0] == 200 and arc_e.calls[-1][0][2] == kind,
           f"events kind {kind}: {h.resp}")
for bad in ({"kind": ["bogus"]}, {"offset": ["10001"]}, {"offset": ["-1"]},
            {"offset": ["abc"]}):
    h = AH(gw_h); h._api("/api/events", bad)
    expect(h.resp and h.resp[0] == 400 and err_code(h.resp[1]) == "bad_param",
           f"events bad_param {bad}: {h.resp}")
for ns_raw in ("$SYS", "../bad"):
    h = AH(gw_h); h._api("/api/events", {"ns": [ns_raw]})
    expect(h.resp and h.resp[0] == 400 and err_code(h.resp[1]) == "bad_namespace",
           f"events bad namespace {ns_raw}: {h.resp}")
h = AH(gw_h); h._api("/api/spaces/..%2Fbad/purge-preview", {})
expect(h.resp and h.resp[0] == 400 and err_code(h.resp[1]) == "bad_namespace"
       and purge_calls == [], f"purge-preview bad namespace: {h.resp} {purge_calls}")

class PP(webui_pool.PoolMixin):
    pass


p = PP()
p.public_ns = "public"
p._known_ns = set()
p._hidden_ns = set()
p._created_ns = set()
p._purged_ns = set()
p.pool = {}
p._pool_lock = threading.Lock()
p._hidden_lock = threading.Lock()
p.data = tmp
p.archive = SimpleNamespace(known_ns=lambda: set(), counts_ns=lambda ns: {"messages": 1})
scan_calls = []
old_scan = webui_pool._scan_spaces
webui_pool._scan_spaces = lambda *a, **k: (scan_calls.append(1) or ({}, {}))
try:
    code_u, body_u = p.space_purge_preview("unknown-valid")
finally:
    webui_pool._scan_spaces = old_scan
expect(code_u == 404 and scan_calls == [], f"purge-preview scan: {code_u} {scan_calls}")
p._known_ns.add("known-valid")
scan_calls.clear()
webui_pool._scan_spaces = lambda *a, **k: (scan_calls.append(1) or ({}, {}))
try:
    code_k, body_k = p.space_purge_preview("known-valid")
finally:
    webui_pool._scan_spaces = old_scan
expect(code_k == 200 and scan_calls == [], f"purge-preview known: {code_k} {scan_calls}")

# SSEHub byte cap / evicted_floor / wait_new shape
ss = webui_sse.SSEHub(max_events=3, max_bytes=100000)
for i in range(5):
    ss.publish("message", {"n": i})
expect(ss.evicted_floor == 2 and len(ss._ring) == 3
       and [e[2]["n"] for e in ss.wait_new(0, 0.01)] == [2, 3, 4],
       f"SSEHub evict: {ss.evicted_floor} {ss._ring}")
sb = webui_sse.SSEHub(max_events=100, max_bytes=100)
sb.publish("message", {"x": "a" * 80})
sb.publish("message", {"x": "b" * 80})
expect(sb.evicted_floor == 1 and len(sb._ring) == 1,
       f"SSEHub byte cap: {sb.evicted_floor} {len(sb._ring)}")

# 同 epoch ring 淘汰 -> event: resync；释放并发槽
class SW:
    def __init__(self, h):
        self.h = h
    def write(self, b):
        self.h.buf += b
        if b"event: resync" in b:
            self.h.gw._stop.set()
    def flush(self):
        pass


class FH:
    def __init__(self, hub, header):
        self.gw = SimpleNamespace(hub=hub, _stop=threading.Event())
        self.headers = {"Last-Event-ID": header} if header else {}
        self.path = "/api/events/stream"
        self.close_connection = False
        self._body_consumed = True
        self.buf = b""
        self.wfile = SW(self)
    def send_response(self, code):
        pass
    def send_header(self, k, v):
        pass
    def end_headers(self):
        pass


h = FH(ss, f"{ss.epoch}-1")
th = threading.Thread(target=lambda: webui_http.HttpBase._sse(h), daemon=True)
th.start(); th.join(3.0)
out = h.buf.decode("utf-8", "replace")
expect("event: resync" in out and '"evicted_floor": 2' in out and ss._streams == 0,
       f"SSE resync missing/leak: {out} streams={ss._streams}")

# wait_new 阻塞期环溢出：返回后复核 evicted_floor，必须先补发 resync（P1 回归）
class BlockHub(webui_sse.SSEHub):
    def __init__(self):
        super().__init__(max_events=3, max_bytes=100000)
        self.entered = threading.Event()
    def wait_new(self, last_id, timeout):
        self.entered.set()
        return super().wait_new(last_id, timeout)


bh = BlockHub()
bh.publish("message", {"n": 0})
hblk = FH(bh, f"{bh.epoch}-1")
th = threading.Thread(target=lambda: webui_http.HttpBase._sse(hblk), daemon=True)
th.start()
expect(bh.entered.wait(1.0), "blocked SSE did not enter wait_new")
for i in range(1, 10):
    bh.publish("message", {"n": i})
timer = threading.Timer(1.2, hblk.gw._stop.set)
timer.start()
th.join(2.0)
timer.cancel()
blk_out = hblk.buf.decode("utf-8", "replace")
expect("event: resync" in blk_out and '"evicted_floor": 7' in blk_out
       and bh._streams == 0,
       f"blocked overflow resync missing: {blk_out} streams={bh._streams}")
h_old = FH(ss, "old12345-1")
th = threading.Thread(target=lambda: webui_http.HttpBase._sse(h_old), daemon=True)
th.start(); th.join(0.1)
h_old.gw._stop.set()
ss.publish("message", {"after": "old"})
th.join(1.0)
expect("event: resync" not in h_old.buf.decode("utf-8", "replace")
       and ss._streams == 0,
       f"old epoch should not resync/leak: {h_old.buf} streams={ss._streams}")

# 并发上限：占满后 503
cs = webui_sse.SSEHub(max_streams=1)
expect(cs.acquire_stream() is True, "acquire failed")
class CH(webui_http.HttpBase):
    def __init__(self, hub):
        self.gw = SimpleNamespace(hub=hub, _stop=threading.Event())
        self.headers = {}; self.path = "/api/events/stream"
        self.resp = None; self.close_connection = False
    def _json(self, code, obj, extra_headers=None):
        self.resp = (code, obj)
ch = CH(cs)
webui_http.HttpBase._sse(ch)
expect(ch.resp and ch.resp[0] == 503, f"SSE concurrency 503 missing: {ch.resp}")
cs.release_stream()

# Cookie Secure：仅受信代理 + XFP https / 直连 HTTPS
class CK:
    _cookie_secure = webui_http.HttpBase._cookie_secure
    _auth_cookie_header = webui_http.HttpBase._auth_cookie_header

ck = CK()
ck.gw = SimpleNamespace(trusted_proxies=("127.0.0.1",),
                        _admin_token_current=lambda: "tok")
ck.headers = {"X-Forwarded-Proto": "https"}
ck.client_address = ("127.0.0.1", 1234)
ck.connection = None
expect("; Secure" in ck._auth_cookie_header(), "trusted proxy Secure missing")
ck.client_address = ("203.0.113.9", 1234)
expect("; Secure" not in ck._auth_cookie_header(), "untrusted XFP Secure leaked")
ck.client_address = ("127.0.0.1", 1234)
ck.headers = {"X-Forwarded-Proto": "http"}
expect("; Secure" not in ck._auth_cookie_header(), "http proto Secure set")
class FakeSSL:
    pass
old_ssl = webui_http.ssl.SSLSocket
webui_http.ssl.SSLSocket = FakeSSL
try:
    ck.connection = FakeSSL()
    ck.headers = {}
    ck.client_address = ("198.51.100.1", 5555)
    expect("; Secure" in ck._auth_cookie_header(), "direct HTTPS Secure missing")
finally:
    webui_http.ssl.SSLSocket = old_ssl

print("B59_MCP_SEC_OK")
'''

_SSE_JS = r'''
import { pathToFileURL } from 'node:url';
globalThis.window = {
  location: { pathname: '/', reload() { globalThis.__reloaded = (globalThis.__reloaded || 0) + 1; } },
  dispatchEvent() {},
};
class FakeES {
  constructor(url) { this.url = url; this.listeners = {}; }
  addEventListener(n, fn) { this.listeners[n] = fn; }
  close() {}
}
globalThis.EventSource = FakeES;
const { SseClient } = await import(pathToFileURL(process.argv[2]).href);
const calls = [];
const c = new SseClient({ resync: (d) => calls.push(d) });
c.start();
if (!c.source.listeners.resync) throw new Error('resync listener missing');
c.source.listeners.resync({ data: JSON.stringify({ epoch: 'e', evicted_floor: 2 }) });
if (calls.length !== 1 || calls[0].evicted_floor !== 2) throw new Error('resync handler not called');
const c2 = new SseClient({});
c2.start();
c2.source.listeners.resync({ data: JSON.stringify({ epoch: 'e', evicted_floor: 3 }) });
if (globalThis.__reloaded !== 1) throw new Error('fallback reload missing');
console.log('SSE_JS_OK');
'''


def case_b59_mcp_and_security(env: Env) -> None:
    p = env.tmp / f"b59-ms-probe-{uuid.uuid4().hex[:6]}.py"
    p.write_text(_PROBE, encoding="utf-8")
    work = env.tmp / f"b59-ms-{uuid.uuid4().hex[:6]}"
    work.mkdir(parents=True, exist_ok=True)
    r = subprocess.run([env.python, str(p), str(APP_DIR), str(work)],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", cwd=str(HERE), env=env.subenv,
                       timeout=120)
    out = (r.stdout or "") + (r.stderr or "")
    expect(r.returncode == 0 and "B59_MCP_SEC_OK" in out
           and "SECRET" not in out,
           f"b59-mcp-and-security probe failed: rc={r.returncode}\n{out[-2500:]}")
    node = shutil.which("node")
    expect(node, "需要 node 验证 sse.js resync 注册")
    js = env.tmp / f"b59-sse-js-{uuid.uuid4().hex[:6]}.mjs"
    js.write_text(_SSE_JS, encoding="utf-8")
    nr = subprocess.run([node, str(js), str(ASSETS_DIR / "js" / "sse.js")],
                        capture_output=True, text=True, encoding="utf-8",
                        errors="replace", cwd=str(HERE), env=env.subenv,
                        timeout=60)
    nout = (nr.stdout or "") + (nr.stderr or "")
    expect(nr.returncode == 0 and "SSE_JS_OK" in nout,
           f"sse.js resync check failed: rc={nr.returncode}\n{nout[-1200:]}")
    print("[b59-mcp-and-security] MCP include_read/msg_id + schema + 脱敏 + "
          "OAuth probe/revoke + events/purge + SSE/Cookie + sse.js 全绿")


run = case_b59_mcp_and_security


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B59_PORT") or _free_port()), sys.executable)
    try:
        case_b59_mcp_and_security(_env)
        print("[b59-mcp-and-security] PASS")
    finally:
        _env.cleanup()
