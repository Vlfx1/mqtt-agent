"""b44-webui-mcp-hardening：批44 T2 R-2 全量缺陷加固（V-2-1..V-2-3）。

覆盖：M-01(WebUI on_message), M-02(SSE epoch/禁重放), M-13/14/15(云端 MCP),
M-16/17/40(JSON body/limit), M-18/19/39/41(前端/事件一致性), Edge %TEMP% 清理。
含 ≥2 组变异红锚（sse-replay / limit-neg），基线绿 ∧ 变异红。
"""
from __future__ import annotations

import json
import re
import shutil
import socket
import subprocess
import tempfile
import time
from pathlib import Path

from matrix.cdp_gate import cdp_browser_slot
from matrix.core import expect, skip
from matrix.paths import APP_DIR, ASSETS_DIR, HERE, TESTS_DIR
from matrix.ports import _free_port
from matrix.tiers import skip_mutations
from matrix.webui_support import _spawn_webui_port

_BACKEND_PROBE = r'''
import io, json, sys, threading
from pathlib import Path
from types import SimpleNamespace
CODE, DATA = sys.argv[1], sys.argv[2]
sys.path.insert(0, CODE)
def ok(c, m):
    if not c: raise SystemExit("FAIL: " + m)
def err_code(o):
    e = o.get("error") if isinstance(o, dict) else None
    return e.get("code") if isinstance(e, dict) else e

# M-01
import webui_delivery as WD
d = object.__new__(WD.DeliveryMixin); d._ns_sorted = ["demo"]
for raw in (b"[]", b"null", b"1", b'"x"', b"{bad"):
    WD.DeliveryMixin._on_message(d, None, None, SimpleNamespace(topic="v2/local/demo/agents/p/status", payload=raw))
def _boom(*_a): raise RuntimeError("probe-boom")
d._on_message_inner = _boom
WD.DeliveryMixin._on_message(d, None, None, SimpleNamespace(topic="x", payload=b"{}"))

# M-02
import webui_http, webui_sse
class SH(webui_sse.SSEHub):
    def __init__(self): super().__init__(); self.entered = threading.Event()
    def wait_new(self, last_id, timeout): self.entered.set(); return super().wait_new(last_id, timeout)
class FH:
    def __init__(self, hub, header=None):
        self.gw = SimpleNamespace(hub=hub, _stop=threading.Event())
        self.headers = {} if header is None else {"Last-Event-ID": header}
        self.path = "/api/events/stream"; self.close_connection = False; self._body_consumed = True
    def send_response(self, code): pass
    def send_header(self, k, v): pass
    def end_headers(self): pass
class SW:
    def __init__(self, stop, want=1): self.buf=b""; self.stop=stop; self.want=want
    def write(self, b):
        self.buf += b
        if self.buf.count(b"event: ") >= self.want: self.stop.set()
    def flush(self): pass
def run_sse(hub, header=None, feed=None, want=1):
    h = FH(hub, header); w = SW(h.gw._stop, want); h.wfile = w
    if feed:
        def worker(): hub.entered.wait(2.0); feed()
        threading.Thread(target=worker, daemon=True).start()
    th = threading.Thread(target=lambda: webui_http.HttpBase._sse(h), daemon=True); th.start()
    if not h.gw._stop.wait(3.0): h.gw._stop.set()
    th.join(0.2)
    return w.buf.decode("utf-8", "replace")
h = SH(); h.epoch = "same1234"; h.publish("message", {"b":"OLD1"}); h.publish("message", {"b":"NEW2"})
o = run_sse(h, "same1234-1")
ok("id: same1234-2" in o and "OLD1" not in o, "E_SSE_SAME " + o)
h = SH(); h.epoch = "same1234"; h.publish("message", {"b":"OLD1"}); h.publish("message", {"b":"NEW2"})
o = run_sse(h, "same1234-999", lambda: h.publish("message", {"b":"NEW3"}))
ok("id: same1234-3" in o and "OLD1" not in o and "NEW2" not in o, "E_SSE_CLAMP " + o)
h = SH(); h.epoch = "old12345"; h.publish("message", {"b":"STALE_RING"})
o = run_sse(h, "prev-9", lambda: h.publish("message", {"b":"NEW1"}))
ok("id: old12345-2" in o and "STALE_RING" not in o, "E_SSE_STALE " + o)
h = SH(); h.epoch = "leg12345"; h.publish("message", {"b":"LEGACY_RING"})
o = run_sse(h, "1000", lambda: h.publish("message", {"b":"NEW_LEG"}))
ok("id: leg12345-2" in o and "LEGACY_RING" not in o, "E_SSE_LEGACY " + o)
h = SH(); h.epoch = "first123"; h.publish("message", {"b":"FIRST1"}); h.publish("message", {"b":"FIRST2"})
o = run_sse(h, None, want=2)
ok("id: first123-1" in o and "id: first123-2" in o, "E_SSE_FIRST " + o)
class AH(webui_http.HttpBase):
    def __init__(self, gw): self.gw=gw; self._body_consumed=True; self.close_connection=False; self.resp=None
    def _require_auth(self, path): return True
    def _json(self, code, obj, extra_headers=None): self.resp=(code,obj)
class HG:
    def __init__(self, hub, archive):
        self.hub=hub; self.archive=archive; self.connected=SimpleNamespace(is_set=lambda: True)
        self.args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1)
        self.holder="h"; self.client_id="c"; self.pool={}; self.last_update="t"; self._subscribed=set()
    def auth_status(self): return {"enabled": False}
class LA:
    def counts(self): return {}
    def events_page(self, *a, **k): raise RuntimeError("E_LIMIT_EVENTS")
    def messages_page(self, *a, **k): raise RuntimeError("E_LIMIT_MSGS")
hub_h=webui_sse.SSEHub(); ah=AH(HG(hub_h, LA()))
webui_http.HttpBase._api(ah, "/api/health", {})
c, b = ah.resp
ok(c==200 and type(b.get("last_event_id")) is int and b["last_event_id"]==hub_h.current_seq()
   and b.get("last_event_epoch")==hub_h.epoch, "E_HEALTH "+repr(b))
ah.resp=None; webui_http.HttpBase._api(ah, "/api/events", {"limit":["0"]})
ok(ah.resp and ah.resp[0]==400 and err_code(ah.resp[1]) == "limit must be > 0", "E_LIMIT_EVENTS0 "+repr(ah.resp))
ah.resp=None; webui_http.HttpBase._api(ah, "/api/events", {"limit":["-2"]})
ok(ah.resp and ah.resp[0]==400, "E_LIMIT_EVENTSNEG "+repr(ah.resp))
ah.resp=None; webui_http.HttpBase._api(ah, "/api/ns/demo/messages", {"limit":["-1"]})
ok(ah.resp and ah.resp[0]==400, "E_LIMIT_MSGS "+repr(ah.resp))

# M-17
class BH(webui_http.HttpBase):
    def __init__(self, cl=None, body=b"", te=None):
        self.headers={}
        if cl is not None: self.headers["Content-Length"]=str(cl)
        if te: self.headers["Transfer-Encoding"]=te
        self.rfile=io.BytesIO(body); self.close_connection=False; self._body_consumed=False
raw=b'{"a":1}'
ok(webui_http.HttpBase._read_json_checked(BH(len(raw), raw))==({"a":1},None), "E_BODY_NORMAL")
ok(webui_http.HttpBase._read_json_checked(BH("0"))==({},None), "E_BODY_EMPTY")
for cl, body, te, exp, close in (("-1", b"", None, (400,"bad-json"), True), ("1048577", b"", None, (413,"payload-too-large"), True), ("5", b"", "chunked", (400,"bad-json"), True), ("3", b"xxx", None, (400,"bad-json"), False)):
    b=BH(cl, body, te); got=webui_http.HttpBase._read_json_checked(b)
    ok(got==(None, exp) and b.close_connection==close and (cl!="1048577" or b.rfile.tell()==0), "E_BODY_"+cl)
for cl, te, close in (("-1", None, True), ("1048577", None, True), ("5", "chunked", True), ("2", None, False)):
    b=BH(cl, b"xy" if cl=="2" else b"", te); webui_http.HttpBase._drain_body(b); webui_http.HttpBase._drain_body(b)
    ok(b.close_connection==close and (cl!="1048577" or b.rfile.tell()==0), "E_DRAIN_"+cl)
class JH(webui_http.HttpBase):
    def __init__(self):
        self.headers={"Content-Length":"1048577"}; self.rfile=io.BytesIO(b""); self.close_connection=False
        self._body_consumed=False; self.headers_out=[]; self.wfile=SimpleNamespace(write=lambda _b: None)
    def send_response(self, code): self.code=code
    def send_header(self, k, v): self.headers_out.append((k,v))
    def end_headers(self): pass
jh=JH(); webui_http.HttpBase._json(jh, 403, {"error":"csrf"})
ok(jh.close_connection and ("Connection","close") in jh.headers_out and jh.rfile.tell()==0, "E_JSON_403_DRAIN")

# M-40
from webui_archive import Archive
arc=Archive(Path(DATA)/"clamp.db")
for i in range(3):
    arc.add_event("admin","demo",{"i":i})
    arc.add_message({"id":f"{i:032x}","from":"a","to":"b","body":"m","ts":"x"}, ns="demo", topic="t", direction="inbox")
ok(len(arc.events_page(None,-5,None,None)["events"])==1 and len(arc.messages_page("demo",None,-5)["messages"])==1, "E_ARCHIVE_LIMIT")
arc.db.close()

# M-13/14/15（批 62 4 工具面：bus_send 收敛 / strict to / 私→私 to 反查）
import webui_mcp_tools as T
from mcp_tool_common import ToolError
class Info:
    def wait_for_publish(self, timeout=None): pass
class Cl:
    def __init__(self): self.sent=[]; self.fail_on=None
    def publish(self, topic, payload, qos=1):
        self.sent.append((topic, json.loads(payload)))
        if self.fail_on and topic.endswith(self.fail_on): raise RuntimeError("boom")
        return Info()
class Hub:
    def __init__(self): self.events=[]
    def publish(self, ev, data): self.events.append((ev, data))
class Arc:
    def __init__(self): self.rows={}
    def get_seat(self, ns, sid, kind): return {"name":sid} if kind=="card" else None
    def add_message(self, msg, **kw): return True
    def get_message(self, mid): return self.rows.get(mid)
    def add_event(self, *a, **k): return 1
    def mcp_mark_read(self, *a): return True
    def mcp_mark_read_batch(self, *a): return []
    def mcp_lookup_private_prefix(self, *a): return None
    def mcp_lookup_group_prefix(self, *a): return None
    def mcp_agent_list(self): return []
    def mcp_seat_known(self, *a): return True
    def mcp_outbox_add(self, *a, **k): return None
    def mcp_outbox_mark_replied(self, *a, **k): return True
gw=SimpleNamespace(archive=Arc(), _client=Cl(), hub=Hub(), connected=SimpleNamespace(is_set=lambda: True))
gw._client.fail_on="bob2/inbox"
p,e=T.dispatch_cloud_tool(gw, {}, "bus_send", {"agent":"demo/alice","to":["demo/bob","demo/bob2"],"body":"hi"})
ok(not e and p.get("ok") is True and p.get("partial") is True
   and len(p.get("results") or [])==2 and p["results"][0]["ok"] is True
   and p["results"][1]["ok"] is False
   and p["results"][1]["error"]["code"]=="broker_unavailable", "E_M13_PARTIAL "+repr(p))
n0=len(gw._client.sent)
p,e=T.dispatch_cloud_tool(gw, {}, "bus_send", {"agent":"demo/alice","to":["demo/bob","bad@to"],"body":"hi"})
ok(e and p["error"]["code"]=="invalid_args" and len(gw._client.sent)==n0, "E_M13_PREVALIDATE "+repr(p))
p,e=T.dispatch_cloud_tool(gw, {}, "bus_send", {"agent":"demo/alice","to":["demo/bob"],"body":"hi","wake":"no"})
ok(e and p["error"]["code"]=="invalid_args" and "布尔" in p["error"].get("message",""), "E_M14_BOOL "+repr(p))
gw._client.fail_on=None
p,e=T.dispatch_cloud_tool(gw, {}, "bus_send", {"agent":"demo/alice","to":["demo/bob"],"body":"hi"})
ok(not e and len(p.get("results") or [])==1 and len(str(p["results"][0].get("msg_id") or ""))==32
   and p["results"][0]["to"]=={"instance":"local","ns":"demo","seat":"bob"}
   and "msg_id" not in p and "to" not in p and "self" not in p, "E_M13_SINGLE "+repr(p))
class Arc2(Arc):
    def mcp_lookup_private_prefix(self, ns, seat, raw): return {"msg_id":"a"*32,"from_id":"carol","from_ns":"demo","ns":"demo"}
gw2=SimpleNamespace(archive=Arc2(), _client=Cl(), hub=Hub(), connected=SimpleNamespace(is_set=lambda: True))
p,e=T.dispatch_cloud_tool(gw2, {}, "bus_send", {"agent":"demo/alice","reply_to":"a"*8,"body":"ok","no_mark_read":True})
ok(e and p["error"]["code"]=="invalid_args" and len(gw2._client.sent)==0, "E_M14_NMR "+repr(p))
p,e=T.dispatch_cloud_tool(gw2, {}, "bus_send", {"agent":"demo/alice","reply_to":"a"*8,"body":"ok","to":["../evil"]})
ok(e and p["error"]["code"]=="invalid_args" and len(gw2._client.sent)==0, "E_M15_TO "+repr(p))
p,e=T.dispatch_cloud_tool(gw2, {}, "bus_send", {"agent":"demo/alice","reply_to":"a"*8,"body":"ok","to":["demo/bob"]})
ok(e and p["error"]["code"]=="semantic_conflict" and len(gw2._client.sent)==0, "E_M15_REPLY_HIJACK "+repr(p))
p,e=T.dispatch_cloud_tool(gw2, {}, "bus_send", {"agent":"demo/alice","reply_to":"a"*8,"body":"ok","to":["demo/carol","demo/bob"]})
ok(e and p["error"]["code"]=="semantic_conflict" and len(gw2._client.sent)==0, "E_M15_REPLY_MULTI "+repr(p))
p,e=T.dispatch_cloud_tool(gw2, {}, "bus_send", {"agent":"demo/alice","reply_to":"a"*8,"body":"ok","to":["demo/carol"]})
ok(not e and gw2._client.sent[-1][0]=="v2/local/demo/tasks/carol/inbox", "E_M15_VALID "+repr(p))
n2=len(gw2._client.sent)
p,e=T.dispatch_cloud_tool(gw2, {}, "bus_reply", {"agent":"demo/alice","msg_id":"a"*8,"body":"ok"})
ok(e and p["error"]["code"]=="unknown_tool" and len(gw2._client.sent)==n2, "E_M15_OLD_TOOL "+repr(p))
_old=T._HANDLERS["bus_doctor"]
def _single(*_a):
    err=ToolError.__new__(ToolError); Exception.__init__(err, "only-msg"); raise err
T._HANDLERS["bus_doctor"]=_single
try: p,e=T.dispatch_cloud_tool(gw, {}, "bus_doctor", {"agent":"demo/alice"})
finally: T._HANDLERS["bus_doctor"]=_old
ok(e and p["error"]["code"]=="invalid_args" and p["error"]["message"]=="only-msg", "E_M14_SINGLE "+repr(p))
# M-41
import webui_delivery as WD2
from webui_gateway import GatewayCore
class DS:
    def record_pending(self, *a, **k): pass
    def confirm_pending(self, ids): return len(ids)
    def mark_replied(self, pairs): pass
class DG(WD2.DeliveryMixin): pass
dg=DG(); dg.public_ns="public"
dg.pool={"public":SimpleNamespace(agent_cfg=SimpleNamespace(agent_id="webui-gateway", namespace="public"), store=DS(), ns="public")}
dg.archive=Arc(); dg.hub=Hub(); dg._client=Cl(); dg.connected=SimpleNamespace(is_set=lambda: True)
dg.args=SimpleNamespace(broker_host="h", broker_port=1); dg._known_ns={"public","demo"}; dg._ns_sorted=["public","demo"]
st,resp=dg.send("demo","bob","hello",None)
ok(st==200 and resp.get("ns")=="demo", "E_M41_SEND "+repr((st,resp)))
evs=dg.hub.events
mi=[i for i,(e,_d) in enumerate(evs) if e=="message"]; pi=[i for i,(e,d) in enumerate(evs) if e=="pending" and d.get("state")=="sent"]
ok(mi and pi and mi[0]<pi[0] and evs[pi[0]][1]["ns"]=="demo", "E_M41_ORDER "+repr(evs))
dg.hub.events=[]; dg.archive.rows={"m1":{"ns":"demo"},"m2":None}
dg._confirm("public", ["m1","m2"], "delivered")
pend=[(d.get("msg_id"),d.get("ns"),d.get("state")) for e,d in dg.hub.events if e=="pending"]
ok(pend==[("m1","demo","delivered"),("m2","public","delivered")], "E_M41_CONFIRM "+repr(pend))
class TS(DS):
    def get_unconfirmed_pending(self, warn): return [("m1","bob","snip","sat",99)]
    def mark_pending_warned(self, ids): pass
class TG(WD2.DeliveryMixin): pass
tg=TG(); tg.public_ns="public"; tg.pool={"public":SimpleNamespace(ns="public", store=TS())}
tg._pool_lock=threading.Lock(); tg.args=SimpleNamespace(pending_warn=60)
tg.archive=dg.archive; tg.hub=dg.hub; tg._log_event=lambda *a: None
dg.hub.events=[]; GatewayCore.scan_pending(tg)
ok(dg.hub.events and dg.hub.events[-1][1].get("ns")=="demo", "E_M41_TIMEOUT_NS "+repr(dg.hub.events))

print("OK b44-backend-probe")
'''

_FRONT_PROBE = r'''
'use strict';
const H = require(process.argv[3]);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const ASSETS = process.argv[2];
const out = { probe: 'b44-webui-mcp-hardening-front', ok: false, assertions: [], error: null };
const add = (id, ok, detail) => out.assertions.push({ id, ok: Boolean(ok), detail: String(detail) });

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(body);
}

async function main() {
  const browser = H.findBrowser();
  if (!browser) {
    out.error = '浏览器不可用';
    console.log('__B44_FRONT__=' + JSON.stringify(out));
    process.exit(3);
  }
  const ID19 = 'a'.repeat(32);
  const ID41 = 'b'.repeat(32);
  const st = { spaceHold: false, held: [], heldMode: 'm19', tlFirst: true, tlReq: 0 };
  const groupMsgs = () => [{
    msg_id: ID19, seq: 1, ns: 'demo', room: 'default', from: 'zcode-main', from_ns: 'demo',
    body: 'M19-OK-BODY', ts: new Date().toISOString(), received_at: new Date().toISOString(),
  }];
  const m41Msgs = () => [{
    msg_id: ID41, seq: 1, ns: 'demo', room: 'default', from: 'webui-gateway', from_ns: 'public',
    body: 'M41-BODY', ts: new Date().toISOString(), received_at: new Date().toISOString(),
  }];
  const seats = () => ({
    ns: 'demo', seats_online: 2, seats_total: 2, is_public: false,
    seats: [
      { id: 's1', kind: 'ai', status: 'online', liveness: 'stale', worktree: 'wt1', machine: 'm1', machine_local: null, heartbeat_age_s: 99 },
      { id: 's2', kind: 'ai', status: 'online', liveness: 'offline', worktree: 'wt2', machine: 'm1', machine_local: null, heartbeat_age_s: 99 },
    ],
    archived: [{ id: 's3', kind: 'ai', status: 'offline', liveness: 'offline', worktree: 'wt3', archived_at: '2026-12-01T00:00:00+08:00' }],
  });
  const seatDetail = (id) => {
    if (id === 's1') {
      return { card: { namespace: 'demo', name: 's1-detail' }, status: { status: 'online', holder: 'old-holder' },
        liveness: { liveness: 'fresh', liveness_detail: 'ok', ghost: true, machine: 'm2', machine_local: null, online: true, heartbeat_age_s: 7, holder: 'new-holder' } };
    }
    if (id === 's2') return { card: { namespace: 'demo', name: 's2-detail' }, status: 'online', liveness: 'fresh' };
    return { card: { namespace: 'demo', name: 's3-detail' }, status: { status: 'online' },
      liveness: { liveness: 'fresh', online: true, ghost: false, heartbeat_age_s: 1, holder: 'arch-holder' } };
  };
  const handle = (req, res, p, url) => {
    const isGet = req.method === 'GET';
    if (p === '/api/health') {
      sendJson(res, 200, { ok: true, mqtt: 'connected', version: '1.6.0', auth: { enabled: false }, pool: [], last_event_id: 0 });
      return true;
    }
    if (isGet && p === '/api/overview') {
      sendJson(res, 200, { ok: true, health: { ok: true, mqtt: 'connected', last_update: new Date().toISOString() },
        namespaces: 1, seats: { online: 2, total: 2 }, pending: 0, unread: 0, messages_24h: 0, events: [] });
      return true;
    }
    if (isGet && p === '/api/namespaces') {
      sendJson(res, 200, { namespaces: [{ ns: 'demo', seats_online: 2, seats_total: 2, unread: 0, is_public: false }] });
      return true;
    }
    if (isGet && p === '/api/ns/demo/seats') { sendJson(res, 200, seats()); return true; }
    if (isGet && p.startsWith('/api/ns/demo/seats/')) {
      sendJson(res, 200, seatDetail(decodeURIComponent(p.split('/').pop())));
      return true;
    }
    if (isGet && p === '/api/ns/demo/group/messages') {
      const reply = () => sendJson(res, 200, {
        messages: st.heldMode === 'm41' ? m41Msgs() : groupMsgs(), has_more: false, next_before: null,
      });
      if (st.spaceHold) { st.held.push(reply); return true; }
      sendJson(res, 200, { messages: st.heldMode === 'm41' ? m41Msgs() : groupMsgs(), has_more: false, next_before: null });
      return true;
    }
    if (isGet && p === '/api/ns/demo/messages') {
      const reply = () => sendJson(res, 200, { messages: [], has_more: false, next_before: null });
      if (st.spaceHold) { st.held.push(reply); return true; }
      sendJson(res, 200, { messages: [], has_more: false, next_before: null });
      return true;
    }
    if (isGet && p === '/api/events') {
      st.tlReq += 1;
      const kind = url.searchParams.get('kind') || '';
      const payload = kind === 'send'
        ? { events: [{ id: 2, at: new Date().toISOString(), kind: 'send', ns: 'demo',
          detail: { from: 'SENDNEW', to: 'peer', msg_id: '1234567890abcdef' } }],
          total: 1, has_more: false, anchor_used: 2 }
        : { events: [{ id: 1, at: new Date().toISOString(), kind: 'reconcile', ns: 'demo',
          detail: { summary: 'TL-OLD-ALL' } }], total: 1, has_more: false, anchor_used: 1 };
      if (st.tlFirst) { st.tlFirst = false; setTimeout(() => sendJson(res, 200, payload), 700); }
      else sendJson(res, 200, payload);
      return true;
    }
    if (req.method === 'POST') {
      let raw = '';
      req.on('data', (c) => { raw += c; });
      req.on('end', () => sendJson(res, 200, { ok: true, marked: 0, msg_id: '1'.repeat(32) }));
      return true;
    }
    return false;
  };
  const started = await H.startServer(ASSETS, { handle });
  let bhandle = null;
  const assert = (id, ok, detail) => add(id, ok, detail);
  try {
    const base = `http://127.0.0.1:${started.port}/index.html`;
    bhandle = await H.launchBrowser(browser, base + '#/space/demo', { width: 1280, height: 800, mobile: false });
    const cdp = bhandle.cdp;
    const ev = (expr) => cdp.send('Runtime.evaluate', { expression: expr, returnByValue: true, awaitPromise: true })
      .then((r) => {
        if (r.exceptionDetails) {
          const d = r.exceptionDetails.exception && r.exceptionDetails.exception.description;
          throw new Error(d || r.exceptionDetails.text || 'eval');
        }
        return r.result ? r.result.value : undefined;
      });
    const wait = async (fn, timeout, label) => {
      const t0 = Date.now();
      while (Date.now() - t0 < timeout) {
        if (await fn()) return true;
        await sleep(80);
      }
      throw new Error('wait timeout: ' + label);
    };
    const fresh = async (hash) => {
      await cdp.send('Page.navigate', { url: 'about:blank' });
      await sleep(80);
      await cdp.send('Page.navigate', { url: base + hash });
      await sleep(200);
    };
    await wait(() => ev("Boolean(document.querySelector('.group-panel'))"), 8000, 'space panel');
    await wait(() => ev("Boolean(document.querySelector('.seats-toggle'))"), 5000, 'seats toggle');
    await ev("(()=>{const b=document.querySelector('.seats-toggle'); if(b)b.click(); return true;})()");
    await wait(() => ev("Boolean(document.querySelector('.seat[data-seat-id=\"s1\"] .seat__row'))"), 5000, 'seats open');
    await ev("(()=>{const b=document.querySelector('.seat[data-seat-id=\"s1\"] .seat__row'); if(b)b.click(); return true;})()");
    await wait(() => ev("(document.querySelector('.seat[data-seat-id=\"s1\"] dl.kv')?.textContent||'').includes('跨空间广播') && (document.querySelector('.seat[data-seat-id=\"s1\"] dl.kv')?.textContent||'').includes('在线')"), 5000, 's1 detail');
    const dts1 = await ev("Array.from(document.querySelectorAll('.seat[data-seat-id=\"s1\"] .seat__detail dt')).map(e=>e.textContent).join(',')"); let txt = await ev("document.querySelector('.seat[data-seat-id=\"s1\"]')?.textContent||''");
    assert('B44-M18-object', dts1 === '名称,说明,类型,状态,跨空间广播' && txt.includes('在线') && txt.includes('心跳') && !txt.includes('未知') && !txt.includes('心跳滞后'), `${dts1}|${txt.slice(0, 180)}`);
    await ev("(()=>{const b=document.querySelector('.seat[data-seat-id=\"s2\"] .seat__row'); if(b)b.click(); return true;})()");
    await wait(() => ev("(document.querySelector('.seat[data-seat-id=\"s2\"] dl.kv')?.textContent||'').includes('跨空间广播') && (document.querySelector('.seat[data-seat-id=\"s2\"] dl.kv')?.textContent||'').includes('在线')"), 5000, 's2 detail');
    const dts2 = await ev("Array.from(document.querySelectorAll('.seat[data-seat-id=\"s2\"] .seat__detail dt')).map(e=>e.textContent).join(',')"); txt = await ev("document.querySelector('.seat[data-seat-id=\"s2\"]')?.textContent||''");
    assert('B44-M18-string', dts2 === '名称,说明,类型,状态,跨空间广播' && txt.includes('在线') && !txt.includes('未知'), `${dts2}|${txt.slice(0, 180)}`);
    await wait(() => ev("Boolean(document.querySelector('.seats__archived-toggle'))"), 5000, 'archived toggle');
    await ev("(()=>{const b=document.querySelector('.seats__archived-toggle'); if(b)b.click(); return true;})()");
    await wait(() => ev("Boolean(document.querySelector('.seat[data-seat-id=\"s3\"] .seat__row'))"), 5000, 'archived open');
    await ev("(()=>{const b=document.querySelector('.seat[data-seat-id=\"s3\"] .seat__row'); if(b)b.click(); return true;})()");
    await sleep(500);
    txt = await ev("document.querySelector('.seat[data-seat-id=\"s3\"]')?.textContent||''");
    assert('B44-M18-archived-offline', txt.includes('离线') && !txt.includes('未知'), txt.slice(0, 180));

    // M-19: commit=false 后自动补拉揭示，不卡 loading
    st.spaceHold = true; st.heldMode = 'm19'; st.held = [];
    await fresh('#/space/demo');
    await wait(() => Promise.resolve(st.held.length >= 2), 5000, 'm19 held');
    await ev("(async()=>{const m=await import('/js/cache.js'); m.swrCache.invalidate(m.CACHE_KEYS.spaceMessages('demo')); return true;})()");
    st.spaceHold = false;
    const held = st.held.slice(); st.held = [];
    held.forEach((fn) => fn());
    await wait(() => ev("(document.querySelector('#page')?.textContent||'').includes('M19-OK-BODY')"), 6000, 'M19 reveal');
    const loadingVisible = await ev("(()=>{const el=document.querySelector('.group-panel__loading'); return Boolean(el && !el.hidden);})()");
    assert('B44-M19-commit-retry', !loadingVisible, `loadingVisible=${loadingVisible}`);

    // M-41: pending 先到/重拉前暂存，行建立后回挂徽标
    st.spaceHold = true; st.heldMode = 'm41'; st.held = [];
    await fresh('#/space/demo');
    await wait(() => Promise.resolve(st.held.length >= 2), 5000, 'm41 held');
    await wait(() => ev("Boolean(document.querySelector('.group-panel[data-sse-state=\"connected\"]'))"), 5000, 'sse connected');
    started.broadcast('pending', { ns: 'demo', msg_id: ID41, state: 'sent' });
    await sleep(150);
    st.spaceHold = false;
    const held2 = st.held.slice(); st.held = [];
    held2.forEach((fn) => fn());
    await wait(() => ev("(document.querySelector('#page')?.textContent||'').includes('M41-BODY')"), 6000, 'M41 row');
    txt = await ev("document.querySelector('#page')?.textContent||''");
    assert('B44-M41-pending-buffer', txt.includes('已发送'), txt.replace(/\s+/g, ' ').slice(-180));
    started.broadcast('pending', { ns: 'demo', msg_id: ID41, state: 'delivered' });
    await sleep(300);
    txt = await ev("document.querySelector('#page')?.textContent||''");
    assert('B44-M41-pending-update', txt.includes('已送达'), txt.replace(/\s+/g, ' ').slice(-180));

    // M-39: 加载中切筛选不丢，最终视图与下拉一致
    st.tlFirst = true; st.tlReq = 0;
    await fresh('#/logs');
    await wait(() => ev("Boolean(document.querySelector('select[aria-label=\"按类型过滤\"]'))"), 5000, 'logs select');
    await wait(() => Promise.resolve(st.tlReq >= 1), 5000, 'logs first req');
    await ev("(()=>{const s=document.querySelector('select[aria-label=\"按类型过滤\"]'); s.value='send'; s.dispatchEvent(new Event('change',{bubbles:true})); return s.value;})()");
    await wait(() => ev("(document.querySelector('#page')?.textContent||'').includes('SENDNEW')"), 6000, 'logs new filter');
    const tlText = await ev("document.querySelector('#page')?.textContent||''");
    const tlSel = await ev("document.querySelector('select[aria-label=\"按类型过滤\"]')?.value||''");
    assert('B44-M39-pending-filter', tlText.includes('SENDNEW') && !tlText.includes('TL-OLD-ALL') && tlSel === 'send',
      `sel=${tlSel} text=${tlText.replace(/\s+/g, ' ').slice(0, 180)}`);
  } finally {
    if (bhandle) { try { await H.stopBrowser(bhandle); } catch { /* ignore */ } }
    try { started.close(); } catch { /* ignore */ }
  }
  out.ok = out.assertions.length >= 7 && out.assertions.every((a) => a.ok);
  console.log('__B44_FRONT__=' + JSON.stringify(out));
  process.exit(out.ok ? 0 : 1);
}
main().catch((err) => {
  out.error = String((err && err.stack) || err);
  out.ok = false;
  console.log('__B44_FRONT__=' + JSON.stringify(out));
  process.exit(1);
});
'''

_MUTATIONS = (
    ("sse-replay", "webui_http.py",
     "last_id = gw.hub.current_seq()",
     "last_id = 0",
     "E_SSE_STALE"),
    ("limit-neg", "webui_http.py",
     "if limit <= 0:",
     "if False:",
     "E_LIMIT_EVENTS"),
)


def _run_py_probe(env, code_dir: Path, data_dir: Path) -> subprocess.CompletedProcess:
    return subprocess.run(
        [env.python, "-I", "-X", "utf8", "-c", _BACKEND_PROBE, str(code_dir), str(data_dir)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=120, cwd=str(HERE), env=env.subenv)


def _front_result(r):
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B44_FRONT__="):
            try:
                return json.loads(line[len("__B44_FRONT__="):])
            except ValueError:
                return None
    return None


def _http(port: int, method: str, path: str, body: bytes | None = None,
          headers: dict | None = None, timeout: float = 10.0):
    import http.client
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        return resp.status, dict(resp.getheaders()), resp.read()
    finally:
        conn.close()


def _raw(port: int, payload: bytes, timeout: float = 4.0):
    sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    try:
        sock.sendall(payload)
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
        head, _, rest = data.partition(b"\r\n\r\n")
        lines = head.decode("iso-8859-1", "replace").split("\r\n")
        status = int(lines[0].split(" ")[1]) if len(lines) > 1 else 0
        hdrs = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                hdrs[k.strip().lower()] = v.strip()
        return status, hdrs, rest
    finally:
        sock.close()


def _csrfs(port: int) -> dict:
    return {"Origin": f"http://127.0.0.1:{port}", "Host": f"127.0.0.1:{port}",
            "X-WebUI": "1", "Content-Type": "application/json"}


def _err_code(payload) -> str:
    e = payload.get("error") if isinstance(payload, dict) else None
    return e.get("code") if isinstance(e, dict) else e

def _wait_health(port: int) -> dict:
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            st, _h, raw = _http(port, "GET", "/api/health", timeout=3)
            if st == 200:
                return json.loads(raw.decode("utf-8"))
        except OSError:
            pass
        time.sleep(0.2)
    raise AssertionError(f"gateway 未就绪 :{port}")


def _case_http(env, port: int, data_dir: Path) -> None:
    health = _wait_health(port)
    expect(type(health.get("last_event_id")) is int,
           f"health.last_event_id 必须为 int：{health!r}")
    epoch = health.get("last_event_epoch")
    expect(isinstance(epoch, str) and len(epoch) == 8,
           f"health.last_event_epoch 必须为 8 位 str：{health!r}")

    # M-16 / M-40 HTTP 层
    h = _csrfs(port)
    st, _hh, raw = _http(port, "POST", "/api/send", b"[]", h)
    expect(st == 400, f"/api/send 非 dict 应 400，实得 {st} {raw[:120]!r}")
    st, _hh, raw = _http(port, "POST", "/api/send",
                         json.dumps({"ns": "mqtt-agent", "to": "w-seed", "body": "x",
                                     "reply_to": 123}).encode(), h)
    expect(st == 400 and _err_code(json.loads(raw)) in ("bad-reply-to","invalid_args","bad_request"),
           f"/api/send 非 str reply_to 应 400 bad-reply-to：{st} {raw[:120]!r}")
    for path in ("/api/events?limit=0", "/api/events?limit=-2",
                 "/api/ns/mqtt-agent/messages?limit=0",
                 "/api/ns/mqtt-agent/messages?limit=-5"):
        st, _hh, raw = _http(port, "GET", path)
        expect(st == 400 and _err_code(json.loads(raw)) in ("limit must be > 0","invalid_args","bad_request"),
               f"{path} 应 400 limit must be > 0：{st} {raw[:120]!r}")

    # M-17 原始连接：负 CL / 超大 CL / chunked
    base = f"POST /api/send HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: http://127.0.0.1:{port}\r\nX-WebUI: 1\r\nContent-Type: application/json\r\n"
    st, hdrs, _ = _raw(port, (base + "Content-Length: -5\r\nConnection: close\r\n\r\n").encode())
    expect(st == 400, f"负 Content-Length 应 400，实得 {st}")
    st, hdrs, _ = _raw(port, (base + "Content-Length: 1048577\r\nConnection: close\r\n\r\n").encode())
    expect(st == 413 and hdrs.get("connection") == "close",
           f"超大 Content-Length 应 413+close，实得 {st} {hdrs}")
    st, hdrs, _ = _raw(port, (base + "Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n").encode())
    expect(st == 400 and hdrs.get("connection") == "close",
           f"chunked 应 400+close，实得 {st} {hdrs}")
    hdrs_no_csrf = (f"POST /api/send HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
                    "Content-Length: 1048577\r\nConnection: close\r\n\r\n").encode()
    st, hdrs, _ = _raw(port, hdrs_no_csrf)
    expect(st == 403 and hdrs.get("connection") == "close",
           f"403 出口遇超大 CL 应 close，实得 {st} {hdrs}")

    # M-02 真实 SSE：旧 epoch / 旧纯数字头不重放 ring，只投新事件
    st, _hh, raw = _http(port, "POST", "/api/group/send",
                         json.dumps({"ns": "mqtt-agent", "body": "b44-old-context"}).encode(), h)
    expect(st == 200, f"group/send 预热失败：{st} {raw[:120]!r}")
    time.sleep(0.25)
    st, _hh, raw = _http(port, "GET", "/api/health")
    health = json.loads(raw)
    epoch = health["last_event_epoch"]
    seq0 = health["last_event_id"]
    expect(isinstance(seq0, int) and seq0 >= 1, f"预热后 last_event_id 应 >=1：{health!r}")
    sock = socket.create_connection(("127.0.0.1", port), timeout=5)
    try:
        req = (f"GET /api/events/stream HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
               f"Last-Event-ID: oldepoch-99\r\nConnection: close\r\n\r\n").encode()
        sock.sendall(req)
        sock.settimeout(0.6)
        early = b""
        try:
            early = sock.recv(4096)
        except socket.timeout:
            pass
        expect(b"b44-old-context" not in early and b"event:" not in early,
               f"旧 epoch 头不得重放历史 ring：{early[:200]!r}")
        st, _hh, raw = _http(port, "POST", "/api/group/send",
                             json.dumps({"ns": "mqtt-agent", "body": "b44-new-event"}).encode(), h)
        expect(st == 200, f"group/send 新事件失败：{st} {raw[:120]!r}")
        sock.settimeout(4.0)
        buf = early
        deadline = time.monotonic() + 4.0
        while b"b44-new-event" not in buf and time.monotonic() < deadline:
            chunk = sock.recv(4096)
            if not chunk:
                break
            buf += chunk
        expect(b"b44-new-event" in buf and f"id: {epoch}-".encode() in buf,
               f"旧 epoch 客户端未收到新事件：{buf[:400]!r}")
        expect(b"b44-old-context" not in buf, f"旧 epoch 误重放历史：{buf[:300]!r}")
    finally:
        sock.close()


_VERSION_ANCHOR_DYN = ("MQTT_AGENT_VERSION", "function readVersion(")
_STATIC_ANCHOR_RE = re.compile(
    r"const EXPECTED_VERSION\s*=\s*\{\s*pre:\s*'1\.4\.0',\s*post:\s*'([^']+)',\s*"
    r"mutation:\s*'([^']+)'")


def _version_anchor_ok(btxt: str) -> bool:
    """批60 T2：batch6 退静态三锚，改为动态读真源契约守门。"""
    return (all(tok in btxt for tok in _VERSION_ANCHOR_DYN)
            and _STATIC_ANCHOR_RE.search(btxt) is None)


def _case_edge(env) -> None:
    node = shutil.which("node")
    expect(node, "需要 node 执行 Edge 清理实测")
    harness = TESTS_DIR / "probes" / "b28_cdp_harness.cjs"
    batch6 = TESTS_DIR / "probes" / "batch6_mobile_drawer_probe.cjs"
    htxt = harness.read_text(encoding="utf-8")
    btxt = batch6.read_text(encoding="utf-8")
    for token in ("--disable-component-update", "--disable-background-networking",
                  "--disk-cache-size=1", "--disable-crash-reporter", "--no-crash-upload",
                  "MQTT_MATRIX_TMP"):
        expect(token in htxt and token in btxt,
               f"Edge 治漏参数缺失（harness/batch6 均需）：{token}")
    expect(_version_anchor_ok(btxt),
           "batch6 版本锚被改动（动态读契约缺失或回潮静态 EXPECTED_VERSION）")
    probe_code = (
        "import json, os, tempfile\n"
        "td = tempfile.gettempdir()\n"
        "os.environ.pop('TMPDIR', None)\n"
        "tempfile.tempdir = None\n"
        "td_clean = tempfile.gettempdir()\n"
        "print(json.dumps({'td': td, 'td_clean': td_clean, 'T': os.environ.get('TEMP'), "
        "'tmp': os.environ.get('TMP'), 'mt': os.environ.get('MQTT_MATRIX_TMP'), "
        "'tmpdir': os.environ.get('TMPDIR')}))\n")
    er = subprocess.run([env.python, "-c", probe_code], capture_output=True,
                        text=True, encoding="utf-8", errors="replace",
                        env=env.subenv, timeout=60)
    expect(er.returncode == 0,
           f"Env.subenv 隔离探针失败：rc={er.returncode} {er.stderr[-300:]}")
    ev = json.loads((er.stdout or "").strip().splitlines()[-1])
    root = Path(env.tmp).resolve()

    def _under(p):
        try:
            Path(str(p)).resolve().relative_to(root)
            return True
        except (OSError, ValueError, TypeError):
            return False

    tmpdir_env = env.subenv.get("TMPDIR")
    td_ok = _under(ev["td"]) or (bool(tmpdir_env)
                 and Path(ev["td"]).resolve() == Path(tmpdir_env).resolve())
    expect(td_ok and _under(ev["td_clean"]) and _under(ev["T"])
           and _under(ev["tmp"]) and _under(ev["mt"]),
           f"Env.subenv 未把 TEMP/TMP/tempfile/MQTT_MATRIX_TMP 导流到 env.tmp 下：{ev} root={root}")
    probe_js = env.tmp / "b44-edge-clean-probe.cjs"
    probe_js.write_text(
        "const H = require(" + json.dumps(str(harness)) + ");\n"
        "(async()=>{const b=H.findBrowser(); if(!b){console.log('NO_BROWSER');process.exit(3);}"
        "const h=await H.launchBrowser(b,'about:blank',{width:800,height:600});"
        "await H.sleep(150); await H.stopBrowser(h);"
        "console.log('__B44_EDGE__='+JSON.stringify({ok:true}));})().catch(e=>{"
        "console.error(e&&e.stack||e);process.exit(1);});\n", encoding="utf-8")
    with cdp_browser_slot("b44-edge-cleanup"):
        r = subprocess.run([node, str(probe_js)], capture_output=True, text=True,
                           encoding="utf-8", errors="replace", timeout=90,
                           cwd=str(HERE), env=env.subenv)
    if r.returncode == 3 and "NO_BROWSER" in (r.stdout or ""):
        skip("Edge 清理实测：浏览器不可用")
    expect(r.returncode == 0 and "__B44_EDGE__=" in (r.stdout or ""),
           f"Edge 启动/关闭探针失败：rc={r.returncode} out={(r.stdout or '')[-300:]!r} "
           f"err={(r.stderr or '')[-300:]!r}")
    left = list(env.tmp.glob("b28-t1-edge-*")) + list(env.tmp.glob("b6w1-edge-*"))
    expect(not left, f"探针关闭后 env.tmp 残留 Edge profile：{[p.name for p in left]}")


def case_b44_webui_mcp_hardening(env) -> None:
    """批44 T2：WebUI/MCP/SSE/前端/Edge 清理全量加固（V-2-1..V-2-3）。

    · Python 隔离探针：M-01/02/13/14/15/17/40/41 后端 + 2 组变异红锚；
    · 真实 gateway HTTP：M-02 epoch/旧头禁重放、M-16/17/40；
    · 真实浏览器 CDP：M-18 对象/字符串/归档、M-19 commit 重试、M-39 筛选、
      M-41 pendingState 回挂；Edge CDP 启动/关闭后 env.tmp 零 profile 残留。
    """
    # 1) 后端探针 + 两组变异红锚
    data = env.tmp / "b44-backend"
    data.mkdir(parents=True, exist_ok=True)
    r = _run_py_probe(env, APP_DIR, data)
    expect(r.returncode == 0 and "OK b44-backend-probe" in (r.stdout or ""),
           f"后端探针失败：rc={r.returncode} out={(r.stdout or '')[-500:]!r} "
           f"err={(r.stderr or '')[-800:]!r}")
    if not skip_mutations():
        for tag, rel, old, new, marker in _MUTATIONS:
            mut = env.tmp / f"b44-mut-{tag}" / "code"
            shutil.copytree(APP_DIR, mut)
            target = mut / rel
            src = target.read_text(encoding="utf-8")
            expect(old in src, f"变异锚缺失（{tag}）：{rel} 缺 {old!r}")
            target.write_text(src.replace(old, new, 1), encoding="utf-8")
            d2 = env.tmp / f"b44-mut-data-{tag}"
            d2.mkdir(parents=True, exist_ok=True)
            mr = _run_py_probe(env, mut, d2)
            blob = (mr.stdout or "") + (mr.stderr or "")
            expect(mr.returncode != 0 and marker in blob,
                   f"变异 {tag} 未证红（want {marker}）：rc={mr.returncode} {blob[-500:]!r}")
        print("[b44-webui-mcp-hardening] 后端探针绿；双变异（sse-replay/limit-neg）证红")
    else:
        print("[b44-webui-mcp-hardening] 后端探针绿（fast 跳过双变异）")

    # 2) 真实 gateway HTTP 面
    port = _free_port()
    p, port, data_dir = _spawn_webui_port(env, port=port, auth_mode="off")
    try:
        _case_http(env, port, data_dir)
    finally:
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
    print("[b44-webui-mcp-hardening] 真实 gateway HTTP：health/旧头禁重放/limit/body 绿")

    # 3) 真实浏览器前端面
    node = shutil.which("node")
    expect(node, "需要 node 执行前端 CDP 探针")
    harness = TESTS_DIR / "probes" / "b28_cdp_harness.cjs"
    front_js = env.tmp / "b44-front-probe.cjs"
    front_js.write_text(_FRONT_PROBE, encoding="utf-8")
    with cdp_browser_slot("b44-front-probe"):
        fr = subprocess.run([node, str(front_js), str(ASSETS_DIR), str(harness)],
                            capture_output=True, text=True, encoding="utf-8",
                            errors="replace", timeout=180, cwd=str(HERE), env=env.subenv)
    fdata = _front_result(fr)
    if fr.returncode == 3 and fdata and fdata.get("error") == "浏览器不可用":
        skip("前端 CDP 探针：浏览器不可用")
    expect(fdata is not None, f"前端探针无输出：rc={fr.returncode} out={(fr.stdout or '')[-400:]!r} "
           f"err={(fr.stderr or '')[-500:]!r}")
    bad = [a for a in fdata.get("assertions", []) if not a.get("ok")]
    expect(fr.returncode == 0 and fdata.get("ok") is True and not bad,
           f"前端探针失败：{bad} err={fdata.get('error')}")
    print(f"[b44-webui-mcp-hardening] 前端 CDP {len(fdata.get('assertions', []))} 断言绿")

    # 4) Edge %TEMP% 清理
    _case_edge(env)
    print("[b44-webui-mcp-hardening] Edge profile 零残留 + 沙盒 TEMP 导流绿")
