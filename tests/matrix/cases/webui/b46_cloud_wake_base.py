"""b46-cloud-wake-base：批46 T1 云端唤醒流基座黑盒格（契约 A v:1；含 2 组真红变异）。"""
from __future__ import annotations; import sys; from pathlib import Path
if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path: sys.path.insert(0, _p)
import http.client; import json; import re; import secrets
import shutil; import socket; import subprocess; import time
import uuid; from datetime import datetime, timedelta, timezone; from urllib.parse import quote
from types import SimpleNamespace; import paho.mqtt.client as mqtt; from paho.mqtt.packettypes import PacketTypes; from paho.mqtt.properties import Properties
from matrix.core import _card, expect, skip; from matrix.env import SeedMqtt; from matrix.paths import APP_DIR, HERE; from matrix.ports import _free_port
from matrix.tiers import skip_mutations
from matrix.webui_support import (_spawn_webui_port, _wait_card_archived,
                                  _webui_ready)
from matrix.cases.webui.b51_t2_tombstone_helper import TOMB_PROBE, run_tomb_mutations, run_tombstone_legs
NS, HID = "b46ns", "b46hid"; SEAT, OTHER, FREE, FIVE = "b46seat", "b46other", "b46free", "b46five"; HSEAT = "b46hseat"; TTL, HB, PING = 3.5, 0.5, 0.4
def _now(offset=0):
    return (datetime.now(timezone.utc).astimezone()
            - timedelta(seconds=offset)).isoformat(timespec="seconds")
def _j(raw):
    try: return json.loads(raw.decode("utf-8"))
    except Exception: return {}
def _err(obj):
    return obj.get("error") if isinstance(obj, dict) and isinstance(obj.get("error"), dict) else {}
def _request(port, method, path, body=None, headers=None, timeout=12.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {}); resp = conn.getresponse(); raw = resp.read()
        return resp.status, {k.lower(): v for k, v in resp.getheaders()}, raw
    finally:
        conn.close()
def _post(port, path, obj, token=None, *, origin=None, hdrs=None):
    raw = obj if isinstance(obj, bytes) else json.dumps(obj).encode("utf-8"); h = {"Content-Type": "application/json", "Content-Length": str(len(raw))}
    if token: h["Authorization"] = f"Bearer {token}"
    if origin is not None: h["Origin"] = origin
    h.update(hdrs or {})
    return _request(port, "POST", path, body=raw, headers=h)
def _get(port, path, token=None, *, hdrs=None):
    h = dict(hdrs or {})
    if token: h["Authorization"] = f"Bearer {token}"
    return _request(port, "GET", path, headers=h)
def _issue_token(env, data, machine):
    r = subprocess.run(
        [env.python, str(APP_DIR / "webui_server.py"), "--data", str(data),
         "--mcp-token", "issue", "--machine", machine],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=env.subenv, timeout=30)
    expect(r.returncode == 0, f"mcp-token issue 失败：{r.stdout}{r.stderr}"); m = re.search(r"^token: ([0-9a-f]{64})$", r.stdout, re.M); expect(m is not None, f"issue 未打印一次性明文：{r.stdout[:200]}")
    return m.group(1)
def _stop(p):
    if p is None: return
    try:
        p.terminate(); p.wait(timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        try:
            p.kill()
        except OSError:
            pass
def _read_retained(env, topics, timeout=0.5):
    m = SeedMqtt("127.0.0.1", env.port, f"b46rd-{secrets.token_hex(4)}")
    try:
        return m.read_retained(topics, timeout=timeout)
    finally:
        m.close()
def _retained_json(env, topic, timeout=0.5):
    got = _read_retained(env, [topic], timeout=timeout).get(topic)
    return json.loads(got.decode("utf-8")) if got else None
def _poll(fn, pred, timeout=5.0):
    deadline = time.monotonic() + timeout; v = None
    while time.monotonic() < deadline:
        v = fn()
        if pred(v): break
        time.sleep(0.04)
    return v
def _seed_status(env, ns, seat, holder, machine, age_s=0, state="online"):
    payload = {"status": state, "agent": seat, "machine": machine,
               "pid_ns": None, "timestamp": _now(age_s),
               "heartbeat_seconds": 30.0, "holder": holder}
    topic = f"v2/local/{ns}/agents/{seat}/status"; m = SeedMqtt("127.0.0.1", env.port, f"b46st-{secrets.token_hex(4)}")
    try:
        m.publish_retained(topic, json.dumps(payload).encode("utf-8"))
    finally:
        m.close()
    env.retained.append(topic); time.sleep(0.25)
def _publish(env, topic, obj):
    m = SeedMqtt("127.0.0.1", env.port, f"b46pub-{secrets.token_hex(4)}")
    try:
        m.publish(topic, json.dumps(obj).encode("utf-8"))
    finally:
        m.close()
def _paho_publish(env, topic, payload, *, response_topic=None, correlation=None):
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv5); c.connect("127.0.0.1", env.port, keepalive=30); c.loop_start(); props = Properties(PacketTypes.PUBLISH)
    if response_topic: props.ResponseTopic = response_topic
    if correlation: props.CorrelationData = correlation
    try:
        info = c.publish(topic, json.dumps(payload).encode("utf-8"), qos=1,
                         properties=props)
        info.wait_for_publish(timeout=5)
    finally:
        c.loop_stop(); c.disconnect()
class _PahoSub:
    def __init__(self, env, topic):
        self.msgs = []; self._ev = __import__("threading").Event(); self.c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv5); self.c.on_message = self._on
        self.c.on_connect = lambda cl, u, f, rc, p=None: cl.subscribe(topic, qos=1); self.c.connect("127.0.0.1", env.port, keepalive=30); self.c.loop_start(); time.sleep(0.35)
    def _on(self, cl, u, m):
        self.msgs.append(m); self._ev.set()
    def wait(self, timeout=4.0, count=1):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and len(self.msgs) < count: self._ev.wait(0.1)
        return list(self.msgs)
    def close(self):
        self.c.loop_stop(); self.c.disconnect()
class _SSE:
    def __init__(self, port, path, token, last_event_id=None, timeout=6.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        lines = [f"GET {path} HTTP/1.1", f"Host: 127.0.0.1:{port}",
                 "Accept: text/event-stream", "Connection: close"]
        if token: lines.append(f"Authorization: Bearer {token}")
        if last_event_id is not None: lines.append(f"Last-Event-ID: {last_event_id}")
        self.sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode("ascii")); self.buf = b""; head = self._until(b"\r\n\r\n", timeout); hlines = head.decode("latin-1").split("\r\n")
        self.status = int(hlines[0].split()[1]); self.headers = {}
        for ln in hlines[1:]:
            if ":" in ln:
                k, v = ln.split(":", 1); self.headers[k.strip().lower()] = v.strip()
    def _until(self, marker, timeout):
        deadline = time.monotonic() + timeout
        while marker not in self.buf:
            remain = deadline - time.monotonic()
            if remain <= 0: break
            self.sock.settimeout(max(0.05, remain))
            try:
                chunk = self.sock.recv(4096)
            except (socket.timeout, TimeoutError, OSError):
                break
            if not chunk: break
            self.buf += chunk
        head, sep, rest = self.buf.partition(marker)
        if sep: self.buf = rest
        return head
    def read_event(self, timeout=4.0):
        deadline = time.monotonic() + timeout
        while True:
            idx = self.buf.find(b"\n\n")
            while idx < 0:
                remain = deadline - time.monotonic()
                if remain <= 0: return None
                self.sock.settimeout(max(0.05, remain))
                try:
                    chunk = self.sock.recv(4096)
                except (socket.timeout, TimeoutError, OSError):
                    return None
                if not chunk: return None
                self.buf += chunk; idx = self.buf.find(b"\n\n")
            block, self.buf = self.buf[:idx], self.buf[idx + 2:]; text = block.decode("utf-8", "replace")
            if not text.strip(): continue
            ev, dlines, kind = None, [], None
            for ln in text.splitlines():
                if ln.startswith(":"): kind = "ping"
                elif ln.startswith("retry:"): kind = "retry"
                elif ln.startswith("event:"): ev = ln[6:].strip()
                elif ln.startswith("data:"): dlines.append(ln[5:].strip())
            if ev is None: return {"event": kind or "comment", "data": None, "text": text}
            data = json.loads("\n".join(dlines)) if dlines else None
            return {"event": ev, "data": data, "text": text}
    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass
def _open_stream(port, lease_id, token, last_event_id=None):
    sse = _SSE(port, f"/mcp/wake/stream?lease_id={lease_id}", token,
               last_event_id=last_event_id)
    expect(sse.status == 200, f"stream 应 200：{sse.status}"); ready, frames = None, []; deadline = time.monotonic() + 4
    while time.monotonic() < deadline:
        ev = sse.read_event(timeout=max(0.05, deadline - time.monotonic()))
        if ev is None: break
        frames.append(ev)
        if ev["event"] == "ready":
            ready = ev["data"]
            break
    expect(ready is not None, f"stream 未收到 ready 帧：{frames[-3:]}")
    return sse, ready, frames
def _wait_event(sse, wanted, timeout=4.0, msg_id=None):
    deadline = time.monotonic() + timeout; seen = []
    while time.monotonic() < deadline:
        ev = sse.read_event(timeout=max(0.05, deadline - time.monotonic()))
        if ev is None: continue
        if ev["event"] in ("ping", "retry"): continue
        seen.append(ev)
        if ev["event"] in wanted and (msg_id is None
                                      or (ev.get("data") or {}).get("msg_id") == msg_id):
            return ev, seen
    return None, seen
def _collect(sse, seconds):
    events, pings = [], False; deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        ev = sse.read_event(timeout=max(0.05, deadline - time.monotonic()))
        if ev is None: continue
        if ev["event"] == "ping":
            pings = True
            continue
        if ev["event"] == "retry": continue
        events.append(ev)
    return events, pings
def _lease(port, token, seats, *, lease_id=None, machine=None, force=False,
           caps=None, origin=None):
    body = {"v": 1, "seats": seats}
    if lease_id is not None: body["lease_id"] = lease_id
    if machine is not None: body["machine"] = machine
    if force: body["force"] = True
    if caps is not None: body["caps"] = caps
    st, hdrs, raw = _post(port, "/mcp/wake/lease", body, token, origin=origin)
    return st, _j(raw), hdrs
def _renew(port, token, lease_id, seats):
    st, obj, _ = _lease(port, token, seats, lease_id=lease_id); expect(st == 200 and obj.get("ok") is True, f"lease 续期失败：{st} {obj}")
    return obj
def _msg(mid, sender, to, body, **extra):
    d = {"id": mid, "ts": _now(), "from": sender, "from_ns": NS, "to": to,
         "body": body}
    d.update(extra)
    return d
def _group(mid, sender, body, mentions=None, mention_all=False, room="dev", **extra):
    d = {"id": mid, "ts": _now(), "from": sender, "from_ns": NS, "room": room,
         "body": body, "mentions": mentions or [], "mention_all": mention_all}
    d.update(extra)
    return d
# ---------------------------------------------------------------- 探针（并发/变异）
_PROBE = r'''import io, json, socket, sys, tempfile, threading
from pathlib import Path
from types import SimpleNamespace
code = sys.argv[1]; sys.path.insert(0, code)
import webui_wake as W
from webui_mcp_auth import issue_machine_token
tmp = Path(sys.argv[2]); tmp.mkdir(parents=True, exist_ok=True); _issue, tok = issue_machine_token(tmp, "probe-m")
class Client:
    def publish(self, *a, **k): return SimpleNamespace(rc=0)
class Arc:
    def mcp_seat_known(self, ns, seat): return True
    def get_seat(self, ns, seat, kind): return None
    def get_message(self, mid): return None
class Handler:
    def __init__(self, body, method="POST"):
        self.headers = {"Authorization": "Bearer " + tok, "Content-Type": "application/json", "Content-Length": str(len(body))}
        self.rfile = io.BytesIO(body); self.wfile = io.BytesIO(); self.command = method
        self.close_connection = False; self.status = None; self._out = []
    def send_response(self, code, message=None): self.status = int(code)
    def send_header(self, key, value): self._out.append((key, value))
    def end_headers(self): pass
    def _remote_real(self): return "127.0.0.1"
def post(gw, path, obj):
    h = Handler(json.dumps(obj).encode("utf-8")); W.handle_wake_post(h, gw, path)
    try: return h.status, json.loads(h.wfile.getvalue().decode("utf-8"))
    except Exception: return h.status, {}
def get(gw, path, qs):
    h = Handler(b"", "GET"); W.handle_wake_get(h, gw, path, qs)
    try: return h.status, json.loads(h.wfile.getvalue().decode("utf-8"))
    except Exception: return h.status, {}
gw = SimpleNamespace(data=tmp, args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883),
    connected=threading.Event(), _hidden_ns=set(), _purged_ns=set(), archive=Arc(),
    _client=Client(), _stop=threading.Event())
gw.connected.set(); hub = W.WakeHub(gw, heartbeat=30.0, ttl=120.0, ping=15.0); gw.wake = hub
st, obj = post(gw, "/mcp/wake/lease", {"v": 1, "seats": ["webui-gateway@demo"]})
assert st == 403 and obj.get("error", {}).get("code") == "reserved_seat", f"reserved gate failed: {st} {obj}"
st, lease = post(gw, "/mcp/wake/lease", {"v": 1, "seats": ["alice@demo"], "machine": "m1"})
assert st == 200 and lease.get("ok"), f"valid lease failed: {st} {lease}"
leases = [lease]
for name in ("bob", "carol", "dave", "erin"):
    st, o = post(gw, "/mcp/wake/lease", {"v": 1, "seats": [name + "@demo"], "machine": "m1"})
    assert st == 200, f"lease {name} failed: {st} {o}"
    leases.append(o)
streams = []
for o in leases[:4]:
    code, res = hub.open_stream(o["lease_id"], "probe-m", "")
    assert code == 0, f"open stream failed: {code} {res}"
    streams.append(res["stream"])
code, res = hub.open_stream(leases[4]["lease_id"], "probe-m", "")
assert code == 429 and res.get("error") == "too_many_streams", f"5th stream should 429: {code} {res}"
code, res2 = hub.open_stream(leases[0]["lease_id"], "probe-m", "")
assert code == 0, f"same-lease replace failed: {code} {res2}"
assert streams[0].replaced and any(e.get("reason") == "replaced" for e in streams[0].pending_lost), "same-lease old stream not replaced"
code, res = hub.open_stream(leases[4]["lease_id"], "probe-m", "")
assert code == 429, f"5th stream still should 429 after replace: {code}"
assert post(gw, "/mcp/wake/lease", {"v": 1, "lease_id": lease["lease_id"], "seats": ["alice@demo"], "machine": "m1"})[0] == 200
code, res = hub.open_stream(lease["lease_id"], "probe-m", "")
assert code == 0, f"re-open stream failed: {code} {res}"
stream = res["stream"]; hub.on_status("demo", "alice", {"status": "online", "holder": "rogue-1"})
events, lost, closing = hub.stream_wait(stream, 0.01)
assert any(e.get("reason") == "holder_overwritten" and e.get("seat") == "alice@demo" for e in lost), f"holder overwrite no lease_lost: {lost}"
assert hub._leases[lease["lease_id"]].seats[("demo", "alice")].state == "conflict", "seat state not conflict"
# 4) silent wake=false 持久化：新 WakeHub（空 _meta）backlog 仍跳过
silent_mid, normal_mid = "a" * 32, "b" * 31 + "c"
hub.on_inbox_message("demo", "z1", {"id": silent_mid, "from": "peer", "from_ns": "demo", "to": "z1", "body": "silent", "wake": False}, None, True)
assert (tmp / "wake-silent.json").is_file() and silent_mid in (tmp / "wake-silent.json").read_text(encoding="utf-8"), "silent id not persisted"
class ArcB(Arc):
    def mcp_unread_private(self, ns, seat, since_ts, limit):
        return ([{"id": silent_mid, "ts": "t", "sender": "peer", "from_ns": "demo", "reply_to": None, "body": "silent"},
                 {"id": normal_mid, "ts": "t", "sender": "peer", "from_ns": "demo", "reply_to": None, "body": "normal"}], 2)
gwB = SimpleNamespace(data=tmp, args=gw.args, connected=threading.Event(), _hidden_ns=set(), _purged_ns=set(), archive=ArcB(), _client=Client(), _stop=threading.Event())
gwB.connected.set(); hubB = W.WakeHub(gwB, heartbeat=30.0, ttl=120.0, ping=15.0); gwB.wake = hubB
st, lb = post(gwB, "/mcp/wake/lease", {"v": 1, "seats": ["z2@demo"], "machine": "m2"})
assert st == 200, f"hubB lease failed: {st} {lb}"
stB, obB = get(gwB, "/mcp/wake/backlog", {"lease_id": [lb["lease_id"]]})
assert stB == 200 and [i["msg_id"] for i in obB.get("items", [])] == [normal_mid], f"silent leaked in backlog: {obB}"
# 5) ring 淘汰窗口：同 epoch 旧 Last-Event-ID 必须 resync_required
stB2, ob2 = post(gwB, "/mcp/wake/lease", {"v": 1, "seats": ["z3@demo"], "machine": "m2"})
assert stB2 == 200
gen_z = hubB._leases[ob2["lease_id"]].seats[("demo", "z3")].gen
for i in range(600):
    hubB._append_event("message", {"v": 1, "kind": "message", "ns": "demo", "seat": "z3", "msg_id": f"{i:032x}"}, ob2["lease_id"], "demo", "z3", gen_z)
code, res = hubB.open_stream(ob2["lease_id"], "probe-m", f"{hubB.epoch}-1")
assert code == 0 and res["resync"] is True, f"evicted ring resync false: {res.get('resync')} ev={hubB.lease_evicted_seq(ob2['lease_id'])}"
code, res = hubB.open_stream(ob2["lease_id"], "probe-m", f"{hubB.epoch}-{'9' * 5000}")
assert code == 0 and res["resync"] is True, "huge seq should resync without crash"
# 6) lease 空 seats / caps>32 拒绝
assert post(gwB, "/mcp/wake/lease", {"v": 1, "seats": [], "machine": "m2"})[0] == 400
assert post(gwB, "/mcp/wake/lease", {"v": 1, "seats": ["zz@demo"], "caps": ["x"] * 33, "machine": "m2"})[0] == 400
# 7) SO_KEEPALIVE 容错：基础项成功、TCP 调优失败不崩
class _C:
    def __init__(self): self.calls=[]
    def settimeout(self,t): pass
    def setsockopt(self,l,o,v):
        self.calls.append((l,o,v))
        if l==socket.IPPROTO_TCP: raise OSError("no-tcp-opt")
_h=SimpleNamespace(connection=_C(),wfile=io.BytesIO(),status=0,close_connection=False,
    send_response=lambda c,m=None: setattr(_h,"status",c), send_header=lambda k,v:None, end_headers=lambda:None)
_hub=SimpleNamespace(epoch=1,ping_s=15,gw=SimpleNamespace(_stop=threading.Event()),
    stream_wait=lambda s,t:([],[],True), close_stream=lambda s:None)
_hub.gw._stop.set(); W._serve_stream(_h,_hub,{"stream":None,"lease_id":"a"*32,"resync":False,"seats":[],"replay":[]})
assert _h.status==200 and any(l==socket.SOL_SOCKET and o==socket.SO_KEEPALIVE and v==1 for l,o,v in _h.connection.calls), f"SO_KEEPALIVE fallback missing: {_h.connection.calls}"
print("PROBE_OK")
'''
def _run_probe(code_dir, env):
    p = env.tmp / f"b46-probe-{uuid.uuid4().hex[:6]}.py"; p.write_text(_PROBE.replace('print("PROBE_OK")', TOMB_PROBE + '\nprint("PROBE_OK")'), encoding="utf-8")
    r = subprocess.run([env.python, str(p), str(code_dir), str(env.tmp / f"b46-wprobe-{uuid.uuid4().hex[:6]}")],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", cwd=str(HERE), env=env.subenv,
                       timeout=60)
    return r
def _leg_mutations(env):
    base = _run_probe(APP_DIR, env)
    expect(base.returncode == 0 and "PROBE_OK" in base.stdout,
           f"探针基线失败：rc={base.returncode} {base.stdout[-300:]}{base.stderr[-300:]}")
    if skip_mutations():
        print("      · b46-cloud-wake-base：探针基线全绿（fast 跳过 M1/M2/M3 真红变异）"); return
    mut1 = env.tmp / f"b46-mut-reserved-{uuid.uuid4().hex[:6]}"; shutil.copytree(APP_DIR, mut1, ignore=shutil.ignore_patterns("__pycache__")); tgt = mut1 / "webui_wake.py"; src = tgt.read_text(encoding="utf-8")
    old1 = '_RESERVED = frozenset({"webui-gateway", "human-user"})'; expect(old1 in src, "M1 变异锚点缺失"); tgt.write_text(src.replace(old1, "_RESERVED = frozenset()", 1), encoding="utf-8"); r1 = _run_probe(mut1, env)
    expect(r1.returncode != 0 and "PROBE_OK" not in r1.stdout,
           f"M1 保留席门控变异未翻红：rc={r1.returncode} {r1.stdout[-200:]}")
    mut2 = env.tmp / f"b46-mut-overwrite-{uuid.uuid4().hex[:6]}"; shutil.copytree(APP_DIR, mut2, ignore=shutil.ignore_patterns("__pycache__")); tgt2 = mut2 / "webui_wake.py"; src2 = tgt2.read_text(encoding="utf-8")
    old2 = 'if st is None or st.state != "active" or holder == lease.holder: return'; expect(old2 in src2, "M2 变异锚点缺失")
    tgt2.write_text(src2.replace(
        old2, 'if st is None or st.state != "active" or True: return', 1),
        encoding="utf-8")
    r2 = _run_probe(mut2, env)
    expect(r2.returncode != 0 and "PROBE_OK" not in r2.stdout,
           f"M2 holder 覆写检测变异未翻红：rc={r2.returncode} {r2.stdout[-200:]}")
    run_tomb_mutations(env, _run_probe)
    print("      · b46-cloud-wake-base：并发上限/保留席/覆写检测探针 + M1/M2/M3 真红变异均成立")
# ---------------------------------------------------------------- 主用例腿
def _leg_auth(env, port, data, tok_a):
    st, _, body = _get(port, "/mcp/wake/stream?lease_id=" + "0" * 32)
    expect(st == 401 and _err(_j(body)).get("code") == "unauthorized",
           f"缺 token 应 401：{st} {body[:120]}")
    admin = (data / "admin-token").read_text(encoding="utf-8").strip(); st, _, _ = _get(port, "/mcp/wake/backlog?lease_id=" + "0" * 32, admin); expect(st == 401, f"WebUI admin-token 不得过 /mcp/wake：{st}")
    st, _, _ = _post(port, "/mcp/wake/lease", {}, None,
                     hdrs={"Cookie": f"mqtt_admin={admin}"})
    expect(st == 401, f"cookie 不得过 /mcp/wake：{st}")
    st, hdrs, body = _post(port, "/mcp/wake/lease",
                           {"v": 1, "seats": [f"{SEAT}@{NS}"]}, tok_a,
                           origin="https://evil.example")
    expect(st == 403 and _err(_j(body)).get("code") == "forbidden_origin"
           and hdrs.get("cache-control") == "no-store",
           f"非法 Origin 应 403+no-store：{st} {hdrs.get('cache-control')} {body[:120]}")
    st, _, body = _post(port, "/mcp/wake/lease", b"{bad", tok_a)
    expect(st == 400 and _err(_j(body)).get("code") == "bad_json",
           f"坏 JSON 应 400 bad_json：{st} {body[:120]}")
    st, _, _ = _get(port, "/mcp"); expect(st == 405, f"GET /mcp 仍应 405：{st}"); st, _, _ = _get(port, "/mcp", tok_a); expect(st == 405, f"GET /mcp(带 token) 仍应 405：{st}")
    init = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-03-26"}}
    st, _, body = _post(port, "/mcp", init, tok_a); obj = _j(body)
    expect(st == 200 and obj.get("result", {}).get("serverInfo", {}).get("name")
           == "mqtt-agent", f"POST /mcp 应零回归：{st} {body[:160]}")
    st, _, body = _request(port, "DELETE", "/mcp/wake/lease",
                           headers={"Authorization": f"Bearer {tok_a}"})
    expect(st == 405 and _err(_j(body)).get("code") == "method_not_allowed",
           f"DELETE /mcp/wake/* 应 405：{st} {body[:120]}")
def _leg_gates(env, port, data, tok_a):
    for rid in ("webui-gateway", "human-user"):
        st, obj, _ = _lease(port, tok_a, [f"{rid}@{NS}"])
        expect(st == 403 and _err(obj).get("code") == "reserved_seat"
               and _err(obj).get("details", {}).get("seat") == f"{rid}@{NS}",
               f"保留席 {rid} 应 403：{st} {obj}")
    st, obj, _ = _lease(port, tok_a, [f"b46ghost@{NS}"])
    expect(st == 404 and _err(obj).get("code") == "unknown_seat"
           and _err(obj).get("details", {}).get("seat") == f"b46ghost@{NS}",
           f"未知席位应 404：{st} {obj}")
    # 隐藏 ns：先租再 hide -> revoke_ns 代发 offline；再租 403 hidden_namespace
    st, obj, _ = _lease(port, tok_a, [f"{HSEAT}@{HID}"], machine="m-hid"); expect(st == 200, f"hseat 租约失败：{st} {obj}"); stp = _retained_json(env, f"v2/local/{HID}/agents/{HSEAT}/status")
    expect(stp and stp.get("status") == "online", f"hseat 应 online：{stp}"); admin = (data / "admin-token").read_text(encoding="utf-8").strip()
    st, _, body = _request(port, "DELETE", f"/api/spaces/{HID}", headers={
        "Authorization": f"Bearer {admin}",
        "Origin": f"http://127.0.0.1:{port}", "X-WebUI": "1"})
    expect(st == 200, f"hide space 失败：{st} {body[:160]}"); stp = _poll(lambda: _retained_json(env, f"v2/local/{HID}/agents/{HSEAT}/status"), lambda v: v and v.get("status") == "offline")
    expect(stp and stp.get("status") == "offline",
           f"hide_ns 应触发 revoke_ns 代发 offline：{stp}")
    st, obj, _ = _lease(port, tok_a, [f"{HSEAT}@{HID}"])
    expect(st == 403 and _err(obj).get("code") == "hidden_namespace",
           f"隐藏 ns 应 403 hidden_namespace：{st} {obj}")
def _leg_lease_status(env, port, tok_a, tok_b):
    st, obj, hdrs = _lease(port, tok_a, [{"ns": NS, "id": SEAT}],
                           machine="client-m", caps=["ack", "group"],
                           origin="https://ok.example")
    expect(st == 200 and obj.get("ok") is True and obj.get("v") == 1,
           f"lease 200 失败：{st} {obj}")
    lease_a, holder_a = obj["lease_id"], obj["holder"]
    expect(re.fullmatch(r"[0-9a-f]{32}", lease_a) is not None
           and holder_a == "cloud-" + lease_a[:8],
           f"lease_id/holder 形态错：{lease_a} {holder_a}")
    expect(obj["machine"] == "client-m" and obj["ttl_s"] == TTL
           and obj["heartbeat_s"] == HB and obj["caps"] == ["ack", "group"]
           and obj["warnings"] == [] and obj["seats"] == [
               {"id": SEAT, "ns": NS, "seat_name": SEAT, "space_name": NS, "state": "active"}]
           and re.fullmatch(r"[0-9a-f]{8}-\d+", obj["last_event_id"]) is not None
           and obj["epoch"] == obj["last_event_id"].split("-")[0]
           and hdrs.get("cache-control") == "no-store",
           f"lease 响应字段不符：{obj}")
    status_t = f"v2/local/{NS}/agents/{SEAT}/status"; card_t = f"v2/local/{NS}/agents/{SEAT}/card"; got = _read_retained(env, [status_t, card_t]); stp = json.loads(got[status_t].decode("utf-8"))
    card = json.loads(got[card_t].decode("utf-8"))
    expect(stp["status"] == "online" and stp["agent"] == SEAT
           and stp["holder"] == holder_a and stp["machine"] == "client-m"
           and stp["pid_ns"] is None and float(stp["heartbeat_seconds"]) == HB,
           f"代发 status 字段不符：{stp}")
    expect(card.get("worktree") == "selftest"
           and "mqtt_agent_version" in card,
           f"云端禁发 card（原 card 被覆盖）：{card}")
    first_ts = stp["timestamp"]; stp2 = _poll(lambda: _retained_json(env, status_t), lambda v: v and v.get("status") == "online" and v.get("holder") == holder_a and v.get("timestamp") != first_ts)
    expect(stp2 and stp2["status"] == "online"
           and stp2["holder"] == holder_a and stp2["timestamp"] != first_ts,
           f"租约心跳未续期 status：{stp2}")
    st, ob, _ = _lease(port, tok_b, [f"{OTHER}@{NS}", f"{FIVE}@{NS}"],
                       machine="m-b")
    expect(st == 200, f"machine-b 租约失败：{st} {ob}"); lease_b = ob["lease_id"]; _poll(lambda: _retained_json(env, f"v2/local/{NS}/agents/{FIVE}/status"), lambda v: v and v.get("status") == "online")
    expect((_retained_json(env, f"v2/local/{NS}/agents/{FIVE}/status") or {}).get("status")
           == "online", "FIVE 应 online")
    st, ob2, _ = _lease(port, tok_b, [f"{OTHER}@{NS}"], lease_id=lease_b); expect(st == 200 and ob2["lease_id"] == lease_b, f"lease_b 续期/移席失败：{st} {ob2}"); _poll(lambda: _retained_json(env, f"v2/local/{NS}/agents/{FIVE}/status"), lambda v: v and v.get("status") == "offline")
    expect((_retained_json(env, f"v2/local/{NS}/agents/{FIVE}/status") or {}).get("status")
           == "offline", "移出席位应立即代发 online=false")
    return lease_a, holder_a, lease_b
def _leg_stream_events(env, port, tok_a, lease_a):
    _renew(port, tok_a, lease_a, [f"{SEAT}@{NS}"]); sse, ready, frames = _open_stream(port, lease_a, tok_a)
    expect(sse.headers.get("content-type") == "text/event-stream; charset=utf-8"
           and sse.headers.get("cache-control") == "no-store"
           and sse.headers.get("x-accel-buffering") == "no",
           f"SSE 响应头不符：{sse.headers}")
    expect("retry: 3000" in "".join(f.get("text", "") for f in frames),
           f"缺 retry 帧：{frames}")
    expect(ready["v"] == 1 and ready["lease_id"] == lease_a
           and ready["resync_required"] is False
           and ready["seats"] == [{"id": SEAT, "ns": NS, "seat_name": SEAT, "space_name": NS, "state": "active"}],
           f"ready 帧不符：{ready}")
    mid1 = secrets.token_hex(16)
    _publish(env, f"v2/local/{NS}/tasks/{SEAT}/inbox",
             _msg(mid1, OTHER, SEAT, "hello-seat-1", track=True))
    ev, _ = _wait_event(sse, ("message",), msg_id=mid1); expect(ev is not None, "未收到私信 message 事件"); d = ev["data"]
    expect(d["v"] == 1 and d["kind"] == "message" and d["ns"] == NS
           and d["seat"] == SEAT and d["msg_id"] == mid1
           and d["from"] == OTHER and d["from_ns"] == NS and d["to"] == SEAT
           and d["reply_to"] is None and d["wake"] is True and d["track"] is True
           and d["body"] == "hello-seat-1" and d["sender_kind"] == "agent"
           and d["extra"] == {} and "(私聊)" in d["prompt"]
           and ("#" + mid1[:8]) in d["prompt"]
           and d["body"] in d["prompt"]
           and d["event_id"].startswith(ready["epoch"] + "-"),
           f"message 事件形状不符：{d}")
    ev1_id = d["event_id"]
    # 负向：wake=false / 自发 / 未托管席位 / 非 @ / 群自发 / 群 wake=false
    neg_ids = []
    for idx in range(6): neg_ids.append(secrets.token_hex(16))
    _publish(env, f"v2/local/{NS}/tasks/{SEAT}/inbox",
             _msg(neg_ids[0], OTHER, SEAT, "silent", wake=False))
    _publish(env, f"v2/local/{NS}/tasks/{SEAT}/inbox",
             _msg(neg_ids[1], SEAT, SEAT, "self"))
    _publish(env, f"v2/local/{NS}/tasks/{FREE}/inbox",
             _msg(neg_ids[2], OTHER, FREE, "not-leased"))
    _publish(env, f"v2/local/{NS}/groups/dev/messages",
             _group(neg_ids[3], OTHER, "no-mention", mentions=[]))
    _publish(env, f"v2/local/{NS}/groups/dev/messages",
             _group(neg_ids[4], SEAT, "group-self", mentions=[SEAT]))
    _publish(env, f"v2/local/{NS}/groups/dev/messages",
             _group(neg_ids[5], OTHER, "silent-mention", mentions=[SEAT],
                    wake=False))
    time.sleep(0.35); evs, saw_ping = _collect(sse, 1.2); leaked = [e for e in evs if (e.get("data") or {}).get("msg_id") in neg_ids]; expect(not leaked, f"过滤失效（不应推送但推了）：{leaked}")
    expect(saw_ping, "空闲期未收到 : ping 保活帧"); _renew(port, tok_a, lease_a, [f"{SEAT}@{NS}"]); gmid1 = secrets.token_hex(16)
    _publish(env, f"v2/local/{NS}/groups/dev/messages",
             _group(gmid1, OTHER, "group-hi-1", mentions=[SEAT]))
    ev, _ = _wait_event(sse, ("group_message",), msg_id=gmid1); expect(ev is not None, "未收到群 @mention 事件"); g = ev["data"]
    expect(g["v"] == 1 and g["kind"] == "group_message" and g["ns"] == NS
           and g["seat"] == SEAT and g["room"] == "dev" and g["msg_id"] == gmid1
           and isinstance(g["seq"], int) and g["seq"] > 0
           and g["from"] == OTHER and g["from_ns"] == NS
           and g["mentions"] == [SEAT] and g["mention_all"] is False
           and g["wake"] is True and g["body"] == "group-hi-1"
           and "group-hi-1" in g["prompt"]
           and ("#" + gmid1[:8]) in g["prompt"] and g["sender_kind"] == "agent"
           and g["extra"] == {}, f"group_message 事件形状不符：{g}")
    gmid_all = secrets.token_hex(16)
    _publish(env, f"v2/local/{NS}/groups/dev/messages",
             _group(gmid_all, OTHER, "group-all", mention_all=True))
    ev, _ = _wait_event(sse, ("group_message",), msg_id=gmid_all)
    expect(ev is not None and ev["data"]["mention_all"] is True
           and ev["data"]["seat"] == SEAT, "@all 群消息未唤醒托管席位")
    # Last-Event-ID 同 epoch 重放（并验证同 lease 新流替换旧流）
    _renew(port, tok_a, lease_a, [f"{SEAT}@{NS}"]); sse2, ready2, _ = _open_stream(port, lease_a, tok_a, last_event_id=ev1_id); expect(ready2["resync_required"] is False, "同 epoch 重放不应 resync"); old_lost, _ = _wait_event(sse, ("lease_lost",), timeout=2.0)
    expect(old_lost is not None and old_lost["data"]["reason"] == "replaced",
           f"旧流未收到 lease_lost(replaced)：{old_lost}")
    replay, _ = _collect(sse2, 0.5); r_ids = [(e["event"], (e.get("data") or {}).get("msg_id")) for e in replay]
    expect(all(mid != mid1 for _ev, mid in r_ids)
           and any(mid == gmid1 for _ev, mid in r_ids),
           f"同 epoch 重放集合不符（应含后续群事件、不含 mid1）：{r_ids}")
    sse2.close()
    sse3, ready3, _ = _open_stream(port, lease_a, tok_a,
                                   last_event_id="deadbeef-1")
    expect(ready3["resync_required"] is True, "跨 epoch 必须 resync_required=true"); replay3, _ = _collect(sse3, 0.4)
    expect(not any((e.get("data") or {}).get("msg_id") == gmid1 for e in replay3),
           f"跨 epoch 不得重放旧 ring：{replay3}")
    sse3.close(); sse.close()
    return mid1, gmid1
def _admin_post(port, data, path, obj):
    raw = json.dumps(obj).encode("utf-8"); admin = (data / "admin-token").read_text(encoding="utf-8").strip()
    h = {"Authorization": f"Bearer {admin}", "Content-Type": "application/json", "Content-Length": str(len(raw)),
         "Origin": f"http://127.0.0.1:{port}", "X-WebUI": "1"}
    return _request(port, "POST", path, body=raw, headers=h)
def _leg_backlog(env, port, data, tok_a, lease_a, mid1, gmid1, expect_absent=()):
    _renew(port, tok_a, lease_a, [f"{SEAT}@{NS}"]); since = _now(120); panel_mid = None
    if not expect_absent:
        st, _, raw = _admin_post(port, data, "/api/send", {"ns": NS, "to": SEAT, "body": "panel-backlog-1"}); expect(st == 200, f"panel send 失败：{st} {raw[:120]}")
        panel_mid = (_j(raw) or {}).get("msg_id"); expect(bool(panel_mid), "panel send 缺 msg_id")
    st, _, body = _get(
        port, f"/mcp/wake/backlog?lease_id={lease_a}&since={quote(since)}&limit=50",
        tok_a)
    obj = _j(body)
    expect(st == 200 and obj.get("ok") is True and obj.get("v") == 1
           and re.fullmatch(r"[0-9a-f]{8}-\d+", obj.get("last_event_id") or "")
           and isinstance(obj.get("items"), list),
           f"backlog 响应不符：{st} {body[:200]}")
    by_id = {i["msg_id"]: i for i in obj["items"]}
    for absent in (mid1 if expect_absent else None, *expect_absent):
        if absent: expect(absent not in by_id, f"backlog 不应含 {absent}")
    if not expect_absent:
        item = by_id.get(mid1)
        expect(item is not None and item["kind"] == "message" and item["v"] == 1
               and item["ns"] == NS and item["seat"] == SEAT
               and item["from"] == OTHER and item["to"] == SEAT
               and item["body"] == "hello-seat-1" and item["wake"] is True
               and "(私聊)" in item["prompt"]
               and gmid1 not in by_id,
               f"backlog item 不符：{item} / keys={sorted(by_id)}")
        expect(all(k in item for k in (
            "v", "event_id", "kind", "ns", "seat", "msg_id", "from", "from_ns",
            "to", "ts", "reply_to", "wake", "track", "body", "prompt",
            "sender_kind", "extra")), f"backlog item 字段不全：{sorted(item)}")
        pitem = by_id.get(panel_mid)
        expect(pitem is not None and pitem["from"] == "webui-gateway"
               and pitem["body"] == "panel-backlog-1", f"backlog 未含面板 send 私信：{panel_mid}")
    fut = datetime.now(timezone.utc).astimezone() + timedelta(seconds=5)
    for s in (fut.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
              fut.astimezone(timezone.utc).isoformat(timespec="seconds")):
        st, _, raw = _get(port, f"/mcp/wake/backlog?lease_id={lease_a}&since={quote(s)}&limit=50", tok_a); expect(st == 200 and _j(raw).get("items") == [], f"UTC since 未归一化本机时区：{s} {st} {raw[:120]}")
    st, _, body = _get(port, f"/mcp/wake/backlog?lease_id={lease_a}&limit=0", tok_a)
    expect(st == 400 and _err(_j(body)).get("code") == "bad_limit",
           f"limit=0 应 400 bad_limit：{st}")
    st, _, body = _get(port, f"/mcp/wake/backlog?lease_id={lease_a}&since=bad", tok_a)
    expect(st == 400 and _err(_j(body)).get("code") == "bad_since",
           f"非法 since 应 400 bad_since：{st}")
    st, _, body = _get(port, "/mcp/wake/backlog?lease_id=" + "0" * 32, tok_a)
    expect(st == 404 and _err(_j(body)).get("code") == "unknown_lease",
           f"未知 lease backlog 应 404：{st}")
def _leg_ack(env, port, tok_a, tok_b, lease_a, mid1):
    _renew(port, tok_a, lease_a, [f"{SEAT}@{NS}"]); results_t = f"v2/local/{NS}/tasks/{OTHER}/results"; sub = _PahoSub(env, results_t)
    try:
        body = {"v": 1, "lease_id": lease_a, "seat": f"{SEAT}@{NS}",
                "msg_id": mid1, "kind": "message", "delivery": "direct"}
        st, _, raw = _post(port, "/mcp/wake/ack", body, tok_a); obj = _j(raw)
        expect(st == 200 and obj == {"ok": True, "v": 1, "acked": True,
                                     "duplicate": False},
               f"ack 首次应 200：{st} {obj}")
        msgs = sub.wait(4.0, 1); expect(len(msgs) == 1, f"未收到 results ack：{len(msgs)}"); ack = json.loads(msgs[0].payload.decode("utf-8"))
        expect(msgs[0].topic == results_t and ack.get("from") == SEAT
               and ack.get("from_ns") == NS and ack.get("to") == OTHER
               and ack.get("kind") == "ack" and ack.get("reply_to") == mid1
               and ack.get("body") == "ack:" + mid1,
               f"results ack 形状不符：{msgs[0].topic} {ack}")
        st, _, raw = _post(port, "/mcp/wake/ack", body, tok_a); obj = _j(raw)
        expect(st == 200 and obj.get("acked") is True
               and obj.get("duplicate") is True,
               f"重复 ack 应幂等 duplicate：{st} {obj}")
        more = sub.wait(0.5, 2); expect(len(more) == 1, f"重复 ack 不得二次发 MQTT：{len(more)}"); gmid = secrets.token_hex(16)
        _publish(env, f"v2/local/{NS}/groups/dev/messages",
                 _group(gmid, OTHER, "group-ack", mentions=[SEAT]))
        time.sleep(0.2)
        st, _, raw = _post(port, "/mcp/wake/ack", {
            "v": 1, "lease_id": lease_a, "seat": f"{SEAT}@{NS}",
            "msg_id": gmid, "kind": "group_message", "delivery": "direct"}, tok_a)
        obj = _j(raw)
        expect(st == 200 and obj == {"ok": True, "v": 1, "acked": False,
                                     "reason": "group_no_ack"},
               f"群 ack 应 group_no_ack：{st} {obj}")
        more = sub.wait(0.5, 2); expect(len(more) == 1, "群消息 ack 绝不得发 MQTT ack")
        st, _, raw = _post(port, "/mcp/wake/ack", {
            "v": 1, "lease_id": lease_a, "seat": f"{SEAT}@{NS}",
            "msg_id": secrets.token_hex(16), "kind": "message",
            "delivery": "direct"}, tok_a)
        expect(st == 404 and _err(_j(raw)).get("code") == "message_not_found",
               f"未知 msg_id 应 404：{st} {_j(raw)}")
        st, _, raw = _post(port, "/mcp/wake/ack", {
            "v": 1, "lease_id": lease_a, "seat": f"{FREE}@{NS}",
            "msg_id": mid1, "kind": "message", "delivery": "direct"}, tok_a)
        expect(st == 403 and _err(_j(raw)).get("code") == "seat_not_in_lease",
               f"非租约席位 ack 应 403：{st} {_j(raw)}")
        st, _, raw = _post(port, "/mcp/wake/ack", {
            "v": 1, "lease_id": lease_a, "seat": f"{SEAT}@{NS}",
            "msg_id": mid1, "kind": "message", "delivery": "direct"}, tok_b)
        expect(st == 404 and _err(_j(raw)).get("code") == "unknown_lease",
               f"他机 token 不得 ack 本租约：{st} {_j(raw)}")
    finally:
        sub.close()
    # ResponseTopic / CorrelationData 缓存 + 同步回执
    _renew(port, tok_a, lease_a, [f"{SEAT}@{NS}"]); sync_mid = secrets.token_hex(16); resp_topic = f"v2/local/{NS}/tasks/{sync_mid}/result"; sub2 = _PahoSub(env, resp_topic)
    try:
        _paho_publish(env, f"v2/local/{NS}/tasks/{SEAT}/inbox",
                      _msg(sync_mid, OTHER, SEAT, "sync-ack"),
                      response_topic=resp_topic, correlation=b"corr-b46")
        time.sleep(0.35)
        st, _, raw = _post(port, "/mcp/wake/ack", {
            "v": 1, "lease_id": lease_a, "seat": f"{SEAT}@{NS}",
            "msg_id": sync_mid, "kind": "message", "delivery": "direct"}, tok_a)
        expect(st == 200 and _j(raw).get("acked") is True,
               f"ResponseTopic ack 失败：{st} {_j(raw)}")
        msgs = sub2.wait(4.0, 1)
        expect(len(msgs) == 1 and msgs[0].topic == resp_topic,
               f"未收到 ResponseTopic 同步回执：{len(msgs)}")
        ack = json.loads(msgs[0].payload.decode("utf-8"))
        expect(ack.get("kind") == "ack" and ack.get("reply_to") == sync_mid
               and ack.get("from") == SEAT,
               f"同步回执形状不符：{ack}")
        corr = getattr(getattr(msgs[0], "properties", None), "CorrelationData", None); expect(corr == b"corr-b46", f"CorrelationData 未回带：{corr!r}")
    finally:
        sub2.close()
def _leg_conflict(env, port, tok_a, tok_b, lease_a, lease_b):
    _renew(port, tok_a, lease_a, [f"{SEAT}@{NS}"]); _renew(port, tok_b, lease_b, [f"{OTHER}@{NS}"])
    # 1) 旧 agentd 活 status fresh -> 409；force 接管
    _seed_status(env, NS, FREE, "old-agentd-1", "m-old", age_s=0); st, obj, _ = _lease(port, tok_a, [f"{FREE}@{NS}"])
    expect(st == 409 and obj.get("ok") is False and _err(obj).get("code") == "lease_conflict"
           and _err(obj).get("details", {}).get("seat") == f"{FREE}@{NS}"
           and _err(obj).get("details", {}).get("holder") == "old-agentd-1"
           and _err(obj).get("details", {}).get("machine") == "m-old"
           and isinstance(_err(obj).get("details", {}).get("heartbeat_age_s"), (int, float))
           and _err(obj).get("hint"),
           f"fresh 旧 status 应 409 lease_conflict：{st} {obj}")
    st, obj, _ = _lease(port, tok_a, [f"{FREE}@{NS}"], force=True)
    expect(st == 200 and obj.get("ok") is True
           and any("force=true" in w for w in obj.get("warnings") or []),
           f"force 接管应 200+warnings：{st} {obj}")
    free_lease = obj["lease_id"]; stp = _poll(lambda: _retained_json(env, f"v2/local/{NS}/agents/{FREE}/status"), lambda v: v and v.get("status") == "online" and v.get("holder") == obj["holder"])
    expect(stp and stp["status"] == "online"
           and stp["holder"] == obj["holder"], f"force 后 status 未接管：{stp}")
    # 2) stale 旧 status 不冲突
    _seed_status(env, NS, FIVE, "old-stale", "m-old", age_s=3600); st, obj, _ = _lease(port, tok_a, [f"{FIVE}@{NS}"]); expect(st == 200, f"stale 旧 status 不应阻塞租约：{st} {obj}"); five_lease = obj["lease_id"]
    # 3) 他租约冲突 + force 接管（旧租约流收到 lease_lost holder_overwritten）
    sse_b, _, _ = _open_stream(port, lease_b, tok_b); st, obj, _ = _lease(port, tok_a, [f"{OTHER}@{NS}"])
    expect(st == 409 and _err(obj).get("code") == "lease_conflict"
           and _err(obj).get("details", {}).get("seat") == f"{OTHER}@{NS}"
           and _err(obj).get("details", {}).get("holder") == "cloud-" + lease_b[:8],
           f"他租约持有席位应 409：{st} {obj}")
    st, obj, _ = _lease(port, tok_a, [f"{OTHER}@{NS}"], force=True); expect(st == 200 and obj.get("warnings"), f"force 抢占他租约失败：{st} {obj}"); other_lease = obj["lease_id"]; lost, _ = _wait_event(sse_b, ("lease_lost",), timeout=2.0)
    expect(lost is not None and lost["data"]["reason"] == "holder_overwritten"
           and lost["data"]["seat"] == f"{OTHER}@{NS}",
           f"旧租约流未收到 holder_overwritten：{lost}")
    sse_b.close()
    # 4) 存续期 status holder 覆写 -> conflict 停推 + force 恢复
    _renew(port, tok_a, lease_a, [f"{SEAT}@{NS}"]); sse_a, _, _ = _open_stream(port, lease_a, tok_a); lost = None
    for _ in range(3):
        _seed_status(env, NS, SEAT, "rogue-old", "m-rogue", age_s=0); lost, _ = _wait_event(sse_a, ("lease_lost",), timeout=1.5)
        if lost is not None: break
    expect(lost is not None and lost["data"]["reason"] == "holder_overwritten"
           and lost["data"]["seat"] == f"{SEAT}@{NS}",
           f"holder 覆写未推 lease_lost：{lost}")
    _seed_status(env, NS, SEAT, "rogue-old", "m-rogue", age_s=0); mid_drop = secrets.token_hex(16)
    _publish(env, f"v2/local/{NS}/tasks/{SEAT}/inbox",
             _msg(mid_drop, OTHER, SEAT, "during-conflict"))
    evs, _ = _collect(sse_a, 0.7)
    expect(not any((e.get("data") or {}).get("msg_id") == mid_drop for e in evs),
           "conflict 期间不得继续推送该席事件")
    st, obj, _ = _lease(port, tok_a, [f"{SEAT}@{NS}"], lease_id=lease_a)
    expect(st == 409 and _err(obj).get("code") == "lease_conflict",
           f"未 force 续期 conflict 席位应 409：{st} {obj}")
    _renew_force = _lease(port, tok_a, [f"{SEAT}@{NS}"], lease_id=lease_a,
                          force=True)
    expect(_renew_force[0] == 200 and _renew_force[1].get("warnings"),
           f"force 续期恢复失败：{_renew_force[0]} {_renew_force[1]}")
    mid_ok = secrets.token_hex(16)
    _publish(env, f"v2/local/{NS}/tasks/{SEAT}/inbox",
             _msg(mid_ok, OTHER, SEAT, "after-recover"))
    ev, _ = _wait_event(sse_a, ("message",), msg_id=mid_ok, timeout=3.0); expect(ev is not None, "force 恢复后应继续推送"); sse_a.close()
    return free_lease, five_lease, other_lease
def _leg_expire_offline(env, port, tok_a, lease_a):
    _renew(port, tok_a, lease_a, [f"{SEAT}@{NS}"]); sse, _, _ = _open_stream(port, lease_a, tok_a); lost, _ = _wait_event(sse, ("lease_lost",), timeout=TTL + 3.0)
    expect(lost is not None and lost["data"]["reason"] == "expired"
           and lost["data"]["seat"] == "*",
           f"TTL 过期未推 lease_lost(expired)：{lost}")
    evs, _ = _collect(sse, 0.3); expect(not evs, f"expired 后流应关闭：{evs}"); sse.close()
    stp = _poll(lambda: _retained_json(env, f"v2/local/{NS}/agents/{SEAT}/status"), lambda v: v and v.get("status") == "offline"); expect(stp and stp["status"] == "offline", f"TTL 过期未代发 offline：{stp}"); st, _, body = _get(port, f"/mcp/wake/backlog?lease_id={lease_a}", tok_a)
    expect(st == 404 and _err(_j(body)).get("code") == "unknown_lease",
           f"过期 lease 应 404：{st} {_j(body)}")
    # 显式 offline
    st, obj, _ = _lease(port, tok_a, [f"{SEAT}@{NS}"], machine="client-m"); expect(st == 200, f"过期后重租失败：{st} {obj}"); lease_new = obj["lease_id"]; sse2, _, _ = _open_stream(port, lease_new, tok_a)
    st, _, raw = _post(port, "/mcp/wake/offline",
                       {"v": 1, "lease_id": lease_new}, tok_a)
    expect(st == 200 and _j(raw) == {"ok": True, "v": 1,
                                     "released": [f"{SEAT}@{NS}"]},
           f"offline 响应不符：{st} {_j(raw)}")
    lost2, _ = _wait_event(sse2, ("lease_lost",), timeout=2.5)
    expect(lost2 is not None and lost2["data"]["reason"] == "shutdown"
           and lost2["data"]["seat"] == "*",
           f"offline 未推 lease_lost(shutdown)：{lost2}")
    sse2.close(); stp = _poll(lambda: _retained_json(env, f"v2/local/{NS}/agents/{SEAT}/status"), lambda v: v and v.get("status") == "offline"); expect(stp and stp["status"] == "offline", f"offline 未代发 status offline：{stp}")
    st, _, body = _post(port, "/mcp/wake/ack", {
        "v": 1, "lease_id": lease_new, "seat": f"{SEAT}@{NS}",
        "msg_id": secrets.token_hex(16), "kind": "message",
        "delivery": "direct"}, tok_a)
    expect(st == 404 and _err(_j(body)).get("code") == "unknown_lease",
           f"offline 后 lease 应 404：{st} {_j(body)}")
def _leg_confirm_cached():
    from webui_delivery import DeliveryMixin
    class Store:
        def confirm_pending(self, ids):
            return len(ids)
        def mark_replied(self, pairs):
            self.replied = pairs
    class Arc:
        def __init__(self, rows):
            self.rows, self.calls = rows, []
        def get_message(self, mid):
            self.calls.append(mid)
            return self.rows.get(mid)
        def add_event(self, kind, ns, detail):
            return 1
    class Hub:
        def __init__(self):
            self.events = []
        def publish(self, ev, data):
            self.events.append((ev, data))
    def mk(rows):
        d = type("D", (DeliveryMixin,), {})(); d.public_ns = "public"; d.pool = {"public": SimpleNamespace(store=Store())}; d.archive, d.hub = Arc(rows), Hub()
        return d
    d = mk({"m1": {"ns": "demo"}, "m2": None}); DeliveryMixin._confirm(d, "public", ["m1", "m2"], "delivered")
    expect(d.archive.calls == ["m1", "m2"],
           f"_confirm 每 mid 应仅查一次 _pending_ns：{d.archive.calls}")
    logs = [(p.get("ns"), p.get("detail")) for e, p in d.hub.events if e == "log"]
    expect(logs == [("demo", {"ids": ["m1"], "state": "delivered"}),
                    ("public", {"ids": ["m2"], "state": "delivered"})],
           f"_confirm 分组日志错：{logs}")
    pend = [(p.get("msg_id"), p.get("ns"), p.get("state"))
            for e, p in d.hub.events if e == "pending"]
    expect(pend == [("m1", "demo", "delivered"), ("m2", "public", "delivered")],
           f"_confirm pending 序错：{pend}")
    d2 = mk({}); DeliveryMixin._confirm(d2, "public", [], "replied", replied_ids=["x"]); expect(d2.archive.calls == [], f"空 ids 不应查 get_message：{d2.archive.calls}")
    expect(len([1 for e, _p in d2.hub.events if e == "log"]) == 1,
           "空 ids 应回落 public 日志")
def case_b46_cloud_wake_base(env) -> None:
    if not _webui_ready(): skip("webui_server.py 尚未就绪")
    env.subenv["MCP_ALLOWED_ORIGINS"] = "https://ok.example"
    for aid in (SEAT, OTHER, FREE, FIVE):
        rc, out, err = env.register(aid, ns=NS); expect(rc == 0, f"register {aid} 失败：{out}{err}"); env.seed(NS, aid, _card(aid, [], ns=NS), None)
    rc, out, err = env.register(HSEAT, ns=HID); expect(rc == 0, f"register {HSEAT} 失败：{out}{err}"); env.seed(HID, HSEAT, _card(HSEAT, [], ns=HID), None); port = _free_port()
    data = env.tmp / "b46-wake-data"
    p, port, data = _spawn_webui_port(
        env, port=port, data_dir=data, auth_mode="on",
        extra_args=["--wake-heartbeat", str(HB), "--wake-ttl", str(TTL),
                    "--wake-ping", str(PING)])
    try:
        tok_a = _issue_token(env, data, "b46-mach-a"); tok_b = _issue_token(env, data, "b46-mach-b")
        for aid in (SEAT, OTHER, FREE, FIVE): _wait_card_archived(port, NS, aid)
        _wait_card_archived(port, HID, HSEAT); _leg_auth(env, port, data, tok_a); _leg_gates(env, port, data, tok_a); lease_a, _holder, lease_b = _leg_lease_status(env, port, tok_a, tok_b)
        mid1, gmid1 = _leg_stream_events(env, port, tok_a, lease_a); _leg_backlog(env, port, data, tok_a, lease_a, mid1, gmid1); _leg_ack(env, port, tok_a, tok_b, lease_a, mid1)
        _leg_backlog(env, port, data, tok_a, lease_a, mid1, gmid1,
                     expect_absent=(mid1,))
        _leg_conflict(env, port, tok_a, tok_b, lease_a, lease_b); _leg_expire_offline(env, port, tok_a, lease_a); run_tombstone_legs(port, tok_a, lambda t: _retained_json(env, t))
    finally:
        _stop(p)
    _leg_confirm_cached(); _leg_mutations(env)
    print("[b46-cloud-wake-base] 鉴权/门控/租约心跳/SSE 定向过滤/重放与 backlog/ack/"
          "冲突 force/过期 offline + _confirm 单次查询 全绿")
if __name__ == "__main__":
    from matrix.env import Env; _env = Env(18841, sys.executable)
    try:
        _env.start_broker(); case_b46_cloud_wake_base(_env); print("[b46-cloud-wake-base] PASS")
    finally:
        _env.cleanup()
