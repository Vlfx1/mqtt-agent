"""b59-wake-backlog：批59 T2 云 /backlog keyset 分页 / 环淘汰断流 / 租约限额 / ResponseTopic。"""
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
from matrix.paths import APP_DIR, HERE
from matrix.tiers import skip_mutations

_PROBE = r'''
import io, json, re, secrets, sys, tempfile, threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

code = sys.argv[1]
sys.path.insert(0, code)
import webui_wake as W
from webui_archive import Archive
from webui_mcp_auth import issue_machine_token


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


tmp = Path(sys.argv[2]); tmp.mkdir(parents=True, exist_ok=True)
_, tok = issue_machine_token(tmp, "probe-m")
arc = Archive(tmp / "archive.db")


class Info:
    rc = 0


class Client:
    def __init__(self):
        self.sent = []
    def publish(self, topic, payload, qos=1, retain=False, properties=None):
        self.sent.append((topic, json.loads(payload), properties))
        return Info()


class H:
    def __init__(self, body=b"", method="GET"):
        self.headers = {}
        self.rfile = io.BytesIO(body)
        self.wfile = io.BytesIO()
        self.command = method
        self.close_connection = False
        self._body_consumed = False
        self.status = 0
    def send_response(self, code):
        self.status = int(code)
    def send_header(self, k, v):
        pass
    def end_headers(self):
        pass
    def _remote_real(self):
        return "127.0.0.1"


client = Client()
gw = SimpleNamespace(
    data=tmp, args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883),
    connected=threading.Event(), _hidden_ns=set(), _purged_ns=set(),
    archive=arc, _client=client, _stop=threading.Event())
gw.connected.set()
hub = W.WakeHub(gw, heartbeat=30.0, ttl=120.0, ping=15.0)
gw.wake = hub


def post(path, obj):
    raw = json.dumps(obj).encode("utf-8")
    h = H(raw, "POST")
    h.headers = {"Authorization": "Bearer " + tok,
                 "Content-Type": "application/json",
                 "Content-Length": str(len(raw))}
    W.handle_wake_post(h, gw, path)
    return h.status, json.loads(h.wfile.getvalue().decode("utf-8"))


def get(path, qs):
    h = H()
    h.headers = {"Authorization": "Bearer " + tok}
    W.handle_wake_get(h, gw, path, qs)
    return h.status, json.loads(h.wfile.getvalue().decode("utf-8"))


arc.mcp_agent_allow("demo", "alice", broadcast=False)
st, lease = post("/mcp/wake/lease",
                 {"v": 1, "seats": ["alice@demo"], "machine": "m1"})
expect(st == 200 and lease.get("ok") is True, f"lease failed: {st} {lease}")
lid = lease["lease_id"]

# 1) >15min 前 65 条未读（含 panel webui-gateway send 方向）keyset 分页 0 漏 0 重
base = datetime.now(timezone.utc).astimezone() - timedelta(minutes=20)
ids = []
for i in range(65):
    mid = f"{i:032x}"
    ids.append(mid)
    frm = "webui-gateway" if i == 64 else "peer"
    direction = "send" if i == 64 else "inbox"
    arc.add_message({"id": mid, "ts": "t", "from": frm, "to": "alice",
                     "body": f"BODY-{i:02d}"}, ns="demo", topic="t",
                    direction=direction, from_ns="demo")
    recv = (base + timedelta(seconds=i)).isoformat(timespec="seconds")
    arc.db.execute("UPDATE messages SET received_at=? WHERE msg_id=?", (recv, mid))
arc.db.commit()

sent_before = len(client.sent)
st, page1 = get("/mcp/wake/backlog", {"lease_id": [lid], "limit": ["20"]})
expect(st == 200 and page1.get("has_more") is True
       and isinstance(page1.get("next_cursor"), str) and page1["next_cursor"]
       and re.fullmatch(r"[0-9a-f]{8}-\d+", page1.get("last_event_id") or ""),
       f"page1 shape: {st} {page1}")
eid1 = page1["last_event_id"]
cur = page1["next_cursor"]
cursor0 = cur
expect(len(client.sent) == sent_before, "backlog 不应发布 ack")

# 页间推进 hub 事件：后续页仍锁定首页 high_water_event_id
gen = hub._leases[lid].seats[("demo", "alice")].gen
hub._append_event("message", {"v": 1, "kind": "message", "ns": "demo",
                              "seat": "alice", "msg_id": "f" * 32},
                  lid, "demo", "alice", gen)

seen = [i["msg_id"] for i in page1["items"]]
eids = [eid1]
for page_no in range(2, 8):
    st, obj = get("/mcp/wake/backlog",
                  {"lease_id": [lid], "limit": ["20"], "cursor": [cur]})
    expect(st == 200 and obj.get("last_event_id") == eid1
           and all(i.get("event_id") == eid1 for i in obj.get("items") or []),
           f"page{page_no} high_water drifted: {st} {obj.get('last_event_id')} vs {eid1}")
    eids.append(obj.get("last_event_id"))
    seen += [i["msg_id"] for i in obj.get("items") or []]
    if not obj.get("has_more"):
        expect(obj.get("next_cursor") in (None, ""), f"tail next_cursor: {obj}")
        break
    cur = obj["next_cursor"]
else:
    raise AssertionError("backlog pagination did not terminate")

expect(len(seen) == 65 and len(set(seen)) == 65 and set(seen) == set(ids),
       f"pagination coverage: n={len(seen)} uniq={len(set(seen))} missing={set(ids)-set(seen)}")
expect(seen == ids, "keyset order must be (received_at, msg_id) ASC")
st, tail = get("/mcp/wake/backlog",
               {"lease_id": [lid], "limit": ["50"], "cursor": [page1["next_cursor"]]})
expect(st == 200, f"second page fetch failed: {st} {tail}")
expect(any(i["msg_id"] == ids[64] and i["from"] == "webui-gateway"
           for i in tail["items"]), "panel message missing in tail page")

st, bad = get("/mcp/wake/backlog", {"lease_id": [lid], "cursor": ["not-a-cursor"]})
expect(st == 400 and bad.get("error", {}).get("code") == "bad_cursor", f"bad cursor: {st} {bad}")

# 1b) cursor HMAC 绑定 lease/epoch：跨 lease / 篡改签名 / 无签名旧式 / 跨 epoch 均 400
arc.mcp_agent_allow("demo", "bob", broadcast=False)
st, lease_b = post("/mcp/wake/lease",
                   {"v": 1, "seats": ["bob@demo"], "machine": "m2"})
expect(st == 200 and lease_b.get("ok") is True, f"bob lease failed: {st} {lease_b}")
lid_b = lease_b["lease_id"]
st, o = get("/mcp/wake/backlog", {"lease_id": [lid_b], "cursor": [cursor0]})
expect(st == 400 and o.get("error", {}).get("code") == "bad_cursor",
       f"cross-lease cursor replay: {st} {o}")
tampered = cursor0[:-1] + ("0" if cursor0[-1] != "0" else "1")
st, o = get("/mcp/wake/backlog", {"lease_id": [lid], "cursor": [tampered]})
expect(st == 400 and o.get("error", {}).get("code") == "bad_cursor",
       f"tampered cursor signature: {st} {o}")
unsigned = cursor0.split(".", 1)[0]
st, o = get("/mcp/wake/backlog", {"lease_id": [lid], "cursor": [unsigned]})
expect(st == 400 and o.get("error", {}).get("code") == "bad_cursor",
       f"unsigned forged cursor: {st} {o}")
old_epoch = hub.epoch
hub.epoch = "00000000" if old_epoch != "00000000" else "11111111"
st, o = get("/mcp/wake/backlog", {"lease_id": [lid], "cursor": [cursor0]})
hub.epoch = old_epoch
expect(st == 400 and o.get("error", {}).get("code") == "bad_cursor",
       f"cross-epoch cursor: {st} {o}")

# 2) 已开流 ring 淘汰：stream_wait 主动关闭；旧 Last-Event-ID 走 resync
st, opened = hub.open_stream(lid, "probe-m", "")
expect(st == 0, f"open_stream failed: {st} {opened}")
stream = opened["stream"]
for i in range(600):
    hub._append_event("message", {"v": 1, "kind": "message", "ns": "demo",
                                  "seat": "alice", "msg_id": f"{i:032x}"},
                      lid, "demo", "alice", gen)
expect(hub.lease_evicted_seq(lid) > 0, "ring eviction did not advance")
events, lost, closing = hub.stream_wait(stream, 0.01)
expect(closing is True and stream.closed is True,
       f"evicted stream not closed: {closing} {stream.closed}")
hub.close_stream(stream)
st, opened2 = hub.open_stream(lid, "probe-m", f"{hub.epoch}-1")
expect(st == 0 and opened2.get("resync") is True,
       f"evicted old cursor must resync: {st} {opened2}")
hub.close_stream(opened2["stream"])

# 3) 租约限额：seats>64 / caps 单项>64 / raw_machine 非法
st, o = post("/mcp/wake/lease", {"v": 1, "seats": [f"s{i}@demo" for i in range(65)],
                                 "machine": "m1"})
expect(st == 400 and o.get("error", {}).get("code") == "bad_seats", f"seats cap: {st} {o}")
st, o = post("/mcp/wake/lease", {"v": 1, "seats": ["alice@demo"],
                                 "caps": ["x" * 65], "machine": "m1"})
expect(st == 400 and o.get("error", {}).get("code") == "bad_caps", f"caps item cap: {st} {o}")
for bad_m in ("bad machine!", "a" * 65, "-lead", ""):
    st, o = post("/mcp/wake/lease", {"v": 1, "seats": ["alice@demo"],
                                     "machine": bad_m})
    expect(st == 400 and o.get("error", {}).get("code") == "bad_machine",
           f"raw_machine {bad_m!r} not rejected: {st} {o}")
st, o = post("/mcp/wake/lease", {"v": 1, "lease_id": lid,
                                 "seats": ["alice@demo"], "machine": "node-1.a_b"})
expect(st == 200 and o.get("machine") == "node-1.a_b", f"valid raw_machine: {st} {o}")

# 4) _publish_ack ResponseTopic 校验：通配回落 results；合法精确保留
mid = "e" * 32
ok1 = hub._publish_ack("demo", "alice", mid,
                       {"from": "peer", "from_ns": "demo",
                        "response_topic": "#"})
expect(ok1 and client.sent[-1][0] == "v2/local/demo/tasks/peer/results"
       and client.sent[-1][2] is None,
       f"wildcard response_topic not fallen back: {client.sent[-1:]}")
ok2 = hub._publish_ack("demo", "alice", mid,
                       {"from": "peer", "from_ns": "demo",
                        "response_topic": f"v2/local/demo/tasks/{mid}/result"})
expect(ok2 and client.sent[-1][0] == f"v2/local/demo/tasks/{mid}/result",
       f"valid response_topic rejected: {client.sent[-1:]}")
ok3 = hub._publish_ack("demo", "alice", mid,
                       {"from": "peer", "from_ns": 123,
                        "response_topic": "#"})
expect(ok3 and client.sent[-1][0] == "v2/local/demo/tasks/peer/results",
       f"non-str from_ns not safely fallen back: {ok3} {client.sent[-1:]}")

print("B59_WAKE_OK")
'''


def _run_probe(env: Env, code_dir: Path) -> subprocess.CompletedProcess:
    p = env.tmp / f"b59-wb-probe-{uuid.uuid4().hex[:6]}.py"
    p.write_text(_PROBE, encoding="utf-8")
    return subprocess.run(
        [env.python, str(p), str(code_dir),
         str(env.tmp / f"b59-wb-probe-{uuid.uuid4().hex[:6]}")],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=env.subenv, timeout=90)


def case_b59_wake_backlog(env: Env) -> None:
    base = _run_probe(env, APP_DIR)
    out = (base.stdout or "") + (base.stderr or "")
    expect(base.returncode == 0 and "B59_WAKE_OK" in out,
           f"b59-wake-backlog 基线失败：rc={base.returncode}\n{out[-2000:]}")
    if not skip_mutations():
        mut = env.tmp / f"b59-mut-hasmore-{uuid.uuid4().hex[:4]}"
        if mut.exists():
            shutil.rmtree(mut)
        shutil.copytree(APP_DIR, mut, ignore=shutil.ignore_patterns("__pycache__"))
        tgt = mut / "webui_wake.py"
        src = tgt.read_text(encoding="utf-8")
        old = "has_more = len(raw) > limit"
        expect(old in src, "b59 变异锚缺失")
        tgt.write_text(src.replace(old, "has_more = False", 1), encoding="utf-8")
        r = _run_probe(env, mut)
        rout = (r.stdout or "") + (r.stderr or "")
        expect(r.returncode != 0 and "B59_WAKE_OK" not in rout,
               f"has_more 变异未翻红：rc={r.returncode} {rout[-800:]}")
    print("[b59-wake-backlog] keyset 分页/环淘汰断流/租约限额/ResponseTopic 全绿")


run = case_b59_wake_backlog


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B59_PORT", "18959")), sys.executable)
    try:
        case_b59_wake_backlog(_env)
        print("[b59-wake-backlog] PASS")
    finally:
        _env.cleanup()
