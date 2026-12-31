"""b49-wake-silent-bundle：批49 T2 WakeHub 静默捎带/backlog 排已读 + 批50 T2 ack 标读结算
（D-2=A1：direct 标读主+静默+水位闭合、queued 零标读；含 6 组真红变异）。"""
from __future__ import annotations

import ast
import os
import shutil
import textwrap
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
import io, json, secrets, sys, tempfile, threading, time
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

code = sys.argv[1]
sys.path.insert(0, code)
import webui_wake as W
import webui_wake_silent as S
from webui_archive import Archive
from webui_mcp_auth import issue_machine_token


def now_iso(offset=0):
    return (datetime.now(timezone.utc).astimezone()
            - timedelta(seconds=offset)).isoformat(timespec="seconds")


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


def mid():
    return secrets.token_hex(16)


class Client:
    def __init__(self):
        self.ok = True
        self.published = []

    def publish(self, topic, payload=None, *a, **k):
        self.published.append((topic, payload))
        return SimpleNamespace(rc=0 if self.ok else 1)


class Handler:
    def __init__(self, body, method="POST"):
        self.headers = {"Authorization": "Bearer " + tok,
                        "Content-Type": "application/json",
                        "Content-Length": str(len(body))}
        self.rfile = io.BytesIO(body)
        self.wfile = io.BytesIO()
        self.command = method
        self.close_connection = False

    def send_response(self, code, message=None):
        self.status = int(code)

    def send_header(self, key, value):
        pass

    def end_headers(self):
        pass

    def _remote_real(self):
        return "127.0.0.1"


def post(gw, path, obj):
    h = Handler(json.dumps(obj).encode("utf-8"))
    W.handle_wake_post(h, gw, path)
    try:
        return h.status, json.loads(h.wfile.getvalue().decode("utf-8"))
    except Exception:
        return getattr(h, "status", 0), {}


def get(gw, path, qs):
    h = Handler(b"", "GET")
    W.handle_wake_get(h, gw, path, qs)
    try:
        return h.status, json.loads(h.wfile.getvalue().decode("utf-8"))
    except Exception:
        return getattr(h, "status", 0), {}


tmp = Path(sys.argv[2]); tmp.mkdir(parents=True, exist_ok=True)
_issue, tok = issue_machine_token(tmp, "probe-m")
arc = Archive(tmp / "archive.db")
client = Client()
gw = SimpleNamespace(
    data=tmp, args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883),
    connected=threading.Event(), _hidden_ns=set(), _purged_ns=set(),
    archive=arc, _client=client, _stop=threading.Event())
gw.connected.set()
hub = W.WakeHub(gw, heartbeat=30.0, ttl=120.0, ping=15.0)
gw.wake = hub


def lease_for(seat):
    arc.mcp_agent_allow("demo", seat, broadcast=False)
    st, obj = post(gw, "/mcp/wake/lease",
                   {"v": 1, "seats": [f"{seat}@demo"], "machine": "m1"})
    expect(st == 200 and obj.get("ok") is True, f"lease {seat} 失败：{st} {obj}")
    return obj["lease_id"]


def add_row(mid_, frm, to, body, ns="demo", direction="inbox", ts_val=None,
            from_ns=None):
    arc.add_message({"id": mid_, "ts": ts_val or now_iso(), "from": frm,
                     "from_ns": from_ns if from_ns is not None else ns,
                     "to": to, "body": body},
                    ns=ns, topic="t", direction=direction,
                    from_ns=from_ns if from_ns is not None else ns)


def silent(ns, seat, mid_, frm, body, *, direction="inbox", ts_val=None,
           received_at=None, from_ns=None):
    add_row(mid_, frm, seat, body, ns=ns, direction=direction,
            ts_val=ts_val, from_ns=from_ns)
    if received_at is not None:
        arc.db.execute("UPDATE messages SET received_at=? WHERE msg_id=?",
                       (received_at, mid_))
        arc.db.commit()
    hub.on_inbox_message(ns, seat, {
        "id": mid_, "ts": ts_val or now_iso(), "from": frm,
        "from_ns": from_ns if from_ns is not None else ns, "to": seat,
        "body": body, "wake": False}, None, True)


def wake(ns, seat, mid_, body, *, ts_val=None, from_ns="demo"):
    add_row(mid_, "peer", seat, body, ns=ns, ts_val=ts_val, from_ns=from_ns)
    hub.on_inbox_message(ns, seat, {
        "id": mid_, "ts": ts_val or now_iso(), "from": "peer",
        "from_ns": from_ns, "to": seat, "body": body, "wake": True}, None, True)
    return hub.last_event_for_lease(hub._seat_owner.get((ns, seat)))


def read_set():
    return {r[0] for r in arc.db.execute("SELECT msg_id FROM mcp_read").fetchall()}


lid = lease_for("alice")

# 1) 静默私信本身不得触发 SSE 推送；持久化 id 仍写入 wake-silent.json
before = hub.buffered_event_count(lid)
sil1, sil2 = mid(), mid()
silent("demo", "alice", sil1, "peer", "静默一", ts_val=now_iso(30))
expect(hub.buffered_event_count(lid) == before, "静默私信不应触发 SSE 推送")
expect(sil1 in (tmp / "wake-silent.json").read_text(encoding="utf-8"),
       "静默 id 未持久化")
silent("demo", "alice", sil2, "peer", "静默二 😀", ts_val=now_iso(20))

# 负向候选：已读 / 自发 / 他席 / 他 ns / send 方向 / 超窗 / 当前主 mid
sil_read = mid()
silent("demo", "alice", sil_read, "peer", "ALREADY-READ")
arc.mcp_mark_read("demo", "alice", sil_read)
sil_self = mid()
silent("demo", "alice", sil_self, "alice", "SELF-ECHO", from_ns="demo")
sil_other = mid()
silent("demo", "bob", sil_other, "peer", "OTHER-SEAT")
sil_other_ns = mid()
silent("otherns", "alice", sil_other_ns, "peer", "OTHER-NS")
sil_send = mid()
silent("demo", "alice", sil_send, "webui-gateway", "SEND-DIR",
       direction="send")
sil_old = mid()
silent("demo", "alice", sil_old, "peer", "OLD-SILENT",
       ts_val=now_iso(7200), received_at=now_iso(7200))

main1 = mid()
with hub._lock:
    hub._silent_ids[main1] = True          # 即使误入集合也必须被 current_mid 排除
ev = wake("demo", "alice", main1, "MAIN-BODY-1")
expect(ev["msg_id"] == main1 and ev["kind"] == "message",
       f"主唤醒事件异常：{ev}")
expect(ev["extra"].get("bundled_silent_ids") == [sil1, sil2],
       f"bundled ids 不符：{ev['extra']}")
p = ev["prompt"]
expect("MAIN-BODY-1" in p and "静默一" in p and "静默二" in p,
       f"主消息或静默未进 prompt：{p[:500]}")
expect("ALREADY-READ" not in p and "SELF-ECHO" not in p
       and "OTHER-SEAT" not in p and "OTHER-NS" not in p
       and "SEND-DIR" not in p and "OLD-SILENT" not in p,
       f"不合格静默泄漏进 prompt：{p[:800]}")
expect("另有 1 条更早静默未读" in p, f"超窗 notice 缺失：{p[:400]}")
expect(S.utf16_units(p) <= 30000, f"prompt 超 UTF-16 预算：{S.utf16_units(p)}")
expect(main1 not in read_set(), "主消息不应自动标读")
key1 = (lid, "demo", "alice", main1)
expect(key1 in hub._bundled and hub._bundled[key1] == (sil1, sil2),
       f"服务端 bundled LRU 内容不符：{hub._bundled.get(key1)}")

# 2) ack（批50 D-2=A1）：503 绝不标读也不记水位；queued 只记水位、绝不标读
#    （主消息与静默均不标读）；不代发静默 delivered 回执
bogus = mid()
add_row(bogus, "peer", "alice", "BOGUS-UNREAD")
client.published.clear()
client.ok = False
st, obj = post(gw, "/mcp/wake/ack", {
    "v": 1, "lease_id": lid, "seat": "alice@demo", "msg_id": main1,
    "kind": "message", "delivery": "queued",
    "bundled_silent_ids": [bogus]})
expect(st == 503, f"ack 发布失败应 503：{st} {obj}")
expect(not ({sil1, sil2, main1} & read_set()) and not hub._queued_acked,
       "503 时被提前标读或记水位")
client.ok = True
client.published.clear()
st, obj = post(gw, "/mcp/wake/ack", {
    "v": 1, "lease_id": lid, "seat": "alice@demo", "msg_id": main1,
    "kind": "message", "delivery": "queued",
    "bundled_silent_ids": [bogus]})
expect(st == 200 and obj.get("acked") is True and obj.get("duplicate") is False,
       f"queued ack 失败：{st} {obj}")
expect(not ({sil1, sil2, main1, bogus} & read_set()), f"queued ack 误标读：{read_set()}")
expect(hub._queued_acked.get((lid, "demo", "alice")) == [main1],
       f"queued 未记入水位 LRU：{hub._queued_acked}")
payloads = [json.loads(pl.decode("utf-8") if isinstance(pl, bytes) else pl)
            for _t, pl in client.published if pl]
expect(len(payloads) == 1 and payloads[0].get("reply_to") == main1
       and payloads[0].get("body") == "ack:" + main1,
       f"ack 回执形状异常或代发静默 delivered：{payloads}")
expect(all(sil1 not in json.dumps(x) and sil2 not in json.dumps(x)
           for x in payloads), "不得代发静默 delivered 回执")

# 3) queued 之后补发 direct（duplicate=True）：幂等标读主消息 + 捎带静默 +
#    弹出并闭合更早 queued，且不重发 MQTT
pub_before = len(client.published)
st, obj = post(gw, "/mcp/wake/ack", {
    "v": 1, "lease_id": lid, "seat": "alice@demo", "msg_id": main1,
    "kind": "message", "delivery": "direct"})
expect(st == 200 and obj.get("duplicate") is True,
       f"duplicate ack 响应异常：{st} {obj}")
expect({sil1, sil2} <= read_set(), "duplicate ack 未补齐标读")
expect(main1 in read_set(), "direct 未标读主消息")
expect(bogus not in read_set(), "客户端伪造 bundled id 被标读")
expect((lid, "demo", "alice") not in hub._queued_acked, "direct 未弹出 queued 水位")
expect(len(client.published) == pub_before, "duplicate ack 不得重发 MQTT")

# 4) direct 路径：主消息与捎带静默全部标读
sil_direct = mid()
silent("demo", "alice", sil_direct, "peer", "DIRECT-SILENT")
main_direct = mid()
wake("demo", "alice", main_direct, "MAIN-DIRECT")
client.published.clear()
st, obj = post(gw, "/mcp/wake/ack", {
    "v": 1, "lease_id": lid, "seat": "alice@demo", "msg_id": main_direct,
    "kind": "message", "delivery": "direct"})
expect(st == 200 and sil_direct in read_set() and main_direct in read_set(),
       f"direct ack 标读异常：{st} {obj} {read_set()}")

# 4) 群聊事件不夹带私信静默
gmid = mid()
hub.on_group_message("demo", "dev", {
    "id": gmid, "from": "peer", "from_ns": "demo", "body": "GROUP-BODY",
    "mentions": ["alice"], "mention_all": False, "wake": True}, {
    "msg_id": gmid, "seq": 1, "from": "peer", "from_ns": "demo",
    "body": "GROUP-BODY", "mentions": ["alice"], "mention_all": False,
    "ts": now_iso()})
gev = hub.last_event_for_lease(lid)
expect(gev["kind"] == "group_message" and gev["extra"] == {}
       and "静默一" not in gev["prompt"] and "DIRECT-SILENT" not in gev["prompt"],
       f"群聊夹带私信静默：{gev}")

# 5) backlog 排 mcp_read 与静默；未读普通信仍保留
read_mid, unread_mid, sil_bl = mid(), mid(), mid()
add_row(read_mid, "peer", "alice", "BACKLOG-READ")
add_row(unread_mid, "peer", "alice", "BACKLOG-UNREAD")
arc.mcp_mark_read("demo", "alice", read_mid)
silent("demo", "alice", sil_bl, "peer", "BACKLOG-SILENT")
st, body = get(gw, "/mcp/wake/backlog", {"lease_id": [lid]})
expect(st == 200, f"backlog 失败：{st} {body}")
bids = {i["msg_id"] for i in body.get("items", [])}
expect(read_mid not in bids and sil_bl not in bids and unread_mid in bids,
       f"backlog 过滤异常：read={read_mid in bids} sil={sil_bl in bids} "
       f"unread={unread_mid in bids}")

# 6) 20 条上限 + notice（>20 静默）
lid_c = lease_for("carol")
many = []
for i in range(25):
    m = mid()
    many.append(m)
    silent("demo", "carol", m, "peer", f"MANY-{i:02d}",
           ts_val=now_iso(100 - i))
main_many = mid()
ev_many = wake("demo", "carol", main_many, "MAIN-MANY")
bm = ev_many["extra"].get("bundled_silent_ids") or []
expect(len(bm) == 20, f"静默条数未截 ≤20：{len(bm)}")
expect("另有 5 条更早静默未读" in ev_many["prompt"],
       f"20 条上限 notice 缺失：{ev_many['prompt'][:300]}")
expect("MAIN-MANY" in ev_many["prompt"], "主消息被静默挤掉")

# 7) 主消息正文优先保底 + emoji 多字节 + 被裁剪静默不标读（direct 才标读主消息）
lid_d = lease_for("dave")
sil_huge = mid()
silent("demo", "dave", sil_huge, "peer", "😀" * 16000,
       ts_val=now_iso(50))
sil_keep = mid()
silent("demo", "dave", sil_keep, "peer", "KEEP-ME", ts_val=now_iso(10))
main_d = mid()
ev_d = wake("demo", "dave", main_d, "MAIN-DAVE")
expect(ev_d["extra"].get("bundled_silent_ids") == [sil_keep],
       f"预算裁剪结果异常：{ev_d['extra']}")
expect("KEEP-ME" in ev_d["prompt"] and "😀" not in ev_d["prompt"]
       and "MAIN-DAVE" in ev_d["prompt"],
       "emoji/预算裁剪损坏 prompt")
expect(S.utf16_units(ev_d["prompt"]) <= 30000, "emoji prompt 超预算")
st, obj = post(gw, "/mcp/wake/ack", {
    "v": 1, "lease_id": lid_d, "seat": "dave@demo", "msg_id": main_d,
    "kind": "message", "delivery": "direct"})
expect(st == 200 and sil_keep in read_set() and sil_huge not in read_set()
       and main_d in read_set(),
       f"被裁剪静默误标读/直投未标读主消息：{st} {obj} {read_set()}")

# 8) 主消息近 30000 时静默裁到 0，主正文完整
lid_e = lease_for("erin")
sil_e = mid()
# 8a 非指针主消息近满预算（body 27900 < 28000 指针阈值）：静默超剩余预算裁到 0，主正文完整
silent("demo", "erin", sil_e, "peer", "ERIN-SILENT" + "E" * 3000)
main_e = mid()
big = "M" * 27900
ev_e = wake("demo", "erin", main_e, big)
expect(ev_e["extra"] == {}, f"非指针主消息满预算仍带静默：{ev_e['extra']}")
expect(big in ev_e["prompt"] and "ERIN-SILENT" not in ev_e["prompt"],
       "非指针主消息保底失败或静默未裁掉")
expect(S.utf16_units(ev_e["prompt"]) <= 30000, "主消息满预算超限")
# 8b 批66 R-2：主消息 body >28000 走极简指针而不挤掉静默，合批总预算仍守 30000
main_p = mid()
ev_p = wake("demo", "erin", main_p, "M" * 29950)
bp_ids = ev_p["extra"].get("bundled_silent_ids") or []
expect(sil_e in bp_ids and "bus_query" in ev_p["prompt"]
       and "M" * 50 not in ev_p["prompt"] and "ERIN-SILENT" in ev_p["prompt"],
       f"超长主消息未走指针或不带静默：{ev_p['extra']}")
expect(S.utf16_units(ev_p["prompt"]) <= S.SILENT_BUDGET_UNITS == 30000,
       f"指针+静默合批超 30000 预算：{S.utf16_units(ev_p['prompt'])}")

# 9) 查询/渲染异常降级仅主消息且 bundled 空
sil_r = mid()
silent("demo", "alice", sil_r, "peer", "RENDER-FAIL")
orig_render = S.render_im_items
S.render_im_items = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom"))
try:
    p_fb, b_fb = S.build_prompt(gw, "demo", "alice", {
        "id": mid(), "ts": now_iso(), "from": "peer", "from_ns": "demo",
        "body": "MAIN-FB", "wake": True}, "#main\nMAIN-FB", [sil_r])
finally:
    S.render_im_items = orig_render
expect(p_fb == "#main\nMAIN-FB" and b_fb == [], f"渲染异常未降级：{p_fb!r} {b_fb}")
orig_q = S._query_rows
S._query_rows = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("db"))
try:
    p_q, b_q = S.build_prompt(gw, "demo", "alice", {
        "id": mid(), "ts": now_iso(), "from": "peer", "from_ns": "demo",
        "body": "MAIN-Q", "wake": True}, "#main\nMAIN-Q", [sil_r])
finally:
    S._query_rows = orig_q
expect(p_q == "#main\nMAIN-Q" and b_q == [], f"查询异常未降级：{p_q!r} {b_q}")

# 10) 水位闭合（批50 D-2=A1）：同席后续 direct 闭合更早 queued 主消息；他席不串；
#     duplicate+queued 只重新记水位、不标读；席上限/总量上限有界
lid_f = lease_for("frank")
qk = (lid_f, "demo", "frank")
q_ids = []
for _i in range(3):
    qm = mid()
    q_ids.append(qm)
    wake("demo", "frank", qm, "FRANK-QUEUED")
    st, obj = post(gw, "/mcp/wake/ack", {
        "v": 1, "lease_id": lid_f, "seat": "frank@demo", "msg_id": qm,
        "kind": "message", "delivery": "queued"})
    expect(st == 200 and obj.get("acked") is True, f"frank queued ack 失败：{st} {obj}")
expect(hub._queued_acked.get(qk) == q_ids and not (set(q_ids) & read_set()),
       f"queued 水位记录异常：{hub._queued_acked.get(qk)}")
mx = mid()
wake("demo", "alice", mx, "MAIN-X")
st, obj = post(gw, "/mcp/wake/ack", {
    "v": 1, "lease_id": lid, "seat": "alice@demo", "msg_id": mx,
    "kind": "message", "delivery": "direct"})
expect(st == 200 and mx in read_set() and hub._queued_acked.get(qk) == q_ids
       and not (set(q_ids) & read_set()), "他席 direct 误闭合本席 queued 水位")
md = mid()
wake("demo", "frank", md, "MAIN-FRANK-DIRECT")
st, obj = post(gw, "/mcp/wake/ack", {
    "v": 1, "lease_id": lid_f, "seat": "frank@demo", "msg_id": md,
    "kind": "message", "delivery": "direct"})
expect(st == 200 and set(q_ids + [md]) <= read_set() and qk not in hub._queued_acked,
       f"水位未闭合 queued 主消息：{read_set()}")
st, obj = post(gw, "/mcp/wake/ack", {
    "v": 1, "lease_id": lid_f, "seat": "frank@demo", "msg_id": md,
    "kind": "message", "delivery": "queued"})
expect(st == 200 and obj.get("duplicate") is True
       and hub._queued_acked.get(qk) == [md], "duplicate+queued 未重新记水位")
store = OrderedDict()
for i in range(300):
    S.queued_put(store, ("a", "n", "s"), f"{i:032x}", per_seat=256, total=2048)
expect(len(store[("a", "n", "s")]) == 256
       and store[("a", "n", "s")][0] == f"{44:032x}", "queued 席上限失效")
for s_ in "bcdefghi":
    for i in range(256):
        S.queued_put(store, ("a", "n", s_), f"{i:032x}", per_seat=256, total=2048)
expect(sum(len(v) for v in store.values()) <= 2048 and len(store) <= 8,
       f"queued 总量上限失效：{[(k, len(v)) for k, v in store.items()]}")

# 11) 冲突租约 ack 必须 403：不标读、不记水位
sil_conf = mid()
silent("demo", "alice", sil_conf, "peer", "CONFLICT-SILENT")
main_conf = mid()
wake("demo", "alice", main_conf, "MAIN-CONFLICT")
hub._leases[lid].seats[("demo", "alice")].state = "conflict"
st, obj = post(gw, "/mcp/wake/ack", {
    "v": 1, "lease_id": lid, "seat": "alice@demo", "msg_id": main_conf,
    "kind": "message", "delivery": "direct"})
expect(st == 403 and obj.get("error", {}).get("code") == "seat_not_active",
       f"冲突租约 ack 未拒绝：{st} {obj}")
expect(sil_conf not in read_set() and main_conf not in read_set(),
       "冲突租约 ack 误标读")
st, obj = post(gw, "/mcp/wake/ack", {
    "v": 1, "lease_id": lid, "seat": "alice@demo", "msg_id": main_conf,
    "kind": "message", "delivery": "queued"})
expect(st == 403 and (lid, "demo", "alice") not in hub._queued_acked,
       "冲突租约 queued ack 误记水位")

print("B49_WAKE_OK")
'''


def _run_probe(env: Env, code_dir: Path) -> subprocess.CompletedProcess:
    p = env.tmp / f"b49-wprobe-{uuid.uuid4().hex[:6]}.py"
    p.write_text(_PROBE, encoding="utf-8")
    return subprocess.run(
        [env.python, str(p), str(code_dir),
         str(env.tmp / f"b49-wprobe-{uuid.uuid4().hex[:6]}")],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=env.subenv, timeout=90)


def _ast_mutate_silent(src: str, tag: str, old: str, new: str) -> str:
    """AST 节点定位改写生产源码（禁止整段源码文本 replace）。"""
    tree = ast.parse(src)
    if tag == "M3-backlog-read":
        clause = (" AND NOT EXISTS (SELECT 1 FROM mcp_read r WHERE r.ns=messages.ns"
                  " AND r.seat_id=messages.to_id AND r.msg_id=messages.msg_id)")
        fn = next((n for n in ast.walk(tree)
                   if isinstance(n, ast.FunctionDef) and n.name == "backlog_rows"), None)
        hits = [n for n in ast.walk(fn) if isinstance(n, ast.Constant)
                and isinstance(n.value, str) and clause in n.value] if fn else []
        expect(len(hits) == 1, f"{tag} 变异 AST 锚点缺失/不唯一：{len(hits)}")
        hits[0].value = hits[0].value.replace(clause, "", 1)
    elif old.strip().startswith("if ") and old.strip().endswith(":"):
        old_if = ast.parse(textwrap.dedent(old).strip() + "\n    pass").body[0]
        new_if = ast.parse(textwrap.dedent(new).strip() + "\n    pass").body[0]
        hits = [n for n in ast.walk(tree) if isinstance(n, ast.If)
                and ast.unparse(n.test) == ast.unparse(old_if.test)]
        expect(len(hits) == 1, f"{tag} 变异 AST 锚点缺失/不唯一：{len(hits)}")
        hits[0].test = new_if.test
    elif old.lstrip().startswith(("return ", "bundled ")):
        old_stmts = ast.parse(textwrap.dedent(old).strip() + "\n").body
        new_stmts = ast.parse(textwrap.dedent(new).strip() + "\n").body
        sigs = [ast.unparse(s) for s in old_stmts]
        hits = []

        def visit(node):
            for _f, value in ast.iter_fields(node):
                if isinstance(value, list):
                    if value and all(isinstance(x, ast.stmt) for x in value):
                        for i in range(len(value) - len(sigs) + 1):
                            if [ast.unparse(s) for s in value[i:i + len(sigs)]] == sigs:
                                hits.append((value, i))
                    for item in value:
                        if isinstance(item, ast.AST):
                            visit(item)
                elif isinstance(value, ast.AST):
                    visit(value)

        visit(tree)
        expect(len(hits) == 1, f"{tag} 变异 AST 锚点缺失/不唯一：{len(hits)}")
        lst, i = hits[0]
        lst[i:i + len(sigs)] = new_stmts
    else:
        hits = [n for n in ast.walk(tree) if isinstance(n, ast.Constant)
                and isinstance(n.value, str) and n.value == old]
        if len(hits) == 1:
            hits[0].value = new
        else:
            hits = [n for n in ast.walk(tree) if isinstance(n, ast.Constant)
                    and isinstance(n.value, str) and old in n.value]
            expect(len(hits) == 1, f"{tag} 变异 AST 锚点缺失/不唯一：{len(hits)}")
            hits[0].value = hits[0].value.replace(old, new, 1)
    ast.fix_missing_locations(tree)
    out = ast.unparse(tree)
    expect(out != src, f"{tag} 变异 AST 改写未产生变化")
    return out


def _mutation(env: Env, tag: str, rel: str, old: str, new: str,
              expect_msg: str) -> None:
    src = APP_DIR / rel
    text = src.read_text(encoding="utf-8")
    changed = _ast_mutate_silent(text, tag, old, new)
    mut = env.tmp / f"b49-mut-{tag}-{uuid.uuid4().hex[:4]}"
    if mut.exists():
        shutil.rmtree(mut)
    shutil.copytree(APP_DIR, mut, ignore=shutil.ignore_patterns("__pycache__"))
    mf = mut / rel
    mf.write_text(changed, encoding="utf-8")
    compile(changed, str(mf), "exec")
    r = _run_probe(env, mut)
    out = (r.stdout or "") + (r.stderr or "")
    expect(r.returncode != 0 and "B49_WAKE_OK" not in out
           and expect_msg in out,
           f"{tag} 变异未按预期翻红（期望 {expect_msg!r}）："
           f"rc={r.returncode} {out[-800:]}")


def case_b49_wake_silent_bundle(env: Env) -> None:
    base = _run_probe(env, APP_DIR)
    out = (base.stdout or "") + (base.stderr or "")
    expect(base.returncode == 0 and "B49_WAKE_OK" in out,
           f"b49-wake-silent-bundle 基线失败：rc={base.returncode}\n{out[-1800:]}")
    if not skip_mutations():
        _mutation(
            env, "M1-ns-seat-filter", "webui_wake_silent.py",
            " FROM messages WHERE ns=? AND to_id=? AND direction='inbox'",
            " FROM messages WHERE (ns=? OR 1=1) AND (to_id=? OR 1=1)"
            " AND direction='inbox'",
            "bundled ids 不符")
        _mutation(
            env, "M2-mark-trimmed", "webui_wake_silent.py",
            '    bundled = [m["id"] for m in chosen]',
            '    bundled = [m["id"] for m in picked]',
            "预算裁剪结果异常")
        _mutation(
            env, "M3-backlog-read", "webui_wake_silent.py",
            '                    " AND NOT EXISTS (SELECT 1 FROM mcp_read r'
            ' WHERE r.ns=messages.ns"\n'
            '                    " AND r.seat_id=messages.to_id AND'
            ' r.msg_id=messages.msg_id)"\n',
            "",
            "backlog 过滤异常")
        # ── 批50 D-2=A1：direct 漏标主消息 / queued 误标读 / 水位不闭合 均必红。
        #    注：第 3 节的 main1 已入过水位，漏标主消息时会被水位兜住，
        #    真正翻红点是第 4 节从未 queued 过的 main_direct ──
        _mutation(
            env, "M4-direct-skip-main", "webui_wake_silent.py",
            "    return mark_read(gw, ns, seat, [msg_id, *earlier, *bundled])",
            "    return mark_read(gw, ns, seat, [*earlier, *bundled])",
            "direct ack 标读异常")
        _mutation(
            env, "M5-queued-marks-read", "webui_wake_silent.py",
            '    if delivery != "direct":',
            "    if False:",
            "queued ack 误标读")
        _mutation(
            env, "M6-watermark-not-closed", "webui_wake_silent.py",
            "    return mark_read(gw, ns, seat, [msg_id, *earlier, *bundled])",
            "    return mark_read(gw, ns, seat, [msg_id, *bundled])",
            "水位未闭合 queued 主消息")
    print("[b49-wake-silent-bundle] 静默筛选/主消息保底/direct 标读与水位闭合/"
          "queued 零标读/backlog 排已读 + M1-M6 真红变异 全绿")


run = case_b49_wake_silent_bundle


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B49_PORT", "18940")), sys.executable)
    try:
        case_b49_wake_silent_bundle(_env)
        print("[b49-wake-silent-bundle] PASS")
    finally:
        _env.cleanup()
