"""b38-remote-mcp-tools：云端统一信箱数据层 + 4 正交工具（T2，V-4-1..4 / V-2-3）。

黑盒：本模块顶层不 import `code/` 业务模块；全部断言在隔离子进程里跑
（`-I` + 临时 archive.db），并含变异红锚：
  · M1 去掉群聊冷启动水位 ⇒ 旧群炸屏；M2 放开 human-user 保留门；
  · M3 去掉批量标读的 to_id 归属过滤 ⇒ 跨席标读；M4/M5 peers 越权/错标；
  · M6 异常明文透传；M7 mcp_peer_rows(limit) 失效；
  · M8 bus_query 注入 1 行写库（零写入红锚）；M9 私→私 to 篡改收件人放行。
"""
from __future__ import annotations

import shutil
import subprocess
import uuid

from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR, HERE, REPO_ROOT


def _run_py(env: Env, code: str, *args, timeout=90) -> subprocess.CompletedProcess:
    return subprocess.run(
        [env.python, "-I", "-X", "utf8", "-c", code, *map(str, args)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=timeout, cwd=str(HERE), env=env.subenv)


_PROBE = r'''
import datetime, json, os, sys
from pathlib import Path
from types import SimpleNamespace

CODE, DATA = sys.argv[1], sys.argv[2]
MODE = sys.argv[3] if len(sys.argv) > 3 else ""
sys.path.insert(0, CODE)
from webui_archive import Archive, McpStoreError
from webui_mcp_archive import McpArchiveMixin
import webui_mcp_tools as T
import webui_seat_view as SV
import v2_contract as VC

NS, NS2, PUB = "b38ns", "b38ns2", "public"
A, P, BP, DUP = "b38a", "b38peer", "b38bpeer", "b38dup"
XSEAT, REAL, GRP, GHOST = "cd" * 16, "ce" * 16, "cf" * 16, "ee" * 16
NOW = datetime.datetime.now(datetime.timezone.utc).astimezone().isoformat(timespec="seconds")
OLD = "2026-10-01T00:00:00+08:00"
os.makedirs(DATA, exist_ok=True)
arc = Archive(Path(DATA) / "archive.db")
_us = Archive.upsert_seat
def _ups(self, ns, sid, kind, payload, **kw):
    self.ensure_seat_if_absent(ns, sid)
    return _us(self, ns, sid, kind, payload, **kw)
Archive.upsert_seat = _ups
arc.ensure_seat_if_absent(NS, "human-user")
arc.ensure_seat_if_absent("other", "x")


def ok(cond, msg):
    if not cond:
        raise SystemExit("FAIL: " + msg)


def code_of(p):
    e = (p or {}).get("error") if isinstance(p, dict) else None
    return e.get("code") if isinstance(e, dict) else None


def card(seat, broadcast=False, machine="remote-1"):
    d = {"name": seat, "worktree": "master", "machine": machine,
         "mqtt_agent_version": "1.2.0"}
    if broadcast:
        d["space_attrs"] = {"broadcast": True}
    return json.dumps(d)


ok(McpArchiveMixin in Archive.__mro__, "Archive 未继承 McpArchiveMixin")
ok(issubclass(McpStoreError, ValueError), "McpStoreError 非 ValueError")
ok([t["name"] for t in T.CLOUD_TOOLS] == ["bus_send", "bus_brief", "bus_query", "bus_doctor"],
   "工具面不是 4 正交工具")
ok(set(T.CLOUD_TOOL_NAMES) == {"bus_send", "bus_brief", "bus_query", "bus_doctor"},
   "CLOUD_TOOL_NAMES 错")
VC.validate_strict_mcp_schema(T.CLOUD_TOOLS)
for t in T.CLOUD_TOOLS:
    ok("agent" in t["inputSchema"]["required"] and "outputSchema" not in t,
       "schema agent/outputSchema 错：" + t["name"])

for s in (A, P, BP):
    arc.upsert_seat(NS, s, "card", card(s, broadcast=(s == BP)))
arc.upsert_seat(NS2, "b38x", "card", card("b38x"))
arc.upsert_seat(PUB, "b38pub", "card", card("b38pub"))
arc.upsert_seat(NS, DUP, "card", card(DUP))
arc.upsert_seat(NS2, DUP, "card", card(DUP))
for i in range(5):
    arc.add_message({"id": f"{i:032x}", "from": P, "to": A, "body": f"old{i}", "ts": OLD},
                    ns=NS, topic="t", direction="inbox")
arc.db.execute("UPDATE messages SET received_at=? WHERE body LIKE 'old%'", (OLD,))
arc.add_message({"id": "f" * 32, "from": P, "to": A, "body": "new", "ts": NOW},
                ns=NS, topic="t", direction="inbox")
arc.add_message({"id": "e" * 32, "from": "solo", "to": "solo2", "body": "x", "ts": OLD},
                ns="ghostns", topic="t", direction="inbox")
for i in range(1000):
    arc.add_group_message({"id": f"g{i:031x}", "from": P, "body": f"gol{i}",
                           "ts": OLD, "mentions": [], "mention_all": False},
                          ns=NS, room="default")
arc.db.execute("UPDATE group_messages SET received_at=? WHERE body LIKE 'gol%'", (OLD,))
arc.add_group_message({"id": "r" * 32, "from": P, "body": "gnew", "ts": NOW,
                       "mentions": [A], "mention_all": False}, ns=NS, room="default")
arc.db.commit()


class Ev:
    def is_set(self):
        return True


class Info:
    def wait_for_publish(self, timeout=None):
        return None


class Client:
    def __init__(self):
        self.sent = []
        self.fail_on = None

    def publish(self, topic, payload, qos=1):
        if self.fail_on and self.fail_on in str(topic):
            raise RuntimeError("pub-boom")
        self.sent.append((topic, json.loads(payload)))
        return Info()


class Hub:
    def __init__(self):
        self.events = []

    def publish(self, kind, payload):
        self.events.append((kind, payload))


def mk_gw(arc_=None):
    return SimpleNamespace(archive=arc_ or arc, _client=Client(), connected=Ev(),
                           hub=Hub(), wake=None, instance_id="local", args=SimpleNamespace(broker_host="127.0.0.1",
                                                           broker_port=1883),
                           mcp_coldstart_window=3600.0, _hidden_ns=set(),
                           last_update="now")


gw = mk_gw()
CTX = {"machine": "m1", "token_id": "t1", "auth_mode": "machine-token",
       "client_id": None, "node_name": "m1"}
OCTX = {"machine": "m1", "token_id": "t1", "auth_mode": "oauth",
        "client_id": "mqa_cid_" + "0" * 32, "node_name": "m1"}

# 席位投影（T1 契约 D）：monkeypatch seat_view 补 4 字段，验证 T2 投影消费。
_orig_sv = SV.seat_view


def _sv(gw_, ns, seat):
    return {"id": seat, "namespace": ns, "instance_id": "local",
            "node_name": "node-1",
            "connection_mode": "cloud-wake" if seat == P else "local",
            "machine_local": None if seat == P else True}


SV.seat_view = _sv


def call(name, args, ctx=None, gw_=None):
    return T.dispatch_cloud_tool(gw_ or gw, ctx or CTX, name, args)


def snap(a):
    tables = [r[0] for r in a.db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'").fetchall()]
    return {t: a.db.execute("SELECT * FROM " + t).fetchall() for t in sorted(tables)}


# ── 变异红锚模式分支（由 harness 在变异副本上单独跑）
if MODE == "m1":
    p, e = call("bus_brief", {"agent": f"{NS}/{A}"})
    ok(not e and (p["group"].get("omitted") or 0) >= 1000, "m1 未复现群炸屏")
    print("MUT_GROUP_FLOOD")
    raise SystemExit(0)
if MODE == "m2":
    p, e = call("bus_brief", {"agent": f"{NS}/human-user"})
    ok(not e and p.get("ok") is True, "m2 未复现 human-user 放行")
    print("MUT_RESERVED_PASS")
    raise SystemExit(0)
if MODE == "m3":
    arc.add_message({"id": XSEAT, "from": P, "to": A, "body": "xseat", "ts": OLD},
                    ns=NS, topic="t", direction="inbox")
    arc.db.commit()
    newly_m = arc.mcp_mark_read_batch(NS, P, [XSEAT])
    ok(len(newly_m) == 1, "m3 未复现跨席标读")
    print("MUT_MARK_CROSS")
    raise SystemExit(0)
if MODE == "m4":
    p_m, e = call("bus_brief", {"agent": f"{NS}/{A}"})
    ok(not e and any(x.get("name") == "b38pub" for x in p_m["peers"]),
       "m4 未复现跨空间泄漏")
    print("MUT_PEER_LEAK")
    raise SystemExit(0)
if MODE == "m5":
    q_pub, e = call("bus_query", {"agent": f"{NS}/{A}", "scope": "seats", "peer_ns": "public"})
    ok(not e and q_pub["items"] and all(x.get("space", NS) == NS for x in q_pub["items"]),
       "m5 未复现 public 命名空间错标")
    print("MUT_PEER_NS")
    raise SystemExit(0)
if MODE == "m6":
    orig = T._HANDLERS["bus_doctor"]

    def _boom(gw_, ctx_, args_):
        raise RuntimeError("secret-path")

    T._HANDLERS["bus_doctor"] = _boom
    try:
        pb, eb = call("bus_doctor", {"agent": f"{NS}/{A}"})
    finally:
        T._HANDLERS["bus_doctor"] = orig
    ok(eb and "secret-path" in json.dumps(pb), "m6 未复现异常明文泄漏")
    print("MUT_STR_EXC")
    raise SystemExit(0)
if MODE == "m7":
    for s in (DUP, "zz", "aa"):
        arc.upsert_seat("limns", s, "card", card(s))
    ok(len(arc.mcp_peer_rows("limns", limit=1)) == 3, "m7 未复现 limit 失效")
    print("MUT_LIMIT_IGNORED")
    raise SystemExit(0)
if MODE == "m8":
    d8 = Path(DATA) / "m8"
    d8.mkdir(parents=True, exist_ok=True)
    a8 = Archive(d8 / "archive.db")
    a8.ensure_seat_if_absent(NS, A)
    a8.add_message({"id": "1" * 32, "from": P, "to": A, "body": "m", "ts": NOW},
                   ns=NS, topic="t", direction="inbox")
    g8 = mk_gw(a8)
    p, e = T.dispatch_cloud_tool(g8, CTX, "bus_query",
                                 {"agent": f"{NS}/{A}", "scope": "messages"})
    ok(not e and a8.db.execute(
        "SELECT COUNT(*) FROM mcp_seat_watermark").fetchone()[0] >= 1,
       "m8 未复现查询写库")
    print("MUT_QUERY_WRITE")
    raise SystemExit(0)
if MODE == "m9":
    arc.add_message({"id": "9" * 32, "from": P, "to": A, "body": "dm", "ts": NOW},
                    ns=NS, topic="t", direction="inbox")
    arc.db.commit()
    n9 = len(gw._client.sent)
    p9, e9 = call("bus_send", {"agent": f"{NS}/{A}", "reply_to": "9" * 8,
                               "to": [f"{NS}/{BP}"], "body": "hijack"})
    ok(not e9 and len(gw._client.sent) > n9, "m9 未复现收件人篡改放行")
    print("MUT_REPLY_TARGET")
    raise SystemExit(0)

# ── 0. actor 严格门控（D-2b / D-9）
for bad, code in ((A, "invalid_args"), (f"{A}@{NS}", "invalid_args"),
                  ("bad name", "invalid_args"), (f"other:{NS}/{A}", "invalid_args"),
                  (f"{NS}/webui-gateway", "forbidden"),
                  (f"{NS}/human-user", "forbidden")):
    p, e = call("bus_doctor", {"agent": bad})
    ok(e and code_of(p) == code and (p["error"].get("hint")), f"agent {bad!r} 未拒/{code}：{p}")
rc = T.cli_mcp_seat(DATA, "allow", f"{NS}/human-user")
ok(rc == 0, "human-user 登记失败")
p, e = call("bus_doctor", {"agent": f"{NS}/human-user"})
ok(not e, "human-user 登记后仍拒：%r" % p)
p, e = call("bus_send", {"agent": f"{NS}/ghost", "to": [f"{NS}/{P}"], "body": "x"})
ok(e and code_of(p) == "not_found", "未知写 actor 未拒 not_found：%r" % p)

# ── 1. bus_brief：冷启动/固定精简/peers 投影/自动标读/群游标推进/limit 不全标
p, e = call("bus_brief", {"agent": f"{NS}/{A}"})
ok(not e and p["ok"] is True, "brief 失败：%r" % p)
ok(p["unread"]["count"] == 1 and [i["body"] for i in p["unread"]["items"]] == ["new"],
   "冷启动私信水位失效：%r" % p["unread"])
ok(p["group"].get("omitted") == 1 and "items" not in p["group"] and p["group"]["cursor"] > 0
   and p.get("watermark", {}).get("group_cursor") == p["group"]["cursor"],
   "群冷启动计数/游标推进异常：%r / %r" % (p["group"], p.get("watermark")))
ok(set(p["self"]) == {"name", "space"} and p["self"]["name"] == A and p["self"]["space"] == NS,
   "brief self 应精确 {name, space}：%r" % p["self"])
peer = next(x for x in p["peers"] if x["name"] == P)
ok(set(peer) == {"name", "state", "heartbeat_age_s"}
   and peer["state"] in ("online", "stale", "offline"),
   "brief peer 应精确 3 键三态：%r" % peer)
ok("ack_token" not in p and "ack_applied" not in p
   and all(set(x) == {"name", "state", "heartbeat_age_s"} for x in p["peers"])
   and "b38pub" not in {x["name"] for x in p["peers"]}, "brief 默认 peers 跨 ns 泄漏或残留 token：%r" % p)
p2, e = call("bus_brief", {"agent": f"{NS}/{A}"})
ok(not e and p2["unread"]["count"] == 0 and "items" not in p2["unread"]
   and "watermark" not in p2 and "ack_token" not in p2 and not p2["group"].get("omitted")
   and p2["group"]["cursor"] == p["group"]["cursor"], "brief 自动标读后二次未归零：%r" % p2)
qa, eq = call("bus_query", {"agent": f"{NS}/{A}", "scope": "messages", "include_read": False})
ok(not eq and qa["count"] == 0, "自动标读后 include_read=false 仍见未读：%r" % qa)
m_l1, m_l2 = "b" * 31 + "1", "b" * 31 + "2"
for mid_l, body_l in ((m_l1, "lim-a"), (m_l2, "lim-b")):
    arc.add_message({"id": mid_l, "from": P, "to": A, "body": body_l, "ts": NOW},
                    ns=NS, topic="t", direction="inbox")
arc.db.commit()
r0, er0 = call("bus_brief", {"agent": f"{NS}/{A}", "limit": 0})
ok(not er0 and r0["unread"]["count"] == 2 and "items" not in r0["unread"],
   "limit=0 不应下发或标读私信：%r" % r0["unread"])
r1, er1 = call("bus_brief", {"agent": f"{NS}/{A}", "limit": 1})
got1 = [i["id"] for i in (r1["unread"].get("items") or [])]
ok(not er1 and len(got1) == 1 and got1[0] in (m_l1, m_l2) and r1["unread"]["count"] == 2,
   "limit=1 下发异常：%r" % r1["unread"])
want_left = {m_l1, m_l2} - set(got1)
ql, _ = call("bus_query", {"agent": f"{NS}/{A}", "scope": "messages", "include_read": False})
ok([i["id"] for i in ql["items"]] == list(want_left), "limit=1 发生全标（未下发条被标读）：%r" % ql)
r3, _ = call("bus_brief", {"agent": f"{NS}/{A}"})
ok([i["id"] for i in r3["unread"]["items"]] == list(want_left) and r3["unread"]["count"] == 1,
   "二次 brief 应仅返回剩余 1 条：%r" % r3["unread"])
for k_del, v_del in (("compact", True), ("include_group", True), ("private_limit", 5),
                     ("group_limit", 5), ("ack_token", "x"), ("room", "ops"), ("peer_ns", "public")):
    pb, eb = call("bus_brief", {"agent": f"{NS}/{A}", k_del: v_del})
    ok(eb and code_of(pb) == "invalid_args", f"bus_brief 已删参 {k_del} 未拒：%r" % pb)
for bad_lim in (-1, 2001, True, "5"):
    pb, eb = call("bus_brief", {"agent": f"{NS}/{A}", "limit": bad_lim})
    ok(eb and code_of(pb) == "invalid_args", f"bus_brief 非法 limit {bad_lim!r} 未拒：%r" % pb)
q_pub, e = call("bus_query", {"agent": f"{NS}/{A}", "scope": "seats", "peer_ns": "public"})
ok(not e and {x["id"] for x in q_pub["items"]} == {"b38pub"}
   and all(x["space"] == PUB and x["space_id"] == PUB for x in q_pub["items"]), "query seats peer_ns=public 异常：%r" % q_pub)
for extra in ({"profile": "x"}, {"url": "http://x"}):
    pd, ed = call("bus_doctor", {"agent": f"{NS}/{A}", **extra})
    ok(ed and code_of(pd) == "invalid_args", f"doctor 未拒未知参数 {extra}：%r" % pd)

# ── 2. bus_query 严格零写入（无水位冷启动 + 有水位）+ 4 枚举 + 越权键
d2 = Path(DATA) / "q2"
d2.mkdir(parents=True, exist_ok=True)
a2 = Archive(d2 / "archive.db")
a2.upsert_seat(NS, A, "card", card(A))
a2.upsert_seat(NS, P, "card", card(P))
a2.add_message({"id": "a" * 32, "from": P, "to": A, "body": "q-in", "ts": NOW},
               ns=NS, topic="t", direction="inbox")
a2.add_message({"id": "b" * 32, "from": P, "to": A, "body": "q-read", "ts": NOW},
               ns=NS, topic="t", direction="inbox")
a2.mcp_mark_read(NS, A, "b" * 32)
for mid in ("deadbeef" + "0" * 24, "deadbeef" + "1" * 24):
    a2.add_message({"id": mid, "from": P, "to": A, "body": mid, "ts": NOW},
                   ns=NS, topic="t", direction="inbox")
a2.add_group_message({"id": "c" * 32, "from": P, "body": "q-group", "ts": NOW,
                      "mentions": [], "mention_all": False}, ns=NS, room="default")
a2.mcp_outbox_add("d" * 32, instance="local", ns=NS, seat_id=A, recipient=f"{NS}/{P}",
                  kind="notice", sent_at=NOW)
a2.mcp_outbox_add("e" * 32, instance="local", ns=NS, seat_id=A, recipient="group:ops",
                  kind="notice", room="ops", sent_at=NOW)
a2.mcp_outbox_mark_replied("e" * 32, "f" * 32)
a2.db.commit()
g2 = mk_gw(a2)


def zcheck(label, name, args):
    before = snap(a2)
    changes = a2.db.total_changes
    pq, eq = T.dispatch_cloud_tool(g2, CTX, name, args)
    ok(not eq and pq.get("ok") is True, f"{label} 失败：{pq}")
    ok(a2.db.total_changes == changes, f"{label} 写了库：{a2.db.total_changes - changes}")
    ok(snap(a2) == before, f"{label} 全表快照变化")
    return pq


q_m = zcheck("query messages 冷启动", "bus_query",
             {"agent": f"{NS}/{A}", "scope": "messages", "include_read": True})
ok(q_m["count"] == 4 and len(q_m["items"]) == 4
   and all(it.get("direction") == "inbox" and it.get("to") == A for it in q_m["items"]),
   "messages 查询结果异常：%r" % q_m)
q_nr = zcheck("query messages include_read=false", "bus_query",
              {"agent": f"{NS}/{A}", "scope": "messages", "include_read": False})
ok(q_nr["count"] == 3 and "b" * 32 not in [i["id"] for i in q_nr["items"]],
   "include_read=false 未滤已读：%r" % q_nr)
q_one = zcheck("query messages msg_id", "bus_query",
               {"agent": f"{NS}/{A}", "scope": "messages", "msg_id": "a" * 8})
ok(q_one["single"] is True and q_one["count"] == 1 and q_one["items"][0]["body"] == "q-in",
   "msg_id 单查异常：%r" % q_one)
q_none = zcheck("query messages msg_id miss", "bus_query",
                {"agent": f"{NS}/{A}", "scope": "messages", "msg_id": "0" * 10})
ok(q_none["items"] == [] and q_none["count"] == 0, "msg_id 未命中应空")
q_amb, e = call("bus_query", {"agent": f"{NS}/{A}", "scope": "messages", "msg_id": "deadbeef"},
                gw_=g2)
ok(e and code_of(q_amb) == "ambiguous_target", "msg_id 多命中应 ambiguous_target：%r" % q_amb)
q_g = zcheck("query group", "bus_query",
             {"agent": f"{NS}/{A}", "scope": "group", "room": "default"})
ok(q_g["count"] == 1 and q_g["items"][0]["body"] == "q-group", "group 查询异常：%r" % q_g)
q_g1 = zcheck("query group msg_id", "bus_query",
              {"agent": f"{NS}/{A}", "scope": "group", "room": "default", "msg_id": "c" * 8})
ok(q_g1.get("single") is True and q_g1["count"] == 1 and q_g1["items"][0]["body"] == "q-group",
   "group msg_id 单查异常：%r" % q_g1)
q_s = zcheck("query seats", "bus_query", {"agent": f"{NS}/{A}", "scope": "seats"})
ok({x["id"] for x in q_s["items"]} == {A, P} and all(set(x) == {"name", "space", "description", "kind", "state", "heartbeat_age_s", "broadcast", "id", "space_id"} and type(x["broadcast"]) is bool and x["state"] in ("online", "stale", "offline") for x in q_s["items"]), "seats 投影异常：%r" % q_s)
q_o = zcheck("query outbox", "bus_query", {"agent": f"{NS}/{A}", "scope": "outbox"})
ok(q_o["count"] == 2 and all(set(it) == {"msg_id", "recipient", "sent_at", "confirmed_at",
                                         "replied_at", "reply_msg_id", "settle_at",
                                         "room", "recipient_instance"}
                              for it in q_o["items"]), "outbox 查询异常：%r" % q_o)
q_ou = zcheck("query outbox unreplied", "bus_query",
              {"agent": f"{NS}/{A}", "scope": "outbox", "unreplied_only": True})
ok([it["msg_id"] for it in q_ou["items"]] == ["d" * 32], "outbox unreplied 过滤异常：%r" % q_ou)
q_or = zcheck("query outbox room", "bus_query",
              {"agent": f"{NS}/{A}", "scope": "outbox", "room": "ops"})
ok([it["msg_id"] for it in q_or["items"]] == ["e" * 32], "outbox room 过滤异常：%r" % q_or)
a2.mcp_ensure_watermark(NS, A, 3600.0)
a2.mcp_ensure_group_cursor(NS, A, "default", 3600.0)
a2.db.commit()
zcheck("query messages 有水印", "bus_query", {"agent": f"{NS}/{A}", "scope": "messages"})
zcheck("query group 有水印", "bus_query", {"agent": f"{NS}/{A}", "scope": "group"})
zcheck("doctor 零写入", "bus_doctor", {"agent": f"{NS}/{A}"})
for bad, code in (({"scope": "messages", "peer_ns": "demo"}, "semantic_conflict"),
                  ({"scope": "seats", "limit": 10}, "semantic_conflict"),
                  ({"scope": "messages", "ack_token": "x"}, "invalid_args"),
                  ({"scope": "group", "msg_id": "a" * 8, "since": "1h"}, "semantic_conflict"),
                  ({"scope": "group", "msg_id": "xyz"}, "invalid_args")):
    qb, eb = call("bus_query", {"agent": f"{NS}/{A}", **bad}, gw_=g2)
    ok(eb and code_of(qb) == code and qb["error"].get("hint"),
       f"bus_query 非法组合 {bad} 未拒 {code}：{qb}")

# ── 3. bus_send：4 合 1、strict to、partial、reply_to 语义、outbox/idempotency
n0 = len(gw._client.sent)
snd, e = call("bus_send", {"agent": f"{NS}/{A}", "to": [f"{NS}/{P}"],
                           "body": "hi", "track": True})
ok(not e and snd["ok"] is True and snd["partial"] is False
   and set(snd) == {"ok", "partial", "results"}
   and snd["results"][0]["to"] == {"instance": "local", "ns": NS, "seat": P}
   and len(snd["results"][0]["msg_id"]) == 32, "bus_send 单目标响应异常：%r" % snd)
ok(len(gw._client.sent) == n0 + 1 and gw._client.sent[-1][0] == f"v2/local/{NS}/tasks/{P}/inbox",
   "bus_send 目标 topic 异常：%r" % gw._client.sent[-1][0])
ob, e = call("bus_query", {"agent": f"{NS}/{A}", "scope": "outbox"})
ok(not e and any(x["msg_id"] == snd["results"][0]["msg_id"]
                 and x["recipient"] == f"{NS}/{P}" for x in ob["items"]),
   "track=true 未落 mcp_outbox：%r" % ob)
for bad_to, tag in (([f"bob@{NS}"], "@ to"),
                    ([f"other:{NS}/{P}"], "异实例 to"), (["self", f"{NS}/x y"], "含空白")):
    pb, eb = call("bus_send", {"agent": f"{NS}/{A}", "to": bad_to, "body": "x"})
    ok(eb and code_of(pb) == "invalid_args" and pb["error"].get("hint"),
       f"{tag} 未严格拒：{pb}")
    ok(len(gw._client.sent) == n0 + 1, f"{tag} 拒收前误投递")
pb, eb = call("bus_send", {"agent": f"{NS}/{A}", "to": [], "body": "x"})
ok(eb and code_of(pb) == "invalid_args", "空 to[] 单独应 invalid_args")
pb, eb = call("bus_send", {"agent": f"{NS}/{A}", "to": [], "room": "default",
                           "body": "empty-to-room"})
ok(not eb and pb.get("ok") is True and pb.get("room") == "default",
   "空 to:[] + room 未归一：%r" % pb)
pb, eb = call("bus_send", {"agent": f"{NS}/{A}", "room": "default",
                           "body": "hi @bob", "wake": False, "track": True})
ok(not eb and "mentions" not in pb and "mention_all" not in pb
   and pb.get("track") is True, "静默群发响应异常：%r" % pb)
topic, msg = gw._client.sent[-1]
ok(msg.get("wake") is False and msg.get("mentions") == [], "静默群发信封异常：%r" % msg)
ob2, _ = call("bus_query", {"agent": f"{NS}/{A}", "scope": "outbox", "room": "default"})
ok(ob2["count"] >= 1 and any(x["recipient"] == f"{NS}/{P}" for x in ob2["items"]),
   "outbox 默认 room（中性）不应误滤私信行：%r" % ob2)
# partial / all-fail
gw_p = mk_gw()
gw_p._client.fail_on = f"/tasks/{P}/inbox"
pp, ep = call("bus_send", {"agent": f"{NS}/{A}", "to": [f"{NS}/{P}", f"{NS}/{BP}"],
                           "body": "part"}, gw_=gw_p)
ok(not ep and pp.get("ok") is True and pp.get("partial") is True
   and len(pp["results"]) == 2 and pp["results"][0]["ok"] is False
   and pp["results"][0]["error"]["code"] == "broker_unavailable"
   and pp["results"][1]["ok"] is True, "partial 形态异常：%r" % pp)
gw_p._client.fail_on = "/inbox"
pf, ef = call("bus_send", {"agent": f"{NS}/{A}", "to": [f"{NS}/{P}", f"{NS}/{BP}"],
                           "body": "allfail"}, gw_=gw_p)
ok(ef and pf.get("ok") is False and pf.get("error", {}).get("code") == "broker_unavailable"
   and pf.get("partial") is False, "全败顶层 error 异常：%r" % pf)
# 跨 ns 无 broadcast fail-closed（凭据登记后放行）
pf2, ef2 = call("bus_send", {"agent": f"{NS}/{A}", "to": ["other/x"], "body": "x"})
ok(ef2 and code_of(pf2) == "forbidden", "跨 ns 无 broadcast 未拒：%r" % pf2)
rc = T.cli_mcp_seat(DATA, "allow", f"{NS}/{A}", broadcast=True)
ok(rc == 0, "A broadcast 登记失败")
pf3, ef3 = call("bus_send", {"agent": f"{NS}/{A}", "to": ["other/x"], "body": "cross"})
ok(not ef3 and pf3["results"][0]["ok"] is True
   and gw._client.sent[-1][0] == "v2/local/other/tasks/x/inbox", "跨 ns 登记后仍拒：%r" % pf3)

# reply_to：私信回复 + 隐式标读 + outbox 回填
dm_id = "1" * 32
arc.add_message({"id": dm_id, "from": P, "to": A, "body": "dm1", "ts": NOW},
                ns=NS, topic="t", direction="inbox")
arc.mcp_outbox_add(dm_id, instance="local", ns=NS, seat_id=P,
                   recipient=f"{NS}/{A}", kind="notice", sent_at=NOW)
arc.db.commit()
rd, er = call("bus_send", {"agent": f"{NS}/{A}", "reply_to": dm_id[:8], "body": "re"})
ok(not er and rd["replied_to"] == dm_id and rd["marked_read"] is True
   and "no_mark_read" not in rd
   and rd["results"][0]["to"]["seat"] == P, "私信回复响应异常：%r" % rd)
ok(gw._client.sent[-1][0] == f"v2/local/{NS}/tasks/{P}/inbox"
   and gw._client.sent[-1][1].get("reply_to") == dm_id, "私信回复信封异常")
ok(arc.db.execute("SELECT 1 FROM mcp_read WHERE ns=? AND seat_id=? AND msg_id=?",
                  (NS, A, dm_id)).fetchone() is not None, "私信回复未隐式标读")
obp, _ = arc.mcp_outbox_query(instance="local", ns=NS, seat_id=P)
row_p = next(x for x in obp if x["msg_id"] == dm_id)
ok(row_p["replied_at"] and row_p["reply_msg_id"] == rd["results"][0]["msg_id"],
   "reply_to 未回填原发信 outbox：%r" % row_p)
# 已删 no_mark_read 拒绝（连 false 也拒），且不投递不标读
dm2 = "2" * 32
arc.add_message({"id": dm2, "from": P, "to": A, "body": "dm2", "ts": NOW},
                ns=NS, topic="t", direction="inbox")
arc.db.commit()
ns0 = len(gw._client.sent)
rn, en = call("bus_send", {"agent": f"{NS}/{A}", "reply_to": dm2[:8], "body": "re2",
                           "no_mark_read": True})
ok(en and code_of(rn) == "invalid_args" and len(gw._client.sent) == ns0
   and arc.db.execute("SELECT 1 FROM mcp_read WHERE ns=? AND seat_id=? AND msg_id=?",
                      (NS, A, dm2)).fetchone() is None, "已删 no_mark_read 未拒：%r" % rn)
# 批67 裸 to 省 space / 归一去重 / 双持同名命中自己提示（非阻断）
b_snd, eb_snd = call("bus_send", {"agent": f"{NS}/{A}", "to": [P, f"{NS}/{P}"], "body": "bare-dedup"})
ok(not eb_snd and b_snd["ok"] is True and len(b_snd["results"]) == 1
   and b_snd["results"][0]["to"] == {"instance": "local", "ns": NS, "seat": P}
   and gw._client.sent[-1][0] == f"v2/local/{NS}/tasks/{P}/inbox", "裸 to 去重投递异常：%r" % b_snd)
b_self, eb_self = call("bus_send", {"agent": f"{NS}/{A}", "to": [A], "body": "bare-self"})
ok(not eb_self and b_self["results"][0]["to"]["seat"] == A
   and "resolved bare seat to self" in (b_self.get("warnings") or ""), "裸 to 命中本席未提示：%r" % b_self)
# 私→私 to 不一致 / 多目标 / 私→群：semantic_conflict 零投递
n_before = len(gw._client.sent)
for args_bad, tag in (
        ({"reply_to": dm_id[:8], "to": [f"{NS}/{BP}"], "body": "hijack"}, "私→私 to 非原发件人"),
        ({"reply_to": dm_id[:8], "to": [f"{NS}/{P}", f"{NS}/{BP}"], "body": "duo"}, "私→私 多目标"),
        ({"reply_to": dm_id[:8], "room": "default", "body": "to-group"}, "私→群回复")):
    pb, eb = call("bus_send", {"agent": f"{NS}/{A}", **args_bad})
    ok(eb and code_of(pb) == "semantic_conflict" and pb["error"].get("hint"),
       f"{tag} 未拒 semantic_conflict：{pb}")
ok(len(gw._client.sent) == n_before, "semantic_conflict 拒收却有投递")
# 群→私 / 群→群
g1, g2id = "3" * 32, "4" * 32
arc.add_group_message({"id": g1, "from": P, "body": "grp1", "ts": NOW,
                       "mentions": [], "mention_all": False}, ns=NS, room="default")
arc.add_group_message({"id": g2id, "from": P, "body": "grp2", "ts": NOW,
                       "mentions": [], "mention_all": False}, ns=NS, room="ops")
arc.db.commit()
rgp, egp = call("bus_send", {"agent": f"{NS}/{A}", "reply_to": g1[:8],
                             "to": [f"{NS}/{P}"], "body": "grp-to-dm"})
ok(not egp and rgp["marked_read"] is False and rgp["replied_to"] == g1
   and gw._client.sent[-1][0] == f"v2/local/{NS}/tasks/{P}/inbox", "群→私异常：%r" % rgp)
rgg, egg = call("bus_send", {"agent": f"{NS}/{A}", "reply_to": g2id[:8], "body": "grp-re"})
ok(not egg and rgg["marked_read"] is False and rgg["replied_to"] == g2id
   and gw._client.sent[-1][0].endswith("/groups/ops/messages"), "群→群异常：%r / %r"
   % (rgg, gw._client.sent[-1][0]))
a_grp = T.audit_context({"agent": f"{NS}/{A}", "reply_to": g2id[:8]}, rgg)
ok(a_grp["target"] == "room:ops" and a_grp["msg_id"] == rgg["msg_id"],
   "群→群回包 audit_context 异常：%r" % (a_grp,))
pb, eb = call("bus_send", {"agent": f"{NS}/{A}", "reply_to": g2id[:8],
                           "room": "default", "body": "wrong-room"})
ok(eb and code_of(pb) == "semantic_conflict", "群→群 room 不一致未拒：%r" % pb)
pb, eb = call("bus_send", {"agent": f"{NS}/{A}", "reply_to": "fefefefefe", "body": "none"})
ok(eb and code_of(pb) == "not_found", "reply_to 未命中应 not_found：%r" % pb)
dup = "ab" * 16
arc.add_message({"id": dup, "from": P, "to": A, "body": "dup", "ts": NOW},
                ns=NS, topic="t", direction="inbox")
arc.add_group_message({"id": dup, "from": P, "body": "dupg", "ts": NOW,
                       "mentions": [], "mention_all": False}, ns=NS, room="default")
arc.db.commit()
pb, eb = call("bus_send", {"agent": f"{NS}/{A}", "reply_to": dup[:8], "body": "x"})
ok(eb and code_of(pb) == "ambiguous_target", "双表同前缀未 ambiguous_target：%r" % pb)
# client_msg_id 24h 幂等
n_i = len(gw._client.sent)
i1, e1 = call("bus_send", {"agent": f"{NS}/{A}", "to": [f"{NS}/{P}"], "body": "idem",
                           "client_msg_id": "idem-1"})
n_i2 = len(gw._client.sent)
i2, e2 = call("bus_send", {"agent": f"{NS}/{A}", "to": [f"{NS}/{P}"], "body": "idem",
                           "client_msg_id": "idem-1"})
ok(not e1 and not e2 and i1 == i2 and len(gw._client.sent) == n_i2 == n_i + 1,
   "client_msg_id 幂等失败：%r / %r" % (i1, i2))
ob_i = [x for x in arc.mcp_outbox_query(instance="local", ns=NS, seat_id=A)[0]
        if x["msg_id"] == i1["results"][0]["msg_id"]]
ok(len(ob_i) == 1, "幂等重发写了重复 outbox 行")
i3, e3 = call("bus_send", {"agent": f"{NS}/{A}", "to": [f"{NS}/{P}"], "body": "idem",
                           "client_msg_id": "idem-2"})
ok(not e3 and len(gw._client.sent) == n_i2 + 1 and i3["results"][0]["msg_id"]
   != i1["results"][0]["msg_id"], "不同 client_msg_id 未新发")
arc.db.execute("UPDATE mcp_idempotency SET expires_at='2000-01-01T00:00:00+08:00'"
               " WHERE client_msg_id='idem-1'")
arc.db.commit()
i4, e4 = call("bus_send", {"agent": f"{NS}/{A}", "to": [f"{NS}/{P}"], "body": "idem",
                           "client_msg_id": "idem-1"})
ok(not e4 and len(gw._client.sent) == n_i2 + 2 and i4["results"][0]["msg_id"]
   != i1["results"][0]["msg_id"], "过期幂等键未重发")
pb, eb = call("bus_send", {"agent": f"{NS}/{A}", "to": [f"{NS}/{P}"], "body": "x",
                           "client_msg_id": "bad id"})
ok(eb and code_of(pb) == "invalid_args", "非法 client_msg_id 未拒：%r" % pb)

# ── 4. bus_doctor / audit_context / 脱敏
doc, e = call("bus_doctor", {"agent": f"{NS}/{A}"})
ok(not e and doc["auth"] == {"mode": "machine-token", "client_id": None,
                             "token_id": "t1", "machine": "m1"}
   and doc["seat"]["agent"] == f"{NS}/{A}" and "federation" not in doc
   and not __import__("re").search(r"[0-9a-f]{64}", json.dumps(doc)),
   "doctor machine-token 输出异常：%r" % doc)
doc_o, e = call("bus_doctor", {"agent": f"{NS}/{A}"}, ctx=OCTX)
ok(not e and doc_o["auth"]["mode"] == "oauth"
   and doc_o["auth"]["client_id"] == OCTX["client_id"]
   and "federation" not in doc_o and not doc.get("federation"),
   "doctor OAuth auth 段异常：%r" % doc_o)
legacy = {"machine": "m1", "token_id": "t1", "client_id": "cid-legacy", "oauth": True}
doc_l, e = call("bus_doctor", {"agent": f"{NS}/{A}"}, ctx=legacy)
ok(not e and doc_l["auth"]["mode"] == "oauth"
   and doc_l["auth"]["client_id"] == "cid-legacy", "doctor 旧 ctx 回落异常：%r" % doc_l)
meta = T.audit_context({"agent": f"{NS}/{A}"},
                       {"results": [{"to": {"ns": NS, "seat": P}, "msg_id": "a" * 32}]})
ok(meta == {"actor": f"{NS}/{A}", "msg_id": "a" * 32, "target": f"{NS}/{P}"},
   "audit_context 异常：%r" % meta)
orig_doc = T._HANDLERS["bus_doctor"]


def _boom(gw_, ctx_, args_):
    raise RuntimeError("secret-path")


T._HANDLERS["bus_doctor"] = _boom
try:
    pb, eb = call("bus_doctor", {"agent": f"{NS}/{A}"})
finally:
    T._HANDLERS["bus_doctor"] = orig_doc
ok(eb and code_of(pb) == "internal_error"
   and pb["error"]["message"] == "internal error"
   and "secret-path" not in json.dumps(pb), "内部异常脱敏失效：%r" % pb)
print("OK cloud-tools: 4-tool/schema/actor/brief/zero-write/outbox/idem/reply/doctor/audit")
'''


def case_b38_remote_mcp_tools(env: Env) -> None:
    dockerfile = (REPO_ROOT / "deploy" / "Dockerfile").read_text(encoding="utf-8")
    if (APP_DIR / "webui_mcp.py").is_file():
        for mod in ("code/webui_mcp.py", "code/webui_mcp_auth.py",
                    "code/webui_mcp_enroll.py", "code/webui_mcp_archive.py",
                    "code/webui_mcp_actor.py", "code/webui_mcp_tools.py"):
            expect(mod in dockerfile,
                   f"Dockerfile 缺 {mod}（容器将 ImportError）")
    else:
        print("  （T1 未合流：Dockerfile COPY 断言待 W2 启用）")

    data = env.tmp / f"b38tools-{uuid.uuid4().hex[:6]}"
    data.mkdir(parents=True)
    r = _run_py(env, _PROBE, str(APP_DIR), str(data))
    expect(r.returncode == 0 and "OK cloud-tools" in r.stdout,
           f"云端 4 工具探针失败：rc={r.returncode}\n"
           f"out={r.stdout[-1200:]}\nerr={r.stderr[-1800:]}")
    expect("secret-path" not in (r.stdout + r.stderr),
           "内部异常脱敏失效：跑测输出出现 secret-path")

    if not env_is_fast():
        for mode, rel, old, new, marker in (
            ("m1", "webui_mcp_archive.py",
             "cur_seq, cur_rk, need_commit = (int(hw[0]) if hw else 0), rk, True",
             "cur_seq, cur_rk, need_commit = 0, rk, True", "MUT_GROUP_FLOOD"),
            ("m2", "webui_mcp_actor.py",
             '_RESERVED_SOFT = {"human-user"}',
             '_RESERVED_SOFT = set()',
             "MUT_RESERVED_PASS"),
            ("m3", "webui_mcp_archive.py",
             "SELECT m.origin_instance FROM messages m WHERE m.ns=? AND m.to_id=? AND m.direction='inbox' AND m.msg_id=?",
             "SELECT m.origin_instance FROM messages m WHERE m.ns=? AND (m.to_id=? OR 1) AND m.direction='inbox' AND m.msg_id=?",
             "MUT_MARK_CROSS"),
            ("m4", "webui_mcp_tools.py",
             "else [peer_ns or ns])",
             "else sorted(gw.archive.mcp_known_ns()))", "MUT_PEER_LEAK"),
            ("m5", "webui_mcp_tools.py",
             "snap.setdefault((tns, seat)", "snap.setdefault((ns, seat)",
             "MUT_PEER_NS"),
            ("m6", "webui_mcp_tools.py",
             'return _tool_error("internal_error", "internal error")',
             'return _tool_error("internal_error", str(exc))', "MUT_STR_EXC"),
            ("m7", "webui_mcp_archive.py",
             "cut = int(limit)", "cut = 10 ** 9", "MUT_LIMIT_IGNORED"),
            ("m8", "webui_mcp_archive.py",
             'def mcp_peek_watermark(self, ns, seat_id):\n'
             '        """只读查看水位行（缺失返回 None）；bus_query 绝不建行。"""\n'
             '        with self._lock:',
             'def mcp_peek_watermark(self, ns, seat_id):\n'
             '        """只读查看水位行（缺失返回 None）；bus_query 绝不建行。"""\n'
             '        self.db.execute("INSERT OR IGNORE INTO mcp_seat_watermark '
             '(ns, seat_id, since_ts, created_at) VALUES (?,?,?,?)", '
             '(ns, seat_id, _iso_before(3600), now_iso()))\n'
             '        self.db.commit()\n'
             '        with self._lock:',
             "MUT_QUERY_WRITE"),
            ("m9", "webui_mcp_tools.py",
             "if not (tgt.instance == actor.instance and tgt.ns == origin_ns\n"
             "                    and tgt.seat == origin_seat):",
             "if False:", "MUT_REPLY_TARGET"),
        ):
            mut = env.tmp / f"b38mut-{uuid.uuid4().hex[:6]}" / "code"
            shutil.copytree(APP_DIR, mut, ignore=shutil.ignore_patterns("__pycache__"))
            target = mut / rel
            src = target.read_text(encoding="utf-8")
            expect(old in src, f"变异锚不存在：{rel} 缺 {old!r}")
            target.write_text(src.replace(old, new, 1), encoding="utf-8")
            data_m = env.tmp / f"b38mut-data-{mode}-{uuid.uuid4().hex[:4]}"
            data_m.mkdir(parents=True)
            rm = _run_py(env, _PROBE, str(mut), str(data_m), mode)
            expect(rm.returncode == 0 and marker in rm.stdout,
                   f"变异 {mode} 未翻红/位置不精确：rc={rm.returncode} "
                   f"out={rm.stdout[-500:]} err={rm.stderr[-900:]}")
            print(f"  变异红锚 {mode} → {marker}（实锤）")
    print("  b38-remote-mcp-tools：4 工具/零写/outbox/幂等/reply/audit/doctor 全绿")


def env_is_fast() -> bool:
    from matrix.tiers import skip_mutations
    return skip_mutations()
