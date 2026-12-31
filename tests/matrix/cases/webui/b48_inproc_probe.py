import contextlib, io, json, re, sqlite3, sys, threading
from pathlib import Path
from types import SimpleNamespace
code = sys.argv[1]; sys.path.insert(0, code)
_TESTS = str(Path(__file__).resolve().parents[3])
if _TESTS not in sys.path: sys.path.insert(0, _TESTS)
from matrix.db_seed import raw_sql
from webui_pool import PoolMixin, GATEWAY_ID, HUMAN_ID
from webui_seat_admin import (create_seat, edit_seat, mcp_seat_allow, mcp_seat_revoke, seat_admin_list)
from webui_mcp_tools import _cross_ok, _cross_ok_target
import webui_name_map as _nm
NS = "b48probe"
def ok(cond, msg):
    if not cond: raise SystemExit("FAIL: " + msg)
def caps(fn):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf): res = fn()
    return res, buf.getvalue()

class _SeatDict(dict):
    def __init__(self, owner):
        super().__init__(); self._o = owner
    def __setitem__(self, k, v):
        super().__setitem__(k, v)
        if isinstance(k, tuple) and len(k) == 3 and k[2] == "card":
            self._o._ensure_map(k[0], k[1])

class Arc:
    def __init__(self):
        self.db = sqlite3.connect(":memory:", check_same_thread=False)
        self._lock = threading.RLock()
        self.instance_id = "local"
        self.inst = _nm.normalize_owner_instance(self.instance_id)
        self.db.execute(_nm.SPACES_TABLE_DDL); self.db.execute(_nm.AGENTS_TABLE_DDL)
        self.db.execute("CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY AUTOINCREMENT, "
                        "at TEXT NOT NULL, kind TEXT NOT NULL, ns TEXT, detail TEXT, "
                        "instance_id TEXT, origin_instance TEXT)")
        ts = "2026-01-01T00:00:00+08:00"
        raw_sql(self.db, "INSERT OR IGNORE INTO spaces VALUES (?,?,?,?,?,?)",
                (self.inst, NS, NS, _nm.normalize_name_ci(NS), ts, ts),
                reason="fake-arc-double")
        self.seats = _SeatDict(self); self.mcp = {}; self.archived = set(); self.upserts = []
    def _ensure_map(self, ns, sid):
        self._nm.ensure_space_if_absent(self.db, self.inst, ns)
        self._nm.ensure_seat_if_absent(self.db, self.inst, ns, sid)
        self.db.commit()
    _nm = _nm
    def has_name_map_tables(self): return True
    def resolve_space(self, ref, prefer_id=False):
        return self._nm.resolve_space(self.db, self.inst, ref, prefer_id=prefer_id)
    def create_seat(self, space_id, name, *, seat_id=None, allow_reserved=False):
        return self._nm.create_seat(self.db, self.inst, space_id, name, seat_id=seat_id, allow_reserved=allow_reserved)
    def get_seat_by_id(self, space_id, sid):
        return self._nm.get_seat_by_id(self.db, self.inst, space_id, sid)
    def rename_seat(self, space_id, sid, new_name, actor="admin"):
        return self._nm.rename_seat(self.db, self.inst, space_id, sid, new_name, actor)
    def display_space(self, space_id):
        return self._nm.display_space(self.db, self.inst, space_id)
    def seat_meta(self, ns, sid):
        rows = [(k, p) for (n, i, k), p in self.seats.items() if n == ns and i == sid]
        return {"exists": bool(rows), "updated_at": "t" if rows else None, "archived": (ns, sid) in self.archived}
    def get_seat(self, ns, sid, kind):
        return self.seats.get((ns, sid, kind))
    def upsert_seat(self, ns, sid, kind, payload):
        val = json.loads(payload) if isinstance(payload, str) else payload
        self.seats[(ns, sid, kind)] = val
        self.archived.discard((ns, sid)); self.upserts.append((ns, sid, kind, val))
    def delete_seats(self, ns, sid):
        n = len([k for k in self.seats if k[0] == ns and k[1] == sid])
        for k in list(self.seats):
            if k[0] == ns and k[1] == sid: self.seats.pop(k, None)
        return n
    def mcp_agent_allow(self, ns, sid, broadcast=False):
        self.mcp[(ns, sid)] = bool(broadcast); self._ensure_map(ns, sid)
    def mcp_agent_revoke(self, ns, sid):
        return 1 if self.mcp.pop((ns, sid), None) is not None else 0
    def mcp_agent_list(self):
        return [{"ns": n, "seat_id": s, "broadcast": b, "created_at": "t"} for (n, s), b in self.mcp.items()]
    def list_seats(self, ns):
        return [(s, k, json.dumps(v)) for (n, s, k), v in self.seats.items()
                if n == ns and (n, s) not in self.archived]
    def list_archived_seats(self, ns):
        return [(s, "2026-12-19T00:00:00+08:00") for (n, s) in self.archived if n == ns]

class Info:
    def __init__(self, ok=True): self.ok = ok
    def wait_for_publish(self, timeout=None):
        if not self.ok: raise RuntimeError("publish timeout")
    def is_published(self): return self.ok

class Cl:
    def __init__(self): self.sent = []; self.fail = False
    def publish(self, topic, payload, qos=1, retain=True):
        self.sent.append((topic, payload))
        if self.fail: raise RuntimeError("publish fail")
        return Info(True)

class Conn:
    def __init__(self, v=True): self.v = v
    def is_set(self): return self.v

class Hub:
    def __init__(self): self.events = []
    def publish(self, k, v): self.events.append((k, v))

class GW:
    def __init__(self, online=()):
        self.archive = Arc(); self._client = Cl(); self.connected = Conn(True)
        self.hub = Hub(); self._known_ns = {NS}; self.pool = {}
        self._hidden_ns = set(); self._hidden_lock = None
        self.online = set(online)
        self.args = SimpleNamespace(broker_host="127.0.0.1", broker_port=1883)
    def seat_view(self, ns, sid):
        on = sid in self.online
        return {"id": sid, "kind": "human" if sid == HUMAN_ID else ("gateway" if sid == GATEWAY_ID else "ai"),
                "online": on, "ghost": False, "liveness": "fresh" if on else "offline",
                "holder": "h" if on else None}

# ① D-1 在线删卡 409 前置于 _clear_retained / 保留席
class P(PoolMixin): pass
p = P(); p.archive = Arc(); p.public_ns = "public"
p.args = SimpleNamespace(broker_host="127.0.0.1", broker_port=1883)
p._seat_tombs = {}; p._seat_tombs_lock = threading.Lock()
p.seat_view = lambda ns, sid: {"online": sid == "on", "ghost": False,
                               "liveness": "fresh" if sid == "on" else "offline"}
cleared = []
p._clear_retained = lambda ns, sid: cleared.append((ns, sid))
code, resp = p.card_delete(NS, "on")
ok(code == 409 and resp.get("error") == "seat_online" and not cleared,
   f"在线删卡未先 409 或误清 retained：{code} {resp} {cleared}")
ok(p.archive.seats == {} and not getattr(p.archive, "deleted", []), "在线 409 动了 archive")
p.archive = SimpleNamespace(delete_seats=lambda ns, sid: 2)
code, resp = p.card_delete(NS, GATEWAY_ID)
ok(code == 403 and resp.get("error") == "reserved_seat" and not cleared,
   f"webui-gateway 未 403 reserved_seat：{code} {resp}")
code, resp = p.card_delete("public", HUMAN_ID)
ok(code == 422 and resp.get("error") == "human-user-protected" and not cleared,
   f"public human-user 未保留 422：{code} {resp}")
code, resp = p.card_delete(NS, HUMAN_ID)
ok(code == 403 and resp.get("error") == "reserved_seat" and not cleared, f"非 public human-user 未 403：{code} {resp}")
code, resp = p.card_delete(NS, "off")
ok(code == 200 and cleared == [(NS, "off")] and resp.get("seats_removed") == 2, f"离线删卡失败：{code} {resp} {cleared}")

# ② 编辑清 6 键反转断言（旧卡 6 键被 edit_seat 主动 pop，仅合并 description/space_attrs 等）
g = GW()
old = {"agent_id": "s1", "namespace": NS, "name": "old", "worktree": "w1",
       "capabilities": ["a"], "description": "d0", "machine": "remote-x",
       "version": "3", "endpoints": {"inbox": "keep"}, "mqtt_agent_version": "1.9.0",
       "space_attrs": {"broadcast": True}}
g.archive.seats[(NS, "s1", "card")] = dict(old)
SIX = {"agent_id", "worktree", "capabilities", "version", "endpoints", "mqtt_agent_version"}
code, resp = edit_seat(g, NS, "s1", {"name": "new", "worktree": "w2",
    "capabilities": ["b"], "description": "d1", "machine": "HACK",
    "version": "9", "endpoints": {"bad": True}})
ok(code == 200 and resp.get("edited") is True, f"编辑失败：{code} {resp}")
card = g.archive.seats[(NS, "s1", "card")]
ok(card.get("name") == "new" and card.get("description") == "d1"
   and card.get("machine") == "remote-x"
   and card.get("space_attrs") == {"broadcast": True} and not (SIX & set(card)),
   f"edit_seat 未清 6 键或破坏合并字段：{card}")
ok(g._client.sent and g._client.sent[0][0] == f"v2/local/{NS}/agents/s1/card"
   and json.loads(g._client.sent[0][1]).get("machine") == "remote-x",
   "retained card 未按 merge 结果发布")
# 在线 warning
g.online.add("s1")
code, resp = edit_seat(g, NS, "s1", {"name": "new2"})
ok(code == 200 and resp.get("warning") == "online_seat_heartbeat_overwrite", f"在线编辑缺 warning：{code} {resp}")
g.online.clear()

# ③ 已归档编辑 409 seat_archived（且不 upsert）
g.archive.seats[(NS, "s2", "card")] = {"agent_id": "s2", "namespace": NS, "name": "s2", "machine": "remote-x"}
g.archive.archived.add((NS, "s2"))
before = len(g.archive.upserts)
code, resp = edit_seat(g, NS, "s2", {"name": "revived"})
ok(code == 409 and resp.get("error") == "seat_archived"
   and len(g.archive.upserts) == before,
   f"已归档编辑未 409 seat_archived/仍落库：{code} {resp}")

# ④ 新建（批68：收 name 分配 ag_<8hex> 写 agents+seats+mcp_agents）：断连/发布失败/未知空间/保留名/成功/重名 + mcp 登记撤销
g2 = GW(); g2.connected = Conn(False)
code, resp = create_seat(g2, {"ns": NS, "name": "n1"})
ok(code == 503 and resp.get("error") == "broker_disconnected"
   and not g2.archive.seats and not g2._client.sent,
   f"断连未 503 broker_disconnected 零副作用：{code} {resp}")
g3 = GW(); g3._client.fail = True
code, resp = create_seat(g3, {"ns": NS, "name": "n2"})
ok(code == 503 and resp.get("error") == "publish_failed" and not g3.archive.seats,
   f"发布失败未 503 publish_failed 零落库：{code} {resp}")
g4 = GW()
code, resp = create_seat(g4, {"ns": "nosuch", "name": "n3"})
ok(code == 404 and resp.get("error") == "space_not_found", f"未知空间未 404：{code} {resp}")
code, resp = create_seat(g4, {"ns": NS, "name": GATEWAY_ID})
ok(code in (403, 409) and resp.get("error") and not g4._client.sent,
   f"新建保留名未拒或误发 retained：{code} {resp}")
code, resp = create_seat(g4, {"ns": NS, "name": "n4", "description": "d", "broadcast": True})
nid = resp.get("id") or ""
ok(code == 201 and re.fullmatch(r"ag_[0-9a-f]{8}", nid) and (NS, nid, "card") in g4.archive.seats
   and g4.archive.mcp.get((NS, nid)) is True
   and g4._client.sent and g4._client.sent[0][0] == f"v2/local/{NS}/agents/{nid}/card"
   and not ({"agent_id", "worktree", "capabilities", "version", "endpoints", "mqtt_agent_version"}
            & set(json.loads(g4._client.sent[0][1]))),
   f"新建成功路径/retained 先行/新卡去 6 键失败：{code} {resp}")
code, resp = create_seat(g4, {"ns": NS, "name": "n4"})
ok(code == 409 and resp.get("error"), f"重复新建未 409：{code} {resp}")
code, resp = mcp_seat_allow(g4, {"ns": NS, "id": GATEWAY_ID})
ok(code == 403 and resp.get("error") == "reserved_seat", f"mcp allow 保留席未 403：{code} {resp}")
code, resp = mcp_seat_allow(g4, {"ns": NS, "id": nid, "broadcast": False})
ok(code == 200 and g4.archive.mcp[(NS, nid)] is False, f"mcp allow 更新失败：{code} {resp}")
code, resp = mcp_seat_revoke(g4, NS, nid)
ok(code == 200 and (NS, nid) not in g4.archive.mcp and resp.get("revoked") is True, f"mcp revoke 失败：{code} {resp}")
# mcp_agent_allow 抛错：500 回滚清 seats+retained，GET 无残留且可重试
g7 = GW()
g7.archive.mcp_agent_allow = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("mcp allow boom"))
code, resp = create_seat(g7, {"ns": NS, "name": "nfail"})
ok(code == 500 and resp.get("error") == "write-failed", f"mcp_allow 抛错未 500：{code} {resp}")
ok(not g7.archive.seats, "回滚未清理 seats 行")
lc, listing = seat_admin_list(g7, {})
ok(lc == 200 and not listing["seats"], f"回滚后 GET 仍见残留席：{listing}")
ok(g7._client.sent and g7._client.sent[-1][1] == b""
   and g7._client.sent[-1][0] == g7._client.sent[0][0], "回滚未清 broker retained")
del g7.archive.mcp_agent_allow
code, resp = create_seat(g7, {"ns": NS, "name": "nfail"})
ok(code == 201 and len(g7.archive.seats) == 1 and resp.get("id") in {s for (_n, s, k) in g7.archive.seats if k == "card"}
   and g7.archive.mcp.get((NS, resp.get("id"))) is False,
   f"回滚后重试创建失败：{code} {resp}")
# ⑤ 双源广播：有 mcp_agents 行以行为准，无行回落 card
class XArc:
    def __init__(self, cards=None, rows=None): self.cards = cards or {}; self.rows = rows or []
    def get_seat(self, ns, sid, kind): return self.cards.get((ns, sid))
    def mcp_agent_list(self): return self.rows
xg = SimpleNamespace(archive=XArc({("a", "s"): {"space_attrs": {"broadcast": True}},
                                   ("b", "t"): {"space_attrs": {"broadcast": True}}}))
xg.archive.rows = [{"ns": "a", "seat_id": "s", "broadcast": False}]
ok(_cross_ok(xg, "a", "s", "other") is False, "有 mcp_agents 行时未以行 broadcast 为准")
xg.archive.rows.append({"ns": "b", "seat_id": "s2", "broadcast": True})
ok(_cross_ok(xg, "b", "s2", "other") is True, "行 broadcast=true 未放行")
ok(_cross_ok(xg, "a", "nocard", "other") is False, "无行无 card 未拒")
xg2 = SimpleNamespace(archive=XArc({("a", "x"): {"space_attrs": {"broadcast": True}}}))
ok(_cross_ok_target(xg2, "a", "sender", "tgt", {"space_attrs": {"broadcast": True}}, "t") is True,
   "目标 card 广播无行未回落")
xg2.archive.rows = [{"ns": "tgt", "seat_id": "t", "broadcast": False}]
ok(_cross_ok_target(xg2, "a", "sender", "tgt", {"space_attrs": {"broadcast": True}}, "t") is False,
   "目标行 false 未压过 card true")
xg2.archive.rows = [{"ns": "tgt", "seat_id": "t", "broadcast": True}]
ok(_cross_ok_target(xg2, "a", "sender", "tgt", None, "t") is True, "目标行 true 未放行")
# ⑤b edit mcp_broadcast 同步 + 失败完整回滚
g8 = GW()
g8.archive.seats[(NS, "m1", "card")] = {"agent_id": "m1", "namespace": NS, "name": "old"}
code, resp = edit_seat(g8, NS, "m1", {"mcp_broadcast": False})
ok(code == 200 and resp.get("mcp_registered") is False and (NS, "m1") not in g8.archive.mcp
   and g8.archive.seats[(NS, "m1", "card")].get("name") == "old",
   f"无行关闭广播不应凭空登记/未改名时 name 应保留：{code} {resp} {g8.archive.mcp}")
code, resp = edit_seat(g8, NS, "m1", {"mcp_broadcast": True})
ok(code == 200 and g8.archive.mcp.get((NS, "m1")) is True
   and resp.get("mcp_registered") is True and resp.get("mcp_broadcast") is True,
   f"编辑开启广播未登记：{code} {resp}")
code, resp = edit_seat(g8, NS, "m1", {"mcp_broadcast": False})
ok(code == 200 and g8.archive.mcp.get((NS, "m1")) is False
   and resp.get("mcp_registered") is True and resp.get("mcp_broadcast") is False,
   f"编辑关闭广播误吊销：{code} {resp}")
g9 = GW()
g9.archive.seats[(NS, "m2", "card")] = {"agent_id": "m2", "namespace": NS, "name": "old2"}
g9.archive.mcp[(NS, "m2")] = True
g9.archive.mcp_agent_allow = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom"))
(code, resp), _ltxt9 = caps(lambda: edit_seat(g9, NS, "m2", {"name": "bad", "mcp_broadcast": False}))
ok(code == 500 and resp.get("error") == "write-failed", f"mcp 同步失败未 500：{code} {resp}")
ok("edit_seat 回滚失败" in _ltxt9 and f"m2@{NS}" in _ltxt9 and "token" not in _ltxt9.lower(), f"回滚失败未打告警日志：{_ltxt9!r}")
ok(g9.archive.seats[(NS, "m2", "card")].get("name") == "old2"
   and g9.archive.mcp.get((NS, "m2")) is True,
   f"回滚未恢复 card/mcp：{g9.archive.seats} {g9.archive.mcp}")
ok(g9._client.sent and g9._client.sent[-1][0] == f"v2/local/{NS}/agents/m2/card"
   and json.loads(g9._client.sent[-1][1]).get("name") == "old2",
   "回滚未重发旧 retained card")
# ⑤c 仅 mcp_agents 席位 create 409
g10 = GW(); g10.archive.mcp_agent_allow(NS, "mo")
code, resp = create_seat(g10, {"ns": NS, "name": "mo"})
ok(code == 409 and resp.get("error") and not g10._client.sent,
   f"mcp-only 席位未 409/仍发布：{code} {resp}")
# ⑤d legacy card-only（无行 + card broadcast=true）关广播落行 false，失败清新增行并回滚 card
g11 = GW()
g11.archive.seats[(NS, "lg", "card")] = {"agent_id": "lg", "namespace": NS, "space_attrs": {"broadcast": True}}
code, resp = edit_seat(g11, NS, "lg", {"mcp_broadcast": False})
ok(code == 200 and resp.get("mcp_registered") is True and resp.get("mcp_broadcast") is False
   and g11.archive.mcp.get((NS, "lg")) is False and _cross_ok(g11, NS, "lg", "other") is False,
   f"legacy 卡广播关闭未落行 false：{code} {resp} {g11.archive.mcp}")
code, resp = edit_seat(g11, NS, "lg", {"mcp_broadcast": True})
ok(code == 200 and resp.get("mcp_registered") is True and resp.get("mcp_broadcast") is True
   and _cross_ok(g11, NS, "lg", "other") is True,
   f"legacy 重开广播未生效：{code} {resp}")
g12 = GW()
g12.archive.seats[(NS, "lgf", "card")] = {"agent_id": "lgf", "namespace": NS, "space_attrs": {"broadcast": True}}
g12.archive.mcp_agent_allow = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom"))
code, resp = edit_seat(g12, NS, "lgf", {"mcp_broadcast": False})
ok(code == 500 and g12.archive.mcp.get((NS, "lgf")) is None
   and g12.archive.seats[(NS, "lgf", "card")].get("space_attrs") == {"broadcast": True}
   and json.loads(g12._client.sent[-1][1]).get("space_attrs") == {"broadcast": True},
   f"legacy 关闭失败未回滚 card/清新增行：{code} {resp}")
# ⑤e 回滚 _publish_card 失败也必须打告警（含 ns/seat、无 token）
g13 = GW()
g13.archive.seats[(NS, "pf", "card")] = {"agent_id": "pf", "namespace": NS, "name": "oldp"}
def _pf_boom(*a, **k):
    g13._client.fail = True; raise RuntimeError("boom")
g13.archive.mcp_agent_allow = _pf_boom
(code, resp), _ltxt13 = caps(lambda: edit_seat(g13, NS, "pf", {"name": "newp", "mcp_broadcast": True}))
ok(code == 500 and "edit_seat 回滚失败" in _ltxt13 and "publish_card" in _ltxt13
   and f"pf@{NS}" in _ltxt13 and "token" not in _ltxt13.lower(),
   f"回滚 publish_card 失败未告警：{code} {resp} {_ltxt13!r}")
print("PROBE_OK")
