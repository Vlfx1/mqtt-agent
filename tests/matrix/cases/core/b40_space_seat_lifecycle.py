"""b40-space-seat-lifecycle：批40 T2（R-2b 席位 7d 软归档 + R-2c 隐藏空间解耦 + R-3 S2）。

验收 V-2-2 / V-2-3 / V-3-1。黑盒：本模块顶层不 import `code/` 业务模块；数据层、
交付层、MCP peers 断言在隔离子进程里跑（`-I` + 临时 archive.db），首扫时序与
HTTP 契约走真实 gateway 进程（v1.4.0 旧库预置 + `--rescan 1 --prune-every 2`）。
六组变异红锚证明判据确实咬住行为行：
  · M1 去掉 `upsert_seat` 整席复活（REPLACE 只清单行）⇒ 半复活必红；
  · M2 `hidden_names` 不减去 purged ⇒ 彻底删除的空间仍挂折叠区必红；
  · M3 去掉 `archive_seat` 锁内复核 ⇒ 候选取出后刚复活的席位被误归档必红；
  · M4 去掉 `list_seats` 默认过滤 ⇒ 已归档行泄漏进默认列表必红；
  · M5 去掉交付层判活 ⇒ 心跳 fresh 的在席（归档行陈旧）被误归档必红；
  · M6 `prune_daily` 不校验稳定窗 ⇒ 就绪闸刚开（5s 窗未到）即抢先归档必红（S2 P2-1）。

⚠️ 每个变异件须同时满足「MODE 腿复现缺陷并打 marker」与「正常流恰在该锚翻红」。
"""
from __future__ import annotations

import json
import shutil
import sqlite3
import subprocess
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from matrix import db_seed as ds
from matrix.core import FAR_MACHINE, _card, dead_pid, expect
from matrix.env import Env, SeedMqtt
from matrix.paths import APP_DIR, HERE
from matrix.ports import _free_port
from matrix.support_b10 import _b10_poll
from matrix.tiers import skip_mutations
from matrix.webui_support import (
    _a6a_http, _a6a_token, _a6b_json, _spawn_webui_port, _wait_card_archived,
)

KEYS8 = {"ns", "space_id", "name", "seats_online", "seats_total",
         "is_public", "unread", "mirror_unread"}

# (mode, 文件, 锚, 替换, MODE 腿 marker, 正常流翻红断言的标签前缀)
_MUTS = (
    ("m1", "webui_archive.py",
     '"UPDATE seats SET archived_at=NULL WHERE ns=? AND seat_id=?"',
     '"SELECT archived_at FROM seats WHERE ns=? AND seat_id=?"',
     "MUT_REVIVE_HALF", "M1 "),
    ("m2", "webui_pool.py",
     "return sorted(self._hidden_ns - self._purged_ns - {self.public_ns})",
     "return sorted(self._hidden_ns - {self.public_ns})",
     "MUT_HIDDEN_PURGED", "M2 "),
    ("m3", "webui_archive.py",
     "if not row or not row[0] or row[0] > expected_max_updated_at:",
     "if not row or not row[0]:",
     "MUT_ARCHIVE_RACE", "M3 "),
    ("m4", "webui_archive.py",
     'q += " AND archived_at IS NULL"',
     'q += ""',
     "MUT_LIST_LEAK", "M4 "),
    ("m5", "webui_delivery.py",
     "if _seat_is_live(self.seat_view(ns, seat_id)):",
     "if False:",
     "MUT_ARCHIVE_LIVE", "M5 "),
    ("m6", "webui_delivery.py",                  # S2 P2-1：就绪闸退化成开关
     "if due is not None and time.monotonic() >= due:",
     "if due is not None:",
     "MUT_SETTLE_BYPASS", "M6 "),
)

_OLD_SEATS_DDL = (
    "CREATE TABLE seats (ns TEXT NOT NULL, seat_id TEXT NOT NULL,"
    " kind TEXT NOT NULL, payload TEXT NOT NULL, updated_at TEXT NOT NULL,"
    " PRIMARY KEY (ns, seat_id, kind))")

_PROBE = r'''
import datetime, json, os, sqlite3, sys
from pathlib import Path
from types import SimpleNamespace

CODE, DATA = sys.argv[1], sys.argv[2]
MODE = sys.argv[3] if len(sys.argv) > 3 else ""
sys.path.insert(0, CODE)
os.makedirs(DATA, exist_ok=True)
import webui_delivery as D
import webui_mcp_tools as T
import webui_server as W
import webui_pool as POOL
from webui_archive import Archive, McpStoreError
from webui_pool import PURGED_NS_FILE, _load_hidden_ns, _load_purged_ns

PUB, NS, A = "public", "b40ns", "b40a"
HUMAN, GATEWAY = "human-user", "webui-gateway"
KEYS8 = {"ns", "space_id", "name", "seats_online", "seats_total",
         "is_public", "unread", "mirror_unread"}


def ok(cond, msg):
    if not cond:
        raise SystemExit("FAIL: " + msg)


def ago(days):
    return (datetime.datetime.now(datetime.timezone.utc).astimezone()
            - datetime.timedelta(days=days)).isoformat(timespec="seconds")


def seed(arc, ns, sid, status, age=0.0, card_age=None):
    """写一对 card/status 行并回拨 updated_at：age=两行；给 card_age 则只回拨 card。"""
    arc.upsert_seat(ns, sid, "card", json.dumps(
        {"name": sid, "worktree": "master", "machine": "remote-x"}))
    arc.upsert_seat(ns, sid, "status", json.dumps(status))
    con = arc.db
    if card_age is None:
        con.execute("UPDATE seats SET updated_at=? WHERE ns=? AND seat_id=?",
                    (ago(age), ns, sid))
    else:
        con.execute("UPDATE seats SET updated_at=? WHERE ns=? AND seat_id=?"
                    " AND kind='card'", (ago(card_age), ns, sid))
    con.commit()


def stale(arc, ns, sid, days=9.0):
    """回拨某席全部行，返回该席 MAX(updated_at)（=候选阶段拿到的期望值）。"""
    arc.db.execute("UPDATE seats SET updated_at=? WHERE ns=? AND seat_id=?",
                   (ago(days), ns, sid))
    arc.db.commit()
    return arc.db.execute(
        "SELECT MAX(updated_at) FROM seats WHERE ns=? AND seat_id=?",
        (ns, sid)).fetchone()[0]


def marks(arc, ns, sid):
    """某席两行 archived_at，按 kind 序 ⇒ [card, status]；None=活跃。"""
    return [r[0] for r in arc.db.execute(
        "SELECT archived_at FROM seats WHERE ns=? AND seat_id=? ORDER BY kind",
        (ns, sid))]


def names(arc, ns):
    return sorted({s for s, _k, _p in arc.list_seats(ns)})


# ---- ① 惰性迁移：v1.4.0 旧库（seats 无 archived_at 列）首开即补列，重开幂等
old = Path(DATA) / "old.db"
con = sqlite3.connect(str(old))
con.execute("@@DDL@@")
con.executemany("INSERT INTO seats VALUES (?,?,?,?,?)", [
    ("b40old", "legacy-seat", "card", '{"name":"legacy-seat"}', ago(8)),
    ("b40old", "legacy-seat", "status", '{"status":"offline"}', ago(8))])
con.commit()
con.close()
arc = Archive(old)
cols = [r[1] for r in arc.db.execute("PRAGMA table_info(seats)")]
ok(cols.count("archived_at") == 1, "① 旧库首开未补 archived_at 列：%r" % cols)
ok(len(arc.list_seats("b40old")) == 2, "① 迁移后旧行应保持活跃")
again = Archive(old)
ok([r[1] for r in again.db.execute("PRAGMA table_info(seats)")].count("archived_at") == 1
   and again.list_seats("b40old") == arc.list_seats("b40old"), "① 重开应幂等")
again.db.close()

# ---- ② 进程内 Gateway（不连 broker）：交付层 / 池 / MCP 口径的被测对象
gdir = Path(DATA) / "gw"
gdir.mkdir()
gw = W.Gateway(SimpleNamespace(
    data=str(gdir), updater_sock="", broker_host="127.0.0.1", broker_port=1,
    scan_settle=0.1, rescan=60.0, heartbeat=300.0, pending_scan=30.0,
    pending_warn=600.0, public_ns=PUB, trusted_proxy="", prune_window=100,
    prune_every=86400.0, seat_archive_days=7.0, mcp_coldstart_window=3600.0))
G = gw.archive
gw._known_ns = {NS, PUB}
POOL._scan_spaces = lambda *a, **k: ([], [])   # 进程内 Gateway 不连 broker：retained 枚举桩

# ================= 变异 MODE 腿：只在变异件上成立，打 marker 后退出 =============
if MODE == "m1":       # 整席复活被去掉 ⇒ 单写 status 只清 status 行
    seed(arc, "m1ns", "s", {"status": "offline"})
    ok(arc.archive_seat("m1ns", "s", stale(arc, "m1ns", "s"), ago(0)),
       "m1 前置归档")
    arc.upsert_seat("m1ns", "s", "status", json.dumps({"status": "online"}))
    ok(marks(arc, "m1ns", "s")[0] is not None
       and marks(arc, "m1ns", "s")[1] is None, "m1 未复现半复活")
    print("MUT_REVIVE_HALF")
    raise SystemExit(0)
if MODE == "m2":       # hidden_names 不减 purged ⇒ 彻底删除的空间仍挂折叠区
    code, body = gw.space_create("m2sp")
    ok(code == 201 and str(body.get("space_id") or "").startswith("sp_"),
       "m2 前置建 space：%r" % ((code, body),))
    sid = body["space_id"]
    ok(gw.space_hide(sid)[0] == 200, "m2 前置 hide")
    ok(gw.space_purge(sid, sid)[0] == 200, "m2 前置 purge")
    ok(gw.hidden_names() == [sid], "m2 未复现已删空间仍在折叠区")
    print("MUT_HIDDEN_PURGED")
    raise SystemExit(0)
if MODE == "m3":       # 锁内复核被去掉 ⇒ 候选取出后刚刷新的席位仍被归档
    seed(arc, "m3ns", "s", {"status": "offline"})
    mx = stale(arc, "m3ns", "s")
    seed(arc, "m3ns", "s", {"status": "online"})
    ok(arc.archive_seat("m3ns", "s", mx, ago(0)) is True, "m3 未复现误归档")
    print("MUT_ARCHIVE_RACE")
    raise SystemExit(0)
if MODE == "m4":       # list_seats 默认过滤被去掉 ⇒ 归档行泄漏进默认列表
    seed(arc, "m4ns", "s", {"status": "offline"})
    ok(arc.archive_seat("m4ns", "s", stale(arc, "m4ns", "s"), ago(0)),
       "m4 前置归档")
    ok(arc.list_seats("m4ns") != [], "m4 未复现归档行泄漏")
    print("MUT_LIST_LEAK")
    raise SystemExit(0)
if MODE == "m5":       # 交付层判活被去掉 ⇒ 心跳 fresh 的在席（归档行陈旧）被归档
    seed(G, "m5ns", "s", {"status": "online", "timestamp": ago(0),
                          "heartbeat_seconds": 300})
    stale(G, "m5ns", "s")
    ok(gw.archive_stale_seats() == 1, "m5 未复现在席被误归档")
    print("MUT_ARCHIVE_LIVE")
    raise SystemExit(0)
if MODE == "m6":       # prune_daily 不校验稳定窗 ⇒ 就绪闸刚开（5s 窗未到）即抢先归档
    seed(G, "m6ns", "s", {"status": "offline", "timestamp": ago(9)}, 9)
    gw.arm_seat_archive(5.0)
    gw.prune_daily()
    ok(G.list_archived_seats("m6ns") != [], "m6 未复现稳定窗被绕过")
    print("MUT_SETTLE_BYPASS")
    raise SystemExit(0)

# ================= ③ 数据层：候选 / 软归档 / 默认过滤 / 身份查询不过滤 ===========
L = "b40old"
cand = arc.stale_seat_candidates(ago(7))
ok([(c[0], c[1]) for c in cand] == [(L, "legacy-seat")],
   "③ 8d 失联席应为唯一候选：%r" % cand)
at = ago(0)
ok(arc.archive_seat(L, "legacy-seat", cand[0][2], at) is True,
   "③ archive_seat 应实际更新")
ok(arc.archive_seat(L, "legacy-seat", cand[0][2], at) is False,
   "③ 重复归档应幂等返回 False")
ok(arc.list_seats(L) == [] and len(arc.list_seats(L, include_archived=True)) == 2,
   "M4 已归档行不得进默认列表")
ok(arc.list_archived_seats(L) == [("legacy-seat", at)],
   "③ list_archived_seats 形状：%r" % arc.list_archived_seats(L))
ok(arc.get_seat(L, "legacy-seat", "card") == {"name": "legacy-seat"},
   "③ get_seat 不得过滤")
ok(L in arc.known_ns(), "③ known_ns 不得过滤")
ok(arc.counts_ns(L)["seats"] == 2 and arc.counts()["seats"] >= 2,
   "③ counts / counts_ns 不得过滤")
ok(arc.stale_seat_candidates(ago(7)) == [], "③ 已归档席不得重复入候选")
arc.upsert_seat(L, "legacy-seat", "status", json.dumps({"status": "online"}))
ok(marks(arc, L, "legacy-seat") == [None, None],
   "M1 单写 status 应整席两行复活：%r" % marks(arc, L, "legacy-seat"))
ok(names(arc, L) == ["legacy-seat"] and arc.list_archived_seats(L) == [],
   "M1 复活后整席回默认列表")
seed(arc, L, "half-live", {"status": "online", "timestamp": ago(0),
                           "heartbeat_seconds": 300}, card_age=40)
ok(arc.stale_seat_candidates(ago(7)) == [],
   "③ 仅 card 旧（40d）但 status 新 ⇒ 非候选")
seed(arc, L, "racer", {"status": "offline"})
mx = stale(arc, L, "racer")
seed(arc, L, "racer", {"status": "online"})     # 候选取出后席位并发刷新
ok(arc.archive_seat(L, "racer", mx, ago(0)) is False,
   "M3 并发刷新后 archive_seat 锁内复核应拒绝")
ok(marks(arc, L, "racer") == [None, None], "M3 并发刷新的席位应保持活跃")
ok(arc.archive_seat(L, "ghost-seat", mx, ago(0)) is False, "③ 未知席位应返回 False")
seed(arc, L, "gone", {"status": "offline"})
at = ago(0)
ok(arc.archive_seat(L, "gone", stale(arc, L, "gone", 200), at) is True,
   "③ 前置归档 gone")
arc.db.execute("INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
               (ago(200), "probe", L, "{}"))
arc.db.commit()
before = arc.counts()["seats"]
m, e, g = arc.prune(ago(100))
ok(e >= 1 and arc.counts()["seats"] == before
   and arc.list_archived_seats(L) == [("gone", at)],
   "③ prune 不得删除 seats 行（含已归档）：m=%r e=%r g=%r" % (m, e, g))

# ================= ④ R-3 S2：mcp_peer_rows(limit) 按完整席位截取 =================
LIM = "b40lim"
for s in ("c-seat", "a-seat", "b-seat"):       # 乱序写入：截取须按 seat_id 稳定序
    seed(arc, LIM, s, {"status": "offline"})
rows = arc.mcp_peer_rows(LIM)
ok(len(rows) == 6 and len({r[0] for r in rows}) == 3,
   "④ limit 缺省 None 行为不变：%r" % rows)
one = arc.mcp_peer_rows(LIM, limit=1)
ok(sorted(r[0] for r in one) == ["a-seat", "a-seat"]
   and sorted(r[1] for r in one) == ["card", "status"],
   "④ limit=1 应只回首席整席两行：%r" % one)
ok(sorted(r[0] for r in arc.mcp_peer_rows(LIM, limit=2))
   == ["a-seat"] * 2 + ["b-seat"] * 2, "④ limit=2 应回前两席全部行")
ok(arc.mcp_peer_rows(LIM, limit=0) == []
   and len(arc.mcp_peer_rows(LIM, limit=99)) == 6,
   "④ limit=0 应回空；limit 超席位数应回全部")
try:
    arc.mcp_peer_rows(LIM, limit=-1)
    ok(False, "④ 负 limit 应拒绝")
except McpStoreError as exc:
    ok(getattr(exc, "code", "") == "limit-negative", "④ limit-negative：%r" % exc)
ok(arc.archive_seat(LIM, "a-seat", stale(arc, LIM, "a-seat"), ago(0)) is True,
   "④ 前置归档 a-seat")
ok(names(arc, LIM) == ["b-seat", "c-seat"]
   and len(arc.mcp_peer_rows(LIM, include_archived=True)) == 6,
   "④ 默认排除已归档席位；include_archived 回全部")
ok(sorted(r[0] for r in arc.mcp_peer_rows(LIM, limit=1)) == ["b-seat"] * 2,
   "④ limit 作用于归档过滤之后")
ok(LIM in arc.mcp_known_ns() and arc.mcp_seat_known(LIM, "a-seat")
   and LIM in arc.mcp_seat_candidates("a-seat"),
   "④ mcp_known_ns / mcp_seat_known / mcp_seat_candidates 不得过滤")

# ================= ⑤ 交付层：阈值 / 首扫闸 / 豁免 / 判活 / 事件 / 聚合 ==========
ON = {"status": "online", "holder": "1-live", "timestamp": ago(0),
      "heartbeat_seconds": 300}
seed(G, NS, "stale-off", {"status": "offline", "timestamp": ago(9)}, 9)
seed(G, NS, "zombie-on", dict(ON, holder="1-dead", timestamp=ago(9)), 9)
seed(G, NS, "live-fresh", ON, 9)                 # 归档行陈旧，但心跳 fresh 真在席
seed(G, NS, "half-live", ON, card_age=40)        # card 40d 前、status 刚刷新
for _ns in (PUB, NS):                            # public 内置席 + 非 public 残留行
    seed(G, _ns, GATEWAY, {"status": "offline", "timestamp": ago(9)}, 9)
seed(G, PUB, HUMAN, {"status": "offline", "timestamp": ago(9)}, 9)
gw.args.seat_archive_days = 0
ok(gw.archive_stale_seats() == 0 and G.stale_seat_candidates(ago(7)) != [],
   "⑤ 阈值 ≤0 应关闭软归档")
gw.args.seat_archive_days = 7.0
ok(gw._seat_archive_due is None, "⑤ 构造后首扫闸应未打开")
gw.prune_daily()
ok(G.list_archived_seats(NS) == [] and G.list_archived_seats(PUB) == [],
   "⑤ 首扫就绪前 prune_daily 不得软归档（启动补跳早于 retained 稳定窗）")
n = gw.archive_stale_seats()
got = sorted(s for s, _ in G.list_archived_seats(NS))
ok(n == 2 and got == ["stale-off", "zombie-on"],
   "M5 仅失联席归档（心跳 fresh 在席 / card 旧 status 新不得归档）：n=%r %r"
   % (n, got))
ok(G.list_archived_seats(PUB) == [], "⑤ public 内置双席豁免")
ok(marks(G, NS, GATEWAY) == [None, None], "⑤ residual 残留行豁免")
ev = [e for e in G.recent_events(50) if e["kind"] == "seat_archived"]
det = [json.loads(e["detail"]) for e in ev]
ok(sorted(d["seat_id"] for d in det) == ["stale-off", "zombie-on"]
   and all(e["ns"] == NS and set(d) == {"seat_id", "last_updated_at"}
           for e, d in zip(ev, det)), "⑤ seat_archived 事件形状：%r" % ev)
ok("seat_archived" in D._EVENT_KINDS, "⑤ _EVENT_KINDS 须含 seat_archived")
ok(gw.archive_stale_seats() == 0, "⑤ 二次扫描应无新增")
st = gw.ns_stats(NS)
ok(set(st) == KEYS8, "⑤ ns_stats 严格 8 键：%r" % sorted(st))
ok(st["seats_total"] == 2 and st["seats_online"] == 2,
   "⑤ ns_stats 排除已归档：%r" % st)
gw.sample()
samp = [e for e in G.recent_events(20) if e["kind"] == "sample" and e["ns"] == NS]
ok(samp and json.loads(samp[-1]["detail"]) == {"online_seats": 2, "total_seats": 2},
   "⑤ sample 排除已归档：%r" % samp[-1:])
base = sorted(s for s, _ in G.list_archived_seats(NS))
seed(G, NS, "stale-2", {"status": "offline", "timestamp": ago(9)}, 9)
gw.arm_seat_archive(5.0)                        # 就绪闸已开但 5s 稳定窗未到（下界）
gw.prune_daily()
ok(sorted(s for s, _ in G.list_archived_seats(NS)) == base,
   "M6 稳定窗未到 prune_daily 不得提前归档：%r" % G.list_archived_seats(NS))
gw.arm_seat_archive(0)                          # 稳定窗已过
gw.prune_daily()
ok(sorted(s for s, _ in G.list_archived_seats(NS)) == ["stale-2"] + base,
   "⑤ 首扫闸就绪后 prune_daily 顺带软归档：%r" % G.list_archived_seats(NS))

# ================= ⑥ R-2c：隐藏空间与彻底删除解耦（purged-ns.json）===============
SP = "b40sp"
ok(PURGED_NS_FILE == "purged-ns.json", "⑥ 常量漂移：%r" % PURGED_NS_FILE)
code, body = gw.space_create(SP)
ok(code == 201 and body.get("name") == SP
   and body.get("space_id") == body.get("ns"),
   "⑥ 建 space：%r" % ((code, body),))
SID = body["space_id"]
ok(SID.startswith("sp_") and len(SID) == 11, "⑥ 新建 space_id 应为 sp_<8hex>：%r" % SID)
ok(gw.space_hide(SID)[0] == 200 and gw.hidden_names() == [SID],
   "⑥ hide 后进折叠区")
code, body = gw.space_create(SP)
ok(code == 200 and body["revived"] is True and body["space_id"] == SID
   and gw.hidden_names() == [],
   "⑥ 同名复活应移出折叠区：%r" % ((code, body),))
gw.space_hide(SID)
code, body = gw.space_purge(SID, SID)
ok(code == 200 and body["mode"] == "purge", "⑥ purge：%r" % ((code, body),))
ok((gdir / PURGED_NS_FILE).is_file() and _load_purged_ns(gdir) == {SID},
   "⑥ purge 应落 purged-ns.json")
ok(_load_hidden_ns(gdir) == {SID},
   "⑥ hidden-ns.json 墓碑须原样保留（v1.4.0 回滚兼容）")
ok(gw.hidden_names() == [], "M2 彻底删除的空间不得再挂折叠区：%r" % gw.hidden_names())
code, body = gw.space_purge_preview(SID)
ok(code == 200 and body["hidden"] is True, "⑥ purge 后 preview 仍 200：%r" % ((code, body),))
code, body = gw.space_create(SP)                 # purge 后同名重建 = 新 space
SID2 = body.get("space_id")
ok(code == 201 and SID2 and SID2 != SID and _load_purged_ns(gdir) == {SID},
   "⑥ 重建应分配新 space_id 且旧不可变 id 墓碑保留：%r" % ((code, body),))
gw.space_hide(SID2)
ok(gw.hidden_names() == [SID2] and _load_purged_ns(gdir) == {SID},
   "⑥ 重建后再 hide 属可恢复隐藏")
pf = Path(DATA) / "pf"
pf.mkdir()
(pf / PURGED_NS_FILE).write_text("{not json", encoding="utf-8")
ok(_load_purged_ns(pf) == set() and (pf / PURGED_NS_FILE).is_file(),
   "⑥ purged-ns.json 损坏应回空集且留档")

# ============ ⑦ 云端 MCP：bus_brief peers 走 mcp_peer_rows 默认口径（收尾）========
# 放最后：恒真的 connected 桩会让后续 sync_observations 真去订阅。
class _Ev:
    def is_set(self):
        return True


class _Client:
    def publish(self, topic, payload, qos=1, **kw):
        raise AssertionError("bus_brief 不得发布：" + topic)


gw._client, gw.connected = _Client(), _Ev()
# 批68：MCP 入口按 name_ci 寻址，须有 spaces/agents 映射行（upsert_seat 不再自动补登）
G.ensure_space_if_absent(NS, name=NS)
for _sid in ("stale-off", "zombie-on", "live-fresh", "half-live", "stale-2", A):
    G.ensure_seat_if_absent(NS, _sid, name=_sid)
ok(G.get_space_by_id(NS) is not None and G.get_seat_by_id(NS, A) is not None,
   "⑦ spaces/agents 映射种子未就位")
p, e = T.dispatch_cloud_tool(gw, {"machine": "m1", "token_id": "t1"}, "bus_brief",
                             {"agent": NS + "/" + A})
peers = p.get("peers") or []
ids = sorted(x.get("name") for x in peers)
ok(not e and p.get("self") == {"name": A, "space": NS}
   and all(set(x) == {"name", "state", "heartbeat_age_s"} for x in peers)
   and {"live-fresh", "half-live"} <= set(ids)
   and not ({"stale-off", "zombie-on", "stale-2"} & set(ids)),
   "⑦ bus_brief peers 应排除已归档席位：e=%r self=%r peers=%r"
   % (e, p.get("self"), peers))

arc.db.close()
G.db.close()
print("OK b40-lifecycle: migration/archive/revive/race/prune/limit/"
      "exempt/gate/6keys/mcp/hidden")
'''.replace("@@DDL@@", _OLD_SEATS_DDL)     # 旧库 DDL 单一来源（与真网关段共用）


def _ago(days: float) -> str:
    t = datetime.now(timezone.utc).astimezone() - timedelta(days=days)
    return t.isoformat(timespec="seconds")


def _old_schema_db(path: Path, rows: list[tuple]) -> None:
    """预置 v1.4.0 形态的 archive.db（seats 无 archived_at 列）。"""
    con = sqlite3.connect(str(path))
    con.execute(_OLD_SEATS_DDL)
    for row in rows:
        ds.raw_sql(con, "INSERT INTO seats VALUES (?,?,?,?,?)", row,
                   reason="legacy-old-seats")
    con.close()


def case_b40_space_seat_lifecycle(env: Env) -> None:
    # 迟 import：模块顶层禁 code/（分发纪律）
    from common_config import machine_id

    expect(machine_id() != FAR_MACHINE,
           f"夹具失效：本机 machine 撞上 FAR_MACHINE={FAR_MACHINE}——跨机腿不成立")
    # 批47 R-4：行预算统一收拢至 b27 唯一守门。
    def run(code_dir: Path, mode: str = "") -> subprocess.CompletedProcess:
        data = env.tmp / f"b40data-{mode or 'ok'}-{uuid.uuid4().hex[:6]}"
        data.mkdir(parents=True)
        return subprocess.run(
            [env.python, "-I", "-X", "utf8", "-c", _PROBE, str(code_dir),
             str(data), mode],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=90, cwd=str(HERE), env=env.subenv)

    r = run(APP_DIR)
    expect(r.returncode == 0 and "OK b40-lifecycle" in r.stdout,
           f"b40 探针失败：rc={r.returncode}\n"
           f"out={r.stdout[-800:]}\nerr={r.stderr[-1500:]}")

    if not skip_mutations():
        for mode, rel, old, new, marker, tag in _MUTS:
            mut = env.tmp / f"b40mut-{mode}-{uuid.uuid4().hex[:6]}" / "code"
            shutil.copytree(APP_DIR, mut)
            target = mut / rel
            src = target.read_text(encoding="utf-8")
            expect(src.count(old) == 1,
                   f"变异锚 {mode} 不唯一/不存在：{rel} 缺 {old!r}")
            target.write_text(src.replace(old, new, 1), encoding="utf-8")
            rm = run(mut, mode)
            expect(rm.returncode == 0 and marker in rm.stdout,
                   f"变异 {mode} 未复现缺陷：rc={rm.returncode} "
                   f"out={rm.stdout[-400:]} err={rm.stderr[-800:]}")
            rx = run(mut)
            first = next((ln for ln in (rx.stdout + rx.stderr).splitlines()   # SystemExit 走 stderr
                          if ln.startswith("FAIL: ")), "")
            expect(rx.returncode != 0 and first.startswith("FAIL: " + tag),
                   f"变异 {mode} 正常流未在 {tag.strip()} 锚翻红：rc={rx.returncode} "
                   f"out={rx.stdout[-400:]} err={rx.stderr[-800:]}")
            print(f"  变异红锚 {mode} → {marker}；正常流翻红于「{first[6:].strip()}」")

    # ================= 真实 gateway 进程：首扫时序 + HTTP 契约 =================
    # 旧库预置（v1.4.0 形态）：两席失联 9d（其一原始 status 滞留 online = LWT 丢失
    # 的僵尸席）、一席 card 40d 前但 status 刚刷新；gateway 首开即惰性迁移。
    NS, SP = "b40-life-ns", "b40space"
    off, zombie, half, live = "b40-old-off", "b40-zombie", "b40-half", "b40-live"
    now = _ago(0)
    holder = f"{dead_pid()}-b40"                  # 本机必不存在的 PID（跨机不判 ghost）
    st_on = {"status": "online", "timestamp": now, "machine": FAR_MACHINE,
             "holder": holder, "heartbeat_seconds": 300}
    data_dir = env.tmp / f"b40gw-{uuid.uuid4().hex[:6]}"
    data_dir.mkdir(parents=True)
    _old_schema_db(data_dir / "archive.db", [
        (NS, off, "card", json.dumps(_card(off, [], ns=NS, machine=FAR_MACHINE)), _ago(9)),
        (NS, off, "status", json.dumps({"status": "offline", "timestamp": _ago(9)}), _ago(9)),
        (NS, zombie, "card", json.dumps(_card(zombie, [], ns=NS, machine=FAR_MACHINE)), _ago(9)),
        (NS, zombie, "status",
         json.dumps(dict(st_on, timestamp=_ago(9), holder="1-dead")), _ago(9)),
        (NS, half, "card", json.dumps(_card(half, [], ns=NS, machine=FAR_MACHINE)), _ago(40)),
        (NS, half, "status", json.dumps(st_on), now),
    ])
    env.seed(NS, live, _card(live, [], ns=NS, machine=FAR_MACHINE), dict(st_on))
    port = _free_port()
    _p, port, data_dir = _spawn_webui_port(
        env, port=port, data_dir=data_dir,
        extra_args=["--rescan", "1", "--scan-settle", "0.3", "--prune-every", "2"])
    tok = _a6a_token(data_dir)
    bearer = {"Authorization": f"Bearer {tok}"}
    seats_path = f"/api/ns/{NS}/seats"
    events_path = f"/api/events?kind=seat_archived&ns={NS}&limit=50"

    def seats(include: bool = False) -> dict:
        st, data = _a6b_json(port, seats_path + ("?include_archived=1" if include else ""), tok)
        expect(st == 200, f"{seats_path} 应 200，实得 {st}：{data}")
        return data

    def archived_events() -> dict:
        st, data = _a6b_json(port, events_path, tok)
        return ({json.loads(e["detail"])["seat_id"]: e for e in data.get("events") or []}
                if st == 200 else {})

    st, _ = _a6b_json(port, "/api/send", tok, method="POST", csrf=True,
                      body={"ns": NS, "to": off, "body": "b40-history"})
    expect(st == 200, f"前置发信应 200，实得 {st}")

    # 首扫排在「连接后首次 rescan + 5s 稳定窗」之后；启动补跳的 prune 不得抢先归档
    got = _b10_poll(archived_events, 30, "首扫软归档")
    expect(sorted(got) == [off, zombie],
           f"首扫应只归档两席失联 9d 者，实得 {sorted(got)}")
    time.sleep(2.5)                              # 再过 ≥1 轮 prune（2s 周期）复核终态
    d = seats()
    expect(sorted(v["id"] for v in d["seats"]) == [half, live]
           and d["seats_total"] == 2 and d["seats_online"] == 2
           and all(v["liveness"] == "fresh" for v in d["seats"]),
           f"默认 seats 应只剩两席在线（card 旧 status 新者不得归档）：{d}")
    expect("archived" not in d, f"默认响应不得出现 archived 键：{d}")
    d = seats(True)
    arch = {v["id"]: v for v in d.get("archived") or []}
    expect(d.get("archived_total") == 2 and sorted(arch) == [off, zombie],
           f"include_archived 应回 archived + archived_total：{d}")
    expect(all(v["online"] is False and v["liveness"] == "offline" and v["archived_at"]
               for v in arch.values()), f"归档席须强制 offline 口径：{arch}")
    expect(arch[zombie]["status"] == "online",
           "僵尸席原始 status 滞留 online——归档区不得原样透出在线态")
    expect({v["id"] for v in d["seats"]} == {half, live},
           f"include_archived 不得把归档席混回 seats：{d}")
    st, raw = _a6a_http(port, seats_path, headers=bearer)
    expect(st == 200 and '"archived' not in raw, "默认 seats 响应不得含 archived 字节")
    st, nd = _a6b_json(port, "/api/namespaces", tok)
    expect(st == 200 and "hidden" not in nd, f"默认 /api/namespaces 不得出现 hidden 键：{nd}")
    mine = next((n for n in nd.get("namespaces") or [] if n.get("ns") == NS), None)
    expect(mine is not None and set(mine) == KEYS8
           and mine["ns"] == mine["space_id"] == NS and mine["name"] == NS
           and mine["seats_total"] == 2 and mine["seats_online"] == 2,
           f"ns_stats 严格 8 键且排除已归档：{mine}")
    st, md = _a6b_json(port, f"/api/ns/{NS}/messages?limit=50", tok)
    msg = next((m for m in (md.get("messages") or []) if m.get("body") == "b40-history"), None)
    expect(msg is not None and msg["received_at"] <= archived_events()[off]["at"],
           f"软归档不得删历史消息（且消息须先于归档落账）：{msg}")

    # 真实链路整席复活：只发一条 retained status ⇒ 两行同时摘标
    topic = f"v2/local/{NS}/agents/{off}/status"
    env.retained.append(topic)
    m = SeedMqtt("127.0.0.1", env.port, f"seed-{NS}-{off}")
    try:
        m.publish_retained(topic, json.dumps(dict(st_on)).encode())
    finally:
        m.close()

    def back():
        ids = {v["id"] for v in seats().get("seats") or []}
        return ids if off in ids else None

    _b10_poll(back, 15, "单写 status 整席复活")
    d = seats(True)
    expect([v["id"] for v in d.get("archived") or []] == [zombie]
           and d.get("archived_total") == 1, f"复活席应移出 archived：{d}")
    v = next(v for v in d["seats"] if v["id"] == off)
    expect(v["online"] is True and v["liveness"] == "fresh", f"复活席应在线：{v}")

    # ---- R-2c：默认无 hidden → hide 进折叠区 → 复活移出 → purge 摘除且 preview 仍 200
    def hidden():
        st, nd = _a6b_json(port, "/api/namespaces?include_hidden=1", tok)
        expect(st == 200, f"/api/namespaces?include_hidden=1 应 200，实得 {st}")
        return nd.get("hidden")

    st, data = _a6b_json(port, "/api/spaces", tok, method="POST", csrf=True,
                         body={"name": SP})
    SPID = str(data.get("space_id") or "")
    expect(st == 201 and data.get("name") == SP and data.get("ns") == SPID
           and SPID.startswith("sp_") and SPID != SP,
           f"前置创建 {SP} 应 201 并分配 sp_<8hex>：实得 {st} {data}")
    env.seed(SPID, "sp-seat", _card("sp-seat", [], ns=SPID),
             {"status": "offline", "timestamp": now})
    _wait_card_archived(port, SPID, "sp-seat")
    st, _ = _a6b_json(port, "/api/send", tok, method="POST", csrf=True,
                      body={"ns": SPID, "to": "sp-seat", "body": "sp-history"})
    expect(st == 200, f"前置发信应 200，实得 {st}")
    st, raw = _a6a_http(port, "/api/namespaces", headers=bearer)
    expect(st == 200 and '"hidden"' not in raw,
           "默认 /api/namespaces 响应不得含 hidden 字节")
    expect(hidden() == [], f"未隐藏时 include_hidden 应回空清单：{hidden()}")
    st, data = _a6b_json(port, f"/api/spaces/{SPID}", tok, method="DELETE", csrf=True)
    expect(st == 200 and data.get("mode") == "hide", f"hide 成功体不符：{st} {data}")
    st, raw = _a6a_http(port, "/api/namespaces", headers=bearer)
    expect(st == 200 and '"hidden"' not in raw
           and SPID not in {n.get("ns") for n in json.loads(raw).get("namespaces") or []},
           f"hide 后默认响应不得出现 {SPID}")
    expect(hidden() == [SPID], f"hide 后 include_hidden 应列出 {SPID}：{hidden()}")
    st, data = _a6b_json(port, "/api/spaces", tok, method="POST", csrf=True,
                         body={"name": SP})
    expect(st == 200 and data.get("revived") is True and data.get("space_id") == SPID,
           f"同名重建应 200 revived=true 且复用原 space_id，实得 {st} {data}")
    expect(hidden() == [], f"一键复活应移出 hidden：{hidden()}")
    _wait_card_archived(port, SPID, "sp-seat")     # retained 重放 ⇒ 席位数据恢复
    st, md = _a6b_json(port, f"/api/ns/{SPID}/messages?limit=50", tok)
    expect(any(m.get("body") == "sp-history" for m in md.get("messages") or []),
           f"复活后历史消息应恢复可见：{md}")
    _a6b_json(port, f"/api/spaces/{SPID}", tok, method="DELETE", csrf=True)
    st, data = _a6b_json(port, f"/api/spaces/{SPID}?mode=purge", tok, method="DELETE",
                         csrf=True, body={"confirm": SPID})
    expect(st == 200 and data.get("mode") == "purge",
           f"purge 应 200 mode=purge，实得 {st} {data}")
    expect(hidden() == [], f"彻底删除的空间必须立即移出折叠区：{hidden()}")
    expect(json.loads((data_dir / "purged-ns.json").read_text(encoding="utf-8"))
           == {"purged": [SPID]}, "purge 应落 purged-ns.json")
    expect(json.loads((data_dir / "hidden-ns.json").read_text(encoding="utf-8"))
           == {"hidden": [SPID]},
           "hidden-ns.json 墓碑须原样保留（a6b-space-purge 语义 / v1.4.0 回滚）")
    st, pv = _a6b_json(port, f"/api/spaces/{SPID}/purge-preview", tok)
    expect(st == 200 and pv.get("hidden") is True,
           f"purge 后 preview 仍应 200（hidden 可查），实得 {st} {pv}")
    for path in ("/api/namespaces?include_hidden=1", seats_path + "?include_archived=1"):
        st, _ = _a6a_http(port, path)
        expect(st == 401, f"未登录访问 {path} 应 401，实得 {st}")
    print("  b40-space-seat-lifecycle：迁移/软归档/整席复活/复核/prune/limit/"
          "豁免/首扫闸/8键/MCP/隐藏解耦 全绿")
