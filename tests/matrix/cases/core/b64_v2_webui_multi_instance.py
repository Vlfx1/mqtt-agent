"""b64-v2-webui-multi-instance：批 64 T2 进程内轻量 fast 格（V-3-1..V-3-3 / V-4-1..V-4-3）。

覆盖：helper 解耦 AST、Archive 群/私信多实例字段与严格排序、群 cursor/before 兼容、
federation/status 白名单与未鉴权 401、SSE 事件元数据、seat_view 实例源与红锚。
零 broker / 零 CDP / 零浏览器 / 无变异腿；SQLite Archive 在 finally 显式 close。
"""
from __future__ import annotations

import ast
import json
import sys
from pathlib import Path
from types import SimpleNamespace

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix import db_seed as ds
from matrix.core import expect
from matrix.env import Env
from matrix.ports import _free_port

REPO_ROOT = Path(__file__).resolve().parents[4]


def _ast_forbidden_imports(path: Path, names: set[str]) -> list[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                if a.name.split(".")[0] in names:
                    found.append(a.name)
        elif isinstance(node, ast.ImportFrom):
            if (node.module or "").split(".")[0] in names:
                found.append(node.module or "")
    return found


def _check_router_decoupling(env: Env) -> None:
    from federation_router import FederationRouter
    import federation_router as fr
    import webui_mcp_helpers as mh
    import webui_mcp_tools as mt

    forbidden = {"webui_mcp", "webui_mcp_tools", "webui_mcp_actor",
                 "webui_mcp_archive", "webui_mcp_auth", "webui_mcp_helpers"}
    path = REPO_ROOT / "code" / "federation_router.py"
    bad = _ast_forbidden_imports(path, forbidden)
    expect(not bad, f"federation_router 仍反向导入 MCP/webui_mcp*：{bad}")
    expect(callable(getattr(fr, "FederationRouter", None))
           and callable(getattr(fr, "federation_doctor_view", None)),
           "federation_router 核心导出缺失")
    expect(callable(getattr(mh, "audit_context", None))
           and callable(getattr(mh, "_tool_error", None))
           and callable(getattr(mh, "set_tool_props", None)),
           "webui_mcp_helpers 导出不完整")
    expect(callable(getattr(mt, "audit_context", None))
           and callable(getattr(mt, "dispatch_cloud_tool", None)),
           "webui_mcp_tools audit_context/dispatch 导出丢失")
    expect(callable(FederationRouter), "FederationRouter 不可构造")


def _check_archive_and_cursor(env: Env) -> None:
    from webui_archive import Archive
    import webui_archive_query as aq

    expect(all(k in aq._GROUP_SELECT_COLS for k in
               ("origin_instance", "room_key", "ts_ms")),
           f"_GROUP_SELECT_COLS 缺多实例列：{aq._GROUP_SELECT_COLS}")
    arc = Archive(env.tmp / "b64-webui-archive.db", instance_id="inst-local")
    try:
        same_ts = "2026-01-01T00:00:00+08:00"
        # 私信：同 received_at 跨 origin / msg_id 的严格全序与 before 翻页
        rows = [
            ("a" * 32, "inst-b", "b-a"), ("b" * 32, "inst-a", "a-b"),
            ("c" * 32, "inst-b", "b-c"), ("d" * 32, "inst-a", "a-d"),
        ]
        for mid, oi, body in rows:
            arc.add_message({"id": mid, "from": "u", "to": "me",
                             "body": body, "ts": same_ts}, ns="ns1",
                            topic="ns1/tasks/me/inbox", direction="inbox",
                            origin_instance=oi)
        ds.time_travel(arc, "messages", "received_at", "ns=?", ("ns1",), same_ts)
        page = arc.messages_page("ns1", None, 2)
        expect(len(page["messages"]) == 2 and all("origin_instance" in m for m in page["messages"]),
               f"私信页缺 origin_instance：{page}")
        expect(page["next_before"] ==
               f"{page['messages'][-1]['origin_instance']}:{page['messages'][-1]['msg_id']}",
               "私信 next_before 应为可消歧复合游标")
        seen = [m["msg_id"] for m in page["messages"]]
        cur = page["next_before"]
        while cur:
            p = arc.messages_page("ns1", cur, 2)
            seen += [m["msg_id"] for m in p["messages"]]
            cur = p["next_before"] if p["has_more"] else None
        expect(sorted(seen) == sorted(r[0] for r in rows) and len(seen) == len(set(seen)),
               f"私信跨实例翻页漏/重：{seen}")
        ordered = [m["msg_id"] for m in arc.messages_page("ns1", None, 10)["messages"]]
        expect(ordered == ["c" * 32, "a" * 32, "d" * 32, "b" * 32],
               f"私信严格全序不符：{ordered}")
        only_b = arc.messages_page("ns1", None, 10, origin_instance="inst-b")["messages"]
        expect({m["origin_instance"] for m in only_b} == {"inst-b"} and len(only_b) == 2,
               f"私信 origin_instance 过滤异常：{only_b}")
        row = arc.get_message("a" * 32, origin_instance="inst-b")
        expect(row and row.get("origin_instance") == "inst-b", f"get_message 消歧失败：{row}")
        for oi in ("inst-a", "inst-b"):
            arc.add_message({"id": "e" * 32, "from": "u", "to": "me",
                             "body": oi, "ts": same_ts}, ns="ns1",
                            topic="ns1/tasks/me/inbox", direction="inbox",
                            origin_instance=oi)
        r_in_ns = arc.get_message_in_ns("ns1", "e" * 32, origin_instance="inst-b")
        expect(r_in_ns and r_in_ns.get("origin_instance") == "inst-b"
               and r_in_ns.get("ns") == "ns1", f"get_message_in_ns 消歧/字段缺失：{r_in_ns}")
        expect("origin_instance" in (arc.get_message_in_ns("ns1", "e" * 32) or {}),
               "get_message_in_ns 缺 origin_instance")

        # 群消息：新列、cursor/before 兼容、非法 cursor、origin 过滤
        gids = [f"{i + 1:032x}" for i in range(5)]
        for i, mid in enumerate(gids):
            arc.add_group_message({
                "id": mid, "from": "u", "body": f"g{i}", "ts_ms": 1000 + i,
                "origin_instance": "inst-a" if i % 2 == 0 else "inst-b",
            }, ns="ns1", room="ops")
        g1 = arc.group_messages_page("ns1", room="ops", limit=2)
        expect(len(g1["messages"]) == 2 and g1["has_more"] is True
               and isinstance(g1.get("next_cursor"), str) and g1["next_cursor"].startswith("g1:"),
               f"群首頁 cursor 异常：{g1}")
        row0 = g1["messages"][0]
        expect({"origin_instance", "room_key", "ts_ms"} <= set(row0)
               and "next_cursor" not in row0,
               f"_group_row 多实例列/禁 next_cursor 失败：{row0}")
        g2 = arc.group_messages_page("ns1", room="ops", limit=2, cursor=g1["next_cursor"])
        expect(g2["messages"] and all(m["msg_id"] not in {x["msg_id"] for x in g1["messages"]}
                                      for m in g2["messages"]),
               f"群 cursor 翻页重复：{g1} / {g2}")
        gb = arc.group_messages_page("ns1", room="ops", limit=2,
                                     before_seq=g1["next_before"])
        expect(gb["messages"] and all(m["seq"] < g1["next_before"] for m in gb["messages"]),
               f"群 before 兼容失败：{gb}")
        gc = arc.group_messages_page("ns1", room="ops", limit=2,
                                     cursor=g1["next_cursor"], before_seq=1)
        expect([m["msg_id"] for m in gc["messages"]] == [m["msg_id"] for m in g2["messages"]],
               "同传 cursor 与 before 时 cursor 未优先")
        try:
            arc.group_messages_page("ns1", room="ops", cursor="bad-cursor")
            raise AssertionError("非法 cursor 应抛 ValueError")
        except ValueError:
            pass
        go = arc.group_messages_page("ns1", room="ops", limit=10,
                                     origin_instance="inst-b")
        expect({m["origin_instance"] for m in go["messages"]} == {"inst-b"}
               and len(go["messages"]) == 2, f"群 origin 过滤异常：{go}")
    finally:
        arc.close()


def _check_status_projection(env: Env) -> None:
    import webui_http as http

    class FakeGw:
        def __init__(self, mode: str):
            self.instance_id = "inst-local"
            self.args = SimpleNamespace(base="")
            self.auth_enabled = lambda: True
            self._auth_ok = lambda headers: mode == "auth"
            self._audit_denied_throttled = lambda *a, **k: None
            self.federation_config = None
            self.federation_router = None
            self.federation_bridge = None

    class FakeHandler(http.HttpBase):
        def __init__(self, gw):
            self.gw = gw
            self.path = "/api/v2/federation/status"
            self.command = "GET"
            self.headers = {}
            self.client_address = ("127.0.0.1", 1)
            self.connection = None
            self.captured = []

        def _json(self, code, obj, extra_headers=None):
            self.captured.append((code, obj, extra_headers))

    # 未鉴权 401（走 _require_auth，不返回投影）
    gw_unauth = FakeGw("unauth")
    h_unauth = FakeHandler(gw_unauth)
    h_unauth._api("/api/v2/federation/status", {})
    expect(h_unauth.captured and h_unauth.captured[0][0] == 401,
           f"federation/status 未鉴权未返 401：{h_unauth.captured}")

    # 单实例固定结构
    gw_single = FakeGw("auth")
    h_single = FakeHandler(gw_single)
    h_single._api("/api/v2/federation/status", {})
    code, body, _ = h_single.captured[0]
    expect(code == 200 and body == {
        "ok": True, "local_instance_id": "inst-local", "enabled": False,
        "mode": "single", "peers": [], "bridge": None},
        f"单实例 status 结构不符：{code} {body}")

    # 联邦态白名单：peers/bridge 仅允许字段，零 listen_host/listen_port/keys
    class Router:
        def select_transport(self, pid):
            if pid == "inst-off":
                exc = RuntimeError("offline")
                exc.code = "broker_unavailable"
                raise exc
            return "wss"

    from federation_bridge import FederationBridge
    gw_fed = FakeGw("auth")
    gw_fed.federation_config = SimpleNamespace(
        enabled=True, instance_id="inst-local",
        peers={"inst-on": object(), "inst-off": object()},
        bridge_username="bridge-u", bridge_password="secret-value",
        listen_host="127.0.0.1", listen_port=1883,
        transport_priority=("wss",), active_keys=lambda: [1],
    )
    gw_fed.federation_router = Router()
    bridge = FederationBridge(gw_fed.federation_config)
    gw_fed.federation_bridge = bridge
    h_fed = FakeHandler(gw_fed)
    h_fed._api("/api/v2/federation/status", {})
    code, body, _ = h_fed.captured[0]
    expect(code == 200 and body.get("ok") is True and body.get("enabled") is True
           and body.get("mode") == "federated", f"联邦 status 基础失败：{code} {body}")
    expect(body.get("bridge", {}).get("running") is False,
           f"真实 FederationBridge 未启动应 running=False：{body.get('bridge')}")
    bridge._started = True
    h_fed2 = FakeHandler(gw_fed)
    h_fed2._api("/api/v2/federation/status", {})
    expect(h_fed2.captured[0][1].get("bridge", {}).get("running") is True,
           f"真实 FederationBridge 已启动应 running=True：{h_fed2.captured[0][1]}")
    bridge._stop_event.set()
    h_fed3 = FakeHandler(gw_fed)
    h_fed3._api("/api/v2/federation/status", {})
    expect(h_fed3.captured[0][1].get("bridge", {}).get("running") is False,
           f"真实 FederationBridge stop_event 置位应 running=False：{h_fed3.captured[0][1]}")
    class RunningBridge:
        running = True
    gw_fed.federation_bridge = RunningBridge()
    h_fed4 = FakeHandler(gw_fed)
    h_fed4._api("/api/v2/federation/status", {})
    expect(h_fed4.captured[0][1].get("bridge", {}).get("running") is True,
           "显式布尔 running 属性未识别")
    expect(set(body) == {"ok", "local_instance_id", "enabled", "mode", "peers", "bridge"},
           f"联邦 status 顶层白名单漂移：{set(body)}")
    for row in body["peers"]:
        expect(set(row) == {"instance_id", "online", "transport", "error"},
               f"peers 白名单漂移：{row}")
    expect(set(body["bridge"]) == {"configured", "running"},
           f"bridge 白名单漂移：{body['bridge']}")
    raw = json.dumps(body, ensure_ascii=False)
    for forbidden in ("listen_host", "listen_port", '"keys"', "secret-value", "bridge-u"):
        expect(forbidden not in raw, f"status 泄露字段/凭据 {forbidden!r}：{raw}")

    # /api/health.instance_id 来源契约：真实 handler 输出取 gw.holder（非 gw.instance_id）
    class _HealthGw:
        holder, instance_id, client_id, last_update = "holder-A-1", "inst-other-2", "cid", "lu"
        args = SimpleNamespace(base="", broker_host="127.0.0.1", broker_port=1883)
        connected = SimpleNamespace(is_set=lambda: True)
        pool = {}
        archive = SimpleNamespace(counts=lambda: {"messages": 0})
        hub = SimpleNamespace(current_seq=lambda: 0, epoch=0)
        _subscribed = []
        def auth_status(self): return {"enabled": False}
    _hh = FakeHandler(_HealthGw()); _hh._api("/api/health", {})
    _hc, _hb, _ = _hh.captured[0]
    expect(_hc == 200 and _hb["holder"] == "holder-A-1" and _hb["instance_id"] == "holder-A-1"
           and _hb["instance_id"] != _HealthGw.instance_id,
           f"/api/health instance_id 来源非 gw.holder：{_hb.get('instance_id')!r}")


def _check_sse_and_seat_view(env: Env) -> None:
    import sqlite3
    import threading
    import webui_delivery as wd
    import webui_mcp_helpers as mh

    events = []

    class Hub:
        def publish(self, event, data):
            events.append((event, data))

    class Arc:
        def add_message(self, *a, **k):
            return True

        def add_group_message(self, *a, **k):
            return True, {"msg_id": "a" * 32, "origin_instance": "inst-remote"}

    gw = SimpleNamespace(instance_id="inst-local", hub=Hub(), archive=Arc())
    mh._sse_message(gw, {"id": "b" * 32, "from": "u", "to": "v",
                         "body": "hi", "origin_instance": "inst-remote"},
                    "ns1", "topic")
    ev, data = events[-1]
    expect(ev == "message" and data.get("instance_id") == "inst-local"
           and data.get("origin_instance") == "inst-remote"
           and data["msg"].get("origin_instance") == "inst-remote",
           f"私信 SSE 元数据缺失：{data}")
    mh._archive_group(gw, {"id": "a" * 32, "origin_instance": "inst-remote"},
                      "ns1", "ops")
    ev, data = events[-1]
    expect(ev == "group_message" and data.get("instance_id") == "inst-local"
           and data.get("origin_instance") == "inst-remote",
           f"群 SSE 元数据缺失：{data}")

    fake_self = SimpleNamespace(instance_id="inst-local")
    meta = wd.DeliveryMixin._sse_meta(fake_self, payload={"origin_instance": "inst-b"})
    expect(meta == {"instance_id": "inst-local", "origin_instance": "inst-b"},
           f"DeliveryMixin._sse_meta 异常：{meta}")
    view = wd.DeliveryMixin._msg_view(fake_self, "ns1", {
        "id": "c" * 32, "origin_instance": "inst-b", "from": "u", "to": "v",
        "body": "x"}, "inbox", "topic")
    expect(view.get("origin_instance") == "inst-b", f"_msg_view 缺 origin_instance：{view}")

    class ArcMeta:
        def __init__(self):
            self.calls = []

        def get_message(self, mid, *, origin_instance=None):
            self.calls.append((mid, origin_instance))
            if mid == "d" * 32:
                return {"msg_id": mid, "ns": "ns1",
                        "origin_instance": origin_instance or "inst-local"}
            return None

    meta_owner = SimpleNamespace(instance_id="inst-local", archive=ArcMeta())
    meta = wd._sse_event_meta(meta_owner, mid="d" * 32)
    expect(meta == {"instance_id": "inst-local", "origin_instance": "inst-local"}
           and meta_owner.archive.calls == [("d" * 32, "inst-local")],
           f"_sse_event_meta 归档查询未按 origin 消歧：{meta} {meta_owner.archive.calls}")

    class PendingStore:
        def __init__(self):
            self.db = sqlite3.connect(":memory:")
            self.db.execute(
                "CREATE TABLE pending_outbox (msg_id TEXT PRIMARY KEY, recipient TEXT,"
                " confirmed_at TEXT, replied_at TEXT, reply_msg_id TEXT)")
            ds.raw_sql(self.db, "INSERT INTO pending_outbox (msg_id, recipient) VALUES (?, ?)",
                       ("f" * 32, "inst-remote:ns1/bob"), reason="pending-outbox-fake-store")
            self._lock = threading.Lock()

        def confirm_pending(self, ids):
            for i in ids:
                ds.raw_sql(
                    self.db,
                    "UPDATE pending_outbox SET confirmed_at='now'"
                    " WHERE msg_id=? AND confirmed_at IS NULL", (i,),
                    reason="pending-outbox-fake-confirm")
            return len(ids)

        def mark_replied(self, pairs):
            return len(pairs)

    class ArcPending:
        def __init__(self):
            self.calls = []

        def get_message(self, mid, *, origin_instance=None):
            self.calls.append((mid, origin_instance))
            if mid == "f" * 32:
                return {"msg_id": mid, "ns": "ns1",
                        "origin_instance": origin_instance}
            return None

        def add_event(self, *a, **k):
            return 1

    class Owner(wd.DeliveryMixin):
        pass

    owner = Owner()
    owner.public_ns = "public"
    owner.instance_id = "inst-local"
    owner.archive = ArcPending()
    owner.hub = Hub()
    owner.pool = {"public": SimpleNamespace(store=PendingStore())}
    ack_payload = {"kind": "ack", "ack_for": ["f" * 32], "from": "bob",
                   "from_ns": "ns1", "origin_instance": "inst-remote"}
    wd.DeliveryMixin._confirm(owner, "public", ["f" * 32], "delivered",
                              payload=ack_payload)
    pend = [d for ev, d in events if ev == "pending"]
    expect(pend and pend[-1].get("msg_id") == "f" * 32
           and pend[-1].get("origin_instance") == "inst-local"
           and pend[-1].get("instance_id") == "inst-local",
           f"跨实例 ack 的 pending SSE origin 应为原消息本机来源：{pend}")
    expect(all(o is not None for _m, o in owner.archive.calls),
           f"_pending 归档查询仍出现裸查：{owner.archive.calls}")
    owner.pool["public"].store.db.close()

    import webui_seat_view as _wsv
    from node_identity import local_instance_id as _lil
    _sv_args = dict(args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883),
                    _local_pid_ns=None, _residual_seat=lambda ns, sid: None,
                    archive=SimpleNamespace(get_seat=lambda *a: None,
                                            has_name_map_tables=lambda: False))
    _sv1 = _wsv.seat_view(SimpleNamespace(instance_id="inst-seatview-prio", **_sv_args), "ns1", "s1")
    _sv2 = _wsv.seat_view(SimpleNamespace(instance_id=None, **_sv_args), "ns1", "s1")
    expect(_sv1["instance_id"] == "inst-seatview-prio" and _sv1["instance_id"] != _lil()
           and _sv2["instance_id"] == _lil(),
           f"seat_view instance_id 来源优先级异常：{_sv1['instance_id']} / {_sv2['instance_id']} / local={_lil()}")
    import webui_archive as _wa
    _arc_g = _wa.Archive(env.tmp / "b64-group-sel.db", instance_id="inst-local")
    try:
        _ts1, _ts2 = "2026-01-02T03:04:05+08:00", "2026-01-02T04:05:06+08:00"
        ds.seed_group_message(_arc_g, msg_id="g" * 32, ns="nsX", room="roomY",
                              from_id="senderZ", from_ns="nsFrom", body="bodyQ",
                              reply_to="r" * 32, mentions=["nsA/alice"], mention_all=1,
                              ts=_ts1, received_at=_ts2, origin_instance="inst-origin",
                              room_key="rk-sentinel", ts_ms=1234567)
        _page = _arc_g.group_messages_page("nsX", room="roomY", origin_instance="inst-origin")
        _msgs = _page.get("messages") or []
        _want_keys = {"seq", "msg_id", "ns", "room", "from", "from_ns", "body", "reply_to",
                      "mentions", "mention_all", "ts", "received_at", "origin_instance",
                      "room_key", "ts_ms"}
        _m = _msgs[0] if len(_msgs) == 1 else {}
        expect(len(_msgs) == 1 and set(_m) == _want_keys
               and _m["msg_id"] == "g" * 32 and _m["from"] == "senderZ" and _m["from_ns"] == "nsFrom"
               and _m["body"] == "bodyQ" and _m["reply_to"] == "r" * 32
               and _m["mentions"] == ["nsA/alice"] and _m["mention_all"] is True
               and _m["ts"] == _ts1 and _m["received_at"] == _ts2
               and _m["origin_instance"] == "inst-origin" and _m["room_key"] == "rk-sentinel"
               and _m["ts_ms"] == 1234567 and isinstance(_m["seq"], int),
               f"群查询列序/映射错位：{_m}")
    finally:
        _arc_g.close()


def _check_frontend_node(env: Env) -> None:
    import os
    import shutil
    import subprocess
    node = shutil.which("node")
    expect(node, "未找到 node（b64 前端回归测试需 Node）")
    tests = [
        REPO_ROOT / "tests" / "webui" / "b64_webui_multi_instance.test.mjs",
        REPO_ROOT / "tests" / "webui" / "b64_webui_rework.test.mjs",
    ]
    for p in tests:
        expect(p.is_file(), f"缺少前端测试文件：{p}")
    merged = dict(os.environ)
    merged.update(getattr(env, "subenv", {}) or {})
    res = subprocess.run([node, "--test", *[str(p) for p in tests]],
                         cwd=str(REPO_ROOT), env=merged, capture_output=True,
                         text=True, encoding="utf-8", errors="replace", timeout=90)
    out = (res.stdout or "") + (res.stderr or "")
    expect(res.returncode == 0, f"b64 前端 node --test 失败：{out[-1600:]}")
    expect("fail 0" in out or "failing 0" in out or "pass " in out,
           f"b64 前端 node --test 输出异常：{out[-800:]}")


def case_b64_v2_webui_multi_instance(env: Env) -> None:
    _check_router_decoupling(env)
    _check_archive_and_cursor(env)
    _check_status_projection(env)
    _check_sse_and_seat_view(env)
    _check_frontend_node(env)
    print("[b64-v2-webui-multi-instance] 解耦/多实例列/游标/status 白名单/SSE/seat_view/前端回归 全绿")


run = case_b64_v2_webui_multi_instance


if __name__ == "__main__":
    _env = Env(int(__import__("os").environ.get("B64_PORT") or _free_port()),
               sys.executable)
    try:
        case_b64_v2_webui_multi_instance(_env)
        print("[b64-v2-webui-multi-instance] PASS")
    finally:
        _env.cleanup()
