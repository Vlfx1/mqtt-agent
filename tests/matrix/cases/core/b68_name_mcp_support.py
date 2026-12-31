"""批 68 `b68-v23-name-id-and-card` 的 MCP/HTTP/Card/Wake 子腿辅助模块（纯测试辅助，不注册进 CASES）。

所有断言直走真实 `do_POST`、`dispatch_cloud_tool`、`WakeHub`、`_serve_stream`、`_on_message_inner`，
禁止吞异常的假绿包装；由主格在统一 try/finally 中调用并回收资源。
"""
from __future__ import annotations

import io
import json
from collections import deque
import socket
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace, MethodType

from matrix import db_seed as ds
from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR

INST = "inst-b68mcase1"
SIX_KEYS = ("endpoints", "version", "mqtt_agent_version", "capabilities", "worktree", "agent_id")
SEAT_9 = {"name", "space", "description", "kind", "state", "heartbeat_age_s", "broadcast", "id", "space_id"}


def _now_iso(age_s=0):
    return (datetime.now(timezone.utc).astimezone() - timedelta(seconds=age_s)).isoformat(timespec="seconds")


class _Client:
    def __init__(self):
        self.sent = []

    def publish(self, topic, payload=None, qos=1, retain=False, **kw):
        val = json.loads(payload) if isinstance(payload, (str, bytes)) and payload else None
        self.sent.append((str(topic), val, bool(retain)))
        return SimpleNamespace(rc=0, is_published=lambda: True, wait_for_publish=lambda timeout=None: None)


def _mk_gw(arc, inst=INST):
    return SimpleNamespace(
        archive=arc, _client=_Client(), connected=SimpleNamespace(is_set=lambda: True),
        args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883, base=""),
        mcp_coldstart_window=3600.0, _hidden_ns=set(), _hidden_lock=threading.Lock(),
        _known_ns=set(), pool={}, last_update="now", instance_id=inst, data=None,
        wake=None, hub=SimpleNamespace(publish=lambda *a, **k: None), v2_limiter=None,
        _stop=threading.Event(), _local_pid_ns=None, _residual_seat=lambda ns, sid: False)


class _W:
    def __init__(self):
        self.buf = bytearray()

    def write(self, b):
        self.buf.extend(b)
        return len(b)

    def flush(self):
        pass


class _FrameWriter:
    def __init__(self):
        self.buf = bytearray()
        self.lock = threading.Lock()

    def write(self, b):
        with self.lock:
            self.buf.extend(b)
        return len(b)

    def flush(self):
        pass

    def text(self):
        with self.lock:
            return bytes(self.buf).decode("utf-8", errors="replace")


class _SHandler:
    def __init__(self, body=b"", method="POST", token=""):
        raw = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json",
                        "Content-Length": str(len(raw))}
        self.rfile, self.wfile = io.BytesIO(raw), io.BytesIO()
        self.command, self.close_connection, self.status = method, False, 0

    def send_response(self, code, message=None):
        self.status = int(code)

    def send_header(self, k, v):
        pass

    def end_headers(self):
        pass

    def _remote_real(self):
        return "127.0.0.1"


def _http_do(gw, path, body=None, *, auth_on=True, admin_ok=True, csrf=True):
    import webui_api as wa
    import webui_http as wh
    raw = json.dumps(body if body is not None else {}, ensure_ascii=False).encode("utf-8")
    hdrs = {"Content-Type": "application/json", "Content-Length": str(len(raw)), "Host": "127.0.0.1:51234"}
    if admin_ok and getattr(gw, "_test_admin_tok", None):
        hdrs["Authorization"] = "Bearer " + gw._test_admin_tok
    if csrf:
        hdrs.update({"Origin": "http://127.0.0.1:51234", "X-WebUI": "1"})
    gw.auth_enabled = lambda: auth_on

    class _Cap(wh.HttpBase, wa.ApiMixin):
        def __init__(self):
            self.path, self.command = path, "POST"
            self.headers, self.gw, self.rfile = dict(hdrs), gw, io.BytesIO(raw)
            self.wfile, self._body_consumed, self.close_connection = _W(), False, False
            self.client_address, self.status_code, self.sent_headers = ("127.0.0.1", 51234), None, {}

        def send_response(self, code, message=None):
            self.status_code = int(code)

        def send_header(self, k, v):
            self.sent_headers[str(k)] = str(v)

        def end_headers(self):
            pass

        def body_json(self):
            try:
                return json.loads(bytes(self.wfile.buf).decode("utf-8") or "{}")
            except ValueError:
                return {}

    h = _Cap()
    h.do_POST()
    return h.status_code or 0, h.body_json()


def _sse_blocks(raw):
    out = []
    for blk in raw.split("\n\n"):
        lines = [l for l in blk.split("\n") if l]
        evs = [l[6:].strip() for l in lines if l]
        if not evs:
            continue
        dls = [(l[5:][1:] if l[5:].startswith(" ") else l[5:]) for l in lines if l.startswith("data:")]
        try:
            d = json.loads("\n".join(dls)) if dls else None
        except ValueError:
            d = None
        out.append((evs[0], d if isinstance(d, dict) else None, blk))
    return out


def _wait(cond, label, timeout=6.0):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        v = cond()
        if v:
            return v
        time.sleep(0.02)
    raise AssertionError(f"等待超时：{label}")


def _sql1(arc, sql, args=()):
    return arc.db.execute(sql, args).fetchone()


def _ins_space(arc, sp_id, name):
    import webui_name_map as nm
    ts = _now_iso()
    ds.raw_sql(arc, "INSERT OR REPLACE INTO spaces (instance_id, space_id, name, name_ci, created_at, updated_at) VALUES (?,?,?,?,?,?)",
               (INST, sp_id, name, nm.normalize_name_ci(name), ts, ts), reason="name-map-conflict-seed")


def _ins_seat(arc, sp_id, sid, name=None, *, card_extra=None, allow=True, allow_bcast=0, st=None):
    import webui_name_map as nm
    nm_v = sid if name is None else name
    ts = _now_iso()
    card = {"name": nm_v, "description": "说明d"}
    card.update(card_extra or {})
    ds.raw_sql(arc, "INSERT OR REPLACE INTO agents (instance_id, space_id, seat_id, name, name_ci, created_at, updated_at) VALUES (?,?,?,?,?,?,?)",
               (INST, sp_id, sid, nm_v, nm.normalize_name_ci(nm_v), ts, ts), reason="name-map-conflict-seed")
    ds.raw_sql(arc, "INSERT OR REPLACE INTO seats (ns, seat_id, kind, payload, updated_at, instance_id) VALUES (?,?,?,?,?,?)",
               (sp_id, sid, "card", json.dumps(card, ensure_ascii=False), ts, INST), reason="name-map-conflict-seed")
    if allow:
        arc.mcp_agent_allow(sp_id, sid, broadcast=allow_bcast)
    if st is not None:
        ds.raw_sql(arc, "INSERT OR REPLACE INTO seats (ns, seat_id, kind, payload, updated_at, instance_id) VALUES (?,?,?,?,?,?)",
                   (sp_id, sid, "status", json.dumps(st, ensure_ascii=False), ts, INST), reason="name-map-conflict-seed")


def _collect_prompts(obj, out=None, depth=0):
    if out is None:
        out = []
    if depth > 6:
        return out
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == "prompt" and isinstance(v, str):
                out.append(v)
            elif isinstance(v, (dict, list, tuple, deque)):
                _collect_prompts(v, out, depth + 1)
    elif isinstance(obj, (list, tuple, deque)):
        for v in obj:
            _collect_prompts(v, out, depth + 1)
    return out


def _build_fx(env: Env):
    import webui_name_map as nm
    import webui_seat_view as wsv
    import webui_wake as W
    import webui_wake_hub as WH
    from webui_archive import Archive
    from webui_auth import LoginLimiter, rotate_admin_token
    from webui_delivery import DeliveryMixin
    from webui_mcp_auth import issue_machine_token
    d = Path(env.tmp) / f"b68-fx-{int(time.time() * 1000)}"
    d.mkdir(parents=True, exist_ok=True)
    arc = Archive(d / "archive.db", instance_id=INST)
    gw = _mk_gw(arc, INST)
    gw.data = d
    from webui_pool import PoolMixin
    gw.space_create = MethodType(PoolMixin.space_create, gw)
    gw._purged_ns, gw._created_ns = set(), set()
    gw.sync_observations = lambda *a, **k: None
    gw.admin_token_path = d / "admin-token"
    tok_adm, _ = rotate_admin_token(d)
    gw._test_admin_tok = tok_adm
    gw._admin_token_current = lambda: tok_adm
    gw._auth_ok = lambda h: h.get("Authorization") == f"Bearer {tok_adm}"
    gw.auth_enabled = lambda: True
    gw.trusted_proxies = ()
    gw.login_limiter = LoginLimiter()
    gw.password_mode = lambda: False
    gw._password_login_ok = lambda _h: False
    gw.auth_status = lambda: {"enabled": True, "source": "test", "has_token": True}
    gw._audit_denied_throttled = lambda *a, **k: None
    gw._audit_admin = lambda *a, **k: None
    gw._audit_manage = lambda *a, **k: None
    gw._auth_env_enabled = False
    gw.updater_sock = None
    gw._log_event = lambda *a, **k: None
    gw._seat_on = lambda ns, sid: False
    gw._settle_mcp_outbox_inbound = lambda *a: None
    gw._settle_group_reply = lambda *a: None
    gw._maybe_ack_inbox = lambda *a: None
    gw.seat_view = lambda ns, sid: wsv.seat_view(gw, ns, sid)
    gw.ns_stats = lambda ns: wsv.ns_stats(gw, ns)
    gw._split_topic = MethodType(DeliveryMixin._split_topic, gw)
    _rec, tok_m = issue_machine_token(d, "m-b68")
    hub = WH.WakeHub(gw, heartbeat=10.0, ttl=120.0, ping=0.2, instance_id=INST)
    gw.wake = hub
    gw.hub = SimpleNamespace(publish=lambda *a, **k: None)
    socks = []

    def post_wake(path, obj):
        h = _SHandler(obj, "POST", tok_m)
        W.handle_wake_post(h, gw, path)
        return h.status, json.loads(h.wfile.getvalue().decode("utf-8") or "{}")

    def open_sse(lid):
        machine = hub._leases[lid].token_machine
        code, opened = hub.open_stream(lid, machine, "")
        expect(code == 0, f"open_stream 失败：{code}")
        stream, sw = opened["stream"], _FrameWriter()
        s1, s2 = socket.socketpair()
        socks.extend([s1, s2])

        class _SH(_SHandler):
            def __init__(self):
                super().__init__(b"", "GET", tok_m)
                self.wfile, self.connection = sw, s1

        def _run():
            W._serve_stream(_SH(), hub, opened)

        t = threading.Thread(target=_run, daemon=True)
        t.start()
        _wait(lambda: "event: ready" in sw.text(), "SSE ready 帧")
        return stream, sw

    def close():
        for s in socks:
            try:
                s.close()
            except OSError:
                pass
        for meth in ("stop", "close", "shutdown"):
            fn = getattr(hub, meth, None)
            if callable(fn):
                try:
                    fn()
                    break
                except Exception:
                    pass
        arc.close()

    return SimpleNamespace(d=d, arc=arc, gw=gw, hub=hub, nm=nm, W=W, post_wake=post_wake,
                           open_sse=open_sse, close=close, DM=DeliveryMixin)


def _leg_http_mcp_card(fx) -> tuple:
    import webui_mcp_tools as wmt
    import agentc_cmds_doctor as acd
    from common_proto import card_payload, machine_id as _mid
    from webui_seat_admin import _new_card
    from federation_router import FederationConfig, build_federation_card
    arc, gw = fx.arc, fx.gw
    st, r = _http_do(gw, "/api/spaces", {"name": "中文空间A"})
    expect(200 <= st < 300, f"新建中文 Space 失败：{st} {r}")
    sp_a = _sql1(arc, "SELECT space_id FROM spaces WHERE instance_id=? AND name='中文空间A'", (INST,))[0]
    expect(sp_a.startswith("sp_") and len(sp_a) == 11, f"Space 未分配 sp_8hex：{sp_a}")
    gw._known_ns.add(sp_a)
    st, r = _http_do(gw, "/api/spaces", {"name": "原空间B"})
    expect(200 <= st < 300, f"新建 Space B 失败：{st} {r}")
    sp_b = _sql1(arc, "SELECT space_id FROM spaces WHERE name='原空间B'")[0]
    gw._known_ns.add(sp_b)
    st, r = _http_do(gw, "/api/seats", {"space_id": sp_a, "ns": sp_a, "name": "RevSSH"})
    expect(200 <= st < 300, f"新建席位失败：{st} {r}")
    sid1 = _sql1(arc, "SELECT seat_id FROM agents WHERE space_id=? AND name='RevSSH'", (sp_a,))[0]
    expect(sid1.startswith("ag_") and len(sid1) == 11, f"Seat 未分配 ag_8hex：{sid1}")
    for t in ("agents", "seats", "mcp_agents"):
        expect(_sql1(arc, f"SELECT COUNT(*) FROM {t} WHERE seat_id=?", (sid1,))[0] >= 1, f"新建席位未写 {t}")
    st, _ = _http_do(gw, "/api/seats", {"space_id": sp_b, "ns": sp_b, "name": "RevSSH"})
    expect(200 <= st < 300, f"跨 Space 同名 Agent 被误拒（D-8=A 应允许）：{st}")

    cnt0 = _sql1(arc, "SELECT COUNT(*) FROM agents")[0]
    for bad_fmt in ("a/b", "a@b", "a:b", "a.b", "a b"):
        st, _ = _http_do(gw, "/api/seats", {"space_id": sp_a, "ns": sp_a, "name": bad_fmt})
        expect(st == 400, f"非法格式 Seat 名未精确返 400：{bad_fmt!r} -> {st}")
    for bad_c in ("RevSSH", "revssh", sid1.upper()):
        st, r_c = _http_do(gw, "/api/seats", {"space_id": sp_a, "ns": sp_a, "name": bad_c})
        expect(st == 409 and (r_c.get("error") or {}).get("details", {}).get("reason") == "name_conflict",
               f"name_ci/既有 seat_id 冲突未精确返 409 name_conflict：{bad_c!r} -> {st} {r_c}")
    for bad_r in ("SELF", "webui-gateway"):
        st, _ = _http_do(gw, "/api/seats", {"space_id": sp_a, "ns": sp_a, "name": bad_r})
        expect(st == 403, f"保留 Seat 名新建未精确返 403：{bad_r!r} -> {st}")
    expect(_sql1(arc, "SELECT COUNT(*) FROM agents")[0] == cnt0, "非法新建产生 DB 写入")
    for bad_sp in ("b/c", "bad name", "Public", "PUBLIC"):
        st, _ = _http_do(gw, "/api/spaces", {"name": bad_sp})
        expect(400 <= st < 500, f"非法 Space 名未拒：{bad_sp!r} -> {st}")
    st, _ = _http_do(gw, "/api/spaces", {"name": "RevSpace"})
    expect(200 <= st < 300, "建 RevSpace 失败")
    sp_c = _sql1(arc, "SELECT space_id FROM spaces WHERE name='RevSpace'")[0]
    st, _ = _http_do(gw, "/api/spaces/rename", {"space_id": sp_c, "name": "原空间b"})
    expect(st == 409, f"Space name_ci 冲突未拒或未返 HTTP 409：{st}")

    nm0 = _sql1(arc, "SELECT name FROM spaces WHERE space_id=?", (sp_a,))[0]
    sp_snap0 = arc.db.execute("SELECT space_id, name, name_ci FROM spaces ORDER BY space_id").fetchall()
    ag_snap0 = arc.db.execute("SELECT space_id, seat_id, name, name_ci FROM agents ORDER BY space_id, seat_id").fetchall()
    for kw in (dict(auth_on=False, admin_ok=False, csrf=True), dict(auth_on=True, admin_ok=False, csrf=True),
               dict(auth_on=True, admin_ok=True, csrf=False)):
        st_sp, _ = _http_do(gw, "/api/spaces/rename", {"space_id": sp_a, "name": "不该生效名"}, **kw)
        st_se, _ = _http_do(gw, "/api/seats/rename", {"space_id": sp_a, "seat_id": sid1, "name": "不该生效席名"}, **kw)
        expect(st_sp in (401, 403) and st_se in (401, 403),
               f"Space/Seat 改名无 token/Admin/CSRF 未同拒 401/403（kw={kw}）：sp={st_sp} seat={st_se}")
        sp_now = arc.db.execute("SELECT space_id, name, name_ci FROM spaces ORDER BY space_id").fetchall()
        ag_now = arc.db.execute("SELECT space_id, seat_id, name, name_ci FROM agents ORDER BY space_id, seat_id").fetchall()
        expect(sp_now == sp_snap0 and ag_now == ag_snap0 and _sql1(arc, "SELECT name FROM spaces WHERE space_id=?", (sp_a,))[0] == nm0,
               "未授权改名导致 spaces/agents 双表发生变化")

    ev0 = _sql1(arc, "SELECT COUNT(*) FROM events")[0]
    st, r = _http_do(gw, "/api/spaces/rename", {"space_id": sp_a, "name": "空间新名Rev"})
    expect(st == 200 and _sql1(arc, "SELECT name FROM spaces WHERE space_id=?", (sp_a,))[0] == "空间新名Rev",
           f"Space 改名失败：{st} {r}")
    sp_ev = _sql1(arc, "SELECT kind, detail FROM events ORDER BY id DESC LIMIT 1")
    expect(sp_ev and sp_ev[0] == "space_rename" and "old_name" in sp_ev[1] and "new_name" in sp_ev[1],
           f"Space 改名缺审计 events：{sp_ev}")
    st, r = _http_do(gw, "/api/seats/rename", {"space_id": sp_a, "seat_id": sid1, "name": "Seat新名乙"})
    expect(st == 200, f"Seat 改名失败：{st} {r}")
    ev_kinds = [x[0] for x in arc.db.execute("SELECT kind FROM events ORDER BY id DESC LIMIT 3").fetchall()]
    expect("seat_rename" in ev_kinds and _sql1(arc, "SELECT COUNT(*) FROM events")[0] > ev0, "Seat 审计 kind 未落")
    expect(_sql1(arc, "SELECT space_id, seat_id, name FROM agents WHERE seat_id=?", (sid1,)) == (sp_a, sid1, "Seat新名乙"),
           "改名改了不可变 id 或未保留中文/大小写")
    for target in ("webui-gateway", "WebUI-Gateway"):
        st, _ = _http_do(gw, "/api/seats/rename", {"space_id": sp_a, "seat_id": sid1, "name": target})
        expect(st in (400, 409, 422, 403), f"保留名/撞名改名未拒：{target} -> {st}")
    st, _ = _http_do(gw, "/api/spaces/rename", {"space_id": sp_a, "name": "public"})
    expect(st in (400, 403, 409, 422), f"改名 public 未拒：{st}")
    expect(_sql1(arc, "SELECT name FROM spaces WHERE space_id=?", (sp_a,))[0] == "空间新名Rev", "失败改名污染 DB")

    # 并发 TOCTOU：两不同 seat 并发改同 name_ci（不同大小写）→ 恰 1×200 + 1×409、绝无 500
    _ins_seat(arc, sp_a, "ag_aaaaaaaa", "并发源甲")
    _ins_seat(arc, sp_a, "ag_bbbbbbbb", "并发源乙")
    barrier, res = threading.Barrier(2), []

    def _thr(sid_v, nm_v):
        barrier.wait(timeout=5)
        res.append(_http_do(gw, "/api/seats/rename", {"space_id": sp_a, "seat_id": sid_v, "name": nm_v}))

    t1 = threading.Thread(target=_thr, args=("ag_aaaaaaaa", "ConcurrentX"))
    t2 = threading.Thread(target=_thr, args=("ag_bbbbbbbb", "concurrentx"))
    t1.start(); t2.start(); t1.join(10); t2.join(10)
    expect(sorted(x[0] for x in res) == [200, 409], f"并发同 name_ci 双写未恰 200/409（不得 500）：{res}")
    expect(_sql1(arc, "SELECT COUNT(*) FROM agents WHERE space_id=? AND name_ci='concurrentx'", (sp_a,))[0] == 1,
           "并发后 name_ci 唯一性破坏")

    cur_aa = _sql1(arc, "SELECT name FROM agents WHERE seat_id='ag_aaaaaaaa'")[0]
    st, r = _http_do(gw, f"/api/seats/ag_aaaaaaaa/edit?ns={sp_a}", {"name": "Seat新名乙"})
    expect(st == 409 and _sql1(arc, "SELECT name FROM agents WHERE seat_id='ag_aaaaaaaa'")[0] == cur_aa,
           f"/edit 绕过 name_ci 判重：{st} {r}")
    st, r = _http_do(gw, f"/api/seats/ag_bbbbbbbb/edit?ns={sp_a}", {"name": "Edit新名保留大小写X"})
    expect(200 <= st < 300 and _sql1(arc, "SELECT name FROM agents WHERE seat_id='ag_bbbbbbbb'")[0] == "Edit新名保留大小写X",
           f"/edit 合法改名未生效：{st} {r}")
    ec = _sql1(arc, "SELECT payload FROM seats WHERE ns=? AND seat_id='ag_bbbbbbbb' AND kind='card'", (sp_a,))
    expect(not (set(json.loads(ec[0])) & set(SIX_KEYS)), "编辑后落库 card 残留已删 6 键")

    # Card 6 键物理清除与联邦独立出口 / 旧卡读回
    pcard = card_payload(SimpleNamespace(agent_id="s1", namespace="n1", agent_name="S1", worktree="wt",
                                         capabilities=["c"], description="d", broadcast=False, mode="pull"))
    expect(not (set(pcard) & set(SIX_KEYS)), f"card_payload 残留 6 键：{set(pcard) & set(SIX_KEYS)}")
    nc = _new_card("n1", "ag_9", {"name": "X", "worktree": "wt", "capabilities": ["c"]})
    expect(not (set(nc) & set(SIX_KEYS)), "_new_card 残留 6 键")
    fc = build_federation_card({"name": "x"}, FederationConfig(instance_id="inst-fed00000001"))
    expect(isinstance(fc.get("endpoints"), dict) and "instance" in fc["endpoints"], "联邦出口 build_federation_card 被破坏")
    _ins_seat(arc, sp_a, "ag_oldcard6k", "旧六键卡席", card_extra={"worktree": "old-wt", "capabilities": ["x"],
              "version": "3", "mqtt_agent_version": "1.9.0", "endpoints": {"inbox": "t"}, "agent_id": "ag_oldcard6k"})
    qs0, e_qs0 = wmt.dispatch_cloud_tool(gw, {}, "bus_query", {"agent": "空间新名Rev/Seat新名乙", "scope": "seats"})
    expect(not e_qs0, f"读含旧 6 键历史卡报错：{qs0}")

    # 正对照先行：非隐藏未知 card 补登且初始 name == seat_id（绝不取 card.name），证明入站链路真实生效、后续“不复活”非管道断开假绿
    from v2_addressing import build_v2_business_topic
    tp_n = build_v2_business_topic(INST, sp_a, "agents", "ag_unknown777", "card")
    raw_n = json.dumps({"name": "历史卡自称名勿取"}, ensure_ascii=False).encode("utf-8")
    fx.DM._on_message_inner(gw, gw._client, None, SimpleNamespace(topic=tp_n, payload=raw_n))
    r_unk = _sql1(arc, "SELECT name FROM agents WHERE space_id=? AND seat_id='ag_unknown777'", (sp_a,))
    expect(r_unk is not None and r_unk[0] == "ag_unknown777",
           f"正对照失败：非隐藏未知 card 未按 name=seat_id 补登（入站管道或补登异常）：{r_unk}")
    # 未知/旧 retained card 回放不覆盖映射表 name、不复活隐藏空间
    _ins_space(arc, "sp_hidden0001", "隐藏空间原名")
    (fx.d / "hidden-ns.json").write_bytes(json.dumps(["sp_hidden0001"]).encode("utf-8"))
    gw._hidden_ns.add("sp_hidden0001")
    for sp_t, sid_t, old_nm in ((sp_a, sid1, "Seat新名乙"), ("sp_hidden0001", "ag_hid000001", "旧隐藏名")):
        raw_card = json.dumps({"name": old_nm, "worktree": "retained-wt", "capabilities": ["c"], "version": "1",
                               "mqtt_agent_version": "1.0.0", "endpoints": {"inbox": "x"}}).encode("utf-8")
        tp = build_v2_business_topic(INST, sp_t, "agents", sid_t, "card")
        fx.DM._on_message_inner(gw, gw._client, None, SimpleNamespace(topic=tp, payload=raw_card))
    expect(_sql1(arc, "SELECT name FROM agents WHERE seat_id=?", (sid1,))[0] == "Seat新名乙", "retained 旧卡倒灌覆盖了映射表 name")
    hr = arc.db.execute("SELECT name FROM agents WHERE seat_id='ag_hid000001'").fetchone()
    expect(hr is None or hr[0] != "旧隐藏名", f"隐藏空间 retained 卡覆盖了真源名：{hr}")
    hid_file = json.loads((fx.d / "hidden-ns.json").read_bytes().decode("utf-8"))
    hid_items = hid_file if isinstance(hid_file, list) else list(hid_file.keys())
    expect("sp_hidden0001" in hid_items or "sp_hidden0001" in gw._hidden_ns, "隐藏 space 被 retained 卡复活取消隐藏")
    # 已 purge 空间映射行已删：retained card 重放不得复活 spaces/agents 映射行（V-1-4/req:64 hidden/purged 守卫）
    gw._purged_ns.add("sp_purged0001"); gw._hidden_ns.add("sp_purged0001")
    (fx.d / "purged-ns.json").write_bytes(json.dumps(["sp_purged0001"]).encode("utf-8"))
    raw_p = json.dumps({"name": "勿复活卡名"}, ensure_ascii=False).encode("utf-8")
    tp_p = build_v2_business_topic(INST, "sp_purged0001", "agents", "ag_purged001", "card")
    fx.DM._on_message_inner(gw, gw._client, None, SimpleNamespace(topic=tp_p, payload=raw_p))
    n_sp_p = _sql1(arc, "SELECT COUNT(*) FROM spaces WHERE space_id='sp_purged0001'")[0]
    n_ag_p = _sql1(arc, "SELECT COUNT(*) FROM agents WHERE space_id='sp_purged0001'")[0]
    expect(n_sp_p == 0 and n_ag_p == 0, f"purged space 被旧 retained 复活映射行：spaces={n_sp_p} agents={n_ag_p}")

    # 含 '.'/大写存量对象可经 MCP 寻址
    _ins_space(arc, "DailyWork", "DailyWork")
    gw._known_ns.add("DailyWork")
    _ins_seat(arc, "DailyWork", "ds-v4.1flash", None)
    p_dot, e_dot = wmt.dispatch_cloud_tool(gw, {}, "bus_brief", {"agent": "DailyWork/ds-v4.1flash"})
    expect(not e_dot and p_dot.get("ok") is True and p_dot["self"]["name"] == "ds-v4.1flash", f"含 '.' 存量 name 不可寻址：{p_dot}")
    # 小写 ns + 大写 seat_id 组合亦须四工具/收发可用（P1-B topic 后缀大小写防漏）
    _ins_space(arc, "nslowb68", "nslowb68"); gw._known_ns.add("nslowb68")
    _ins_seat(arc, "nslowb68", "UpSeatB68", None)
    p_up, e_up = wmt.dispatch_cloud_tool(gw, {}, "bus_brief", {"agent": "nslowb68/UpSeatB68"})
    expect(not e_up and p_up.get("self", {}).get("name") == "UpSeatB68", f"小写ns+大写seat brief 失败：{p_up}")
    s_up, e_us = wmt.dispatch_cloud_tool(gw, {}, "bus_send", {"agent": "nslowb68/UpSeatB68", "to": ["nslowb68/UpSeatB68"], "body": "up seat hi"})
    expect(not e_us and s_up.get("ok") is True and s_up.get("results", [{}])[0].get("ok") is True,
           f"小写ns+大写seat bus_send 失败：{s_up}")
    # 大写存量四工具覆盖（bus_brief/bus_send/bus_query/bus_doctor）
    b_up, eb_up = wmt.dispatch_cloud_tool(gw, {}, "bus_send", {"agent": "DailyWork/ds-v4.1flash", "to": ["DailyWork/ds-v4.1flash"], "body": "dot ok"})
    q_up, eq_up = wmt.dispatch_cloud_tool(gw, {}, "bus_query", {"agent": "DailyWork/ds-v4.1flash", "scope": "seats"})
    d_up, ed_up = wmt.dispatch_cloud_tool(gw, {}, "bus_doctor", {"agent": "DailyWork/ds-v4.1flash"})
    expect(not eb_up and b_up.get("ok") is True and not eq_up and q_up.get("ok") is True and not ed_up and d_up.get("ok") is True,
           f"DailyWork 含 '.' 存量四工具覆盖不全：send={b_up} query={q_up} doctor={d_up}")

    # MCP name_ci 入口 + self/peers 极简键 + peers[i].name 回传 bus_send + 改名后旧名 not_found/历史保留/出口翻译
    _ins_seat(arc, sp_a, "ag_12340000", "RevCaseSeat")
    sp_a_name = "空间新名Rev"
    pb_ci, eb_ci = wmt.dispatch_cloud_tool(gw, {}, "bus_brief", {"agent": f"{sp_a_name}/revcaseseat"})
    expect(not eb_ci and pb_ci["self"] == {"name": "RevCaseSeat", "space": sp_a_name} and "instance_id" not in pb_ci["self"],
           f"name_ci 不敏感入口/self 2 键规范大小写不符：{pb_ci.get('self') if pb_ci else pb_ci}")
    peers = pb_ci.get("peers") or []
    expect(peers and all(set(p) == {"name", "state", "heartbeat_age_s"} for p in peers), f"peers 非精确 3 键：{peers[:2]}")
    target_p = next(p for p in peers if p["name"] == "Seat新名乙")
    s_b, e_s = wmt.dispatch_cloud_tool(gw, {}, "bus_send", {"agent": f"{sp_a_name}/revcaseseat", "to": [target_p["name"]], "body": "用peers名回发-1"})
    expect(not e_s and s_b.get("results") and s_b["results"][0]["ok"] is True, f"peers[i].name 回传 bus_send 未送达：{s_b}")
    t0_info = s_b["results"][0]["to"]
    expect(t0_info.get("ns") == sp_a_name and t0_info.get("seat") == "Seat新名乙" and sid1 not in json.dumps(t0_info, ensure_ascii=False),
           f"results[].to 未翻译最新 name：{t0_info}")
    # SELF 大写别名支持
    s_self, e_self = wmt.dispatch_cloud_tool(gw, {}, "bus_send", {"agent": f"{sp_a_name}/revcaseseat", "to": ["SELF"], "body": "self大写别名"})
    expect(not e_self and s_self.get("results") and s_self["results"][0]["ok"] is True, f"to SELF 大写别名未支持：{s_self}")
    # webui-gateway 作 agent 仍 forbidden（即便存在同名映射也不放行）
    _ins_space(arc, "public", "public")
    _ins_seat(arc, "public", "webui-gateway", None)
    pg, eg = wmt.dispatch_cloud_tool(gw, {}, "bus_brief", {"agent": "public/webui-gateway"})
    expect(eg and (pg.get("error") or {}).get("code") == "forbidden", f"webui-gateway 作 agent 未拒 forbidden：{pg}")

    st, _ = _http_do(gw, "/api/seats/rename", {"space_id": sp_a, "seat_id": sid1, "name": "目标新中文名Y"})
    expect(st == 200, f"二次改名目标席失败：{st}")
    old_s, old_e = wmt.dispatch_cloud_tool(gw, {}, "bus_send", {"agent": f"{sp_a_name}/revcaseseat", "to": ["Seat新名乙"], "body": "旧名发"})
    expect(old_e and (old_s.get("error") or {}).get("code") == "not_found", f"旧名未返 not_found：{old_s}")
    hint = (old_s.get("error") or {}).get("hint") or ""
    expect("bus_brief" in hint or "bus_query" in hint, f"旧名 hint 缺自愈指引：{hint}")
    old_b, old_be = wmt.dispatch_cloud_tool(gw, {}, "bus_brief", {"agent": f"{sp_a_name}/Seat新名乙"})
    expect(old_be and (old_b.get("error") or {}).get("code") == "not_found", f"旧名 bus_brief 未拒：{old_b}")
    s_new, e_new = wmt.dispatch_cloud_tool(gw, {}, "bus_send", {"agent": f"{sp_a_name}/revcaseseat", "to": [f"{sp_a_name}/目标新中文名Y"], "body": "新名发-2"})
    expect(not e_new and s_new["results"][0]["ok"] is True, f"新名 bus_send 失败：{s_new}")
    qm, _ = wmt.dispatch_cloud_tool(gw, {}, "bus_query", {"agent": f"{sp_a_name}/目标新中文名Y", "scope": "messages", "include_read": True})
    m_items = qm.get("items") or []
    bodies = [it.get("body") for it in m_items]
    expect("用peers名回发-1" in bodies and "新名发-2" in bodies, f"新名未查到改名前历史消息：{bodies}")
    expect(m_items and all(it.get("sender") == "RevCaseSeat" and it.get("from_ns") == sp_a_name
           and not str(it.get("sender") or "").startswith(("sp_", "ag_"))
           and not str(it.get("from_ns") or "").startswith(("sp_", "ag_")) for it in m_items),
           f"messages sender/from_ns 未翻最新 name 或泄 sp_/ag_：{m_items[:2]}")
    qb, _ = wmt.dispatch_cloud_tool(gw, {}, "bus_brief", {"agent": f"{sp_a_name}/目标新中文名Y", "limit": 10})
    un_items = (qb.get("unread") or {}).get("items") or []
    raw_u = json.dumps(un_items, ensure_ascii=False)
    expect(un_items and all(it.get("sender") == "RevCaseSeat"
           and not str(it.get("from_ns") or "").startswith(("sp_", "ag_")) for it in un_items)
           and "sp_" not in raw_u and "ag_" not in raw_u and sp_a not in raw_u and sid1 not in raw_u,
           f"unread sender 未翻最新 name 或 from_ns/items 泄 sp_/ag_ 短码：{un_items}")
    qo, _ = wmt.dispatch_cloud_tool(gw, {}, "bus_query", {"agent": f"{sp_a_name}/revcaseseat", "scope": "outbox"})
    recips = [str(it.get("recipient") or "") for it in (qo.get("items") or [])]
    expect(any("目标新中文名Y" in rc and sid1 not in rc for rc in recips), f"outbox.recipient 未翻成新 name：{recips[:3]}")
    # 发一条改名席（目标新中文名Y）自己的群消息：group.items[].sender 必须精确为最新 name
    g_body = "改名席自发群消息-标记G2"
    s_gnew, e_gnew = wmt.dispatch_cloud_tool(gw, {}, "bus_send", {"agent": f"{sp_a_name}/目标新中文名Y", "room": "default", "body": g_body})
    expect(not e_gnew and s_gnew.get("ok") is True, f"改名席发群消息失败：{s_gnew}")
    qg, _ = wmt.dispatch_cloud_tool(gw, {}, "bus_query", {"agent": f"{sp_a_name}/目标新中文名Y", "scope": "group"})
    g_hits = [it for it in (qg.get("items") or []) if it.get("body") == g_body]
    expect(g_hits and all(it.get("sender") == "目标新中文名Y" and not str(it.get("sender") or "").startswith(("sp_", "ag_")) for it in g_hits),
           f"group.items[].sender 未精确等于改名席最新 name：{g_hits or (qg.get('items') or [])[-2:]}")
    # 远端 origin_instance（inst-b:...）与本地映射同名：出口保持远端原串绝不误翻本地名；同键本地对照必须翻译（防恒等假绿）
    import webui_mcp_helpers as mhl
    rem_in = [{"sender": "ag_12340000", "from_ns": sp_a, "body": "远端同名串"}, {"sender": "ag_12340000", "from_ns": sp_a, "body": "远端同名群"}]
    t_rm = mhl.translate_query_messages(gw, sp_a, [dict(rem_in[0], origin_instance="inst-b:peer1")])[0]
    t_rg = mhl.translate_query_group(gw, sp_a, [dict(rem_in[1], origin_instance="inst-b:peer1")])[0]
    loc_m = mhl.translate_query_messages(gw, sp_a, [dict(rem_in[0])])[0]
    expect(t_rm["sender"] == "ag_12340000" and t_rm["from_ns"] == sp_a
           and t_rg["sender"] == "ag_12340000" and t_rg["from_ns"] == sp_a,
           f"远端 inst-b: 记录被本地映射误翻：msg={t_rm} grp={t_rg}")
    expect(loc_m["sender"] == "RevCaseSeat" and loc_m["from_ns"] == sp_a_name,
           f"本地同名映射对照未被翻译（远端断言可能恒等假绿）：{loc_m}")

    # 三态真值表定点全绿
    st_ok = {"status": "online", "timestamp": _now_iso(10), "heartbeat_seconds": 300, "machine": "m-other"}
    st_stale = {"status": "online", "timestamp": _now_iso(1800), "heartbeat_seconds": 300, "machine": "m-other"}
    st_miss = {"status": "online", "machine": "m-other"}
    st_leg = {"status": "online", "timestamp": _now_iso(36000), "machine": "m-other"}
    st_off = {"status": "offline", "timestamp": _now_iso(10), "heartbeat_seconds": 300}
    st_dead = {"status": "dead", "timestamp": _now_iso(10), "heartbeat_seconds": 300}
    st_ghost = {"status": "online", "timestamp": _now_iso(1800), "heartbeat_seconds": 300, "machine": _mid(), "holder": "99999999-dead"}
    cases_s = [("三态新鲜席", st_ok, "online"), ("三态陈旧席", st_stale, "stale"), ("三态缺时戳席", st_miss, "stale"),
               ("三态legacy席", st_leg, "stale"), ("三态离线席", st_off, "offline"), ("三态死席", st_dead, "offline"),
               ("三态无状态席", None, "offline"), ("三态ghost席", st_ghost, "offline")]
    names_expect = {}
    for idx, (nm_t, st_t, want_t) in enumerate(cases_s):
        sid_t = f"ag_tri{idx:05d}"
        extra = {"machine": st_t.get("machine")} if st_t else {}
        if "ghost" in nm_t:
            extra = {"machine": _mid(), "connection_mode": "local"}
        _ins_seat(arc, sp_a, sid_t, nm_t, card_extra=extra, st=st_t)
        names_expect[nm_t] = want_t
    pb_t, e_t = wmt.dispatch_cloud_tool(gw, {}, "bus_brief", {"agent": f"{sp_a_name}/revcaseseat", "limit": 0})
    pmap = {p["name"]: p for p in pb_t["peers"]}
    for k, wv in names_expect.items():
        got_p = pmap.get(k)
        expect(got_p is not None and got_p["state"] == wv and set(got_p) == {"name", "state", "heartbeat_age_s"},
               f"三态映射错 {k}：期望 {wv}，实得 {got_p}")
    expect({"online", "stale", "offline"} <= {p["state"] for p in pb_t["peers"]}, "三态真值夹具未覆盖三值")

    # bus_query(seats) 9 键 + broadcast 优先级 + bus_doctor 判活
    _ins_seat(arc, sp_a, "ag_bcast0001", "广播测试席", card_extra={"space_attrs": {"broadcast": True}}, allow=True, allow_bcast=0)
    _ins_seat(arc, sp_a, "ag_bcast0002", "广播回落席", card_extra={"space_attrs": {"broadcast": True}}, allow=False)
    qs, e_qs = wmt.dispatch_cloud_tool(gw, {}, "bus_query", {"agent": f"{sp_a_name}/revcaseseat", "scope": "seats"})
    expect(not e_qs and qs["items"], f"bus_query(seats) 失败：{qs}")
    for it in qs["items"]:
        expect(set(it) == SEAT_9 and type(it["broadcast"]) is bool, f"seats 非精确 9 键/broadcast 非纯布尔：{it}")
    bmap = {it["name"]: it["broadcast"] for it in qs["items"]}
    expect(bmap.get("广播测试席") is False and bmap.get("广播回落席") is True, f"broadcast 优先级口径错：{bmap}")

    ds.raw_sql(arc, "UPDATE seats SET payload=? WHERE ns=? AND seat_id='ag_12340000' AND kind='status'",
               (json.dumps(st_ok), sp_a), reason="status-payload-fixture")
    pd, e_d = wmt.dispatch_cloud_tool(gw, {}, "bus_doctor", {"agent": f"{sp_a_name}/revcaseseat"})
    si = (pd or {}).get("seat") or {}
    expect(not e_d and "liveness" in si and si.get("space_id") == sp_a and si.get("seat_id") == "ag_12340000",
           f"bus_doctor 缺 liveness/space_id/seat_id：{si}")
    # 活跃在线席（timestamp 新鲜 + heartbeat_seconds）经真 bus_doctor 输出给 _seat_liveness 判 PASS
    _ins_seat(arc, sp_a, "ag_live00001", "体检在线席", st=st_ok)
    pd2, e_d2 = wmt.dispatch_cloud_tool(gw, {}, "bus_doctor", {"agent": f"{sp_a_name}/体检在线席"})
    st_d, detail_d = acd._seat_liveness(pd2, sp_a_name, "体检在线席")
    expect(st_d == acd.PASS, f"agentc bus doctor 判活误 FAIL：{st_d} {detail_d} payload={pd2}")
    return fx, sp_a, sp_a_name


def _leg_wake_renamed_offline_mention(fx, sp_a, sp_a_name) -> None:
    import webui_mcp_tools as wmt
    from common_proto import extract_mentions
    arc, gw, hub = fx.arc, fx.gw, fx.hub
    sid_w = "ag_77770001"
    _ins_seat(arc, sp_a, sid_w, "改名前原名A")
    # 中文名 seats 入参建租 + 返回 5 键 {id,ns,seat_name,space_name,state}
    st, o = fx.post_wake("/mcp/wake/lease", {"v": 1, "seats": [f"改名前原名A@{sp_a_name}"], "machine": "m-b68"})
    expect(st == 200 and o.get("ok") is True and o.get("seats"), f"按中文 name 建租失败：{st} {o}")
    it0 = o["seats"][0]
    expect(set(it0) == {"id", "ns", "seat_name", "space_name", "state"} and it0["id"] == sid_w and it0["ns"] == sp_a
           and it0["seat_name"] == "改名前原名A" and it0["space_name"] == sp_a_name, f"lease 四元组+state 契约不符：{it0}")
    # <space_name>/<seat_name> 斜杠入参亦认
    st_sl, _ = fx.post_wake("/mcp/wake/lease", {"v": 1, "seats": [f"{sp_a_name}/改名前原名A"], "machine": "m-b68"})
    expect(st_sl in (200, 409), f"lease 不认 <space_name>/<seat_name> 入参：{st_sl}")
    lid = o["lease_id"]
    stream, sw = fx.open_sse(lid)
    r_items = [it for it in (_sse_blocks(sw.text())) if it[0] == "ready" and it[1]]
    expect(bool(r_items), f"SSE 未收到非空 ready 帧：{_sse_blocks(sw.text())}")
    r_seats = (r_items[-1][1] or {}).get("seats") or []
    expect(isinstance(r_seats, list) and len(r_seats) >= 1, f"ready 帧 seats 为空：{r_items[-1]}")
    expect(all(isinstance(x, dict) and set(x) == {"id", "ns", "seat_name", "space_name", "state"}
               and x.get("seat_name") == "改名前原名A" for x in r_seats),
           f"ready 帧 seats 非精确 5 键或 seat_name 未精确匹配：{r_seats}")

    seq0, cur0 = hub._seq, stream.cursor
    st, r = _http_do(gw, "/api/seats/rename", {"space_id": sp_a, "seat_id": sid_w, "name": "改名后新名B"})
    expect(st == 200, f"SSE 活跃时改名失败：{st} {r}")
    # 续租（线上无独立 /mcp/wake/renew 路由，续租走 /mcp/wake/lease 带同 lease_id）：响应 seats 精确 5 键且最新 seat_name
    st_rn, r_rn = fx.post_wake("/mcp/wake/lease", {"v": 1, "lease_id": lid,
                                                  "seats": [f"改名后新名B@{sp_a_name}"], "machine": "m-b68"})
    rn_seats = r_rn.get("seats") or []
    expect(st_rn == 200 and r_rn.get("ok") is True and rn_seats
           and all(isinstance(x, dict) and set(x) == {"id", "ns", "seat_name", "space_name", "state"}
                   and x.get("seat_name") == "改名后新名B" for x in rn_seats),
           f"续租响应 seats 非精确 5 键或未同步最新 seat_name：{st_rn} {r_rn}")
    _wait(lambda: any(ev == "renamed" and (d or {}).get("seat_id") == sid_w for ev, d, _ in _sse_blocks(sw.text())),
          "cursorless event: renamed 帧到达", timeout=8.0)
    rns = [(d, raw) for ev, d, raw in _sse_blocks(sw.text()) if ev == "renamed" and (d or {}).get("seat_id") == sid_w]
    d_rn, raw_rn = rns[-1]
    lines_rn = [l for l in raw_rn.split("\n") if l.strip()]
    expect(not any(l.startswith("id:") for l in lines_rn), f"renamed 原始块含 id: 行：{raw_rn!r}")
    expect("event_id" not in raw_rn and "kind" not in raw_rn, f"renamed 原始块含 event_id/kind：{raw_rn!r}")
    expect(set(d_rn) == {"space_id", "space_name", "seat_id", "seat_name"} and d_rn["space_name"] == sp_a_name
           and d_rn["seat_name"] == "改名后新名B" and d_rn["space_id"] == sp_a and d_rn["seat_id"] == sid_w,
           f"renamed payload 键集/值错：{d_rn}")
    expect(stream.cursor == cur0 and hub._seq == seq0, f"renamed 污染游标/_seq：cursor {cur0}->{stream.cursor} seq {seq0}->{hub._seq}")
    expect(not any(ev == "lease_lost" for ev, _d, _r in _sse_blocks(sw.text())) and not getattr(stream, "closed", False),
           "renamed 后流断开或收到 lease_lost")

    # 改名后新私信 SSE message 保留不可变 ns/seat 路由键并附最新 name；指针 prompt 用最新 name 无 ag_ 短码
    import uuid
    mid = uuid.uuid4().hex
    body_long = "长" * 29000
    sid_snd = "ag_77710002"
    _ins_seat(arc, sp_a, sid_snd, "发件人新名E")
    arc.add_message({"id": mid, "from": sid_snd, "from_ns": sp_a, "to": sid_w, "body": body_long,
                     "kind": "notice", "ts": _now_iso()}, ns=sp_a, topic="t", direction="inbox")
    hub.on_inbox_message(sp_a, sid_w, {"id": mid, "ts": _now_iso(), "from": sid_snd, "from_ns": sp_a,
                                       "to": sid_w, "body": body_long, "wake": True}, None, True)
    _wait(lambda: any(ev == "message" and mid in json.dumps(d or {}, ensure_ascii=False) for ev, d, _ in _sse_blocks(sw.text())),
          "改名后 message SSE 帧到达", timeout=6.0)
    msg_d = [d for ev, d, _ in _sse_blocks(sw.text()) if ev == "message" and mid in json.dumps(d or {}, ensure_ascii=False)][-1]
    expect(msg_d.get("ns") == sp_a and msg_d.get("seat") == sid_w, f"message 帧不可变路由键被改：{msg_d.get('ns')}/{msg_d.get('seat')}")
    expect(msg_d.get("space_name") == sp_a_name and msg_d.get("seat_name") == "改名后新名B",
           f"message 帧未附最新 space_name/seat_name：{ {k: msg_d.get(k) for k in ('space_name', 'seat_name')} }")
    prompts = _collect_prompts(getattr(hub, "_buffers", {}))
    ptrs = [p for p in prompts if mid in p]
    expect(ptrs and all(f'agent="{sp_a_name}/改名后新名B"' in p and sid_w not in p
                        and "改名前原名A" not in p for p in ptrs),
           f"指针 prompt 未按最新 name 渲染或含短码/旧名：{ptrs[:1] or prompts[-2:]}")

    # 断流/SSE 重连窗口改名：另一席建租但未开 SSE（模拟错过瞬态 renamed），改名后用暗存 id + 原 lease_id 重租拿最新名
    sid_off = "ag_88880002"
    _ins_seat(arc, sp_a, sid_off, "离线原名C")
    st2, o2 = fx.post_wake("/mcp/wake/lease", {"v": 1, "seats": [f"{sid_off}@{sp_a}"], "machine": "m-b68-off"})
    expect(st2 == 200 and o2.get("ok") is True, f"暗存 id@space_id 建租失败：{st2} {o2}")
    st3, _ = _http_do(gw, "/api/seats/rename", {"space_id": sp_a, "seat_id": sid_off, "name": "离线改后新名D"})
    expect(st3 == 200, "离线窗口改名失败")
    st4, o4 = fx.post_wake("/mcp/wake/lease", {"v": 1, "lease_id": o2["lease_id"],
                                              "seats": [f"{sid_off}@{sp_a}"], "machine": "m-b68-off"})
    expect(st4 == 200 and o4.get("ok") is True, f"离线改名后凭暗存 id 重租失败：{st4} {o4}")
    it4 = next((x for x in o4.get("seats", []) if x.get("id") == sid_off), None)
    expect(it4 and it4.get("seat_name") == "离线改后新名D" and it4.get("space_name") == sp_a_name
           and it4.get("ns") == sp_a and set(it4) == {"id", "ns", "seat_name", "space_name", "state"},
           f"重租未同步最新名称四元组：{it4}")

    # 群 @新中文名 离线提及（对无租约目标席落 wake_offline_mentions）与 @all_ 护栏
    sid_at = "ag_99990003"
    _ins_seat(arc, sp_a, sid_at, "中文群提及席")
    ms_at, m_all_at, _ = extract_mentions("请大家注意 @中文群提及席 查看新消息")
    expect(m_all_at is False and ms_at, f"extract_mentions 未支持中文 @name：{ms_at} {m_all_at}")
    n_off0 = arc.db.execute("SELECT COUNT(*) FROM wake_offline_mentions WHERE ns=? AND seat_id=?", (sp_a, sid_at)).fetchone()[0]
    gmid = uuid.uuid4().hex
    arc.add_group_message({"id": gmid, "from": "ag_12340000", "from_ns": sp_a, "body": "@中文群提及席 来看",
                           "mentions": ms_at, "mention_all": False, "ts": _now_iso()}, ns=sp_a, room="default")
    hub.on_group_message(sp_a, "default", {"id": gmid, "from": "ag_12340000", "from_ns": sp_a, "body": "@中文群提及席 来看",
                                           "mentions": ms_at, "mention_all": False, "ts": _now_iso(),
                                           "room": "default"}, {"msg_id": gmid, "id": gmid, "room": "default", "body": "@中文群提及席 来看",
                                           "mentions": ms_at, "mention_all": False, "from_id": "ag_12340000", "from": "ag_12340000", "ts": _now_iso()})
    n_off1 = arc.db.execute("SELECT COUNT(*) FROM wake_offline_mentions WHERE ns=? AND seat_id=?", (sp_a, sid_at)).fetchone()[0]
    expect(n_off1 > n_off0, f"群 @中文新名 未给不可变 seat_id 落离线提及：before={n_off0} after={n_off1}")
    ms2, m_all2, _ = extract_mentions("@all_ 只是普通提及不是全员")
    expect(m_all2 is False and "all" not in ms2, f"@all_ 被升级成全员提及：{ms2} {m_all2}")


def run_mcp_and_wake_legs(env: Env) -> None:
    fx = _build_fx(env)
    try:
        _fx, sp_a, sp_a_name = _leg_http_mcp_card(fx)
        _leg_wake_renamed_offline_mention(fx, sp_a, sp_a_name)
    finally:
        fx.close()
