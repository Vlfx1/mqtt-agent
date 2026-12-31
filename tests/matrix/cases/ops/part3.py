"""ops 领域 case 第 3 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import time
import uuid
from matrix.core import expect, skip
from matrix.env import SeedMqtt
from matrix.fixtures import spawn_receiver
from matrix.paths import APP_DIR, HERE
from matrix.support_b9 import _b9_card, _b9_login, _b9_mark_broadcast, _b9_spawn, _b9_status, _b9_wait_pull, _b9_wait_seat
from matrix.webui_support import _a6b_json, _sweep_env_webui, _webui_ready


def case_b9_presence_isolation(env: Env) -> None:
    """G1-G4/G6：身份分离 presence 回归（fake-cloud 持有者）。

    断言：pool 仅 public/webui-gateway；网关重启（SIGTERM/进程重建）与 SIGKILL
    （Will）均不改写 human-user card/status（字节级不变）；Will 只在
    webui-gateway status 发 offline；client_id 前缀域=webui-gateway-。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    # G1 纯单测（合流前也可跑）：Gateway 宣告面只发 webui-gateway，永不触 human-user
    import argparse as _ap
    import webui_server as _w
    from common_config import Config as _Cfg
    from common_store import Store as _St
    g1_args = _ap.Namespace(
        data=str(env.tmp / "b9-g1-data"), updater_sock="",
        broker_host="127.0.0.1", broker_port=env.port, scan_settle=0.1,
        public_ns="public", trusted_proxy="127.0.0.1")
    g1 = _w.Gateway(g1_args)
    g1_cfg = _Cfg()
    g1_cfg.namespace = "public"
    g1_cfg.agent_id = "webui-gateway"
    g1_cfg.broadcast = True
    g1_store = _St(env.tmp / "b9-g1-data" / "g1.db")

    class _FakeClient:
        def __init__(self):
            self.topics = []

        def publish(self, topic, payload, **kw):
            self.topics.append(topic)

            class _Info:
                def wait_for_publish(self, **k):
                    return None
            return _Info()

    g1.pool = {"public": _w.PoolMember("public", g1_cfg, g1_store)}
    g1._client = _FakeClient()
    g1._announce_member("public")
    expect(not any("human-user" in t for t in g1._client.topics),
           f"B9 G1 网关宣告触达 human-user topic：{g1._client.topics}")
    expect(any(t.endswith("webui-gateway/card") for t in g1._client.topics)
           and any(t.endswith("webui-gateway/status") for t in g1._client.topics),
           f"B9 G1 网关 card/status 未宣告：{g1._client.topics}")
    g1_store.db.close()   # 释放 g1.db 句柄，防 cleanup 六件文件锁（serial 路径）
    g1.archive.db.close() # 释放 g1 归档库句柄（archive.db 三件）
    # 批23 T3（R-4/L-32/P-7）：开格前清场同 Env 全部存活 gateway（池+豁免），
    # 消除默认 300s 心跳在下方 17s Will 窗内覆写 offline 的通道。
    _sweep_env_webui(env)
    p, data, port, tok = _b9_spawn(env)
    procs = [p]
    try:
        hu_card = _b9_card("human-user", "public", broadcast=True)
        hu_status = {"status": "online", "agent": "human-user",
                     "machine": "fakecloud",
                     "timestamp": "2026-11-18T21:00:00+08:00",
                     "holder": "cloud-1"}
        env.seed("public", "human-user", hu_card, hu_status)
        _b9_wait_seat(port, tok, "public", "human-user")
        # W10-3：public 双席后端返回两行原始 id（前端不再聚合的前提）
        st, seats = _a6b_json(port, "/api/ns/public/seats", tok)
        ids_now = {s.get("id") for s in (seats.get("seats") or [])}
        expect({"human-user", "webui-gateway"} <= ids_now,
               f"B9 W10-3 public 双席应为两行原始 id：{ids_now}")
        st, health = _a6b_json(port, "/api/health", tok)
        expect(st == 200, f"B9 G1 health 应 200，实得 {st}")
        expect(health.get("pool") == [{"ns": "public", "id": "webui-gateway"}],
               f"B9 G1 pool 应仅 public/webui-gateway：{health.get('pool')}")
        expect(str(health.get("client_id", "")).startswith("webui-gateway-"),
               f"B9 G6 client_id 前缀域异常：{health.get('client_id')}")
        # 归档里的 human-user payload 必须仍是 fake-cloud 原件（网关未覆写）
        st, v = _a6b_json(port, "/api/ns/public/seats/human-user", tok)
        expect(st == 200 and v["status"]["holder"] == "cloud-1"
               and v["status"]["timestamp"] == "2026-11-18T21:00:00+08:00",
               f"B9 G2 human-user 归档被改写：{v.get('status')}")
        # 重启（同 data/port）
        p.terminate()
        p.wait(timeout=10)
        # Windows terminate=硬杀：先等 p1 的 15s Will 落地，避免其残留 offline
        # 覆写 p2 的 status（子代理 P2：不隔离会把 p1 Will 误判成 p2 Will）
        time.sleep(17.0)
        p2, _d, _p, tok2 = _b9_spawn(env, port=port, data_dir=data)
        procs.append(p2)
        _b9_wait_seat(port, tok2, "public", "human-user")
        st, v = _a6b_json(port, "/api/ns/public/seats/human-user", tok2)
        expect(st == 200 and v["status"]["holder"] == "cloud-1"
               and v["status"]["timestamp"] == "2026-11-18T21:00:00+08:00",
               f"B9 G3 重启改写了 human-user 在线态：{v.get('status')}")
        st, gw = _a6b_json(port, "/api/ns/public/seats/webui-gateway", tok2)
        expect(st == 200 and gw["card"].get("namespace") == "public",
               f"B9 G3 网关 card 未在位：{gw.get('card')}")
        # P2-4：gateway card 双置（T1 card_payload 支持时才断言——T2-only 树跳过）
        from common_proto import card_payload as _card_payload
        _probe_cfg = _Cfg()
        _probe_cfg.namespace = "public"
        _probe_cfg.agent_id = "webui-gateway"
        _probe_cfg.broadcast = True
        if "space_attrs" in _card_payload(_probe_cfg):
            expect((gw["card"].get("space_attrs") or {}).get("broadcast") is True,
                   f"B9 P2-4 网关 card 缺 space_attrs.broadcast：{gw.get('card')}")
        # R-1 双置之一：toml [agent] broadcast=true 落盘
        toml_txt = (env.home_root / "identities" / "public" / "webui-gateway.toml") \
            .read_text(encoding="utf-8")
        expect("broadcast = true" in toml_txt,
               "B9 网关 toml 缺 [agent] broadcast=true（双置未落）")
        # G5 代持方抖动：fake-cloud 换 holder ⇒ 网关跟随归档、不抢占不改写
        hu2 = dict(hu_status, holder="cloud-2", timestamp="2026-11-18T21:05:00+08:00")
        env.seed("public", "human-user", hu_card, hu2)
        deadline = time.monotonic() + 8
        got = {}
        while time.monotonic() < deadline:
            st, got = _a6b_json(port, "/api/ns/public/seats/human-user", tok2)
            if (got.get("status") or {}).get("holder") == "cloud-2":
                break
            time.sleep(0.2)
        expect((got.get("status") or {}).get("holder") == "cloud-2",
               f"B9 G5 网关未跟随代持方 holder 变化：{got.get('status')}")
        env.seed("public", "human-user", hu_card, hu_status)  # 还原供 SIGKILL 腿
        # G4：Will 必须属于 **p2**（Windows terminate 也是硬杀 ⇒ p1 的 Will
        # 可能在 p2 启动时已落地；不比对 holder 会假绿——子代理 P2）
        st, h2 = _a6b_json(port, "/api/health", tok2)
        p2_holder = h2.get("holder")
        # SIGKILL：Will 只打 webui-gateway offline；human-user 不动
        env.seed("public", "human-user", hu_card, hu_status)
        time.sleep(0.6)
        p2.kill()
        p2.wait(timeout=10)
        time.sleep(17.0)                     # WillDelayInterval=15s
        m = SeedMqtt("127.0.0.1", env.port, f"b9-will-{uuid.uuid4().hex[:4]}")
        try:
            snap = m.read_retained(
                ["v2/local/public/agents/webui-gateway/status",
                 "v2/local/public/agents/human-user/status"], timeout=2.0)
        finally:
            m.close()
        gw_st = json.loads(snap.get("v2/local/public/agents/webui-gateway/status", b"{}"))
        hu_st = json.loads(snap.get("v2/local/public/agents/human-user/status", b"{}"))
        expect(gw_st.get("status") == "offline",
               f"B9 G4 SIGKILL 后网关 Will 未发 offline：{gw_st}")
        expect(gw_st.get("holder") == p2_holder,
               f"B9 G4 offline 不是 p2 的 Will（holder {gw_st.get('holder')} "
               f"≠ p2 {p2_holder}）——可能吃到 p1 残留 Will")
        expect(hu_st.get("status") == "online"
               and hu_st.get("holder") == "cloud-1",
               f"B9 G4 Will 误踩/改写了 human-user：{hu_st}")
    finally:
        for pr in procs:
            if pr.poll() is None:
                pr.terminate()


def case_b9_pool_decouple(env: Env) -> None:
    """P1-J：space↔池解耦 + 观测集订阅（含重连/隐藏/复活）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    p, data, port, tok = _b9_spawn(env)
    p2 = None
    try:
        st, body = _a6b_json(port, "/api/spaces", tok, method="POST",
                             csrf=True, body={"name": "b9-room"})
        room_id = str(body.get("space_id") or "")
        expect(st == 201 and body.get("seats") == [] and body.get("name") == "b9-room"
               and body.get("ns") == room_id and room_id.startswith("sp_")
               and len(room_id) == 11,
               f"B9 J space_create 应 201/seats=[]/sp_8hex，实得 {st}:{body}")
        # 空 space（无 card/身份/归档）也必须能被 rescan 保住（created 持久化）
        st, body = _a6b_json(port, "/api/spaces", tok, method="POST",
                             csrf=True, body={"name": "b9-empty"})
        empty_id = str(body.get("space_id") or "")
        expect(st == 201 and empty_id.startswith("sp_") and empty_id != room_id,
               f"B9 J 空 space 创建失败：{st}:{body}")
        st, health = _a6b_json(port, "/api/health", tok)
        subs = health.get("subscriptions") or []
        expect(any(s.startswith(f"v2/local/{room_id}/tasks/") for s in subs),
               f"B9 J 新 space 未进观测集：{subs}")
        expect(health.get("pool") == [{"ns": "public", "id": "webui-gateway"}],
               f"B9 J space_create 竟建池：{health.get('pool')}")
        env.seed(room_id, "b9-seat", _b9_card("b9-seat", room_id),
                 _b9_status("b9-seat"))
        _b9_wait_seat(port, tok, room_id, "b9-seat")
        # G7：非 public ns 不得新建 human-user 身份（space↔池解耦）
        expect(not (env.home_root / "identities" / "b9-room" / "human-user.toml").exists()
               and not (env.home_root / "identities" / room_id / "human-user.toml").exists(),
               "B9 G7 space_create 仍注册了 human-user（解耦失效）")
        # 重连（进程重建）后非 public 仍可见（_resubscribe_all 从观测集取）
        p.terminate()
        p.wait(timeout=10)
        p2, _d, _p, tok2 = _b9_spawn(env, port=port, data_dir=data)
        st, nss = _a6b_json(port, "/api/namespaces", tok2)
        expect(any(n.get("ns") == empty_id and n.get("name") == "b9-empty"
                   for n in nss.get("namespaces") or []),
               f"B9 J 空 space 在 rescan/重启后丢失：{nss.get('namespaces')}")
        st, health = _a6b_json(port, "/api/health", tok2)
        subs = health.get("subscriptions") or []
        expect(any(s.startswith(f"v2/local/{room_id}/tasks/") for s in subs),
               f"B9 J 重连后非 public 观测丢失：{subs}")
        _b9_wait_seat(port, tok2, room_id, "b9-seat")
        # hide 显式退订；revive 不建池
        st, _b = _a6b_json(port, f"/api/spaces/{room_id}", tok2, method="DELETE",
                           csrf=True)
        expect(st == 200, f"B9 J hide 应 200，实得 {st}")
        st, health = _a6b_json(port, "/api/health", tok2)
        expect(not any(s.startswith(f"v2/local/{room_id}/")
                       for s in health.get("subscriptions") or []),
               f"B9 J hide 未退订观测集：{health.get('subscriptions')}")
        st, body = _a6b_json(port, "/api/spaces", tok2, method="POST",
                             csrf=True, body={"name": "b9-room"})
        expect(st == 200 and body.get("revived") is True
               and body.get("space_id") == room_id and body.get("seats") == [],
               f"B9 J revive 应 200 revived=true 且不建池，实得 {st}:{body}")
    finally:
        if p2 is not None and p2.poll() is None:
            p2.terminate()
        if p.poll() is None:
            p.terminate()


def case_b9_route_split(env: Env) -> None:
    """修法⑧：收件分流 + 面板跨 ns 发信 + 镜像已读独立。（批18 T2 豁免格）"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    p, data, port, tok = _b9_spawn(env, exempt=True)
    m = None
    try:
        env.seed("b9-room2", "b9-seat2", _b9_card("b9-seat2", "b9-room2"),
                 _b9_status("b9-seat2"))
        _b9_wait_seat(port, tok, "b9-room2", "b9-seat2")
        # 面板（public 视图）→ 常规 AI 席位（跨 ns）放行
        m = SeedMqtt("127.0.0.1", env.port, f"b9-sub-{uuid.uuid4().hex[:4]}")
        m.subscribe(["v2/local/b9-room2/tasks/b9-seat2/inbox"])
        st, body = _a6b_json(port, "/api/send", tok, method="POST", csrf=True,
                             body={"ns": "public", "to": "b9-seat2",
                                   "body": "hi-b9"})
        expect(st == 200 and body.get("ns") == "b9-room2",
               f"B9 面板跨 ns send 应 200/ns=b9-room2，实得 {st}:{body}")
        msgs = m.read_messages(timeout=2.0)
        hit = [(t, json.loads(pl)) for t, pl in msgs
               if t == "v2/local/b9-room2/tasks/b9-seat2/inbox"]
        expect(hit and hit[0][1].get("from") == "webui-gateway"
               and hit[0][1].get("from_ns") == "public",
               f"B9 面板发信 from/from_ns 不符：{hit}")
        st, rows = _a6b_json(port, "/api/ns/b9-room2/messages", tok)
        expect(st == 200 and rows["messages"]
               and rows["messages"][0].get("from_ns") == "public",
               f"B9 面板发信 archive.from_ns 丢失：{rows.get('messages', [])[:1]}")
        # human-user 镜像：只落 archive + mirror_read，不污染 gateway unread
        mid = uuid.uuid4().hex
        m.publish("v2/local/public/tasks/human-user/inbox", json.dumps({
            "id": mid, "ts": time.strftime("%Y-%m-%dT%H:%M:%S+08:00"),
            "from": "b9-seat2", "from_ns": "b9-room2", "to": "human-user",
            "body": "to-human", "reply_to": None}).encode())
        time.sleep(0.8)
        st, nss = _a6b_json(port, "/api/namespaces", tok)
        pub = [n for n in nss["namespaces"] if n["ns"] == "public"][0]
        expect(pub["mirror_unread"] >= 1 and pub["unread"] == 0,
               f"B9 镜像未读口径异常：{pub}")
        st, rd = _a6b_json(port, "/api/ns/public/read", tok, method="POST",
                           csrf=True, body={})
        expect(st == 200 and rd.get("mirror_marked", 0) >= 1,
               f"B9 镜像标读失败：{st}:{rd}")
        st, nss = _a6b_json(port, "/api/namespaces", tok)
        pub = [n for n in nss["namespaces"] if n["ns"] == "public"][0]
        expect(pub["mirror_unread"] == 0 and pub["unread"] == 0,
               f"B9 镜像标读后口径异常：{pub}")
        # 非 public 视图的「浏览即读」不得清 public gateway 未读（子代理 P2）
        st, rd2 = _a6b_json(port, "/api/ns/b9-room2/read", tok, method="POST",
                            csrf=True, body={})
        expect(st == 200 and rd2.get("marked") == 0,
               f"B9 非 public read 污染 gateway 未读：{st}:{rd2}")
        # to==webui-gateway：进 gateway 池 store（unread），不进镜像
        m.publish("v2/local/public/tasks/webui-gateway/inbox", json.dumps({
            "id": uuid.uuid4().hex,
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S+08:00"),
            "from": "b9-seat2", "from_ns": "b9-room2", "to": "webui-gateway",
            "body": "to-gw", "reply_to": None}).encode())
        time.sleep(0.8)
        st, nss = _a6b_json(port, "/api/namespaces", tok)
        pub = [n for n in nss["namespaces"] if n["ns"] == "public"][0]
        expect(pub["unread"] == 1 and pub["mirror_unread"] == 0,
               f"B9 gateway 池未读/镜像交叉污染：{pub}")
        # P2-4：常规席 → webui-gateway（跨 ns）落信进 gateway 池（直连 MQTT 发信夹具）
        from matrix.core import mqtt_send_message as _mss
        rc, out, err = env.register("b9-rgw", ns="b9-room2")
        expect(rc == 0, f"B9 rgw 注册失败：{out}{err}")
        m.subscribe(["v2/local/public/tasks/webui-gateway/inbox"])
        _mss(env, env.central("b9-room2", "b9-rgw"), "webui-gateway", "reply-gw", to_ns="public")
        gwmsgs = [json.loads(pl) for t, pl in m.read_messages(2.0)
                  if t == "v2/local/public/tasks/webui-gateway/inbox"]
        hit = [g for g in gwmsgs if g.get("body") == "reply-gw"]
        expect(hit and hit[0].get("from") == "b9-rgw"
               and hit[0].get("from_ns") == "b9-room2",
               f"B9 常规席→gateway 落信/from_ns 不符：{hit}")
        st, nss = _a6b_json(port, "/api/namespaces", tok)
        pub = [n for n in nss["namespaces"] if n["ns"] == "public"][0]
        expect(pub["unread"] == 2,
               f"B9 常规席→gateway 未进池 store（unread≠2）：{pub}")
    finally:
        if m is not None:
            m.close()
        if p.poll() is None:
            p.terminate()


def case_b9_login_ratelimit(env: Env) -> None:
    """V-3-1：KDF 前置 5 次/300s + 429/Retry-After + XFF 真源矩阵。"""
    import subprocess as sp
    # ① 纯逻辑腿（注入时钟/伪造头）：锁窗过期、成功清零、XFF 末跳/无头/非受信
    import webui_server as _w
    lim = _w.LoginLimiter()
    t = 1000.0
    for i in range(4):
        lim.fail("r", t + i)
    expect(lim.check("r", t + 4)[0], "B9 limiter 4 次失败不应锁")
    lim.fail("r", t + 4)
    ok_lock, retry = lim.check("r", t + 5)
    expect(not ok_lock and retry >= 290, f"B9 limiter 5 次应锁 300s：{ok_lock},{retry}")
    expect(lim.check("r", t + 5 + 301)[0], "B9 limiter 锁窗后未恢复（300s 过期腿）")
    lim.reset("r")
    expect(lim.check("r", t + 400)[0], "B9 limiter reset 后应放行")
    tr = ("127.0.0.1",)
    expect(_w._xff_real_remote(("127.0.0.1", 1),
                               {"X-Forwarded-For": "1.2.3.4, 9.9.9.9"}, tr)
           == "9.9.9.9", "B9 XFF 应取末跳合法 IP")
    expect(_w._xff_real_remote(("127.0.0.1", 1), {}, tr) == "127.0.0.1",
           "B9 无 XFF 应回落直连")
    expect(_w._xff_real_remote(("10.0.0.5", 1),
                               {"X-Forwarded-For": "1.2.3.4"}, tr) == "10.0.0.5",
           "B9 非受信代理 XFF 应忽略")
    # P2-6：末跳语义——只认 XFF 最后一个候选；末跳非法即回落直连（不向前扫）
    expect(_w._xff_real_remote(("127.0.0.1", 1),
                               {"X-Forwarded-For": "not-an-ip"}, tr) == "127.0.0.1",
           "B9 XFF 末跳非法应回落直连")
    expect(_w._xff_real_remote(("127.0.0.1", 1),
                               {"X-Forwarded-For": "1.2.3.4, garbage"}, tr)
           == "127.0.0.1",
           "B9 末跳非法但更早有合法项也不得采信（必须回落直连，防上游伪造）")
    data = env.tmp / "b9-authdata"
    data.mkdir(parents=True, exist_ok=True)
    pw = "Passw0rd-123456"
    r = sp.run([env.python, str(APP_DIR / "webui_server.py"), "--data", str(data),
                "--auth-mode", "on", "--password-stdin"],
               input=pw + "\n", capture_output=True, text=True, encoding="utf-8",
               errors="replace", timeout=60, cwd=str(HERE), env=env.subenv)
    expect(r.returncode == 0, f"B9 密码模式初始化失败：{r.stdout}{r.stderr}")
    counter = env.tmp / "b9-kdf.count"
    env.subenv["WEBUI_KDF_COUNTER"] = str(counter)
    p, _d, port, tok = _b9_spawn(env, data_dir=data, auth_mode=None)
    try:
        for i in range(5):
            st, _h = _b9_login(port, "wrongpass", "9.9.9.1")
            expect(st == 401, f"B9 第 {i + 1} 次错密码应 401，实得 {st}")
        cnt = len(counter.read_text(encoding="utf-8").splitlines()) \
            if counter.exists() else 0
        expect(cnt == 5, f"B9 前 5 次应各跑一次 KDF（实得 {cnt}）")
        st, hdrs = _b9_login(port, "wrongpass", "9.9.9.1")
        expect(st == 429, f"B9 第 6 次应 429，实得 {st}")
        expect("Retry-After" in hdrs, f"B9 429 缺 Retry-After：{hdrs}")
        cnt2 = len(counter.read_text(encoding="utf-8").splitlines()) \
            if counter.exists() else 0
        expect(cnt2 == cnt, f"B9 第 6 次 429 仍跑了 KDF（{cnt}→{cnt2}）")
        st, _h = _b9_login(port, pw, "9.9.9.2")
        expect(st == 200, f"B9 另一真源正确密码应 200，实得 {st}")
        st, _h = _b9_login(port, pw, "9.9.9.1")
        expect(st == 429, f"B9 锁窗内正确密码应仍 429，实得 {st}")
        # 非受信代理：--trusted-proxy "" ⇒ XFF 不采信，全落直连地址同一桶
        p2, _d2, port2, _tok2 = _b9_spawn(
            env, data_dir=env.tmp / "b9-authdata2", auth_mode=None,
            extra=["--trusted-proxy", ""])
        try:
            # 复制凭据（密码模式 marker/token/kdf）
            import shutil as _sh
            src = data
            dst = env.tmp / "b9-authdata2"
            for name in ("auth-mode.json", "admin-token", "admin-token.kdf.json"):
                if (src / name).is_file():
                    _sh.copy2(src / name, dst / name)
            p2.terminate()
            p2.wait(timeout=10)
            p3, _d3, port3, _tok3 = _b9_spawn(
                env, port=port2, data_dir=env.tmp / "b9-authdata2",
                auth_mode=None, extra=["--trusted-proxy", ""])
            try:
                for i in range(5):
                    st, _h = _b9_login(port3, "wrongpass", f"1.1.1.{i + 1}")
                    expect(st == 401, f"B9 非受信代理第 {i + 1} 次应 401，实得 {st}")
                st, _h = _b9_login(port3, "wrongpass", "2.2.2.2")
                expect(st == 429,
                       f"B9 非受信代理 XFF 应被忽略（同桶锁），实得 {st}")
            finally:
                if p3.poll() is None:
                    p3.terminate()
        finally:
            if p2.poll() is None:
                p2.terminate()
    finally:
        env.subenv.pop("WEBUI_KDF_COUNTER", None)
        if p.poll() is None:
            p.terminate()


