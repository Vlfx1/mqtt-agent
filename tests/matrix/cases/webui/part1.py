"""webui 领域 case 第 1 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import socket
import subprocess
import time
from matrix.core import CaseError, _cfg_of, expect, skip, wait_online
from matrix.env import SeedMqtt
from matrix.fixtures import spawn_receiver
from matrix.paths import ASSETS_DIR
from matrix.ports import _free_port
from matrix.webui_support import _acquire_webui, _auth_headers, _seed_card, _space_js_text, _spawn_webui, _wait_card_archived, _webui_ready, _spawn_webui_port
from matrix.support_b10 import B69_DOM_STUB_JS, _b69_js_result, _b69_run_node


def _b62_v2e(obj, code, legacy=None):
    from v2_contract import V2_ERROR_CATALOG
    e = obj.get("error") if isinstance(obj, dict) and obj.get("ok") is False and set(obj) == {"ok", "error"} else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return (isinstance(e, dict) and e.get("code") == code and code in V2_ERROR_CATALOG and isinstance(e.get("message"), str) and bool(e["message"])
            and isinstance(e.get("hint"), str) and bool(e["hint"]) and e.get("retryable") is V2_ERROR_CATALOG[code]["retryable"]
            and (legacy is None or d.get("legacy_error") == legacy))




def case_webui_gateway_lifecycle(env: Env) -> None:
    """起 gateway：**Public 单点**——webui-gateway@public 在列；kill 后由 Will
    兜底转 offline（human-user 的 presence 归云端代持侧，本格不触碰）。

    ⚠️ 批12 M1b：A-8 逐 ns human-user 池已删除。断言改为：
      ① peers 见 webui-gateway@public（online）；
      ② kill 后 webui-gateway retained 转 offline（Will 15s delay）。
    ⚠️ Will 延迟 15s ⇒ 轮询窗口须 ≥20s。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _spawn_webui_port(env, port=port)
    cfg_gw = env.central("public", "webui-gateway")
    time.sleep(1.0)
    from matrix.core import mqtt_peer_state
    expect(mqtt_peer_state(env, cfg_gw, "webui-gateway", settle=0.6) == "online",
           "webui-gateway@public 应为 online（直连 status）")
    # P1-5：终止 gateway 并轮询验证 offline（Windows terminate()=硬杀，
    # webui-gateway status 靠 Will 15s delay 代发；轮询窗口 20s；
    # deadline 到点未见 offline 必须 expect 失败，防静默通过）。
    p.terminate()
    try:
        p.wait(timeout=5)
    except subprocess.TimeoutExpired:
        p.kill()
    deadline = time.monotonic() + 20
    st_gw = ""
    while time.monotonic() < deadline:
        st_gw = mqtt_peer_state(env, cfg_gw, "webui-gateway", settle=0.8)
        if st_gw == "offline":
            break
        time.sleep(0.4)
    expect(st_gw == "offline",
           f"kill 后 20s 内 webui-gateway 应为 offline（实得 {st_gw}，Will/下线失效？）")




def case_webui_archive_idempotency(env: Env) -> None:
    """同 msg_id 重投两遍，messages 仍 1 行（V10 前置；INSERT OR IGNORE）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    import sqlite3
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port)
    db_path = data_dir / "archive.db"
    expect(db_path.is_file(), f"archive.db 应存在：{db_path}")
    # P1-1 修复：经真实 broker 投递同一 msg_id 两遍断言归档幂等
    mid = f"mid-idem-{int(time.time())}"
    msg_bytes = json.dumps({
        "id": mid, "from": "seed-sender", "to": "human-user",
        "body": "idempotent test", "ts": "2026-11-04T20:00:00+08:00"
    }).encode("utf-8")
    sm = SeedMqtt("127.0.0.1", env.port, f"seed-idem-{int(time.time())}")
    try:
        sm.publish("v2/local/mqtt-agent/tasks/human-user/inbox", msg_bytes)
        time.sleep(0.2)
        sm.publish("v2/local/mqtt-agent/tasks/human-user/inbox", msg_bytes)
    finally:
        sm.close()
    time.sleep(1.0)
    conn = sqlite3.connect(str(db_path))
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM messages WHERE msg_id = ?", (mid,))
        cnt = cur.fetchone()[0]
        expect(cnt == 1, f"真实 broker 重投下同一 msg_id 应恰好只有 1 条，实得 {cnt}")
    finally:
        conn.close()
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）




def case_webui_topic_pattern(env: Env) -> None:
    """gateway 实际订阅清单与 card_topic()/inbox_topic()/results_topic() 输出逐段比对（V7 负向，防订阅版坑 18）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    # P0-2 修复：从 /api/health 暴露的实际订阅清单中读取，杜绝同义反复恒真。
    # 必修-2（task 564b3fa2 实测死锁）：对活着的长驻进程 PIPE 同步 read 等 EOF
    # 永不返回 ⇒ 卡死整轮矩阵——日志兜底分支已删；d814a56 起 health 恒有
    # subscriptions。必修-1：空清单本身就是红（恒真假绿=坑 16 族，P0-5 漏网鱼）。
    import urllib.request
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port)
    try:
        req = urllib.request.Request(f"http://127.0.0.1:{port}/api/health")
        with urllib.request.urlopen(req, timeout=2) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        subs = data.get("subscriptions") or []
        expect(subs, f"/api/health 应暴露非空 subscriptions（空=池没建起来）：{data}")
        expect(any(s.startswith("v2/local/") and s.endswith("/agents/+/card") for s in subs), f"缺少 card 订阅：{subs}")
        expect(any(s.startswith("v2/local/") and s.endswith("/tasks/+/inbox") for s in subs), f"缺少 inbox 订阅：{subs}")
        expect(any(s.startswith("v2/local/") and s.endswith("/tasks/+/results") for s in subs), f"缺少 results 订阅：{subs}")
        # 批26 T3：群聊观测订阅必须经 common_proto.groups_wildcard_ns 生成（V7 扩展）
        expect(any(s.startswith("v2/local/") and s.endswith("/groups/+/messages") for s in subs),
               f"缺少群聊通配订阅 groups/+/messages：{subs}")
        expect(not any("a2a/v1" in s for s in subs), f"订阅不得含假定前缀 a2a/v1：{subs}")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）




def case_webui_humanuser_send_ack(env: Env) -> None:
    """POST /api/send → 测试席位 pull 收到（from=webui-gateway）→ 自动 ack → public 池 pending confirmed（V11a/b）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    # P0-1 完整断言。发信身份=public 池 webui-gateway（可跨 ns）。
    import urllib.request
    rc, _, _ = env.register("w-sendack", ns="mqtt-agent")
    expect(rc == 0, "register w-sendack 失败")
    cfg_r = _cfg_of(env, "w-sendack", ns="mqtt-agent")
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port)
    # 挂起测试收信器准备收信
    pull_out = env.tmp / "w-sendack-rx.log"
    pull_p = spawn_receiver(env, cfg_r, timeout="15", out_path=pull_out)
    wait_online(env, cfg_r, "w-sendack")
    # POST /api/send
    body = json.dumps({"ns": "mqtt-agent", "to": "w-sendack", "body": "hello-humanuser"}).encode("utf-8")
    req = urllib.request.Request(f"http://127.0.0.1:{port}/api/send", data=body,
                                 headers=_auth_headers(port, {"Content-Type": "application/json", "X-WebUI": "1", "Origin": f"http://127.0.0.1:{port}"}))
    with urllib.request.urlopen(req, timeout=3) as resp:
        res = json.loads(resp.read().decode("utf-8"))
        mid = res.get("msg_id")
        expect(mid is not None, f"发信应返回 msg_id：{res}")
    pull_p.wait(timeout=10)
    ptext = pull_out.read_text(encoding="utf-8", errors="replace")
    expect("hello-humanuser" in ptext, f"pull 应收到信件正文：{ptext[:400]}")
    expect("webui-gateway" in ptext, f"发件人应显示为 webui-gateway：{ptext[:400]}")
    # 建议-3（task 实测）：V11a「送达即核销」必须实证 pending_outbox 的
    # confirmed_at——核销走 confirm_pending，不查库等于没测。
    import sqlite3
    pool_db = data_dir / "humanuser" / "public.db"
    expect(pool_db.is_file(), f"public 池库应存在：{pool_db}")
    deadline = time.monotonic() + 10
    confirmed = 0
    while time.monotonic() < deadline:
        con = sqlite3.connect(f"file:{pool_db}?mode=ro", uri=True)
        try:
            row = con.execute(
                "SELECT COUNT(*) FROM pending_outbox "
                "WHERE msg_id=? AND confirmed_at IS NOT NULL", (mid,)).fetchone()
        except sqlite3.OperationalError:
            row = (0,)
        finally:
            con.close()
        confirmed = row[0] if row else 0
        if confirmed >= 1:
            break
        time.sleep(0.5)
    expect(confirmed >= 1,
           f"V11a 核销未实证：pending_outbox 中 msg_id={mid} 应有 confirmed_at（10s 内）")
    pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）




def case_webui_humanuser_reply(env: Env) -> None:
    """席位 reply → 归档出现 reply_to 行+pending closed（V11c）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    # P0-1 完整断言。发信身份=public 池 webui-gateway（可跨 ns）。
    import sqlite3
    import urllib.request
    rc, _, _ = env.register("w-reply", ns="mqtt-agent")
    expect(rc == 0, "register w-reply 失败")
    _seed_card(env, "mqtt-agent", "w-reply")               # 不跑 pull ⇒ 自造 card
    cfg_r = _cfg_of(env, "w-reply", ns="mqtt-agent")
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port)
    _wait_card_archived(port, "mqtt-agent", "w-reply")   # 防 409 no-card
    # 先挂 pull（会话建立、订阅就位）再发信——QoS1 信发在会话建立前，
    # scratch broker 无持久会话可排队 ⇒ 信直接丢（实测教训）。
    pull_out = env.tmp / "w-reply-rx.log"
    pull_p = spawn_receiver(env, cfg_r, timeout="12", out_path=pull_out)
    wait_online(env, cfg_r, "w-reply")
    # 先发信
    body = json.dumps({"ns": "mqtt-agent", "to": "w-reply", "body": "need-reply"}).encode("utf-8")
    req = urllib.request.Request(f"http://127.0.0.1:{port}/api/send", data=body,
                                 headers=_auth_headers(port, {"Content-Type": "application/json", "X-WebUI": "1", "Origin": f"http://127.0.0.1:{port}"}))
    with urllib.request.urlopen(req, timeout=3) as resp:
        mid = json.loads(resp.read().decode("utf-8")).get("msg_id")
    expect(mid, f"发信应返回 msg_id：{mid}")
    # pull 收下原信（reply <mid> 反查的是本地 inbox.db；收信即自动 ack）
    pull_p.wait(timeout=15)
    ptext = pull_out.read_text(encoding="utf-8", errors="replace")
    expect("need-reply" in ptext, f"pull 应先收到原信：{ptext[:300]}")
    # 席位 reply（本地库已有该信 ⇒ 反查配对成功）
    from matrix.core import mqtt_send_message
    from common_config import load_config as _lc_r
    from common_store import Store as _StoreR
    _st_r = _StoreR(_lc_r(str(cfg_r), mkdir=False).inbox_db())
    try:
        _lk = _st_r.lookup(mid)
    finally:
        _st_r.close()
    expect(_lk and _lk[0], f"reply 本地反查未命中原信 {mid}")
    mqtt_send_message(env, cfg_r, _lk[0], "got-reply", reply_to=mid,
                      to_ns=(_lk[2] if len(_lk) > 2 else None),
                      record=False, kind="reply")
    deadline = time.monotonic() + 10
    cnt = 0
    while time.monotonic() < deadline:
        conn = sqlite3.connect(f"file:{data_dir / 'archive.db'}?mode=ro", uri=True)
        try:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM messages WHERE reply_to = ?", (mid,))
            cnt = cur.fetchone()[0]
        finally:
            conn.close()
        if cnt >= 1:
            break
        time.sleep(0.5)
    expect(cnt >= 1, f"归档库应记录 reply_to={mid} 的回复：实得 {cnt}")
    pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）




def case_webui_humanuser_timeout(env: Env) -> None:
    """发给离线席位，短配 warn 后 events 出现超时+SSE pending 事件（V11d）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    # P0-1 完整断言。收件席位必须已注册（有 card，无 card 会 409）但保持离线；
    # --pending-warn 3s + --pending-scan 2s 短配，让周期扫描尽快触发超时。
    import sqlite3
    import urllib.request
    rc, _, _ = env.register("w-offline", ns="mqtt-agent")
    expect(rc == 0, "register w-offline 失败")
    _seed_card(env, "mqtt-agent", "w-offline")             # 不跑 pull ⇒ 自造 card
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port,
                               extra_args=["--pending-warn", "3", "--pending-scan", "2"])
    _wait_card_archived(port, "mqtt-agent", "w-offline")  # 防 409 no-card
    # 发给离线席位（card 在、pull 未挂）
    body = json.dumps({"ns": "mqtt-agent", "to": "w-offline", "body": "timeout-test"}).encode("utf-8")
    req = urllib.request.Request(f"http://127.0.0.1:{port}/api/send", data=body,
                                 headers=_auth_headers(port, {"Content-Type": "application/json", "X-WebUI": "1", "Origin": f"http://127.0.0.1:{port}"}))
    with urllib.request.urlopen(req, timeout=3) as resp:
        mid = json.loads(resp.read().decode("utf-8")).get("msg_id")
    expect(mid, f"发信应返回 msg_id：{mid}")
    # 轮询 events 表等 pending_timeout（V11d：定时器驱动扫描，task 红线）
    deadline = time.monotonic() + 20
    hit = 0
    while time.monotonic() < deadline:
        conn = sqlite3.connect(f"file:{data_dir / 'archive.db'}?mode=ro", uri=True)
        try:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM events WHERE kind='pending_timeout'")
            hit = cur.fetchone()[0]
        except sqlite3.OperationalError:
            hit = 0
        finally:
            conn.close()
        if hit >= 1:
            break
        time.sleep(1.0)
    expect(hit >= 1, "20s 内 events 表应出现 pending_timeout（V11d 定时器驱动扫描）")
    pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）




def case_webui_readonly_guarantee(env: Env) -> None:
    """gateway 全生命周期前后，测试席位 inbox.db read 标志零变化（V5；human-user 自库豁免）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    # P0-1 完整断言。先经真实 broker 注入一封信，再由**裸重定向 pull**收下
    # （read=0，同时让席位 inbox.db 真实落库存在）——gateway 全生命周期运行
    # 并被查询后，断言该库 read=1 计数恒为 0（gateway 零触碰席位库）。
    import sqlite3
    import urllib.request
    rc, _, _ = env.register("w-readonly", ns="mqtt-agent")
    expect(rc == 0, "register w-readonly 失败")
    cfg_r = _cfg_of(env, "w-readonly", ns="mqtt-agent")
    # 先挂裸重定向 pull（订阅就位）再注入——QoS0 非保留信件发在订阅前会飞掉
    out_file = env.tmp / "w-readonly-seed.log"
    pull_p = spawn_receiver(env, cfg_r, timeout="10", deliver=False,
                            out_path=out_file)
    wait_online(env, cfg_r, "w-readonly")
    mid = f"mid-ro-{int(time.time())}"
    msg_bytes = json.dumps({
        "id": mid, "from": "w-seed", "to": "w-readonly",
        "body": "readonly-test-body",
        "ts": time.strftime("%Y-%m-%dT%H:%M:%S+08:00"),
    }).encode("utf-8")
    sm = SeedMqtt("127.0.0.1", env.port, f"seed-ro-{int(time.time())}")
    try:
        sm.publish("v2/local/mqtt-agent/tasks/w-readonly/inbox", msg_bytes)
    finally:
        sm.close()
    time.sleep(1.5)                       # 信进 pull ⇒ 落库（read=0）
    pull_p.wait(timeout=20)
    db = env.data_root / "mqtt-agent" / "w-readonly" / "inbox.db"
    expect(db.is_file(), f"pull 收信后席位 inbox.db 应已落库：{db}")
    # gateway 全生命周期运行 + messages API 被查询
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port)
    try:
        req = urllib.request.Request(f"http://127.0.0.1:{port}/api/ns/mqtt-agent/messages",
                                     headers=_auth_headers(port))   # A-6a：受保护端点
        with urllib.request.urlopen(req, timeout=2) as resp:
            expect(resp.status == 200, "messages API 响应应为 200")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）
    # V5 硬断言（task 建议-2）：COUNT(read=1)==0，且注入信确实在库（防空库恒真）
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        row = con.execute(
            "SELECT COUNT(*), SUM(CASE WHEN read=1 THEN 1 ELSE 0 END), "
            "SUM(CASE WHEN id=? THEN 1 ELSE 0 END) FROM messages",
            (mid,)).fetchone()
    finally:
        con.close()
    total, unread, injected = row
    expect(total is not None and total >= 1 and (injected or 0) >= 1,
           f"注入信应已在席位库（id={mid}），实得 total={total} injected={injected}")
    expect((unread or 0) == 0,
           f"V5 只读保证：席位 inbox.db read=1 计数必须为 0（gateway 零触碰），实得 {unread}")




def case_webui_send_csrf(env: Env) -> None:
    """无 X-WebUI 头/坏 Origin 的 POST ⇒ 403；server 不接受 sender 参数（coord 防线）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    # P0-6 完整断言（缺头/坏 Origin/body 带 sender）
    # ⚠️ v0.4.0 A-6a：本格测的是 **CSRF**（403），不是鉴权。POST 端点鉴权先于
    #   CSRF（webui_server.py do_POST：_require_auth → _csrf_ok），故三条请求都必须带
    #   Bearer 才能走到 CSRF 判定——否则全部在 401 处短路，CSRF 断言变假绿。
    #   ⇒ 每条都经 _auth_headers(port, {原 CSRF 头}) 注入；断言值保持 403/400
    #   原义（缺 X-WebUI / 坏 Origin ⇒ 403；带 sender ⇒ 400）。
    import urllib.request
    import urllib.error
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port)
    try:
        # 1. 缺头 -> 403
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/send",
            data=b'{"ns":"mqtt-agent","to":"test","body":"hi"}',
            headers=_auth_headers(port, {"Content-Type": "application/json", "Origin": f"http://127.0.0.1:{port}"}))
        try:
            with urllib.request.urlopen(req) as resp:
                raise CaseError(f"缺少 X-WebUI 头应被 403 拒，实得 {resp.status}")
        except urllib.error.HTTPError as e:
            expect(e.code == 403, f"缺少 X-WebUI 头应返回 403，实得 {e.code}")

        # 2. 坏 Origin -> 403
        req_bad = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/send",
            data=b'{"ns":"mqtt-agent","to":"test","body":"hi"}',
            headers=_auth_headers(port, {"Content-Type": "application/json", "X-WebUI": "1", "Origin": "http://evil.com"}))
        try:
            with urllib.request.urlopen(req_bad) as resp:
                raise CaseError(f"坏 Origin 应被 403 拒，实得 {resp.status}")
        except urllib.error.HTTPError as e:
            expect(e.code == 403, f"坏 Origin 应返回 403，实得 {e.code}")

        # 3. body 传 sender 应被拒（400/403）或发件人强制为 human-user
        req_sender = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/send",
            data=b'{"ns":"mqtt-agent","to":"test","body":"hi","sender":"fake"}',
            headers=_auth_headers(port, {"Content-Type": "application/json", "X-WebUI": "1", "Origin": f"http://127.0.0.1:{port}"}))
        try:
            with urllib.request.urlopen(req_sender) as resp:
                res = json.loads(resp.read().decode("utf-8"))
                expect(res.get("sender", "human-user") == "human-user", "sender 参数必须被强制归为 human-user")
        except urllib.error.HTTPError as e:
            expect(e.code in (400, 403), f"传入 sender 应被 400/403 拒绝，实得 {e.code}")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）




def case_webui_bind_localhost(env: Env) -> None:
    """netstat 断言仅 127.0.0.1 监听。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    # P0-3 负向断言：断言无 0.0.0.0 监听
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _spawn_webui_port(env, port=port)
    try:
        s = socket.create_connection(("127.0.0.1", port), timeout=2)
        s.close()
        # netstat 负向检查
        out = subprocess.run(["netstat", "-ano"], capture_output=True, text=True, errors="replace").stdout
        for line in out.splitlines():
            if f":{port} " in line and "LISTENING" in line:
                expect(f"0.0.0.0:{port}" not in line, f"不得绑定 0.0.0.0：{line}")
    finally:
        p.terminate()




def case_webui_pending_aggregate(env: Env) -> None:
    """双 ns 各发一封未回执 → /api/overview 待回执=2（exp rev5-2；单池 pending sum）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    # 建议-4（task 实测）深化：双 ns 各注册一个离线收件席位（先于 gateway
    # 启动，retained card 即枚举源），各发一封未回执，轮询 overview pending==2。
    import urllib.request
    rc, _, _ = env.register("w-agg-a", ns="mqtt-agent")
    expect(rc == 0, "register w-agg-a 失败")
    rc, _, _ = env.register("w-agg-b", ns="webui-nsb")
    expect(rc == 0, "register w-agg-b 失败")
    _seed_card(env, "mqtt-agent", "w-agg-a")               # 双席位都不跑 pull
    _seed_card(env, "webui-nsb", "w-agg-b")
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _spawn_webui_port(env, port=port)   # 批18 T2 豁退：归档时序敏感格
    _wait_card_archived(port, "mqtt-agent", "w-agg-a")    # 防 409 no-card
    _wait_card_archived(port, "webui-nsb", "w-agg-b")
    try:
        for ns, to in (("mqtt-agent", "w-agg-a"), ("webui-nsb", "w-agg-b")):
            body = json.dumps({"ns": ns, "to": to, "body": f"agg-{ns}"}).encode("utf-8")
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/send", data=body,
                headers=_auth_headers(port, {"Content-Type": "application/json", "X-WebUI": "1",
                                             "Origin": f"http://127.0.0.1:{port}"}))
            with urllib.request.urlopen(req, timeout=3) as resp:
                res = json.loads(resp.read().decode("utf-8"))
                expect(res.get("msg_id"), f"{ns} 发信应返回 msg_id：{res}")
        # 双 ns 两封未回执 → 单池 pending sum 应为 2
        deadline = time.monotonic() + 10
        pending = 0
        while time.monotonic() < deadline:
            req = urllib.request.Request(f"http://127.0.0.1:{port}/api/overview",
                                         headers=_auth_headers(port))   # A-6a：受保护端点
            with urllib.request.urlopen(req, timeout=2) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            pending = data.get("pending", data.get("pending_open", 0))
            if pending == 2:
                break
            time.sleep(0.5)
        expect(pending == 2,
               f"双 ns 各一封未回执 → /api/overview pending 应为 2（单池 sum），实得 {pending}：{data}")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）




def case_webui_pool_multins(env: Env) -> None:
    """Public 单池跨 ns 发信：health.pool 仅 public/webui-gateway；向 ns-B 离线
    席位发信 topic/归档 ns=ns-B、from=webui-gateway（V12 单池化）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    # 单池：发信身份=public/webui-gateway；目标 ns 由目标席位 card 解析。
    import sqlite3
    import urllib.request
    rc, _, _ = env.register("w-pool-b", ns="webui-nsb")
    expect(rc == 0, "register w-pool-b 失败")
    _seed_card(env, "webui-nsb", "w-pool-b")               # 不跑 pull ⇒ 自造 card
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _spawn_webui_port(env, port=port)   # 批18 T2 豁退：归档时序敏感格（同族）
    _wait_card_archived(port, "webui-nsb", "w-pool-b")    # 防 409 no-card
    try:
        req = urllib.request.Request(f"http://127.0.0.1:{port}/api/health")
        with urllib.request.urlopen(req, timeout=2) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        pool = {(m.get("ns"), m.get("id")) for m in data.get("pool") or []}
        expect(pool == {("public", "webui-gateway")},
               f"health.pool 应仅 public/webui-gateway（单池）：{pool}")
        # 向 ns-B 离线席位发信 → 归档行 ns/from 匹配单池身份
        body = json.dumps({"ns": "webui-nsb", "to": "w-pool-b",
                           "body": "pool-cross-check"}).encode("utf-8")
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/send", data=body,
            headers=_auth_headers(port, {"Content-Type": "application/json", "X-WebUI": "1",
                                         "Origin": f"http://127.0.0.1:{port}"}))
        with urllib.request.urlopen(req, timeout=3) as resp:
            res = json.loads(resp.read().decode("utf-8"))
            expect(res.get("msg_id"), f"ns-B 发信应返回 msg_id：{res}")
        deadline = time.monotonic() + 10
        hit = 0
        while time.monotonic() < deadline:
            con = sqlite3.connect(f"file:{data_dir / 'archive.db'}?mode=ro", uri=True)
            try:
                hit = con.execute(
                    "SELECT COUNT(*) FROM messages "
                    "WHERE ns='webui-nsb' AND from_id='webui-gateway'").fetchone()[0]
            finally:
                con.close()
            if hit >= 1:
                break
            time.sleep(0.5)
        expect(hit >= 1,
               "V12 单池发信：向 ns-B 发信应产生 ns='webui-nsb' AND from_id='webui-gateway' 的归档行")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）




def case_webui_param_guard_400(env: Env) -> None:
    """#4（修复批）：limit/window 非整数 ⇒ 400 JSON，不得炸工作线程（连接 reset 回归位）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    import urllib.request
    import urllib.error
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port)
    try:
        H = {"X-WebUI": "1", "Origin": f"http://127.0.0.1:{port}"}
        for path, key in (("/api/ns/mqtt-agent/messages?limit=abc", "limit"),
                          ("/api/events?limit=abc", "limit"),
                          ("/api/metrics?window=abc", "window")):
            # A-6a：受保护端点 ⇒ 注入 Bearer（否则 401 抢先，400 断言变假绿）
            req = urllib.request.Request(f"http://127.0.0.1:{port}{path}",
                                         headers=_auth_headers(port, H))
            try:
                with urllib.request.urlopen(req, timeout=5) as resp:
                    raise CaseError(f"{path} 应 400，实得 {resp.status}")
            except urllib.error.HTTPError as e:
                body = json.loads(e.read().decode("utf-8"))
                expect(e.code == 400 and _b62_v2e(body, "invalid_args")
                       and key in (body["error"]["message"] + str(body["error"].get("details"))),
                       f"{path} 应 400 invalid_args 且详情含 {key}：实得 {e.code} {body}")
        # 守卫后线程池必须存活：同连接面再发一请求（reset 过即 ConnectionError）
        req = urllib.request.Request(f"http://127.0.0.1:{port}/api/health")
        with urllib.request.urlopen(req, timeout=5) as resp:
            expect(resp.status == 200, "守卫后 health 应仍 200")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）




def case_b15_addr_free(env: Env) -> None:
    """V-2-1/2/3（R-2）：收件人自由寻址——id@ns 跨 Space 直发 / 错误四分 /
    裸 id 本 Space 与唯一自动定位回归（D-16 首 @ 切分不变量）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    import sqlite3
    import urllib.error
    import urllib.request

    def post(port: int, payload: dict) -> tuple[int, dict]:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/send",
            data=json.dumps(payload).encode("utf-8"),
            headers=_auth_headers(port, {"Content-Type": "application/json",
                                         "X-WebUI": "1",
                                         "Origin": f"http://127.0.0.1:{port}"}))
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode("utf-8"))

    # 收件席（跨 Space 显式寻址目标）+ 本 Space 裸 id 回归目标 + 双 ns 同名歧义源
    rc, _, _ = env.register("w-addr-b", ns="webui-nsb")
    expect(rc == 0, "register w-addr-b 失败")
    cfg_b = _cfg_of(env, "w-addr-b", ns="webui-nsb")
    rc, _, _ = env.register("w-addr-local", ns="mqtt-agent")
    expect(rc == 0, "register w-addr-local 失败")
    _seed_card(env, "mqtt-agent", "w-addr-local")
    for dup_ns in ("webui-nsb", "webui-nsc"):
        rc, _, _ = env.register("w-addr-dup", ns=dup_ns)
        expect(rc == 0, f"register w-addr-dup@{dup_ns} 失败")
        _seed_card(env, dup_ns, "w-addr-dup")
    # P2-①（coord 互审 06319c93）：首 @ 切分不变量两腿——ns 含 @ / 嵌套 ns。
    rc, _, _ = env.register("w-addr-nest", ns="webui-nsa/b")
    expect(rc == 0, "register w-addr-nest（嵌套 ns）失败")
    _seed_card(env, "webui-nsa/b", "w-addr-nest")

    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _spawn_webui_port(env, port=port)
    pull_out = env.tmp / "w-addr-b-rx.log"
    pull_p = spawn_receiver(env, cfg_b, timeout="20", out_path=pull_out)
    wait_online(env, cfg_b, "w-addr-b")
    try:
        _wait_card_archived(port, "webui-nsb", "w-addr-b")
        _wait_card_archived(port, "mqtt-agent", "w-addr-local")
        _wait_card_archived(port, "webui-nsb", "w-addr-dup")
        _wait_card_archived(port, "webui-nsc", "w-addr-dup")
        _wait_card_archived(port, "webui-nsa/b", "w-addr-nest")

        # 1) 显式 id@ns 跨 Space 直发 → 200 + 对端 pull/inbox 实收
        st, body = post(port, {"ns": "mqtt-agent", "to": "w-addr-b@webui-nsb",
                               "body": "b15-addr-cross"})
        expect(st == 200 and body.get("msg_id"),
               f"id@ns 跨 Space 直发应 200+msg_id：{st} {body}")
        pull_p.wait(timeout=15)
        ptext = pull_out.read_text(encoding="utf-8", errors="replace")
        expect("b15-addr-cross" in ptext and "webui-gateway" in ptext,
               f"对端 pull 应收到跨 Space 信（from=webui-gateway）：{ptext[:400]}")
        inbox = env.data_root / "webui-nsb" / cfg_b.stem / "inbox.db"
        expect(inbox.is_file(), f"对端 inbox.db 应存在：{inbox}")
        con = sqlite3.connect(f"file:{inbox}?mode=ro", uri=True)
        try:
            n = con.execute("SELECT COUNT(*) FROM messages"
                            " WHERE body=? AND via='inbox'",
                            ("b15-addr-cross",)).fetchone()[0]
        finally:
            con.close()
        expect(n == 1, f"对端 inbox.db 应落 1 行跨 Space 信，实得 {n}")

        # 1b) v2 严格 ns：含 @ 的 ns 无法构成合法 v2 topic ⇒ 400 bad-format
        st, body = post(port, {"ns": "mqtt-agent", "to": "w-addr-at@webui-ns@x",
                               "body": "b15-at"})
        expect(st == 400 and _b62_v2e(body, "invalid_args", "bad-format"),
               f"ns 含 @ 应 400 invalid_args（bad-format）：{st} {body}")
        # 1c) P2-① 嵌套 ns（a/b）直达
        st, body = post(port, {"ns": "mqtt-agent", "to": "w-addr-nest@webui-nsa/b",
                               "body": "b15-nest"})
        expect(st == 200 and body.get("ns") == "webui-nsa/b",
               f"嵌套 ns 应直达：{st} {body}")

        # 2) 错误四分：400 bad-format / 409 no-card / 409 ambiguous / ns 非法=400
        for bad_to in ("Bad_ID", "w-addr-b@web ui", "@webui-nsb", "w-addr-b@"):
            st, body = post(port, {"ns": "mqtt-agent", "to": bad_to, "body": "x"})
            expect(st == 400 and _b62_v2e(body, "invalid_args", "bad-format"),
                   f"非法收件人 {bad_to!r} 应 400 invalid_args（bad-format）：{st} {body}")
        st, body = post(port, {"ns": "mqtt-agent", "to": "w-addr-b@web+ui", "body": "x"})
        expect(st == 400 and _b62_v2e(body, "invalid_args", "bad-format"),
               f"ns 含 + 应 400 invalid_args（bad-format）：{st} {body}")
        st, body = post(port, {"ns": "mqtt-agent", "to": "ghost@webui-nsb", "body": "x"})
        expect(st == 404 and _b62_v2e(body, "not_found", "no-card"),
               f"不存在的显式目标应 404 not_found（原 no-card）：{st} {body}")
        st, body = post(port, {"ns": "mqtt-agent", "to": "w-addr-dup", "body": "x"})
        expect(st == 409 and _b62_v2e(body, "ambiguous_target", "ambiguous"),
               f"双 ns 同名裸 id 应 409 ambiguous_target（原 ambiguous）：{st} {body}")
        expect(sorted((body["error"].get("details") or {}).get("candidates") or []) == ["webui-nsb", "webui-nsc"],
               f"歧义 details 应返回候选 ns 清单：{body}")

        # 3) 回归：裸 id 本 Space 命中；显式 id@ns 跳过唯一性猜步直达指定 ns
        st, body = post(port, {"ns": "mqtt-agent", "to": "w-addr-local",
                               "body": "b15-local"})
        expect(st == 200 and body.get("msg_id"),
               f"本 Space 裸 id 应 200：{st} {body}")
        st, body = post(port, {"ns": "mqtt-agent", "to": "w-addr-dup@webui-nsc",
                               "body": "b15-dup-c"})
        expect(st == 200 and body.get("msg_id") and body.get("ns") == "webui-nsc",
               f"显式 id@ns 应跳过歧义猜步并投递指定 ns：{st} {body}")

        # 4) P2-② reply_to 分支：非空 to 必须过 id 词表（复合串 → 400）
        st, body = post(port, {"ns": "mqtt-agent", "to": "w-addr-local",
                               "body": "b15-reply-anchor"})
        anchor = body.get("msg_id")
        expect(st == 200 and anchor, f"锚点信应发送成功：{st} {body}")
        st, body = post(port, {"ns": "mqtt-agent", "to": "w-addr-b@webui-nsb",
                               "body": "x", "reply_to": anchor})
        expect(st == 400 and _b62_v2e(body, "invalid_args", "bad-format"),
               f"reply_to 分支复合 to 应 400 invalid_args（bad-format）：{st} {body}")
    finally:
        p.terminate()




def case_webui_confirm_door(env: Env) -> None:
    """Ctrl+Enter 确认门：DOM stub 真跑 compose.js——编辑态 Ctrl+Enter 推进二次确认步且不发送，确认态才发送。"""
    header = (
        "import path from 'node:path';\n"
        "import { pathToFileURL } from 'node:url';\n"
        f"const JS_DIR = {json.dumps(str(ASSETS_DIR / 'js'))};\n"
        + B69_DOM_STUB_JS + "\n"
    )
    r = _b69_run_node(env, "confirm-door", header + r'''const composeMod = await import(pathToFileURL(path.join(JS_DIR, 'compose.js')).href);
const { state } = await import(pathToFileURL(path.join(JS_DIR, 'runtime.js')).href);
state.health = { pool: [{ id: 'webui-gateway', ns: 'public' }] };
const failures = [];
function check(c, m) { if (!c) failures.push(m); }
let __sent = [];
globalThis.fetch = async (url, opts) => {
  const u = String(url || '');
  if (u.includes('api/send')) {
    let body = {};
    try { body = JSON.parse((opts && opts.body) || '{}'); } catch { /* ignore */ }
    __sent.push(body);
    return {
      ok: true, status: 200,
      text: async () => JSON.stringify({ msg_id: 'sent-1' }),
      headers: { get: () => null },
    };
  }
  return { ok: true, status: 200, text: async () => '{}', headers: { get: () => null } };
};
function findNode(root, pred) {
  if (pred(root)) return root;
  for (const c of root.children) {
    const h = findNode(c, pred);
    if (h) return h;
  }
  return null;
}
function deepText(n) {
  let s = n._text || '';
  for (const c of n.children) s += deepText(c);
  return s;
}
const seats = [{ id: 'b9-peer', ns: 'ns1', kind: 'ai', worktree: 'wt1' }];
await composeMod.openCompose({ ns: 'ns1', to: 'b9-peer', replyTo: '',
  replyMessage: null, seats });
const root = document.getElementById('modal-root');
const body = root.querySelector('.modal__body');
const foot = root.querySelector('.modal__foot');
check(body && foot, '未打开 compose 二次确认弹窗');
if (body && foot) {
  const textarea = findNode(body, (n) => n._tag === 'textarea');
  check(textarea != null, '未找到正文输入框');
  if (textarea) {
    textarea.value = 'confirm-door body';
    for (const h of textarea._handlers.input || []) await h({});
    const ev = {
      key: 'Enter', ctrlKey: true, metaKey: false,
      prevented: false, stopped: false,
      preventDefault() { this.prevented = true; },
      stopPropagation() { this.stopped = true; },
    };
    for (const h of textarea._handlers.keydown || []) h(ev);
    await new Promise((r) => setTimeout(r, 20));
    const ct = deepText(body);
    for (const elem of ['收件人', '工作副本', '身份', '发信身份']) {
      check(ct.includes(elem), '二次确认卡缺要素 ' + elem + '：' + JSON.stringify(ct.slice(0, 300)));
    }
    check(ev.prevented && ev.stopped,
      'Ctrl+Enter 未 preventDefault/stopPropagation 阻止冒泡穿透');
    check(__sent.length === 0, '编辑态 Ctrl+Enter 冒泡穿透直接发送');
    const send = findNode(foot, (n) => n._tag === 'button' && n._text === '确认发送');
    check(send != null, '二次确认卡缺确认发送按钮');
    if (send) {
      for (const h of send._handlers.click || []) {
        await h({ preventDefault() {}, stopPropagation() {} });
      }
      await new Promise((r) => setTimeout(r, 20));
    }
    check(__sent.length === 1 && __sent[0].body === 'confirm-door body',
      '确认发送未发出预期请求：' + JSON.stringify(__sent));
  }
}
console.log('__B69_CONFIRM_DOOR__=' + JSON.stringify({ ok: failures.length === 0, failures }));
process.exit(0);''')
    res = _b69_js_result(r.stdout, "__B69_CONFIRM_DOOR__=")
    expect(res.get("ok") is True,
           f"Ctrl+Enter 二次确认门 DOM 行为断言失败：{res.get('failures')}")
