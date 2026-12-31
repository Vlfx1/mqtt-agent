"""b59-bus-safety：批59 T1 收件与持久化安全止血验收格（V-1-1 / V-1-2 / V-1-3 + L3 返工复现）。

实线口径：跑在真实 Mosquitto scratch broker + 真实 paho 2.1 客户端上；锁库用第二连接
`BEGIN IMMEDIATE` 持真实 SQLite 写锁（不改生产 busy_timeout=300ms 默认值），supervisor 重连用
Event 门控在解锁之后执行，「失败期 `_send_puback` == 0」不依赖墙钟竞态；同步以事件/间谍计数收敛。
"""
from __future__ import annotations

import hashlib, json, os, re, shutil, socket, sqlite3, subprocess
import sys, threading, time, uuid
from pathlib import Path
from types import SimpleNamespace as NS

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix import db_seed as ds  # noqa: E402
from matrix.core import expect  # noqa: E402
from matrix.paths import APP_DIR  # noqa: E402

_M = None


def _mods():
    """延迟导入生产模块（避免 registry 收集期副作用）。"""
    global _M
    if _M is None:
        app = str(APP_DIR)
        if app not in sys.path:
            sys.path.insert(0, app)
        import common_proto as proto, common_store as cs, store_migrate as sm
        import mqtt_conn as mc, bus_receiver as ar
        import bus_ops as bo, webui_archive as wa
        from common_proto import task_result_topic
        from common_config import Config
        from paho.mqtt.packettypes import PacketTypes
        from paho.mqtt.properties import Properties
        _M = NS(proto=proto, cs=cs, sm=sm, mc=mc, ar=ar, bo=bo, wa=wa,
                task_result_topic=task_result_topic, Config=Config,
                PacketTypes=PacketTypes, Properties=Properties)
    return _M


def _wait_until(pred, timeout: float = 8.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.03)
    return bool(pred())


def _msg(mid: str, sender: str, to: str, body: str = "hi") -> dict:
    return {"id": mid, "from": sender, "to": to, "body": body,
            "ts": "2026-12-25T19:00:00+00:00", "kind": "notice"}


def _shutdown_clients(*clients) -> None:
    for c in clients:
        for action in (c.disconnect, c.loop_stop):
            try:
                action()
            except Exception:
                pass


def _err_of(fn):
    try:
        fn()
        return None
    except Exception as exc:  # noqa: BLE001
        return exc


def _sub_ok(client, topic: str) -> None:
    ev = threading.Event()
    prev = client.on_subscribe
    client.on_subscribe = lambda *a: (ev.set(), prev(*a) if callable(prev) else None)
    try:
        client.subscribe(topic, qos=1)
        expect(ev.wait(5), f"订阅 SUBACK 超时：{topic}")
    finally:
        client.on_subscribe = prev


def _connect_ok(m, client, cfg, **kw):
    r = m.mc.connect_and_wait(client, cfg, timeout=6.0, **kw)
    expect(r.ok, f"连接 broker 失败：{r}")
    return r


# ───────────────────────────────────────────── V-1-3：daemon_client_id


def _leg_v13() -> None:
    m = _mods()
    ns1, ns2, aid = "b59-ns-alpha", "b59-ns-beta", "shared-seat"
    d1 = m.Config(namespace=ns1, agent_id=aid).daemon_client_id
    d2 = m.Config(namespace=ns2, agent_id=aid).daemon_client_id
    for ns, got in ((ns1, d1), (ns2, d2)):
        exp = f"agentd-{hashlib.sha256(ns.encode('utf-8')).hexdigest()[:8]}-{aid}"
        expect(got == exp and re.fullmatch(r"agentd-[0-9a-f]{8}-shared-seat", got) is not None,
               f"daemon_client_id 非确定性 sha256 公式/形状：{got} != {exp}")
        expect(1 <= len(got.encode("utf-8")) <= 65535 and all(
            c.isalnum() or c in "-_" for c in got), f"daemon_client_id 非法字符/长度：{got}")
    expect(d1 != d2, f"同名不同 ns 的 daemon_client_id 撞车：{d1}")
    code = ("import sys; from common_config import Config; "
            "print(Config(namespace=sys.argv[1], agent_id=sys.argv[2]).daemon_client_id)")
    outs = []
    for seed in ("1", "987654321"):
        env = dict(os.environ, PYTHONPATH=str(APP_DIR), PYTHONDONTWRITEBYTECODE="1", PYTHONHASHSEED=seed)
        r = subprocess.run([sys.executable, "-B", "-c", code, ns1, aid],
                           capture_output=True, text=True, timeout=20, env=env)
        expect(r.returncode == 0, f"子进程读取 daemon_client_id 失败：{r.stderr}")
        outs.append(r.stdout.strip())
    expect(outs == [d1, d1], f"跨进程/跨 PYTHONHASHSEED 两次读取不一致：{outs} vs {d1}")
    from common_config import MQTT_AGENT_VERSION
    expect(bool(MQTT_AGENT_VERSION), f"版本锚为空：{MQTT_AGENT_VERSION}")


# ───────────────────────────────────────────── V-1-1：ResponseTopic 与 inbox 解析


class _RecClient:
    def __init__(self) -> None:
        self.sent: list = []

    def publish(self, topic, payload, qos=0, properties=None):
        self.sent.append((topic, payload, qos, properties))
        return NS(rc=0, mid=len(self.sent), wait_for_publish=lambda timeout=None: True)


def _raw_with_props(rt=None, corr=None):
    props = NS()
    if rt is not None:
        props.ResponseTopic = rt
    if corr is not None:
        props.CorrelationData = corr
    return NS(properties=props, topic="ignored/topic", qos=1, mid=1)


def _leg_v11_unit() -> None:
    m = _mods()
    ns, other_ns, third_ns = "b59v11", "b59v11-peer", "b59v11-third"
    cfg = m.Config(host="127.0.0.1", port=1883, namespace=ns, agent_id="seat-rx")
    sender, orig = "seat-tx", _msg("a" * 32, "seat-tx", "seat-rx")
    _enc = lambda n: n.replace("/", "%2F")
    expected_results = f"v2/local/{_enc(ns)}/tasks/{sender}/results"
    bad_rts = ["#", "+/tasks/x/inbox", f"{ns}/tasks/{sender}/inbox",
               f"{ns}/tasks/other-seat/inbox", f"{other_ns}/tasks/{sender}/inbox",
               f"{ns}/tasks/another-msg-id/result", f"{other_ns}/tasks/another-msg-id/result",
               f"{third_ns}/tasks/{orig['id']}/result", "$SYS/broker/clients",
               f"v2/local/{_enc(ns)}/tasks/{sender}/results-extra",
               "bad\x01topic", "a" * 300, "", 123]
    for rt in bad_rts:
        rec = _RecClient()
        m.ar.publish_reply(rec, cfg, _raw_with_props(rt, b"c-bad"), orig, f"ack:{orig['id']}")
        expect(len(rec.sent) == 1, f"非法 ResponseTopic 未产生回执：{rt!r}")
        topic, payload, qos, props = rec.sent[0]
        expect(topic == expected_results, f"非法 ResponseTopic={rt!r} 未回落 results_topic（实发 {topic}）")
        body = json.loads(payload)
        expect(body.get("kind") == "ack" and body.get("reply_to") == orig["id"], f"回落回执信封错：{body}")
        expect(props is not None and props.CorrelationData == b"c-bad", "回落回执未回带 CorrelationData")
    ok_rt = f"v2/local/{_enc(ns)}/tasks/{orig['id']}/result"
    rec_ok = _RecClient()
    m.ar.publish_reply(rec_ok, cfg, _raw_with_props(ok_rt, b"c-ok"), orig, f"ack:{orig['id']}")
    expect(rec_ok.sent and rec_ok.sent[0][0] == ok_rt, f"合法 task_result ResponseTopic 被误拒：{rec_ok.sent}")
    orig_x = dict(orig, from_ns=other_ns)
    ok_x, evil_x = _RecClient(), _RecClient()
    m.ar.publish_reply(ok_x, cfg, _raw_with_props(f"v2/local/{_enc(other_ns)}/tasks/{orig['id']}/result"),
                       orig_x, f"ack:{orig['id']}")
    expect(ok_x.sent[0][0] == f"v2/local/{_enc(other_ns)}/tasks/{orig['id']}/result", f"跨 ns 发件方 task_result 被误拒：{ok_x.sent}")
    m.ar.publish_reply(evil_x, cfg, _raw_with_props(f"v2/local/{_enc(third_ns)}/tasks/{orig['id']}/result"),
                       orig_x, f"ack:{orig['id']}")
    expect(evil_x.sent[0][0] == f"v2/local/{_enc(other_ns)}/tasks/{sender}/results", f"第三方 ns 重定向未拒并回落：{evil_x.sent}")

    peer_id = "peer-card"
    expected_inbox = f"v2/local/{_enc(ns)}/tasks/{peer_id}/inbox"
    expect(m.bo._resolve_inbox(cfg, peer_id, {"card": {"endpoints": {"inbox": expected_inbox}}}) == expected_inbox,
           "合法 endpoints.inbox 被误拒")
    for bad_ep in (f"v2/local/{_enc(ns)}/tasks/other/inbox", f"v2/local/{_enc(ns)}/tasks/{peer_id}/results",
                   f"v2/local/{_enc(ns)}/tasks/{peer_id}/inbox/sub", f"v2/local/{_enc(other_ns)}/tasks/{peer_id}/inbox", f"{ns}/tasks/{peer_id}/inbox", "#", "+", "mqtt://evil", ""):
        card = {"endpoints": {"inbox": bad_ep}}
        got = m.bo._resolve_inbox(cfg, peer_id, {"card": card})
        expect(got is None and (got or expected_inbox) == expected_inbox,
               f"_resolve_inbox 未拒绝错配 inbox 并回落规则：{bad_ep} -> {got}")

    # 批66：原 agentc_crossns 跨 ns 路由腿随模块退役移除；上方 _resolve_inbox 防错配与 publish_reply 白名单断言保留


def _leg_v11_live(env, root: Path) -> None:
    m = _mods()
    ns = f"b59live{uuid.uuid4().hex[:6]}"
    cfg_rx = m.Config(host="127.0.0.1", port=env.port, namespace=ns, agent_id="seat-rx")
    cfg_tx = m.Config(host="127.0.0.1", port=env.port, namespace=ns, agent_id="seat-tx")
    store_rx, store_tx = m.cs.Store(root / "v11-rx.db"), m.cs.Store(root / "v11-tx.db")
    rx = m.mc.make_client(cfg_rx, client_id=f"b59-rx-{uuid.uuid4().hex[:8]}", manual_ack=True, reconnect_on_failure=False)
    tx = m.mc.make_client(cfg_tx, client_id=f"b59-tx-{uuid.uuid4().hex[:8]}", reconnect_on_failure=False)
    rx_got, rx_log, tx_acks = [], [], []

    def rx_handler(client, userdata, msg):
        obj = json.loads(msg.payload.decode("utf-8"))
        store_rx.add(obj)
        rx_got.append(str(obj.get("id")))
        m.ar.publish_reply(client, cfg_rx, msg, obj, f"ack:{obj['id']}")

    def tx_on_message(client, userdata, msg):
        tx_acks.append((msg.topic, json.loads(msg.payload.decode("utf-8")),
                        getattr(msg.properties, "CorrelationData", None)))

    rx.on_message = rx_handler
    tx.on_message = tx_on_message
    sup_rx = m.ar.attach_manual_ack(rx, rx_handler, connect_fn=lambda: False, on_log=rx_log.append)
    tx.on_message = tx_on_message
    try:
        _connect_ok(m, rx, cfg_rx, clean_start=True)
        inb = f"v2/local/{ns}/tasks/seat-rx/inbox"
        _sub_ok(rx, inb)
        _connect_ok(m, tx, cfg_tx, clean_start=True)

        # ② 合法 send --ack 正向回执（task_result_topic + CorrelationData）闭合 pending
        m1 = _msg(uuid.uuid4().hex, "seat-tx", "seat-rx", "positive --ack")
        ack_topic = m.task_result_topic(cfg_tx, m1["id"])
        _sub_ok(tx, ack_topic)
        store_tx.record_pending(m1["id"], "seat-rx", m1["body"])
        p1 = m.Properties(m.PacketTypes.PUBLISH)
        p1.ResponseTopic, p1.CorrelationData = ack_topic, b"corr-positive-1"
        tx.publish(inb, json.dumps(m1).encode(), qos=1, properties=p1).wait_for_publish(5)
        expect(_wait_until(lambda: any(t == ack_topic and d.get("reply_to") == m1["id"] for t, d, _ in tx_acks), 8),
               f"合法 send --ack 未在 task_result_topic 收到回执：{tx_acks}")
        ga = [x for x in tx_acks if x[0] == ack_topic and x[1].get("reply_to") == m1["id"]][0]
        expect(ga[1].get("body") == f"ack:{m1['id']}" and ga[2] == b"corr-positive-1", f"回执内容/Corr 不符：{ga}")
        closed_n = store_tx.confirm_pending([m1["id"]])
        row = store_tx.db.execute("SELECT confirmed_at FROM pending_outbox WHERE msg_id=?", (m1["id"],)).fetchone()
        expect(closed_n == 1 and row is not None and row[0] is not None, f"--ack 未闭合 pending：{closed_n},{row}")

        # ① 他人 inbox / $SYS 越权 ResponseTopic 注入回落 results_topic 且连接持续在线可收发
        # （"#" 会被 Mosquitto 按 MQTT-3.3.2-15 在入口以 protocol error 踢发布方，故 "#" 在单元层精确覆盖）
        results_sub = f"v2/local/{ns}/tasks/seat-tx/results"
        _sub_ok(tx, results_sub)
        victim_inbox = f"v2/local/{ns}/tasks/other-victim/inbox"
        spy_got = []
        spy = m.mc.make_client(cfg_tx, client_id=f"b59-spy-{uuid.uuid4().hex[:8]}", reconnect_on_failure=False)
        spy.on_message = lambda _c, _u, msg: spy_got.append(msg.topic)
        try:
            _connect_ok(m, spy, cfg_tx, clean_start=True)
            _sub_ok(spy, victim_inbox)
            for label, rt, corr in (("victim-inbox", victim_inbox, b"corr-evil-inbox"),
                                    ("dollar-sys", "$SYS/broker/clients", None)):
                mk = _msg(uuid.uuid4().hex, "seat-tx", "seat-rx", f"evil {label}")
                pp = m.Properties(m.PacketTypes.PUBLISH)
                pp.ResponseTopic = rt
                if corr is not None:
                    pp.CorrelationData = corr
                tx.publish(inb, json.dumps(mk).encode(), qos=1, properties=pp).wait_for_publish(5)
                expect(_wait_until(lambda: any(
                    t == results_sub and d.get("reply_to") == mk["id"] for t, d, _ in tx_acks), 8),
                    f"{label} 越权 ResponseTopic 未回落标准 results_topic：{tx_acks}")
                ea = [x for x in tx_acks if x[0] == results_sub and x[1].get("reply_to") == mk["id"]][0]
                expect(ea[1].get("body") == f"ack:{mk['id']}" and ea[2] == corr, f"{label} 回落回执不符：{ea}")
                expect(rx.is_connected() and tx.is_connected(), f"{label} 注入后 broker 连接断开")
                expect(spy_got == [], f"回执被错误投递到他人 inbox：{spy_got}")
            m3 = _msg(uuid.uuid4().hex, "seat-tx", "seat-rx", "post-attack roundtrip")
            tx.publish(inb, json.dumps(m3).encode(), qos=1).wait_for_publish(5)
            expect(_wait_until(lambda: any( t == results_sub and d.get("reply_to") == m3["id"] for t, d, _ in tx_acks), 8), "越权注入后连接无法正常收发后续回执")
            expect(_wait_until(lambda: len(set(rx_got)) >= 4 and {m1["id"], m3["id"]} <= set(rx_got), 5),
                   f"接收端未收齐全部 4 封测试信：{rx_got}")
            expect(spy_got == [], f"他人 inbox 间谍收到非预期投递：{spy_got}")
        finally:
            _shutdown_clients(spy)
        expect(sup_rx.reconnects == 0 and not sup_rx._stop.is_set() and rx.is_connected(),
               f"正常收件触发非预期重连：{sup_rx.reconnects}, {rx_log}")
    finally:
        sup_rx.stop()
        _shutdown_clients(rx, tx)
        store_rx.close()
        store_tx.close()


# ───────────────────────────────────────────── V-1-2①：真实锁库拒 ack 与解锁重投落库


def _lock_wire_scenario(env, root: Path, kind: str) -> None:
    m = _mods()
    ns = f"b59lk{kind}{uuid.uuid4().hex[:5]}"
    cfg = m.Config(host="127.0.0.1", port=env.port, namespace=ns, agent_id="me")
    d = root / f"lock-{kind}"
    d.mkdir(parents=True, exist_ok=True)
    db_path = d / ("inbox.db" if kind == "inbox" else "archive.db")
    handle = m.cs.Store(db_path) if kind == "inbox" else m.wa.Archive(db_path)
    # P2-6：严禁测试改小 busy_timeout 掩盖真实阻塞——直接用生产默认 300ms 与 ≤2s 总预算
    try:
        expect(handle.db.execute("PRAGMA busy_timeout").fetchone()[0] == m.cs.BUSY_TIMEOUT_MS == 300,
               f"{kind} 生产默认 busy_timeout 非 300ms")
    except Exception:
        handle.close()
        raise

    topic = f"v2/local/{ns}/tasks/me/inbox"
    props = m.Properties(m.PacketTypes.CONNECT)
    props.SessionExpiryInterval = int(cfg.session_expiry_days * 86400)
    c = m.mc.make_client(cfg, client_id=f"b59-lk-{kind}-{uuid.uuid4().hex[:6]}",
                         manual_ack=True, reconnect_on_failure=False)
    puback_calls, ack_calls = [], []
    orig_puback, orig_ack = c._send_puback, c.ack
    c._send_puback = lambda mid: (puback_calls.append((time.monotonic(), mid)), orig_puback(mid))[1]
    c.ack = lambda mid, qos: (ack_calls.append((time.monotonic(), mid, qos)), orig_ack(mid, qos))[1]

    sub_ev, unlock_done, fail_seen, ok_seen = (threading.Event() for _ in range(4))
    c.on_subscribe = lambda *a: sub_ev.set()
    fail_puback_snapshot, connect_calls, success_ids, logs = [], [], [], []

    def handler(client, userdata, msg):
        obj = json.loads(msg.payload.decode("utf-8"))
        if kind == "inbox":
            handle.add(obj)
        else:
            handle.add_message(obj, ns=ns, topic=msg.topic, direction="in")
        success_ids.append(str(obj.get("id")))
        ok_seen.set()

    def connect_fn():
        connect_calls.append(1)
        if not unlock_done.wait(timeout=10.0):   # 门控：主线程确认 0 PUBACK 并解锁后才允许重连
            return False
        res = m.mc.connect_and_wait(c, cfg, keepalive=30, clean_start=False, properties=props, timeout=6.0)
        return bool(res.ok and c.is_connected())

    sup = m.ar.ReconnectSupervisor(c, connect_fn, on_log=logs.append, base_delay=0.2)

    def on_pe():
        fail_puback_snapshot.append(len(puback_calls))
        fail_seen.set()
        sup.request_reconnect()

    c.on_message = m.ar.wrap_manual_ack(handler, on_persist_error=on_pe, on_error=logs.append)
    pub = m.mc.make_client(cfg, client_id=f"b59-pub-{uuid.uuid4().hex[:8]}", reconnect_on_failure=False)
    locker = None
    try:
        _connect_ok(m, c, cfg, clean_start=False, properties=props)
        expect(c._manual_ack is True, f"{kind} manual_ack 未固定")
        c.subscribe(topic, qos=1)
        expect(sub_ev.wait(5), f"{kind} SUBACK 超时")
        locker = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
        locker.execute("PRAGMA busy_timeout=5000")
        locker.execute("BEGIN IMMEDIATE")
        locker.execute("CREATE TABLE IF NOT EXISTS _b59_lock_guard (x INTEGER)")
        _connect_ok(m, pub, cfg, clean_start=True)
        orig_msg = _msg(f"lock-{kind}-{uuid.uuid4().hex}", "sender-a", "me", f"payload-{kind}-must-survive")
        t_pub = time.monotonic()
        pub.publish(topic, json.dumps(orig_msg).encode(), qos=1).wait_for_publish(5)

        expect(fail_seen.wait(12), f"{kind} 锁库写失败未触发 PersistError 拒 ack 回调：logs={logs}")
        lock_fail_dt = time.monotonic() - t_pub
        expect(lock_fail_dt < 4.5,
               f"{kind} 锁库失败退出耗时 {lock_fail_dt:.2f}s 超 2s 预算可控窗（疑似单次 busy_timeout 仍 5s）")
        expect(fail_puback_snapshot == [0] and len(puback_calls) == 0 and ack_calls == [],
               f"{kind} 锁库写失败期出现 PUBACK：{len(puback_calls)}")
        locker.rollback()
        locker.close()
        locker = None
        expect(len(puback_calls) == 0, f"{kind} 解锁前已发生 PUBACK：{len(puback_calls)}")
        unlock_done.set()

        expect(ok_seen.wait(10), f"{kind} 解锁持久重连后原 QoS1 消息未重新处理落库：logs={logs}")
        expect(_wait_until(lambda: len(puback_calls) >= 1, 5), f"{kind} 成功落库后未发送 PUBACK")
        expect(sup.reconnects >= 1 and connect_calls, f"{kind} supervisor 未重连：{sup.reconnects}")
        expect(_wait_until(lambda: c.is_connected(), 5), f"{kind} 重连后未在线")
        time.sleep(0.15)
        expect(len(puback_calls) == 1 and len(ack_calls) == 1 and ack_calls[0][2] == 1,
               f"{kind} 全程 _send_puback 应精确 1 次（仅成功那次），实得 {len(puback_calls)}")
        col = "id" if kind == "inbox" else "msg_id"
        row = handle.db.execute(f"SELECT body FROM messages WHERE {col}=?", (orig_msg["id"],)).fetchone()
        expect(row is not None and row[0] == orig_msg["body"], f"{kind} 重投后未落库/正文丢：{row}")
        expect(success_ids.count(orig_msg["id"]) == 1, f"{kind} 成功落库次数异常：{success_ids}")
    finally:
        sup.stop()
        unlock_done.set()
        if locker is not None:
            try:
                locker.rollback()
            except Exception:
                pass
            locker.close()
        _shutdown_clients(c, pub)
        handle.close()
        handle.close()


# ───────────────────────────────────────────── V-1-2②：畸形入站丢弃并 ack，零重连风暴


def _leg_malformed_live(env) -> None:
    m = _mods()
    ns = f"b59mal{uuid.uuid4().hex[:6]}"
    cfg = m.Config(host="127.0.0.1", port=env.port, namespace=ns, agent_id="me")
    store = m.cs.Store(Path(env.tmp) / f"b59-mal-{uuid.uuid4().hex[:6]}.db")
    c = m.mc.make_client(cfg, client_id=f"b59-mal-{uuid.uuid4().hex[:6]}", manual_ack=True, reconnect_on_failure=False)
    pub = m.mc.make_client(cfg, client_id=f"b59-malp-{uuid.uuid4().hex[:6]}", reconnect_on_failure=False)
    connect_calls, logs, deliveries, pubacks, acks = [], [], [], [], []
    orig_puback, orig_ack = c._send_puback, c.ack
    c._send_puback = lambda mid: (pubacks.append(mid), orig_puback(mid))[1]
    c.ack = lambda mid, qos: (acks.append((mid, qos)), orig_ack(mid, qos))[1]

    def handler(client, userdata, msg):
        deliveries.append(bytes(msg.payload))
        obj = json.loads(msg.payload.decode("utf-8"))
        if not isinstance(obj, dict):
            raise ValueError("envelope not object")
        store.add(obj)
        if obj.get("boom"):
            raise RuntimeError("non-persist business boom")

    sup = m.ar.attach_manual_ack(c, handler, connect_fn=lambda: (connect_calls.append(1) or False), on_log=logs.append)
    topic = f"v2/local/{ns}/tasks/me/inbox"
    payloads = [b"\x00\xff{", b'{"broken":', b"[1,2,3]", b'"plain-string"',
                json.dumps({"from": "p", "body": "missing id"}).encode(),
                json.dumps(_msg("mal-boom-6", "p", "me", "boom") | {"boom": True}).encode(),
                json.dumps(_msg("mal-good-7", "p", "me", "still alive")).encode()]
    try:
        _connect_ok(m, c, cfg, clean_start=False)
        expect(c._manual_ack is True, "attach_manual_ack 未固定 manual_ack")
        _sub_ok(c, topic)
        _connect_ok(m, pub, cfg, clean_start=True)
        for pl in payloads:
            pub.publish(topic, pl, qos=1).wait_for_publish(5)
        n = len(payloads)
        expect(_wait_until(lambda: len(deliveries) == n and len(pubacks) == n, 10),
               f"畸形入站未全部消费并 PUBACK：{len(deliveries)}/{len(pubacks)} vs {n}, logs={logs}")
        expect(len(acks) == n and all(q == 1 for _, q in acks), f"非 PersistError ack 次数不符：{len(acks)} != {n}")
        expect(_wait_until(lambda: store.db.execute(
            "SELECT COUNT(*) FROM messages WHERE id='mal-good-7'").fetchone()[0] == 1, 5), "批次后正常消息未落库")
        expect(len(deliveries) == n and len(pubacks) == n, f"出现重投风暴：{len(deliveries)}/{len(pubacks)}")
        expect(sup.reconnects == 0 and connect_calls == [], f"畸形入站触发重连：{sup.reconnects}, {connect_calls}")
        expect(c.is_connected(), "畸形入站后客户端未在线")
    finally:
        sup.stop()
        _shutdown_clients(c, pub)
        store.close()


# ───────────────────────────────────────────── V-1-2③：8 线程并发迁移写与 close 幂等、migrate=False


def _leg_concurrency_and_migrate_false(root: Path) -> None:
    m = _mods()
    db_path = root / "conc8" / "fresh-inbox.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    barrier, errs, errs_lock = threading.Barrier(8), [], threading.Lock()

    def worker(tid: int) -> None:
        try:
            barrier.wait(timeout=15)
            st = m.cs.Store(db_path, migrate=True)
            try:
                bt = st.db.execute("PRAGMA busy_timeout").fetchone()[0]
                if bt != m.cs.BUSY_TIMEOUT_MS:
                    raise AssertionError(f"连接 busy_timeout 非 {m.cs.BUSY_TIMEOUT_MS}：{bt}")
                for i in range(3):
                    st.add(_msg(f"thr{tid}-{i}", "peer", "me", f"t{tid}m{i}"))
            finally:
                st.close()
                st.close()
        except Exception as exc:  # noqa: BLE001
            with errs_lock:
                errs.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    expect(not any(t.is_alive() for t in threads), "8 线程并发首启超时未收敛（疑似死锁）")
    op_errs = [e for e in errs if isinstance(e, sqlite3.OperationalError)]
    expect(not op_errs and not errs, f"8 线程并发首启/写/close 异常：{[repr(e) for e in errs[:3]]}")
    chk = m.cs.Store(db_path)
    try:
        cnt = chk.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        expect(cnt == 24, f"8 线程×3 写入应共 24 行，实得 {cnt}")
    finally:
        chk.close()
        chk.close()
    with m.cs.Store(db_path) as cm:
        cm.add(_msg("ctx-row", "peer", "me", "ctx"))
    expect(isinstance(_err_of(lambda: cm.add(_msg("after-close", "peer", "me", "x"))),
                      sqlite3.ProgrammingError), "__exit__ 未关闭底层 SQLite 连接")

    legacy = root / "legacy-nowal.db"
    con = sqlite3.connect(str(legacy))
    con.execute("PRAGMA journal_mode=DELETE")
    con.execute("CREATE TABLE legacy_only (x INTEGER)")
    ds.raw_sql(con, "INSERT INTO legacy_only VALUES (7)", reason="legacy-nowal-fixture")
    con.close()

    def snap(p: Path):
        hdr_ver = p.read_bytes()[:100][18:20]
        ro = sqlite3.connect(p.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
        try:
            master = ro.execute("SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name").fetchall()
        finally:
            ro.close()
        return hdr_ver, master, hashlib.sha256(p.read_bytes()).hexdigest(), {
            q.name for q in p.parent.iterdir() if q.name.startswith(p.name)}

    s0 = snap(legacy)
    expect(s0[0] == b"\x01\x01", f"legacy 夹具非非 WAL 模式：{s0[0]}")
    st0 = m.cs.Store(legacy, migrate=False)
    bt_nm = st0.db.execute("PRAGMA busy_timeout").fetchone()[0]
    st0.close()
    expect(bt_nm == m.cs.BUSY_TIMEOUT_MS, f"migrate=False busy_timeout 非 {m.cs.BUSY_TIMEOUT_MS}：{bt_nm}")
    with m.cs.Store(legacy, migrate=False):
        pass
    expect(snap(legacy) == s0, "migrate=False 改动了非 WAL 库（journal/DDL/sha256/文件集任一变化）")

    wal_db = root / "conc8" / "fresh-inbox.db"
    sw0 = snap(wal_db)
    stw = m.cs.Store(wal_db, migrate=False)
    stw.add(_msg("nowal-ddl-check", "peer", "me", "no ddl"))
    stw.close()
    sw1 = snap(wal_db)
    expect(sw0[0] == b"\x02\x02" and sw1[0] == b"\x02\x02" and sw0[1] == sw1[1],
           "WAL 库 migrate=False 发生 journal 模式或 DDL 变化")

    specs = ( ("_ensure_kind_column", "messages", ("kind",)), ("_ensure_full_body_column", "pending_outbox", ("full_body",)), ("_ensure_from_ns_column", "messages", ("from_ns",)), ("_ensure_delivered_column", "messages", ("delivered_at",)), ("_ensure_explicit_column", "pending_outbox", ("explicit",)), ("_ensure_settle_columns", "pending_outbox", ("settle_at", "settle_evidence", "settle_source")), ("_ensure_pending_phase_columns", "pending_outbox", ("replied_at", "reply_msg_id", "kind")), )

    class _FlakyCon:
        def __init__(self, con, fails):
            self.con, self.fails, self.alters = con, fails, 0
        def execute(self, sql, *args):
            if sql.lstrip().upper().startswith("ALTER TABLE"):
                self.alters += 1
                if self.fails > 0 or self.fails == -1:
                    if self.fails > 0:
                        self.fails -= 1
                    raise sqlite3.OperationalError("database is locked")
            return self.con.execute(sql, *args)
        def commit(self):
            self.con.commit()

    def _legacy_mig_db(tag):
        p = root / f"mig-retry-{tag}-{uuid.uuid4().hex[:6]}.db"
        c = sqlite3.connect(str(p))
        c.execute("CREATE TABLE messages (id TEXT PRIMARY KEY, received_at TEXT, read INTEGER)")
        c.execute("CREATE TABLE pending_outbox (msg_id TEXT PRIMARY KEY)")
        c.commit()
        return c

    for idx, (fname, table, cols) in enumerate(specs):
        fn = getattr(m.sm, fname)
        con = _legacy_mig_db(f"ok{idx}")
        flaky = _FlakyCon(con, 3)
        sleeps: list[float] = []
        fn(flaky, sleep=sleeps.append)
        got = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
        expect(set(cols) <= got and len(sleeps) == 3 and all(s == 0.05 for s in sleeps) and flaky.alters == 3 + len(cols), f"{fname} 迁移重试未收敛：缺列={set(cols) - got} sleeps={sleeps} alters={flaky.alters}")
        con.close()
        con2 = _legacy_mig_db(f"bad{idx}")
        flaky2 = _FlakyCon(con2, -1)
        sleeps2: list[float] = []
        err = _err_of(lambda: fn(flaky2, sleep=sleeps2.append))
        expect(isinstance(err, sqlite3.OperationalError) and flaky2.alters == 50 and len(sleeps2) == 50 and "50" in str(err), f"{fname} 持续锁库未在默认 50 次有界退出：alters={flaky2.alters} err={err!r}")
        con2.close()

    import webui_gateway as _wgate, webui_delivery as _wdel
    expect(callable(getattr(_wgate, "attach_manual_ack", None)),
           "webui_gateway 未接 attach_manual_ack")
    got_ack, acked, flags = [], [], []
    gcli = NS(manual_ack_set=lambda v: flags.append(v),
              ack=lambda mid, qos: acked.append((mid, qos)))
    gsup = _wgate.attach_manual_ack(gcli, lambda c, u, msg: got_ack.append(msg.mid),
                                    connect_fn=lambda: False, on_log=lambda *a: None)
    try:
        gcli.on_message(gcli, None, NS(mid=11, qos=1, topic="t"))
    finally:
        gsup.stop()
    expect(flags == [True] and got_ack == [11] and acked == [(11, 1)],
           f"gateway attach_manual_ack 未固定 manual_ack/回执：{flags} {got_ack} {acked}")
    from common_proto import PersistError as _PE

    class _D1:
        def _on_message_inner(self, *a):
            raise _PE("store boom")

    class _D2:
        def _on_message_inner(self, *a):
            raise RuntimeError("non-persist")

    perr = _err_of(lambda: _wdel.DeliveryMixin._on_message(_D1(), None, None, None))
    expect(isinstance(perr, _PE), f"webui_delivery 吞掉了 PersistError：{perr!r}")
    _wdel.DeliveryMixin._on_message(_D2(), None, None, NS(topic="t"))


# ───────────────────────────────────────────── L3 返工复现：P1-2 / P2-5 / P1-3 / P1-4


class _FakeSupClient:
    is_connected = lambda self: True
    disconnect = loop_stop = lambda self: None


def _leg_supervisor_trigger_and_stop_race() -> None:
    m = _mods()
    # P1-2：重连 _cycle 执行期间新触发 request_reconnect() 不得在成功后丢失
    calls: list[int] = []
    second_cycle = threading.Event()
    holder: dict = {}

    def connect_fn():
        calls.append(1)
        if len(calls) == 1:
            holder["sup"].request_reconnect()   # 模拟重连进行期间新消息 PersistError 再次触发重连
        elif len(calls) == 2:
            second_cycle.set()
        return True

    sup = m.ar.ReconnectSupervisor(_FakeSupClient(), connect_fn, base_delay=0.05)
    holder["sup"] = sup
    sup.request_reconnect()
    expect(second_cycle.wait(5), f"重连期间新 request_reconnect 被吞掉（connect_fn 仅调用 {len(calls)} 次）")
    expect(sup.reconnects >= 2, f"第二轮重连未计入 reconnects：{sup.reconnects}")
    sup.stop()
    expect(sup._thread is None or not sup._thread.is_alive(), "supervisor worker 未随 stop 退出")

    # P2-5：32 组 supervisor 各 1 个 request 锤击线程 + 1 个 stop 线程（共 64 线程 Barrier 同步并发）
    sups = [m.ar.ReconnectSupervisor(_FakeSupClient(), lambda: True, base_delay=0.01) for _ in range(32)]
    race_errs, bar = [], threading.Barrier(64)

    def worker(idx: int, is_stop: bool) -> None:
        err = _err_of(lambda: (bar.wait(timeout=10), [ sups[idx].stop(timeout=2.0) if is_stop else sups[idx].request_reconnect() for _ in range(20)]))
        if err is not None:
            race_errs.append(err)

    ts = [threading.Thread(target=worker, args=(i, flag))
          for i in range(32) for flag in (False, True)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=30)
    for s in sups:
        s.stop(timeout=2.0)
    leftover = [s for s in sups if s._thread is not None and s._thread.is_alive()]
    expect(not any(t.is_alive() for t in ts) and not race_errs and not leftover,
           f"request_reconnect/stop 并发竞态异常或 worker 残留：{race_errs[:3]} leftover={len(leftover)}")


def _leg_nonlock_errors_not_persist(root: Path) -> None:
    m = _mods()
    # ① 真实 SQLite 非锁 OperationalError（query_only=ON 产生 SQLITE_READONLY code=8）：
    # run_write_unit 单次直抛、不重试、不转 PersistError；Store.add 同理
    st = m.cs.Store(root / f"nonlock-{uuid.uuid4().hex[:6]}.db")
    try:
        st.db.execute("PRAGMA query_only=ON")
        tries = []

        def go():
            tries.append(1)
            return ds.raw_sql( st.db, "INSERT INTO messages (id, ts, sender, body, via, received_at)" " VALUES ('nl1','t','s','b','inbox','t')", reason="readonly-nonlock-probe")

        got = _err_of(lambda: m.cs.run_write_unit(go, st.db))
        expect(isinstance(got, sqlite3.OperationalError) and not isinstance(got, m.proto.PersistError),
               f"非锁错误未原样上抛（实得 {type(got).__name__}: {got}）")
        expect(len(tries) == 1, f"非锁错误被重试（尝试 {len(tries)} 次，应 1 次）")
        st_err = _err_of(lambda: st.add(_msg("nl2", "s", "me", "x")))
        expect(isinstance(st_err, sqlite3.OperationalError) and not isinstance(st_err, m.proto.PersistError),
               f"Store.add 非锁错误转成了 {type(st_err).__name__}")
        st.db.execute("PRAGMA query_only=OFF")
    finally:
        st.close()

    # commit_retry 对非锁 commit 错误零重试直抛（含 commit 已自动回滚后空成功丢写场景）
    cnt = [0]
    fdb = NS(commit=lambda: (cnt.__setitem__(0, cnt[0] + 1), (_ for _ in ()).throw(
        sqlite3.OperationalError("attempt to write a readonly database")))[1])
    cerr = _err_of(lambda: m.cs.commit_retry(fdb))
    expect(isinstance(cerr, sqlite3.OperationalError) and not isinstance(cerr, m.proto.PersistError) and cnt == [1],
           f"commit_retry 对非锁 commit 错误处理错误：{type(cerr).__name__}, calls={cnt}")


def _leg_group_lock_persist_and_degrade(root: Path) -> None:
    m = _mods()
    ns = "b59grpns"
    cfg = m.Config(host="127.0.0.1", port=1883, namespace=ns, agent_id="me", home=root / "gwhome")
    cfg.home.mkdir(parents=True, exist_ok=True)
    db_path = root / "grp-inbox.db"
    gs, arch = m.cs.Store(db_path), None
    try:
        expect(gs.db.execute("PRAGMA busy_timeout").fetchone()[0] == m.cs.BUSY_TIMEOUT_MS,
               "Store 群库 busy_timeout 非生产默认短片")
        acks, pe_calls, logs = [], [], []
        fc = NS(ack=lambda mid, qos: acks.append((mid, qos)))
        topic = f"v2/local/{ns}/groups/default/messages"
        gmsg = dict(_msg("grp-lock-1", "other-seat", "room", "group-lock-body"), mentions=[])
        raw = NS(mid=501, qos=1, topic=topic, payload=json.dumps(gmsg).encode())
        on_msg = lambda _c, _u, msg: gs.add_group_message(json.loads(msg.payload.decode()), room="default")
        wrapped = m.ar.wrap_manual_ack(on_msg, on_persist_error=lambda: pe_calls.append(1), on_error=logs.append)
        locker = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
        locker.execute("BEGIN IMMEDIATE")
        locker.execute("CREATE TABLE IF NOT EXISTS _glock (x INTEGER)")
        try:
            t0 = time.monotonic()
            wrapped(fc, None, raw)
            dt = time.monotonic() - t0
            expect(acks == [] and pe_calls == [1],
                   f"群聊锁库写失败仍 ack 或未触发重连回调（acks={acks}, pe={pe_calls}）")
            expect(dt < 4.0, f"群聊锁库单次包装调用耗时 {dt:.2f}s 超 ≤2s 预算窗")
        finally:
            locker.rollback()
            locker.close()
        wrapped(fc, None, raw)
        row = gs.db.execute("SELECT body FROM group_messages WHERE id='grp-lock-1'").fetchone()
        expect(row == ("group-lock-body",) and acks == [(501, 1)] and pe_calls == [1],
               f"群消息解锁重投后未落库或 ack 异常：row={row}, acks={acks}, pe={pe_calls}, logs={logs}")
        adb = root / "grp-archive.db"
        arch = m.wa.Archive(adb)
        locker2 = sqlite3.connect(str(adb), timeout=5.0, isolation_level=None)
        locker2.execute("BEGIN IMMEDIATE")
        locker2.execute("CREATE TABLE IF NOT EXISTS _glock2 (x INTEGER)")
        gmsg2 = dict(_msg("grp-arch-lock-1", "other-seat", "room", "arch-grp-body"), mentions=[])
        try:
            t0 = time.monotonic()
            perr = _err_of(lambda: arch.add_group_message(gmsg2, ns=ns, room="default"))
            dt = time.monotonic() - t0
            expect(isinstance(perr, m.proto.PersistError) and dt < 4.0,
                   f"Archive.add_group_message 锁写失败未抛 PersistError 或超时：{type(perr).__name__}, {dt:.2f}s")
        finally:
            locker2.rollback()
            locker2.close()
        is_new, row_obj = arch.add_group_message(gmsg2, ns=ns, room="default")
        expect(is_new is True and row_obj and row_obj.get("body") == "arch-grp-body",
               f"Archive 群消息解锁后补投未入库：{is_new}, {row_obj}")
    finally:
        gs.close()
        if arch is not None:
            arch.close()
    nt_db = root / "no-group-table.db"
    nc = sqlite3.connect(str(nt_db))
    nc.execute("CREATE TABLE plain_t (x INTEGER)")
    nc.commit(); nc.close()
    gs_nt = m.cs.Store(nt_db, migrate=False)
    try:
        expect(gs_nt.add_group_message(gmsg, room="default") == (False, 0), "缺 group_messages 表降级 (False,0) 改变")
        acks_nt, pe_nt = [], []
        raw_nt = NS(mid=502, qos=1, topic=topic, payload=json.dumps(gmsg).encode())
        w_nt = m.ar.wrap_manual_ack( lambda _c, _u, msg: gs_nt.add_group_message(json.loads(msg.payload.decode()), room="default"), on_persist_error=lambda: pe_nt.append(1))
        w_nt(NS(ack=lambda mid, qos: acks_nt.append((mid, qos))), None, raw_nt)
        expect(acks_nt == [(502, 1)] and pe_nt == [], f"缺表降级误触发拒 ack/重连：{acks_nt}, {pe_nt}")
    finally:
        gs_nt.close()

def case_b59_bus_safety(env) -> None:
    """矩阵入口：V-1-1 + V-1-2 + V-1-3 + L3 返工复现（真实 scratch broker 由矩阵 Env 提供）。"""
    if getattr(env, "broker", None) is None or env.broker.poll() is not None:
        env.start_broker()
    root = Path(env.tmp) / f"b59-bus-safety-{uuid.uuid4().hex[:8]}"
    root.mkdir(parents=True, exist_ok=True)
    try:
        print("[b59-bus-safety] V-1-3 daemon_client_id 确定性 ...")
        _leg_v13()
        print("[b59-bus-safety] V-1-1 ResponseTopic 白名单回落 / inbox 名片 / send --ack ...")
        _leg_v11_unit()
        _leg_v11_live(env, root)
        print("[b59-bus-safety] V-1-2① 真实锁 archive.db / inbox.db 拒 ack 与重投落库（生产 300ms busy_timeout） ...")
        _lock_wire_scenario(env, root, "inbox")
        _lock_wire_scenario(env, root, "archive")
        print("[b59-bus-safety] V-1-2② 畸形入站丢弃并 ack 零重连 ...")
        _leg_malformed_live(env)
        print("[b59-bus-safety] V-1-2③ 8 线程并发迁移写与 close 幂等、migrate=False 零写 ...")
        _leg_concurrency_and_migrate_false(root)
        print("[b59-bus-safety] L3 返工复现：supervisor 触发丢失/启停竞态、非锁错误、群聊锁库防吞 ...")
        _leg_supervisor_trigger_and_stop_race()
        _leg_nonlock_errors_not_persist(root)
        _leg_group_lock_persist_and_degrade(root)
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


if __name__ == "__main__":
    from matrix.env import Env
    _port = _free_port()
    _env = Env(_port, sys.executable)
    try:
        _env.start_broker()
        case_b59_bus_safety(_env)
        print("[b59-bus-safety] PASS")
    finally:
        _fails = _env.cleanup()
        if _fails:
            raise RuntimeError(f"Env.cleanup 清理残留失败：{_fails}")
        if _env.tmp.exists():
            raise RuntimeError(f"Env.tmp 未删除：{_env.tmp}")
