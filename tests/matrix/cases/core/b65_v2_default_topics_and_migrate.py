"""b65-v2-default-topics-and-migrate：批 65 T2 验收格（可独立执行）。

覆盖：instance_id 单一解析源、全仓默认 v2 6 段主题/通配/解析/ResponseTopic、
gateway/pool 实例与 1883 凭据注入、scan_pending B65-5、bus_ops v2 扫描探测、
federation 严格 6 段 + P2-7 to_seat fail-closed、D-4 退役别名清理与 WebUI 兼容、
archive.db 迁移 CLI 只读/防在线占用/row 对账/integrity/user_version=2，以及 3 组红锚。
"""
from __future__ import annotations

import ast
import contextlib
import hashlib
import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace

if __name__ == "__main__":
    _HERE = Path(__file__).resolve()
    for _p in (str(_HERE.parents[3]), str(_HERE.parents[4] / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix import db_seed as ds
from matrix.core import CaseError, expect

REPO_ROOT = Path(__file__).resolve().parents[4]
CODE = REPO_ROOT / "code"


def _raises(exc_type, fn, label):
    try:
        fn()
    except exc_type as exc:
        return exc
    except Exception as exc:  # noqa: BLE001
        raise CaseError(f"{label}: expected {exc_type.__name__}, got {type(exc).__name__}: {exc}") from exc
    raise CaseError(f"{label}: expected {exc_type.__name__}")


# ── 1. instance_id 单一解析源 ──────────────────────────────────────────
def _check_resolver(td: Path) -> None:
    import node_identity as ni
    from common_config import Config
    saved = os.environ.get("MQTT_AGENT_INSTANCE_ID")
    saved_home = os.environ.get("MQTT_AGENT_HOME")
    try:
        os.environ.pop("MQTT_AGENT_INSTANCE_ID", None)
        expect(ni.resolve_instance_id(Config()) == "local", "default must be local")
        d = td / "iid-file"
        d.mkdir(parents=True, exist_ok=True)
        (d / "instance-id").write_text("inst-0123456789ab", encoding="utf-8")
        expect(ni.resolve_instance_id(Config(), data_dir=d) == "inst-0123456789ab",
               "data_dir/instance-id priority failed")
        os.environ["MQTT_AGENT_HOME"] = str(d)
        expect(ni.resolve_instance_id(Config()) == "inst-0123456789ab",
               "MQTT_AGENT_HOME/instance-id default probe failed")
        cfg_home = td / "cfg-home"
        cfg_home.mkdir()
        (cfg_home / "instance-id").write_text("inst-cf0000000001", encoding="utf-8")
        expect(ni.resolve_instance_id(Config(home=cfg_home)) == "inst-cf0000000001",
               "cfg.home/instance-id probe failed")
        from instance_store import ensure_instance_id
        import common_proto as cp
        root = td / "prod-data"; gw_iid = ensure_instance_id(root / "webui-data")
        os.environ["MQTT_AGENT_HOME"] = str(root / "mqtt-agent")
        cfg_prod = Config(agent_id="probe")
        expect(ni.resolve_instance_id(cfg_prod) == gw_iid and
               cp.inbox_topic(cfg_prod).split("/")[1] == gw_iid,
               "gateway sibling webui-data instance_id != CLI/common_proto")
        os.environ["MQTT_AGENT_INSTANCE_ID"] = "local"
        expect(ni.resolve_instance_id(Config(), data_dir=d) == "local",
               "explicit env local must not be overridden by instance-id file")
        os.environ["MQTT_AGENT_INSTANCE_ID"] = "inst-env001"
        expect(ni.resolve_instance_id(Config(), data_dir=d) == "inst-env001",
               "env must outrank data_dir")
        expect(ni.resolve_instance_id(Config(instance_id="inst-cfg001"), data_dir=d)
               == "inst-cfg001", "cfg.instance_id must outrank env")
        os.environ["MQTT_AGENT_INSTANCE_ID"] = " bad id "
        _raises(ValueError, lambda: ni.resolve_instance_id(Config()), "invalid env fail-closed")
        _raises(ValueError, lambda: ni.resolve_instance_id(Config(instance_id="bad/id")),
                "invalid cfg.instance_id fail-closed")
    finally:
        if saved is None:
            os.environ.pop("MQTT_AGENT_INSTANCE_ID", None)
        else:
            os.environ["MQTT_AGENT_INSTANCE_ID"] = saved
        if saved_home is None:
            os.environ.pop("MQTT_AGENT_HOME", None)
        else:
            os.environ["MQTT_AGENT_HOME"] = saved_home


# ── 2. 默认 v2 6 段主题 / 解析 / ResponseTopic ─────────────────────────
def _check_topics() -> None:
    import common_proto as cp
    from common_config import Config
    c = Config(namespace="org/proj", agent_id="alice", worktree="w",
               instance_id="inst-a", agent_name="Alice")
    pfx = "v2/inst-a/org%2Fproj/"
    expect(cp.card_topic(c) == pfx + "agents/alice/card", "card_topic v2")
    expect(cp.status_topic(c) == pfx + "agents/alice/status", "status_topic v2")
    expect(cp.inbox_topic(c) == pfx + "tasks/alice/inbox", "inbox_topic v2")
    expect(cp.results_topic(c) == pfx + "tasks/alice/results", "results_topic v2")
    mid = "a" * 32
    expect(cp.task_result_topic(c, mid) == pfx + f"tasks/{mid}/result", "task_result_topic v2")
    expect(cp.cards_wildcard(c) == pfx + "agents/+/card", "cards_wildcard v2")
    expect(cp.status_wildcard(c) == pfx + "agents/+/status", "status_wildcard v2")
    expect(cp.inbox_wildcard(c) == pfx + "tasks/+/inbox", "inbox_wildcard v2")
    expect(cp.results_wildcard(c) == pfx + "tasks/+/results", "results_wildcard v2")
    expect(cp.task_result_wildcard(c) == pfx + "tasks/+/result", "task_result_wildcard v2")
    expect(cp.group_topic(c, "ops") == pfx + "groups/ops/messages", "group_topic v2")
    expect(cp.groups_wildcard(c) == pfx + "groups/+/messages", "groups_wildcard v2")
    expect(cp.group_topic_ns("org/proj", "ops", instance_id="inst-a") ==
           pfx + "groups/ops/messages", "group_topic_ns v2")
    expect(cp.groups_wildcard_ns("org/proj", instance_id="inst-a") ==
           pfx + "groups/+/messages", "groups_wildcard_ns v2")
    expect(cp.parse_group_topic(pfx + "groups/ops/messages", "org/proj",
                                instance_id="inst-a") == "ops", "parse_group_topic v2")
    expect(cp.parse_group_topic(pfx + "groups/ops/messages", c) == "ops",
           "parse_group_topic cfg v2")
    for bad in ("org/proj/groups/ops/messages", "v2/inst-b/org%2Fproj/groups/ops/messages",
                "v2/inst-a/org%2Fproj/groups/ops/messages/x", "v2/inst-a/bad_room%21/groups/x/messages"):
        expect(cp.parse_group_topic(bad, "org/proj", instance_id="inst-a") is None,
               f"parse_group_topic accepted non-v2/bad: {bad}")
    card = cp.card_payload(c)
    expect(card["instance_id"] == "inst-a", "card_payload instance_id not cfg instance")
    expect("endpoints" not in card, "card_payload 仍含已删 endpoints")
    st = cp.status_payload(c, online=True, holder="h")
    expect(st["instance_id"] == "inst-a", "status_payload instance_id not cfg instance")
    rt = cp.task_result_topic(c, mid)
    expect(cp.validate_response_topic(rt, local_ns="org/proj", from_ns=None,
                                      msg_id=mid, sender_id="bob",
                                      local_instance="inst-a") == rt, "valid response topic rejected")
    results = cp.results_topic(c, "bob")
    expect(cp.validate_response_topic(results, local_ns="org/proj", from_ns=None,
                                      msg_id=mid, sender_id="bob",
                                      local_instance="inst-a") == results, "valid results rejected")
    for bad in (f"org/proj/tasks/{mid}/result", f"{pfx}tasks/{mid}/result/x",
                f"v2/inst-b/org%2Fproj/tasks/{mid}/result", f"{pfx}tasks/+/result",
                f"{pfx}tasks/'not-32hex'/result", "#"):
        expect(cp.validate_response_topic(bad, local_ns="org/proj", from_ns=None,
                                          msg_id=mid, sender_id="bob",
                                          local_instance="inst-a") is None,
               f"validate_response_topic accepted bad: {bad}")
    # 跨 ns / 来源实例允许白名单，第三方拒绝
    other = f"v2/inst-a/other/tasks/{mid}/result"
    expect(cp.validate_response_topic(other, local_ns="org/proj", from_ns="other",
                                      msg_id=mid, sender_id="bob",
                                      local_instance="inst-a") == other, "from_ns response rejected")
    third = f"v2/inst-a/third/tasks/{mid}/result"
    expect(cp.validate_response_topic(third, local_ns="org/proj", from_ns="other",
                                      msg_id=mid, sender_id="bob",
                                      local_instance="inst-a") is None, "third ns accepted")


# ── 3. gateway / pool 实例与 1883 凭据 / scan_pending / delivery ────────
def _check_gateway_pool(td: Path) -> None:
    import webui_gateway as wg
    from webui_pool import _cfg_template
    from webui_server import WebUIGateway
    expect(WebUIGateway is not None, "WebUIGateway alias missing")
    cfg = _cfg_template("demo", "127.0.0.1", 1883, instance_id="inst-x",
                        broker_username="gw", broker_password_file="/tmp/pw")
    expect(cfg.instance_id == "inst-x" and cfg.broker_username == "gw"
           and cfg.broker_password_file == "/tmp/pw", "_cfg_template injection failed")
    pwfile = td / "gw.pass"
    pwfile.write_bytes(b"  s3cret-first  \nsecond\n")
    g = object.__new__(wg.GatewayCore)
    g.args = SimpleNamespace(broker_host="127.0.0.1", broker_port=1883,
                             broker_username="webui-gateway",
                             broker_password_file=str(pwfile))
    g.instance_id = "inst-x"
    g.broker_username = "webui-gateway"
    g.broker_password_file = str(pwfile)
    g._broker_password = wg.GatewayCore._load_broker_password(g)
    expect(g._broker_password == "  s3cret-first  \nsecond",
           f"password file read_password semantics failed: {g._broker_password!r}")
    rel = _cfg_template("demo", "127.0.0.1", 1883, instance_id="inst-x",
                        broker_username="gw", broker_password_file="pw.txt")
    expect(rel.config_base_dir == Path.cwd(), "relative credential base dir missing")
    pats = wg.GatewayCore.sub_patterns(g, "demo")
    expect(pats == [
        "v2/inst-x/demo/tasks/+/inbox", "v2/inst-x/demo/tasks/+/results",
        "v2/inst-x/demo/tasks/+/result", "v2/inst-x/demo/agents/+/card",
        "v2/inst-x/demo/agents/+/status", "v2/inst-x/demo/groups/+/messages",
    ], f"gateway sub_patterns not v2/instance: {pats}")
    # rescan/enumerate short connection carries same 1883 credentials
    import webui_pool as wp
    cap = []
    g._template = _cfg_template("demo", "127.0.0.1", 1883, instance_id="inst-x",
                                broker_username="webui-gateway", broker_password_file=str(pwfile))
    g.args.scan_settle = 0.01
    g.archive = SimpleNamespace(known_ns=lambda: set())
    g._created_ns, g._hidden_ns, g._hidden_lock = set(), set(), threading.Lock()
    orig_iter, orig_scan = wp.iter_identities, wp._scan_spaces
    wp.iter_identities = lambda: []
    wp._scan_spaces = lambda cfg, settle: (cap.append(cfg), (set(), {}))[1]
    try: wp.PoolMixin.enumerate_ns(g)
    finally: wp.iter_identities, wp._scan_spaces = orig_iter, orig_scan
    expect(cap and cap[0].broker_username == "webui-gateway"
           and cap[0].broker_password_file == str(pwfile)
           and cap[0].config_base_dir == pwfile.parent,
           "rescan short-connect credentials missing")
    empty = td / "empty.pass"
    empty.write_text("\n", encoding="utf-8")
    g.broker_password_file = str(empty)
    _raises(ValueError, lambda: wg.GatewayCore._load_broker_password(g), "empty password file")
    g.broker_password_file = str(td / "missing.pass")
    _raises(ValueError, lambda: wg.GatewayCore._load_broker_password(g),
            "missing password file accepted")
    g.broker_password_file = str(pwfile)
    g.broker_username = ""
    _raises(ValueError, lambda: wg.GatewayCore._load_broker_password(g),
            "password file without username")
    # connect() must call username_pw_set before connecting (main + reconnect share client)
    import webui_server as ws
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            rc_pw = ws.main(["--broker-password", "plaintext"])
    except SystemExit as exc:
        rc_pw = exc.code
    expect(rc_pw == 2, f"--broker-password must be rejected: rc={rc_pw}")
    g.broker_username = "webui-gateway"
    g._broker_password = "  s3cret-first  \nsecond"
    g.client_id = "cid"
    g.connected = threading.Event()
    g.pool = {}
    g.public_ns = "public"
    g.holder = "h"
    g._conn_props = None
    g._on_message = lambda *a, **k: None

    class FakeClient:
        def __init__(self, *a, **k):
            self.user = None
            self.connects = 0
            self._manual_ack = False

        def username_pw_set(self, u, p):
            self.user = (u, p)

        def will_set(self, *a, **k):
            pass

        def connect(self, *a, **k):
            self.connects += 1
            raise OSError("stop-after-cred")

        def loop_stop(self):
            pass

        def disconnect(self):
            pass

        def manual_ack_set(self, flag):
            self._manual_ack = flag

    fc = FakeClient()
    orig_client = wg.mqtt.Client
    wg.mqtt.Client = lambda *a, **k: fc
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            rc = wg.GatewayCore.connect(g)
    finally:
        wg.mqtt.Client = orig_client
    expect(rc == 3 and fc.user == ("webui-gateway", "  s3cret-first  \nsecond"),
           f"connect() did not set broker credentials: rc={rc}, user={fc.user}")

    class ReconnectClient(FakeClient):
        def __init__(self):
            super().__init__()
            self.ev = None

        def connect(self, *a, **k):
            self.connects += 1

        def loop_start(self):
            if self.ev is not None:
                self.ev.set()

    rc_client = ReconnectClient()
    rc_client.ev = g.connected
    g._client = rc_client
    g._conn_props = None
    expect(wg.GatewayCore._reconnect_persistent(g) is True
           and rc_client.user == ("webui-gateway", "  s3cret-first  \nsecond"),
           f"_reconnect_persistent credentials missing: {rc_client.user}")
    # B65-5 scan_pending timeout SSE fields, compatible with fake lacking _pending_info
    class Store:
        def get_unconfirmed_pending(self, warn):
            return [("m1", "bob", "snip", "sat", 99)]

        def mark_pending_warned(self, ids):
            pass

    class Hub:
        def __init__(self):
            self.events = []

        def publish(self, kind, payload):
            self.events.append((kind, payload))

    class TG(wg.GatewayCore):
        pass

    tg = object.__new__(TG)
    tg.args = SimpleNamespace(pending_warn=60)
    tg.public_ns = "public"
    tg.instance_id = "inst-x"
    tg.pool = {"public": SimpleNamespace(ns="public", store=Store())}
    tg._pool_lock = threading.Lock()
    tg.hub = Hub()
    tg._log_event = lambda *a, **k: None
    tg._pending_info = lambda mid: ("demo", "", None)
    wg.GatewayCore.scan_pending(tg)
    ev = tg.hub.events[-1][1]
    expect(ev.get("ns") == "demo" and ev.get("instance_id") == "inst-x"
           and ev.get("origin_instance") == "inst-x",
           f"B65-5 missing fields or fallback origin: {ev}")

    class TG2(TG):
        def __getattribute__(self, name):
            if name == "_pending_info":
                raise AttributeError(name)
            return super().__getattribute__(name)

    tg2 = object.__new__(TG2)
    tg2.args = SimpleNamespace(pending_warn=60)
    tg2.public_ns = "public"
    tg2.instance_id = "inst-x"
    tg2.pool = {"public": SimpleNamespace(ns="public", store=Store())}
    tg2._pool_lock = threading.Lock()
    tg2.hub = Hub()
    tg2._pending_ns = lambda mid: "public"
    tg2._log_event = lambda *a, **k: None
    wg.GatewayCore.scan_pending(tg2)
    ev2 = tg2.hub.events[-1][1]
    expect(ev2.get("instance_id") == "inst-x"
           and ev2.get("origin_instance") == "inst-x", f"B65-5 fake compatibility: {ev2}")
    # delivery strict v2 parser + v2 send/group topics with gateway instance
    import webui_delivery as wd
    dm = object.__new__(wd.DeliveryMixin)
    expect(wd.DeliveryMixin._split_topic(dm, "v2/inst-x/org%2Fproj/tasks/alice/inbox") ==
           ("org/proj", "tasks/alice/inbox"), "_split_topic v2 failed")
    expect(wd.DeliveryMixin._split_topic(dm, "org/proj/tasks/alice/inbox") == (None, None),
           "_split_topic accepted 1.x")

    class Arc:
        def get_seat(self, ns, sid, kind):
            return {"name": sid} if kind == "card" else None

        def get_message(self, mid):
            return None

        def add_message(self, *a, **k):
            return True

        def add_group_message(self, msg, **kw):
            return True, {"msg_id": msg.get("id"), "ns": kw.get("ns"),
                          "room": kw.get("room"), "from": msg.get("from"),
                          "body": msg.get("body"), "origin_instance": "inst-x"}

        def add_event(self, *a, **k):
            return 1

    class Client:
        def __init__(self):
            self.sent = []

        def publish(self, topic, payload, qos=1, retain=False):
            self.sent.append((topic, json.loads(payload)))
            return SimpleNamespace(wait_for_publish=lambda timeout=None: None)

    class Store2:
        def record_pending(self, *a, **k):
            pass

    dg = wd.DeliveryMixin()
    dg.public_ns = "public"
    dg.instance_id = "inst-x"
    dg.broker_username = ""
    dg.broker_password_file = ""
    dg.pool = {"public": SimpleNamespace(agent_cfg=SimpleNamespace(
        agent_id="webui-gateway", namespace="public", instance_id="inst-x"),
        store=Store2(), ns="public")}
    dg.archive = Arc()
    dg.hub = Hub()
    dg._client = Client()
    dg.connected = SimpleNamespace(is_set=lambda: True)
    dg.args = SimpleNamespace(broker_host="127.0.0.1", broker_port=1883)
    dg._known_ns = {"public", "demo"}
    dg._ns_sorted = ["public", "demo"]
    st, _ = wd.DeliveryMixin.send(dg, "demo", "bob", "hello", None)
    expect(st == 200 and dg._client.sent[-1][0] == "v2/inst-x/demo/tasks/bob/inbox",
           f"delivery send topic mismatch: {dg._client.sent[-1][0]}")
    st, _ = wd.DeliveryMixin.send_group(dg, "demo", "hi", room="ops")
    expect(st == 200 and dg._client.sent[-1][0] == "v2/inst-x/demo/groups/ops/messages",
           f"delivery group topic mismatch: {dg._client.sent[-1][0]}")
    # seat_admin card topic / payload instance injection
    import webui_seat_admin as sa
    fake = SimpleNamespace(instance_id="inst-x", args=SimpleNamespace(broker_host="h", broker_port=1))
    card = sa._new_card("demo", "s1", {"name": "S1"}, instance_id="inst-x")
    expect(card.get("instance_id") == "inst-x"
           and "endpoints" not in card and "agent_id" not in card,
           f"seat_admin card not v2/instance or 6 键未删: {card}")


# ── 4. bus_ops v2 扫描 / 探测 + WakeHub cfg ─────────────────────────────
def _check_bus_and_wake() -> None:
    import bus_ops
    from common_config import Config
    cfg = Config(namespace="demo", agent_id="me", instance_id="inst-x")
    notes = []

    class FakeClient:
        def __init__(self):
            self.topics = []
            self.on_message = None

        def subscribe(self, topic, qos=1):
            self.topics.append(topic)
            if self.on_message is not None:
                if "card" in topic and "status" not in topic:
                    msg = SimpleNamespace(topic="v2/inst-x/demo/agents/alice/card",
                                          payload=b'{"name":"Alice"}')
                else:
                    msg = SimpleNamespace(topic="v2/inst-x/demo/agents/alice/status",
                                          payload=b'{"status":"online"}')
                self.on_message(self, None, msg)

        def unsubscribe(self, topic):
            pass

        def loop_stop(self):
            pass

        def disconnect(self):
            pass

        def is_connected(self):
            return True

    fc = FakeClient()
    orig_connect, orig_wait = bus_ops._connect, bus_ops._wait_connected
    bus_ops._connect = lambda c: fc
    bus_ops._wait_connected = lambda c, timeout=10.0: True
    try:
        cards, statuses = bus_ops._scan_spaces(cfg, 0.01)
        expect(("demo", "alice") in cards and ("demo", "alice") in statuses,
               f"v2 scan failed: {cards}/{statuses}")
        expect(any(t == "v2/inst-x/+/agents/+/card" for t in fc.topics)
               and any(t == "v2/inst-x/+/agents/+/status" for t in fc.topics),
               f"scan subscriptions not v2: {fc.topics}")
        fc.topics.clear()
        found = bus_ops._probe_namespace(cfg, "demo", 0.01)
        expect(found.get("alice", {}).get("status") == "online",
               f"v2 probe_namespace failed: {found}")
        expect(fc.topics == ["v2/inst-x/demo/agents/+/status"],
               f"probe_namespace subscription not v2: {fc.topics}")
    finally:
        bus_ops._connect, bus_ops._wait_connected = orig_connect, orig_wait
    import webui_wake_hub as wh
    hub = object.__new__(wh.WakeHub)
    hub.gw = SimpleNamespace(args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883),
                             instance_id="inst-x", broker_username="u",
                             broker_password_file="/tmp/pw")
    hub._instance_id_default = None
    wcfg = wh.WakeHub._cfg(hub, "demo", "alice")
    expect(wcfg.instance_id == "inst-x" and wcfg.broker_username == "u"
           and wcfg.broker_password_file == "/tmp/pw", "WakeHub._cfg lost instance/broker creds")
    # D-4 retired aliases / hints
    import wake_render
    _items, text = wake_render.render_im_items([
        {"id": "a" * 32, "ts": "2026-01-01T00:00:00+08:00", "from": "p",
         "body": "x", "track": False},
        {"id": "b" * 32, "ts": "2026-01-01T00:00:00+08:00", "from": "p",
         "body": "y", "no_reply": True},
    ])
    expect("FYI/无需回复" in text.split("\n\n---\n\n")[0]
           and "FYI/无需回复" not in text.split("\n\n---\n\n")[1],
           "no_reply alias still rendered as FYI")
    for fn in ("webui_wake_hub.py", "webui_wake_silent.py", "wake_render.py", "common_proto.py", "federation_bridge.py"):
        _t = ast.parse((CODE / fn).read_text(encoding="utf-8"))
        _retired = [n.id for n in ast.walk(_t)
                    if isinstance(n, ast.Name) and n.id in ("no_reply", "payload_b64")]
        _retired += [n.attr for n in ast.walk(_t)
                     if isinstance(n, ast.Attribute) and n.attr in ("no_reply", "payload_b64")]
        _retired += [n.value for n in ast.walk(_t)
                     if isinstance(n, ast.Constant) and n.value in ("no_reply", "payload_b64")]
        expect(not _retired, f"retired alias remains in {fn}: {_retired}")
    import webui_wake_silent as _ws
    notice = _ws._notice_text(2)
    expect("bus_query / bus_brief" in notice and "inbox / bus_brief" not in notice,
           f"wake silent old hint remains: {notice!r}")


# ── 5. federation_bridge 严格 6 段 + P2-7 ───────────────────────────────
def _fed_fixture():
    import federation_bridge as BR
    import federation_config as FC
    raw = {"enabled": True, "instance_id": "inst-bbbbbbbbbbbb",
           "peers": [{"instance_id": "inst-aaaaaaaaaaaa",
                      "allowed_origins": ["inst-aaaaaaaaaaaa"],
                      "bridge_principal": "bridge-a", "broker_host": "127.0.0.1",
                      "broker_port": 1883,
                      "transports": {"wss": {"online": True, "broker_host": "127.0.0.1",
                                             "broker_port": 1883}}}],
           "bridge_keys": [{"kid": "k1", "secret": "secret-one-0123456789",
                            "origins": ["inst-aaaaaaaaaaaa", "inst-bbbbbbbbbbbb"]}],
           "bridge_username": "u", "bridge_password": "p",
           "listen_host": "127.0.0.1", "broker_host": "127.0.0.1", "broker_port": 1883,
           "max_hops": 4}
    cfg = FC.load_federation_config(raw, local_instance_id="inst-bbbbbbbbbbbb")
    delivered = []
    bridge = BR.FederationBridge(cfg, on_deliver=lambda i, m: delivered.append((i, m)))
    return BR, cfg, bridge, delivered


def _check_federation() -> None:
    import federation_crypto as CR
    BR, cfg, bridge, delivered = _fed_fixture()
    route = {"origin_instance": "inst-aaaaaaaaaaaa", "hops": 0, "max_hops": 4,
             "seen_instances": [], "origin_arrival_ms": 1}
    base = {"v": 2, "id": "a" * 32, "origin_instance": "inst-aaaaaaaaaaaa",
            "from": "alice", "from_ns": "demo", "to": "bob", "body": "hi", "ts_ms": 1}
    signed_bad = CR.sign_inner_payload(base, secret=b"secret-one-0123456789", kid="k1")
    env_bad = BR.encode_federation_envelope(CR.canonical_json_bytes(signed_bad), route)
    r = bridge.receive_envelope(env_bad, bridge_principal="bridge-a")
    expect(r.get("ok") is False and r.get("reason") == "target_seat_missing"
           and not delivered, f"P2-7 missing to_seat not rejected: {r} delivered={delivered}")
    signed_ok = CR.sign_inner_payload(dict(base, to_seat="bob"),
                                      secret=b"secret-one-0123456789", kid="k1")
    raw_ok = CR.canonical_json_bytes(signed_ok)
    env_ok = BR.encode_federation_envelope(raw_ok, route)
    r2 = bridge.receive_envelope(env_ok, bridge_principal="bridge-a")
    expect(r2.get("ok") is True and len(delivered) == 1, f"valid federation inbound failed: {r2}")
    r5 = bridge._handle_inbound(raw_ok, route, transport="mqtt5",
                                topic="v2/inst-aaaaaaaaaaaa/demo/tasks/bob",
                                principal="bridge-a")
    expect(r5.get("ok") is False and len(delivered) == 1, f"5-seg topic accepted: {r5}")
    r6 = bridge._handle_inbound(raw_ok, route, transport="mqtt5",
                                topic="v2/inst-aaaaaaaaaaaa/demo/tasks/bob/inbox",
                                principal="bridge-a")
    expect(r6.get("ok") is True, f"6-seg topic rejected: {r6}")
    before_bad = len(delivered)
    for bad_seat in ("", "   ", None, [], "all", "self"):
        bad_inner = CR.sign_inner_payload(dict(base, to_seat=bad_seat),
                                          secret=b"secret-one-0123456789", kid="k1")
        bad_env = BR.encode_federation_envelope(CR.canonical_json_bytes(bad_inner), route)
        rb = bridge.receive_envelope(bad_env, bridge_principal="bridge-a")
        expect(rb.get("ok") is False and len(delivered) == before_bad,
               f"invalid/reserved to_seat delivered: {bad_seat!r} -> {rb}")
    for good_seat in ("human-user", "webui-gateway"):
        good_inner = CR.sign_inner_payload(dict(base, to_seat=good_seat),
                                           secret=b"secret-one-0123456789", kid="k1")
        good_env = BR.encode_federation_envelope(
            CR.canonical_json_bytes(good_inner), route)
        rg = bridge.receive_envelope(good_env, bridge_principal="bridge-a")
        expect(rg.get("ok") is True, f"reserved routable seat rejected: {good_seat} {rg}")
    _raises(Exception, lambda: bridge._topic_for({**base, "to_seat": "bob"}, "bad/seg/extra",
                                                 "inst-bbbbbbbbbbbb"), "outbound 1.x topic accepted")
    _raises(CR.FederationCryptoError, lambda: BR.decode_federation_envelope(
        {"route": route, "payload_b64": "e30="}), "payload_b64 alias accepted")
    _pt = bridge._topic_for({**base, "to_seat": "bob"}, "private", "inst-bbbbbbbbbbbb")
    _gt = bridge._topic_for({**base, "to_seat": "bob", "room": "ops"}, "group", "inst-bbbbbbbbbbbb")
    expect(_pt == "v2/inst-aaaaaaaaaaaa/demo/tasks/bob/inbox"
           and _gt == "v2/inst-aaaaaaaaaaaa/demo/groups/ops/messages"
           and not _pt.startswith("demo/") and not _pt.startswith("ns1/"),
           f"federation_bridge 主题未走 v2 6 段构造：{_pt} / {_gt}")


# ── 6. archive.db 迁移 CLI ───────────────────────────────────────────────
def _v1_db(path: Path, *, wal: bool = False) -> dict:
    ds.legacy_archive_fixture(path, version=1)
    if wal:
        wcon = sqlite3.connect(str(path))
        wcon.execute("PRAGMA journal_mode=WAL")
        wcon.close()
    con = sqlite3.connect(str(path))
    try:
        ts = "2026-12-01T00:00:00+08:00"
        ds.seed_message(con, msg_id="1" * 32, ns="ns1", topic="ns1/t", direction="inbox",
                        from_id="peer", to_id="me", body="body-1", ts=ts, received_at=ts, from_ns="ns1")
        ds.seed_seat(con, "ns1", "peer", kind="card", payload='{"name":"peer"}', ts=ts)
        ds.seed_group_message(con, msg_id="a" * 32, ns="ns1", room="default", from_id="peer",
                              body="g0", ts=ts, received_at=ts)
        ds.seed_event(con, "receive", "ns1", "{}", at=ts)
        ds.raw_sql(con, "INSERT INTO mirror_read (msg_id,read_at) VALUES (?,?)",
                   ("1" * 32, ts), reason="legacy-v1-seed")
        ds.seed_mcp_read(con, "ns1", "me", "2" * 32, read_at=ts)
        ds.raw_sql(con, "INSERT INTO mcp_outbox (msg_id,ns,seat_id,recipient,kind,sent_at,created_at)"
                        " VALUES (?,?,?,?,?,?,?)",
                   ("m-old", "ns1", "me", "ns1/peer", "notice", ts, ts), reason="legacy-v1-seed")
        ds.raw_sql(con, "INSERT INTO mcp_idempotency (instance,ns,seat_id,client_msg_id,msg_id,"
                        "result_json,created_at,expires_at) VALUES (?,?,?,?,?,?,?,?)",
                   ("local", "ns1", "me", "cm-old", "m-old", "{}", ts, "2999-01-01"),
                   reason="legacy-v1-seed")
        con.commit()
    finally:
        con.close()
    return {"messages": 1, "seats": 1, "group_messages": 1, "events": 1,
            "mirror_read": 1, "mcp_read": 1, "mcp_outbox": 1, "mcp_idempotency": 1}


def _cli(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-B", str(CODE / "webui_archive_migrate.py"), *args],
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=30)


def _files_sig(td: Path, name: str) -> dict:
    out = {}
    for suffix in ("", "-wal", "-shm"):
        p = td / (name + suffix)
        if p.exists():
            out[suffix] = (hashlib.sha256(p.read_bytes()).hexdigest(), p.stat().st_mtime_ns)
    return out


def _check_migrate(td: Path) -> None:
    root = td / "mig"
    root.mkdir()
    db = root / "archive.db"
    _v1_db(db)
    sig0 = _files_sig(root, "archive.db")
    r = _cli("--db", str(db), "--dry-run")
    expect(r.returncode == 0 and _files_sig(root, "archive.db") == sig0
           and not (root / "archive.db.pre-v2.bak").exists(),
           f"dry-run wrote files or failed: {r.returncode} {r.stdout} {r.stderr}")
    r = _cli("--db", str(db), "--verify-only")
    expect(r.returncode != 0 and _files_sig(root, "archive.db") == sig0,
           f"verify-only must fail on v1 without writes: {r.returncode}")
    # missing/invalid args are rejected before any migration.
    db2 = root / "archive2.db"
    _v1_db(db2)
    expect(_cli("--db", str(db2), "--migrate").returncode == 2, "missing --instance-id accepted")
    expect(_cli("--db", str(db2), "--migrate", "--instance-id", "bad/id",
                "--offline-confirmed").returncode == 2, "invalid --instance-id accepted")
    r = _cli("--db", str(db2), "--migrate", "--instance-id", "inst-target01",
             "--offline-confirmed")
    expect(r.returncode == 0 and (root / "archive2.db.pre-v2.bak").is_file(),
           f"migrate failed: {r.returncode} {r.stdout} {r.stderr}")
    con = sqlite3.connect(str(db2))
    try:
        expect(con.execute("PRAGMA user_version").fetchone()[0] == 3, "user_version != 3")
        expect(con.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "integrity != ok")
        expect(con.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 1, "row count drift")
        expect(con.execute("SELECT origin_instance FROM messages").fetchone()[0] == "inst-target01",
               "messages origin_instance not target")
        expect(con.execute("SELECT instance_id FROM seats").fetchone()[0] == "inst-target01",
               "seats instance_id not target")
        expect(con.execute("SELECT instance FROM mcp_outbox WHERE msg_id='m-old'").fetchone()[0]
               == "inst-target01", "mcp_outbox local instance not migrated")
        expect(con.execute("SELECT recipient_instance FROM mcp_outbox WHERE msg_id='m-old'")
               .fetchone()[0] == "inst-target01", "outbox target instance not backfilled")
        expect(con.execute("SELECT instance FROM mcp_idempotency WHERE client_msg_id='cm-old'")
               .fetchone()[0] == "inst-target01", "mcp_idempotency local instance not migrated")
        from webui_archive_migrate import V2_INDEX_NAMES
        idx_now = {r[0] for r in con.execute(
            "SELECT name FROM sqlite_master WHERE type='index'").fetchall()}
        expect(set(V2_INDEX_NAMES) <= idx_now, "migrate did not create all v2 indexes")
    finally:
        con.close()
    r = _cli("--db", str(db2), "--verify-only")
    expect(r.returncode == 0 and '"user_version": 3' in r.stdout, f"verify-only failed: {r.stdout}")
    con = sqlite3.connect(str(db2))
    try:
        con.execute("DROP INDEX idx_mcp_outbox_owner")
        con.commit()
    finally:
        con.close()
    r = _cli("--db", str(db2), "--verify-only")
    expect(r.returncode == 1 and "missing_index:idx_mcp_outbox_owner" in r.stdout,
           f"verify-only missed dropped index: rc={r.returncode} {r.stdout}")
    # online guard: WAL sidecars exist -> refuse without --offline-confirmed, untouched;
    # dry-run/verify on WAL readonly must not touch main/-wal/-shm hashes or mtimes.
    wdb = root / "wal-online.db"
    _v1_db(wdb, wal=True)
    wcon = sqlite3.connect(str(wdb))
    wcon.execute("PRAGMA journal_mode=WAL")
    wcon.execute("CREATE TABLE IF NOT EXISTS _hold (x INTEGER)")
    wcon.commit()
    try:
        sig_before = _files_sig(root, "wal-online.db")
        expect("-wal" in sig_before and "-shm" in sig_before, "WAL fixture missing sidecars")
        r = _cli("--db", str(wdb), "--migrate", "--instance-id", "inst-target01")
        expect(r.returncode == 2 and _files_sig(root, "wal-online.db") == sig_before,
               f"online guard failed: rc={r.returncode} {r.stdout} {r.stderr}")
        r = _cli("--db", str(wdb), "--dry-run")
        expect(r.returncode == 0 and _files_sig(root, "wal-online.db") == sig_before,
               f"WAL dry-run touched files: {r.returncode} {r.stdout} {r.stderr}")
        from webui_archive_migrate import _is_wal_header
        expect(_is_wal_header(wdb) and not _is_wal_header(db),
               "WAL header byte detection wrong")
        r = _cli("--db", str(wdb), "--verify-only")
        expect(r.returncode == 1 and "user_version_not_3" in r.stdout
               and _files_sig(root, "wal-online.db") == sig_before,
               f"WAL verify-only rc/output or files changed: rc={r.returncode} {r.stdout}")
    finally:
        wcon.close()
    # active writer lock in DELETE mode also refuses without --offline-confirmed
    ldb = root / "lock.db"
    _v1_db(ldb)
    lcon = sqlite3.connect(str(ldb), isolation_level=None, timeout=5.0)
    lcon.execute("BEGIN IMMEDIATE")
    lcon.execute("CREATE TABLE IF NOT EXISTS _hold2 (x INTEGER)")
    try:
        sig_l = _files_sig(root, "lock.db")
        r = _cli("--db", str(ldb), "--migrate", "--instance-id", "inst-target01")
        expect(r.returncode == 2, f"locked db not refused: {r.returncode} {r.stdout} {r.stderr}")
    finally:
        lcon.rollback()
        lcon.close()


# ── 7. 三组红锚（变异必红 + 还原必绿）──────────────────────────────────
def _red_anchors(td: Path) -> None:
    import node_identity as ni
    import webui_topic_helpers as wth
    import federation_bridge as FB

    def _must_fail(fn, label):
        try:
            fn()
        except Exception:  # noqa: BLE001
            return
        raise CaseError(f"red anchor failed to flip: {label}")

    orig = ni.resolve_instance_id
    ni.resolve_instance_id = lambda cfg=None, data_dir=None: "local"
    try:
        _must_fail(lambda: _check_resolver(td / "ra1"), "resolver priority")
    finally:
        ni.resolve_instance_id = orig
    _check_resolver(td / "ra1-ok")

    orig_topic = wth.build_v2_business_topic
    wth.build_v2_business_topic = (
        lambda iid, ns, *parts: f"{ns}/{'/'.join(str(p) for p in parts)}")
    try:
        _must_fail(_check_topics, "v2 default topic")
    finally:
        wth.build_v2_business_topic = orig_topic
    _check_topics()

    orig_handle = FB.FederationBridge._handle_inbound

    def _buggy(self, raw, route, **kw):
        return {"ok": True, "delivered": True, "inner": {}, "route": route}

    FB.FederationBridge._handle_inbound = _buggy
    try:
        _must_fail(_check_federation, "P2-7 to_seat fail-closed")
    finally:
        FB.FederationBridge._handle_inbound = orig_handle
    _check_federation()


def case_b65_v2_default_topics_and_migrate(env=None) -> None:
    with tempfile.TemporaryDirectory(prefix="b65-t2-") as raw:
        td = Path(raw)
        _check_resolver(td / "iid")
        _check_topics()
        _check_gateway_pool(td)
        _check_bus_and_wake()
        _check_federation()
        _check_migrate(td)
        _red_anchors(td)
    print("[b65-v2-default-topics-and-migrate] resolver/topics/gateway-1883/B65-5/"
          "P2-7/delivery/migrate CLI/3 red anchors PASS")


run = case_b65_v2_default_topics_and_migrate


if __name__ == "__main__":
    case_b65_v2_default_topics_and_migrate()
    print("[b65-v2-default-topics-and-migrate] PASS")
