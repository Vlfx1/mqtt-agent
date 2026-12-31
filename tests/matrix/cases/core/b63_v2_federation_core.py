"""b63-v2-federation-core：批 63 T2 联邦安全核/路由/桥/MCP 接线轻量 fast 格。
覆盖 V-3-1..V-3-5 / V-4-1..V-4-3 / IN-07/IN-08/IN-09，并含 T2 定向返工 12 项 P1 回归。
"""
from __future__ import annotations
import ast, base64, contextlib, hashlib, importlib.util, io, json, os, shutil, sys, tempfile, threading, types, uuid
from pathlib import Path
from types import SimpleNamespace
if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)
from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR, REPO_ROOT
from matrix.ports import _free_port
_LOADED = False
_OPEN_ARCS: list = []
Address = validate_instance_id = FC = CR = RT = BR = MT = Archive = McpStoreError = PacketTypes = Properties = None
_StoreErr = _OriginArchive = _IdemArchive = None
def _ensure_loaded():
    global _LOADED, Address, validate_instance_id, FC, CR, RT, BR, MT, Archive, McpStoreError, PacketTypes, Properties
    global _StoreErr, _OriginArchive, _IdemArchive
    if _LOADED: return
    from v2_addressing import Address as _A, validate_instance_id as _V
    import federation_config as _FC, federation_crypto as _CR, federation_router as _RT, federation_bridge as _BR, webui_mcp_tools as _MT
    from webui_archive import Archive as _Arc, McpStoreError as _MSE
    from paho.mqtt.packettypes import PacketTypes as _PT
    from paho.mqtt.properties import Properties as _PR
    Address, validate_instance_id, FC, CR, RT, BR, MT, Archive, McpStoreError, PacketTypes, Properties = (
        _A, _V, _FC, _CR, _RT, _BR, _MT, _Arc, _MSE, _PT, _PR)
    class _SE(_MSE):
        def __init__(self, code, message, *, details=None, hint=None):
            super().__init__(code, message); self.details, self.hint = details, hint
    class _OA(_Arc):
        def __init__(self, path):
            super().__init__(path); _OPEN_ARCS.append(self)
            for t in ("messages", "group_messages"):
                cols = {r[1] for r in self.db.execute(f"PRAGMA table_info({t})")}
                if "origin_instance" not in cols:
                    self.db.execute(f"ALTER TABLE {t} ADD COLUMN origin_instance TEXT NOT NULL DEFAULT 'local'")
                if t == "group_messages" and "room_key" not in cols:
                    self.db.execute("ALTER TABLE group_messages ADD COLUMN room_key TEXT NOT NULL DEFAULT ''")
            self.db.commit()
        def _put(self, sql, args):
            self.db.execute(sql, args); self.db.commit()
        def add_origin_private(self, mid, ns, to_id, from_id, origin, from_ns="demo"):
            self._put("INSERT INTO messages (msg_id,ns,topic,direction,from_id,to_id,body,reply_to,ts,received_at,from_ns,origin_instance) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                      (mid, ns, f"{ns}/tasks/{to_id}/inbox", "inbox", from_id, to_id, "orig", None,
                       "2026-12-27T00:00:00+08:00", "2026-12-27T00:00:00+08:00", from_ns, origin))
        def add_origin_group(self, mid, ns, room, from_id, origin, room_key=""):
            self._put("INSERT INTO group_messages (msg_id,ns,room,from_id,from_ns,body,reply_to,mentions,mention_all,ts,received_at,origin_instance,room_key) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                      (mid, ns, room, from_id, "demo", "orig", None, "[]", 0,
                       "2026-12-27T00:00:00+08:00", "2026-12-27T00:00:00+08:00", origin, room_key))
        @staticmethod
        def _pick(rows, exact):
            pool = [r for r in rows if r[0] == exact] or rows; uniq = {r[0]: r for r in pool}
            if len(uniq) > 1:
                raise _SE("ambiguous_target", "前缀多命中", details={"candidates": list(uniq)[:10], "prefix": exact}, hint="请给更长前缀")
            return next(iter(uniq.values()), None)
        def mcp_lookup_private_prefix(self, ns, seat_id, prefix):
            p = str(prefix or "").strip()
            if not p: return None
            with self._lock:
                rows = self.db.execute("SELECT msg_id,ns,from_id,from_ns,to_id,reply_to,body,origin_instance FROM messages WHERE ns=? AND to_id=? AND msg_id LIKE ? ORDER BY msg_id LIMIT 11", (ns, seat_id, p + "%")).fetchall()
            r = self._pick([x for x in rows if str(x[0]).startswith(p)], p)
            return None if r is None else {"msg_id": r[0], "ns": r[1], "from_id": r[2], "from_ns": r[3], "to_id": r[4], "reply_to": r[5], "body": r[6], "origin_instance": r[7]}
        def mcp_lookup_group_prefix(self, ns, prefix):
            p = str(prefix or "").strip()
            if not p: return None
            with self._lock:
                rows = self.db.execute("SELECT msg_id,ns,room,from_id,from_ns,body,reply_to,mentions,mention_all,origin_instance,room_key FROM group_messages WHERE ns=? AND msg_id LIKE ? ORDER BY msg_id LIMIT 11", (ns, p + "%")).fetchall()
            r = self._pick([x for x in rows if str(x[0]).startswith(p)], p)
            return None if r is None else {"msg_id": r[0], "ns": r[1], "room": r[2], "from_id": r[3], "from_ns": r[4], "body": r[5], "reply_to": r[6], "mentions": [], "mention_all": bool(r[8]), "origin_instance": r[9], "room_key": r[10]}
        def mcp_get_private(self, ns, seat_id, msg_id):
            if str(msg_id).startswith("d" * 8):
                raise _SE("ambiguous_target", "前缀多命中", details={"candidates": ["d" * 32, "d" * 31 + "e"], "prefix": str(msg_id)}, hint="请给更长前缀")
            return super().mcp_get_private(ns, seat_id, msg_id)
    class _IA(_Arc):
        def __init__(self, path):
            super().__init__(path); _OPEN_ARCS.append(self); self.idem_calls, self.idem_cache, self.pending = 0, {}, set()
        def mcp_idempotency_run_once(self, instance, ns, seat_id, client_msg_id, produce_fn, *, ttl_s=86400.0, wait_timeout_s=10.0):
            self.idem_calls += 1; key = (instance, ns, seat_id, client_msg_id)
            if key in self.idem_cache: return self.idem_cache[key]
            self.pending.add(key)
            try: _mid, result = produce_fn()
            except BaseException: self.pending.discard(key); raise
            self.pending.discard(key); self.idem_cache[key] = result
            return result
    _StoreErr, _OriginArchive, _IdemArchive, _LOADED = _SE, _OA, _IA, True
class _CaptureArchive:
    def __init__(self): self.calls = []
    def add_message(self, msg, **kw): self.calls.append(("private", kw))
    def add_group_message(self, msg, **kw): self.calls.append(("group", kw))
class _Conn:
    def __init__(self, ok=True): self.ok = ok
    def is_set(self): return self.ok
class _PubInfo:
    def wait_for_publish(self, timeout=None): return None
class _Client:
    def __init__(self): self.sent, self.fail_on = [], None
    def publish(self, topic, payload, qos=1):
        if self.fail_on and self.fail_on in str(topic): raise RuntimeError("pub-boom")
        self.sent.append((topic, payload if isinstance(payload, dict) else json.loads(payload)))
        return _PubInfo()
class _Hub:
    def __init__(self): self.events = []
    def publish(self, kind, payload): self.events.append((kind, payload))
class _FakeBridge:
    def __init__(self, fail_code=None): self.calls, self.fail_code = [], fail_code
    def forward_outbound(self, target_instance, topic_kind, inner, *, route=None):
        self.calls.append((target_instance, topic_kind, dict(inner), route))
        if self.fail_code: raise RT.FederationRouteError(self.fail_code, "injected", retryable=True)
        return {"ok": True, "target_instance": target_instance, "transport": "wss", "msg_id": inner.get("id")}
def _raw_cfg(local="inst-aaaaaaaaaaaa", peer="inst-bbbbbbbbbbbb", *, extra=None):
    raw = {"enabled": True, "instance_id": local, "peers": [{"instance_id": peer, "allowed_origins": [peer], "bridge_principal": "bridge-" + peer[-1], "broker_host": "127.0.0.1", "broker_port": 1883, "transports": {"wss": {"online": True, "broker_host": "127.0.0.1", "broker_port": 1883}}}], "bridge_keys": [{"kid": "k1", "secret": "secret-one-0123456789", "origins": [local, peer]}], "bridge_username": "bridge-a", "bridge_password": "bridge-pass-0123456789", "listen_host": "127.0.0.1", "broker_host": "127.0.0.1", "broker_port": 1883, "max_hops": 4}
    if extra: raw.update(extra)
    return raw
def _inner(origin, *, body="hello", **extra):
    msg = {"v": 2, "id": "a" * 32, "origin_instance": origin, "from": "alice", "from_ns": "demo",
           "to": "bob", "to_seat": "bob", "body": body, "ts_ms": 1700000000000}
    msg.update(extra)
    if "to_seat" not in extra and isinstance(msg.get("to"), str):
        msg["to_seat"] = msg["to"]
    return msg
def _route(origin, **extra):
    r = {"origin_instance": origin, "hops": 0, "max_hops": 4, "seen_instances": [], "origin_arrival_ms": 1700000000000}
    r.update(extra); return r
def _paho_props(route_json):
    props = Properties(PacketTypes.PUBLISH); props.UserProperty = [(CR.ROUTE_PROPERTY_KEY, route_json)]; return props
def _make_gw(tmp, *, fed=None, bridge=None, idem=False, arc=None):
    if arc is None:
        arc = (_IdemArchive if idem else Archive)(tmp / f"arc-{uuid.uuid4().hex[:6]}.db")
        if not idem: _OPEN_ARCS.append(arc)
    for ns, seat in (("demo", "alice"), ("demo", "bob")):
        arc.upsert_seat(ns, seat, "card", json.dumps({"name": seat, "worktree": "w"}))
        arc.upsert_seat(ns, seat, "status", json.dumps({"status": "online", "holder": "1-a", "machine": "m", "timestamp": "2026-12-27T00:00:00+08:00"})); arc.ensure_seat_if_absent(ns, seat)
    arc.mcp_agent_allow("demo", "alice")
    return SimpleNamespace(archive=arc, _client=_Client(), hub=_Hub(), connected=_Conn(True), args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883), mcp_coldstart_window=3600.0, _hidden_ns=set(), last_update="now", instance_id=(fed.instance_id if fed and fed.enabled else "local"), federation_config=fed, federation_bridge=bridge, federation_router=(RT.FederationRouter(fed) if fed and fed.enabled else None))
def _leg_config_and_crypto(tmp):
    off = FC.load_federation_config({}, local_instance_id="local")
    expect(off.enabled is False, "缺省必须关闭")
    for bad in ("yes", 1, []):
        try:
            FC.load_federation_config(_raw_cfg(extra={"enabled": bad}), local_instance_id="inst-aaaaaaaaaaaa")
            raise AssertionError("非 bool enabled 未拒")
        except FC.FederationConfigError as exc:
            expect("enabled" in str(exc), f"enabled 错误缺失：{exc}")
    for field in ("revoked", "active"):
        raw = _raw_cfg(); raw["bridge_keys"][0][field] = "not-bool"
        try:
            FC.load_federation_config(raw, local_instance_id="inst-aaaaaaaaaaaa")
            raise AssertionError(f"非 bool {field} 未拒")
        except FC.FederationConfigError as exc:
            expect(field in str(exc), f"{field} 错误缺失：{exc}")
    try:
        raw = _raw_cfg(); raw["bridge_keys"] = [{"kid": "kb", "secret": "s-b-0123456789", "origins": ["inst-bbbbbbbbbbbb"]}]
        FC.load_federation_config(raw, local_instance_id="inst-aaaaaaaaaaaa")
        raise AssertionError("无本实例签名密钥未拒")
    except FC.FederationConfigError as exc:
        expect("bridge_keys" in str(exc), f"本实例密钥错误缺失：{exc}")
    only_peer = FC.FederationConfig(instance_id="inst-aaaaaaaaaaaa",
                                    bridge_keys=(FC.BridgeKey("k", b"s", frozenset({"inst-bbbbbbbbbbbb"})),))
    expect(only_peer.signing_key() is None, "signing_key 不得回退 active[0]")
    try:
        FC.load_federation_config({"enabled": True, "peers": [], "bridge_keys": [],
                                   "listen_host": "0.0.0.0"}, local_instance_id="local")
        raise AssertionError("开启态 local/缺项未被拒")
    except FC.FederationConfigError as exc:
        blob = str(exc)
        for needle in ("local_instance_id", "peers", "bridge_keys", "bridge_credentials", "listen_host"):
            expect(needle in blob, f"配置错误未一次列齐 {needle}：{blob}")
    for host in ("0.0.0.0", "::", "bad host", "foo_bar", "*"):
        try:
            FC.load_federation_config(_raw_cfg(extra={"broker_host": host}), local_instance_id="inst-aaaaaaaaaaaa")
            raise AssertionError(f"非法 broker_host 未拒：{host}")
        except FC.FederationConfigError as exc:
            expect("broker_host" in str(exc), f"broker_host 错误缺失：{exc}")
    for host in ("broker", "localhost", "127.0.0.1"):
        raw = _raw_cfg(extra={"broker_host": host}); raw["peers"][0]["broker_host"] = host
        cfg_h = FC.load_federation_config(raw, local_instance_id="inst-aaaaaaaaaaaa")
        expect(cfg_h.broker_host == host and cfg_h.peers["inst-bbbbbbbbbbbb"].broker_host == host,
               f"合法连接主机被拒：{cfg_h}")
    try:
        FC.load_federation_config(_raw_cfg(extra={"listen_host": "::"}), local_instance_id="inst-aaaaaaaaaaaa")
        raise AssertionError("listen :: 未拒")
    except FC.FederationConfigError as exc:
        expect("listen_host" in str(exc), "listen_host :: 原因缺失")
    try:
        FC.load_federation_config(_raw_cfg(extra={"listen_host": "10.0.0.5"}), local_instance_id="inst-aaaaaaaaaaaa")
        raise AssertionError("非 tailnet 监听未拒")
    except FC.FederationConfigError:
        pass
    try:
        FC.load_federation_config(_raw_cfg(extra={"protocol": "3.1.1"}), local_instance_id="inst-aaaaaaaaaaaa")
        raise AssertionError("MQTT 3.1.1 未拒")
    except FC.FederationConfigError as exc:
        expect("MQTT5" in str(exc), f"MQTT3.1.1 文案异常：{exc}")
    tail = FC.load_federation_config(_raw_cfg(extra={"listen_host": "100.64.1.2"}),
                                     local_instance_id="inst-aaaaaaaaaaaa")
    expect(tail.listen_host == "100.64.1.2", "tailnet 监听应允许")
    cfg = FC.load_federation_config(_raw_cfg(), local_instance_id="inst-aaaaaaaaaaaa")
    expect(cfg.enabled and cfg.instance_id == "inst-aaaaaaaaaaaa"
           and "inst-bbbbbbbbbbbb" in cfg.peers and "k1" in cfg.keys_by_kid, f"合法配置异常：{cfg}")
    raw_np = _raw_cfg(extra={"bridge_principal": "top"})
    raw_np["peers"][0].pop("bridge_principal")
    cfg_np = FC.load_federation_config(raw_np, local_instance_id="inst-aaaaaaaaaaaa")
    expect(cfg_np.principal_for_origin("inst-bbbbbbbbbbbb") == "" and not cfg_np.principal_allows("top", "inst-bbbbbbbbbbbb") and not cfg_np.principal_allows("inst-bbbbbbbbbbbb", "inst-bbbbbbbbbbbb") and not cfg_np.principal_allows("bridge-b", "inst-bbbbbbbbbbbb"), "顶层 bridge_principal/别名不得自动扩权")
    expect(cfg.principal_allows("bridge-b", "inst-bbbbbbbbbbbb") and not cfg.principal_allows("bridge-a", "inst-bbbbbbbbbbbb") and not cfg.principal_allows("inst-bbbbbbbbbbbb", "inst-bbbbbbbbbbbb"), "显式 bridge_principal 映射异常")
    inner = _inner("inst-aaaaaaaaaaaa"); signed = CR.sign_inner_payload(inner, secret=b"secret-one-0123456789", kid="k1")
    expect(signed["sig_alg"] == "hmac-sha256" and signed["kid"] == "k1" and len(signed["sig"]) == 64, "签名形状异常")
    CR.verify_inner_payload(signed, keys_by_kid=cfg.keys_by_kid, expected_origin="inst-aaaaaaaaaaaa")
    try:
        CR.verify_inner_payload(dict(signed, body="tampered"), keys_by_kid=cfg.keys_by_kid,
                                expected_origin="inst-aaaaaaaaaaaa")
        raise AssertionError("篡改仍验签")
    except CR.FederationCryptoError as exc:
        expect(exc.code == "invalid_signature", f"篡改错误码异常：{exc.code}")
    try:
        CR.verify_inner_payload(dict(signed, kid="nope"), keys_by_kid=cfg.keys_by_kid,
                                expected_origin="inst-aaaaaaaaaaaa")
        raise AssertionError("未知 kid 放行")
    except CR.FederationCryptoError as exc:
        expect(exc.code == "unknown_kid", f"未知 kid 错误码异常：{exc.code}")
    other_cfg = FC.load_federation_config(_raw_cfg(extra={ "bridge_keys": [ {"kid": "kl", "secret": "secret-l-0123456789", "origins": ["inst-aaaaaaaaaaaa"]}, {"kid": "kb", "secret": "secret-b-0123456789", "origins": ["inst-bbbbbbbbbbbb"]}, ]}), local_instance_id="inst-aaaaaaaaaaaa")
    signed_wrong = CR.sign_inner_payload(_inner("inst-aaaaaaaaaaaa"), secret=b"secret-b-0123456789", kid="kb")
    try:
        CR.verify_inner_payload(signed_wrong, keys_by_kid=other_cfg.keys_by_kid, expected_origin="inst-aaaaaaaaaaaa")
        raise AssertionError("kid 跨 origin 授权未拒")
    except CR.FederationCryptoError as exc:
        expect(exc.code == "kid_not_authorized", f"kid 越权码异常：{exc.code}")
    signed_peer = CR.sign_inner_payload(_inner("inst-bbbbbbbbbbbb"), secret=b"secret-one-0123456789", kid="k1")
    rot = FC.load_federation_config(_raw_cfg(extra={"bridge_keys": [ {"kid": "k1", "secret": "secret-one-0123456789", "origins": ["inst-aaaaaaaaaaaa"], "revoked": True}, {"kid": "k2", "secret": "secret-two-0123456789", "origins": ["inst-aaaaaaaaaaaa"]}]}), local_instance_id="inst-aaaaaaaaaaaa")
    expect("k1" not in rot.keys_by_kid and "k2" in rot.keys_by_kid, "双钥撤销映射异常")
    CR.verify_inner_payload(CR.sign_inner_payload(_inner("inst-aaaaaaaaaaaa"), secret=b"secret-two-0123456789", kid="k2"),
                            keys_by_kid=rot.keys_by_kid, expected_origin="inst-aaaaaaaaaaaa")
    route = _route("inst-bbbbbbbbbbbb", origin_arrival_ms=1700000000123); enc = CR.encode_route_header(route)
    expect(" " not in enc and enc.startswith('{"origin_instance":'), f"路由头非紧凑：{enc}")
    expect(CR.decode_route_header(_paho_props(enc), transport="mqtt5") == route, "MQTT5 路由头往返失败")
    dup_props = Properties(PacketTypes.PUBLISH); dup_props.UserProperty = [(CR.ROUTE_PROPERTY_KEY, enc), (CR.ROUTE_PROPERTY_KEY, enc)]
    try:
        CR.decode_route_header(dup_props, transport="mqtt5")
        raise AssertionError("重复 mqtt-agent-route 属性放行")
    except CR.FederationCryptoError as exc:
        expect(exc.code == "route_duplicate", f"重复属性码异常：{exc.code}")
    try:
        CR.decode_route_header(Properties(PacketTypes.PUBLISH), transport="mqtt5")
        raise AssertionError("缺路由头放行")
    except CR.FederationCryptoError as exc:
        expect(exc.code == "route_missing", f"缺路由头码异常：{exc.code}")
    dup_json = ('{"origin_instance":"inst-bbbbbbbbbbbb","origin_instance":"inst-bbbbbbbbbbbb",'
                '"hops":0,"max_hops":4,"seen_instances":[],"origin_arrival_ms":1}')
    try:
        CR.decode_route_header({"route": dup_json}, transport="https")
        raise AssertionError("重复 JSON 键放行")
    except CR.FederationCryptoError as exc:
        expect(exc.code == "route_duplicate_key", f"重复 JSON 键码异常：{exc.code}")
    expect(CR.decode_route_header({"route": route}, transport="https") == route, "HTTPS 顶层 route 解析失败")
    raw_inner = CR.canonical_json_bytes(signed_peer); good_route = _route("inst-bbbbbbbbbbbb")
    res = CR.validate_inbound_federated(raw_inner, good_route, cfg=cfg, bridge_principal="bridge-b")
    expect(res.get("ok") is True and res["inner"]["origin_instance"] == "inst-bbbbbbbbbbbb"
           and res["origin_instance"] == "inst-bbbbbbbbbbbb", f"合法入站失败：{res}")
    expect(raw_inner == CR.canonical_json_bytes(res["inner"]), "内层 canonical 字节被改写")
    disabled = FC.load_federation_config({}, local_instance_id="inst-aaaaaaaaaaaa")
    expect(CR.validate_inbound_federated(raw_inner, good_route, cfg=disabled, bridge_principal="bridge-b")["reason"]
           == "federation_disabled", "联邦关闭未拒")
    clone = CR.sign_inner_payload(_inner("inst-aaaaaaaaaaaa"), secret=b"secret-one-0123456789", kid="k1")
    clone_res = CR.validate_inbound_federated(CR.canonical_json_bytes(clone), _route("inst-aaaaaaaaaaaa"),
                                              cfg=cfg, bridge_principal="bridge-b")
    expect(clone_res["reason"] == "clone_conflict", f"克隆冲突未拒：{clone_res}")
    expect(CR.validate_inbound_federated(raw_inner, _route("inst-aaaaaaaaaaaa"), cfg=cfg,
                                         bridge_principal="bridge-b")["reason"] == "origin_mismatch", "origin 不一致未拒")
    expect(CR.validate_inbound_federated(raw_inner, _route("inst-bbbbbbbbbbbb", hops=5), cfg=cfg,
                                         bridge_principal="bridge-b")["reason"] == "hop_limit", "超跳未拒")
    expect(CR.validate_inbound_federated(raw_inner, _route("inst-bbbbbbbbbbbb", seen_instances=["inst-aaaaaaaaaaaa"]),
                                         cfg=cfg, bridge_principal="bridge-b")["reason"] == "loop_detected", "环路未拒")
    expect(CR.validate_inbound_federated(raw_inner, good_route, cfg=cfg,
                                         bridge_principal="evil")["reason"] == "bridge_principal_denied", "非白名单桥身份未拒")
    expect(CR.validate_inbound_federated(CR.canonical_json_bytes(dict(signed_peer, body="tampered")), good_route,
                                         cfg=cfg, bridge_principal="bridge-b")["reason"] == "invalid_signature", "入站篡改未拒")
    expect(CR.validate_inbound_federated(raw_inner, good_route, cfg=cfg,
                                         bridge_principal="inst-bbbbbbbbbbbb")["reason"] == "bridge_principal_denied",
           "peer 别名不应再放行")
    grp = {"v": 2, "id": "c" * 32, "origin_instance": "inst-bbbbbbbbbbbb", "room": "ops", "room_key": "inst-bbbbbbbbbbbb:demo/ops", "ns": "demo", "mention_all": True, "body": "hi @all @alice", "mentions": ["inst-aaaaaaaaaaaa:demo/alice", "alice", "inst-aaaaaaaaaaaa2:demo/alice", "inst-bbbbbbbbbbbb:demo/bob"]}
    lim = CR.FederatedMentionLimiter(capacity=1.0, refill_per_s=0.0)
    allow, matched = CR.apply_federated_group_policy(grp, local_instance_id="inst-aaaaaaaaaaaa", limiter=lim)
    expect(allow is True and matched == ["inst-aaaaaaaaaaaa:demo/alice"], f"@all 降权异常：{allow} {matched}")
    expect(grp["mention_all"] is True and grp["body"].startswith("hi @all"), "策略不应改写 inner")
    allow2, matched2 = CR.apply_federated_group_policy(grp, local_instance_id="inst-aaaaaaaaaaaa", limiter=lim)
    expect(allow2 is False and matched2 == [], f"令牌桶未限流：{allow2} {matched2}")
    allow3, _ = CR.apply_federated_group_policy(dict(grp, room="other", room_key="inst-bbbbbbbbbbbb:demo/other"),
                                                local_instance_id="inst-aaaaaaaaaaaa", limiter=lim)
    expect(allow3 is True, "不同 room_key 桶应独立")
    allow4, matched4 = CR.apply_federated_group_policy(
        {"origin_instance": "inst-bbbbbbbbbbbb", "mentions": ["alice"]},
        local_instance_id="inst-aaaaaaaaaaaa", limiter=CR.FederatedMentionLimiter(10, 0))
    expect(allow4 is False and matched4 == [], "裸 seat 不应唤醒")
    src = (APP_DIR / "federation_crypto.py").read_text(encoding="utf-8")
    def _fmut(tag, hit):
        tree = ast.parse(src); n = 0
        for node in ast.walk(tree):
            if isinstance(node, ast.If) and hit(node): node.test = ast.Constant(value=False); n += 1
        expect(n == 1, f"红锚 {tag} AST 命中 {n} 次（应恰 1）")
        ast.fix_missing_locations(tree)
        return _exec_module("federation_crypto", ast.unparse(tree), tag)
    def _has_call(node, fn, attr, frag):
        return any(isinstance(x, ast.Call) and isinstance(x.func, (ast.Name, ast.Attribute)) and (x.func.id if isinstance(x.func, ast.Name) else x.func.attr) == attr and any(isinstance(a, ast.Constant) and a.value == frag for a in x.args) for x in ast.walk(node)) if fn is None else any( isinstance(x, ast.Raise) and isinstance(x.exc, ast.Call) and isinstance(x.exc.func, ast.Name) and x.exc.func.id == fn and any(isinstance(a, ast.Constant) and a.value == frag for a in x.exc.args) for x in ast.walk(node))
    m = _fmut("clone", lambda node: _has_call(node, None, "_reject", "clone_conflict"))
    try:
        expect(m.validate_inbound_federated(CR.canonical_json_bytes(clone), _route("inst-aaaaaaaaaaaa"),
                                            cfg=cfg, bridge_principal="bridge-b").get("reason") != "clone_conflict",
               "红锚 1 假锚")
    finally:
        sys.modules.pop(m.__name__, None)
    m2 = _fmut("kid", lambda node: _has_call(node, "FederationCryptoError", "raise", "kid_not_authorized")); orig_rej, m2_ok = False, False
    try:
        try:
            CR.verify_inner_payload(signed_wrong, keys_by_kid=other_cfg.keys_by_kid, expected_origin="inst-aaaaaaaaaaaa")
        except CR.FederationCryptoError:
            orig_rej = True
        try:
            m2.verify_inner_payload(signed_wrong, keys_by_kid=other_cfg.keys_by_kid, expected_origin="inst-aaaaaaaaaaaa")
            m2_ok = True
        except CR.FederationCryptoError:
            m2_ok = False
        expect(orig_rej and m2_ok, f"kid_not_authorized 变异对比失效：orig_rej={orig_rej} m2_ok={m2_ok}")
    finally:
        sys.modules.pop(m2.__name__, None)
def _exec_module(name, src, tag):
    mod = types.ModuleType(f"_b63_{name}_{tag}_{uuid.uuid4().hex[:6]}"); mod.__file__, mod.__package__ = str(APP_DIR / f"{name}.py"), ""
    sys.modules[mod.__name__] = mod
    exec(compile(src, mod.__file__, "exec"), mod.__dict__)
    return mod
def _leg_router_card_doctor():
    cfg = FC.load_federation_config(_raw_cfg(extra={'transport_caps': {'wss': {'available': True, 'endpoint': 'https://user:pass@example.invalid/path?token=secret-token', 'auth': 'mtls', 'note': 'password=leak'}, 'tailscale': {'available': True, 'endpoint': '100.64.1.2:9000'}, 'relay': {'available': True, 'auth': 'Bearer secret-xyz', 'note': 'token=leak'}, 'direct_v6': {'available': True}}}), local_instance_id='inst-aaaaaaaaaaaa')

    class A:

        def __init__(self, online=True, name=''):
            self.online, self.name = (online, name)

        def send(self, env):
            return {'ok': True, 'sent': env}
    all_on = {'tailscale': A(True), 'wss': A(True), 'relay': A(True)}
    expect(RT.FederationRouter(cfg, transports=all_on).select_transport('inst-bbbbbbbbbbbb') == 'tailscale', 'tailscale 优先异常')
    expect(RT.FederationRouter(cfg, transports={'tailscale': A(False), 'wss': A(True), 'relay': A(True)}).select_transport('inst-bbbbbbbbbbbb') == 'wss', 'wss 次选异常')
    expect(RT.FederationRouter(cfg, transports={'tailscale': A(False), 'wss': A(False), 'relay': A(True)}).select_transport('inst-bbbbbbbbbbbb') == 'relay', 'relay 三选异常')
    try:
        RT.FederationRouter(cfg, transports={'tailscale': A(False), 'wss': A(False), 'relay': A(False), 'direct_v6': A(True)}).select_transport('inst-bbbbbbbbbbbb')
        raise AssertionError('全离线仍选 transport')
    except RT.FederationRouteError as exc:
        expect(exc.code == 'broker_unavailable' and exc.retryable is True, '全离线语义异常')
    try:
        RT.FederationRouter(cfg, transports=all_on).select_transport('inst-unknown')
        raise AssertionError('未知实例未 not_found')
    except RT.FederationRouteError as exc:
        expect(exc.code == 'not_found' and exc.retryable is False, '未知实例语义异常')
    expect(RT.FederationRouter(cfg).select_transport('inst-bbbbbbbbbbbb') == 'wss', '配置 transports 回退异常')
    try:
        echo_router = RT.FederationRouter(cfg, transports={'wss': {'online': True, 'endpoint': 'https://x'}})
        echo_router.send_envelope('inst-bbbbbbbbbbbb', {'route': _route('inst-aaaaaaaaaaaa')})
        raise AssertionError('默认回声适配器未拒')
    except RT.FederationRouteError as exc:
        expect(exc.code == 'broker_unavailable', f'回声适配器错误码异常：{exc.code}')
    base = {'name': 'alice', 'endpoints': {'inbox': 'demo/tasks/alice/inbox', 'mode': 'pull'}, 'secret': 'should-be-stripped'}
    card = RT.build_federation_card(base, cfg)
    expect(base == {'name': 'alice', 'endpoints': {'inbox': 'demo/tasks/alice/inbox', 'mode': 'pull'}, 'secret': 'should-be-stripped'}, 'build_federation_card 修改入参')
    eps = card['endpoints']
    expect(eps['instance']['instance_id'] == 'inst-aaaaaaaaaaaa' and set(eps['transport_caps']) == {'relay', 'wss', 'tailscale', 'direct_v4', 'direct_v6'}, f'名片能力向量异常：{eps}')
    expect(eps['transport_caps']['direct_v6']['available'] is False, 'direct_v6 不应 available')
    tc = eps['transport_caps']
    expect('note' not in tc['wss'] and tc['wss']['auth'] == 'mtls' and ('auth' not in tc['relay']) and ('note' not in tc['relay']), f'名片 auth/note 未收紧：{tc}')
    blob = json.dumps(card, ensure_ascii=False)
    for secret in ('secret-one-0123456789', 'bridge-pass-0123456789', 'secret-token', 'user:pass', 'should-be-stripped', 'leak', 'secret-xyz'):
        expect(secret not in blob, f'名片泄露 {secret!r}')
    expect('secret' not in card, '名片敏感字段未剥离')
    try:
        RT.build_federation_card({'name': 'alice', 'note': 'password=boom'}, cfg)
        raise AssertionError('名片凭据形态未拦截')
    except CR.FederationCryptoError as exc:
        expect(exc.code == 'card_secret_leak', f'凭据形态码异常：{exc.code}')
    expect(RT.federation_doctor_view(None, None, 'local') == {'enabled': False, 'mode': 'single', 'instance_id': 'local'}, '关闭态 doctor 漂移')
    doc = RT.federation_doctor_view(cfg, RT.FederationRouter(cfg), 'inst-aaaaaaaaaaaa')
    expect(doc['enabled'] is True and doc['mode'] == 'federated' and (doc['peers'][0]['transport'] == 'wss'), f'doctor 异常：{doc}')
    dblob = json.dumps(doc, ensure_ascii=False)
    for secret in ('secret-one-0123456789', 'bridge-pass-0123456789', 'secret-token'):
        expect(secret not in dblob, f'doctor 泄露 {secret!r}')
def _leg_bridge_and_mcp(tmp):
    cfg_a = FC.load_federation_config(_raw_cfg(), local_instance_id="inst-aaaaaaaaaaaa")
    cfg_b = FC.load_federation_config(_raw_cfg( local="inst-bbbbbbbbbbbb", peer="inst-aaaaaaaaaaaa", extra={"peers": [{"instance_id": "inst-aaaaaaaaaaaa", "allowed_origins": ["inst-aaaaaaaaaaaa"], "bridge_principal": "bridge-a", "broker_host": "127.0.0.1", "broker_port": 1883, "transports": {"wss": {"online": True}}}], "bridge_keys": [{"kid": "k1", "secret": "secret-one-0123456789", "origins": ["inst-bbbbbbbbbbbb", "inst-aaaaaaaaaaaa"]}]}), local_instance_id="inst-bbbbbbbbbbbb")
    sent = []; raw_a = _raw_cfg()
    raw_a["peers"][0]["transports"] = {"wss": {
        "online": True, "broker_host": "127.0.0.1", "broker_port": 1883,
        "send": lambda env: (sent.append(env) or {"ok": True, "transport": "wss"})}}
    cfg_send = FC.load_federation_config(raw_a, local_instance_id="inst-aaaaaaaaaaaa"); bridge_a = BR.FederationBridge(cfg_send)
    actor, target = Address("inst-aaaaaaaaaaaa", "demo", "alice"), Address("inst-bbbbbbbbbbbb", "demo", "bob")
    inner = RT.build_federated_private_inner(actor, target, "cross-hello", kind="notice")
    out = bridge_a.forward_outbound("inst-bbbbbbbbbbbb", "private", inner)
    expect(out.get("ok") is True and len(sent) == 1, f"HTTPS 信封出站失败：{out}")
    env = sent[0]
    expect(isinstance(env.get("route"), dict) and env["route"]["origin_instance"] == "inst-aaaaaaaaaaaa", "信封缺 route")
    raw_inner, route = BR.decode_federation_envelope(env); sig_inner = json.loads(raw_inner.decode("utf-8"))
    expect(sig_inner["origin_instance"] == "inst-aaaaaaaaaaaa" and sig_inner["to_instance"] == "inst-bbbbbbbbbbbb",
           "跨实例内层丢 origin/to_instance")
    CR.verify_inner_payload(sig_inner, keys_by_kid=cfg_a.keys_by_kid, expected_origin="inst-aaaaaaaaaaaa")
    relayed = []
    raw_relay = _raw_cfg(local="inst-bbbbbbbbbbbb", peer="inst-aaaaaaaaaaaa", extra={ "peers": [ {"instance_id": "inst-aaaaaaaaaaaa", "allowed_origins": ["inst-aaaaaaaaaaaa"], "bridge_principal": "bridge-a", "transports": {"wss": {"online": True}}}, {"instance_id": "inst-cccccccccccc", "allowed_origins": ["inst-cccccccccccc"], "bridge_principal": "bridge-c", "transports": {"wss": { "online": True, "send": lambda e: (relayed.append(e) or {"ok": True, "transport": "wss"})}}}], "bridge_keys": [{"kid": "k1", "secret": "secret-one-0123456789", "origins": ["inst-aaaaaaaaaaaa", "inst-bbbbbbbbbbbb", "inst-cccccccccccc"]}]})
    cfg_relay = FC.load_federation_config(raw_relay, local_instance_id="inst-bbbbbbbbbbbb"); bridge_relay = BR.FederationBridge(cfg_relay)
    out_relay = bridge_relay.forward_outbound("inst-cccccccccccc", "private", sig_inner, route=route)
    expect(out_relay.get("ok") is True and len(relayed) == 1, f"中继转发失败：{out_relay}")
    raw_relayed, route_relayed = BR.decode_federation_envelope(relayed[0])
    expect(route_relayed["hops"] == 1 and route_relayed["seen_instances"] == ["inst-bbbbbbbbbbbb"]
           and route_relayed["origin_instance"] == "inst-aaaaaaaaaaaa", f"中继路由未推进：{route_relayed}")
    expect(raw_relayed == raw_inner, "中继 canonical 转发改字节")
    raw_nc = json.dumps(sig_inner, ensure_ascii=False, sort_keys=False, separators=(", ", ": ")).encode("utf-8")
    expect(raw_nc != CR.canonical_json_bytes(sig_inner), "测试载荷不应是 canonical")
    relayed.clear()
    out_nc = bridge_relay.forward_outbound("inst-cccccccccccc", "private", sig_inner, route=route, raw_inner=raw_nc)
    expect(out_nc.get("ok") is True and len(relayed) == 1, f"非 canonical 中继失败：{out_nc}")
    expect(BR.decode_federation_envelope(relayed[0])[0] == raw_nc, "中继重序列化破了原字节零改动")
    no_fi = CR.sign_inner_payload(_inner("inst-aaaaaaaaaaaa", id="e" * 32), secret=b"secret-one-0123456789", kid="k1")
    relayed.clear()
    out_no_fi = bridge_relay.forward_outbound("inst-cccccccccccc", "private", no_fi, route=route)
    expect(out_no_fi.get("ok") is True, f"无 from_instance 签名中继失败：{out_no_fi}")
    parsed_no_fi = json.loads(BR.decode_federation_envelope(relayed[0])[0].decode("utf-8"))
    expect("from_instance" not in parsed_no_fi, "验签前 setdefault 改键")
    delivered = []; bridge_b = BR.FederationBridge(cfg_b, on_deliver=lambda i, m: delivered.append((i, m)))
    res = bridge_b.receive_envelope(env, bridge_principal="bridge-a")
    expect(res.get("ok") is True and res.get("delivered") is True and len(delivered) == 1
           and delivered[0][0]["body"] == "cross-hello" and delivered[0][1]["transport"] == "https",
           f"HTTPS 入站投递失败：{res}")
    bad = bridge_b.receive_envelope(env, bridge_principal="evil-bridge")
    expect(bad.get("ok") is False and bad.get("reason") == "bridge_principal_denied", f"非白名单桥未拒：{bad}")
    expect(bridge_b.receive_envelope(env).get("reason") == "bridge_principal_denied"
           and bridge_b.receive_envelope(env, bridge_principal="  ").get("reason") == "bridge_principal_denied",
           "HTTPS 省略/空 principal 未拒")
    raw_dup = (b'{"route":' + json.dumps(env["route"]).encode() + b',"payload":'
               + json.dumps(env["payload"]).encode() + b',"payload":"x"}')
    expect(bridge_b.receive_envelope(raw_dup, bridge_principal="bridge-a").get("reason") == "route_duplicate_key",
           "原始信封重复顶层键未拒")
    expect(bridge_b.receive_envelope_raw(raw_dup, bridge_principal="bridge-a").get("reason") == "route_duplicate_key",
           "receive_envelope_raw 重复键未拒")
    env_bad_origin = BR.encode_federation_envelope(b"{}", _route("inst-cccccccccccc"))
    expect(bridge_b.receive_envelope(env_bad_origin, bridge_principal="bridge-a").get("reason") == "origin_not_allowed",
           "HTTPS 非白名单 origin 未拒")
    bridge_off = BR.FederationBridge(FC.load_federation_config({}, local_instance_id="inst-bbbbbbbbbbbb"),
                                     on_deliver=lambda i, m: delivered.append((i, m)))
    expect(bridge_off.receive_envelope(env, bridge_principal="bridge-a").get("reason") == "federation_disabled",
           "联邦关闭未拒")
    cap = _CaptureArchive(); bridge_cap = BR.FederationBridge(cfg_b, archive=cap)
    expect(bridge_cap.receive_envelope(env, bridge_principal="bridge-a").get("ok") is True, "HTTPS 私信 archive 失败")
    priv_call = cap.calls[0]
    expect(priv_call[0] == "private" and priv_call[1].get("origin_instance") == "inst-aaaaaaaaaaaa"
           and priv_call[1].get("topic") and priv_call[1].get("ns") == "demo", f"私信 archive 参数异常：{priv_call}")
    grp_inner = {"v": 2, "id": "f" * 32, "origin_instance": "inst-aaaaaaaaaaaa", "from": "alice",
                 "from_ns": "demo", "room": "ops", "ns": "demo", "to_instance": "inst-bbbbbbbbbbbb",
                 "body": "grp", "mentions": [], "mention_all": False, "ts_ms": 1700000000000}
    signed_grp = CR.sign_inner_payload(grp_inner, secret=b"secret-one-0123456789", kid="k1"); raw_grp = CR.canonical_json_bytes(signed_grp)
    grp_env = BR.encode_federation_envelope(raw_grp, _route("inst-aaaaaaaaaaaa"))
    expect(bridge_cap.receive_envelope(grp_env, bridge_principal="bridge-a").get("ok") is True, "HTTPS 群 archive 失败")
    grp_call = cap.calls[-1]
    expect(grp_call[0] == "group" and grp_call[1].get("room_key") == "inst-aaaaaaaaaaaa:demo/ops"
           and grp_call[1].get("origin_instance") == "inst-aaaaaaaaaaaa", f"群 archive 参数异常：{grp_call}")
    expect(bridge_cap._handle_inbound(raw_grp, _route("inst-aaaaaaaaaaaa"), transport="mqtt5",
                                      topic="v2/inst-aaaaaaaaaaaa/demo/groups/other/messages",
                                      principal="bridge-a").get("reason") == "room_mismatch", "群 room 不一致未拒")
    grp_bad_target = dict(grp_inner, id="9" * 32, to_instance="inst-cccccccccccc")
    raw_bad = CR.canonical_json_bytes(CR.sign_inner_payload(grp_bad_target, secret=b"secret-one-0123456789", kid="k1"))
    expect(bridge_cap.receive_envelope(BR.encode_federation_envelope(raw_bad, _route("inst-aaaaaaaaaaaa")),
                                       bridge_principal="bridge-a").get("reason") == "target_instance_mismatch",
           "目标实例非本实例未拒")
    lim_b = CR.FederatedMentionLimiter(capacity=1.0, refill_per_s=0.0, max_buckets=2, ttl_s=10.0)
    bridge_lim = BR.FederationBridge(cfg_b, limiter=lim_b)
    grp_lim = dict(grp_inner, id="7" * 32, mention_all=True,
                   mentions=["inst-bbbbbbbbbbbb:demo/bob"], room_key="inst-aaaaaaaaaaaa:demo/ops")
    raw_lim = CR.canonical_json_bytes(CR.sign_inner_payload(grp_lim, secret=b"secret-one-0123456789", kid="k1"))
    res1 = bridge_lim._handle_inbound(raw_lim, _route("inst-aaaaaaaaaaaa"), transport="https", principal="bridge-a")
    expect(res1.get("ok") is True and res1["meta"]["mention_all"] is False and res1["meta"]["wake_allowed"] is True and res1["meta"]["rate_limited"] is False and res1["meta"]["effective_mentions"] == ["inst-bbbbbbbbbbbb:demo/bob"] and res1["meta"]["raw_inner_bytes"] == raw_lim and res1["inner"]["mention_all"] is True, f"桥群降权/meta 异常：{res1}")
    res2 = bridge_lim._handle_inbound(raw_lim, _route("inst-aaaaaaaaaaaa"), transport="https", principal="bridge-a")
    expect(res2.get("ok") is True and res2["meta"]["wake_allowed"] is False
           and res2["meta"]["rate_limited"] is True and res2["meta"]["effective_mentions"] == [],
           f"桥令牌桶未生效：{res2}")
    grp_rand = dict(grp_inner, id="8" * 32, room_key="random-bucket")
    raw_rand = CR.canonical_json_bytes(CR.sign_inner_payload(grp_rand, secret=b"secret-one-0123456789", kid="k1"))
    expect(bridge_cap._handle_inbound(raw_rand, _route("inst-aaaaaaaaaaaa"), transport="https",
                                      principal="bridge-a").get("reason") == "room_key_invalid", "非法 room_key 未拒")
    clock = [0.0]; lim_small = CR.FederatedMentionLimiter(5.0, 0.0, max_buckets=2, ttl_s=10.0, clock=lambda: clock[0])
    for i in range(3):
        lim_small.allow("inst-aaaaaaaaaaaa", f"inst-aaaaaaaaaaaa:demo/r{i}")
    expect(len(lim_small._buckets) == 2, "令牌桶无界/LRU 未淘汰")
    clock[0] = 11.0
    lim_small.allow("inst-aaaaaaaaaaaa", "inst-aaaaaaaaaaaa:demo/new")
    expect(len(lim_small._buckets) == 1, "令牌桶 TTL 未淘汰")
    expect(BR.FederationBridge(cfg_b).limiter is not None, "limiter=None 不得无限制放行")
    raw_m = _raw_cfg(); raw_m["peers"][0]["transports"] = {"wss": {"online": True, "broker_host": "127.0.0.1", "broker_port": 1883}}
    cfg_m = FC.load_federation_config(raw_m, local_instance_id="inst-aaaaaaaaaaaa"); bridge_m = BR.FederationBridge(cfg_m)
    captured = {}
    class _FakeMqtt:
        def publish(self, topic, payload, qos=1, properties=None):
            captured.update(topic=topic, payload=payload, qos=qos, props=properties)
            return _PubInfo()
    bridge_m._target_client = lambda *a, **k: _FakeMqtt()
    out_m = bridge_m.forward_outbound("inst-bbbbbbbbbbbb", "private",
                                      RT.build_federated_private_inner(actor, target, "mqtt-hello"))
    expect(out_m.get("ok") is True and captured.get("topic") == "v2/inst-aaaaaaaaaaaa/demo/tasks/bob/inbox",
           f"MQTT5 主题异常：{captured}")
    props = captured.get("props"); ups = getattr(props, "UserProperty", []) if props is not None else []
    expect(len(ups) == 1 and ups[0][0] == CR.ROUTE_PROPERTY_KEY, f"MQTT5 属性非单一：{ups}")
    expect(CR.decode_route_header(props, transport="mqtt5")["origin_instance"] == "inst-aaaaaaaaaaaa", "MQTT5 route 解析异常")
    CR.verify_inner_payload(json.loads(captured["payload"].decode("utf-8")), keys_by_kid=cfg_m.keys_by_kid,
                            expected_origin="inst-aaaaaaaaaaaa")
    try:
        BR._require_mqtt5("3.1.1")
        raise AssertionError("MQTT 3.1.1 未拒")
    except RT.FederationRouteError as exc:
        expect(exc.code == "forbidden", "MQTT3.1.1 错误码异常")
    BR._require_mqtt5("mqtt5")
    mq_bridge = BR.FederationBridge(cfg_m)
    mq_signed = CR.sign_inner_payload(_inner("inst-bbbbbbbbbbbb", id="1" * 32, to="alice"), secret=b"secret-one-0123456789", kid="k1")
    mq_props = _paho_props(CR.encode_route_header(_route("inst-bbbbbbbbbbbb")))
    mq_bridge._on_mqtt_message(None, None, SimpleNamespace(
        topic="v2/inst-bbbbbbbbbbbb/demo/tasks/alice/inbox", payload=CR.canonical_json_bytes(mq_signed), properties=mq_props))
    expect(len(mq_bridge.delivered) == 1 and mq_bridge.delivered[0]["meta"]["principal"] == "bridge-b", "MQTT 显式 principal 未生效")
    raw_np = _raw_cfg(extra={"bridge_principal": "top"})
    raw_np["peers"][0].pop("bridge_principal")
    cfg_np = FC.load_federation_config(raw_np, local_instance_id="inst-aaaaaaaaaaaa"); mq_np = BR.FederationBridge(cfg_np)
    mq_np._on_mqtt_message(None, None, SimpleNamespace(
        topic="v2/inst-bbbbbbbbbbbb/demo/tasks/alice/inbox", payload=CR.canonical_json_bytes(mq_signed), properties=mq_props))
    expect(not mq_np.delivered and mq_np.audit_events[-1]["reason"] == "bridge_principal_denied", "MQTT 自证 principal 未拒")
    class _AckClient:
        def __init__(self, rc=0):
            self.rc, self.on_publish, self.on_subscribe = rc, lambda *a: None, lambda *a: None
        def publish(self, topic, payload, qos=1, properties=None):
            self.on_publish(self, None, 7, self.rc)
            return SimpleNamespace(rc=0, mid=7, wait_for_publish=lambda timeout=None: None)
        def subscribe(self, topics):
            self.on_subscribe(self, None, 9, [self.rc])
            return (0, 9)
        def disconnect(self):
            pass
        def loop_stop(self):
            pass
    bridge_pub = BR.FederationBridge(cfg_m); ack_bad = _AckClient(128)
    ack_bad.on_publish = lambda c, u, mid, reason_code=None, properties=None: bridge_pub._ack_mark(
        bridge_pub._pub_acks, c, mid, reason_code)
    bridge_pub._target_client = lambda *a, **k: ack_bad
    try:
        bridge_pub.forward_outbound("inst-bbbbbbbbbbbb", "private",
                                    RT.build_federated_private_inner(actor, target, "pub-fail"))
        raise AssertionError("PUBACK 128 仍报 ok")
    except RT.FederationRouteError as exc:
        expect(exc.code == "broker_unavailable", "PUBACK 拒绝码异常")
    ack_ok = _AckClient(0)
    ack_ok.on_publish = lambda c, u, mid, reason_code=None, properties=None: bridge_pub._ack_mark(
        bridge_pub._pub_acks, c, mid, reason_code)
    bridge_pub._target_client = lambda *a, **k: ack_ok
    expect(bridge_pub.forward_outbound("inst-bbbbbbbbbbbb", "private",
                                       RT.build_federated_private_inner(actor, target, "pub-ok")).get("ok") is True,
           "PUBACK 成功失败")
    bridge_sub = BR.FederationBridge(cfg_m); sub_bad = _AckClient(128)
    sub_bad.on_subscribe = lambda c, u, mid, reason_codes=None, properties=None: bridge_sub._ack_mark(
        bridge_sub._sub_acks, c, mid, reason_codes)
    bridge_sub._connect_mqtt = lambda *a, **k: (sub_bad, threading.Event())
    try:
        bridge_sub.start()
        raise AssertionError("SUBACK 128 仍启动")
    except RT.FederationRouteError as exc:
        expect(exc.code == "broker_unavailable", "SUBACK 拒绝码异常")
    sub_ok = _AckClient(0)
    sub_ok.on_subscribe = lambda c, u, mid, reason_codes=None, properties=None: bridge_sub._ack_mark(
        bridge_sub._sub_acks, c, mid, reason_codes)
    bridge_sub._connect_mqtt = lambda *a, **k: (sub_ok, threading.Event())
    bridge_sub.start()
    expect(bridge_sub._started is True, "SUBACK 成功未启动")
    bridge_sub.stop()
    bridge = _FakeBridge(); gw = _make_gw(tmp, fed=cfg_a, bridge=bridge, idem=True)
    ctx = {"machine": "m1", "token_id": "t1", "auth_mode": "machine-token", "client_id": None, "node_name": "m1"}
    p, e = MT.dispatch_cloud_tool(gw, ctx, "bus_send", {
        "agent": "demo/alice", "to": ["inst-bbbbbbbbbbbb:demo/bob"], "body": "remote"})
    expect(not e and p.get("ok") is True and p["results"][0]["to"] == {"instance": "inst-bbbbbbbbbbbb", "ns": "demo", "seat": "bob"}
           and len(bridge.calls) == 1 and bridge.calls[0][2]["origin_instance"] == "inst-aaaaaaaaaaaa",
           f"跨实例 bus_send 失败：{p} {bridge.calls}")
    expect(not gw._client.sent, "跨实例 bus_send 不应落本地 v1")
    bridge_fail = _FakeBridge(fail_code="broker_unavailable"); gw2 = _make_gw(tmp, fed=cfg_a, bridge=bridge_fail)
    p2, e2 = MT.dispatch_cloud_tool(gw2, ctx, "bus_send", {
        "agent": "demo/alice", "to": ["demo/bob", "inst-bbbbbbbbbbbb:demo/bob"], "body": "mix"})
    expect(not e2 and p2.get("ok") is True and p2.get("partial") is True and p2["results"][0]["ok"] is True
           and p2["results"][1]["ok"] is False and len(gw2._client.sent) == 1, f"混合目标 partial 异常：{p2}")
    p3, e3 = MT.dispatch_cloud_tool(gw, ctx, "bus_send", {"agent": "inst-bbbbbbbbbbbb:demo/bob", "to": ["demo/bob"], "body": "bad"})
    expect(e3 and p3["error"]["code"] == "invalid_args", f"远端 agent 未拒：{p3}")
    gw_off = _make_gw(tmp, fed=None, bridge=bridge)
    p4, e4 = MT.dispatch_cloud_tool(gw_off, ctx, "bus_send", {"agent": "demo/alice", "to": ["inst-bbbbbbbbbbbb:demo/bob"], "body": "no"})
    expect(e4 and p4["error"]["code"] == "invalid_args", f"联邦关闭仍放行远端：{p4}")
    arc = _OriginArchive(tmp / "origin.db")
    arc.upsert_seat("demo", "alice", "card", json.dumps({"name": "alice"}))
    arc.mcp_agent_allow("demo", "alice")
    orig_p, orig_g = "b" * 32, "c" * 32
    arc.add_origin_private(orig_p, "demo", "alice", "bob", "inst-bbbbbbbbbbbb")
    arc.add_origin_group(orig_g, "demo", "ops", "bob", "inst-bbbbbbbbbbbb", "inst-bbbbbbbbbbbb:demo/ops")
    gw_orig = _make_gw(tmp, fed=cfg_a, bridge=bridge, arc=arc)
    bridge.calls.clear()
    pr, er = MT.dispatch_cloud_tool(gw_orig, ctx, "bus_send", {"agent": "demo/alice", "reply_to": orig_p[:8], "body": "reply"})
    expect(not er and pr.get("ok") is True and len(bridge.calls) == 1 and bridge.calls[0][0] == "inst-bbbbbbbbbbbb"
           and bridge.calls[0][2].get("reply_to_origin_instance") == "inst-bbbbbbbbbbbb"
           and bridge.calls[0][2].get("to_instance") == "inst-bbbbbbbbbbbb", f"私聊回源失败：{pr} {bridge.calls}")
    bridge.calls.clear()
    before_sent = len(gw_orig._client.sent)
    pg, eg = MT.dispatch_cloud_tool(gw_orig, ctx, "bus_send", {"agent": "demo/alice", "reply_to": orig_g[:8], "body": "grp-reply"})
    expect(not eg and pg.get("ok") is True and len(bridge.calls) == 1 and bridge.calls[0][0] == "inst-bbbbbbbbbbbb" and bridge.calls[0][1] == "group" and bridge.calls[0][2].get("origin_instance") == "inst-aaaaaaaaaaaa" and bridge.calls[0][2].get("to_instance") == "inst-bbbbbbbbbbbb" and bridge.calls[0][2].get("reply_to_origin_instance") == "inst-bbbbbbbbbbbb" and bridge.calls[0][2].get("room_key") == "inst-bbbbbbbbbbbb:demo/ops" and len(gw_orig._client.sent) == before_sent, f"群→群远端回源失败：{pg} {bridge.calls}")
    gw_nobridge = _make_gw(tmp, fed=cfg_a, bridge=None, arc=arc)
    pn, en = MT.dispatch_cloud_tool(gw_nobridge, ctx, "bus_send", {"agent": "demo/alice", "reply_to": orig_g[:8], "body": "x"})
    expect(en and pn["error"]["code"] == "broker_unavailable" and not gw_nobridge._client.sent, f"无桥远端群回复未拒：{pn}")
    bridge_r = _FakeBridge(fail_code="broker_unavailable"); gw_r = _make_gw(tmp, fed=cfg_a, bridge=bridge_r, idem=True)
    r1, e1 = MT.dispatch_cloud_tool(gw_r, ctx, "bus_send", {
        "agent": "demo/alice", "to": ["inst-bbbbbbbbbbbb:demo/bob"], "body": "idem-retry", "client_msg_id": "retry-1"})
    expect(e1 and r1.get("ok") is False and gw_r.archive.idem_calls == 1 and not gw_r.archive.pending
           and len(bridge_r.calls) == 1, f"全败幂等占位未释放：{r1} pending={gw_r.archive.pending}")
    bridge_r.fail_code = None
    r2, e2 = MT.dispatch_cloud_tool(gw_r, ctx, "bus_send", {
        "agent": "demo/alice", "to": ["inst-bbbbbbbbbbbb:demo/bob"], "body": "idem-retry", "client_msg_id": "retry-1"})
    expect(not e2 and r2.get("ok") is True and gw_r.archive.idem_calls == 2 and len(bridge_r.calls) == 2,
           f"全败后重试未成功：{r2} calls={len(bridge_r.calls)}")
    pq, eq = MT.dispatch_cloud_tool(gw_orig, ctx, "bus_query", {"agent": "demo/alice", "scope": "messages", "msg_id": "dddddddd"})
    expect(eq and pq["error"]["code"] == "ambiguous_target"
           and (pq["error"].get("details") or {}).get("candidates") == ["d" * 32, "d" * 31 + "e"]
           and pq["error"].get("hint") == "请给更长前缀", f"bus_query 丢 details/hint：{pq}")
    orig_handler = MT._HANDLERS["bus_doctor"]
    def _boom(*a, **k):
        raise _StoreErr("invalid_ack_token", "bad", details={"reason": "expired"}, hint="重新签发")
    MT._HANDLERS["bus_doctor"] = _boom
    try:
        pf, ef = MT.dispatch_cloud_tool(gw_orig, ctx, "bus_doctor", {"agent": "demo/alice"})
    finally:
        MT._HANDLERS["bus_doctor"] = orig_handler
    expect(ef and pf["error"]["code"] == "invalid_ack_token"
           and (pf["error"].get("details") or {}).get("reason") == "expired"
           and pf["error"].get("hint") == "重新签发", f"dispatch 兜底丢 details/hint：{pf}")
    bridge.calls.clear()
    px, ex = MT.dispatch_cloud_tool(gw, ctx, "bus_send", {
        "agent": "demo/alice", "to": ["inst-bbbbbbbbbbbb:other/bob"], "body": "cross-ns"})
    expect(ex and px["error"]["code"] == "forbidden" and not bridge.calls, f"远端跨 ns 权限未拦：{px} {bridge.calls}")
    changes0 = gw.archive.db.total_changes; pd, ed = MT.dispatch_cloud_tool(gw, ctx, "bus_doctor", {"agent": "demo/alice"})
    expect(not ed and pd["federation"]["enabled"] is True and pd["federation"]["mode"] == "federated"
           and pd["federation"]["instance_id"] == "inst-aaaaaaaaaaaa" and pd["federation"]["peers"][0]["transport"] == "wss",
           f"bus_doctor 联邦视图异常：{pd.get('federation')}")
    expect(gw.archive.db.total_changes == changes0, "bus_doctor 写库")
    blob = json.dumps(pd, ensure_ascii=False)
    expect("secret-one-0123456789" not in blob and "bridge-pass-0123456789" not in blob, "bus_doctor 泄露凭据")
    pnd, end = MT.dispatch_cloud_tool(gw_off, ctx, "bus_doctor", {"agent": "demo/alice"})
    expect(not end and "federation" not in pnd, "单机 bus_doctor 省略入参后应省略联邦段")
    # 批69：7 条 MCP 工具源码锚改公开分派行为断言（语义一一对应）
    def _tc(n, a): return MT.dispatch_cloud_tool(gw_orig, ctx, n, a)
    bridge.fail_code = "broker_unavailable"
    try:
        p1, e1 = _tc("bus_send", {"agent": "demo/alice", "to": ["demo/bob", "inst-bbbbbbbbbbbb:demo/bob"], "body": "agg"})
    finally:
        bridge.fail_code = None
    expect(not e1 and p1.get("ok") is True and p1.get("partial") is True and len(p1.get("results") or []) == 2
           and p1["results"][0]["ok"] is True and p1["results"][1]["ok"] is False, f"多目标聚合结构异常：{p1}")
    s0 = len(gw._client.sent)
    p2, e2 = MT.dispatch_cloud_tool(gw, ctx, "bus_send", {"agent": "demo/alice", "to": ["demo/bob"], "body": "single-path"})
    expect(not e2 and p2.get("ok") is True and len(gw._client.sent) == s0 + 1
           and "single-path" in json.dumps(gw._client.sent[-1][1], ensure_ascii=False), f"单发未真实发布：{p2}")
    p3, e3 = MT.dispatch_cloud_tool(gw, ctx, "bus_send", {"agent": "demo/alice", "room": "ops", "body": "grp-path"})
    expect(not e3 and p3.get("ok") is True and "/groups/ops/messages" in gw._client.sent[-1][0], f"群发未走单发路径：{p3}")
    arc.upsert_seat("demo", "merger", "card", json.dumps({"name": "merger", "description": "m"}))
    arc.upsert_seat("demo", "merger", "status", json.dumps({"status": "online", "holder": "1-m", "machine": "m", "timestamp": "2026-12-27T00:00:00+08:00"}))
    arc.upsert_seat("demo", "cardonly", "card", json.dumps({"name": "cardonly"}))
    arc.ensure_space_if_absent("otherns", name="otherns")
    arc.upsert_seat("otherns", "zoe", "card", json.dumps({"name": "zoe"}))
    arc.mcp_agent_allow("otherns", "zoe", broadcast=False)
    q0, qe0 = MT.dispatch_cloud_tool(gw_orig, ctx, "bus_query", {"agent": "demo/alice", "scope": "seats"})
    q1, qe1 = MT.dispatch_cloud_tool(gw_orig, ctx, "bus_query", {"agent": "demo/alice", "scope": "seats", "peer_ns": "otherns"})
    i0, i1 = q0.get("items") or [], q1.get("items") or []; ids0, ids1 = [x["id"] for x in i0], [x["id"] for x in i1]
    merger = [x for x in i0 if x["id"] == "merger"]; cardonly = [x for x in i0 if x["id"] == "cardonly"]
    expect(not qe0 and not qe1 and "bob" in ids0 and "zoe" not in ids0 and ids1 == ["zoe"],
           f"peer_ns 目标空间选择异常：own={ids0} peer={ids1}")
    expect(len(merger) == 1 and merger[0]["description"] == "m" and len(cardonly) == 1
           and merger[0]["state"] in ("online", "stale") and cardonly[0]["state"] == "offline",
           f"card/status 未按 (ns,seat) 合并去重：{merger} {cardonly}")
    orig_q = MT._HANDLERS["bus_query"]
    MT._HANDLERS["bus_query"] = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("SECRET-INTERNAL-TOKEN-9182"))
    try:
        p5, e5 = MT.dispatch_cloud_tool(gw_orig, ctx, "bus_query", {"agent": "demo/alice", "scope": "seats"})
    finally:
        MT._HANDLERS["bus_query"] = orig_q
    expect(e5 and p5["error"]["code"] == "internal_error" and p5["error"]["message"] == "internal error"
           and "SECRET-INTERNAL-TOKEN-9182" not in json.dumps(p5, ensure_ascii=False), f"内部异常未脱敏：{p5}")
    arc.mcp_agent_allow("demo", "alice", broadcast=False)
    pf, ef = _tc("bus_send", {"agent": "demo/alice", "to": ["otherns/zoe"], "body": "x"})
    arc.mcp_agent_allow("demo", "alice", broadcast=True)
    pt, et = _tc("bus_send", {"agent": "demo/alice", "to": ["otherns/zoe"], "body": "x"})
    arc.mcp_agent_allow("demo", "alice", broadcast=False)
    expect(ef and pf.get("error", {}).get("code") == "forbidden" and not et and pt.get("ok") is True,
           f"broadcast 跨 ns 权限判定异常：deny={pf} allow={pt}")
    pr7, er7 = _tc("bus_send", {"agent": "demo/alice", "reply_to": orig_p[:8], "to": ["demo/bob"], "body": "x"})
    expect(er7 and pr7.get("error", {}).get("code") == "semantic_conflict", f"私→私回复目标篡改未拒：{pr7}")
def _load_gen_mod():
    path = REPO_ROOT / "deploy" / "gen_broker_conf.py"; spec = importlib.util.spec_from_file_location("b63_gen_broker_conf", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod
def _leg_acl(tmp):
    mod = _load_gen_mod(); auth, data = (tmp / 'broker-auth', tmp / 'broker-data')
    auth.mkdir(parents=True, exist_ok=True)
    data.mkdir(parents=True, exist_ok=True)
    out = tmp / 'runtime.conf'; err = io.StringIO()
    with contextlib.redirect_stderr(err):
        rc = mod.main(['--auth-dir', str(auth), '--out', str(out), '--ws-port', '19001', '--tcp-port', '19002', '--data-dir', str(data), '--no-chown'])
    conf = out.read_text(encoding='utf-8')
    expect(rc == 0 and 'acl_file' not in conf and ('password_file' not in conf) and ('listener 19002 127.0.0.1\nallow_anonymous true' in conf), f'默认关闭兼容异常：rc={rc}\n{conf}')
    salt = b'0123456789ab'; digest = hashlib.pbkdf2_hmac('sha512', b'secret', salt, 1000, dklen=64)
    passwd = f'seat-a:$7$1000${base64.b64encode(salt).decode()}${base64.b64encode(digest).decode()}\n'
    (auth / 'passwd').write_text(passwd, encoding='utf-8', newline='\n')
    spec = tmp / 'acl-spec.json'
    spec.write_text(json.dumps({'seats': [{'instance': 'inst-a', 'ns': 'org/proj', 'seat': 'alice', 'username': 'seat-a'}], 'bridges': [{'username': 'bridge-a', 'read_origins': ['inst-b'], 'write_origins': ['inst-a']}]}), encoding='utf-8')
    acl, out2 = (tmp / 'aclfile', tmp / 'runtime-acl.conf')
    with contextlib.redirect_stderr(io.StringIO()):
        rc2 = mod.main(['--auth-dir', str(auth), '--out', str(out2), '--ws-port', '19003', '--tcp-port', '19004', '--data-dir', str(data), '--no-chown', '--acl-file', str(acl), '--acl-spec', str(spec)])
    conf2, acl_text = (out2.read_text(encoding='utf-8'), acl.read_text(encoding='utf-8'))
    expect(rc2 == 0 and f'acl_file {acl}' in conf2 and (f"password_file {auth / 'passwd'}" in conf2) and ('listener_allow_anonymous false' in conf2) and ('per_listener_settings' not in conf2), f'ACL 开启 conf 异常：rc={rc2}\n{conf2}')
    expect('user seat-a' in acl_text and 'topic write v2/inst-a/org%2Fproj/agents/alice/card' in acl_text and ('topic read v2/inst-b/#' in acl_text) and ('topic write v2/inst-a/#' in acl_text) and ('topic readwrite v2/inst-a/#' not in acl_text) and ('topic write v2/inst-b/#' not in acl_text), f'ACL 读写方向异常：{acl_text}')
    legacy = mod._generate_acl_text({'bridges': [{'username': 'old-bridge', 'origins': ['inst-a']}]})
    expect('topic read v2/inst-a/#' in legacy and 'topic write v2/inst-a/#' in legacy, '旧 origins 兼容异常')
    for label, bad_acl in (('missing', None), ('empty', ''), ('badline', 'user x\ntopic read a b c\n')):
        p = tmp / f'bad-{label}.acl'
        if bad_acl is not None:
            p.write_text(bad_acl, encoding='utf-8')
        o = tmp / f'bad-{label}.conf'
        with contextlib.redirect_stderr(io.StringIO()):
            rc_bad = mod.main(['--auth-dir', str(auth), '--out', str(o), '--ws-port', '19005', '--tcp-port', '19006', '--data-dir', str(data), '--no-chown', '--acl-file', str(p)])
        expect(rc_bad != 0 and (not o.exists()), f'坏 ACL {label} 未 fail-closed')
    expect(mod._validate_acl_text('topic read a/#\nuser u\ntopic read a/#\n') is not None and mod._validate_acl_text('topic read a/#\n') is not None and (mod._validate_acl_text('user u\ntopic read a/#\n') is None), 'ACL 文本 user 段校验异常')
    for argv in (['--acl-spec', str(spec)], ['--acl-file', '', '--acl-spec', str(spec)], ['--acl-file', str(tmp / 'x.acl'), '--acl-spec', '']):
        with contextlib.redirect_stderr(io.StringIO()):
            rc_s = mod.main(['--auth-dir', str(auth), '--out', str(tmp / 's.conf'), '--ws-port', '19007', '--tcp-port', '19008', '--data-dir', str(data), '--no-chown'] + argv)
        expect(rc_s == 2, f'ACL sentinel 未 return 2：{argv} rc={rc_s}')
    bad_spec = tmp / 'bad-spec.json'
    bad_spec.write_text(json.dumps({'seats': [{'instance': 'inst-a', 'ns': 'x', 'seat': 'a', 'username': 'same'}, {'instance': 'inst-a', 'ns': 'x', 'seat': 'b', 'username': 'same'}]}), encoding='utf-8')
    collide_acl = tmp / 'collision.acl'
    with contextlib.redirect_stderr(io.StringIO()):
        rc_col = mod.main(['--auth-dir', str(auth), '--out', str(tmp / 'col.conf'), '--ws-port', '19009', '--tcp-port', '19010', '--data-dir', str(data), '--no-chown', '--acl-file', str(collide_acl), '--acl-spec', str(bad_spec)])
    expect(rc_col == 2 and (not collide_acl.exists()), f'username 碰撞未 fail-closed：rc={rc_col}')
    def_users = [ln.split()[1] for ln in mod._generate_acl_text({'seats': [{'instance': 'inst-a', 'ns': 'b-c', 'seat': 'd'}, {'instance': 'inst-a-b', 'ns': 'c', 'seat': 'd'}]}).splitlines() if ln.startswith('user ')]
    expect(len(def_users) == 2 and len(set(def_users)) == 2, f'默认 username 非无歧义：{def_users}')
    empty_auth = tmp / 'empty-auth'; no_write_acl = tmp / 'no-write.acl'
    with contextlib.redirect_stderr(io.StringIO()):
        rc_np = mod.main(['--auth-dir', str(empty_auth), '--out', str(tmp / 'np.conf'), '--ws-port', '19011', '--tcp-port', '19012', '--data-dir', str(data), '--no-chown', '--acl-file', str(no_write_acl), '--acl-spec', str(spec)])
    expect(rc_np == 2 and (not no_write_acl.exists()), 'passwd 非法时不应落盘 ACL')
def case_b63_v2_federation_core(env):
    _ensure_loaded()
    tmp = Path(tempfile.mkdtemp(prefix="b63-fed-core-", dir=str(env.tmp)))
    try:
        _leg_config_and_crypto(tmp); _leg_router_card_doctor(); _leg_bridge_and_mcp(tmp); _leg_acl(tmp)
    finally:
        while _OPEN_ARCS:
            try: _OPEN_ARCS.pop().close()
            except Exception: pass
        shutil.rmtree(tmp, ignore_errors=True)
    print("[b63-v2-federation-core] 配置/HMAC/路由头/7步入站/@all降权/路由/名片零密钥/HTTPS信封/"
          "MQTT5单属性/MCP跨实例/reply回源/幂等接线/ACL模板 fail-closed/12项P1回归全绿；"
          "2 组真红锚（克隆冲突/kid→origin）翻红，b38/b48 锚在位")
run = case_b63_v2_federation_core
if __name__ == "__main__":
    _env = Env(int(os.environ.get("B63_PORT") or _free_port()), sys.executable)
    try:
        case_b63_v2_federation_core(_env)
        print("[b63-v2-federation-core] PASS")
    finally:
        _env.cleanup()
