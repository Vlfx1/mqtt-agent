"""b51 T2（V-2-1）WakeHub 离线墓碑矩阵辅助：真服务端 HTTP 腿 + WakeHub 直测探针 + 真红变异（不注册为 case）。"""
from __future__ import annotations

import http.client
import json
import secrets
import shutil
import time
import uuid
from pathlib import Path

from matrix.core import expect
from matrix.paths import APP_DIR

TOMB_PROBE = r'''
# ── 批51 T2（V-2-1）：整租约 offline 墓碑 / 乱序 / 部分 offline 不立碑 / 容量与 TTL ──
import time
class _RecClient:
    def __init__(self): self.pub = []
    def publish(self, topic, payload, **kw): self.pub.append((topic, payload)); return SimpleNamespace(rc=0)
class _Arc3(Arc):
    def mcp_seat_known(self, ns, seat): return True
    def get_seat(self, ns, seat, kind): return None
def _mk_hub(ttl_s=60.0):
    rc = _RecClient()
    g = SimpleNamespace(data=tmp, args=gw.args, connected=threading.Event(), _hidden_ns=set(), _purged_ns=set(), archive=_Arc3(), _client=rc, _stop=threading.Event())
    g.connected.set(); h = W.WakeHub(g, heartbeat=30.0, ttl=120.0, ping=15.0, tombstone_ttl=ttl_s); g.wake = h
    return g, h, rc
g3, h3, rc3 = _mk_hub()
st, la = post(g3, "/mcp/wake/lease", {"v": 1, "seats": ["t1@demo"], "machine": "m1"})
assert st == 200, f"tomb base lease failed: {st} {la}"
la_id = la["lease_id"]
st, oo = post(g3, "/mcp/wake/offline", {"v": 1, "lease_id": la_id})
assert st == 200 and la_id not in h3._leases, f"offline failed: {st} {oo}"
st, lb = post(g3, "/mcp/wake/lease", {"v": 1, "lease_id": la_id, "seats": ["t1@demo"], "machine": "m1"})
assert st == 404 and lb.get("error", {}).get("code") == "lease_offline", f"late lease after offline not 404 lease_offline: {st} {lb}"
assert la_id not in h3._leases and la_id in h3._offline_tombstones, "tombstone missing"
st, lb2 = post(g3, "/mcp/wake/lease", {"v": 1, "lease_id": la_id, "seats": ["t1@demo"], "machine": "m1", "force": True})
assert st == 404 and lb2.get("error", {}).get("code") == "lease_offline", f"force must not bypass tombstone: {st} {lb2}"
assert la_id not in h3._leases, "force resurrected tombstoned lease"
st, oa = get(g3, "/mcp/wake/backlog", {"lease_id": [la_id]})
assert st == 404 and oa.get("error", {}).get("code") == "unknown_lease", f"backlog must stay unknown_lease: {st} {oa}"
st, oa2 = post(g3, "/mcp/wake/ack", {"v": 1, "lease_id": la_id, "seat": "t1@demo", "msg_id": "1" * 32, "kind": "message", "delivery": "direct"})
assert st == 404 and oa2.get("error", {}).get("code") == "unknown_lease", f"ack must stay unknown_lease: {st} {oa2}"
ghost_id = "e" * 32
st, og = post(g3, "/mcp/wake/offline", {"v": 1, "lease_id": ghost_id})
assert st == 404 and og.get("error", {}).get("code") == "unknown_lease", f"unknown offline must stay 404 unknown_lease: {st} {og}"
st, lg = post(g3, "/mcp/wake/lease", {"v": 1, "lease_id": ghost_id, "seats": ["t1@demo"], "machine": "m1"})
assert st == 404 and lg.get("error", {}).get("code") == "lease_offline", f"offline-first late lease not blocked: {st} {lg}"
st, lp = post(g3, "/mcp/wake/lease", {"v": 1, "seats": ["p1@demo", "p2@demo"], "machine": "m1"})
assert st == 200, f"partial base lease failed: {st} {lp}"
lp_id = lp["lease_id"]
st, op = post(g3, "/mcp/wake/offline", {"v": 1, "lease_id": lp_id, "seats": ["p1@demo"]})
assert st == 200 and lp_id in h3._leases and lp_id not in h3._offline_tombstones, f"partial offline must not tombstone: {st} {op}"
st, rp = post(g3, "/mcp/wake/lease", {"v": 1, "lease_id": lp_id, "seats": ["p2@demo"], "machine": "m1"})
assert st == 200 and rp.get("lease_id") == lp_id, f"renew remaining seat blocked: {st} {rp}"
st, op2 = post(g3, "/mcp/wake/offline", {"v": 1, "lease_id": lp_id})
assert st == 200 and lp_id in h3._offline_tombstones, "whole offline of remaining lease must tombstone"
st, rp2 = post(g3, "/mcp/wake/lease", {"v": 1, "lease_id": lp_id, "seats": ["p2@demo"], "machine": "m1"})
assert st == 404 and rp2.get("error", {}).get("code") == "lease_offline", f"late lease after last-seat offline not blocked: {st} {rp2}"
g4, h4, _rc4 = _mk_hub()
for i in range(258):
    W._silent.tombstone_put(h4._offline_tombstones, f"{i:032x}", ttl=60.0, now=1000.0)
assert len(h4._offline_tombstones) == W._silent.TOMBSTONE_MAX == 256, f"tombstone cap broken: {len(h4._offline_tombstones)}"
assert not W._silent.tombstone_hit(h4._offline_tombstones, f"{0:032x}", now=1000.1) and W._silent.tombstone_hit(h4._offline_tombstones, f"{257:032x}", now=1000.1), "tombstone LRU eviction broken"
g5, h5, _rc5 = _mk_hub(ttl_s=0.12)
st, lc = post(g5, "/mcp/wake/lease", {"v": 1, "seats": ["t2@demo"], "machine": "m1"})
lc_id = lc["lease_id"]
st, _oc = post(g5, "/mcp/wake/offline", {"v": 1, "lease_id": lc_id})
assert st == 200 and lc_id in h5._offline_tombstones, "short-ttl tombstone not set"
ghost2 = "f" * 32
post(g5, "/mcp/wake/offline", {"v": 1, "lease_id": ghost2})
time.sleep(0.2)
st, lc2 = post(g5, "/mcp/wake/lease", {"v": 1, "lease_id": lc_id, "seats": ["t2@demo"], "machine": "m1"})
assert st == 200 and lc2.get("lease_id") == lc_id, f"expired tombstone still blocked: {st} {lc2}"
st, lg2 = post(g5, "/mcp/wake/lease", {"v": 1, "lease_id": ghost2, "seats": ["t3@demo"], "machine": "m1"})
assert st == 200 and lg2.get("lease_id") == ghost2, f"expired ghost tombstone still blocked: {st} {lg2}"
'''

TOMB_MUTATIONS = (
    ("M3-no-tombstone-check",
     "if _silent.tombstone_hit(hub._offline_tombstones, lease_id): offline_tomb = True",
     "if False: offline_tomb = True"),
)


def _req(port, token, method, path, obj=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        body = json.dumps(obj).encode("utf-8") if obj is not None else None
        hdr = {"Authorization": f"Bearer {token}"}
        if body is not None:
            hdr["Content-Type"] = "application/json"
        conn.request(method, path, body=body, headers=hdr)
        r = conn.getresponse()
        raw = r.read()
        try:
            j = json.loads(raw.decode("utf-8"))
        except Exception:  # noqa: BLE001
            j = {}
        return r.status, j
    finally:
        conn.close()


def run_tombstone_legs(port, token, retained_json):
    """真 webui_server 上的 V-2-1 墓碑/乱序/部分 offline 断言（置于 b46 主流程末尾）。"""
    ns, seat, other = "b46ns", "b46seat", "b46other"
    ref = f"{seat}@{ns}"
    st, o = _req(port, token, "POST", "/mcp/wake/lease", {"v": 1, "seats": [ref], "machine": "tomb-m"})
    expect(st == 200 and o.get("ok") is True, f"V-2-1 基线租约失败：{st} {o}")
    lid = o["lease_id"]
    time.sleep(0.25)
    stp = retained_json(f"v2/local/{ns}/agents/{seat}/status")
    expect(stp and stp.get("status") == "online", f"V-2-1 租约未 online：{stp}")
    st, o = _req(port, token, "POST", "/mcp/wake/offline", {"v": 1, "lease_id": lid})
    expect(st == 200 and o == {"ok": True, "v": 1, "released": [ref]}, f"V-2-1 offline 响应不符：{st} {o}")
    time.sleep(0.25)
    stp = retained_json(f"v2/local/{ns}/agents/{seat}/status")
    expect(stp and stp.get("status") == "offline", f"V-2-1 offline 未代发 offline：{stp}")
    for force in (False, True):
        body = {"v": 1, "lease_id": lid, "seats": [ref], "machine": "tomb-m"}
        if force:
            body["force"] = True
        st, o = _req(port, token, "POST", "/mcp/wake/lease", body)
        expect(st == 404 and o.get("ok") is False and o.get("error", {}).get("code") == "lease_offline",
               f"V-2-1 迟到 lease 未被墓碑拒绝(force={force})：{st} {o}")
    time.sleep(0.2)
    stp = retained_json(f"v2/local/{ns}/agents/{seat}/status")
    expect(stp and stp.get("status") == "offline", f"V-2-1 墓碑拒绝后 retained 复活 online：{stp}")
    st, o = _req(port, token, "GET", f"/mcp/wake/backlog?lease_id={lid}")
    expect(st == 404 and o.get("error", {}).get("code") == "unknown_lease", f"V-2-1 backlog 应保持 unknown_lease：{st} {o}")
    gid = secrets.token_hex(16)
    st, o = _req(port, token, "POST", "/mcp/wake/offline", {"v": 1, "lease_id": gid})
    expect(st == 404 and o.get("ok") is False and o.get("error", {}).get("code") == "unknown_lease", f"V-2-1 未知 offline 响应不符：{st} {o}")
    st, o = _req(port, token, "POST", "/mcp/wake/lease", {"v": 1, "lease_id": gid, "seats": [ref], "machine": "tomb-m"})
    expect(st == 404 and o.get("error", {}).get("code") == "lease_offline", f"V-2-1 offline 先到未被墓碑兜底：{st} {o}")
    st, o = _req(port, token, "POST", "/mcp/wake/lease",
                 {"v": 1, "seats": [ref, f"{other}@{ns}"], "machine": "tomb-m", "force": True})
    expect(st == 200 and o.get("ok") is True, f"V-2-1 双席租约失败：{st} {o}")
    lid2 = o["lease_id"]
    st, o = _req(port, token, "POST", "/mcp/wake/offline", {"v": 1, "lease_id": lid2, "seats": [ref]})
    expect(st == 200 and o.get("released") == [ref], f"V-2-1 部分 offline 失败：{st} {o}")
    st, o = _req(port, token, "POST", "/mcp/wake/lease",
                 {"v": 1, "lease_id": lid2, "seats": [f"{other}@{ns}"], "machine": "tomb-m"})
    expect(st == 200 and o.get("lease_id") == lid2, f"V-2-1 部分 offline 误立墓碑/续租失败：{st} {o}")
    st, o = _req(port, token, "POST", "/mcp/wake/offline", {"v": 1, "lease_id": lid2})
    expect(st == 200 and o.get("released") == [f"{other}@{ns}"], f"V-2-1 整租约 offline 失败：{st} {o}")
    st, o = _req(port, token, "POST", "/mcp/wake/lease",
                 {"v": 1, "lease_id": lid2, "seats": [f"{other}@{ns}"], "machine": "tomb-m"})
    expect(st == 404 and o.get("error", {}).get("code") == "lease_offline", f"V-2-1 末席 offline 后迟到 lease 未拒：{st} {o}")


def run_tomb_mutations(env, run_probe):
    """真红变异：禁用墓碑判定后探针必须翻红。"""
    for name, old, new in TOMB_MUTATIONS:
        mut = env.tmp / f"b46-mut-{name}-{uuid.uuid4().hex[:6]}"
        shutil.copytree(APP_DIR, mut, ignore=shutil.ignore_patterns("__pycache__"))
        tgt = Path(mut) / "webui_wake.py"
        src = tgt.read_text(encoding="utf-8")
        expect(old in src, f"{name} 变异锚点缺失")
        tgt.write_text(src.replace(old, new, 1), encoding="utf-8")
        r = run_probe(mut, env)
        expect(r.returncode != 0 and "PROBE_OK" not in r.stdout,
               f"{name} 墓碑变异未翻红：rc={r.returncode} {r.stdout[-200:]}")
