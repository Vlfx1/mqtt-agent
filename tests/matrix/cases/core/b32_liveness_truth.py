"""b32-liveness-truth：批32 T2（D-2=A）跨机判活 + peers 活性列 + WebUI pending FYI。

覆盖 V-1-2 七条 + V-1-3 三条 + V-3-1 WebUI `pending_open` 腿。

⚠️ 模块顶层禁 import `code/` 业务模块（矩阵分发纪律）；需要的
`webui_delivery`/`common_config`/`common_store` 在 case 函数内迟 import。
"""
from __future__ import annotations

import json
import shutil
import subprocess
import threading
from datetime import datetime, timezone, timedelta
from types import SimpleNamespace

from matrix.core import (
    CaseError, FAR_MACHINE, _card, _cfg_of, dead_pid, expect,
)
from matrix.env import Env
from matrix.paths import ASSETS_DIR
from matrix.ports import _free_port
from matrix.support_b10 import _b10_poll
from matrix.webui_support import _a6a_token, _a6b_json, _spawn_webui_port

NS = "b32-liveness-ns"           # 专用 ns：避免与并行格共享 retained 污染计数


def _iso_ago(minutes: float) -> str:
    t = datetime.now(timezone.utc).astimezone() - timedelta(minutes=minutes)
    return t.isoformat(timespec="seconds")


def _status(aid: str, state: str = "online", *, age_min: float = 0.0,
            machine: str | None = None, holder: str | None = None,
            heartbeat_seconds: float | None = 300.0,
            no_ts: bool = False) -> dict:
    d = {"status": state, "agent": aid}
    if not no_ts:
        d["timestamp"] = _iso_ago(age_min)
    if machine is not None:
        d["machine"] = machine
    if holder is not None:
        d["holder"] = holder
    if heartbeat_seconds is not None:
        d["heartbeat_seconds"] = heartbeat_seconds
    return d


def _modern_card(aid: str, *, machine: str | None = None) -> dict:
    return _card(aid, [], ns=NS, machine=machine)


def _legacy_card(aid: str, *, machine: str | None = None) -> dict:
    c = _card(aid, [], ns=NS, machine=machine)
    c.pop("mqtt_agent_version", None)     # 极老席位：无版本、status 无 heartbeat_seconds
    return c


def _seed_all(env: Env, local_mid: str) -> dict[str, tuple[dict, dict | None]]:
    """种 9 席：fresh/20m/13.5h/25h/legacy/offline/unknown/ghost/dead。"""
    dead = f"{dead_pid()}-b32"
    seats: dict[str, tuple[dict, dict | None]] = {}

    def add(aid: str, card: dict, status: dict | None) -> None:
        seats[aid] = (card, status)
        env.seed(NS, aid, card, status)

    add("b32-f-live", _modern_card("b32-f-live", machine=FAR_MACHINE),
        _status("b32-f-live", age_min=0, machine=FAR_MACHINE, holder=dead))
    add("b32-s-20m", _modern_card("b32-s-20m", machine=FAR_MACHINE),
        _status("b32-s-20m", age_min=20, machine=FAR_MACHINE, holder=dead))
    add("b32-s-135h", _modern_card("b32-s-135h", machine=FAR_MACHINE),
        _status("b32-s-135h", age_min=13.5 * 60, machine=FAR_MACHINE, holder=dead))
    add("b32-s-25h", _modern_card("b32-s-25h", machine=FAR_MACHINE),
        _status("b32-s-25h", age_min=25 * 60, machine=FAR_MACHINE, holder=dead))
    add("b32-legacy", _legacy_card("b32-legacy", machine=FAR_MACHINE),
        _status("b32-legacy", age_min=13.5 * 60, machine=FAR_MACHINE, holder=dead, heartbeat_seconds=None))
    add("b32-offline", _modern_card("b32-offline", machine=FAR_MACHINE),
        _status("b32-offline", state="offline", machine=FAR_MACHINE, holder=dead))
    add("b32-unknown", _modern_card("b32-unknown", machine=FAR_MACHINE),
        _status("b32-unknown", machine=FAR_MACHINE, no_ts=True))
    # 同机死 PID：用非 fresh 心跳，让 Linux 的「旧版无 pid_ns」兜底门也判幽灵
    # （Windows 双 None 门开、Linux stale 门开——双平台都是 ⚠ghost）。
    add("b32-ghost", _modern_card("b32-ghost", machine=local_mid),
        _status("b32-ghost", age_min=20, machine=local_mid, holder=dead))
    add("b32-dead", _modern_card("b32-dead", machine=FAR_MACHINE), None)
    return seats


def _webui_views(port: int, tok: str) -> dict[str, dict]:
    st, data = _a6b_json(port, f"/api/ns/{NS}/seats", tok)
    expect(st == 200, f"/api/ns/{NS}/seats 应 200，实得 {st}: {data}")
    return {v.get("id"): v for v in data.get("seats") or []}


def _wait_views(port: int, tok: str, seats: dict[str, tuple[dict, dict | None]],
                timeout: float = 25) -> dict[str, dict]:
    expected = set(seats)
    want = {aid: (st or {}).get("status") for aid, (_c, st) in seats.items()}

    def probe():
        try:
            views = _webui_views(port, tok)
        except Exception:       # noqa: BLE001 — 就绪前连接拒绝属正常
            return None
        if not (expected <= set(views)):
            return None
        # 卡片先到、status 后到：只等 seat id 会在并行负载下误判「status 缺失」。
        if any(views[aid].get("status") != want[aid] for aid in expected):
            return None
        return views
    return _b10_poll(probe, timeout, f"WebUI 归档 {len(expected)} 席")


def _row_of(out: str, aid: str) -> str:
    for ln in out.splitlines():
        toks = ln.split()
        if toks and toks[0] == aid:
            return ln
    raise CaseError(f"peers 总览未见 {aid}：{out[:800]}")


def case_b32_liveness_truth(env: Env) -> None:
    # 迟 import：模块顶层禁 code/（分发纪律）
    from common_config import machine_id
    from webui_delivery import DeliveryMixin, _seat_is_live

    local_mid = machine_id()
    expect(local_mid != FAR_MACHINE,
           f"夹具失效：本机 machine 撞上 FAR_MACHINE={FAR_MACHINE}——跨机腿不成立")

    rc, out, err = env.register("b32-liveness-seed", ns=NS)
    expect(rc == 0, f"register b32-liveness-seed 失败：{out}{err}")
    rc, out, err = env.register("b32-peer-q", ns=NS)
    expect(rc == 0, f"register b32-peer-q 失败：{out}{err}")

    seats = _seed_all(env, local_mid)
    port = _free_port()
    _p, port, data_dir = _spawn_webui_port(env, port=port)
    tok = _a6a_token(data_dir)
    views = _wait_views(port, tok, seats)

    # ── V-1-2 ①~⑥：WebUI API 五态 ─────────────────────────────────────
    expect(views["b32-f-live"]["online"] is True
           and views["b32-f-live"]["liveness"] == "fresh"
           and views["b32-f-live"]["ghost"] is False,
           f"① 跨机活席应 fresh/online/非 ghost：{views['b32-f-live']}")
    for aid, why in (("b32-s-20m", "20min"), ("b32-s-135h", "13.5h"),
                     ("b32-s-25h", "≥TTL")):
        v = views[aid]
        expect(v["online"] is True and v["liveness"] == "stale",
               f"② 现代 {why} 断跳应 stale：{v}")
    expect(views["b32-legacy"]["liveness"] == "legacy",
           f"③ 旧版 13.5h 应 legacy：{views['b32-legacy']}")
    expect(views["b32-offline"]["liveness"] == "offline"
           and views["b32-offline"]["online"] is False,
           f"④ offline 席应 liveness=offline：{views['b32-offline']}")
    expect(views["b32-unknown"]["liveness"] == "unknown"
           and views["b32-unknown"]["online"] is True,
           f"⑤ 缺 timestamp 的 online 席应 unknown：{views['b32-unknown']}")
    from common_proto import pid_alive as _pid_alive_now
    def _ghost_view():
        row = (_webui_views(port, tok).get("b32-ghost") or {})
        pid_s = str(row.get("holder") or "").split("-", 1)[0]
        # dead_pid() 退出后 PID 可能被并发新进程复用（TOCTOU）：被活进程占用时换新死 PID 重发种子
        if pid_s.isdigit() and _pid_alive_now(int(pid_s)) is True:
            dp = dead_pid()
            env.seed(NS, "b32-ghost", seats["b32-ghost"][0],
                     _status("b32-ghost", age_min=20, machine=local_mid, holder=f"{dp}-b32"))
            return None
        if row.get("ghost") is True and row.get("liveness") == "stale":
            return row
        return None
    views["b32-ghost"] = _b10_poll(_ghost_view, 20, "b32-ghost 同机死 PID ghost 收敛")
    expect(views["b32-ghost"]["ghost"] is True
           and views["b32-ghost"]["liveness"] == "stale",
           f"同机死 PID 应 ghost=True：{views['b32-ghost']}")
    expect(views["b32-f-live"]["ghost"] is False,
           "⑥ 跨机活席 holder PID 本机不存在，绝不得判 ghost")

    # ⑦ ns_stats 8 键（spec:95 增 space_id/name）+ 仅 fresh 计入
    st, ns_data = _a6b_json(port, "/api/namespaces", tok)
    expect(st == 200, f"/api/namespaces 应 200：{st}")
    mine = next((n for n in ns_data.get("namespaces") or []
                 if n.get("ns") == NS), None)
    expect(mine is not None, f"/api/namespaces 未见 {NS}")
    expect(set(mine) == {"ns", "space_id", "name", "seats_online",
                         "seats_total", "is_public", "unread", "mirror_unread"},
           f"ns_stats 必须严格 8 键：{sorted(mine)}")
    expect(mine.get("seats_total") == len(seats),
           f"seats_total 应 {len(seats)}：{mine}")
    expect(mine.get("seats_online") == 1,
           f"仅 fresh 且非 ghost 计入——应 1，实得 {mine}")

    # space_render.js 回退：Node 真实加载 + 混合席位样本，仅 fresh && !ghost 计入在线
    node = shutil.which("node")
    expect(node, "b32 space_render.js 行为验证需要 node")
    _js = r'''
const { pathToFileURL } = require('node:url');
const cl = () => ({ add(){}, remove(){}, toggle(){}, contains(){ return false; } });
globalThis.window = { matchMedia: () => ({ addEventListener(){}, removeEventListener(){}, matches: true }), setTimeout, clearTimeout, addEventListener(){}, removeEventListener(){}, location: { href: '' } };
globalThis.document = { getElementById: () => null, addEventListener(){}, removeEventListener(){}, querySelector: () => null, querySelectorAll: () => [], createElement: () => ({ style: {}, classList: cl(), appendChild(){}, addEventListener(){}, setAttribute(){}, remove(){}, querySelectorAll: () => [] }), body: { appendChild(){}, classList: cl() }, documentElement: { classList: cl(), dataset: {} } };
globalThis.CSS = { escape: (x) => x };
globalThis.localStorage = { getItem: () => null, setItem(){}, removeItem(){} };
globalThis.location = { href: '', origin: 'http://localhost' };
import(pathToFileURL("@@MOD@@").href).then((m) => {
  const S = { seats: [
    { id: 'f1', kind: 'ai', liveness: 'fresh', ghost: false },
    { id: 'st', kind: 'ai', liveness: 'stale', ghost: false },
    { id: 'fg', kind: 'ai', liveness: 'fresh', ghost: true },
    { id: 'off', kind: 'ai', liveness: 'offline', ghost: false },
  ], seatStats: null };
  const dom = { seatsList: { querySelector: () => null, addEventListener(){} }, seatsEl: { addEventListener(){}, classList: cl() }, seatsToggle: { setAttribute(){}, addEventListener(){}, textContent: '' }, seatsBackdrop: { addEventListener(){}, classList: cl(), hidden: false }, bodyEl: { appendChild(){}, classList: cl() } };
  const r = m.createRenderers(S, dom, { fetchSeats: async () => {} }, { onSeat: () => {} }, { ns: 'n' });
  const el = { textContent: '', setAttribute(){} };
  globalThis.document.getElementById = () => el;
  r.updateSeatCounts();
  console.log('SEAT_COUNT_RESULT=' + JSON.stringify({ count: el.textContent, toggle: dom.seatsToggle.textContent }));
}).catch((e) => { console.error(e && e.stack ? e.stack : e); process.exit(1); });
'''.replace("@@MOD@@", (ASSETS_DIR / "js" / "pages" / "space_render.js").as_posix())
    _r = subprocess.run([node, "-e", _js], capture_output=True, text=True,
                        encoding="utf-8", errors="replace", timeout=30)
    expect(_r.returncode == 0, f"space_render.js 加载/计数失败：{_r.stderr[-400:]}")
    _res = json.loads((_r.stdout or "").strip().splitlines()[-1].split("=", 1)[1])
    expect(_res.get("count", "").startswith("1/4") and _res.get("toggle") == "席位 1/4",
           f"space_render.js 在线回退应仅计 fresh&&!ghost（1/4）：{_res}")

    # ── _seat_is_live / sample / _seat_on 同源 ────────────────────────
    expect(_seat_is_live({"online": True, "ghost": False, "liveness": "fresh"}),
           "_seat_is_live 应把 fresh 且非 ghost 算在线")
    for lv in ("stale", "legacy", "unknown", "offline"):
        expect(not _seat_is_live({"online": True, "ghost": False,
                                  "liveness": lv}),
               f"_seat_is_live 不得把 {lv} 算在线")
    expect(not _seat_is_live({"online": True, "ghost": True,
                              "liveness": "fresh"}),
           "_seat_is_live 不得把 ghost 算在线")
    expect(not _seat_is_live({"online": False, "ghost": False,
                              "liveness": "fresh"}),
           "_seat_is_live 不得把 offline 算在线")

    class _Archive:
        def __init__(self) -> None:
            self.cards = {aid: c for aid, (c, _s) in seats.items()}
            self.statuses = {aid: s for aid, (_c, s) in seats.items()}
            self.events: list[tuple] = []

        def get_seat(self, ns, sid, kind):
            return (self.cards if kind == "card" else self.statuses).get(sid)

        def list_seats(self, ns):
            return [(aid, "card", None) for aid in self.cards]

        def add_event(self, kind, ns, detail):
            self.events.append((kind, ns, detail))

    class _Stub(DeliveryMixin):
        public_ns = "public"

        def __init__(self) -> None:
            self.archive = _Archive()
            self.pool: dict = {}
            self._known_ns = {NS}
            self.args = SimpleNamespace(broker_host="127.0.0.1",
                                        broker_port=env.port)
            self._local_pid_ns = None

    stub = _Stub()
    stub.sample()
    sample_rows = [e for e in stub.archive.events if e[0] == "sample"]
    expect(sample_rows, "sample() 未落 events")
    detail = sample_rows[-1][2]
    expect(detail.get("online_seats") == 1 and detail.get("total_seats") == len(seats),
           f"sample() 应仅计 fresh：{detail}")
    expect(stub._seat_on(NS, "b32-f-live") is True, "_seat_on fresh 应 True")
    for aid in ("b32-s-20m", "b32-s-135h", "b32-s-25h", "b32-legacy",
                "b32-unknown", "b32-offline", "b32-ghost"):
        expect(stub._seat_on(NS, aid) is False,
               f"_seat_on 不得把 {aid} 算在线")

    # ── V-3-1 WebUI pending_open：kind='fyi' 不催办 ────────────────────
    from common_store import Store
    store = Store(env.tmp / "b32-pending.db")
    try:
        store.record_pending("b32-m-ok", "recv", "normal", kind="notice")
        store.record_pending("b32-m-fyi", "recv", "fyi", kind="fyi")

        class _PendingStub(DeliveryMixin):
            public_ns = "public"
            _pool_lock = threading.Lock()
            pool = {"public": SimpleNamespace(store=store)}

        expect(_PendingStub().pending_open() == 1,
               f"pending_open 应排除 fyi，仅 1：{_PendingStub().pending_open()}")
    finally:
        store.db.close()      # S2 P2：防 Windows cleanup WinError 32

    print("    [b32-liveness-truth] fresh/20m/13.5h/25h/legacy/offline/"
          "unknown/ghost/dead 九态 + ns_stats 6 键 + "
          "sample/_seat_on + pending FYI 全绿")
