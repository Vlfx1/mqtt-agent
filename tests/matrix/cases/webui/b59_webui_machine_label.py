"""b59-webui-machine-label：批59 T2 resolve_machine 三态 / _new_card 无 machine / CLI 同源。"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR, ASSETS_DIR, HERE
from matrix.support_b10 import B69_DOM_STUB_JS, _b69_js_result, _b69_run_node

_PROBE = r'''
import contextlib, io, sys
from pathlib import Path
from types import SimpleNamespace

code = sys.argv[1]
home_tmp = Path(sys.argv[2])
sys.path.insert(0, code)


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


import webui_seat_view as SV
import webui_seat_admin as SA
import agentc_cmds_peers as APC
from common_proto import card_payload, machine_id

# ---- seat_view 三态（status 实时优先 / 8-hex 可比 / hostname 不可比 / 缺失 None）
old_mid, old_cls = SV.machine_id, SV.classify_peer_liveness
SV.machine_id = lambda: "12345678"
SV.classify_peer_liveness = lambda *a, **k: {
    "online": False, "liveness": "offline", "liveness_detail": "",
    "ghost": False, "heartbeat_age_s": None}


class Arc:
    def __init__(self, card, status):
        self.card, self.status = card, status
    def get_seat(self, ns, sid, kind):
        return self.card if kind == "card" else self.status


class GW:
    def __init__(self, card, status):
        self.archive = Arc(card, status)
        self.args = SimpleNamespace(broker_host="127.0.0.1", broker_port=1883)
        self._local_pid_ns = None
    def _residual_seat(self, ns, sid):
        return False


cases = [
    ({"machine": "12345678"}, None, "12345678", True),
    ({"machine": "deadbeef"}, {"machine": "12345678"}, "12345678", True),
    ({"machine": "old-host"}, {"machine": "new-host"}, "new-host", None),
    ({"machine": "deadbeef"}, None, "deadbeef", False),
    ({"machine": "12345678"}, {"machine": "   "}, "12345678", True),
    ({"machine": "   "}, None, None, None),
    (None, None, None, None),
]
try:
    for card, status, want_m, want_local in cases:
        v = SV.seat_view(GW(card, status), "demo", "s1")
        expect(v.get("machine") == want_m and v.get("machine_local") is want_local
               and isinstance(v.get("instance_id"), str) and bool(v.get("instance_id"))
               and isinstance(v.get("node_name"), str) and bool(v.get("node_name"))
               and v.get("connection_mode") in ("local", "cloud-wake", "federated"),
               f"seat_view({card},{status}) => machine={v.get('machine')!r} "
               f"machine_local={v.get('machine_local')!r} nf={v.get('instance_id')}/{v.get('node_name')}/{v.get('connection_mode')}; want {want_m!r}/{want_local!r}")
finally:
    SV.machine_id, SV.classify_peer_liveness = old_mid, old_cls

# ---- 批68 V-4-1：_new_card 去 6 旧键（含 agent_id/worktree/capabilities）且无 machine；全局 card_payload 仍带 machine
card = SA._new_card("demo", "s9", {"name": "新席", "worktree": "wt-new",
                                   "capabilities": ["review"], "description": "d"})
SIX = {"endpoints", "version", "mqtt_agent_version", "capabilities", "worktree", "agent_id"}
expect(card.get("name") == "新席" and card.get("namespace") == "demo"
       and card.get("description") == "d" and "machine" not in card
       and not (SIX & set(card)),
       f"_new_card 残留 machine/旧 6 键：{card}")
cfg = SimpleNamespace(agent_id="s9", namespace="demo", agent_name="新席",
                      worktree="wt-new", capabilities=[], description="",
                      broadcast=False, mode="pull")
expect(card_payload(cfg).get("machine") == machine_id()
       and not (SIX & set(card_payload(cfg))),
       "global card_payload machine default changed or 6 旧键残留")

# 批66 R-5：原 CLI peers 单查标签对照腿随 cmd_peers/_ghost_note 退役移除；上方 WebUI machine 标签断言保留

print("B59_MACHINE_OK")
'''


def case_b59_webui_machine_label(env: Env) -> None:
    p = env.tmp / f"b59-ml-probe-{uuid.uuid4().hex[:6]}.py"
    home_dir = env.tmp / f"b59-ml-home-{uuid.uuid4().hex[:6]}"
    home_dir.mkdir(parents=True, exist_ok=True)
    p.write_text(_PROBE, encoding="utf-8")
    r = subprocess.run([env.python, str(p), str(APP_DIR), str(home_dir)],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", cwd=str(HERE), env=env.subenv,
                       timeout=90)
    out = (r.stdout or "") + (r.stderr or "")
    expect(r.returncode == 0 and "B59_MACHINE_OK" in out,
           f"b59-webui-machine-label probe failed: rc={r.returncode}\n{out[-2000:]}")
    ui_header = (
        "import path from 'node:path';\n"
        "import { pathToFileURL } from 'node:url';\n"
        f"const JS_DIR = {json.dumps(str(ASSETS_DIR / 'js'))};\n"
        + B69_DOM_STUB_JS + "\n"
    )
    r_ui = _b69_run_node(env, "machine-label-ui", ui_header + r'''const sr = await import(pathToFileURL(path.join(JS_DIR, 'pages/space_render.js')).href);
const S = {
  seats: [
    { id: 'ag_ml1', name: '席甲', kind: 'ai', liveness: 'fresh',
      machine: 'MACH-1234', machine_local: false, node_name: 'NODE-9',
      instance_id: 'inst-9', connection_mode: 'cloud-wake', heartbeat_age_s: 3 },
    { id: 'ag_ml2', name: '席乙', kind: 'ai', liveness: 'fresh',
      machine: 'MACH-5678', machine_local: true, node_name: 'NODE-9',
      instance_id: 'local', connection_mode: 'local' },
  ],
  archived: [], rawSeats: [], seatStats: null, expandedSeat: null,
  expandedArchived: false, seatsOpen: false, archivedOpen: false,
  lastSeatsSig: null, destroyed: false,
};
S.rawSeats = S.seats;
const dom = {
  seatsList: makeNode('div'), seatsEl: makeNode('aside'),
  seatsToggle: makeNode('button'), seatsBackdrop: makeNode('div'),
  bodyEl: makeNode('div'),
};
const R = sr.createRenderers(S, dom,
  { state: { localInstanceId: 'inst-local' }, openCompose() {} },
  { reconcileSeatSelection() {}, loadAll() {} }, { ns: 'ns1' });
const failures = [];
try {
  R.renderSeats(true);
  const rowText = textOf(dom.seatsList);
  for (const bad of ['本机', '跨机', '节点 ', 'MACH-1234', 'MACH-5678']) {
    if (rowText.includes(bad)) failures.push('席位行出现旧 machine 标签/值: ' + bad);
  }
  if (!rowText.includes('席甲') || !rowText.includes('席乙')) {
    failures.push('席位行未渲染席位名');
  }
  for (const seat of S.seats) {
    const dtext = textOf(R.renderSeatDetail(seat));
    for (const bad of ['本机', '跨机', '节点 ', 'MACH-1234', 'MACH-5678', 'PID']) {
      if (dtext.includes(bad)) failures.push('席位详情出现旧 machine 标签/值: ' + bad);
    }
  }
} finally {
  R.dispose();
}
console.log('__B69_MACHINE_UI__=' + JSON.stringify({ ok: failures.length === 0, failures }));
process.exit(0);''')
    res = _b69_js_result(r_ui.stdout, "__B69_MACHINE_UI__=")
    expect(res.get("ok") is True,
           f"space_render.js 仍残留本机/跨机/节点 machine 旧标签：{res.get('failures')}")
    print("[b59-webui-machine-label] resolve_machine 三态/_new_card/前端节点标签 全绿")


run = case_b59_webui_machine_label


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B59_PORT", "18961")), sys.executable)
    try:
        case_b59_webui_machine_label(_env)
        print("[b59-webui-machine-label] PASS")
    finally:
        _env.cleanup()
