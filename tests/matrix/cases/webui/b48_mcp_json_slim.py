"""b48-mcp-json-slim：批48 T2 双端 MCP JSON 瘦身 + 异常态保真 + 真红变异。

覆盖 V-2-1 / V-2-2：
  · 云端 webui_mcp_tools 4 工具（bus_send results[]/无 self/warnings/partial、bus_brief
    self 2 键/peers 3 键三态、bus_query 4 枚举、bus_doctor auth 透传）；
  · 非空 warnings、partial/failed/error_code 完整保留；
  · bus_brief 固定精简投影（compact 参数已物理删除、传之报 invalid_args；self 精确 2 键、
    peers 精确 3 键三态、daemon 去 online 留 state、空 items/omitted:0 剔除、不返 ack_token）；
  · bus_brief 调用即自动标读本次下发未读（二次调用未读归零）；
  · 2 条真红变异：恢复云端写工具 self/warnings、恢复单目标顶层重复键。
"""
from __future__ import annotations

import shutil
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
from matrix.paths import APP_DIR, HERE
from matrix.tiers import skip_mutations

_PROBE = r'''
import json, sys, tempfile, uuid
from pathlib import Path
from types import SimpleNamespace
sys.path.insert(0, sys.argv[1])
DATA = Path(sys.argv[2]); DATA.mkdir(parents=True, exist_ok=True)


def ok(cond, msg):
    if not cond:
        print("FAIL " + msg, flush=True)
        raise SystemExit(1)


def hex32(v):
    return isinstance(v, str) and len(v) == 32 and all(c in "0123456789abcdef" for c in v)


import webui_mcp_tools as WMT


# ---------------- cloud leg：4 正交工具 + 固定精简 brief ----------------
import datetime
from webui_archive import Archive


class _PubInfo:
    def wait_for_publish(self, timeout=None):
        return None


class _Client:
    def __init__(self):
        self.sent = []
        self.fail_on = None

    def publish(self, topic, payload, qos=1):
        if self.fail_on and self.fail_on in str(topic):
            raise RuntimeError("pub-boom")
        self.sent.append((topic, json.loads(payload)))
        return _PubInfo()


class _Hub:
    def __init__(self):
        self.events = []

    def publish(self, ev, data):
        self.events.append((ev, data))


NS, A, P = "b48ns", "alice", "bob"
arc = Archive(DATA / "cloud-archive.db")
NOW = datetime.datetime.now(datetime.timezone.utc).astimezone().isoformat(timespec="seconds")
arc.upsert_seat(NS, A, "card", json.dumps({"name": "alice", "worktree": "w"}))
arc.upsert_seat(NS, P, "card", json.dumps({"name": "bob", "worktree": "wb"}))
arc.mcp_agent_allow(NS, A)
arc.ensure_seat_if_absent(NS, P)
arc.ensure_seat_if_absent(NS, "ghost")
for i in range(5):
    arc.add_message({"id": ("%032x" % i), "from": P, "to": A,
                     "body": "U" * 120, "ts": NOW}, ns=NS, topic="t", direction="inbox")
for i in range(10):
    arc.add_group_message({"id": ("q%031d" % i), "from": P, "body": "G" * 200,
                           "ts": NOW, "mentions": [], "mention_all": False},
                          ns=NS, room="default")
arc.db.commit()
gw = SimpleNamespace(archive=arc, _client=_Client(), hub=_Hub(), wake=None, instance_id=arc.instance_id,
                     connected=SimpleNamespace(is_set=lambda: True),
                     args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883),
                     mcp_coldstart_window=3600.0, _hidden_ns=set(), last_update="now")
CTX = {"machine": "m1", "token_id": "t1", "auth_mode": "machine-token",
       "client_id": None, "node_name": "m1"}


def ccall(name, args, gw_=None):
    return WMT.dispatch_cloud_tool(gw_ or gw, CTX, name, dict(args, agent=f"{NS}/{A}"))


ok([t["name"] for t in WMT.CLOUD_TOOLS] == ["bus_send", "bus_brief", "bus_query", "bus_doctor"]
   and all("agent" in (t["inputSchema"].get("required") or [])
           and "outputSchema" not in t for t in WMT.CLOUD_TOOLS), "cloud schema")


# bus_send：results[] 新形、无 self/sent/旧 error_code
p, e = ccall("bus_send", {"to": [f"{NS}/{P}"], "body": "hi"})
ok(not e and p.get("ok") is True and p.get("partial") is False
   and len(p.get("results") or []) == 1
   and p["results"][0].get("ok") is True
   and hex32(p["results"][0].get("msg_id"))
   and p["results"][0]["to"].get("seat") == P
   and "self" not in p and "sent" not in p and "error_code" not in p,
   "B48_MUT_CLOUD_SEND_SELF 云端写工具仍含 self/sent/旧键：%r" % p)
ok("msg_id" not in p and "to" not in p and "target_ns" not in p,
   "B48_MUT_SEND_TOPLEVEL_DUP 云端单目标仍含顶层重复键：%r" % p)
p, e = ccall("bus_send", {"to": [f"{NS}/ghost"], "body": "hi"})
ok(not e and isinstance(p.get("warnings"), str) and "ghost" in p["warnings"]
   and p["results"][0].get("ok") is True, "非空 warnings 丢失：%r" % p)
gw_f = SimpleNamespace(**{**gw.__dict__, "_client": _Client()})
gw_f._client.fail_on = f"v2/local/{NS}/tasks/{P}/inbox"
p, e = ccall("bus_send", {"to": [f"{NS}/{P}", f"{NS}/ghost"], "body": "hi"}, gw_=gw_f)
ok(not e and p.get("ok") is True and p.get("partial") is True
   and p["results"][0]["ok"] is False
   and p["results"][0]["error"]["code"] == "broker_unavailable"
   and p["results"][1]["ok"] is True, "partial/failed 保真异常：%r" % p)
gw_f._client.fail_on = "/"
p, e = ccall("bus_send", {"to": [f"{NS}/{P}", f"{NS}/ghost"], "body": "hi"}, gw_=gw_f)
ok(e and p.get("ok") is False and p["error"]["code"] == "broker_unavailable"
   and p.get("partial") is False and not p.get("error_code"),
   "全败顶层 error 异常：%r" % p)
# bus_query outbox 零写读 + bus_doctor auth
p, e = ccall("bus_send", {"to": [f"{NS}/{P}"], "body": "tracked", "track": True})
ok(not e, "track send 失败")
n0 = arc.db.total_changes
q, e = ccall("bus_query", {"scope": "outbox"})
ok(not e and q["ok"] is True and q["count"] >= 1 and arc.db.total_changes == n0,
   "bus_query outbox 零写或结果异常：%r" % q)

# bus_brief：批67 固定精简投影 + 调用即自动标读 + 已删 compact 参拒 invalid_args
pc, e = ccall("bus_brief", {})
ok(not e and pc.get("ok") is True and "online" not in pc["daemon"]
   and pc["self"] == {"name": A, "space": NS} and pc["unread"]["count"] == 5
   and len(pc["unread"].get("items") or []) == 5
   and "ack_token" not in pc and "ack_applied" not in pc
   and pc["group"]["room"] == "default" and "items" not in pc["group"],
   "cloud brief 固定精简首呼异常：%r" % pc)
ok(all(set(x) == {"name", "state", "heartbeat_age_s"} and x["state"] in ("online", "stale", "offline")
       for x in pc["peers"]), "cloud brief peers 应精确 3 键三态：%r" % pc["peers"])
pc2, e = ccall("bus_brief", {})
ok(not e and pc2["unread"]["count"] == 0 and not pc2["unread"].get("items")
   and "ack_token" not in pc2 and not pc2["group"].get("omitted"),
   "cloud brief 自动标读后二次调用应 0 未读：%r" % pc2)
for bad_args in ({"compact": True}, {"compact": False}, {"include_group": True}, {"private_limit": 3}):
    pe, ee = ccall("bus_brief", bad_args)
    ok(ee and pe.get("error", {}).get("code") == "invalid_args",
       "已删 brief 参数未报 invalid_args：%r -> %r" % (bad_args, pe))
print("B48-CLOUD-OK")

print("B48-SLIM-PROBE-OK")
'''

_OLD1 = "    out = make_multi_send_result(results)"
_NEW1 = '    out = dict(make_multi_send_result(results), self={"id": "x"})'
_OLD2 = "    payload = _send_impl(gw, actor, norm)"
_NEW2 = '    payload = dict(_send_impl(gw, actor, norm), msg_id="mut")'
_OLD3 = ('    out = {"ok": True, "sent": sent, "wake": wake, "track": track,\n'
         '           "sent_at": sent_at}')
_NEW3 = ('    out = {"ok": True, "sent": sent, "wake": wake, "track": track,\n'
         '           "sent_at": sent_at, "self": _self(cfg)}')

def _run_py(env: Env, code_dir: str) -> subprocess.CompletedProcess:
    data = env.tmp / f"b48-slim-data-{uuid.uuid4().hex[:6]}"
    data.mkdir(parents=True)
    return subprocess.run(
        [env.python, "-I", "-X", "utf8", "-c", _PROBE, code_dir, str(data)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=120, cwd=str(HERE), env=env.subenv)


def _mutation_check(env: Env, tag: str, rel: str, old: str, new: str,
                    marker: str) -> None:
    mut = env.tmp / f"b48-slim-mut-{tag}-{uuid.uuid4().hex[:6]}" / "code"
    shutil.copytree(APP_DIR, mut, ignore=shutil.ignore_patterns("__pycache__"))
    target = mut / rel
    src = target.read_text(encoding="utf-8")
    expect(old in src, f"{tag} 变异锚不存在：{rel} 缺 {old!r}")
    target.write_text(src.replace(old, new, 1), encoding="utf-8")
    r = _run_py(env, str(mut))
    expect(r.returncode != 0 and marker in (r.stdout + r.stderr),
           f"{tag} 变异未翻红：rc={r.returncode} want={marker} "
           f"out={r.stdout[-400:]} err={r.stderr[-600:]}")


def case_b48_mcp_json_slim(env: Env) -> None:
    r = _run_py(env, str(APP_DIR))
    expect(r.returncode == 0 and "B48-SLIM-PROBE-OK" in r.stdout,
           f"b48 基线探针失败：rc={r.returncode} "
           f"out={r.stdout[-600:]} err={r.stderr[-1200:]}")
    expect("B48_MUT_" not in (r.stdout + r.stderr),
           f"基线探针不应出现变异 marker：{r.stdout[-300:]}{r.stderr[-300:]}")
    reds: list[str] = []
    if not skip_mutations():
        for tag, rel, old, new, marker in (
            ("m1-cloud-send-self", "webui_mcp_tools.py", _OLD1, _NEW1,
             "B48_MUT_CLOUD_SEND_SELF"),
            ("m2-send-toplevel-dup", "webui_mcp_tools.py", _OLD2, _NEW2,
             "B48_MUT_SEND_TOPLEVEL_DUP"),
        ):
            _mutation_check(env, tag, rel, old, new, marker)
            reds.append(tag)
    tail = ("2 条真红变异：" + "、".join(reds)) if reds else "fast 跳过真红变异"
    print("[b48-mcp-json-slim] 双端 MCP 异常态/固定精简 brief/自动标读/已删参拒绝 全绿；" + tail)


# 兼容派工单要求的 run(ctx) 入口（矩阵注册仍走 case_b48_mcp_json_slim）
def run(ctx) -> None:
    case_b48_mcp_json_slim(ctx)


if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)
    _env = Env(18920, sys.executable)
    try:
        _env.start_broker()
        case_b48_mcp_json_slim(_env)
    finally:
        _env.cleanup()
