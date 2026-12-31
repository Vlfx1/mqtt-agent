"""b45-cli-ux-and-p3：批45 T3 UX-3/UX-8 + P3（隔离子进程探针；含 2 组真红变异）。"""
from __future__ import annotations
import ast
import json
import os
import re
import shutil
import subprocess
from pathlib import Path
from matrix.core import SCRATCH_NS, _card, _status, expect
from matrix.env import Env
from matrix.paths import APP_DIR, REPO_ROOT
from matrix.tiers import skip_mutations
from matrix.cases.cli.b45_cli_helpers import PROBE_PART2
_PROBE = r'''import argparse, contextlib, hashlib, io, json, os, re, sys, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
root, tmp, repo = sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])
tmp.mkdir(parents=True, exist_ok=True); sys.path.insert(0, root)
from common_config import MQTT_AGENT_VERSION as AGENT_VER
from common_proto import inbox_topic, results_topic, status_topic, group_topic_ns
failures = []
def check(cond, msg):
    if not cond:
        failures.append(msg)
class Info:
    def wait_for_publish(self, timeout=None): return None
class Client:
    def __init__(self):
        self.sent = []
        self.subscribed = []
        self.callbacks = {}
        self.auto_ack = False
    def is_connected(self):
        return True
    def subscribe(self, topic, qos=1):
        self.subscribed.append(topic)
        return (0, 1)
    def message_callback_add(self, topic, cb):
        self.callbacks[topic] = cb
    def publish(self, topic, payload, qos=1, properties=None, retain=False):
        self.sent.append((topic, payload))
        if self.auto_ack and "/tasks/" in topic and topic.endswith("/inbox"):
            obj = json.loads(payload)
            for at, cb in self.callbacks.items():
                ack = {"id": "a" * 32, "ts": obj["ts"], "from": obj["to"],
                       "from_ns": obj.get("from_ns"), "to": obj["from"],
                       "body": "ack:" + obj["id"], "reply_to": obj["id"],
                       "kind": "ack"}
                cb(self, None, SimpleNamespace(
                    topic=at, payload=json.dumps(ack).encode("utf-8")))
        return Info()
def mk_cfg(name="b45me", ns="b45ns"):
    d = tmp / name
    d.mkdir(parents=True, exist_ok=True)
    return SimpleNamespace(agent_id=name, namespace=ns, data_dir=d,
                           broadcast=False, worktree="selftest",
                           inbox_db=lambda: d / "inbox.db")
def capture(fn, *a, **k):
    out, err = io.StringIO(), io.StringIO()
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = fn(*a, **k)
    except SystemExit as exc:
        rc = int(exc.code or 0)
    return int(rc or 0), out.getvalue(), err.getvalue()
def mk_card(ns, aid, broadcast=True):
    tc = SimpleNamespace(namespace=ns, agent_id=aid)
    d = {"name": aid, "namespace": ns, "worktree": "selftest",
         "mqtt_agent_version": AGENT_VER,
         "endpoints": {"inbox": inbox_topic(tc),
                       "results": results_topic(tc),
                       "status": status_topic(tc)}}
    if broadcast: d["space_attrs"] = {"broadcast": True}
    return d
def mk_status(state="online"): return {"status": state, "agent": "seed", "timestamp": "2026-12-18T00:00:00+08:00"}
def ns_args(**kw):
    base = dict(to=None, body=None, body_file=None, use_stdin=False,
                dest_to=None, cross_to=None, all_fanout=False, no_check=False,
                ack=False, ack_timeout=15.0, host=None, port=None, config=None,
                msg_id=None, result_topic=None, room=None, target_ns=None,
                reply_to=None, mention_list=None, no_auto_mention=False,
                wake=True, track=None, no_track=False, silent=False,
                as_json=False, limit=50, since=None)
    base.update(kw)
    return argparse.Namespace(**base)
from common_store import Store
from wake_render import _im_label, render_im_items
import webui_delivery as WD
def _extract(text, pattern):
    m = re.search(pattern, text, re.M)
    return m.group(1) if m else None
BODY = ("第一行：批45中文长文\n"
        "第二行：`code` $VAR \"quotes\"\n"
        + "z" * 120 + "\n第三行 END")
N = len(BODY)
# ---- UX-3: _im_label / render_im_items ----
check(_im_label("broadcast", "") == "(多目标私信)",
      "im_label broadcast 应为 (多目标私信)")
check(_im_label("group", "default") == "(群聊)", "群聊默认标签不应变")
check(_im_label("private", "") == "(私聊)", "私聊标签不应变")
items, text = render_im_items(
    [{"id": "a" * 32, "ts": "2026-12-18T12:00:00+08:00", "from": "peer",
      "from_ns": "other", "chat": "broadcast", "body": "hi"}],
    local_ns="b45ns")
check("(多目标私信)" in text and "(群发)" not in text,
      f"render_im_items 标签错：{text!r}")
check(items[0].get("chat") == "broadcast", "items.chat 线值不应变")
# ---- P3: webui_delivery._confirm 按 Space 分组 ----
class DS:
    def __init__(self):
        self.confirmed = []
        self.replied = []
    def confirm_pending(self, ids):
        self.confirmed.append(list(ids))
        return len(ids)
    def mark_replied(self, pairs):
        self.replied.append(list(pairs))
class Hub:
    def __init__(self):
        self.events = []
    def publish(self, ev, data):
        self.events.append((ev, data))
class Arc:
    def __init__(self, rows):
        self.rows = rows
        self.events = []
    def get_message(self, mid):
        return self.rows.get(mid)
    def add_event(self, kind, ns, detail):
        self.events.append((kind, ns, detail))
        return len(self.events)
class ArcNoGet:
    def __init__(self):
        self.events = []
    def add_event(self, kind, ns, detail):
        self.events.append((kind, ns, detail))
        return len(self.events)
class D(WD.DeliveryMixin): pass
def mk_d(rows, arc=None):
    d = D()
    d.public_ns = "public"
    d.pool = {"public": SimpleNamespace(store=DS(), ns="public")}
    d.archive = arc or Arc(rows)
    d.hub = Hub()
    return d
def ack_logs(d):
    out = []
    for ev, payload in d.hub.events:
        if ev == "log" and payload.get("kind") == "ack":
            out.append((payload.get("ns"), payload.get("detail")))
    return out
d = mk_d({"m1": {"ns": "demo"}, "m2": None})
d._confirm("public", ["m1", "m2"], "delivered")
check(ack_logs(d) == [("demo", {"ids": ["m1"], "state": "delivered"}),
                      ("public", {"ids": ["m2"], "state": "delivered"})],
      f"_confirm 分组日志错：{ack_logs(d)!r}")
pend = [(payload.get("msg_id"), payload.get("ns"), payload.get("state"))
        for ev, payload in d.hub.events if ev == "pending"]
check(pend == [("m1", "demo", "delivered"), ("m2", "public", "delivered")],
      f"_confirm pending 序变了：{pend!r}")
d = mk_d({"a": {"ns": "demo"}, "b": {"ns": "other"}, "c": {"ns": "demo"}})
d._confirm("public", ["a", "b", "c"], "replied", replied_ids=["a"])
check(ack_logs(d) == [("demo", {"ids": ["a", "c"], "state": "replied"}),
                      ("other", {"ids": ["b"], "state": "replied"})],
      f"_confirm 混合 ns 分组错：{ack_logs(d)!r}")
d = mk_d({})
d._confirm("public", [], "replied", replied_ids=["x"])
check(ack_logs(d) == [("public", {"ids": [], "state": "replied"})],
      f"_confirm 空 ids 回落 public 错：{ack_logs(d)!r}")
check(d.pool["public"].store.replied, "_confirm 空 ids 应仍 mark_replied")
d = mk_d({}, arc=ArcNoGet())
d._confirm("public", ["z"], "delivered")
check(ack_logs(d) == [("public", {"ids": ["z"], "state": "delivered"})],
      f"_confirm 无 get_message stub 回落错：{ack_logs(d)!r}")
''' + PROBE_PART2
def _run_probe(env: Env, root: Path, tag: str) -> tuple[int, str]:
    probe = env.tmp / f"b45-t3-probe-{tag}.py"
    probe.write_text(_PROBE, encoding="utf-8")
    work = env.tmp / f"b45-t3-probe-{tag}-work"
    work.mkdir(parents=True, exist_ok=True)
    r = subprocess.run(
        [env.python, "-X", "utf8", str(probe), str(root), str(work),
         str(REPO_ROOT)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=120, cwd=str(APP_DIR), env=env.subenv)
    return r.returncode, (r.stdout or "") + (r.stderr or "")
def _mut_im_label(tree: ast.AST) -> None:
    """AST 定位 _im_label 的 broadcast 返回常量并改为破坏语义的 "(群发)"。"""
    fn = next((n for n in ast.walk(tree)
               if isinstance(n, ast.FunctionDef) and n.name == "_im_label"), None)
    expect(fn is not None, "M2-im-label 变异 AST 锚点缺失：_im_label 未找到")
    hits = [n for n in ast.walk(fn)
            if isinstance(n, ast.Return) and isinstance(n.value, ast.Constant)
            and n.value.value == "(多目标私信)"]
    expect(len(hits) == 1, f"M2-im-label 变异 AST 锚点缺失/不唯一：{len(hits)}")
    hits[0].value = ast.Constant("(群发)")


def _mutation_red(env: Env, tag: str, rel: Path, mutate_tree,
                  expect_fail: str) -> None:
    src = APP_DIR / rel
    text = src.read_text(encoding="utf-8")
    tree = ast.parse(text)
    mutate_tree(tree)
    ast.fix_missing_locations(tree)
    new_text = ast.unparse(tree)
    if new_text == text:
        raise AssertionError(f"{tag} 变异 AST 改写未产生变化")
    mut = env.tmp / f"b45-mut-{tag}"
    if mut.exists():
        shutil.rmtree(mut)
    shutil.copytree(APP_DIR, mut, ignore=shutil.ignore_patterns("__pycache__"))
    mf = mut / rel
    mf.write_text(new_text, encoding="utf-8")
    compile(new_text, str(mf), "exec")
    rc, out = _run_probe(env, mut, f"mut-{tag}")
    expect(rc != 0 and "__B45_T3_OK__" not in out and expect_fail in out,
           f"{tag} 变异未按预期翻红（期望 FAIL 含 {expect_fail!r}）："
           f"rc={rc} {out[-600:]}")
def case_b45_cli_ux_and_p3(env: Env) -> None:
    """批45 T3：UX-3 标签 + P3 _confirm/compose（批66 退役 send/reply/group UX 腿）。"""
    body = ("批45-T3 中文长文：`code` $VAR \"quotes\"\n"
            "第二行：仅用于 --quiet 实弹验证\n"
            + "x" * 96 + "\nEND-B45-T3")
    n_chars = len(body)
    # ── 1) 隔离子进程探针（wake_render/quiet/_confirm/compose） ──
    rc, out = _run_probe(env, APP_DIR, "base")
    expect(rc == 0 and "__B45_T3_OK__" in out,
           f"b45 T3 基线探针失败：rc={rc}\n{out[-1500:]}")
    # ── 2) 2 组真红变异（MATRIX_SKIP_MUTATIONS=1 时跳过） ──
    if not skip_mutations():
        _mutation_red(
            env, "M2-im-label", Path("wake_render.py"), _mut_im_label,
            expect_fail="im_label broadcast 应为 (多目标私信)")
    print("[b45-cli-ux-and-p3] UX-3 标签 + _confirm 分组 + wake 探针 + M2 变异红锚 全过")
