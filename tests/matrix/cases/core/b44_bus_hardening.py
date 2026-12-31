"""b44-bus-hardening：批44 T1 核心总线/CLI/Hooks/边车全量缺陷加固（V-1-1..V-1-5）。"""
from __future__ import annotations

import ast
import json
import shutil
import subprocess
from pathlib import Path

from matrix.core import SCRATCH_NS, CaseError, _cfg_of, expect
from matrix.env import Env, SeedMqtt
from matrix.ports import _free_port
from matrix.paths import APP_DIR
from matrix.tiers import skip_mutations

_PROBE = r'''import argparse, contextlib, io, json, os, subprocess, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

root = sys.argv[1]
sys.path.insert(0, root)


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


def wait_until(pred, timeout=3.0, msg="等待超时"):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return
        time.sleep(0.01)
    raise AssertionError(msg)


import bus_ops
import bus_receiver
import common_config
import common_proto
import common_store
import confsel_identity
import janitor

tmp = Path(sys.argv[2])


def mk_cfg(tmp, ns="ns", aid="me"):
    return SimpleNamespace(
        namespace=ns, agent_id=aid, data_dir=tmp,
        log_path=lambda: tmp / "agentd.log", host="127.0.0.1", port=1883,
        keepalive=30, heartbeat_seconds=300.0, status_ttl_hours=24)


# M-01: non-object JSON dropped, dict preserved
for raw in (b"[]", b"null", b"1", b'"x"', b"not-json", b"\xff"):
    expect(bus_receiver.parse_object_payload(raw) is None,
           f"M-01 non-object/bad JSON accepted: {raw!r}")
expect(bus_receiver.parse_object_payload(b'{"a": 1}') == {"a": 1},
       "M-01 valid dict lost")

# M-06: sender/from validation and no reply to invalid from
expect(bus_receiver.sender_id_of({"from": "+"}) is None, "M-06 + accepted")
expect(bus_receiver.sender_id_of({"from": "a/b"}) is None, "M-06 a/b accepted")
expect(bus_receiver.sender_id_of({"from": "peer"}) == "peer", "M-06 valid from rejected")
expect(bus_receiver.sender_id_of({}, result_default=True) == "result",
       "M-06 result default from wrong")
cfg = mk_cfg(tmp)


class _FC:
    def __init__(self):
        self.published = []

    def publish(self, *a, **k):
        self.published.append((a, k))


fc = _FC()
with contextlib.redirect_stdout(io.StringIO()):
    for bad_from in ("+", "a/b"):
        bus_receiver.publish_reply(
            fc, cfg, SimpleNamespace(properties=None),
            {"from": bad_from, "id": "d" * 32}, "ack:x")
expect(not fc.published, "M-06 invalid from reply published")

# M-03/04/05: agent_id strict, unregister traversal guard, scalar section fail-closed
for bad in ("", ".", "..", "-bad", "_bad", ".bad", "A", "a/b", "a+b", "x" * 65):
    try:
        common_config._validate_agent_id(bad)
    except ValueError:
        pass
    else:
        raise AssertionError(f"M-03 accepted id {bad!r}")
for good in ("a", "b11-a", "a.b_c-1"):
    expect(common_config._validate_agent_id(good) == good,
           f"M-03 legal id rejected: {good}")
_buf = io.StringIO()
with contextlib.redirect_stderr(_buf):
    rc = confsel_identity.unregister("../../evil", purge=True, yes=True)
expect(rc == 2 and "非法身份标识" in _buf.getvalue(),
       f"M-04 traversal not rejected rc={rc} err={_buf.getvalue()[:200]}")
for toml_text, needle in (
        ('broker = "x"\n', "broker"),
        ('[[broker]]\nhost = "127.0.0.1"\n', "broker"),
        ('agent = "x"\n[broker]\nhost = "127.0.0.1"\nport = 1\n'
         'namespace = "ns"\n', "agent")):
    p = tmp / "bad-seg.toml"
    p.write_text(toml_text, encoding="utf-8")
    try:
        common_config.load_config(str(p), mkdir=False, resolve_broker=False)
    except ValueError as exc:
        expect(needle in str(exc).lower(), f"M-05 message misses {needle}: {exc}")
    else:
        raise AssertionError(f"M-05 scalar section accepted: {toml_text!r}")

# M-07: janitor orphan cleanup under injected roots
jh = tmp / "jan-home"
orphan = jh / "agents" / "oldns" / "orphan"
orphan.mkdir(parents=True)
(jh / "identities").mkdir()
old = time.time() - 9 * 86400
os.utime(orphan, (old, old))
with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
    janitor.run(None, None, {}, {}, home_root=jh)
expect(not orphan.exists(), "M-07 orphan dir not cleaned")
custom = tmp / "customroot"
cdir = custom / "ns" / "seat"
cdir.mkdir(parents=True)
os.utime(cdir, (old, old))
own = SimpleNamespace(data_dir=cdir, inbox_db=lambda: custom / "missing.db",
                      group_keep_days=0, group_keep_per_room=0)
with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
    janitor.run(own, None, {}, {}, home_root=jh)
expect(not cdir.exists(), "M-07 own_cfg.data_dir orphan not cleaned")

# M-23: group retention by real time
from datetime import datetime, timedelta, timezone
gst = common_store.Store(tmp / "g.db")
gst.add_group_message({"id": "g1", "from": "peer", "body": "old", "room": "default"})
gst.db.execute("UPDATE group_messages SET received_at=? WHERE id=?",
               ("2020-01-01T00:00:00+08:00", "g1"))
gst.db.commit()
expect(gst.prune_group_messages(keep_days=30, keep_per_room=0) == 1,
       "M-23 old group message not pruned")

# M-27: Store.add missing id policy
mst = common_store.Store(tmp / "m.db")
expect(mst.add({"from": "peer", "body": "no-id"}, via="inbox") is False,
       "M-27 inbox missing id accepted")
expect(mst.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 0,
       "M-27 inbox missing id persisted")
res_msg = {"from": "peer", "to": "me", "ts": "2026-12-17T00:00:00+08:00",
           "body": "ack:x"}
expect(mst.add(res_msg, via="result") is True, "M-27 result missing id no hash")
row = mst.db.execute("SELECT id FROM messages WHERE via='result'").fetchone()
expect(len(row[0]) == 32 and all(c in "0123456789abcdef" for c in row[0]),
       f"M-27 result fallback id wrong: {row}")
expect(mst.add(dict(res_msg), via="result") is False,
       "M-27 result idempotency broken")

# M-25: v2 probe exact topics and original callback forwarding
class _FCardClient:
    def __init__(self, target_topic, other_topic, status_topic=None):
        self.events = []
        self.target_topic = target_topic
        self.other_topic = other_topic
        self.status_topic = status_topic or target_topic
        self.on_message = self._orig

    def _orig(self, cl, u, m):
        self.events.append(m.topic)

    def subscribe(self, topic, qos=1):
        cur = self.on_message
        for t, raw in ((self.other_topic, b'{"name":"Other"}'),
                       (self.status_topic, b'{"status":"online"}'),
                       (self.target_topic, b'{"name":"Target"}'),
                       (self.target_topic, b"not-json"),
                       (self.target_topic, b"[]")):
            cur(self, None, fmsg(t, raw))

    def unsubscribe(self, topic):
        pass


def fmsg(topic, raw):
    return SimpleNamespace(topic=topic, payload=raw)


cfg_bus = SimpleNamespace(namespace="ns", instance_id="local")
t_card = common_proto.card_topic(cfg_bus, "target")
t_status = common_proto.status_topic(cfg_bus, "target")
o_card = common_proto.card_topic(cfg_bus, "other")
expect(t_card.startswith("v2/local/ns/"), f"M-25 topic not v2: {t_card}")
fcp = _FCardClient(t_card, o_card, status_topic=t_status)
res = bus_ops._probe_peer(fcp, cfg_bus, "target", settle=0.05)
expect(res["card"] == {"name": "Target"} and res["state"] == "online",
       f"M-25 probe result wrong: {res}")
expect(o_card in fcp.events and t_card in fcp.events,
       f"M-25 callback not forwarded: {fcp.events}")


print("__B44_BUS_OK__")
'''


def _run_probe(env: Env, root: Path, tag: str) -> tuple[int, str]:
    probe = env.tmp / f"b44-probe-{tag}.py"
    probe.write_text(_PROBE, encoding="utf-8")
    work = env.tmp / f"b44-work-{tag}"
    work.mkdir(parents=True, exist_ok=True)
    r = subprocess.run(
        [env.python, "-X", "utf8", str(probe), str(root), str(work)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=120, cwd=str(APP_DIR), env=env.subenv)
    return r.returncode, (r.stdout or "") + (r.stderr or "")


def _mut_ast_source(text: str, hit, apply) -> str:
    tree = ast.parse(text); hits = 0
    for node in ast.walk(tree):
        if hit(node):
            apply(node); hits += 1
    expect(hits == 1, f"变异 AST 节点命中 {hits} 次（应恰 1）")
    ast.fix_missing_locations(tree)
    return ast.unparse(tree)


def _mutation_red(env: Env, tag: str, rel: Path, mutate) -> None:
    src = APP_DIR / rel
    text = src.read_text(encoding="utf-8")
    mut_text = mutate(text)
    if mut_text == text:
        raise CaseError(f"{tag} 变异未改变源码")
    mut = env.tmp / f"b44-mut-{tag}"
    if mut.exists():
        shutil.rmtree(mut)
    shutil.copytree(APP_DIR, mut, ignore=shutil.ignore_patterns("__pycache__"))
    mf = mut / rel
    mf.write_text(mut_text, encoding="utf-8")
    compile(mut_text, str(mf), "exec")
    rc, out = _run_probe(env, mut, f"mut-{tag}")
    expect(rc != 0 and "__B44_BUS_OK__" not in out,
           f"{tag} 变异未翻红（假锚）：rc={rc} {out[-500:]}")


def case_b44_bus_hardening(env: Env) -> None:
    """T1 全量：纯探针 + 双变异红锚（批66 退役旧 CLI UX 腿）。"""
    rc, out = _run_probe(env, APP_DIR, "base")
    expect(rc == 0 and "__B44_BUS_OK__" in out,
           f"b44 基线探针失败：rc={rc}\n{out[-1200:]}")
    if not skip_mutations():
        _mutation_red(
            env, "M1-no-dict-guard", Path("bus_receiver.py"),
            lambda t: _mut_ast_source(
                t,
                lambda n: isinstance(n, ast.If) and isinstance(n.test, ast.UnaryOp)
                and isinstance(n.test.op, ast.Not) and isinstance(n.test.operand, ast.Call)
                and isinstance(n.test.operand.func, ast.Name)
                and n.test.operand.func.id == "isinstance"
                and any(isinstance(a, ast.Name) and a.id == "payload" for a in n.test.operand.args),
                lambda n: setattr(n, "test", ast.Constant(value=False))))
        _mutation_red(
            env, "M2-no-unreg-validate", Path("confsel_identity.py"),
            lambda t: _mut_ast_source(
                t,
                lambda n: isinstance(n, ast.If) and isinstance(n.test, ast.Compare)
                and any(isinstance(c, ast.Constant) and c.value == "/" for c in
                        [n.test.left, *n.test.comparators])
                and any(isinstance(s, ast.Expr) and isinstance(s.value, ast.Call)
                        and isinstance(s.value.func, ast.Name)
                        and s.value.func.id in ("_validate_namespace", "_validate_agent_id")
                        for s in n.body),
                lambda n: setattr(n, "body", [s for s in n.body if not (
                    isinstance(s, ast.Expr) and isinstance(s.value, ast.Call)
                    and isinstance(s.value.func, ast.Name)
                    and s.value.func.id in ("_validate_namespace", "_validate_agent_id"))])))
