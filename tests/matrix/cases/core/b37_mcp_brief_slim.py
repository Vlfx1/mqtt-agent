"""b37-mcp-brief-slim：批37 T3 `bus_brief` 精简投影内核 + bundle 双扫豁免黑盒格（批67 v2.2.0 适配）。

覆盖：
  · bus_brief 固定精简 schema（仅 `agent` + `limit` 2 参，limit 默认 20 / 0..2000）；
  · `brief_payload` 固定精简投影：顶层/peer/self/daemon 键集、self 精确 2 键/peers 精确 3 键三态、
    空 `items`/`omitted:0` 剔除、`unread_fingerprint` 16hex、非空 `repair_hint` 保留、绝不出现 `ack_token`/`ack_applied`；
  · 整数秒三态（fresh→int、无时间戳→None、未来时间戳→夹 0 int）与死 PID `ghost=True`；
  · 29.6k `_trim` 裁剪存活项前缀子集语义（裁剪只 pop 尾部 item 不丢 id 归属，`truncated_utf16` 异常态显式 true）；
  · `confsel_bundle` 双扫：UNLISTED 放行 plugin `.py`、EXTRA 对 sneaky.py 仍红、
    `.dockerignore` 含 `code/hooks/*/plugin/`；
  · 2 组轻量行为变异红锚（peer 取整失效 / plugin 谓词失效，两档均实跑且精确在行为行翻红）。
模块顶层禁 import `code/` 业务模块；内核在方法内迟 import。
"""
from __future__ import annotations

import json
import shutil
import subprocess
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from matrix.core import CaseError, _card, dead_pid, expect
from matrix.env import Env
from matrix.paths import APP_DIR, HERE

NS = "b37slim"
A = "b37slim-a"
GHOST = "b37slim-ghost"
NO_TS = "b37slim-nots"
FUTURE = "b37slim-future"
FRESH = "b37slim-fresh"
OTHER_NS = "b37slim-other"
OTHER = "b37slim-other-x"

_PEER_VIEW_KEYS = {
    "id", "namespace", "state", "liveness", "ghost", "heartbeat_age_s",
    "machine", "worktree",
}


def _load(code_dir=APP_DIR):
    path = str(code_dir)
    if path not in sys.path:
        sys.path.insert(0, path)
    import mcp_tool_common as mtc
    return mtc


def _run_py(env: Env, code: str, *args, timeout=40) -> subprocess.CompletedProcess:
    return subprocess.run(
        [env.python, "-I", "-X", "utf8", "-c", code, *map(str, args)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=timeout, cwd=str(HERE), env=env.subenv)


def _units(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


def _peer_views(mtc) -> list[dict]:
    from common_config import Config, machine_id
    from common_proto import pid_namespace
    now = datetime.now(timezone.utc).astimezone()
    local_mid, local_ns = machine_id(), pid_namespace()
    cfg = Config(host="127.0.0.1", port=1, namespace=NS, agent_id=A, worktree="w")
    ghost_status = {"status": "online", "agent": GHOST,
                    "timestamp": now.isoformat(timespec="seconds"),
                    "machine": local_mid, "holder": f"{dead_pid()}-b37"}
    if local_ns is not None:
        ghost_status["pid_ns"] = local_ns
    fixture = {
        GHOST: (NS, _card(GHOST, [], ns=NS, machine=local_mid), ghost_status),
        NO_TS: (NS, _card(NO_TS, [], ns=NS), {"status": "online", "agent": NO_TS}),
        FUTURE: (NS, _card(FUTURE, [], ns=NS),
                 {"status": "online", "agent": FUTURE,
                  "timestamp": (now + timedelta(seconds=90)).isoformat(timespec="seconds")}),
        FRESH: (NS, _card(FRESH, [], ns=NS),
                {"status": "online", "agent": FRESH,
                 "timestamp": now.isoformat(timespec="seconds")}),
        OTHER: (OTHER_NS, _card(OTHER, [], ns=OTHER_NS),
                {"status": "online", "agent": OTHER,
                 "timestamp": now.isoformat(timespec="seconds")}),
    }
    out = []
    for aid in sorted(fixture):
        ns, card, status = fixture[aid]
        out.append(mtc._peer_view(cfg, (ns, aid), card, status))
    return out


def _brief(mtc, *, unread_items=(), group=None, hint="桥未连接：只读结果来自归档库", extra=None):
    self_view = {"id": A, "namespace": NS, "worktree": "w", "name": A, "space": NS}
    daemon_view = {"online": False, "state": "offline", "detail": "bridge offline"}
    items = list(unread_items)
    group_sec = group or {"room": "default", "cursor": 20, "omitted": 20, "items": []}
    return mtc.brief_payload(
        None, namespace=NS, self_view=self_view, daemon_view=daemon_view,
        peers=_peer_views(mtc), unread={"count": len(items), "omitted": 0, "items": items},
        group=group_sec, broker_ok=True, hint=hint, extra=extra)


def _u_item(mid: str, body: str, *, from_ns: str = NS, reply_to=None) -> dict:
    return {"id": mid, "ts": "2026-12-30T12:00:00+08:00", "sender": "b37-sender",
            "from_ns": from_ns, "reply_to": reply_to, "body": body}


_BUNDLE_PROBE = r'''
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import confsel_bundle as cb

assert cb._is_plugin_asset("hooks/zcode/plugin/index.js")
assert cb._is_plugin_asset("hooks/astrbot/plugin/main.py")
assert not cb._is_plugin_asset("hooks/zcode/adapter.py")
assert not cb._is_plugin_asset("hooks/unlisted.py")

base = Path(sys.argv[2])
root = base / "bundle"
(root / "code" / "hooks" / "astrbot" / "plugin").mkdir(parents=True)
(root / "code" / "hooks" / "astrbot" / "plugin" / "main.py").write_text("x=1\n")
(root / "code" / "hooks" / "unlisted.py").write_text("x=1\n")
unlisted = [p.relative_to(root).as_posix() for p in cb._repo_unlisted_files(root)]
assert "code/hooks/astrbot/plugin/main.py" not in unlisted, \
    "PLUGIN_UNLISTED: %r" % (unlisted,)
assert "code/hooks/unlisted.py" in unlisted, \
    "NON_PLUGIN_MISSED: %r" % (unlisted,)

anchor = base / "anchor"
plug = anchor / "scripts" / "hooks" / "astrbot" / "plugin"
plug.mkdir(parents=True)
(plug / "sneaky.py").write_text("x=1\n")
(plug / "index.js").write_text("1\n")
zplug = anchor / "scripts" / "hooks" / "zcode" / "plugin"
zplug.mkdir(parents=True)
(zplug / "sneaky.py").write_text("x=1\n")
extras = [p.relative_to(anchor / "scripts").as_posix()
          for p in cb._bundle_extra_files(anchor)]
assert "hooks/astrbot/plugin/sneaky.py" in extras, "EXTRA_MISSING: %r" % (extras,)
assert "hooks/zcode/plugin/sneaky.py" in extras, "EXTRA_ZCODE_MISSING: %r" % (extras,)
assert "hooks/astrbot/plugin/index.js" not in extras, "EXTRA_JS_FALSE_POSITIVE: %r" % (extras,)
print("OK")
'''


def _probe_bundle(env: Env, code_dir=APP_DIR) -> None:
    r = _run_py(env, _BUNDLE_PROBE, str(code_dir),
                str(env.tmp / f"b37-bundle-{uuid.uuid4().hex[:6]}"))
    expect(r.returncode == 0 and "OK" in r.stdout,
           f"bundle 双扫探针失败：{r.stdout}{r.stderr[-600:]}")


_MUT_AGE_PROBE = r'''
import sys
from datetime import datetime, timezone
from types import SimpleNamespace
sys.path.insert(0, sys.argv[1])
import mcp_tool_common as B
cfg = SimpleNamespace(heartbeat_seconds=300, status_ttl_hours=24,
                      namespace="n", agent_id="a")
v = B._peer_view(cfg, ("n", "x"), None,
                 {"status": "online", "agent": "x",
                  "timestamp": datetime.now(timezone.utc).astimezone().isoformat()})
assert type(v["heartbeat_age_s"]) is int, \
    "AGE_NOT_INT: %r" % (v["heartbeat_age_s"],)
print("OK")
'''

_MUT_BUNDLE_PROBE = r'''
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import confsel_bundle as cb
root = Path(sys.argv[2])
(root / "code" / "hooks" / "astrbot" / "plugin").mkdir(parents=True)
(root / "code" / "hooks" / "astrbot" / "plugin" / "main.py").write_text("x=1\n")
rels = [p.relative_to(root).as_posix() for p in cb._repo_unlisted_files(root)]
assert "code/hooks/astrbot/plugin/main.py" not in rels, \
    "PLUGIN_UNLISTED: %r" % (rels,)
print("OK")
'''


def _mutation_check(env: Env, rel: str, old: str, new: str,
                    probe_code: str, marker: str) -> None:
    mut = env.tmp / f"b37-mut-{uuid.uuid4().hex[:6]}" / "code"
    shutil.copytree(APP_DIR, mut)
    target = mut / rel
    src = target.read_text(encoding="utf-8")
    expect(old in src, f"变异锚不存在：{rel} 缺 {old!r}")
    target.write_bytes(src.replace(old, new, 1).encode("utf-8"))
    r = _run_py(env, probe_code, str(mut),
                str(env.tmp / f"b37-probe-{uuid.uuid4().hex[:6]}"))
    expect(r.returncode != 0 and marker in (r.stdout + r.stderr),
           f"变异未翻红/位置不精确：rc={r.returncode} "
           f"out={r.stdout[-300:]} err={r.stderr[-600:]}")


def case_b37_mcp_brief_slim(env: Env) -> None:
    mtc = _load()
    if str(APP_DIR) not in sys.path:
        sys.path.insert(0, str(APP_DIR))
    import v2_contract as vc

    # ── ① bus_brief schema 精确 2 参 + limit 边界 ──
    brief_tool = next(t for t in vc.V2_MCP_TOOLS if t["name"] == "bus_brief")
    schema = brief_tool["inputSchema"]
    expect(schema["required"] == ["agent"] and schema["additionalProperties"] is False
           and list(schema["properties"]) == ["agent", "limit"]
           and schema["properties"]["limit"]["default"] == 20
           and schema["properties"]["limit"]["type"] == "integer",
           f"bus_brief 新 schema 应为 agent+limit 2 参：{schema}")
    for k in ("ack_token", "compact", "include_group", "room", "peer_ns",
              "private_limit", "group_limit"):
        expect(k not in schema["properties"], f"已删参数仍在 schema：{k}")
    expect(mtc._int_arg({}, "limit", 20, 0, 2000) == 20
           and mtc._int_arg({"limit": 0}, "limit", 20, 0, 2000) == 0
           and mtc._int_arg({"limit": 2000}, "limit", 20, 0, 2000) == 2000,
           "limit 默认/0/2000 边界异常")
    for bad in (-1, 2001, True, "5", 1.5):
        try:
            mtc._int_arg({"limit": bad}, "limit", 20, 0, 2000)
        except mtc.ToolError as exc:
            expect(exc.code == "invalid_args", f"limit 非法错误码异常：{exc.code}")
        else:
            raise CaseError(f"非法 limit 未拒：{bad!r}")
    for bad in ("false", 0, 1):
        try:
            mtc._bool_arg({"x": bad}, "x", True)
        except mtc.ToolError:
            pass
        else:
            raise CaseError(f"_bool_arg 非严格 bool 未拒：{bad!r}")

    # ── ② peer_view 8 键 / 整数秒三态 / ghost / compact_peer 规则 ──
    raw_peers = _peer_views(mtc)
    expect(all(set(p) == _PEER_VIEW_KEYS for p in raw_peers),
           f"_peer_view 必须精确 8 键：{raw_peers[:1]}")
    raw_map = {p["id"]: p for p in raw_peers}
    expect(raw_map[NO_TS]["heartbeat_age_s"] is None
           and type(raw_map[FUTURE]["heartbeat_age_s"]) is int
           and raw_map[FUTURE]["heartbeat_age_s"] == 0
           and type(raw_map[FRESH]["heartbeat_age_s"]) is int
           and raw_map[GHOST]["ghost"] is True,
           f"peer_view 三态/ghost 异常：{raw_map}")

    # ── ③ 固定精简 brief_payload 形态（无 ack_token/compact 残留）──
    out = _brief(mtc, hint="broker 未连接提示")
    expect("ack_token" not in out and "ack_applied" not in out and "compact" not in out,
           f"精简 brief 残留两阶段键：{sorted(out)}")
    expect(set(out["unread"]) == {"count"} and out["unread"]["count"] == 0
           and out["group"]["room"] == "default" and out["group"]["cursor"] == 20
           and "items" not in out["group"] and out["group"].get("omitted") == 20,
           f"空 items / 0 omitted 剔除语义异常：unread={out['unread']} group={out['group']}")
    expect(out["self"] == {"name": A, "space": NS}
           and "online" not in out["daemon"] and out["daemon"]["state"] == "offline"
           and out["daemon"].get("detail") == "bridge offline",
           f"self/daemon 精简投影异常：{out['self']} / {out['daemon']}")
    expect(isinstance(out["unread_fingerprint"], str) and len(out["unread_fingerprint"]) == 16
           and out.get("repair_hint") == "broker 未连接提示" and "truncated_utf16" not in out,
           f"指纹/repair_hint/默认无截断键异常：{out}")
    out_nohint = _brief(mtc, hint="")
    expect("repair_hint" not in out_nohint, "空 hint 不应保留 repair_hint")
    cmap = {p["name"]: p for p in out["peers"]}
    expect(all(set(p) == {"name", "state", "heartbeat_age_s"} for p in out["peers"])
           and cmap[GHOST]["state"] == "offline" and cmap[NO_TS]["state"] == "stale"
           and cmap[FRESH]["state"] == "online" and cmap[FUTURE]["state"] == "online" and cmap[OTHER]["state"] == "online",
           f"精简 peers 3 键/三态真值表异常：{cmap}")

    # ── ④ 未读精简投影（跨 ns from_ns、非空 reply_to）与指纹稳定 ──
    u1, u2 = uuid.uuid4().hex, uuid.uuid4().hex
    u_items = [_u_item(u1, "正文甲", reply_to="r" * 8), _u_item(u2, "正文乙", from_ns=OTHER_NS)]
    u_out = _brief(mtc, unread_items=u_items, group={"room": "default", "cursor": 0, "omitted": 0, "items": []})
    ui = u_out["unread"]["items"]
    expect(u_out["unread"]["count"] == 2 and len(ui) == 2
           and ui[0]["id"] == u1 and ui[0]["body"] == "正文甲" and ui[0].get("reply_to") == "r" * 8
           and "from_ns" not in ui[0] and ui[1].get("from_ns") == OTHER_NS and "reply_to" not in ui[1]
           and "omitted" not in u_out["group"],
           f"未读精简字段投影异常：{u_out['unread']}")

    # ── ⑤ 29.6k _trim 裁剪只弹尾部且返回存活 id 子集、截断态显式、无 token ──
    big_ids = [f"{i:032x}" for i in range(4)]
    big_items = [_u_item(big_ids[i], "甲" * 9000) for i in range(4)]
    b_out = _brief(mtc, unread_items=big_items)
    surv_ids = [it["id"] for it in (b_out["unread"].get("items") or [])]
    expect(0 < len(surv_ids) < len(big_ids) and surv_ids == big_ids[:len(surv_ids)],
           f"_trim 应仅裁掉尾部未读保留前缀存活 id：{surv_ids}")
    expect(b_out.get("truncated_utf16") is True and "ack_token" not in b_out
           and _units(json.dumps(b_out, ensure_ascii=False, separators=(",", ":"))) <= 30000,
           f"_trim 预算/truncated_utf16 异常：{b_out.get('truncated_utf16')}")

    # ── ⑥ bundle 双扫 + .dockerignore 守门 ──
    _probe_bundle(env)
    dockerignore = (APP_DIR.parent / ".dockerignore").read_text(encoding="utf-8")
    expect("code/hooks/*/plugin/" in dockerignore,
           f".dockerignore 缺通用 plugin 豁免：{dockerignore!r}")

    # ── ⑦ 轻量行为变异红锚（两档无条件实跑；原 _peer_view 锚不动） ──
    _mutation_check(
        env, "mcp_tool_common.py",
        "age = max(0, int(round(age)))", "age = age  # M1 mutation",
        _MUT_AGE_PROBE, "AGE_NOT_INT")
    _mutation_check(
        env, "confsel_bundle.py",
        'return len(parts) >= 4 and parts[0] == "hooks" and parts[2] == "plugin"',
        "return False  # M2 mutation",
        _MUT_BUNDLE_PROBE, "PLUGIN_UNLISTED")


run = case_b37_mcp_brief_slim
