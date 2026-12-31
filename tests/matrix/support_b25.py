"""b25 批夹具：假适配器 sitecustomize/stub/日志。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import os
import time
import uuid
from matrix.core import SCRATCH_NS
from matrix.env import SeedMqtt







# ════════════════════════════════════════════════════════════════════
# 批25 T1（R-1/R-2）：agentd 统一钩子框架 + 极简 IM 与标读契约
# ════════════════════════════════════════════════════════════════════

_B25_FAKE_ADAPTER_SRC = '''import json
import time

from hooks import AdapterError, AdapterResult, BaseHookAdapter, DetectResult


class FakeAdapter(BaseHookAdapter):
    name = "__NAME__"
    description = "matrix fake adapter (__NAME__)"

    def detect(self, env=None):
        env = env or {}
        ok = env.get("__MATCH__") == "1"
        return DetectResult(ok, "__MATCH__" if ok else "")

    def preflight(self, opts, *, env=None):
        env = env or {}
        if env.get("B25_FAKE_PREFLIGHT_FAIL") == "1":
            raise AdapterError("unreachable", "fake preflight fail")
        return "fake-ready"

    def describe_dry(self, im_text, batch, opts, *, data_dir=None, env=None):
        env = env or {}
        log = env.get("B25_HOOK_LOG")
        if log:
            with open(log, "a", encoding="utf-8") as fh:
                fh.write(json.dumps({"dry": True, "count": len(batch),
                                     "im_text": im_text},
                                    ensure_ascii=False) + "\\n")
        return "FAKE-DRY\\n" + im_text

    def push(self, im_text, batch, opts, *, data_dir=None, timeout=60.0, env=None):
        env = env or {}
        rec = {"t": time.time(), "count": len(batch),
               "ids": [m.get("id") for m in batch],
               "bodies": [m.get("body") for m in batch],
               "im_text": im_text}
        log = env.get("B25_HOOK_LOG")
        if log:
            with open(log, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(rec, ensure_ascii=False) + "\\n")
        mode = env.get("B25_HOOK_MODE", "notify")
        if mode == "fail":
            raise AdapterError("exec_failed", "fake push fail")
        if mode == "timeout":
            raise AdapterError("timeout", "fake push timeout")
        if mode in ("queued", "queued-ids"):
            # 批28 T2：第三态已受理入队；queued-ids 故意回合法 ids，
            # 供矩阵验证「私信标读仍严锁 direct」的防假已读红线。
            ids = []
            if mode == "queued-ids":
                sel = env.get("B25_HOOK_IDS", "all")
                if sel == "all":
                    ids = [str(m.get("id")) for m in batch]
                else:
                    ids = [s for s in sel.split(",") if s]
            return AdapterResult(mode="queued", delivered_ids=ids,
                                 detail="fake queued")
        if mode == "create":
            # D-5 锁定：push-mode=create 成功也维持 notify（群游标不推进）。
            return AdapterResult(mode="notify", delivered_ids=[],
                                 detail="fake create")
        if mode == "direct":
            sel = env.get("B25_HOOK_IDS", "all")
            if sel == "all":
                ids = [str(m.get("id")) for m in batch]
            elif sel == "bad":
                ids = ["deadbeef", str(batch[-1].get("id")), "f" * 32]
            else:
                ids = [s for s in sel.split(",") if s]
            return AdapterResult(mode="direct", delivered_ids=ids,
                                 detail="fake direct")
        if mode == "weird":
            return AdapterResult(mode="weird", delivered_ids=[],
                                 detail="bad mode")
        return AdapterResult(mode="notify", delivered_ids=[], detail="fake notify")


def get_adapter():
    return FakeAdapter()
'''




_B25_SITECUSTOMIZE_SRC = '''import importlib.abc
import importlib.util
import sys
from pathlib import Path

_FAKE_DIR = Path(__file__).resolve().parent
_NAMES = {"hooks.antigravity.adapter": "b25_fake_antigravity.py",
          "hooks.zcode.adapter": "b25_fake_zcode.py"}


class _FakeAdapterFinder(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        fake = _NAMES.get(fullname)
        if fake is None:
            return None
        return importlib.util.spec_from_file_location(
            fullname, _FAKE_DIR / fake)


sys.meta_path.insert(0, _FakeAdapterFinder())
'''




def _b25_setup_fake_adapters(env: Env):
    """写 fake 平台适配器模块 + 清除宿主平台 env；返回 (dir, saved_env)。

    批25 S1 P1-1：仅靠 PYTHONPATH 不够——`python <repo>/code/agentc.py` 的
    `sys.path[0]` 恒为 `code/`，高于 PYTHONPATH。批27 T1 钩子迁入
    `code/hooks/<platform>/adapter.py` 后，fake 模块必须按**包全名**
    （`hooks.antigravity.adapter` / `hooks.zcode.adapter`）拦截；sitecustomize
    用 `sys.meta_path.insert(0, Finder)` 对这两个全名强制从 fake dir 加载
    （先于 PathFinder，真实 `hooks` 基座仍从 code/ 加载），与合流后形态解耦。
    """
    adir = env.tmp / "b25-fake-adapters"
    adir.mkdir(parents=True, exist_ok=True)
    for fname, aname, match in (
        ("b25_fake_antigravity.py", "antigravity", "B25_FAKE_MATCH"),
        ("b25_fake_zcode.py", "zcode", "B25_FAKE_MATCH_Z"),
    ):
        src = _B25_FAKE_ADAPTER_SRC.replace("__NAME__", aname)
        src = src.replace("__MATCH__", match)
        (adir / fname).write_text(src, encoding="utf-8")
    (adir / "sitecustomize.py").write_text(_B25_SITECUSTOMIZE_SRC,
                                           encoding="utf-8")
    saved = {}
    for key in list(env.subenv):
        if key.startswith(("ZCODE_", "ANTIGRAVITY_")):
            saved[key] = env.subenv.pop(key)
    saved["PYTHONPATH"] = env.subenv.get("PYTHONPATH")
    pp = str(adir)
    if saved["PYTHONPATH"]:
        pp += os.pathsep + saved["PYTHONPATH"]
    env.subenv["PYTHONPATH"] = pp
    return adir, saved




def _b25_restore_env(env: Env, saved: dict) -> None:
    for key in list(env.subenv):
        if key.startswith("B25_"):
            env.subenv.pop(key, None)
    for key, value in saved.items():
        if value is None:
            env.subenv.pop(key, None)
        else:
            env.subenv[key] = value




def _b25_publish(env: Env, recv: str, payload: dict) -> None:
    """向收信席 inbox topic 发一条 QoS0 原始信封（可控 ts/body）。"""
    m = SeedMqtt("127.0.0.1", env.port, f"b25-pub-{uuid.uuid4().hex[:6]}")
    try:
        m.publish(f"{SCRATCH_NS}/tasks/{recv}/inbox",
                  json.dumps(payload, ensure_ascii=False).encode("utf-8"))
    finally:
        m.close()




def _b25_log_records(path: Path) -> list:
    if not path.exists():
        return []
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return out




def _b25_wait_log(path: Path, n: int, timeout: float = 6.0) -> list:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rows = _b25_log_records(path)
        if len(rows) >= n:
            return rows
        time.sleep(0.05)
    return _b25_log_records(path)




def _b25_row(env: Env, aid: str, body: str):
    import sqlite3
    db = env.data_root / SCRATCH_NS / aid / "inbox.db"
    con = sqlite3.connect(str(db))
    try:
        return con.execute(
            "SELECT id, read, delivered_at FROM messages WHERE body=?",
            (body,)).fetchone()
    finally:
        con.close()




# ════════════════════════════════════════════════════════════════════
# 批25 T2（R-3）：Antigravity 常驻唤醒适配器——8 腿端到端格
# ════════════════════════════════════════════════════════════════════

_B25_AG_STUB_SRC = '''import json
import os
import pathlib
import sys
import time

here = pathlib.Path(__file__).resolve().parent
log = pathlib.Path(os.environ.get("B25_STUB_LOG", str(here / "calls.jsonl")))
argv = sys.argv[1:]
with open(log, "a", encoding="utf-8") as fh:
    fh.write(json.dumps({"argv": argv, "ts": time.time()},
                        ensure_ascii=False) + "\\n")
if os.environ.get("B25_ECHO_TOKEN") == "1":
    sys.stderr.write("csrf=" + os.environ.get("ANTIGRAVITY_CSRF_TOKEN", "") + "\\n")
if not argv:
    sys.stderr.write("missing subcommand\\n")
    raise SystemExit(2)
cmd = argv[0]
if cmd == "get-conversation-metadata":
    mode = os.environ.get("B25_META_MODE", "ok")
    if mode == "notfound":
        sys.stderr.write("NotFound: conversation not found\\n")
        raise SystemExit(1)
    if mode == "unreachable":
        sys.stderr.write("connect: connection refused\\n")
        raise SystemExit(1)
    sys.stdout.write(json.dumps({"conversationId": argv[1] if len(argv) > 1 else ""}))
    raise SystemExit(0)
if cmd in ("send-message", "new-conversation"):
    raise SystemExit(int(os.environ.get("B25_SEND_RC", "0")))
sys.stderr.write("unknown subcommand\\n")
raise SystemExit(2)
'''
