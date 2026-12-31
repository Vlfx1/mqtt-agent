"""b60-tls-and-guards：批60 T2 守卫格（供 W2 挂 fast）。

覆盖：
  · V-1-4④：`Archive.prune(before, *, batch_size=...)` 分批短事务释放 `_lock`
    （并发 `add_message` 可在批间取得写锁不锁死）+ 3 枚增量索引 + close 后安全退出；
  · 行预算统一由 `b27_line_budget.py` 守 800L（本格不再设 680/700/650 局部行数小帽）；
  · V-4-1：前端 `api.js` 死分支清理 / `getHealth` 保留 `raw.ok !== undefined` /
    `dashboard.js` `lastIndexOf('/')` / `sse.js` 401 探活 stop（node 行为实测）；
  · V-5-1：`bundle-check` 全 `references/*.md` 篡改红锚（待 T3 合流后强制生效）。
自含 ≥2 组变异红锚（索引删除 / 批处理退化 / 前端切分回退）。
"""
from __future__ import annotations

import os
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

from matrix.core import expect  # noqa: E402
from matrix.env import Env  # noqa: E402
from matrix.paths import APP_DIR, ASSETS_DIR, HERE, REPO_ROOT  # noqa: E402
from matrix.tiers import skip_mutations  # noqa: E402

_PROBE = r'''
import inspect, os, re, shutil, sqlite3, sys, tempfile, threading, time
from contextlib import redirect_stdout, redirect_stderr
from pathlib import Path

code_dir = Path(sys.argv[1]).resolve()
repo_root = Path(sys.argv[2]).resolve()
sys.path.insert(0, str(code_dir))


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


# ────────────────────────────── V-1-4④ Archive.prune 并发控锁 + 索引
import webui_archive as wa

expect(isinstance(wa.CURRENT_SCHEMA_VERSION, int) and wa.CURRENT_SCHEMA_VERSION >= 1,
       f"CURRENT_SCHEMA_VERSION 应为正整数：{wa.CURRENT_SCHEMA_VERSION}")
tmp_root = Path(tempfile.mkdtemp(prefix="b60-prune-"))
arc = wa.Archive(tmp_root / "archive.db")
try:
    idx = {t: {r[1] for r in arc.db.execute(f"PRAGMA index_list({t})")}
           for t in ("messages", "events", "group_messages")}
    for table, name in (("messages", "idx_messages_received_at"),
                        ("events", "idx_events_at"),
                        ("group_messages", "idx_group_messages_received_at")):
        expect(name in idx[table],
               f"缺增量索引 {name}（{table}: {sorted(idx[table])}）")

    old = "2000-01-01T00:00:00+08:00"
    cutoff = "2000-01-02T00:00:00+08:00"
    N = 900
    msgs = [(f"old-{i:05d}", "ns", "t", "inbox", "a", "b", "x", None, old, old)
            for i in range(N)]
    arc.db.executemany(
        "INSERT INTO messages (msg_id, ns, topic, direction, from_id, to_id,"
        " body, reply_to, ts, received_at) VALUES (?,?,?,?,?,?,?,?,?,?)", msgs)
    arc.db.executemany(
        "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
        [(old, "receive", "ns", "{}") for _ in range(N)])
    arc.db.executemany(
        "INSERT INTO group_messages (msg_id, ns, room, from_id, from_ns, body,"
        " reply_to, mentions, mention_all, ts, received_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        [(f"gold-{i:05d}", "ns", "default", "a", None, "x", None, "[]", 0,
          old, old) for i in range(N)])
    arc.db.commit()

    order = []
    real_commit = arc._commit

    def tracked_commit():
        order.append("commit")
        real_commit()

    arc._commit = tracked_commit
    real_time = time
    cond = threading.Condition()
    stop = threading.Event()
    adds = [0]
    errs = []

    class FakeTime:
        def sleep(self, s):
            if s == 0:
                order.append("yield")
                with cond:
                    if adds[0] < 400 and not stop.is_set():
                        target = adds[0] + 1
                        cond.wait_for(lambda: adds[0] >= target or stop.is_set(), timeout=2.0)
            else:
                real_time.sleep(s)

        def __getattr__(self, k):
            return getattr(real_time, k)

    wa.time = FakeTime()

    def writer():
        try:
            for i in range(400):
                if stop.is_set():
                    break
                arc.add_message(
                    {"id": f"new-{i:05d}", "from": "a", "to": "b",
                     "body": "y", "ts": "t"},
                    ns="ns", topic="t", direction="inbox")
                with cond:
                    order.append("add")
                    adds[0] += 1
                    cond.notify_all()
        except Exception as exc:  # noqa: BLE001
            errs.append(repr(exc))

    th = threading.Thread(target=writer, daemon=True)
    th.start()
    with cond:
        cond.wait_for(lambda: adds[0] >= 1, timeout=5.0)
    expect(adds[0] >= 1, "并发 writer 未启动")
    m, e, g = arc.prune(cutoff, batch_size=60)
    stop.set()
    with cond:
        cond.notify_all()
    th.join(timeout=8)
    wa.time = real_time
    expect(not errs, f"并发 writer 异常：{errs[:2]}")
    expect((m, e, g) == (N, N, N),
           f"prune 返回计数不符：{(m, e, g)} != {(N, N, N)}")
    commits = [i for i, v in enumerate(order) if v == "commit"]
    expect(len(commits) >= 3, f"prune 未按批多次提交：commits={len(commits)}")
    between = order[commits[0] + 1:commits[-1]]
    expect("add" in between,
           f"prune 期间 add_message 未取得写锁（批间未释放 _lock？order 前段={order[:20]}）")
    n_new = arc.db.execute(
        "SELECT COUNT(*) FROM messages WHERE msg_id LIKE 'new-%'").fetchone()[0]
    expect(n_new == adds[0], f"新消息行数 {n_new} != writer 成功数 {adds[0]}")
    arc.close()
    expect(arc.prune(cutoff, batch_size=60) == (0, 0, 0),
           "close() 后 prune 未安全退出（应返回 (0,0,0)）")
finally:
    try:
        arc.close()
    except Exception:
        pass
    shutil.rmtree(tmp_root, ignore_errors=True)


# 行预算统一由 b27_line_budget.py 守 code/+tests/ ≤ 800L（本格不再设 680/700/650 局部小帽）。
for rel in ("code/webui_archive.py", "code/webui_http.py", "code/webui_api.py",
            "code/webui/js/pages/dashboard.js", "code/webui/js/pages/dashboard_charts.js"):
    expect((repo_root / rel).is_file(), f"缺拆顶目标文件：{rel}")
for rel in ("tests/probes/b43_webui_redesign_probe.cjs",
            "tests/matrix/cases/ops/b59_archive_version.py",
            "tests/matrix/cases/webui/part3.py", "tests/matrix/cases/webui/part3b.py"):
    expect((repo_root / rel).is_file(), f"缺拆顶测试文件：{rel}")
for rel in ("code/hooks/antigravity/plugin/lib/cloud_sse.mjs",
            "code/hooks/zcode/plugin/lib/cloud_sse.js",
            "code/hooks/gemini/plugin/lib/cloud.mjs"):
    expect((repo_root / rel).is_file(), f"缺插件主模块：{rel}")

# ────────────────────────────── V-4-1 前端静态锚
_js = code_dir / "webui" / "js"
api_js = (_js / "api.js").read_text(encoding="utf-8")
dash_js = (_js / "pages" / "dashboard.js").read_text(encoding="utf-8")
charts_js = (_js / "pages" / "dashboard_charts.js").read_text(encoding="utf-8")
sse_js = (_js / "sse.js").read_text(encoding="utf-8")
stream_js = (_js / "pages" / "space_stream.js").read_text(encoding="utf-8")
for tok in ("online_ai", "total_ai", "pending_open"):
    expect(tok not in api_js, f"api.js 仍残留死字段 {tok}")
expect("raw.ok !== undefined" in api_js, "api.js getHealth 丢失 raw.ok !== undefined（{ok:false} 语义）")
expect("resp.status === 401" in api_js and "mqtt-admin-unauthorized" in api_js,
       "api.js 401 抛出/广播路径缺失")
expect("lastIndexOf('/')" in dash_js, "dashboard.js by_seat 未改 lastIndexOf('/')")
expect("./dashboard_charts.js" in dash_js, "dashboard.js 未从 dashboard_charts.js 导入")
expect("getOverview" in sse_js and "status === 401" in sse_js,
       "sse.js 缺 401 探活（getOverview/401）")
expect("new EventSource" in sse_js and "new EventSource" not in stream_js,
       "EventSource 单连接锚被破坏（sse.js 唯一/space_stream.js 禁 new EventSource）")
banned = ("人裁", "改判 §", "A-6", "（D5）", "rebuild.sh", "边车",
          "同纪律", "同语义", "Coming Soon")
inj = re.compile(r"\b(innerHTML|outerHTML|insertAdjacentHTML)\b")
for name, txt in (("api.js", api_js), ("dashboard.js", dash_js),
                  ("dashboard_charts.js", charts_js), ("sse.js", sse_js)):
    for b in banned:
        expect(b not in txt, f"{name} 含 b28 禁词：{b}")
    expect(inj.search(txt) is None, f"{name} 含注入原语 innerHTML/outerHTML/insertAdjacentHTML")

# ────────────────────────────── V-5-1 bundle-check references 篡改红锚
import confsel_bundle as cb
try:
    chk_src = inspect.getsource(cb.bundle_check)
except (OSError, TypeError):
    chk_src = ""
if ".glob(" not in chk_src and "references/*.md" not in chk_src:
    print("[b60-guards] T3 未合流（bundle_check 仍只核 references/README.md）：跳过 references 篡改红锚")
else:
    fx = Path(tempfile.mkdtemp(prefix="b60-bundle-"))
    try:
        repo = fx / "repo"
        shutil.copytree(code_dir, repo / "code",
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        shutil.copytree(repo_root / "references", repo / "references")
        shutil.copyfile(repo_root / "SKILL.md", repo / "SKILL.md")
        for _rel in set(cb.BUNDLE_MANIFEST.values()):
            _dst_repo = repo / _rel
            if not _dst_repo.exists():
                _dst_repo.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(repo_root / _rel, _dst_repo)
        proj = fx / ".agents" / "skills" / "mqtt-agent"
        for key, rel in cb.BUNDLE_MANIFEST.items():
            dst = proj / "scripts" / key
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(repo / rel, dst)
        (proj / "references").mkdir(parents=True, exist_ok=True)
        for md in sorted((repo_root / "references").glob("*.md")):
            shutil.copyfile(md, proj / "references" / md.name)
        shutil.copyfile(repo_root / "SKILL.md", proj / "SKILL.md")

        def _run_check():
            buf = []
            with redirect_stdout(_StdBuf(buf)), redirect_stderr(_StdBuf(buf)):
                rc = cb.bundle_check(strict=False, here=repo)
            return rc, "".join(buf)

        class _StdBuf:
            def __init__(self, buf):
                self.buf = buf

            def write(self, s):
                self.buf.append(s)

            def flush(self):
                pass

        rc0, out0 = _run_check()
        expect(rc0 == 0, f"bundle-check 夹具基线非 0：rc={rc0}\n{out0[-800:]}")
        for ref_name in ("README.md", "remote-mcp.md", "astrbot-hook.md"):
            expect((repo / "references" / ref_name).is_file(),
                   f"references/{ref_name} 缺失")
        tgt = repo / "references" / "remote-mcp.md"
        tgt.write_text(tgt.read_text(encoding="utf-8") + "\n<!-- tamper -->\n",
                       encoding="utf-8")
        rc1, out1 = _run_check()
        expect(rc1 != 0,
               f"篡改 references/remote-mcp.md 后 bundle-check 仍 rc0（references 漏检）：\n{out1[-800:]}")
    finally:
        shutil.rmtree(fx, ignore_errors=True)

print("B60_GUARDS_OK")
'''


def _run_probe(env: Env, code_dir: Path,
               repo_root: Path | None = None) -> subprocess.CompletedProcess:
    p = env.tmp / f"b60-guards-probe-{uuid.uuid4().hex[:6]}.py"
    p.write_text(_PROBE, encoding="utf-8")
    return subprocess.run(
        [env.python, str(p), str(code_dir), str(repo_root or REPO_ROOT)],
        capture_output=True, text=True,
        encoding="utf-8", errors="replace", cwd=str(HERE),
        env=env.subenv, timeout=180)


_SSE_NODE = r'''
import { pathToFileURL } from 'node:url';
globalThis.window = {
  location: { pathname: '/', reload() {} },
  dispatchEvent() {},
};
class FakeES {
  constructor(url) { this.url = url; this.listeners = {}; this.closed = false; }
  addEventListener(n, fn) { this.listeners[n] = fn; }
  close() { this.closed = true; }
}
globalThis.EventSource = FakeES;
let fetches = 0;
globalThis.fetch = async () => {
  fetches += 1;
  return { ok: false, status: 401, text: async () => '{"error":"unauthorized"}' };
};
const { SseClient } = await import(pathToFileURL(process.argv[2]).href);
const states = [];
const c = new SseClient({ status: (s) => states.push(s) });
c.start();
const es = c.source;
es.onopen();
if (c.state !== 'connected') throw new Error(`onopen 后状态应 connected：${c.state}`);
es.onerror();
if (c.state !== 'disconnected') throw new Error(`onerror 后状态应 disconnected：${c.state}`);
await new Promise((r) => setTimeout(r, 80));
if (!es.closed) throw new Error('401 探活后未关闭 EventSource（无限重连空转）');
if (fetches !== 1) throw new Error(`401 探活应恰 1 次 fetch，实得 ${fetches}`);
const uniq = new Set(states);
if ([...uniq].some((s) => !['connecting', 'connected', 'disconnected'].includes(s))) {
  throw new Error(`出现非法状态值：${[...uniq]}`);
}
// resync 行为保持（b59 契约）
const got = [];
const c2 = new SseClient({ resync: (d) => got.push(d) });
c2.start();
c2.source.listeners.resync({ data: JSON.stringify({ epoch: 'e', evicted_floor: 2 }) });
if (got.length !== 1 || got[0].evicted_floor !== 2) throw new Error('resync handler 失效');
console.log('B60_SSE_OK');
'''


def case_b60_tls_and_guards(env: Env) -> None:
    base = _run_probe(env, APP_DIR)
    out = (base.stdout or "") + (base.stderr or "")
    expect(base.returncode == 0 and "B60_GUARDS_OK" in out,
           f"b60-tls-and-guards 基线失败：rc={base.returncode}\n{out[-2500:]}")

    node = shutil.which("node")
    expect(node, "b60-tls-and-guards 需 Node >= 22（sse.js 401 行为实测）")
    js = env.tmp / f"b60-sse-{uuid.uuid4().hex[:6]}.mjs"
    js.write_text(_SSE_NODE, encoding="utf-8")
    nr = subprocess.run([node, str(js), str(ASSETS_DIR / "js" / "sse.js")],
                        capture_output=True, text=True, encoding="utf-8",
                        errors="replace", cwd=str(HERE), env=env.subenv,
                        timeout=60)
    nout = (nr.stdout or "") + (nr.stderr or "")
    expect(nr.returncode == 0 and "B60_SSE_OK" in nout,
           f"sse.js 401 行为实测失败：rc={nr.returncode}\n{nout[-1200:]}")

    if not skip_mutations():
        # M1：删 idx_events_at 索引 → 索引断言必红
        mut = env.tmp / f"b60-mut-idx-{uuid.uuid4().hex[:4]}"
        if mut.exists():
            shutil.rmtree(mut)
        shutil.copytree(APP_DIR, mut, ignore=shutil.ignore_patterns("__pycache__"))
        tgt = mut / "webui_archive_migrate.py"
        src = tgt.read_text(encoding="utf-8")
        old = '"CREATE INDEX IF NOT EXISTS idx_events_at ON events(at)"'
        expect(old in src, "b60 变异锚缺失：idx_events_at 行")
        tgt.write_text(src.replace(old, '"CREATE INDEX IF NOT EXISTS idx_events_at_x ON events(at)"', 1),
                       encoding="utf-8")
        r = _run_probe(env, mut)
        rout = (r.stdout or "") + (r.stderr or "")
        expect(r.returncode != 0 and "B60_GUARDS_OK" not in rout,
               f"索引删除变异未翻红：rc={r.returncode} {rout[-600:]}")

        # M2：批处理退化为单批（if True: break）→ 计数断言必红
        mut2 = env.tmp / f"b60-mut-batch-{uuid.uuid4().hex[:4]}"
        if mut2.exists():
            shutil.rmtree(mut2)
        shutil.copytree(APP_DIR, mut2, ignore=shutil.ignore_patterns("__pycache__"))
        tgt2 = mut2 / "webui_archive.py"
        src2 = tgt2.read_text(encoding="utf-8")
        old2 = "            if n < batch_size:\n                break"
        expect(old2 in src2, "b60 变异锚缺失：批处理 break 行")
        tgt2.write_text(src2.replace(old2, "            if True:\n                break", 1),
                        encoding="utf-8")
        r2 = _run_probe(env, mut2)
        rout2 = (r2.stdout or "") + (r2.stderr or "")
        expect(r2.returncode != 0 and "B60_GUARDS_OK" not in rout2,
               f"批处理退化变异未翻红：rc={r2.returncode} {rout2[-600:]}")

        # M3：dashboard.js 切分回退 indexOf → V-4-1 静态断言必红
        mut3 = env.tmp / f"b60-mut-dash-{uuid.uuid4().hex[:4]}"
        if mut3.exists():
            shutil.rmtree(mut3)
        shutil.copytree(APP_DIR, mut3, ignore=shutil.ignore_patterns("__pycache__"))
        tgt3 = mut3 / "webui" / "js" / "pages" / "dashboard.js"
        src3 = tgt3.read_text(encoding="utf-8")
        expect("lastIndexOf('/')" in src3, "b60 变异锚缺失：dashboard lastIndexOf")
        tgt3.write_text(src3.replace("lastIndexOf('/')", "indexOf('/')", 1),
                        encoding="utf-8")
        r3 = _run_probe(env, mut3)
        rout3 = (r3.stdout or "") + (r3.stderr or "")
        expect(r3.returncode != 0 and "B60_GUARDS_OK" not in rout3,
               f"dashboard 切分回退变异未翻红：rc={r3.returncode} {rout3[-600:]}")
    print("[b60-tls-and-guards] prune 并发控锁/索引 + 前端 R-4 + "
          "references 篡改红锚 全绿")


run = case_b60_tls_and_guards


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B60_PORT", "18962")), sys.executable)
    try:
        case_b60_tls_and_guards(_env)
        print("[b60-tls-and-guards] PASS")
    finally:
        _env.cleanup()
