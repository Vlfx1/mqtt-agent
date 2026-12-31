"""b68-v23-name-id-and-card：批68 v2.3.0 核心契约验收格（fast；无门控源码变异锚文件）。

覆盖 req v2 `V-1-1..V-5-4` 后端/迁移/HTTP/MCP/Wake/Card/`rebuild.sh` 判据：
  · v2→v3 清洗迁移（`uv=3`/`.pre-v3.bak`/DROP `mcp_ack_tokens`/不覆 `.pre-v2.bak`/含 `.` 与大写存量豁免/`local` 归一）；
    注入异常原子回滚 `uv=2` 且可重试、重开幂等不改 `created_at`；
  · `webui_name_map` 正则/规范化/保留名/防撞既有 id；`POST /api/spaces|seats` 新建与 `POST /api/spaces|seats/rename`
    body 不可变 id 改名：Admin token fail-closed（`auth_enabled=False` 也不放行）+ 中心 CSRF 门、409 并发双写仅一成、
    `edit_seat` 同名事务判重；映射表 `name` 唯一真源抗 retained 旧卡倒灌；
  · MCP 4 工具中文/大小写 `name` 寻址（`name_ci` 入口不敏感、出口规范名）、旧名 `not_found`+自愈 hint、出口全量翻译无
    `sp_/ag_` 泄漏、`peers[i].name` 回传 `bus_send.to` 送达、三态真值表定点全绿、`seats` 9 键与 `broadcast` 优先级、
    `bus_doctor` 保留 `liveness` 带 `space_id/seat_id` 且 `_seat_liveness` 判 PASS、群 `@新名` 唤醒/离线提及与 `@all_` 护栏；
  · 真 `WakeHub` + `_serve_stream` 原始字节 `renamed` 帧（无 `id:`/`event_id`/`kind`、不推游标/不耗 `_seq`/不断流不 `lease_lost`）、
    `message` 帧路由键不可变且附最新名；断流重连窗口改名后凭不可变 id 建租同步新名四元组；
  · `rebuild.sh` 真 bash 沙箱（stub docker + 真 SQLite `.backup` + 真 HTTP health）：跨 `uv` 自动回滚整组还库、跨 `uv`
    手动 `--rollback` 整组还库、同 `uv` 回滚不动库防丢数据；
  · 4 组独立子进程红锚（先证干净副本基线绿、再证注入逻辑变异精确红），另跑 `b68_webui_card_and_rename.test.mjs`。
"""
from __future__ import annotations

import io
import json
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace, MethodType

from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR, REPO_ROOT, TESTS_DIR

INST = "inst-b68mcase1"
SIX_KEYS = ("endpoints", "version", "mqtt_agent_version", "capabilities", "worktree", "agent_id")
SEAT_9 = {"name", "space", "description", "kind", "state", "heartbeat_age_s", "broadcast", "id", "space_id"}
PROTECTED = ("AGENTS.md", "deploy/updater.py", "deploy/host/update.sh", "code/webui/css/group.css")


def _now_iso(age_s=0):
    return (datetime.now(timezone.utc).astimezone() - timedelta(seconds=age_s)).isoformat(timespec="seconds")


def _tables(con) -> set:
    return {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}


def _mk_dirty_v2_db(db: Path):
    from webui_archive_migrate import CORE_V2_DDL, MCP_V2_DDL, WAKE_OFFLINE_TABLE_DDL
    con = sqlite3.connect(str(db))
    for ddl in CORE_V2_DDL.values():
        con.execute(ddl)
    con.execute(WAKE_OFFLINE_TABLE_DDL)
    for ddl in MCP_V2_DDL.values():
        con.execute(ddl)
    con.execute("CREATE TABLE IF NOT EXISTS mcp_ack_tokens (token_hash TEXT PRIMARY KEY, ns TEXT, seat_id TEXT)")
    con.execute("INSERT INTO mcp_ack_tokens VALUES ('tok-keep', 'DailyWork', 'ds-v4.1flash')")
    ts = _now_iso(3600)
    rows = [("DailyWork", "ds-v4.1flash", "local"), ("DailyWork", "glm-5.3flash", "local"),
            ("OralExam", "OralExam", INST), ("nsempty", "", "local"),
            ("n1", "None", "local"), ("n1", "x,y", "local"), ("", "s2", "local")]
    for ns_v, sid_v, iid in rows:
        con.execute("INSERT INTO seats (ns, seat_id, kind, payload, updated_at, instance_id) VALUES (?,?,?,?,?,?)",
                    (ns_v, sid_v, "card", '{"name":"历史卡名勿取"}', ts, iid))
    con.execute("INSERT INTO seats (ns, seat_id, kind, payload, updated_at, instance_id) VALUES (?,?,?,?,?,?)",
                ("ns2", "同名校验", "card", "{}", ts, INST))
    con.execute("INSERT INTO messages (msg_id, ns, topic, direction, from_id, to_id, body, ts, received_at, origin_instance) VALUES ('m-leg-1','DailyWork','t','inbox','ds-v4.1flash','peer','旧历史','" + ts + "','" + ts + "','" + INST + "')")
    con.execute("INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)", (ts, "ev", None, "{}"))
    con.execute("INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)", (ts, "ev", "", "{}"))
    con.execute("PRAGMA user_version = 2")
    con.commit()
    con.close()



def _leg_guards_and_conformance(env: Env) -> None:
    import ast as _ast
    import hashlib as _hashlib
    fixed_sha_map = {
        "AGENTS.md": "a7fee0a2006152f37438ac13c21089c5e90165e66065a5da343c57e6a4df9bda",
        "deploy/updater.py": "deeec106de267b3cf2f29bae6691e23d31e7f6a6ac512dd2f72552d1f5588bae",
        "deploy/host/update.sh": "fca92332100ed2910a8f62f5f17b0c5336d1689260b7657ca758a8008f0a085d",
        "code/webui/css/group.css": "ee990a985dd5cd658a95636af5c4701bb25394de2cee97a7cdeb2d848a90c3bf",
        "tests/conformance/v2/addressing_and_federation.json": "5e549f71af6b0b4f2509791686feef183eb6d5d00941ee937bbbc7a79add61c8",
        "tests/conformance/v2/mcp_and_errors.json": "69601b5afbbf107aa94cc88b24004c7742ba4a7fd1ba991b988e423fe39366f7",
    }
    expect(set(fixed_sha_map) == set(PROTECTED) | {"tests/conformance/v2/addressing_and_federation.json",
           "tests/conformance/v2/mcp_and_errors.json"}, "固定 SHA 保护/冻结清单漂移")
    for rel, want_sha in fixed_sha_map.items():
        got_sha = _hashlib.sha256((REPO_ROOT / rel).read_bytes()).hexdigest()
        expect(got_sha == want_sha, f"保护/冻结文件相对固定基线 0c75fbd SHA-256 不符：{rel}")
    self_lines = (TESTS_DIR / "matrix/cases/core/b68_v23_name_id_and_card.py").read_bytes().splitlines()
    expect(len(self_lines) <= 800, f"b68 自身超 800L：{len(self_lines)}")
    wmt_lines = len((APP_DIR / "webui_mcp_tools.py").read_bytes().splitlines())
    expect(wmt_lines <= 750, f"webui_mcp_tools.py 超 750L：{wmt_lines}")
    from matrix.cases.core.b27_line_budget import EXEMPT
    expect(len(EXEMPT) == 3, f"EXEMPT 非 3：{EXEMPT}")
    for p in (REPO_ROOT / "tests").rglob("*"):
        if p.is_file() and p.suffix in (".py", ".mjs", ".cjs", ".js", ".css", ".html", ".ps1"):
            rel = p.relative_to(REPO_ROOT).as_posix()
            if rel in EXEMPT:
                continue
            expect(len(p.read_bytes().splitlines()) <= 800, f"测试侧文件超 800L：{rel}")
    import confsel_bundle as cb
    vals = set(cb.BUNDLE_MANIFEST.values())
    df_txt = (REPO_ROOT / "deploy/Dockerfile").read_text(encoding="utf-8")
    for mod in ("webui_name_map.py", "webui_archive_migrate_v3.py", "webui_wake_renamed.py", "agentc_wake_status.py"):
        expect(f"code/{mod}" in vals and f"code/{mod}" in df_txt, f"新后端模块未双向登记：{mod}")
    # 14 码与 21 参和 v2_addressing 0 改动
    sys.path.insert(0, str(APP_DIR)) if str(APP_DIR) not in sys.path else None
    import v2_contract as vc
    import v2_addressing as va
    vc.validate_strict_mcp_schema(vc.V2_MCP_TOOLS)
    expect(len(vc.V2_MCP_TOOLS) == 4 and sum(len(t["inputSchema"]["properties"]) for t in vc.V2_MCP_TOOLS) == 21,
           "MCP 工具/参数非 4/21")
    expect(len(vc.V2_ERROR_CATALOG) == 14, "14 错误码目录被改动")
    expect(va.NS_SEG_RE.pattern == r"^[a-z0-9][a-z0-9._-]{0,62}$", "v2_addressing NS_SEG_RE 被放宽")
    # wake_v2_vectors：精确 12 组、g12 0 改、node verify 全绿（含 renamed 红锚与 lease 四元组）
    w = json.loads((TESTS_DIR / "conformance/v2/wake_v2_vectors.json").read_text(encoding="utf-8"))
    expect(len(w["groups"]) == 12 and "lease_seat_item" in [c["op"] for c in w["groups"][0]["cases"]], "向量组数非 12 或缺四元组")
    g12_item = w["groups"][11]
    g12_canon = json.dumps(g12_item, ensure_ascii=False, sort_keys=True,
                           separators=(",", ":")).encode("utf-8")
    expect(g12_item.get("group_id") == "multi_seat_config_and_security"
           and _hashlib.sha256(g12_canon).hexdigest()
           == "51cbb3aba39519aff103c20cf65cc651bf9849b1aba4f37a6e469d14459ba23b",
           "g12 配置向量规范化 JSON 固定 SHA-256 不符（相对基线 0c75fbd 应 0 破）")
    cores = [APP_DIR / h for h in ("hooks/zcode/plugin/lib/wake_core.mjs", "hooks/antigravity/plugin/lib/wake_core.mjs",
                                   "hooks/gemini/plugin/lib/wake_core.mjs")]
    hashes = []
    for c in cores:
        import hashlib
        raw = c.read_bytes().decode("utf-8").replace("\r\n", "\n").replace("\r", "\n")
        hashes.append(hashlib.sha256(raw.encode("utf-8")).hexdigest())
    expect(len(set(hashes)) == 1, f"三端 wake_core.mjs LF-SHA256 不一致：{hashes}")
    node = shutil.which("node")
    expect(node, "未找到 node 运行 wake_v2_verify.mjs")
    r = subprocess.run([node, "--test", str(TESTS_DIR / "conformance/v2/wake_v2_verify.mjs")],
                       cwd=str(REPO_ROOT), capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=90)
    expect(r.returncode == 0, f"wake_v2_verify.mjs 失败：{(r.stdout + r.stderr)[-900:]}")
    # 中心 CSRF AST 守门（改名端点不得散落 _csrf_ok 或入豁免）
    csrf_hits = {}
    for py in APP_DIR.glob("webui_*.py"):
        cnt = sum(1 for n in _ast.walk(_ast.parse(py.read_text(encoding="utf-8")))
                  if isinstance(n, _ast.Call) and (getattr(n.func, "attr", None) or getattr(n.func, "id", None)) == "_csrf_ok")
        if cnt:
            csrf_hits[py.name] = cnt
    expect(csrf_hits == {"webui_http.py": 1}, f"_csrf_ok 散落调用异常：{csrf_hits}")
    expect("rename" not in " ".join(vc.V2_CSRF_EXEMPT_PREFIXES), "rename 端点被放进 CSRF 豁免表")


def _leg_migration_v3(env: Env) -> None:
    from webui_archive import Archive
    import webui_archive as wa
    import webui_archive_migrate_v3 as mv3
    import webui_name_map as nm
    d = Path(tempfile.mkdtemp(prefix="b68-mig-", dir=str(env.tmp)))
    db = d / "archive.db"
    _mk_dirty_v2_db(db)
    sentinel = b"SENTINEL-PRE-V2-BAK-DO-NOT-OVERWRITE"
    v2bak = db.with_name(db.name + ".pre-v2.bak")
    v2bak.write_bytes(sentinel)
    expect(nm.NAME_RE.fullmatch("中文-席_1") and not nm.NAME_RE.fullmatch("a.b"), "NAME_RE 真值异常")
    expect(nm.normalize_name_ci("RevSSH") == "revssh", "name_ci 未 casefold")
    with tempfile.TemporaryDirectory() as td2:
        v1p = Path(td2) / "uv1.db"
        _mk_dirty_v2_db(v1p)
        cc = sqlite3.connect(str(v1p))
        cc.execute("PRAGMA user_version=1"); cc.commit(); cc.close()
        raised_uv1 = False
        try:
            mv3.create_pre_v3_snapshot(v1p)
        except RuntimeError:
            raised_uv1 = True
        expect(raised_uv1, "create_pre_v3_snapshot 接受了 uv=1 库（未抛 RuntimeError）")
    # 注入 v3 步骤后异常 → 原子回滚 uv=2、mcp_ack_tokens 保留、无半表；还原后成功
    real_fn = mv3.migrate_archive_v3
    boom_hits = []

    def _boom(conn, **kw):
        boom_hits.append(1)
        real_fn(conn, **kw)
        raise RuntimeError("b68 inject v3 fail")

    patches = []
    if hasattr(wa, "migrate_archive_v3"):
        patches.append(mock_patch(wa, "migrate_archive_v3", _boom))
    patches.append(mock_patch(mv3, "migrate_archive_v3", _boom))
    for p in patches:
        p.__enter__()
    try:
        raised_msg = ""
        try:
            Archive(db, instance_id=INST)
        except RuntimeError as exc:
            raised_msg = str(exc)
        expect(boom_hits and raised_msg == "b68 inject v3 fail",
               f"注入失败未确由 _boom 触发（疑似更早异常假绿）：hits={len(boom_hits)} msg={raised_msg!r}")
    finally:
        for p in patches:
            p.__exit__(None, None, None)
    chk = sqlite3.connect(str(db))
    expect(int(chk.execute("PRAGMA user_version").fetchone()[0]) == 2, "回滚后 user_version 非 2")
    expect("spaces" not in _tables(chk) and "agents" not in _tables(chk), "回滚后残留半建 spaces/agents 表")
    expect("mcp_ack_tokens" in _tables(chk), "回滚后 mcp_ack_tokens 未恢复")
    chk.close()
    expect(v2bak.read_bytes() == sentinel, ".pre-v2.bak 被覆写")

    a = Archive(db, instance_id=INST)
    try:
        expect(int(a.db.execute("PRAGMA user_version").fetchone()[0]) == 3, "迁移后 uv 非 3")
        expect(a.db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "integrity_check 非 ok")
        tabs = _tables(a.db)
        expect({"spaces", "agents"} <= tabs and "mcp_ack_tokens" not in tabs, f"v3 表清单错：{sorted(tabs)}")
        pre3 = Path(str(db) + ".pre-v3.bak")
        expect(pre3.is_file(), "缺 .pre-v3.bak 快照")
        snap_c = sqlite3.connect(str(pre3))
        expect(int(snap_c.execute("PRAGMA user_version").fetchone()[0]) == 2, ".pre-v3.bak uv 非 2")
        snap_c.close()
        expect(v2bak.read_bytes() == sentinel, "迁移后 .pre-v2.bak 被改动")
        # 含 '.' 与大写存量 name==id 豁免；脏行过滤；local 归一
        r = a.db.execute("SELECT name FROM agents WHERE space_id='DailyWork' AND seat_id='ds-v4.1flash'").fetchone()
        expect(r == ("ds-v4.1flash",), f"含 '.' 存量初始 name!=id 或被卡名覆盖：{r}")
        all_sids = [x[0] for x in a.db.execute("SELECT seat_id FROM agents").fetchall()]
        expect(all(s and s != "None" and "," not in s for s in all_sids), f"脏 seat_id 未滤净：{all_sids}")
        all_ns = [x[0] for x in a.db.execute("SELECT space_id FROM spaces").fetchall()]
        expect(all(n and n != "None" for n in all_ns), f"脏 space_id 未滤净：{all_ns}")
        insts = {x[0] for x in a.db.execute("SELECT DISTINCT instance_id FROM agents").fetchall()}
        expect("local" not in insts and INST in insts, f"local 实例未归一为属主实例：{insts}")
        ts0 = a.db.execute("SELECT created_at, updated_at FROM agents WHERE seat_id='ds-v4.1flash'").fetchone()
    finally:
        a.close()
    a2 = Archive(db, instance_id=INST)
    try:
        ts1 = a2.db.execute("SELECT created_at, updated_at FROM agents WHERE seat_id='ds-v4.1flash'").fetchone()
        expect(ts0 == ts1, "重开幂等被刷新 created_at/updated_at")
    finally:
        a2.close()


import contextlib as _ctxlib


@_ctxlib.contextmanager
def mock_patch(obj, name, fn):
    import unittest.mock as _m
    with _m.patch.object(obj, name, side_effect=fn):
        yield
_RB_DOCKER = r'''
import json, os, sqlite3, sys
from pathlib import Path
st_p = Path(os.environ["B68_RB_STATE"])
st = json.loads(st_p.read_text(encoding="utf-8"))
a = sys.argv[1:]
def save():
    t = st_p.with_suffix(".tmp"); t.write_text(json.dumps(st), encoding="utf-8"); os.replace(t, st_p)
def dotenv_tag():
    for ln in Path(st["env_file"]).read_text(encoding="utf-8").splitlines():
        if ln.startswith("IMAGE_TAG="): return ln.split("=", 1)[1].strip()
    return st["tag"]
def orig_tag(tag):
    return st.get("rollback_orig", {}).get(tag, tag)
if a[:2] == ["compose", "version"]:
    print("v2.stub"); sys.exit(0)
if a[:2] == ["compose", "stop"]:
    st["running"] = False; save(); sys.exit(0)
if a[:2] == ["compose", "up"]:
    tag = os.environ.get("IMAGE_TAG") or dotenv_tag()
    st["tag"], st["running"] = tag, True
    st["version_override"] = st.get("wrong_ver_for") if tag == st.get("fail_health_for") else None
    st.setdefault("events", []).append({"op": "up", "tag": tag})
    done = st.setdefault("sim_done", [])
    if tag in st.get("sim_migrate_tags", []) and tag not in done:
        wdir = Path(st["web_data_win"])
        con = sqlite3.connect(str(wdir / "archive.db"))
        cur_uv = int(con.execute("PRAGMA user_version").fetchone()[0])
        cap = st["schema_caps"].get(tag, 3)
        if cur_uv < cap: con.execute(f"PRAGMA user_version = {cap}")
        con.execute("INSERT OR REPLACE INTO m VALUES ('mark', 'POST_UPGRADE')")
        con.commit(); con.close()
        pc = sqlite3.connect(str(wdir / "humanuser" / "public.db"))
        pc.execute("INSERT OR REPLACE INTO pool_items VALUES ('p1', 'POOL_POST_UPGRADE')")
        pc.commit(); pc.close()
        done.append(tag)
    save(); print("up ok"); sys.exit(0)
if a and a[0] == "ps":
    if any("-aq" in x or str(x).startswith("-aq") for x in a):
        print("cid-broker" if any("service=broker" in x for x in a) else "cid-webui")
    else:
        print("broker mqtt-agent:" + st["tag"] + " Up"); print("webui mqtt-agent:" + st["tag"] + " Up")
    sys.exit(0)
if a and (a[0] == "inspect" or a[:2] == ["image", "inspect"]):
    fmt = a[a.index("--format") + 1] if "--format" in a else ""
    ref = a[2] if a[0] == "image" and len(a) > 2 else (a[1] if len(a) > 1 else "")
    rtag = ref.split(":", 1)[1] if ":" in ref else st["tag"]
    if "RepoTags" in fmt:
        print("mqtt-agent:" + rtag); ot = orig_tag(rtag)
        if ot != rtag: print("mqtt-agent:" + ot)
    elif "schema" in fmt.lower():
        print(st["schema_caps"].get(orig_tag(rtag), 3))
    elif "org.opencontainers.image.version" in fmt:
        print(orig_tag(rtag))
    elif ".Config.Image" in fmt:
        print("mqtt-agent:" + st["tag"])
    else:
        print("{}")
    sys.exit(0)
if a and a[0] == "images":
    tag = a[1].split(":", 1)[1] if ":" in a[1] else a[1]
    if tag in st["known_images"]: print(tag)
    sys.exit(0)
if a and a[0] == "tag":
    s_t, d_t = a[1].split(":", 1)[1], a[2].split(":", 1)[1]
    st.setdefault("rollback_orig", {})[d_t] = s_t
    if d_t not in st["known_images"]: st["known_images"].append(d_t)
    save(); sys.exit(0)
if a and a[0] == "build":
    t = a[a.index("-t") + 1].split(":", 1)[1] if "-t" in a else ""
    if t and t not in st["known_images"]: st["known_images"].append(t)
    save(); print("built"); sys.exit(0)
if a and a[0] == "run":
    img = next((x.split(":", 1)[1] for x in a if str(x).startswith("mqtt-agent:")), st["tag"])
    cap = st["schema_caps"].get(orig_tag(img), 3)
    st.setdefault("run_queries", []).append({"img": img, "cap": cap})
    save(); print(str(cap)); sys.exit(0)
sys.exit(0)
'''


def _msys(p: Path) -> str:
    s = p.resolve().as_posix()
    return "/" + s[0].lower() + s[2:] if len(s) >= 3 and s[1] == ":" else s


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _db_state(path: Path):
    con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        uv = int(con.execute("PRAGMA user_version").fetchone()[0])
        mark = con.execute("SELECT v FROM m WHERE k='mark'").fetchone()
        return uv, (mark[0] if mark else None)
    finally:
        con.close()


def _pool_mark(path: Path) -> str:
    con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        return con.execute("SELECT val FROM pool_items WHERE id='p1'").fetchone()[0]
    finally:
        con.close()


def _leg_rebuild_uv_rollback(env: Env) -> None:
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from matrix.support_b19 import _b19_sh, _enriched_path
    bash = _b19_sh()
    expect(bash, "缺 bash 无法沙箱实跑 rebuild.sh")
    base_root = Path(tempfile.mkdtemp(prefix="b68-rb-", dir=str(env.tmp)))
    tsrc = base_root / "_tmpl_src"
    (tsrc / "deploy").mkdir(parents=True)
    (tsrc / "deploy/rebuild.sh").write_bytes((REPO_ROOT / "deploy/rebuild.sh").read_bytes().replace(b"\r\n", b"\n"))
    (tsrc / "deploy/Dockerfile").write_bytes(b"FROM scratch\n")
    (tsrc / ".gitignore").write_bytes(b".env\n.build-info\n")
    (tsrc / "README.md").write_bytes(b"v2.2.0\n")
    e_git = dict(os.environ, GIT_CONFIG_NOSYSTEM="1", GIT_OPTIONAL_LOCKS="0", GIT_AUTHOR_NAME="B68",
                 GIT_AUTHOR_EMAIL="b68@test.invalid", GIT_COMMITTER_NAME="B68", GIT_COMMITTER_EMAIL="b68@test.invalid",
                 GIT_TERMINAL_PROMPT="0")

    def g(cwd, *args):
        r = subprocess.run(["git", *args], cwd=str(cwd), env=e_git, capture_output=True, text=True, timeout=30)
        expect(r.returncode == 0, f"git {args} 失败：{r.stderr}")
        return r.stdout.strip()

    g(tsrc, "init", "-q", "-b", "main")
    g(tsrc, "config", "user.name", "B68")
    g(tsrc, "config", "user.email", "b68@test.invalid")
    g(tsrc, "config", "commit.gpgsign", "false")
    g(tsrc, "config", "core.autocrlf", "false")
    g(tsrc, "add", ".")
    g(tsrc, "update-index", "--chmod=+x", "deploy/rebuild.sh")
    g(tsrc, "commit", "-qm", "v2.2.0")
    g(tsrc, "tag", "v2.2.0")
    for tag in ("v2.3.0", "v2.3.1"):
        (tsrc / "README.md").write_text(tag + "\n", encoding="utf-8")
        g(tsrc, "commit", "-qam", tag)
        g(tsrc, "tag", tag)
    origin = base_root / "origin.git"
    subprocess.check_call(["git", "init", "-q", "--bare", str(origin)], env=e_git)
    g(tsrc, "remote", "add", "origin", origin.as_posix())
    g(tsrc, "push", "-q", "origin", "main", "--tags")
    g(tsrc, "checkout", "-q", "v2.2.0")

    class _HS(BaseHTTPRequestHandler):
        state_file = None

        def do_GET(self):
            st = json.loads(Path(self.state_file).read_text(encoding="utf-8"))
            tag = st.get("tag") or ""
            ver_tag = st.get("rollback_orig", {}).get(tag, tag)
            ver = st.get("version_override") or (ver_tag[1:] if ver_tag.startswith("v") else ver_tag)
            body = json.dumps({"ok": bool(st.get("running")), "mqtt": "connected" if st.get("running") else "disconnected",
                               "version": ver}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    servers = []

    def run_case(name, init_tag, cur_uv, sim_tags, fail_tag=None, wrong_ver=None):
        sb = base_root / name
        shutil.copytree(tsrc, sb / "src")
        src, deploy = sb / "src", sb / "src/deploy"
        g(src, "checkout", "-q", "-B", "main", init_tag)
        data_root = sb / "data-root"
        wdata = data_root / "data/webui-data"
        for sub in ("broker-data", "broker-auth", "mqtt-agent"):
            (data_root / "data" / sub).mkdir(parents=True, exist_ok=True)
        (wdata / "humanuser").mkdir(parents=True, exist_ok=True)
        (data_root / "data/broker-data/dummy").write_bytes(b"x")
        (data_root / "data/broker-auth/auth.json").write_bytes(b"{}")
        con = sqlite3.connect(str(wdata / "archive.db"))
        con.execute("CREATE TABLE m (k TEXT PRIMARY KEY, v TEXT)")
        con.execute("INSERT INTO m VALUES ('mark', 'PRE_UPGRADE')")
        con.execute(f"PRAGMA user_version={cur_uv}")
        con.commit(); con.close()
        pc = sqlite3.connect(str(wdata / "humanuser/public.db"))
        pc.execute("CREATE TABLE pool_items (id TEXT PRIMARY KEY, val TEXT)")
        pc.execute("INSERT INTO pool_items VALUES ('p1', 'POOL_PRE')")
        pc.commit(); pc.close()
        bin_dir, bdir = sb / "bin", sb / "backups"
        bin_dir.mkdir(); bdir.mkdir()
        py_exe = Path(sys.executable)
        shutil.copy2(py_exe, bin_dir / "python3.exe")
        msys_py = _msys(py_exe)
        (bin_dir / "docker").write_bytes(("#!" + msys_py + "\n" + _RB_DOCKER.lstrip("\n")).encode("utf-8"))
        os.chmod(bin_dir / "docker", 0o755)
        (deploy / ".env").write_bytes(f"IMAGE_TAG={init_tag}\nDATA_ROOT={_msys(data_root)}\n".encode("utf-8"))
        state_p = sb / "state.json"
        state_p.write_text(json.dumps({
            "tag": init_tag, "running": True, "events": [], "sim_done": [], "sim_migrate_tags": list(sim_tags),
            "fail_health_for": fail_tag, "wrong_ver_for": wrong_ver, "version_override": None,
            "schema_caps": {"v2.2.0": 2, "v2.3.0": 3, "v2.3.1": 3, "v1.17.0": 1},
            "rollback_orig": {}, "known_images": [init_tag, "v2.2.0", "v2.3.0", "v2.3.1"],
            "web_data_win": str(wdata), "env_file": str(deploy / ".env"),
        }), encoding="utf-8")
        hport, wport = _free_port(), _free_port()
        handler_cls = type("H", (_HS,), {"state_file": state_p})
        httpd = ThreadingHTTPServer(("127.0.0.1", hport), handler_cls)
        httpd.daemon_threads = True
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        servers.append(httpd)
        env_sb = dict(os.environ, PATH=str(bin_dir) + os.pathsep + _enriched_path(), GIT_CONFIG_NOSYSTEM="1",
                      GIT_OPTIONAL_LOCKS="0", PYTHONDONTWRITEBYTECODE="1", DATA_ROOT=_msys(data_root),
                      BACKUP_DIR=_msys(bdir), WEBUI_HEALTH_URL=f"http://127.0.0.1:{hport}/api/health",
                      WEBUI_PORT=str(wport), WILL_WAIT="0", HEALTH_WINDOW="4", MQTT_AGENT_REBUILD_LOCK_HELD="1",
                      B68_RB_STATE=str(state_p), GIT_AUTHOR_NAME="B68", GIT_AUTHOR_EMAIL="b68@test.invalid",
                      GIT_COMMITTER_NAME="B68", GIT_COMMITTER_EMAIL="b68@test.invalid")
        def run_rb(*rb_args):
            return subprocess.run([bash, _msys(deploy / "rebuild.sh"), *rb_args], cwd=str(deploy), env=env_sb,
                                  capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120)
        return run_rb, state_p, wdata

    # A. v2.2.0(uv=2) → v2.3.0(uv=3) 升级 health 失败 → 自动回滚必须整组还库（archive + 池库回 uv=2/PRE 值）
    run_a, st_a, wd_a = run_case("auto-cross-uv", "v2.2.0", 2, ["v2.3.0"], "v2.3.0", "2.2.0")
    ra = run_a("--json", "v2.3.0")
    expect(ra.returncode != 0 and '"rolled_back":true' in ra.stdout.replace(" ", ""),
           f"升级失败未触发自动回滚成功路径：rc={ra.returncode} out={ra.stdout[-400:]} err={ra.stderr[-400:]}")
    expect(_db_state(wd_a / "archive.db") == (2, "PRE_UPGRADE") and _pool_mark(wd_a / "humanuser/public.db") == "POOL_PRE",
           f"自动跨 uv 回滚未整组还库：{_db_state(wd_a / 'archive.db')} pool={_pool_mark(wd_a / 'humanuser/public.db')}")

    # B. 同主版本 v2.2.0→v2.3.0 升级成功（uv=3）后手动 --rollback v2.2.0 → 按 uv 判定跨库版本整组还库
    run_b, st_b, wd_b = run_case("manual-cross-uv", "v2.2.0", 2, ["v2.3.0"])
    rb1 = run_b("--json", "v2.3.0")
    expect(rb1.returncode == 0 and _db_state(wd_b / "archive.db")[0] == 3,
           f"升级模拟未成功至 uv=3：rc={rb1.returncode} {_db_state(wd_b / 'archive.db')} err={rb1.stderr[-300:]}")
    rb_tag = next(t for t in json.loads(st_b.read_text(encoding="utf-8")).get("rollback_orig", {})
                  if t.startswith("rollback-"))
    rb2 = run_b("--json", "--rollback", rb_tag)
    expect(rb2.returncode == 0, f"跨 uv 手动回滚失败：rc={rb2.returncode} {rb2.stderr[-400:]}")
    expect(_db_state(wd_b / "archive.db") == (2, "PRE_UPGRADE") and _pool_mark(wd_b / "humanuser/public.db") == "POOL_PRE",
           f"手动跨 uv 回滚未整组还库：{_db_state(wd_b / 'archive.db')} pool={_pool_mark(wd_b / 'humanuser/public.db')}")

    # C. 同 user_version（3→3）minor 回滚不动库（升级后写入的数据不得被回滚抹掉）
    run_c, st_c, wd_c = run_case("manual-same-uv", "v2.3.0", 3, ["v2.3.1"])
    rc1 = run_c("--json", "v2.3.1")
    expect(rc1.returncode == 0 and _db_state(wd_c / "archive.db") == (3, "POST_UPGRADE"),
           f"同 uv minor 升级模拟失败：rc={rc1.returncode} {_db_state(wd_c / 'archive.db')}")
    rb_tag_c = next(t for t in json.loads(st_c.read_text(encoding="utf-8")).get("rollback_orig", {})
                    if t.startswith("rollback-"))
    rc2 = run_c("--json", "--rollback", rb_tag_c)
    expect(rc2.returncode == 0 and _db_state(wd_c / "archive.db") == (3, "POST_UPGRADE"),
           f"同 uv 回滚不应还库（新数据被抹）：rc={rc2.returncode} {_db_state(wd_c / 'archive.db')}")
    for s in servers:
        s.shutdown(); s.server_close()


_RED_PROBE = r'''
import json, sys, tempfile
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
sys.path.insert(0, sys.argv[1])
tmp = Path(tempfile.mkdtemp(dir=sys.argv[2], prefix="b68red-"))
mode, mut = sys.argv[3], sys.argv[4] == "mut"
SIX = {"endpoints", "version", "mqtt_agent_version", "capabilities", "worktree", "agent_id"}
if mode == "card":
    import common_proto as cp
    if mut:
        real = cp.card_payload
        def bad_card(cfg, **kw):
            d = real(cfg, **kw); d["worktree"] = "WT_LEAK"; return d
        cp.card_payload = bad_card
    c = cp.card_payload(SimpleNamespace(agent_id="a", namespace="n", agent_name="A", worktree="wt",
                                        capabilities=["c"], description="d", broadcast=False, mode="pull"))
    if set(c) & SIX:
        raise SystemExit("RED_CARD_FAIL")
elif mode == "renamed":
    import webui_wake_renamed as wr
    if mut:
        real = wr.build_renamed_payload
        def bad_rn(*a, **kw):
            d = real(*a, **kw); d["event_id"] = "deadbeef-1"; return d
        wr.build_renamed_payload = bad_rn
    p = wr.build_renamed_payload("sp_1", "空间名", seat_id="ag_1", seat_name="席名")
    if set(p) != {"space_id", "space_name", "seat_id", "seat_name"} or "event_id" in p or "kind" in p:
        raise SystemExit("RED_RENAMED_FAIL")
elif mode == "mention":
    import common_proto as cp
    if mut:
        real = cp.extract_mentions
        def bad_em(text, **kw):
            ms, ma, tr = real(text, **kw)
            return [m for m in ms if m.isascii()], ma, tr
        cp.extract_mentions = bad_em
    ms, ma, _ = cp.extract_mentions("请 @中文提及席 处理")
    if not any("中文提及席" in m for m in ms):
        raise SystemExit("RED_MENTION_FAIL")
elif mode == "peers":
    import webui_mcp_tools as wmt
    from webui_archive import Archive
    arc = Archive(tmp / "archive.db", instance_id="local")
    ts = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")
    arc.db.execute("INSERT INTO spaces (instance_id, space_id, name, name_ci, created_at, updated_at) VALUES ('local','n1','N一','n一',?,?)", (ts, ts))
    for sid in ("s1", "s2"):
        arc.upsert_seat("n1", sid, "card", json.dumps({"name": sid.upper()}))
        arc.db.execute("INSERT OR REPLACE INTO agents (instance_id, space_id, seat_id, name, name_ci, created_at, updated_at) VALUES ('local','n1',?,?,?,?,?)",
                       (sid, sid.upper(), sid.lower(), ts, ts))
    arc.db.commit()
    cli = SimpleNamespace(publish=lambda *a, **k: SimpleNamespace(wait_for_publish=lambda timeout=None: None))
    gw = SimpleNamespace(archive=arc, _client=cli, connected=SimpleNamespace(is_set=lambda: True),
                         args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883), mcp_coldstart_window=3600.0,
                         instance_id="local", _hidden_ns=set(), last_update="now", wake=None, hub=None)
    if mut:
        orig_bp = wmt.translate_brief_payload
        def bp_bad(*a, **kw):
            out = orig_bp(*a, **kw)
            for p in (out.get("peers") or []):
                p["id"] = "ID_LEAK_KEY"
            return out
        wmt.translate_brief_payload = bp_bad
    brief, is_err = wmt.dispatch_cloud_tool(gw, {}, "bus_brief", {"agent": "N一/S1"})
    arc.close()
    ps = brief.get("peers") or []
    if is_err or not ps:
        raise SystemExit("RED_PEERS_BASE_SETUP_FAIL")
    if not all(set(p) == {"name", "state", "heartbeat_age_s"} for p in ps):
        raise SystemExit("RED_PEERS_FAIL")
'''


def _red_anchors(env: Env) -> None:
    """4 组独立子进程红锚：先证未变异基线 rc==0，再证注入逻辑变异后精确命中指定断言 marker 非零退出。"""
    e = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", PYTHONIOENCODING="utf-8", GIT_OPTIONAL_LOCKS="0")
    for bad_k in ("ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_AGENTAPI_EXE", "ANTIGRAVITY_WAKE_HOME"):
        e.pop(bad_k, None)
    cases = [("peers", "RED_PEERS_FAIL"), ("renamed", "RED_RENAMED_FAIL"),
             ("mention", "RED_MENTION_FAIL"), ("card", "RED_CARD_FAIL")]
    for mode, marker in cases:
        rb = subprocess.run([sys.executable, "-B", "-c", _RED_PROBE, str(APP_DIR), str(env.tmp), mode, "base"],
                            capture_output=True, text=True, encoding="utf-8", errors="replace", env=e, timeout=60)
        expect(rb.returncode == 0 and "FAIL" not in (rb.stderr or ""),
               f"{mode} 红锚基线未绿（基线先绿才有效）：rc={rb.returncode} {(rb.stdout + rb.stderr)[-600:]}")
        rm = subprocess.run([sys.executable, "-B", "-c", _RED_PROBE, str(APP_DIR), str(env.tmp), mode, "mut"],
                            capture_output=True, text=True, encoding="utf-8", errors="replace", env=e, timeout=60)
        m_out = (rm.stdout or "") + (rm.stderr or "")
        expect(rm.returncode != 0 and marker in m_out,
               f"{mode} 红锚变异未精确翻红到断言 marker {marker}：rc={rm.returncode} {m_out[-600:]}")


def _leg_webui_mjs(env: Env) -> None:
    node = shutil.which("node")
    expect(node, "缺 node 无法跑 b68 WebUI 单测")
    mjs = TESTS_DIR / "webui/b68_webui_card_and_rename.test.mjs"
    expect(mjs.is_file(), "缺 tests/webui/b68_webui_card_and_rename.test.mjs")
    r = subprocess.run([node, "--test", str(mjs)], cwd=str(REPO_ROOT), env=dict(env.subenv or {}),
                       capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=90)
    out = (r.stdout or "") + (r.stderr or "")
    expect(r.returncode == 0 and ("fail 0" in out or "# fail 0" in out), f"b68 WebUI Node 单测失败：{out[-1200:]}")


def case_b68_v23_name_id_and_card(env: Env) -> None:
    if str(APP_DIR) not in sys.path:
        sys.path.insert(0, str(APP_DIR))
    _leg_guards_and_conformance(env)
    _leg_migration_v3(env)
    from matrix.cases.core.b68_name_mcp_support import run_mcp_and_wake_legs
    run_mcp_and_wake_legs(env)
    _leg_rebuild_uv_rollback(env)
    _red_anchors(env)
    _leg_webui_mjs(env)
    print("      · [b68] V-1-1..V-5-4 后端/迁移/HTTP/MCP/三态/SSE renamed/rebuild 按 uv 整组还库全绿 + 4 组子进程红锚绿红闭环", flush=True)


run = case_b68_v23_name_id_and_card
