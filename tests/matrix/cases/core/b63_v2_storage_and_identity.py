"""b63-v2-storage-and-identity：批 63 T1 持久实例标识、6 段业务主题、archive.db v2 安全迁移与 IN-08 核心验收格。

覆盖（fast 轻量未门控，实跑目标 ≤ 4.0s，零外部 MQTT broker 依赖）：
  · V-1-1 `instance_store` 0600 原子写/并发首启单 id/损坏 fail-closed/只读缺文件拒/env 优先与校验/
    联邦禁 `local`/`local_instance_id` 零缓存/`seat_node_fields` 坏对端 id 投影 `None`/gateway 装配；
  · V-1-2 `build_v2_business_topic`/`parse_v2_business_topic` 6 模板严格校验与 `bt-04` 通用函数零破；
  · V-1-3 `archive.db` v2 迁移快照 0600/原子换表/行数对账/全索引/seats(kind)/异实例同 msg_id 共存/中断回滚；
  · V-1-4 `mcp_idempotency_run_once` 32 并发仅发 1 次/失败立即释放占位可重试/过期回收/pending 不返 `{}`；
  · V-2-1 索引半开区间前缀（拆 OR）`EXPLAIN QUERY PLAN` 零 `SCAN` 且含 `USING`、多命中 `ambiguous_target` 候选 details；
  · V-2-2 显式 `kind`/`ack_for` 落库、正文 `ack:` 的 `notice` 不隐藏不核销、`mcp_outbox` 入站三元组核销；
  · V-2-3 先去重再持久发号 `origin_seq`、慢实例迟到与同 origin 交错不漏拉不回退、`room_key` 隔离；
  · V-2-4 批67 批量标读 `(origin_instance,msg_id)` 归属与幂等、新库/迁移库均无 `mcp_ack_tokens`、`_mcp_prune*` 零报错、14 错误码保留；
  · 7 组真红锚（破坏守卫必红、还原必绿，隔离命名空间/子类变异不污染工作树与全局模块）。
"""
from __future__ import annotations

import ast
import hashlib
import json
import os
import shutil
import sqlite3
import stat
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace

if __name__ == "__main__":
    import sys
    _HERE = Path(__file__).resolve()
    for _p in (str(_HERE.parents[3]), str(_HERE.parents[4] / "code")):
        if _p not in sys.path: sys.path.insert(0, _p)

from matrix import db_seed as ds  # noqa: E402
from matrix.core import CaseError, expect  # noqa: E402

def _mut_ast(src_text: str, hit, fn_name: str | None = None) -> str:
    tree = ast.parse(src_text); hits = 0
    scope = tree
    if fn_name:
        scope = next(n for n in ast.walk(tree)
                     if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == fn_name)
    for node in ast.walk(scope):
        if hit(node):
            if isinstance(node, ast.If):
                node.test = ast.Constant(value=False)
            elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                  and node.func.attr == "setdefault" and node.args
                  and isinstance(node.args[0], ast.Tuple) and len(node.args[0].elts) == 2):
                node.args[0].elts[0] = ast.Constant(value="")
            hits += 1
    expect(hits == 1, f"红锚 AST 命中 {hits} 次（应恰 1）")
    ast.fix_missing_locations(tree)
    return ast.unparse(tree)


def _fn_code(mut_src: str, name: str):
    t = ast.parse(mut_src)
    fn = next(n for n in ast.walk(t) if isinstance(n, ast.FunctionDef) and n.name == name)
    fn.decorator_list = []
    m = ast.Module(body=[fn], type_ignores=[]); ast.fix_missing_locations(m)
    return compile(m, f"<mut-{name}>", "exec")


def _sha8(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()

def _raises(exc_type, fn, label: str):
    try: fn()
    except exc_type as exc:
        return exc
    except Exception as exc:  # noqa: BLE001
        raise CaseError(f"{label}：期望 {exc_type.__name__}，实抛 {type(exc).__name__}: {exc}") from exc
    raise CaseError(f"{label}：未抛 {exc_type.__name__}")

def _v1_archive_db(path: Path, *, with_from_ns: bool = True, user_version: int = 1) -> dict:
    """用批 62 v1 DDL 造真实 v1 `archive.db` 夹具（含存量行），返回各表原始行数。"""
    path.parent.mkdir(parents=True, exist_ok=True); con = sqlite3.connect(str(path))
    fn_col = ", from_ns TEXT" if with_from_ns else ""
    try:
        con.executescript(f"""
CREATE TABLE messages (msg_id TEXT PRIMARY KEY, ns TEXT NOT NULL, topic TEXT NOT NULL, direction TEXT NOT NULL, from_id TEXT NOT NULL, to_id TEXT NOT NULL, body TEXT NOT NULL, reply_to TEXT, ts TEXT NOT NULL, received_at TEXT NOT NULL{fn_col});
CREATE INDEX idx_messages_ns_time ON messages(ns, received_at);
CREATE INDEX idx_messages_ns_to ON messages(ns, to_id, received_at);
CREATE INDEX idx_messages_received_at ON messages(received_at);
CREATE TABLE seats (ns TEXT NOT NULL, seat_id TEXT NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL, updated_at TEXT NOT NULL, archived_at TEXT, PRIMARY KEY (ns, seat_id, kind));
CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, kind TEXT NOT NULL, ns TEXT, detail TEXT);
CREATE INDEX idx_events_at ON events(at);
CREATE TABLE mirror_read (msg_id TEXT PRIMARY KEY, read_at TEXT NOT NULL);
CREATE TABLE group_messages (seq INTEGER PRIMARY KEY AUTOINCREMENT, msg_id TEXT UNIQUE NOT NULL, ns TEXT NOT NULL, room TEXT NOT NULL DEFAULT 'default', from_id TEXT NOT NULL, from_ns TEXT, body TEXT NOT NULL, reply_to TEXT, mentions TEXT NOT NULL DEFAULT '[]', mention_all INTEGER NOT NULL DEFAULT 0, ts TEXT NOT NULL, received_at TEXT NOT NULL);
CREATE INDEX idx_archive_group_ns_room_seq ON group_messages(ns, room, seq);
CREATE INDEX idx_group_messages_received_at ON group_messages(received_at);
CREATE TABLE mcp_agents (ns TEXT NOT NULL, seat_id TEXT NOT NULL, broadcast INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, PRIMARY KEY (ns, seat_id));
CREATE TABLE mcp_seat_watermark (ns TEXT NOT NULL, seat_id TEXT NOT NULL, since_ts TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY (ns, seat_id));
CREATE TABLE mcp_read (ns TEXT NOT NULL, seat_id TEXT NOT NULL, msg_id TEXT NOT NULL, read_at TEXT NOT NULL, PRIMARY KEY (ns, seat_id, msg_id));
CREATE TABLE mcp_group_cursor (ns TEXT NOT NULL, seat_id TEXT NOT NULL, room TEXT NOT NULL, last_seq INTEGER NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY (ns, seat_id, room));
CREATE TABLE mcp_ack_tokens (token_hash TEXT PRIMARY KEY, ns TEXT NOT NULL, seat_id TEXT NOT NULL, private_ids TEXT NOT NULL, group_cursors TEXT NOT NULL, expires_at TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE mcp_outbox (msg_id TEXT PRIMARY KEY, instance TEXT NOT NULL DEFAULT 'local', ns TEXT NOT NULL, seat_id TEXT NOT NULL, recipient TEXT NOT NULL, kind TEXT NOT NULL, room TEXT, sent_at TEXT NOT NULL, confirmed_at TEXT, replied_at TEXT, reply_msg_id TEXT, settle_at TEXT, created_at TEXT NOT NULL);
CREATE TABLE mcp_idempotency (instance TEXT NOT NULL DEFAULT 'local', ns TEXT NOT NULL, seat_id TEXT NOT NULL, client_msg_id TEXT NOT NULL, msg_id TEXT NOT NULL, result_json TEXT NOT NULL, created_at TEXT NOT NULL, expires_at TEXT NOT NULL, PRIMARY KEY (instance, ns, seat_id, client_msg_id));
""")
        ts = "2026-12-01T00:00:00+08:00"; cols = "msg_id, ns, topic, direction, from_id, to_id, body, ts, received_at" + (", from_ns" if with_from_ns else "")
        for i in range(4):
            args = (f"{i + 1:032x}", "ns1", "ns1/t", "inbox", "peer", "me", f"body-{i}", ts, ts) + (("ns1",) if with_from_ns else ())
            ds.raw_sql(con, f"INSERT INTO messages ({cols}) VALUES ({','.join('?' * (10 if with_from_ns else 9))})",
                       args, reason="legacy-v1-fixture", commit=False)
        for args in (("ns1", "peer", "card", '{"name":"peer"}', ts), ("ns1", "peer", "status", '{"status":"online"}', ts)):
            ds.raw_sql(con, "INSERT INTO seats (ns, seat_id, kind, payload, updated_at) VALUES (?,?,?,?,?)",
                       args, reason="legacy-v1-fixture", commit=False)
        for sql, args in (("INSERT INTO group_messages (msg_id, ns, room, from_id, body, ts, received_at) VALUES (?,?,?,?,?,?,?)", ("a" * 32, "ns1", "default", "peer", "g0", ts, ts)), ("INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)", (ts, "receive", "ns1", "{}")), ("INSERT INTO mirror_read (msg_id, read_at) VALUES (?,?)", (f"{1:032x}", ts)), ("INSERT INTO mcp_agents VALUES ('ns1','me',0,?)", (ts,)), ("INSERT INTO mcp_seat_watermark VALUES ('ns1','me',?,?)", (ts, ts)), ("INSERT INTO mcp_read (ns, seat_id, msg_id, read_at) VALUES (?,?,?,?)", ("ns1", "me", f"{2:032x}", ts)), ("INSERT INTO mcp_group_cursor (ns, seat_id, room, last_seq, updated_at) VALUES ('ns1','me','default',3,?)", (ts,)), ("INSERT INTO mcp_ack_tokens (token_hash, ns, seat_id, private_ids, group_cursors, expires_at, created_at) VALUES ('th-old','ns1','me','[]','{}','2999-01-01T00:00:00+08:00',?)", (ts,)), ("INSERT INTO mcp_outbox (msg_id, instance, ns, seat_id, recipient, kind, sent_at, created_at) VALUES ('m-legacy-out','local','ns1','me','ns1/peer','notice',?,?)", (ts, ts)), ("INSERT INTO mcp_idempotency (instance, ns, seat_id, client_msg_id, msg_id, result_json, created_at, expires_at) VALUES ('local','ns1','me','cm-old','m-old','{\"ok\":true}','2026-12-01','2999-01-01')", ())):
            ds.raw_sql(con, sql, args, reason="legacy-v1-fixture", commit=False)
        con.execute(f"PRAGMA user_version = {int(user_version)}"); con.commit()
    finally: con.close()
    return {"messages": 4, "group_messages": 1, "seats": 2, "events": 1, "mirror_read": 1}

def _leg_v1_1(root: Path) -> None:
    import instance_store as ist
    from node_identity import local_instance_id, seat_node_fields
    # 0600 原子写 + Windows chmod spy + POSIX st_mode
    d1 = root / "id-normal"; real_chmod = os.chmod
    chmod_calls: list[tuple[str, int]] = []
    def _spy_chmod(path, mode, *a, **k):
        chmod_calls.append((str(path), int(mode)))
        return real_chmod(path, mode, *a, **k)
    old_chmod = os.chmod; os.chmod = _spy_chmod
    try: iid1 = ist.ensure_instance_id(d1)
    finally: os.chmod = old_chmod
    expect(ist.INSTANCE_ID_FILE_RE.fullmatch(iid1) is not None, f"首建 id 非 inst-<12hex>：{iid1}"); f1 = d1 / ist.INSTANCE_ID_FILENAME
    expect(f1.read_text(encoding="utf-8") == iid1, "落盘文件内容不等于返回 id")
    if os.name != "nt": expect(stat.S_IMODE(f1.stat().st_mode) == 0o600, "POSIX instance-id 权限非 0600")
    else: expect(any(m == 0o600 and Path(p).parent == f1.parent and "instance-id" in Path(p).name for p, m in chmod_calls), f"Windows instance-id 未见 os.chmod(..., 0o600) spy 调用：{chmod_calls}")
    # 跨重启不变 + 并发首启只落单一 id
    expect(ist.ensure_instance_id(d1) == iid1 and ist.read_instance_id(d1) == iid1, "重开 id 漂移"); dc = root / "id-conc"
    outs = [None] * 16; bar = threading.Barrier(16)
    def _first(i):
        bar.wait(timeout=3); outs[i] = ist.ensure_instance_id(dc)
    ts = [threading.Thread(target=_first, args=(i,)) for i in range(16)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    expect(len(set(outs)) == 1 and outs[0] and ist.read_instance_id(dc) == outs[0], f"并发首启产生多个 instance_id：{set(outs)}")
    # 损坏/非法文件 fail-closed：报错含路径与恢复指引，文件字节不被改写
    for idx, bad in enumerate(("", "   ", "inst-XYZ", "inst-0123456789ab\n", "local", "BAD\nID")):
        bad_dir = root / f"id-bad-{idx}"; bad_dir.mkdir(parents=True, exist_ok=True)
        fp = bad_dir / ist.INSTANCE_ID_FILENAME; fp.write_text(bad, encoding="utf-8")
        e = _raises(ist.InstanceIdError, lambda bd=bad_dir: ist.ensure_instance_id(bd), f"损坏文件 {bad!r}"); blob = f"{e} {getattr(e, 'hint', '')}"
        expect(str(fp) in blob and "恢复" in blob and fp.read_text(encoding="utf-8") == bad, f"损坏报错缺路径/恢复指引或被静默重写：{blob}")
    e_ro = _raises(ist.InstanceIdError, lambda: ist.ensure_instance_id(root / "no-such-dir", read_only=True), "read_only 缺文件"); expect(str(root / "no-such-dir" / ist.INSTANCE_ID_FILENAME) in str(e_ro), "read_only 报错缺文件路径")
    expect(not (root / "no-such-dir").exists(), "read_only 缺文件时不得创建目录或文件")
    # env 优先与 env 非法 fail-closed（即使文件损坏也先按 env 校验）
    saved_env = os.environ.get("MQTT_AGENT_INSTANCE_ID")
    try:
        os.environ["MQTT_AGENT_INSTANCE_ID"] = "custom-node01"; custom_dir = root / "id-env"
        custom_dir.mkdir(); (custom_dir / ist.INSTANCE_ID_FILENAME).write_text("corrupt!", encoding="utf-8")
        expect(ist.ensure_instance_id(custom_dir) == "custom-node01", "合法 env 未优先"); os.environ["MQTT_AGENT_INSTANCE_ID"] = " bad env "
        _raises(ist.InstanceIdError, lambda: ist.ensure_instance_id(d1), "非法 env 应 fail-closed"); os.environ.pop("MQTT_AGENT_INSTANCE_ID", None)
        expect(local_instance_id() == "local", "无 env 时 local_instance_id 必须为 'local'（零缓存）"); expect(ist.ensure_instance_id(d1) == iid1 and local_instance_id() == "local", "ensure_instance_id 不得污染 local_instance_id()")
    finally:
        if saved_env is None: os.environ.pop("MQTT_AGENT_INSTANCE_ID", None)
        else: os.environ["MQTT_AGENT_INSTANCE_ID"] = saved_env
    for bad_fed in ("local", "", "bad id"):
        _raises(ist.InstanceIdError, lambda v=bad_fed: ist.require_federation_instance_id(v), f"联邦禁 id {bad_fed!r}")
    expect(ist.require_federation_instance_id("inst-0123456789ab") == "inst-0123456789ab", "合法联邦 id 误拒")
    # 对端非法 instance_id 投影 None 不抛错；缺省回落本实例
    for bad_peer in ("BAD ID!", "inst-xyz!", 123, "", " inst-a"):
        nf = seat_node_fields({"instance_id": bad_peer}, {}, my_machine_id="abcd1234", my_instance_id="local"); expect(nf["instance_id"] is None, f"非法对端 instance_id 未投影 None：{bad_peer!r} -> {nf}")
    expect(seat_node_fields({}, {}, my_machine_id="abcd1234", my_instance_id="local")["instance_id"] == "local", "缺省 instance_id 应回落本实例")
    import webui_http as _wh, webui_server as _ws, webui_gateway as _wg
    from unittest import mock as _mock
    _d = root / "gw-wire"; _d.mkdir(parents=True, exist_ok=True)
    with _mock.patch.object(_wg, "ensure_instance_id", return_value="inst-0000deadbeef"):
        _gw0 = _ws.Gateway(SimpleNamespace(data=str(_d), broker_host="127.0.0.1", broker_port=1883))
    try:
        expect(_gw0.instance_id == "inst-0000deadbeef" and _gw0.archive.instance_id == "inst-0000deadbeef",
               f"webui_gateway 未装配 gw.instance_id：{_gw0.instance_id}")
    finally:
        _gw0.archive.close()
    class _HealthGw:
        holder, instance_id, client_id, last_update = "holder-A-1", "inst-other-2", "cid", "lu"
        args = SimpleNamespace(broker_host="127.0.0.1", broker_port=1883)
        connected = SimpleNamespace(is_set=lambda: True)
        pool = {}
        archive = SimpleNamespace(counts=lambda: {"messages": 0})
        hub = SimpleNamespace(current_seq=lambda: 0, epoch=0)
        _subscribed = []
        def auth_status(self): return {"enabled": False}
    class _H:
        def __init__(self, gw0): self.gw, self.out = gw0, None
        def _json(self, code, obj, extra=None): self.out = (code, obj)
    _h = _H(_HealthGw()); _wh.HttpBase._api(_h, "/api/health", {})
    _hc, _hb = _h.out
    expect(_hc == 200 and _hb["holder"] == "holder-A-1" and _hb["instance_id"] == "holder-A-1"
           and _hb["instance_id"] != _HealthGw.instance_id,
           f"/api/health instance_id 来源非 gw.holder：{_hb.get('instance_id')!r}")

def _leg_v1_2() -> None:
    import v2_addressing as va
    cases = [ ("agents", "seat-1", "card"), ("agents", "seat-1", "status"), ("tasks", "seat-1", "inbox"), ("tasks", "seat-1", "results"), ("tasks", "a" * 32, "result"), ("groups", "room1", "messages"), ]
    for parts in cases:
        t = va.build_v2_business_topic("inst-a", "org/proj", *parts); expect(t.count("/") == 5 and t.startswith("v2/inst-a/org%2Fproj/"), f"业务主题非 6 段：{t}")
        got = va.parse_v2_business_topic(t); expect(got == ("inst-a", "org/proj", parts), f"业务主题往返失败：{got} != {parts}")
    # 通用函数零破 bt-04（3 段通用拼接）
    t_generic = va.build_v2_topic("inst-a", "ns1"); expect(t_generic == "v2/inst-a/ns1" and va.parse_v2_topic(t_generic) == ("inst-a", "ns1", ()), "通用 build_v2_topic/parse_v2_topic 破坏了 bt-04 兼容")
    bad_topics = [
        "v2/inst-a/ns1/agents/s1",                         # 5 段
        "v2/inst-a/ns1/agents/s1/card/extra",              # 7 段
        "v2/inst-a/ns1/agents/UPPER/card",                 # seat 大写
        "v2/inst-a/ns1/agents/all/card",                   # 非路由保留 seat
        "v2/inst-a/ns1/tasks/" + "12345678" + "/result",    # result 用 8 位短码而非 32hex
        "v2/inst-a/ns1/groups/bad_room!/messages",         # 非法 room 字符
        "v2/inst-a/org%2fproj/agents/s1/card",             # 小写 %2f 非规范
        "v2/inst-a/%6F%72g/agents/s1/card",                # 非必要转义
        "v2/inst-a/ns1/other/s1/card",                     # 未知资源类
    ]
    for bt in bad_topics:
        _raises(ValueError, lambda b=bt: va.parse_v2_business_topic(b), f"非法业务主题放行 {bt}")
    for parts in [("agents", "s1"), ("tasks", "12345678", "result"), ("groups", "r" * 33, "messages")]:
        _raises(ValueError, lambda p=parts: va.build_v2_business_topic("inst-a", "ns1", *p), f"非法 build parts {parts}")
    # >256B 总长拒绝（ns 本身 ≤128B 合法）
    long_ns = "org/" + "a" * 60 + "/" + "b" * 58; va.validate_ns(long_ns)
    _raises(ValueError, lambda: va.build_v2_business_topic("inst-" + "b" * 57, long_ns, "agents", "s" * 64, "card"), ">256B 业务主题未拒")
    # encode/decode 往返
    for ns in ("mqtt-agent", "org/proj", "a.b-c_1/d2"):
        assert va.decode_ns_topic(va.encode_ns_topic(ns)) == ns

def _leg_v1_3_v1_4(root: Path) -> None:
    import webui_archive as wa
    from webui_mcp_archive import McpStoreError
    leg = root / "mig" / "archive.db"; counts = _v1_archive_db(leg, with_from_ns=False, user_version=1)
    snap_path = leg.with_name(leg.name + ".pre-v2.bak"); real_chmod = os.chmod
    chmod_calls: list[tuple[str, int]] = []; os.chmod = lambda p, m, *a, **k: (chmod_calls.append((str(p), int(m))), real_chmod(p, m, *a, **k))[1]
    try: a = wa.Archive(leg)
    finally: os.chmod = real_chmod
    try:
        expect(a.db.execute("PRAGMA user_version").fetchone()[0] == 3, "迁移后 user_version 非 3"); expect(snap_path.is_file(), "缺迁移前快照 archive.db.pre-v2.bak")
        snap_ro = sqlite3.connect(snap_path.resolve().as_uri() + "?mode=ro", uri=True)
        try:
            expect(snap_ro.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "快照 integrity_check 非 ok"); spk = tuple(r[1] for r in sorted((r for r in snap_ro.execute("PRAGMA table_info(messages)") if r[5]), key=lambda x: x[5]))
            expect(spk == ("msg_id",), f"快照非迁移前旧主键（未在改表前快照）：{spk}"); scols = {r[1] for r in snap_ro.execute("PRAGMA table_info(messages)")}
            stabs = {r[0] for r in snap_ro.execute("SELECT name FROM sqlite_master WHERE type='table'")}; expect("origin_instance" not in scols and "kind" not in scols and "wake_offline_mentions" not in stabs and "origin_seq_counters" not in stabs and snap_ro.execute("PRAGMA user_version").fetchone()[0] == 1, f"快照含 v2 新列/新表或版本非 1：{sorted(scols)}")
        finally: snap_ro.close()
        if os.name != "nt": expect(stat.S_IMODE(snap_path.stat().st_mode) == 0o600, "快照文件权限非 0600")
        else: expect(any(m == 0o600 and str(snap_path) in p for p, m in chmod_calls), f"快照未见 0o600 chmod 调用：{chmod_calls}")
        for t, want_n in counts.items():
            got_n = a.db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]; expect(got_n == want_n, f"迁移表 {t} 行数漂移：{got_n} != {want_n}")
        for t in ("mcp_agents", "mcp_seat_watermark", "mcp_read", "mcp_group_cursor", "mcp_outbox", "mcp_idempotency"):
            expect(a.db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] == 1, f"迁移 {t} 丢行")
        expect(a.db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='mcp_ack_tokens'").fetchone() is None, "v3 迁移未 DROP mcp_ack_tokens")
        for tbl, want_pk in ( ("messages", ("origin_instance", "msg_id")), ("seats", ("instance_id", "ns", "seat_id", "kind")), ("mirror_read", ("origin_instance", "msg_id")), ("mcp_read", ("ns", "seat_id", "origin_instance", "msg_id")), ("mcp_outbox", ("instance", "msg_id")), ):
            pk = tuple(r[1] for r in sorted((r for r in a.db.execute(f"PRAGMA table_info({tbl})") if r[5]), key=lambda x: x[5])); expect(pk == want_pk, f"{tbl} 主键不符：{pk} != {want_pk}")
        # card/status 不互相覆盖
        expect(a.get_seat("ns1", "peer", "card") == {"name": "peer"} and a.get_seat("ns1", "peer", "status") == {"status": "online"}, "迁移后 card/status 覆盖或丢失"); idxs = {t: {r[1] for r in a.db.execute(f"PRAGMA index_list({t})")} for t in ("messages", "group_messages", "events")}
        for name in ("idx_messages_received_at", "idx_messages_ns_time", "idx_messages_ns_to", "idx_messages_msgid_bin", "idx_messages_ns_to_msgid"):
            expect(name in idxs["messages"], f"messages 缺索引 {name}")
        for name in ("idx_group_messages_received_at", "idx_archive_group_ns_room_seq", "idx_group_messages_room_sort", "idx_group_messages_origin_seq", "idx_group_messages_msgid_bin"):
            expect(name in idxs["group_messages"], f"group_messages 缺索引 {name}")
        expect("idx_events_at" in idxs["events"], "缺 idx_events_at")
        for t in ("origin_seq_counters", "wake_offline_mentions"):
            expect(a.db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name=?", (t,)).fetchone() is not None, f"缺新表 {t}")
        expect(a.db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "迁移后库 integrity_check 非 ok")
        # 两异实例同 msg_id 共存无碰撞；seats 异实例同席不互覆
        same = "f" * 32; expect(a.add_message({"id": same, "from": "p", "to": "me", "body": "i1", "ts": "t"}, ns="ns1", topic="t", direction="inbox", origin_instance="inst-a") is True, "inst-a 首插失败")
        expect(a.add_message({"id": same, "from": "p", "to": "me", "body": "i2", "ts": "t"}, ns="ns1", topic="t", direction="inbox", origin_instance="inst-b") is True, "inst-b 同 msg_id 共存失败"); expect(a.db.execute("SELECT COUNT(*) FROM messages WHERE msg_id=?", (same,)).fetchone()[0] == 2, "同 msg_id 异实例行数非 2")
        ds.seed_seat(a, "ns1", "peer", kind="card", payload='{"x":1}', ts="t",
                     instance_id="inst-b", sync_map=False)
        expect(a.db.execute("SELECT COUNT(*) FROM seats WHERE ns='ns1' AND seat_id='peer' AND kind='card'").fetchone()[0] == 2, "异实例 seat card 主键碰撞")
    finally: a.close()
    # 模拟迁移中断（索引阶段抛错）⇒ 原库零破坏、user_version 不变、旧行全在；还原后重开可成功
    leg2 = root / "mig-crash" / "archive.db"; _v1_archive_db(leg2, with_from_ns=False, user_version=1)
    snap2 = leg2.with_name(leg2.name + ".pre-v2.bak"); orig_ei = wa.Archive._ensure_indexes
    def _boom(self, conn=None):
        raise RuntimeError("simulated mid-migration power loss")
    wa.Archive._ensure_indexes = _boom
    try:
        _raises(RuntimeError, lambda: wa.Archive(leg2), "注入迁移中断未抛错"); bak_h1 = hashlib.sha256(snap2.read_bytes()).hexdigest()
        _raises(RuntimeError, lambda: wa.Archive(leg2), "二次注入迁移中断未抛错"); expect(hashlib.sha256(snap2.read_bytes()).hexdigest() == bak_h1, "失败重试盲目覆盖了已有 .pre-v2.bak 快照")
    finally: wa.Archive._ensure_indexes = orig_ei
    con2 = sqlite3.connect(str(leg2))
    try:
        expect(int(con2.execute("PRAGMA user_version").fetchone()[0]) == 1, "中断回滚后 user_version 被改写"); mcols2 = {r[1] for r in con2.execute("PRAGMA table_info(messages)")}
        scols2 = {r[1] for r in con2.execute("PRAGMA table_info(seats)")}; tabs2 = {r[0] for r in con2.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        expect(not ({"origin_instance", "kind", "ack_for", "from_ns"} & mcols2) and "instance_id" not in scols2, f"失败回滚后仍残留 v2 新列：{mcols2} / {scols2}"); expect(not ({"wake_offline_mentions", "origin_seq_counters", "messages__v2new", "seats__v2new"} & tabs2), f"失败回滚后仍残留 v2 新表：{sorted(tabs2)}")
        expect(con2.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 4, "中断回滚丢存量消息")
    finally: con2.close()
    a2 = wa.Archive(leg2)
    try: expect(a2.db.execute("PRAGMA user_version").fetchone()[0] == 3 and a2.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 4, "还原后重新迁移未成功")
    finally: a2.close()
    # V-1-4 mcp_idempotency_run_once
    ia = wa.Archive(root / "idem" / "archive.db")
    try:
        calls = [0]; clk = threading.Lock()
        def _prod():
            with clk:
                calls[0] += 1
            time.sleep(0.06)
            return ("b" * 32), {"ok": True, "msg_id": "b" * 32}
        res = [None] * 32
        def _w(i):
            res[i] = ia.mcp_idempotency_run_once("local", "ns1", "me", "cid-conc-1", _prod, wait_timeout_s=5.0)
        ths = [threading.Thread(target=_w, args=(i,)) for i in range(32)]
        for t in ths:
            t.start()
        for t in ths:
            t.join()
        expect(calls[0] == 1 and all(r == res[0] and r and r.get("msg_id") == "b" * 32 for r in res), f"32 并发幂等失败：publish {calls[0]} 次，结果样例 {res[:3]}"); fail_once = [True]
        def _prod_fail_first():
            if fail_once[0]:
                fail_once[0] = False
                raise RuntimeError("simulated publish failure")
            return ("c" * 32), {"ok": True, "msg_id": "c" * 32}
        _raises(RuntimeError, lambda: ia.mcp_idempotency_run_once("local", "ns1", "me", "cid-retry", _prod_fail_first), "首次发布失败应原样抛出"); pend_n = ia.db.execute("SELECT COUNT(*) FROM mcp_idempotency WHERE client_msg_id='cid-retry'").fetchone()[0]
        expect(pend_n == 0, "发布失败后 pending 占位未立即删除（永久锁死风险）"); r_retry = ia.mcp_idempotency_run_once("local", "ns1", "me", "cid-retry", _prod_fail_first)
        expect(r_retry.get("msg_id") == "c" * 32, "失败后重试未成功")
        # pending 绝不返回 {}；过期原子回收后重发
        ds.raw_sql(ia.db, "INSERT INTO mcp_idempotency (instance, ns, seat_id, client_msg_id, msg_id, result_json, created_at, expires_at, status) VALUES ('local','ns1','me','cid-pend','','','t','2999-01-01','pending')", reason="dirty-idempotency")
        expect(ia.mcp_idempotency_get(instance="local", ns="ns1", seat_id="me", client_msg_id="cid-pend") is None, "pending 幂等行被 get 当结果返回"); ds.raw_sql(ia.db, "UPDATE mcp_idempotency SET expires_at='2000-01-01T00:00:00+08:00' WHERE client_msg_id='cid-conc-1'", reason="dirty-idempotency")
        r_new = ia.mcp_idempotency_run_once("local", "ns1", "me", "cid-conc-1", lambda: ("d" * 32, {"ok": True, "msg_id": "d" * 32}))
        expect(r_new["msg_id"] == "d" * 32, "过期幂等键未原子回收重发")
    finally: ia.close()

def _leg_v2_1_to_2_4(root: Path) -> None:
    import webui_archive as wa
    import webui_mcp_tools as wmt
    import webui_delivery as wd
    from common_proto import dumps
    from msg_semantics import (advance_vec, confirmed_ids_for_payload, normalize_msg_ref, outbox_settlement_action, replied_ids_for_payload)
    from v2_addressing import AddressError, group_sort_key
    from webui_mcp_archive import McpStoreError
    a = wa.Archive(root / "in8" / "archive.db")
    try:
        # V-2-1 短码格式与 7 位拒绝
        for bad in ("1234567", "ABCDEF12", "ack:12345678", " 12345678"):
            e = _raises(ValueError, lambda b=bad: normalize_msg_ref(b), f"非法 msg_ref {bad}"); expect(getattr(e, "code", None) == "invalid_args", f"msg_ref 错误码非 invalid_args：{e}")
        e_q = _raises(Exception, lambda: __import__("v2_contract").validate_bus_query_args( {"agent": "ns1/alice", "scope": "messages", "msg_id": "1234567"}), "bus_query 7 位 msg_id 未拒"); expect(getattr(e_q, "code", None) == "invalid_args", "bus_query 7 位拒绝码非 invalid_args")
        m1 = "deadbeef" + "0" * 24; m2 = "deadbeef" + "1" * 24
        for mid in (m1, m2):
            a.add_message({"id": mid, "from": "bob", "to": "alice", "body": f"msg {mid[:8]}", "kind": "notice", "ts": "2026-12-27T10:00:00+08:00"}, ns="ns1", topic="ns1/t", direction="inbox")
        # 跨席同前缀存在性侧信道：alice 查 bob 收件箱前缀不可见
        m_other = "deadbeef" + "2" * 24; a.add_message({"id": m_other, "from": "bob", "to": "carol", "body": "carol-msg", "kind": "notice", "ts": "2026-12-27T10:00:00+08:00"}, ns="ns1", topic="ns1/t", direction="inbox")
        for mid in (m1, m2):
            a.add_group_message({"id": mid, "from": "bob", "body": f"g {mid[:8]}", "kind": "notice"}, ns="ns1", room="ops")
        # 精确优先 / 多命中 ambiguous_target 带候选 details
        got_exact = a.mcp_get_private("ns1", "alice", m1); expect(got_exact and got_exact["id"] == m1, "精确全 id 未优先命中")
        e_amb = _raises(McpStoreError, lambda: a.mcp_get_private("ns1", "alice", "deadbeef"), "8 位前缀多命中"); expect(e_amb.code == "ambiguous_target" and isinstance((e_amb.details or {}).get("candidates"), list) and len(e_amb.details["candidates"]) >= 2, f"多命中缺 ambiguous_target/候选 details：{e_amb.code} {e_amb.details}")
        expect(a.mcp_get_private("ns1", "alice", m_other) is None, "跨席消息经前缀查询泄漏")
        # EXPLAIN QUERY PLAN：真实方法 trace 全部 SELECT 均零 SCAN 且走索引 USING
        traced: list[str] = []
        def _trace(sql):
            if sql.lstrip().upper().startswith("SELECT"): traced.append(sql)
        a.db.set_trace_callback(_trace)
        try:
            a.mcp_get_private("ns1", "alice", m1[:16]); a.mcp_lookup_private_prefix("ns1", "alice", m1[:16])
            a.mcp_lookup_group_prefix("ns1", m1[:16]); a.mcp_group_fetch_by_vec("inst-home:ns1/ops", {"inst-a": 0})
            a.mcp_pull_group_vec("ns1", "alice", "ops", room_key="inst-home:ns1/ops", advance=False)
        finally: a.db.set_trace_callback(None)
        expect(len(traced) >= 6, f"trace 捕获的前缀/游标 SELECT 过少：{len(traced)}")
        for sql in traced:
            plan = [r[3] for r in a.db.execute("EXPLAIN QUERY PLAN " + sql).fetchall()]; joined = " | ".join(plan)
            expect("SCAN " not in joined and "USING" in joined, f"前缀/向量查询计划出现 SCAN 或未用索引：{sql[:80]} -> {plan}")
        # V-2-2 正文 ack: 的显式 notice 不隐藏、不核销
        ack_body_id = "9" * 32; body_ack = f"ack: {ack_body_id}"
        a.add_message({"id": "8" * 31 + "1", "from": "bob", "to": "alice", "body": body_ack, "kind": "notice", "ts": "2026-12-27T11:00:00+08:00"}, ns="ns1", topic="ns1/t", direction="inbox"); notice_id = "8" * 31 + "1"
        expect(a.mcp_get_private("ns1", "alice", notice_id) is not None, "正文 ack: 的 notice 被 mcp_get_private 隐藏"); notice_id2 = "8" * 31 + "2"
        a.add_message({"id": notice_id2, "from": "bob", "to": "alice", "body": f"ack:{notice_id2}", "kind": "notice", "ts": "2026-12-27T11:01:00+08:00"}, ns="ns1", topic="ns1/t", direction="inbox"); expect(a.mcp_get_private("ns1", "alice", notice_id2) is not None, "无空格 ack:<hex> 正文的显式 notice 被 _ACK_SQL 误隐藏（kind 守卫失效）")
        expect(confirmed_ids_for_payload({"kind": "notice", "body": f"ack:{notice_id2}", "reply_to": ""}) == [], "无空格 ack:<hex> 正文的显式 notice 触发核销"); expect(any(x["id"] == notice_id for x in a.mcp_list_private("ns1", "alice", since_ts=None, limit=50)), "正文 ack: 的 notice 被 mcp_list_private 隐藏")
        q_items, q_tot = a.mcp_query_messages("ns1", "alice", since_ts=None, include_read=True, limit=50); expect(any(x["id"] == notice_id for x in q_items), "正文 ack: 的 notice 被 mcp_query_messages 隐藏")
        expect(a.mcp_unread_private("ns1", "alice", since_ts="", limit=50)[1] >= 3, "notice 未计入未读"); n_payload = {"id": "7" * 32, "from": "bob", "from_ns": "ns1", "kind": "notice", "body": body_ack}
        expect(confirmed_ids_for_payload(n_payload) == [] and replied_ids_for_payload(n_payload) == [], "notice 正文 ack: 触发核销 id 判据")
        # mcp_outbox 入站三元组核销（经 webui_delivery 挂点）与第三方冒充拒绝
        orig_mid = "a" * 32; a.mcp_outbox_add(orig_mid, instance="local", ns="ns1", seat_id="alice", recipient="ns1/bob", kind="notice", sent_at="2026-12-27T10:00:00+08:00", recipient_instance="inst-b", recipient_ns="ns1", recipient_seat="bob")
        fake_self = SimpleNamespace(archive=a)
        # 第三方 seat 冒充
        wd.DeliveryMixin._settle_mcp_outbox_inbound(fake_self, { "id": "1" * 32, "kind": "ack", "ack_for": [orig_mid], "from": "mallory", "from_ns": "ns1", "origin_instance": "inst-b", "body": "ack"})
        # 第三方 instance 冒充（同 seat/ns 不同 origin_instance）
        wd.DeliveryMixin._settle_mcp_outbox_inbound(fake_self, { "id": "2" * 32, "kind": "ack", "ack_for": [orig_mid], "from": "bob", "from_ns": "ns1", "origin_instance": "inst-evil", "body": "ack"})
        # notice 正文 ack: 不触发核销
        wd.DeliveryMixin._settle_mcp_outbox_inbound(fake_self, { "id": "3" * 32, "kind": "notice", "from": "bob", "from_ns": "ns1", "origin_instance": "inst-b", "body": f"ack:{orig_mid}"}); r0 = a.db.execute("SELECT confirmed_at, replied_at FROM mcp_outbox WHERE msg_id=?", (orig_mid,)).fetchone()
        expect(r0 == (None, None), f"冒充或 notice 消息错误核销了 mcp_outbox：{r0}")
        # 目标本人合法 ack（from_ns 缺失的坏结构也不核销）
        wd.DeliveryMixin._settle_mcp_outbox_inbound(fake_self, { "id": "4" * 32, "kind": "ack", "ack_for": [orig_mid], "from": "bob", "origin_instance": "inst-b", "body": "ack"}); expect(a.db.execute("SELECT confirmed_at FROM mcp_outbox WHERE msg_id=?", (orig_mid,)).fetchone()[0] is None, "缺 from_ns 的 v2 ack 被错误核销")
        wd.DeliveryMixin._settle_mcp_outbox_inbound(fake_self, { "id": "5" * 32, "kind": "ack", "ack_for": [orig_mid], "from": "bob", "from_ns": "ns1", "origin_instance": "inst-b", "body": "ok"}); r1 = a.db.execute("SELECT confirmed_at, replied_at FROM mcp_outbox WHERE msg_id=?", (orig_mid,)).fetchone()
        expect(r1[0] is not None and r1[1] is None, f"合法 ack 未写 confirmed_at 或误写 replied_at：{r1}")
        # 合法业务回信写 replied_at + reply_msg_id 首写不覆盖
        rep1, rep2 = "b1" * 16, "b2" * 16
        for rid in (rep1, rep2):
            wd.DeliveryMixin._settle_mcp_outbox_inbound(fake_self, { "id": rid, "kind": "reply", "reply_to": orig_mid, "from": "bob", "from_ns": "ns1", "origin_instance": "inst-b", "body": "re"})
        r2 = a.db.execute("SELECT reply_msg_id FROM mcp_outbox WHERE msg_id=?", (orig_mid,)).fetchone(); expect(r2[0] == rep1, f"replied_at/reply_msg_id 首写未保留：{r2}")
        # v2 群路径废除 not from_ns 伪自发：from_ns 缺失不判自发也不核销，合法非自发才核销
        g_out = "c" * 32; a.mcp_outbox_add(g_out, instance="inst-a", ns="ns1", seat_id="alice", recipient="group:ops", kind="notice", room="ops", sent_at="t")
        r_g = a.mcp_outbox_settle_inbound({"id": "d" * 32, "kind": "reply", "reply_to": g_out, "from": "bob", "room": "ops"}); expect(r_g["replied"] == 0, "缺 from_ns 群消息被当作有效回信核销")
        r_g2 = a.mcp_outbox_settle_inbound({"id": "d" * 32, "kind": "reply", "reply_to": g_out, "from": "bob", "from_ns": "ns1", "origin_instance": "inst-a", "room": "ops"}); expect(r_g2["replied"] == 1, "合法群回信未核销 group mcp_outbox")
        g_out2 = "c2" * 16; a.mcp_outbox_add(g_out2, instance="inst-a", ns="ns1", seat_id="alice", recipient="group:ops", kind="notice", room="ops", sent_at="t")
        for gbad in ({"from": "bob", "from_ns": "ns1", "origin_instance": "inst-a"}, {"from": "mallory", "from_ns": "ns1", "origin_instance": "inst-a", "room": "other"}, {"from": "bob", "from_ns": "ns1", "origin_instance": "inst-evil", "room": "ops"}, {"from": "alice", "from_ns": "ns1", "origin_instance": "inst-a", "room": "ops"}):
            gs = a.mcp_outbox_settle_inbound({"id": "e" * 32, "kind": "reply", "reply_to": g_out2, **gbad}); expect(gs["replied"] == 0 and gs["confirmed"] == 0, f"群冒充/缺 room/异实例/自发核销了 group outbox：{gbad}")
        assert outbox_settlement_action({"kind": "notice", "body": f"ack:{orig_mid}", "from": "bob", "from_ns": "ns1"}, {}) is None
        _settled = []
        class _SettleGw:
            _settle_group_reply = lambda self, p: None
            hub = SimpleNamespace(publish=lambda *a: None)
            wake = None
            def __init__(self, new_flag):
                self.new_flag = new_flag
                self.archive = SimpleNamespace(add_group_message=lambda p, **kw: (self.new_flag, None))
            def _split_topic(self, t): return "ns1", "groups/ops/messages"
            def _settle_mcp_outbox_inbound(self, p): _settled.append(p)
        _gp = {"id": "9" * 32, "kind": "ack", "from": "bob", "from_ns": "ns1", "body": "x"}
        for _flag in (True, False):
            wd.DeliveryMixin._on_message_inner(_SettleGw(_flag), None, None, SimpleNamespace(
                topic="v2/local/ns1/groups/ops/messages", payload=json.dumps(_gp).encode()))
        expect(_settled == [_gp], f"webui_delivery._on_message_inner 未接入 mcp_outbox 入站核销：{_settled}")
        # V-2-3 origin_seq 先去重再发号 + 慢实例迟到 + 同 origin 交错 + room_key 隔离
        rk1, rk2 = "inst-home:ns1/fed", "inst-other:ns1/fed"; id_a1 = "10" * 16
        is_new_a, _ = a.add_group_message({"id": id_a1, "from": "u", "from_ns": "ns1", "body": "a1", "ts_ms": 1000, "origin_instance": "inst-a"}, ns="ns1", room="fed", room_key=rk1)
        for k in (2, 3):
            a.add_group_message({"id": f"{k}" * 32, "from": "u", "from_ns": "ns1", "body": f"a{k}", "ts_ms": 1000 + k, "origin_instance": "inst-a"}, ns="ns1", room="fed", room_key=rk1)
        # 消费端先拉到 inst-a 进度 3（推进游标）
        items_p1, vec1 = a.mcp_pull_group_vec("ns1", "me", "fed", room_key=rk1); expect(is_new_a and len(items_p1) == 3 and vec1.get("inst-a") == 3, f"首次向量拉取异常：{len(items_p1)} {vec1}")
        # 游标推进后慢实例 inst-slow 的首条消息才迟到（同 origin 内此前已被消费过 seq=1，现在到达的是发件方早期 seq 对应的新入域消息）
        a.add_group_message({"id": "20" * 16, "from": "u", "from_ns": "ns1", "body": "slow-late-1", "ts_ms": 500, "origin_instance": "inst-slow"}, ns="ns1", room="fed", room_key=rk1)
        # 重投 id_a1：先去重不再发号（计数器不增）
        cnt_before = a.db.execute("SELECT next_seq FROM origin_seq_counters WHERE room_key=? AND origin_instance=?", (rk1, "inst-a")).fetchone()[0]; is_new_dup, row_dup = a.add_group_message({"id": id_a1, "from": "u", "from_ns": "ns1", "body": "tamper", "ts_ms": 9999, "origin_instance": "inst-a"}, ns="ns1", room="fed", room_key=rk1)
        cnt_after = a.db.execute("SELECT next_seq FROM origin_seq_counters WHERE room_key=? AND origin_instance=?", (rk1, "inst-a")).fetchone()[0]; expect(is_new_dup is False and cnt_before == cnt_after and row_dup.get("body") == "a1", f"重投去重/发号顺序错误：is_new={is_new_dup} cnt {cnt_before}->{cnt_after} body={row_dup.get('body')}")
        # inst-slow 连续交错再入域 3 条（origin_seq 按入域顺序 1,2,3 严格递增）
        for k in (2, 3):
            a.add_group_message({"id": f"{k}{'2' * 31}"[-32:], "from": "u", "from_ns": "ns1", "body": f"slow-{k}", "ts_ms": 400 + k, "origin_instance": "inst-slow"}, ns="ns1", room="fed", room_key=rk1)
        # 不同 room_key 同 ns/room 混入干扰
        a.add_group_message({"id": "ee" * 16, "from": "u", "from_ns": "ns1", "body": "other-room-key", "origin_instance": "inst-other"}, ns="ns1", room="fed", room_key=rk2); items_p2, vec2 = a.mcp_pull_group_vec("ns1", "me", "fed", room_key=rk1)
        bodies2 = sorted(x["body"] for x in items_p2 if x["origin_instance"] == "inst-slow"); expect(bodies2 == ["slow-2", "slow-3", "slow-late-1"], f"慢实例迟到消息漏拉：{bodies2}")
        expect("other-room-key" not in {x["body"] for x in items_p2}, "异 room_key 消息混入同一群流"); expect(vec2.get("inst-a") == 3 and vec2.get("inst-slow") == 3, f"vec 游标回退/推进异常：{vec2}")
        # 二次拉取无重复；vec 单调不回退且不改入参
        items_p3, _ = a.mcp_pull_group_vec("ns1", "me", "fed", room_key=rk1); expect(items_p3 == [], f"游标推进后重复拉到已交付消息：{items_p3}")
        base_v = {"inst-a": 5}; nv = advance_vec(base_v, "inst-a", 2)
        expect(nv == {"inst-a": 5} and base_v == {"inst-a": 5}, "advance_vector_cursor 回退或改入参"); expect(group_sort_key(10, "inst-b", "b" * 32) < group_sort_key(11, "inst-a", "a" * 32), "group_sort_key 全序异常")
        expect(a.mcp_group_cursor_vec("ns1", "me", "fed") == vec2, "mcp_group_cursor.vec_json 未持久化向量游标")
        # V-2-4 批67 D-2=A：批量标读归属与幂等、_mcp_prune/_mcp_prune_ns 零 mcp_ack_tokens SQL、14 码保留
        from v2_contract import V2_ERROR_CATALOG
        from webui_archive import Archive as _FreshArchive, CURRENT_SCHEMA_VERSION as _CSV
        import webui_mcp_tools as _wmt
        expect(len(V2_ERROR_CATALOG) == 14 and V2_ERROR_CATALOG["invalid_ack_token"]["http_status"] == 422
               and V2_ERROR_CATALOG["ambiguous_target"]["http_status"] == 409, "14 错误码目录元数据漂移")
        expect(not hasattr(a, "mcp_issue_ack_token") and not hasattr(a, "mcp_apply_ack_token"),
               "archive 仍残留 mcp_issue/apply_ack_token 方法")
        pair_mid = "3" * 32
        a.add_message({"id": pair_mid, "from": "bob", "to": "batchu", "body": "b", "kind": "notice",
                       "ts": "2026-12-27T12:00:00+08:00"}, ns="ns1", topic="ns1/t", direction="inbox")
        db_o = a.db.execute("SELECT origin_instance FROM messages WHERE msg_id=?", (pair_mid,)).fetchone()[0]
        n1 = a.mcp_mark_read_batch("ns1", "batchu", [(db_o, pair_mid)])
        n2 = a.mcp_mark_read_batch("ns1", "batchu", [(db_o, pair_mid)])
        n_cross = a.mcp_mark_read_batch("ns1", "otheru", [(db_o, pair_mid)])
        expect(n1 == [(pair_mid, db_o)] and n2 == [] and n_cross == [],
               f"批量标读 rowcount>0 幂等/跨席归属异常：{n1} {n2} {n_cross}")
        # v3 迁移后新旧库均无 mcp_ack_tokens 表，_mcp_prune/_mcp_prune_ns 零报错
        a._mcp_prune("2000-01-01T00:00:00+08:00"); a._mcp_prune_ns("ns1")
        leg_db = root / "legacy-ack" / "archive.db"; leg_db.parent.mkdir(parents=True, exist_ok=True)
        _v1_archive_db(leg_db, with_from_ns=True, user_version=1)
        la = wa.Archive(leg_db)
        try:
            expect("mcp_ack_tokens" not in {r[0] for r in la.db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
                   and la.db.execute("PRAGMA user_version").fetchone()[0] == 3 and la.db.execute("SELECT COUNT(*) FROM mcp_agents").fetchone()[0] == 1, "v1 迁移库残留 mcp_ack_tokens/uv!=3/丢行")
            la._mcp_prune("2099-01-01T00:00:00+08:00"); la._mcp_prune_ns("ns1")
        finally:
            la.close()
        # 新库：不建 mcp_ack_tokens、uv=3、_mcp_prune/_mcp_prune_ns/bus_doctor 均无 no such table
        fdir = Path(tempfile.mkdtemp(prefix="b63-fresh-uv3-"))
        fa = _FreshArchive(fdir / "fresh.db")
        try:
            ftabs = {r[0] for r in fa.db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            fuv = int(fa.db.execute("PRAGMA user_version").fetchone()[0])
            expect(_CSV == 3 and fuv == 3 and "mcp_ack_tokens" not in ftabs,
                   f"新库不应建 mcp_ack_tokens 或 uv!=3：uv={fuv}")
            fa._mcp_prune("2000-01-01T00:00:00+08:00"); fa._mcp_prune_ns("ns1")
            fa.upsert_seat("ns1", "freshu", "card", '{"name":"freshu"}'); fa.mcp_agent_allow("ns1", "freshu")
            gw_f = SimpleNamespace(archive=fa, instance_id="local", wake=None, hub=None,
                                   args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883),
                                   connected=None, _client=None, mcp_coldstart_window=3600.0, _hidden_ns=set())
            _orig_br = _wmt._broker_ok; _wmt._broker_ok = lambda g: True
            try:
                pd_f, ed_f = _wmt.dispatch_cloud_tool(gw_f, {}, "bus_doctor", {"agent": "ns1/freshu"})
            finally:
                _wmt._broker_ok = _orig_br
            expect(not ed_f and pd_f.get("ok") is True and "federation" not in pd_f, f"新库 bus_doctor 异常：{pd_f}")
        finally:
            fa.close()
            shutil.rmtree(fdir, ignore_errors=True)
    finally: a.close()

def _red_anchors(root: Path) -> None:
    """7 组真红锚：破坏被测守卫必在变异体上复现缺陷，原模块/原类保持绿。"""
    import instance_store as ist
    import msg_semantics as ms
    import webui_archive as wa
    import webui_mcp_archive as wma
    code_dir = Path(__file__).resolve().parents[4] / "code"
    # 红锚 1：删除 instance_store 文件严格校验 ⇒ 损坏文件被静默接受（原实现必抛）
    mut1 = _mut_ast((code_dir / "instance_store.py").read_text(encoding="utf-8"),
                    lambda n: isinstance(n, ast.If) and any(
                        isinstance(x, ast.Call) and isinstance(x.func, ast.Attribute)
                        and x.func.attr == "fullmatch" for x in ast.walk(n.test)))
    ns1: dict = {"__name__": "b63_mut_instance_store", "__file__": str(code_dir / "instance_store.py")}
    exec(compile(mut1, "<b63-mut-1>", "exec"), ns1); bad_d = root / "red1"
    bad_d.mkdir(parents=True, exist_ok=True); (bad_d / "instance-id").write_text("totally-corrupt\n", encoding="utf-8")
    mut_out = ns1["read_instance_id"](bad_d); expect(mut_out == "totally-corrupt\n", "红锚 1 变异未复现损坏文件放行缺陷")
    _raises(ist.InstanceIdError, lambda: ist.read_instance_id(bad_d), "红锚 1 还原后原函数仍放行损坏文件")
    # 红锚 2：去掉 mcp_outbox 发送方三元组相等校验 ⇒ 第三方冒充 ack 被接受（原实现必拒）
    def _sender_triple(n):
        return (isinstance(n, ast.If) and isinstance(n.test, ast.Compare)
                and any(isinstance(op, ast.NotEq) for op in n.test.ops)
                and any(isinstance(c, ast.Tuple)
                        and [e.id for e in c.elts if isinstance(e, ast.Name)] == ["s_inst", "s_ns", "s_seat"]
                        for c in [n.test.left, *n.test.comparators]))
    mut2 = _mut_ast((code_dir / "msg_semantics.py").read_text(encoding="utf-8"), _sender_triple)
    ns2: dict = {"__name__": "b63_mut_msg_semantics", "__file__": str(code_dir / "msg_semantics.py")}
    exec(compile(mut2, "<b63-mut-2>", "exec"), ns2); spoof = {"id": "e" * 32, "kind": "ack", "ack_for": ["f" * 32], "from": "mallory", "from_ns": "ns", "origin_instance": "inst-b"}
    row = {"msg_id": "f" * 32, "instance": "inst-a", "recipient": "ns/bob", "recipient_instance": "inst-b", "recipient_ns": "ns", "recipient_seat": "bob", "ns": "ns", "seat_id": "alice"}; expect(ms.outbox_settlement_action(spoof, row) is None, "红锚 2 基线原函数未拒第三方冒充")
    mut_out2 = ns2["outbox_settlement_action"](spoof, row); expect(mut_out2 is not None and mut_out2[0] == "ack", "红锚 2 变异未复现第三方冒充核销缺陷")
    expect(ms.outbox_settlement_action(spoof, row) is None, "红锚 2 全局状态被污染")
    # 红锚 3：破坏 _ACK_SQL 的 `m.kind <> 'ack'` 守卫 ⇒ 正文 ack: 的 notice 被隐藏（原类可见）
    real_ack_sql = wma.McpArchiveMixin._ACK_SQL; _ap = real_ack_sql.split("COALESCE(m.kind, '') != ''")
    expect(len(_ap) == 2, "红锚 3 _ACK_SQL 结构锚失效"); mut_ack_sql = "0=1".join(_ap)
    expect(mut_ack_sql != real_ack_sql, "红锚 3 _ACK_SQL 变异未生效")
    class _NoKindGuardArchive(wa.Archive):
        _ACK_SQL = mut_ack_sql
    mid_n = "7" * 32; base_arc = wa.Archive(root / "red3-base.db")
    mut_arc = _NoKindGuardArchive(root / "red3-mut.db")
    try:
        msg = {"id": mid_n, "from": "bob", "to": "alice", "body": f"ack:{mid_n}", "kind": "notice", "ts": "t"}; base_arc.add_message(msg, ns="ns", topic="t", direction="inbox")
        mut_arc.add_message(dict(msg), ns="ns", topic="t", direction="inbox"); expect(base_arc.mcp_get_private("ns", "alice", mid_n) is not None, "红锚 3 基线 notice 不可见")
        expect(mut_arc.mcp_get_private("ns", "alice", mid_n) is None, "红锚 3 变异未复现 notice 误隐藏"); expect(base_arc.mcp_get_private("ns", "alice", mid_n) is not None, "红锚 3 还原对照后基线异常")
    finally:
        base_arc.close(); mut_arc.close()
    # 红锚 4：破坏 mcp_idempotency_run_once 失败释放占位 DELETE ⇒ 首次失败后永久锁死重试超时（原类可重试成功）
    class _NoReleaseArchive(wa.Archive):
        def _mcp_idem_release_pending(self, key):
            return None
    m_arc = _NoReleaseArchive(root / "red4-mut.db"); r_arc = wa.Archive(root / "red4-real.db")
    try:
        def _fail():
            raise RuntimeError("publish boom")
        _raises(RuntimeError, lambda: m_arc.mcp_idempotency_run_once("l", "n", "s", "k1", _fail), "红锚 4 首败抛出"); e_lock = _raises(wma.McpStoreError, lambda: m_arc.mcp_idempotency_run_once( "l", "n", "s", "k1", lambda: ("1" * 32, {"ok": True}), wait_timeout_s=0.25), "红锚 4 变异未复现永久锁死")
        expect(e_lock.code == "broker_unavailable", f"红锚 4 超时错误码异常：{e_lock.code}")
        # 原类同样先失败后重试立即成功
        _raises(RuntimeError, lambda: r_arc.mcp_idempotency_run_once("l", "n", "s", "k1", _fail), "红锚 4 原类首败抛出"); ok_r = r_arc.mcp_idempotency_run_once("l", "n", "s", "k1", lambda: ("2" * 32, {"ok": True, "msg_id": "2" * 32}))
        expect(ok_r["msg_id"] == "2" * 32, "红锚 4 原类失败后重试未成功")
    finally:
        m_arc.close(); r_arc.close()

def _leg_rework_regressions(root: Path) -> None:
    """主裁 T1 返工 P1-2..7 + P2-1..3 定向回归（全部直连真 `Archive`/`msg_semantics`，无假键 mock）。"""
    import msg_semantics as ms
    import webui_archive as wa
    import webui_delivery as wd
    from datetime import datetime
    from common_config import now_iso
    from webui_mcp_archive import McpStoreError
    c = wa.Archive(root / "rework" / "t1.db", instance_id="inst-local01")
    try:
        # P1-2：lookup 返回 origin_instance；跨 origin 同 msg_id（含全 32hex）不折叠，candidates 含来源
        same_mid, grp_mid = "cafebabe" * 4, "beefcafe" * 4
        for o in ("inst-a", "inst-b"):
            expect(c.add_message({"id": same_mid, "from": "bob", "to": "me", "body": o}, ns="ns1", topic="t", direction="inbox", origin_instance=o), f"{o} 私信写入失败"); c.add_group_message({"id": grp_mid, "from": "bob", "body": o}, ns="ns1", room="ops", origin_instance=o)
        expect(c.add_message({"id": "12345678" * 4, "from": "bob", "to": "me", "body": "u"}, ns="ns1", topic="t", direction="inbox", origin_instance="inst-b"), "唯一私信写入失败"); ru = c.mcp_lookup_private_prefix("ns1", "me", "12345678")
        expect(ru and ru.get("origin_instance") == "inst-b" and ru.get("msg_id") == "12345678" * 4 and ru.get("from_id") == "bob", f"lookup_private 键/值不符 T2 契约：{ru}")
        for fn in (lambda: c.mcp_lookup_private_prefix("ns1", "me", same_mid), lambda: c.mcp_lookup_private_prefix("ns1", "me", same_mid[:8]), lambda: c.mcp_get_private("ns1", "me", same_mid)):
            e = _raises(McpStoreError, fn, "跨来源同 msg_id 未报歧义"); cands = (e.details or {}).get("candidates") or []
            expect(e.code == "ambiguous_target" and len(cands) == 2 and {x.get("origin_instance") for x in cands if isinstance(x, dict)} == {"inst-a", "inst-b"}, f"跨 origin 歧义 candidates 未含来源：{e.code} {e.details}")
        eg = _raises(McpStoreError, lambda: c.mcp_lookup_group_prefix("ns1", grp_mid), "群跨 origin 同 msg_id 未报歧义"); expect(eg.code == "ambiguous_target" and len(eg.details["candidates"]) == 2, f"群跨 origin candidates 异常：{eg.details}")
        # P1-7：数据层直调拒 7 位 hex/大写 hex/>32 hex；兼容非 hex 旧串；极端 Unicode 不 chr() 溢出
        for fn in (lambda b: c.mcp_get_private("ns1", "me", b), lambda b: c.mcp_lookup_private_prefix("ns1", "me", b), lambda b: c.mcp_lookup_group_prefix("ns1", b)):
            for bad in ("1234567", "ABCDEF12", "a" * 33):
                expect(_raises(McpStoreError, lambda: fn(bad), f"数据层未拒 {bad[:8]}").code == "invalid_args", f"数据层错误码非 invalid_args：{bad}")
        expect(c.mcp_get_private("ns1", "me", "legacy-nonhex-id") is None and c.mcp_lookup_group_prefix("ns1", "旧串-非hex") is None, "非 hex 旧串兼容查询被误拒"); plo, phi = ms.prefix_bounds("\U0010ffff\U0010ffff")
        expect(plo == "\U0010ffff\U0010ffff" and phi is None and c.mcp_get_private("ns1", "me", "legacy-\U0010ffff") is None, "U+10FFFF 前缀未安全处理")
        # P1-3：本地实例 origin 统一 + 远端/本地 outbox ack/reply 核销双路径 + 迁移 inst 回填
        ml = "11" * 16; c.add_message({"id": ml, "from": "bob", "to": "me", "body": "local-no-o"}, ns="ns1", topic="t", direction="inbox")
        expect(c.db.execute("SELECT origin_instance FROM messages WHERE msg_id=?", (ml,)).fetchone()[0] == "inst-local01", "本地 add_message 未落 self.instance_id"); om_r, om_l1, om_l2, om_r2 = "21" * 16, "22" * 16, "23" * 16, "24" * 16
        for om, rc in ((om_r, "inst-b:ns1/bob"), (om_l1, "ns1/peer"), (om_l2, "ns1/peer"), (om_r2, "inst-b:ns1/bob")):
            c.mcp_outbox_add(om, instance="inst-local01", ns="ns1", seat_id="me", recipient=rc, kind="notice", sent_at="t")
        expect(tuple(c.db.execute("SELECT recipient_instance, recipient_ns, recipient_seat FROM mcp_outbox WHERE msg_id=?", (om_r,)).fetchone()) == ("inst-b", "ns1", "bob"), "mcp_outbox_add 未正确解析远端 <instance>:<ns>/<seat>"); expect(c.db.execute("SELECT recipient_instance FROM mcp_outbox WHERE msg_id=?", (om_l1,)).fetchone()[0] == "inst-local01", "无显式来源 outbox 未落本实例")
        ra = c.mcp_outbox_settle_inbound({"id": "31" * 16, "kind": "ack", "ack_for": [om_r], "from": "bob", "from_ns": "ns1", "origin_instance": "inst-b"}); expect(ra["confirmed"] == 1, f"远端合法 ack 未核销 outbox：{ra}")
        rr = c.mcp_outbox_settle_inbound({"id": "34" * 16, "kind": "reply", "reply_to": om_r2, "from": "bob", "from_ns": "ns1", "origin_instance": "inst-b", "body": "re"}); expect(rr["replied"] == 1, f"远端合法 reply 未核销 outbox：{rr}")
        la = c.mcp_outbox_settle_inbound({"id": "32" * 16, "kind": "ack", "ack_for": [om_l1], "from": "peer", "from_ns": "ns1"}); expect(la["confirmed"] == 1, f"本地无 origin_instance ack 未按本实例核销：{la}")
        lr = c.mcp_outbox_settle_inbound({"id": "33" * 16, "kind": "reply", "reply_to": om_l2, "from": "peer", "from_ns": "ns1"}); expect(lr["replied"] == 1, f"本地无 origin_instance reply 未按本实例核销：{lr}")
        pmig = root / "rework" / "mig-inst.db"; _v1_archive_db(pmig, with_from_ns=False)
        raw = sqlite3.connect(str(pmig)); ds.raw_sql(raw, "INSERT INTO mcp_outbox (msg_id, instance, ns, seat_id, recipient, kind, sent_at, created_at) VALUES ('om-v1-r','inst-local99','ns1','me','inst-b:ns1/bob','notice','t','t')", reason="legacy-mcp-outbox-seed")
        raw.close()
        am = wa.Archive(pmig, instance_id="inst-local99")
        try:
            expect({r[0] for r in am.db.execute("SELECT DISTINCT origin_instance FROM messages")} == {"inst-local99"} and {r[0] for r in am.db.execute("SELECT DISTINCT instance_id FROM seats")} == {"inst-local99"}, "迁移未按 inst 参数回填 messages.origin_instance/seats.instance_id")
            expect(tuple(am.db.execute("SELECT recipient_instance, recipient_ns, recipient_seat FROM mcp_outbox WHERE msg_id='om-v1-r'").fetchone()) == ("inst-b", "ns1", "bob"), "迁移 mcp_outbox 目标三元组未回填")
        finally: am.close()
        # 快照已存在且库已 v2 后再次调快照函数也不覆写纯 v1 备份
        bak_p = pmig.with_name(pmig.name + ".pre-v2.bak")
        from webui_archive_migrate import create_pre_v2_snapshot
        bh0 = hashlib.sha256(bak_p.read_bytes()).hexdigest(); create_pre_v2_snapshot(pmig)
        expect(hashlib.sha256(bak_p.read_bytes()).hexdigest() == bh0, "已迁移 v2 库再次快照时覆写了唯一纯 v1 备份")
        # P1-4：默认 room_key 规范派生、独立计数、默认 pull 同口径、空 room_key 旧行不跨房混流、游标异键隔离
        for rm, bid in (("rk-r1", "41" * 16), ("rk-r2", "42" * 16)):
            c.add_group_message({"id": bid, "from": "u", "body": "first-" + rm}, ns="ns1", room=rm)
        rows_r = c.db.execute("SELECT room, room_key, origin_seq FROM group_messages WHERE room IN ('rk-r1','rk-r2') ORDER BY room").fetchall(); expect([tuple(r) for r in rows_r] == [("rk-r1", "inst-local01:ns1/rk-r1", 1), ("rk-r2", "inst-local01:ns1/rk-r2", 1)], f"默认 room_key 派生/计数器隔离失败：{rows_r}")
        items_def, _ = c.mcp_pull_group_vec("ns1", "cur-def", "rk-r1"); expect([x["body"] for x in items_def] == ["first-rk-r1"], f"默认 mcp_pull_group_vec 与 add_group_message room_key 不同口径：{items_def}")
        lg1, lg2 = "43" * 16, "44" * 16
        for bid, rm in ((lg1, "rk-l1"), (lg2, "rk-l2")):
            c.add_group_message({"id": bid, "from": "u", "body": "legacy-" + rm}, ns="ns1", room=rm, origin_instance="inst-b")
        ds.raw_sql(c.db, "UPDATE group_messages SET room_key='' WHERE msg_id IN (?, ?)", (lg1, lg2), reason="dirty-empty-room-key")
        pl1, _ = c.mcp_pull_group_vec("ns1", "cur-lg1", "rk-l1", room_key="inst-b:ns1/rk-l1"); expect("legacy-rk-l1" in {x["body"] for x in pl1} and "legacy-rk-l2" not in {x["body"] for x in pl1}, f"room_key='' 旧行兼容/不混流失败：{[x['body'] for x in pl1]}")
        c.add_group_message({"id": "45" * 16, "from": "u", "body": "in-rk-a"}, ns="ns1", room="rk-iso", room_key="rk-A"); c.mcp_ensure_group_cursor("ns1", "cur-iso", "rk-iso", 3600.0, room_key="rk-A")
        _raises(McpStoreError, lambda: c.mcp_ensure_group_cursor("ns1", "cur-iso", "rk-iso", 3600.0, room_key="rk-B"), "异 room_key ensure 游标未拒"); c.mcp_pull_group_vec("ns1", "cur-iso", "rk-iso", room_key="rk-A")
        vec_pre = c.mcp_group_cursor_vec("ns1", "cur-iso", "rk-iso"); _raises(McpStoreError, lambda: c.mcp_pull_group_vec("ns1", "cur-iso", "rk-iso", room_key="rk-B"), "异 room_key pull 同游标未拒")
        expect(c.mcp_group_cursor_vec("ns1", "cur-iso", "rk-iso") == vec_pre and vec_pre.get("inst-local01") == 1, "异 room_key 污染了游标 vec")
        # P1-5：add_message/add_group_message 返回 False 不核销 + _confirm v2 三元组校验
        settle_calls = []; arc_stub = SimpleNamespace(add_message=lambda *a, **k: False, add_group_message=lambda *a, **k: (False, None))
        fake_gw = SimpleNamespace(archive=arc_stub, last_update="", _split_topic=lambda t: ((__import__("webui_topic_helpers").split_business_topic(t))), _settle_mcp_outbox_inbound=lambda p: settle_calls.append(p), _maybe_ack_inbox=lambda *a: None, hub=SimpleNamespace(publish=lambda *a: None), pool={}, public_ns="public", wake=None)
        wd.DeliveryMixin._on_message_inner(fake_gw, None, None, SimpleNamespace(topic="v2/local/ns1/tasks/alice/inbox", payload=json.dumps({"id": "51" * 16, "from": "bob", "to": "alice", "body": "x"}).encode())); wd.DeliveryMixin._on_message_inner(fake_gw, None, None, SimpleNamespace(topic="v2/local/ns1/groups/ops/messages", payload=json.dumps({"id": "52" * 16, "from": "bob", "from_ns": "ns1", "chat": "group", "room": "ops", "body": "g"}).encode()))
        expect(settle_calls == [], f"add_message/add_group_message 返回 False 仍执行了核销：{settle_calls}"); dbp = sqlite3.connect(":memory:")
        dbp.execute("CREATE TABLE pending_outbox (msg_id TEXT PRIMARY KEY, recipient TEXT, confirmed_at TEXT, replied_at TEXT, reply_msg_id TEXT)")
        for pair in (("m-p1", "inst-b:ns1/bob"), ("m-p2", "group:ops")):
            ds.raw_sql(dbp, "INSERT INTO pending_outbox (msg_id, recipient) VALUES (?, ?)", pair,
                       reason="pending-outbox-fake-store")
        class _PStore:
            def __init__(self): self.db, self._lock = dbp, threading.Lock()
            def confirm_pending(self, ids):
                for i in ids:
                    ds.raw_sql(self.db, "UPDATE pending_outbox SET confirmed_at='now' WHERE msg_id=? AND confirmed_at IS NULL", (i,), reason="pending-outbox-fake-confirm")
                return len(ids)
            def mark_replied(self, pairs): return len(pairs)
        pst = _PStore(); fake_c = SimpleNamespace(public_ns="public", instance_id="inst-local01", pool={"public": SimpleNamespace(store=pst)}, _pending_ns=lambda m: "ns1", _log_event=lambda *a: None, hub=SimpleNamespace(publish=lambda *a: None))
        bad_ack = {"kind": "ack", "ack_for": ["m-p1"], "from": "mallory", "from_ns": "ns1", "origin_instance": "inst-b"}; wd.DeliveryMixin._confirm(fake_c, "public", ["m-p1"], "delivered", payload=bad_ack)
        wd.DeliveryMixin._confirm(fake_c, "public", ["m-p2"], "delivered", payload={"kind": "reply", "reply_to": "m-p2", "from": "bob", "from_ns": "ns1", "origin_instance": "inst-local01"}); expect(dbp.execute("SELECT SUM(confirmed_at IS NOT NULL) FROM pending_outbox").fetchone()[0] == 0, "_confirm v2 未拒第三方私信/缺 room 群 ack")
        wd.DeliveryMixin._confirm(fake_c, "public", ["m-p1"], "delivered", payload={"kind": "ack", "ack_for": ["m-p1"], "from": "bob", "from_ns": "ns1", "origin_instance": "inst-b"}); expect(dbp.execute("SELECT confirmed_at FROM pending_outbox WHERE msg_id='m-p1'").fetchone()[0] == "now", "_confirm v2 未放行匹配三元组 ack")
        # P1-6：stale pending 立即接管 + 短租约 + dumps/UPDATE 异常清理 pending
        ds.raw_sql(c.db, "INSERT INTO mcp_idempotency (instance, ns, seat_id, client_msg_id, msg_id, result_json, created_at, expires_at, status, updated_at) VALUES ('inst-local01','ns1','me','stale-p','','','t','2000-01-01T00:00:00+08:00','pending',0)", reason="dirty-stale-pending")
        r_st = c.mcp_idempotency_run_once("inst-local01", "ns1", "me", "stale-p", lambda: ("61" * 16, {"ok": True})); expect(r_st.get("ok") is True, "过期 stale pending 未被原子接管")
        seen_exp = []
        def _prod_lease():
            seen_exp.append(c.db.execute("SELECT expires_at FROM mcp_idempotency WHERE client_msg_id='lease-p'").fetchone()[0])
            return ("62" * 16, {"ok": True})
        c.mcp_idempotency_run_once("inst-local01", "ns1", "me", "lease-p", _prod_lease, ttl_s=86400.0, wait_timeout_s=2.0); now_dt = datetime.fromisoformat(now_iso())
        pend_dt, done_dt = datetime.fromisoformat(seen_exp[0]), datetime.fromisoformat(c.db.execute("SELECT expires_at FROM mcp_idempotency WHERE client_msg_id='lease-p'").fetchone()[0]); expect((pend_dt - now_dt).total_seconds() < 600 and (done_dt - now_dt).total_seconds() > 80000, f"pending 未用短租约/done 未用 ttl_s：{pend_dt} {done_dt}")
        _raises(TypeError, lambda: c.mcp_idempotency_run_once("inst-local01", "ns1", "me", "dumps-p", lambda: ("63" * 16, {"bad": object()})), "dumps 失败未抛"); expect(c.db.execute("SELECT COUNT(*) FROM mcp_idempotency WHERE client_msg_id='dumps-p'").fetchone()[0] == 0, "dumps 失败后 pending 占位未清理")
        c.db.execute("CREATE TRIGGER fail_idem_upd BEFORE UPDATE ON mcp_idempotency WHEN NEW.client_msg_id='upd-p' BEGIN SELECT RAISE(ABORT, 'inject-update-fail'); END"); c.db.commit()
        _raises(sqlite3.IntegrityError, lambda: c.mcp_idempotency_run_once("inst-local01", "ns1", "me", "upd-p", lambda: ("64" * 16, {"ok": True})), "UPDATE 失败未抛"); c.db.execute("DROP TRIGGER fail_idem_upd")
        c.db.commit(); expect(c.db.execute("SELECT COUNT(*) FROM mcp_idempotency WHERE client_msg_id='upd-p'").fetchone()[0] == 0, "UPDATE 失败后 pending 占位未清理")
        expect(c.mcp_idempotency_run_once("inst-local01", "ns1", "me", "upd-p", lambda: ("64" * 16, {"ok": True}))["ok"] is True, "UPDATE 失败后重试未成功")
        # P2-1：seats 默认本实例隔离且显式 instance_id 可查远端；P2-2：mark_replied instance 隔离；P2-3：kind=ack 只认结构化
        c.upsert_seat("ns1", "twin", "card", '{"side":"local"}'); c.upsert_seat("ns1", "twin", "card", '{"side":"remote"}', instance_id="inst-b")
        expect(c.get_seat("ns1", "twin", "card") == {"side": "local"} and c.get_seat("ns1", "twin", "card", instance_id="inst-b") == {"side": "remote"}, "get_seat 远端同名席遮蔽本实例"); expect([s for s, k, _ in c.list_seats("ns1") if s == "twin"] == ["twin"] and len([r for r in c.mcp_peer_rows("ns1") if r[0] == "twin"]) == 1, "list_seats/mcp_peer_rows 未过滤远端席")
        c.archive_seat("ns1", "twin", "2999-01-01", "t-arc"); expect(c.is_seat_archived("ns1", "twin") and not c.is_seat_archived("ns1", "twin", instance_id="inst-b"), "archive_seat 跨实例误标")
        c.restore_seat("ns1", "twin"); expect(c.delete_seats("ns1", "twin") == 1 and c.get_seat("ns1", "twin", "card", instance_id="inst-b") == {"side": "remote"}, "delete_seats 跨实例误删")
        om_same = "71" * 16
        for oi in ("inst-a", "inst-b"):
            c.mcp_outbox_add(om_same, instance=oi, ns="ns1", seat_id="me", recipient="ns1/bob", kind="notice", sent_at="t")
        expect(c.mcp_outbox_mark_replied(om_same, "72" * 16, instance="inst-a") and c.db.execute("SELECT COUNT(*) FROM mcp_outbox WHERE msg_id=? AND replied_at IS NOT NULL", (om_same,)).fetchone()[0] == 1, "mark_replied 跨实例误回写"); ack_body_only = {"kind": "ack", "body": f"ack:{om_r}", "from": "bob", "from_ns": "ns1", "origin_instance": "inst-b"}
        expect(ms.confirmed_ids_for_payload(ack_body_only) == [], "显式 kind=ack 仍解析正文 ack:"); expect(ms.confirmed_ids_for_payload({"kind": "ack", "ack_for": ["a" * 32], "body": f"ack:{'b' * 32}"}) == ["a" * 32], "kind=ack 结构化 ack_for 未优先/混入正文")
        om_b = "73" * 16; c.mcp_outbox_add(om_b, instance="inst-local01", ns="ns1", seat_id="me", recipient="inst-b:ns1/bob", kind="notice", sent_at="t")
        expect(c.mcp_outbox_settle_inbound({"id": "74" * 16, "kind": "ack", "body": f"ack:{om_b}", "from": "bob", "from_ns": "ns1", "origin_instance": "inst-b"})["confirmed"] == 0, "入站 kind=ack 正文 ack: 触发了核销")
        # webui_gateway 向 Archive 装配 instance_id：行为断言见 _leg_v1_1 的 Gateway 实例构造段
    finally: c.close()

def _red_anchors_rework(root: Path) -> None:
    import msg_semantics as ms
    import webui_mcp_archive as wma
    import webui_archive as wa
    # 红锚 5：破坏群分支严格 room 校验 ⇒ 缺 room 冒充回信核销成功（原函数必拒）
    mut5 = _mut_ast(Path(ms.__file__).read_text(encoding="utf-8"),
                    lambda n: isinstance(n, ast.If) and isinstance(n.test, ast.BoolOp)
                    and isinstance(n.test.op, ast.Or)
                    and any(isinstance(x, ast.Name) and x.id == "row_room" for x in ast.walk(n.test)),
                    fn_name="outbox_settlement_action")
    ns5 = dict(ms.__dict__); exec(_fn_code(mut5, "outbox_settlement_action"), ns5)
    grow = {"msg_id": "g" * 32, "instance": "inst-a", "seat_id": "alice", "ns": "ns1", "recipient": "group:ops", "room": "ops", "recipient_instance": "inst-a", "recipient_ns": "", "recipient_seat": ""}
    spoof5 = {"id": "r" * 32, "kind": "reply", "reply_to": "g" * 32, "from": "mallory", "from_ns": "ns1", "origin_instance": "inst-a"}; expect(ms.outbox_settlement_action(spoof5, grow) is None and ns5["outbox_settlement_action"](spoof5, grow) is not None, "红锚 5 群冒充红锚未证红/还原未绿")
    # 红锚 6：破坏 _mcp_pick 键的 origin 维度 ⇒ 跨 origin 同 msg_id 折叠不歧义（原类必抛 ambiguous_target）
    mut6 = _mut_ast(Path(wma.__file__).read_text(encoding="utf-8"),
                    lambda n: isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                    and n.func.attr == "setdefault" and n.args
                    and isinstance(n.args[0], ast.Tuple) and len(n.args[0].elts) == 2,
                    fn_name="_mcp_pick")
    ns6 = dict(wma.__dict__); exec(_fn_code(mut6, "_mcp_pick"), ns6)
    class _FlatPickArc(wa.Archive):
        _mcp_pick = staticmethod(ns6["_mcp_pick"])
    ca, mb = _FlatPickArc(root / "ra6-mut.db"), wa.Archive(root / "ra6-base.db")
    try:
        for arc in (ca, mb):
            arc.add_message({"id": "a" * 32, "from": "u", "to": "me", "body": "x"}, ns="n", topic="t", direction="inbox", origin_instance="inst-a"); arc.add_message({"id": "a" * 32, "from": "u", "to": "me", "body": "y"}, ns="n", topic="t", direction="inbox", origin_instance="inst-b")
        expect(ca.mcp_lookup_private_prefix("n", "me", "a" * 32) is not None, "红锚 6 变异未复现跨 origin 折叠"); _raises(wma.McpStoreError, lambda: mb.mcp_lookup_private_prefix("n", "me", "a" * 32), "红锚 6 原类跨 origin 未报歧义")
    finally:
        ca.close(); mb.close()
    # 红锚 7：去掉 hex 短码严格校验 ⇒ 7 位短码直调放行（原函数必拒）
    mut7 = _mut_ast(Path(ms.__file__).read_text(encoding="utf-8"),
                    lambda n: isinstance(n, ast.If) and any(
                        isinstance(x, ast.Call) and isinstance(x.func, ast.Name)
                        and x.func.id == "all" for x in ast.walk(n.test)),
                    fn_name="checked_msg_id_prefix")
    ns7 = dict(ms.__dict__); exec(_fn_code(mut7, "checked_msg_id_prefix"), ns7)
    expect(ns7["checked_msg_id_prefix"]("1234567") == "1234567" and _raises(ValueError, lambda: ms.checked_msg_id_prefix("1234567"), "原函数未拒 7 位 hex") is not None, "红锚 7 7位短码未证红/还原未绿")

def _leg_group_origin_and_kw_filter(root: Path) -> None:
    """微单两项：群 history/after 输出 origin_instance；lookup 可选 origin_instance 在 SQL 层消歧。"""
    import webui_archive as wa
    from webui_mcp_archive import McpStoreError
    a = wa.Archive(root / "s1-tail" / "archive.db", instance_id="inst-a")
    try:
        ga, gb = "8100" * 8, "8200" * 8
        for mid, o in ((ga, "inst-a"), (gb, "inst-b")):
            a.add_group_message({"id": mid, "from": "u", "body": o}, ns="ns1", room="ops", origin_instance=o)
        hist, tot = a.mcp_group_history("ns1", "ops", limit=10)
        aft = a.mcp_group_after_limited("ns1", "ops", 0, 10)
        expect(tot == 2 and len(aft) == 2, "群 history/after 行数异常")
        expect({x.get("origin_instance") for x in hist} == {"inst-a", "inst-b"} and {x.get("origin_instance") for x in aft} == {"inst-a", "inst-b"}, f"群 history/after 未返回正确 origin_instance：{hist} / {aft}")
        # 两异实例同 msg_id：不传 kw 歧义，显式 origin_instance='inst-b' 精确命中
        pmid, gmid = "8300" * 8, "8400" * 8
        for o in ("inst-a", "inst-b"):
            a.add_message({"id": pmid, "from": "bob", "to": "me", "body": o}, ns="ns1", topic="t", direction="inbox", origin_instance=o)
            a.add_group_message({"id": gmid, "from": "bob", "body": o}, ns="ns1", room="ops", origin_instance=o)
        for fn, args in ((a.mcp_lookup_private_prefix, ("ns1", "me", pmid)), (a.mcp_lookup_group_prefix, ("ns1", gmid))):
            e = _raises(McpStoreError, lambda: fn(*args), "同 id 跨来源不传 kw 应歧义")
            expect(e.code == "ambiguous_target" and len(e.details["candidates"]) == 2, f"不传 kw 歧义 details 异常：{e.details}")
        expect(a.mcp_lookup_private_prefix("ns1", "me", pmid, origin_instance="inst-b")["body"] == "inst-b", "私聊 lookup origin_instance kw 未命中 inst-b")
        expect(a.mcp_lookup_group_prefix("ns1", gmid, origin_instance="inst-b")["msg_id"] == gmid, "群 lookup origin_instance kw 未命中")
        expect(a.mcp_lookup_private_prefix("ns1", "me", pmid, origin_instance="inst-nonexistent01") is None, "lookup origin_instance 过滤应返回 None")
        # 不同 msg_id 共享前缀时，SQL 过滤先于 _mcp_pick：inst-b 内唯一可命中，不过 kw 仍歧义
        for mid, o in (("ab12cd34" + "1" * 24, "inst-a"), ("ab12cd34" + "2" * 24, "inst-a"), ("ab12cd34" + "3" * 24, "inst-b")):
            a.add_message({"id": mid, "from": "bob", "to": "me", "body": o}, ns="ns1", topic="t", direction="inbox", origin_instance=o)
        _raises(McpStoreError, lambda: a.mcp_lookup_private_prefix("ns1", "me", "ab12cd34"), "共享前缀不过 kw 应歧义")
        rb = a.mcp_lookup_private_prefix("ns1", "me", "ab12cd34", origin_instance="inst-b")
        expect(rb and rb["msg_id"] == "ab12cd34" + "3" * 24 and rb["origin_instance"] == "inst-b", f"SQL 层 origin 过滤未在 _mcp_pick 前生效：{rb}")
        traced = []
        a.db.set_trace_callback(lambda s: traced.append(s) if s.lstrip().upper().startswith("SELECT") else None)
        try:
            a.mcp_lookup_private_prefix("ns1", "me", "ab12cd34", origin_instance="inst-b")
        finally:
            a.db.set_trace_callback(None)
        for sql in traced:
            plan = " | ".join(r[3] for r in a.db.execute("EXPLAIN QUERY PLAN " + sql).fetchall())
            expect("SCAN " not in plan and "USING" in plan, f"origin 过滤查询未走索引：{plan}")
    finally:
        a.close()


def case_b63_v2_storage_and_identity(env) -> None:
    base = Path(str(getattr(env, "tmp", "") or tempfile.gettempdir())); root = Path(tempfile.mkdtemp(prefix="b63-t1-case-", dir=str(base)))
    t0 = time.monotonic()
    try:
        _leg_v1_1(root); _leg_v1_2()
        _leg_v1_3_v1_4(root); _leg_v2_1_to_2_4(root)
        _leg_rework_regressions(root); _red_anchors(root)
        _red_anchors_rework(root)
        _leg_group_origin_and_kw_filter(root)
    finally: shutil.rmtree(root, ignore_errors=True)
    dt = time.monotonic() - t0; expect(dt <= 4.0, f"b63 存储与身份格墙钟超 ≤4.0s 目标：{dt:.2f}s")
    print(f"[b63-v2-storage-and-identity] V-1-1..V-1-4 + V-2-1..V-2-4 全绿，" f"EXPLAIN 零 SCAN，7 组真红锚证红还原 PASS，实测 {dt:.2f}s")

run = case_b63_v2_storage_and_identity

if __name__ == "__main__":
    import sys
    from matrix.env import Env
    port = int(os.environ.get("B63_T1_PORT", "19863")); env = Env(port, sys.executable)
    try: case_b63_v2_storage_and_identity(env)
    finally: shutil.rmtree(str(env.tmp), ignore_errors=True)
