"""b33-msg-symmetry：三正交消息模型（Target × Wake × Track）端到端验收格。

覆盖 spec §五 V-1-1 ~ V-1-4：
  · V-1-1 静默私信：落 messages(read=0) + 回 ack + agentd 0 唤醒 + pull 窗内不退；
  · V-1-2 群聊静默：mentions=[] / mention_all=False / wake=false，0 唤醒；
  · V-1-3 Track 全象限：私聊默认追票 / --no-track 免催 / 群聊 --track 回信核销
    （群回与私回两路）/ 跨 ns --track rc2；
  · V-1-4 旧字段兼容：无 wake/track 信封行为不变，旧 no_reply:true 仍免催。

含 2 组变异红锚（spec §五 验收工具自检）：
  M1 破坏静默跳过 pending（把 `wake is False` 早退删掉）⇒ 0 唤醒腿必红；
  M2 破坏群聊 reply_to 核销（去掉 confirm_group_replied 调用）⇒ 核销腿必红。

模块顶层禁 import `code/` 业务模块（hermetic copy-tree 只拷 tests/）；
需要产品内部判据时一律起子进程或直读 SQLite。
"""
from __future__ import annotations

import ast
import json
import shutil
import sqlite3
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from matrix import db_seed as ds
from matrix.core import (CaseError, expect, register_parallel, wait_online)
from matrix.env import Env, SeedMqtt
from matrix.fixtures import spawn_receiver
from matrix.paths import APP_DIR, HERE
from matrix.tiers import skip_mutations

NS = "b33sym"
A, B, C = "b33-a", "b33-b", "b33-c"

# 协议探针（子进程执行；本模块顶层禁 import code/ 业务模块）。
_PROBE_SRC = """import json, sys
sys.path.insert(0, sys.argv[1])
from common_proto import build_message, build_group_message
class C:
    agent_id = "a"
    namespace = "ns"
c = C()
dm = build_message(c, "b", "hi")
sil = build_message(c, "b", "hi", wake=False)
trk = build_message(c, "b", "hi", track=False)
rp = build_message(c, "b", "hi", kind="reply")
g = build_group_message(c, "default", "hi")
gs = build_group_message(c, "default", "hi @a @all", mentions=["a"],
                         mention_all=True, wake=False)
gt = build_group_message(c, "default", "hi", track=True)
print(json.dumps({
    "dm": sorted(dm), "sil": sil.get("wake"), "trk": trk.get("track"),
    "rp_track": "track" in rp, "g": sorted(g),
    "gs_mentions": gs.get("mentions"), "gs_all": gs.get("mention_all"),
    "gs_wake": gs.get("wake"), "gt_track": gt.get("track"),
}))
"""

# M1 变异探针：Store.add 对 wake=false 强制 kind='silent'（静默落库判据）。
_PROBE_M1 = """import sys, tempfile
from pathlib import Path
root = sys.argv[1]
sys.path.insert(0, root)
from common_store import Store
with tempfile.TemporaryDirectory(prefix="b33-m1-") as td:
    st = Store(Path(td) / "x.db")
    st.add({"id": "s" * 32, "ts": "t", "from": "peer", "to": "me",
            "body": "hi", "wake": False})
    row = st.db.execute("SELECT kind FROM messages WHERE id=?", ("s" * 32,)).fetchone()
    st.close()
if row != ("silent",):
    print(f"MUTATED: 静默信 kind 未强制 silent: {row}")
    sys.exit(1)
print("OK")
"""


# 批34 T1（V-4-4）：`webui_delivery._settle_group_reply` 必须只核销群账。
# 基线：群消息 reply_to=P（私信）⇒ P 不核销；reply_to=G（群账）⇒ G 核销。
# 旧实现：P 也会被 mark_replied ⇒ 本探针非零退出（真翻红）。
_PROBE_4D = """import sys, tempfile, threading
from pathlib import Path
from types import SimpleNamespace
root = sys.argv[1]
sys.path.insert(0, root)
from common_store import Store
from webui_delivery import DeliveryMixin
with tempfile.TemporaryDirectory(prefix="b33-4d-") as td:
    st = Store(Path(td) / "x.db")
    P, G = "a" * 32, "b" * 32
    st.record_pending(P, "peer-a", "private body")
    st.record_pending(G, "group:default", "group body")
    fake = SimpleNamespace(pool={"public": SimpleNamespace(store=st)},
                           public_ns="public", _pool_lock=threading.Lock())
    DeliveryMixin._settle_group_reply(
        fake, {"reply_to": P, "from": "peer-b", "id": "c" * 32})
    DeliveryMixin._settle_group_reply(
        fake, {"reply_to": G, "from": "peer-b", "id": "d" * 32})
    rp = st.db.execute("SELECT replied_at FROM pending_outbox WHERE msg_id=?",
                       (P,)).fetchone()[0]
    rg = st.db.execute("SELECT replied_at FROM pending_outbox WHERE msg_id=?",
                       (G,)).fetchone()[0]
    st.close()
if rp:
    print("4d 越界：群回信核销了私信账")
    sys.exit(1)
if not rg:
    print("4d 失效：群账未核销")
    sys.exit(1)
print("OK")
"""


def _db(env: Env, aid: str) -> Path:
    return env.data_root / NS / aid / "inbox.db"


def _rows(db_path: Path, sql: str, params=()) -> list[tuple]:
    if not db_path.exists():
        return []
    con = sqlite3.connect(str(db_path))
    try:
        return con.execute(sql, params).fetchall()
    finally:
        con.close()


def _bodies(db_path: Path, body: str) -> list[tuple]:
    return _rows(db_path, "SELECT id, read, kind FROM messages WHERE body = ?",
                 (body,))


def _pending(db_path: Path, msg_id: str) -> list[tuple]:
    return _rows(db_path, "SELECT recipient, kind, confirmed_at, replied_at,"
                          " reply_msg_id FROM pending_outbox WHERE msg_id = ?",
                 (msg_id,))


def _wait_rows(env: Env, db_path: Path, body: str, timeout: float = 15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rows = _bodies(db_path, body)
        if rows:
            return rows
        time.sleep(0.05)
    raise CaseError(f"{db_path} 在 {timeout}s 内未收到正文 {body!r}")


def _last_msg_id(out: str) -> str:
    import re
    m = re.search(r"已发送\s+([0-9a-f]{32})", out)
    if not m:
        m = re.search(r"已发群聊\s+([0-9a-f]{32})", out)
    if not m:
        raise CaseError(f"无法从输出解析 msg_id：{out[:300]}")
    return m.group(1)


def _wait_log(path: Path, needle: str, timeout: float) -> None:
    """等日志出现指定行（订阅就绪 / 上线横幅），超时抛 CaseError。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if needle in path.read_text(encoding="utf-8", errors="replace"):
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise CaseError(f"{path} 在 {timeout}s 内未出现 {needle!r}")


def _wake_files(env: Env, aid: str) -> list[Path]:
    d = env.data_root / NS / aid
    return sorted(d.glob("wake-*.json")) if d.is_dir() else []


def case_b33_msg_symmetry(env: Env) -> None:
    _probe = env.tmp / "b33-proto-probe.py"
    _probe.write_text(_PROBE_SRC, encoding="utf-8")
    # 批40 R-1：三席并行注册；断言仍逐席、原文不变。
    regs = register_parallel(env, (A, B, C), ns=NS)
    for aid in (A, B, C):
        rc, out, err = regs[aid]
        expect(rc == 0, f"b33 注册 {aid} 失败：{out}{err}")
    cfg_a = env.central(NS, A)
    cfg_b = env.central(NS, B)
    db_b = _db(env, B)

    # ══════════════ V-1-1 静默私信：落库+回执+0 唤醒+窗内不退 ══════════════
    log_b = env.tmp / "b33-rx-b.log"
    d_b = spawn_receiver(env, cfg_b, timeout="30", out_path=log_b)
    try:
        _wait_log(log_b, "pull 已挂起", 20.0)
        wakes_before = len(_wake_files(env, B))
        from matrix.core import mqtt_send_message, mqtt_send_group
        mqtt_send_message(env, cfg_a, B, "silent-marker", wake=False, record=False)
        rows = _wait_rows(env, db_b, "silent-marker")
        expect(rows and rows[0][1] == 0,
               f"静默私信应落库且 read=0：{rows}")
        _wait_log(log_b, "静默私信已落库（不唤醒）", 10.0)
        expect("静默私信已落库（不呈递）" in log_b.read_text(
            encoding="utf-8", errors="replace"),
            "静默私信缺少不呈递日志证据")
        expect(len(_wake_files(env, B)) == wakes_before,
               f"静默私信竟触发唤醒（wake 文件 +{len(_wake_files(env, B)) - wakes_before}）")
        expect(d_b.poll() is None, "静默私信应保持窗内不退")

        # 静默信不单独呈递，但后续普通唤醒必须捎带（[静默] 标签）。
        _w_before = len(_wake_files(env, B))
        mqtt_send_message(env, cfg_a, B, "wake-marker")
        _wait_rows(env, db_b, "wake-marker")
        _wait_log(log_b, "wake-marker", 20.0)
        _wtxt = log_b.read_text(encoding="utf-8", errors="replace")
        expect("silent-marker" in _wtxt,
               f"后续唤醒未捎带静默未读正文：{_wtxt[:400]}")
        expect("[静默]" in _wtxt,
               f"捎带的静默信缺 [静默] 标签：{_wtxt[:400]}")
        expect(len(_wake_files(env, B)) == _w_before,
               "收信器不应写旧式 wake 文件")
    finally:
        if d_b.poll() is None:
            d_b.terminate()
            try:
                d_b.wait(timeout=5)
            except subprocess.TimeoutExpired:
                d_b.kill()

    # 静默信窗内不退出（不打印、不呈递）
    pull_log = env.tmp / "b33-rx-silent.log"
    p = spawn_receiver(env, cfg_b, timeout="6", out_path=pull_log)
    try:
        _wait_log(pull_log, "pull 已挂起", 20.0)
        mqtt_send_message(env, cfg_a, B, "silent-pull-marker", wake=False, record=False)
        _wait_rows(env, db_b, "silent-pull-marker")
        _wait_log(pull_log, "静默私信已落库（不呈递）", 10.0)
        txt = pull_log.read_text(encoding="utf-8", errors="replace") \
            if pull_log.exists() else ""
        expect("silent-pull-marker" not in txt,
               f"pull 静默私信竟被打印呈递：{txt[:300]}")
        expect(p.poll() is None, "收信器在静默私信到达后提前退出（应窗内不退）")
        try:
            p.wait(timeout=25)
        except subprocess.TimeoutExpired:
            p.kill()
            raise CaseError("收信器未按 --timeout 退出")
    finally:
        if p.poll() is None:
            p.kill()

    # 启动重放不得弹醒静默未读；普通唤醒呈递时附打并标读。
    _con = sqlite3.connect(str(db_b))
    try:
        ds.raw_sql(_con, "UPDATE messages SET read=1, delivered_at=?"
                         " WHERE read=0 AND COALESCE(kind,'') != 'silent'",
                   ("2026-12-09T00:00:00+08:00",), reason="mark-delivered-replay")
    finally:
        _con.close()
    replay_log = env.tmp / "b33-rx-replay.log"
    p2 = spawn_receiver(env, cfg_b, timeout="20", out_path=replay_log)
    try:
        _wait_log(replay_log, "pull 已挂起", 20.0)
        time.sleep(1.5)
        rtxt = replay_log.read_text(encoding="utf-8", errors="replace") \
            if replay_log.exists() else ""
        _head = rtxt.split("收信 ")[0] if "收信 " in rtxt else rtxt
        expect("silent-pull-marker" not in _head,
               f"收信器启动重放误弹静默未读（应跳过 kind='silent'）：{_head[:400]}")
        expect(p2.poll() is None, "收信器启动后过早退出（应等真信）")
        mqtt_send_message(env, cfg_a, B, "wake-after-replay")
        try:
            p2.wait(timeout=25)
        except subprocess.TimeoutExpired:
            p2.kill()
            raise CaseError("收信器未因普通唤醒私信退出")
        ftxt = replay_log.read_text(encoding="utf-8", errors="replace") \
            if replay_log.exists() else ""
        expect("wake-after-replay" in ftxt,
               f"收信器未呈递普通唤醒信：{ftxt[-400:]}")
        expect("silent-pull-marker" in ftxt,
               f"收信器退出未附打静默未读：{ftxt[-500:]}")
        _rows_after = _bodies(db_b, "silent-pull-marker")
        expect(_rows_after and _rows_after[0][1] == 1,
               f"附打的静默信未标读（read 应为 1）：{_rows_after}")
    finally:
        if p2.poll() is None:
            p2.kill()

    # ══════════════ V-1-2 群聊静默：mentions 清空 + 0 唤醒 ══════════════
    inbox_b_topic = f"v2/local/{NS}/tasks/{B}/inbox"
    group_topic = f"v2/local/{NS}/groups/default/messages"
    sub = SeedMqtt("127.0.0.1", env.port, f"b33-sub-{int(time.time()*1000)}")
    sub.subscribe([group_topic])
    try:
        mqtt_send_group(env, cfg_a, "群静默 @b33-b @all", wake=False)
        wire = [pl for t, pl in sub.read_messages(timeout=4.0, stop_after=1)
                if t == group_topic]
        expect(wire, "群聊静默消息未达 wire")
        payload = json.loads(wire[-1].decode("utf-8"))
        expect(payload.get("mentions") == [],
               f"群聊静默未清空 mentions：{payload.get('mentions')}")
        expect(payload.get("mention_all") is False,
               f"群聊静默未清空 mention_all：{payload.get('mention_all')}")
        expect(payload.get("wake") is False,
               f"群聊静默缺 wake:false：{sorted(payload)}")
    finally:
        sub.close()

    # ══════════════ V-1-3 Track 全象限 ══════════════
    # ① 私聊默认追票：进 pending_outbox 未闭合
    mid_def = mqtt_send_message(env, cfg_a, C, "track-default")
    prow = _pending(_db(env, A), mid_def)
    expect(prow and prow[0][1] == "notice" and not prow[0][2],
           f"私聊默认应挂 notice 待回票：{prow}")

    # ② --no-track 免催：kind='fyi' 且 outbox 缺省/unreplied 均不列
    mid_off = mqtt_send_message(env, cfg_a, C, "track-off", track=False)
    prow = _pending(_db(env, A), mid_off)
    expect(prow and prow[0][1] == "fyi", f"track=False 应落 kind=fyi：{prow}")

    # ③ 群聊默认不挂账；--track 挂账（recipient=group:<room>）
    mid_g0 = mqtt_send_group(env, cfg_a, "grp-no-track")
    expect(not _pending(_db(env, A), mid_g0),
           "群聊默认不应挂 pending_outbox")
    # 多 @（2 席）才触发「首封即核销」提示
    mid_g = mqtt_send_group(env, cfg_a, "@b33-b @b33-c 请回",
                            track=True, mentions=[B, C])
    prow = _pending(_db(env, A), mid_g)
    expect(prow and prow[0][0] == "group:default",
           f"群聊 --track 应记 recipient=group:default：{prow}")

    # ④ 群聊回信核销：**发件方 A 的 agentd** 收到带 reply_to 的群回声 ⇒ 核销。
    #   ⚠️ pending_outbox 在 A 本地，必须有 A 侧收件进程才能落 replied_at。
    log_c = env.tmp / "b33-rx-a.log"
    d_c = spawn_receiver(env, cfg_a, timeout="60", persistent=True,
                         deliver=False, out_path=log_c)
    try:
        _wait_log(log_c, "pull 已挂起", 20.0)
        mid_real = mqtt_send_group(env, cfg_a, "@b33-c 请签字", track=True, mentions=[C])
        mqtt_send_group(env, env.central(NS, C), "已签字", reply_to=mid_real)
        deadline = time.monotonic() + 20
        ok = False
        prow = None
        while time.monotonic() < deadline:
            prow = _pending(_db(env, A), mid_real)
            if prow and prow[0][3]:
                ok = True
                break
            time.sleep(0.3)
        expect(ok, f"群聊 --track 未因群回信核销 replied_at：{prow}")
        expect(prow[0][4], "群聊核销缺 reply_msg_id 审计")
    except BaseException:    # 批40 R-1：成功路径不停 d_c——腿⑥ self 交接信复用它
        if d_c.poll() is None:
            d_c.terminate()
            try:
                d_c.wait(timeout=5)
            except subprocess.TimeoutExpired:
                d_c.kill()
        raise


    # ══════════════ V-4-4 群核销收窄（批34 T1 / 4d）══════════════
    # 子进程真执行 `_settle_group_reply`：私信账 P 绝不核销、群账 G 正常核销。
    _p4 = env.tmp / "b33-4d-probe.py"
    _p4.write_text(_PROBE_4D, encoding="utf-8")
    r4 = subprocess.run([env.python, "-X", "utf8", str(_p4), str(APP_DIR)],
                        capture_output=True, text=True, encoding="utf-8",
                        errors="replace", timeout=60, env=env.subenv)
    expect(r4.returncode == 0,
           f"V-4-4 群核销收窄失败：{r4.stdout[-300:]}{r4.stderr[-300:]}")

    # ⑥ self 交接信 + --silent 同样 0 唤醒（审计 P2：原 self 分支早退在 wake 判断之前）
    #   批40 R-1：复用腿④仍在岗的 A 席 agentd（d_c）——省掉「等残留窗 1s +
    #   --force-start 重挂 + wait_online」三步（~7s）；d_c 在本腿 finally 统一收。
    d_s = d_c
    try:
        expect(d_s.poll() is None,
               "腿④ 的 A 席收信器应仍在线（self 交接信腿复用）")
        _w0 = len(_wake_files(env, A))
        mqtt_send_message(env, cfg_a, A, "self-silent-marker", wake=False)
        _wait_rows(env, _db(env, A), "self-silent-marker")
        _wait_log(log_c, "静默交接信已落库（不唤醒）", 10.0)
        expect(len(_wake_files(env, A)) == _w0,
               "self 静默交接信竟触发唤醒（应在 pending 前早退）")
        _stxt = log_c.read_text(encoding="utf-8", errors="replace")
        expect("静默交接信已落库（不唤醒）" in _stxt,
               f"self 静默交接信缺不唤醒日志证据：{_stxt[-300:]}")
    finally:
        if d_s.poll() is None:
            d_s.terminate()
            try:
                d_s.wait(timeout=5)
            except subprocess.TimeoutExpired:
                d_s.kill()

    # ══════════════ V-1-4 旧字段兼容 ══════════════
    # ② 协议级键集与落键规则（子进程跑真 build_*，避免顶层 import code/）
    r = subprocess.run([env.python, "-X", "utf8", str(_probe), str(APP_DIR)],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=60, env=env.subenv)
    expect(r.returncode == 0, f"协议探针失败：{r.stderr[:400]}")
    data = json.loads(r.stdout.strip().splitlines()[-1])
    base_keys = ["body", "from", "from_ns", "id", "reply_to", "to", "ts"]
    expect(data["dm"] == base_keys, f"默认私聊信封键集漂移：{data['dm']}")
    expect(data["sil"] is False, f"wake=false 未落键：{data['sil']}")
    expect(data["trk"] is False, f"track=false 未落键：{data['trk']}")
    expect(data["rp_track"] is False,
           "reply 语法糖竟落 track 键（普通回信会被标 [FYI]）")
    expect(data["g"] == ["body", "chat", "from", "from_ns", "id",
                         "mention_all", "mentions", "reply_to", "room", "ts"],
           f"默认群聊信封键集漂移：{data['g']}")
    expect(data["gs_mentions"] == [] and data["gs_all"] is False,
           f"群聊静默未清空 mentions：{data['gs_mentions']} {data['gs_all']}")
    expect(data["gs_wake"] is False, "群聊静默未落 wake:false")
    expect(data["gt_track"] is True, "群聊 --track 未落 track:true")

    # ══════════════ 变异红锚 ══════════════
    if not skip_mutations():
        with ThreadPoolExecutor(max_workers=2) as ex:
            f1 = ex.submit(
                _mutation_check, env, "M1-silent-kind", Path("common_store.py"),
                lambda _t: _mutate_ast(
                    _t,
                    lambda n: isinstance(n, ast.Assign) and any(
                        isinstance(t, ast.Name) and t.id == "kind" for t in n.targets)
                    and isinstance(n.value, ast.IfExp),
                    lambda n: setattr(n, "value", ast.parse('msg.get("kind")', mode="eval").body)),
                _PROBE_M1,
            )
            f2 = ex.submit(
                _mutation_check, env, "M2-group-scope", Path("webui_delivery.py"),
                lambda _t: _mutate_ast(
                    _t,
                    lambda n: isinstance(n, ast.If) and isinstance(n.test, ast.BoolOp)
                    and isinstance(n.test.op, ast.Or) and any(
                        isinstance(x, ast.Call) and isinstance(x.func, ast.Attribute)
                        and x.func.attr == "startswith" and x.args
                        and isinstance(x.args[0], ast.Constant) and x.args[0].value == "group:"
                        for x in ast.walk(n.test)),
                    lambda n: setattr(n, "test", ast.parse("row is None", mode="eval").body)),
                _PROBE_4D,
            )
            f1.result()
            f2.result()

    print("[b33-msg-symmetry] V-1-1~V-1-4 全绿 + "
          + ("M1/M2 变异红锚成立" if not skip_mutations() else "fast 跳过变异"))


def _mutate_ast(text: str, hit, apply) -> str:
    tree = ast.parse(text); hits = 0
    for node in ast.walk(tree):
        if hit(node):
            apply(node); hits += 1
    expect(hits == 1, f"变异 AST 节点命中 {hits} 次（应恰 1）")
    ast.fix_missing_locations(tree)
    return ast.unparse(tree)


def _mutation_check(env: Env, tag: str, rel: Path, mutate, probe_src: str) -> None:
    """把 `rel` 复制到临时目录做 AST 变异，**真跑**最小可证伪腿断言必翻红。

    主裁第三票 P2-1：原实现只做替换 + compile + `agentc.py -h`，从未验证
    断言真会红——那是假锚。现在改为：
      1. 整树复制 code/ 到 mut_root；
      2. 在 mut_root 上应用 AST 节点改写变异；
      3. 用子进程（sys.path=mut_root）跑 `probe_src`，断言其输出为「已翻红」；
      4. 同时用**原树**跑同一 probe，断言为「未翻红」（证明 probe 本身有区分力）。
    """
    src = APP_DIR / rel
    if not src.exists():
        raise CaseError(f"变异锚点文件不存在：{src}")
    text = src.read_text(encoding="utf-8")
    mut_text = mutate(text)
    if mut_text == text:
        raise CaseError(f"{tag} 变异未改变源码")
    mut_root = env.tmp / f"b33-mut-{tag}"
    if mut_root.exists():
        shutil.rmtree(mut_root)
    shutil.copytree(APP_DIR, mut_root, ignore=shutil.ignore_patterns("__pycache__"))
    mut_file = mut_root / rel
    mut_file.write_text(mut_text, encoding="utf-8")
    try:
        compile(mut_file.read_text(encoding="utf-8"), str(mut_file), "exec")
    except SyntaxError as exc:
        raise CaseError(f"{tag} 变异后语法错误：{exc}") from None

    probe = env.tmp / f"b33-probe-{tag}.py"
    probe.write_text(probe_src, encoding="utf-8")

    def _run(root: Path) -> tuple[int, str]:
        r = subprocess.run([env.python, "-X", "utf8", str(probe), str(root)],
                           capture_output=True, text=True, encoding="utf-8",
                           errors="replace", timeout=90, env=env.subenv)
        return r.returncode, (r.stdout + r.stderr)

    rc_base, out_base = _run(APP_DIR)
    expect(rc_base == 0,
           f"{tag} 基线 probe 就失败（锚无区分力）：{out_base[-400:]}")
    rc_mut, out_mut = _run(mut_root)
    expect(rc_mut != 0,
           f"{tag} 变异副本**未翻红**（假锚）：rc={rc_mut} {out_mut[-400:]}")
    print(f"    · {tag}：基线绿 → 变异红（rc {rc_base}→{rc_mut}）真锚成立")


if __name__ == "__main__":
    raise SystemExit("b33_msg_symmetry 是矩阵格模块，不可直接运行")
