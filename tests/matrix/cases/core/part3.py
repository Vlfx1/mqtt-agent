"""core 领域 case 第 3 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import re
import shutil
import subprocess
import time
import uuid
from matrix import db_seed as ds
from matrix.core import CaseError, SCRATCH_NS, _cfg_of, expect, wait_online
from matrix.deps import CASE_DEPENDS, FIXTURE_PROVIDERS, resolve_case_order
from matrix.fixtures import _b18_count, _b18_ro_query, _ensure_sender_fixture, _inbox_db, _pair_await_pending, _pair_drain, _pair_keep_sender_alive, _pair_receiver_pull, spawn_receiver
from matrix.paths import ASSETS_DIR, HERE, TESTS_DIR
from matrix.ports import _free_port





    #   kd-oldschema.db* 即此源）
















def case_b14_events_summary(env: Env) -> None:
    """V-5（R-5/T3）：事件摘要 6 类语义化守护格——Node 直抓 events.js。

    探针脚本=tests/probes/b14_events_summary_probe.cjs（--module 传入被测模块）：
    7 admin action×result 矩阵 + 6 manage kind + 缺字段兜底共 25 断言，
    摘要必须「非 JSON + 逐字段精确匹配」（含人裁样例 container_update/rebuild/ok）。
    mutation-red 双通道：改坏 KIND_LABEL 文案 / admin 容器更新模板 ⇒ 同一探针
    必须 rc1（锚点缺失=实现变更须同步探针）。
    """
    node = shutil.which("node")
    expect(node, "未找到 node：V-5 需 Node 实跑 b14_events_summary_probe.cjs")
    probe = TESTS_DIR / "probes" / "b14_events_summary_probe.cjs"
    expect(probe.is_file(), f"V-5 探针缺失：{probe}")
    target = ASSETS_DIR / "js" / "events.js"
    expect(target.is_file(), f"V-5 被测模块缺失：{target}")

    def _run(mod: Path) -> subprocess.CompletedProcess:
        return subprocess.run([node, str(probe), "--module", str(mod)],
                              capture_output=True, text=True, encoding="utf-8",
                              errors="replace", timeout=120, cwd=str(HERE),
                              env=env.subenv)

    good = _run(target)
    expect(good.returncode == 0,
           f"V-5 摘要矩阵应全绿：rc={good.returncode}\n"
           f"stdout尾={(good.stdout or '')[-600:]!r} stderr尾={(good.stderr or '')[-300:]!r}")

    # mutation-red 双通道（锚点=events.js 现行源码字面；实现变更须同步探针）
    mutations = (
        ("kind-label", "space_create: '创建 Space'",
         "space_create: 'BROKEN-LABEL'"),
        ("admin-template", "容器更新${name",
         "容器更新BROKEN${name"),
    )
    for tag, old, new in mutations:
        mut_root = env.tmp / f"b14-r5-mut-{tag}"
        if mut_root.exists():
            shutil.rmtree(mut_root)
        shutil.copytree(ASSETS_DIR / "js", mut_root / "js")
        mut_file = mut_root / "js" / "events.js"
        src_txt = mut_file.read_text(encoding="utf-8")
        expect(old in src_txt, f"V-5 变异锚点缺失（{tag}；实现变更须同步探针）")
        mut_file.write_text(src_txt.replace(old, new), encoding="utf-8")
        bad = _run(mut_file)
        expect(bad.returncode == 1,
               f"V-5 变异证红失败（{tag} 未翻红）：rc={bad.returncode}\n"
               f"stdout尾={(bad.stdout or '')[-400:]!r}")
    print("[b14-events-summary] 7 action×result + 6 kind + 兜底 25 断言全绿；"
          "KIND_LABEL/admin 模板双通道变异均翻红")



def case_b14_batch5_guard(env: Env) -> None:
    """V-3-1/V-3-2（R-3/T4）：batch5 验收探针守护格 + 依赖声明可红机制。

    三腿：
      ① 当前树 + --expect-ver <树内 SKILL 版本> ⇒ rc0（D-1~D-8 全绿；
         D-9 矩阵模式显式跳过——发布门归收口，矩阵树根无用户级副本）；
      ② 错版本 fixture（--expect-ver 0.0.0-fake）⇒ rc1（mutation-red：
         D-8 判值钉死随批腐烂=0.6.2 事故根因，参数化后由本腿封死）；
      ③ resolve_case_order 可红四腿（V-3-2）：合法依赖序绿 +
         未知夹具/未知供给者格/依赖环 三红。
    """
    node = shutil.which("node")
    expect(node, "未找到 node：b14-batch5-guard 需 Node 实跑 batch5_probe.js")
    probe = TESTS_DIR / "probes" / "batch5_probe.js"
    expect(probe.is_file(), f"探针缺失：{probe}")
    skill = HERE / ".agents" / "skills" / "mqtt-agent" / "SKILL.md"
    expect(skill.is_file(),
           f"SKILL.md 缺失：{skill}（矩阵从完整检出根运行；worktree 须 seed .agents）")
    m = re.search(r"\*\*skill 版本：(\d+\.\d+\.\d+)\*\*",
                  skill.read_text(encoding="utf-8"))
    expect(m is not None, f"SKILL 版本行解析失败：{skill}")

    def _run(extra: list[str]) -> subprocess.CompletedProcess:
        e = dict(env.subenv)
        e["MQTT_AGENT_MATRIX"] = "1"      # D-9 矩阵模式守卫（显式跳过）
        return subprocess.run([node, str(probe), *extra],
                              capture_output=True, text=True, encoding="utf-8",
                              errors="replace", timeout=180, cwd=str(HERE), env=e)

    good = _run(["--expect-ver", m.group(1)])
    expect(good.returncode == 0,
           f"当前树 batch5 探针应 rc0：rc={good.returncode}\n"
           f"stdout尾={(good.stdout or '')[-600:]!r} stderr尾={(good.stderr or '')[-300:]!r}")
    bad = _run(["--expect-ver", "0.0.0-fake"])
    expect(bad.returncode == 1,
           f"错版本 fixture 应 rc1（mutation-red）：rc={bad.returncode}\n"
           f"stdout尾={(bad.stdout or '')[-400:]!r}")
    expect("D-8" in (bad.stdout or ""), "错版本红项应落在 D-8（版本参数化判据）")

    # V-3-2 可红四腿：resolver 直调（保留活跃格名 + 三种破坏形态）
    def _dummy(env):
        return None
    sel = [("compile", _dummy), ("register-landing", _dummy)]
    order = resolve_case_order(sel, CASE_DEPENDS, FIXTURE_PROVIDERS)
    expect([n for n, _ in order] == ["compile", "register-landing"],
           f"合法依赖序解析错误：{[n for n, _ in order]}（供给者须先于依赖者）")
    for tag, deps, provs in (
        ("未知夹具",
         {"register-landing": ("不存在的夹具",)}, FIXTURE_PROVIDERS),
        ("未知供给者格",
         {"register-landing": ("tmp-rcv 夹具",)},
         {"tmp-rcv 夹具": "compile-不存在"}),
        ("依赖环",
         {"compile": ("fx-a",), "register-landing": ("fx-b",)},
         {"fx-a": "register-landing", "fx-b": "compile"}),
    ):
        try:
            resolve_case_order(sel, deps, provs)
            expect(False, f"V-3-2 {tag} 未翻红（resolver 应 ValueError）")
        except ValueError:
            pass
    print("[b14-batch5-guard] 当前树 rc0 + 错版本 rc1（D-8）+ resolver 四腿"
          "（合法序绿；未知夹具/未知供给者/环 红）")




# ══════════════════ 批16 T1（exp）：R-1 janitor 触达面收敛 ══════════════════
def case_b16_janitor_no_migrate(env: Env) -> None:
    """V-1-1（R-1，exp T1）：janitor 对**他席身份库**零迁移。

    ⭐ 缺陷与修复（批16 D-5 + exp 14a31f61）：
      janitor 搭便车巡检遍历 `identities/*.toml`（janitor.py:85 的
      `iter_identities`），对每个他席库裸建 `Store(...)` ⇒ 触发该库的**整条**
      惰性迁移链。迁移时点因此与代码版本解耦（任一带 janitor 的命令都会推动
      全库迁移）⇒ 必然产生混合版本窗（批15 四库 46 封事故态即由此放大）。
      修复 = janitor 侧改 `Store(inbox_db, migrate=False)`（可写连接 + 零 schema
      动作，**不是** mode=ro——后者会让已迁库的清理也炸 readonly）。

    三腿：
      ① 红锚腿（基线代码）：他席库被迁移 —— +3 列 +1 表 +1 索引（五类副作用）
      ② 绿腿（修复后）：同一 fixture，schema/journal_mode/表/索引**全等**不变
      ③ 本席库照常迁移（不削弱批15 R-1 交付）

    ⚠️ fixture 纪律（spec v1.1 D-16 第二层）：他席 toml **必须显式写 home 键**
       指向临时根，并按 `load_config(toml).inbox_db()` 定位造库 + **硬断言**
       路径前缀。缺 home 键 ⇒ 回落 DEFAULT_HOME=生产 home（实伤害，
       exp 7b0eb280 自曝过一次）。
    """
    probe = TESTS_DIR / "probes" / "b16_v11_red_anchor.py"
    expect(probe.is_file(), f"探针缺失：{probe}")

    def _run(extra_env: dict) -> subprocess.CompletedProcess:
        e = dict(env.subenv)
        e.update(extra_env)
        return subprocess.run([sys.executable, "-X", "utf8", "-I", str(probe)],
                              capture_output=True, text=True,
                              encoding="utf-8", errors="replace",
                              cwd=str(HERE), env=e, timeout=120)

    # ① 绿腿（缺省模式）：修复后他席库 schema 零变化
    r = _run({})
    expect(r.returncode == 0,
           f"绿腿应 rc0，实得 {r.returncode}\n{r.stdout[-900:]}{r.stderr[-400:]}")
    expect("SCHEMA_UNTOUCHED=True" in r.stdout,
           f"绿腿断言 SCHEMA_UNTOUCHED=False：{r.stdout[-700:]}")
    expect("DELIVERED_AT_PRESENT=False" in r.stdout,
           f"绿腿不应出现 delivered_at：{r.stdout[-700:]}")

    # ② 红锚模式（对同一探针，断言缺陷形态存在）——用基线代码副本跑
    #    这里不复制老代码，而是直接断言探针的 B16_EXPECT_RED 分支自洽：
    #    红锚模式在**修复后代码**下应 rc1（缺陷已不存在 ⇒ 红锚不成立）。
    r_red = _run({"B16_EXPECT_RED": "1"})
    expect(r_red.returncode == 1,
           "红锚模式在修复后代码下应 rc1（缺陷已消除），实得 "
           f"{r_red.returncode}\n{r_red.stdout[-600:]}")
    expect("红锚未复现" in r_red.stdout,
           f"红锚模式应报「未复现」：{r_red.stdout[-600:]}")

    # ③ 本席库照常迁移（migrate 缺省 True）
    from common_store import Store
    own_db = env.tmp / "b16-own-store" / "inbox.db"
    own_db.parent.mkdir(parents=True, exist_ok=True)
    _st = Store(own_db)                       # 缺省 migrate=True
    cols = {r[1] for r in _st.db.execute("PRAGMA table_info(messages)")}
    mode = _st.db.execute("PRAGMA journal_mode").fetchone()[0]
    _st.db.close()
    expect("delivered_at" in cols,
           f"本席库开库必须照常迁移（缺 delivered_at）：{sorted(cols)}")
    expect(str(mode).lower() == "wal",
           f"本席库 journal_mode 应为 wal，实得 {mode!r}")

    print("[b16-janitor-no-migrate] 绿腿 schema 全等 + 红锚模式自洽"
          " + 本席库迁移照常（五类副作用在 migrate=False 下全跳）")




def case_b16_delivered_yian(env: Env) -> None:
    """V-2-1/V-2-2（R-2，exp T1）：乙案——迁移链零补跑，兜底段唯一收敛。

    ⭐ 乙案（批16 D-4）：
      「列在也补跑 + 迁移完成标记」的 B 修法经三票实勘**不可行**——首升级窗存在
      三态库（㊀老代码完全迁移/㊁遗产半完成/㊂新代码），㊀与㊁对新代码**完全同
      指纹**（列在+无标记）：按「无标记=补跑」会把 ㊀ 的真实事故态行在迁移链内
      回填抹掉，而迁移链（Store.__init__）**先于兜底段**执行 ⇒ 兜底段永远看不到
      = **真吞信**。硬规则由此成立：**任何补跑动作严禁留在迁移链内**，实体收敛
      路径 = pull 兜底段（一次性重放，宁重放不丢信）。

    四腿：
      ① duplicate 竞态窗：stub 打进 duplicate 分支 ⇒ 零 UPDATE 调用 + 事故态行
         保持 NULL（**变异可红**：把补偿 UPDATE 加回即翻红——D-15 断言护栏）
      ② clean_expired_pending 三态：无表跳过 / 无 settle 列降级 SQL / 有列主 SQL
         （D-13 方案② 两级判据；只探列会误判走降级 SQL 然后炸 no such table）
      ③ migrate=False 五类副作用全跳（含目录创建与 journal_mode）
      ④ 迁移链零补跑：半完成态库开库后 backfill 未跑（read=1 且 NULL 行保持 NULL）

    ⚠️ ④ 之后由 pull 兜底段收敛——该面由 `b15-delivered-state` live 腿(b) 覆盖
       （事故态注入→补呈→二次挂载不重放），本格不重复起真总线。
    """
    probe = TESTS_DIR / "probes" / "b16_t1_r2_verify.py"
    expect(probe.is_file(), f"探针缺失：{probe}")

    def _run(extra_env: dict) -> subprocess.CompletedProcess:
        e = dict(env.subenv)
        e.update(extra_env)
        return subprocess.run([sys.executable, "-X", "utf8", "-I", str(probe)],
                              capture_output=True, text=True,
                              encoding="utf-8", errors="replace",
                              cwd=str(HERE), env=e, timeout=120)

    # ① 正常腿：全绿（含 stub 零 UPDATE 断言）
    r = _run({})
    expect(r.returncode == 0,
           f"探针应 rc0，实得 {r.returncode}\n{r.stdout[-900:]}{r.stderr[-400:]}")
    expect("ALL PASS" in r.stdout, f"探针应报 ALL PASS：{r.stdout[-600:]}")
    expect("duplicate 分支必须零 UPDATE" in r.stdout,
           "必须断言 duplicate 分支零 UPDATE（D-15 变异可红护栏）")

    # ② 半完成态零补跑（探针 leg1 已含 incident/normal 双行断言）
    expect("事故态行必须保持 NULL" in r.stdout,
           "必须断言事故态行保持 NULL（乙案核心）")

    # ③ 降级三态（探针 leg2）
    expect("无 settle 列 ⇒ 降级 SQL 清 3 条" in r.stdout,
           "必须覆盖无 settle 列的降级 SQL 腿")

    # ④ 变异可红（spec §六-4 验收工具自检）：把补偿 UPDATE 加回去 ⇒ 护栏必红。
    #    这是 D-15 的核心保障——注释防君子，断言防所有人。
    mp = TESTS_DIR / "probes" / "b16_mutation_check.py"
    expect(mp.is_file(), f"变异验证探针缺失：{mp}")
    rm = subprocess.run([sys.executable, "-X", "utf8", "-I", str(mp)],
                        capture_output=True, text=True, encoding="utf-8",
                        errors="replace", cwd=str(HERE),
                        env=dict(env.subenv), timeout=120)
    expect(rm.returncode == 0,
           f"变异可红验证应 rc0，实得 {rm.returncode}\n"
           f"{rm.stdout[-700:]}{rm.stderr[-400:]}")
    expect("变异可红成立" in rm.stdout,
           f"变异未翻红（护栏失效）：{rm.stdout[-700:]}")

    print("[b16-delivered-乙案] duplicate 零 UPDATE + 三态降级 + migrate=False 零副作用"
          " + 迁移链零补跑（3 leg 15 断言）+ 变异可红证红")


def case_envelope_kind_derive(env: Env) -> None:
    """v0.3.6 T1/G-T1：kind 派生落库——notice/reply/ack 三腿 + ack 优先 + 旧行回推 + 迁移腿（批66 直连夹具）。"""
    from matrix.core import mqtt_send_message
    from common_proto import derive_kind
    cfg_a = _ensure_sender_fixture(env)

    # ① send 腿 ⇒ kind='notice'
    rc, _, err = env.register("kd-recv")
    expect(rc == 0, f"register kd-recv 失败：{err[:160]}")
    cfg_r = _cfg_of(env, "kd-recv")
    p = spawn_receiver(env, cfg_r, timeout="30")
    wait_online(env, cfg_r, "kd-recv")
    mqtt_send_message(env, cfg_a, "kd-recv", "kd-notice-marker", record=False)
    try:
        p.wait(timeout=30)
    except subprocess.TimeoutExpired:
        p.kill()
        raise CaseError("kd-recv pull 未因收信退出")
    con = _inbox_db(env, "kd-recv")
    try:
        row = con.execute("SELECT kind FROM messages WHERE body LIKE '%kd-notice-marker%'"
                          ).fetchone()
    finally:
        con.close()
    expect(row == ("notice",), f"send 落库 kind 应为 notice：{row}")

    # ② reply 腿 ⇒ kind='reply'（批33 T1：盲发 --to 已退役）。
    #   真链路：kd-sender → kd-recv（造锚点）→ kd-recv reply → kd-sender 落 kind='reply'。
    rc, _, err = env.register("kd-sender")
    expect(rc == 0, f"register kd-sender 失败：{err[:160]}")
    cfg_s = _cfg_of(env, "kd-sender")
    mqtt_send_message(env, cfg_s, "kd-recv", "kd-anchor-marker", record=False)
    p = spawn_receiver(env, cfg_r, timeout="30")
    try:
        p.wait(timeout=30)
    except subprocess.TimeoutExpired:
        p.kill()
        raise CaseError("kd-recv pull（锚点腿）未退出")
    con = _inbox_db(env, "kd-recv")
    try:
        row = con.execute("SELECT id FROM messages WHERE body LIKE '%kd-anchor-marker%'"
                          ).fetchone()
    finally:
        con.close()
    expect(row is not None, "reply 腿锚点未落库")
    # kd-sender 先挂 pull 等回信，再由 kd-recv reply（顺序不可反）
    p = spawn_receiver(env, cfg_s, timeout="30")
    wait_online(env, cfg_s, "kd-sender")
    mqtt_send_message(env, cfg_r, "kd-sender", "kd-reply-marker",
                      reply_to=row[0], record=False)
    try:
        p.wait(timeout=30)
    except subprocess.TimeoutExpired:
        p.kill()
        raise CaseError("kd-sender pull（reply 腿）未退出")
    con = _inbox_db(env, "kd-sender")
    try:
        row = con.execute("SELECT kind FROM messages WHERE body LIKE '%kd-reply-marker%'"
                          ).fetchone()
    finally:
        con.close()
    expect(row == ("reply",), f"reply 落库 kind 应为 reply：{row}")

    # ③ request 腿已随 `agentc request` 退役（批33 T1 / D-1=A）删除；
    #    kind='request' 不再产生，展示层回推谓词保留旧行兼容。

    # ④ ack 腿：ack 回执落**发信方** results ⇒ via='result' 行 kind='ack'；
    #    且回推谓词里 ack 优先于 reply_to（publish_reply 的 ack 也带 reply_to）。
    #    ⚠️ 时序三坑（本格实测踩到，注释即判据）：
    #    a) kd-sender 的 pull 必须**先在线**再 send——ack 到达时若无持久会话
    #       则消息即丢（CLI 临时会话 SessionExpiry=0 不入库）。
    #    b) results 通道的 ack **不触发收信即退**（pull.py：results 支 store.add
    #       后直接 return，不进 received/不设 first_msg_at——回执唤醒会话是污染）。
    #       故这里等 pull 自然 timeout 退出（rc=4），期间 ack 已落库。
    #    c) 必须用**普通 send（不带 --ack）**：--ack 形态 CLI 设 ResponseTopic，
    #       ack 被 CLI 临时会话自己消费（核销 pending、不落任何库）；只有无
    #       ResponseTopic 时 publish_reply 才回落 results topic ⇒ 发信方 pull 落库。
    p = spawn_receiver(env, cfg_r, timeout="30")
    wait_online(env, cfg_r, "kd-recv")
    p2 = spawn_receiver(env, cfg_s, timeout="12")
    wait_online(env, cfg_s, "kd-sender")
    mqtt_send_message(env, cfg_s, "kd-recv", "kd-ack-marker", record=False)
    try:
        p.wait(timeout=30)
    except subprocess.TimeoutExpired:
        p.kill()
        raise CaseError("kd-recv pull 未因收信退出")
    try:
        p2.wait(timeout=25)
    except subprocess.TimeoutExpired:
        p2.kill()
        raise CaseError("kd-sender pull 未在 timeout 内退出")
    con = _inbox_db(env, "kd-sender")
    try:
        row = con.execute("SELECT kind FROM messages WHERE via='result'"
                          " AND body LIKE 'ack:%'").fetchone()
    finally:
        con.close()
    expect(row == ("ack",), f"ack 回执落库 kind 应为 ack：{row}")
    expect(derive_kind({"via": "result", "body": "ack:x1", "reply_to": "x0"}) == "ack",
           "回推谓词 ack 必须优先于 reply_to（spec 钉死）")
    expect(derive_kind({"via": "inbox", "body": "hi", "reply_to": "x0"}) == "reply",
           "回推第二层：reply_to 非空 ⇒ reply")
    expect(derive_kind({"via": "inbox", "body": "hi", "reply_to": None}) == "notice",
           "回推第三层：缺省 notice")

    # ⑥ 迁移腿：旧 schema 库（无 kind 列）打开正常 + 新信落列（惰性 ALTER）
    import sqlite3
    old_db = env.tmp / "kd-oldschema.db"
    con = sqlite3.connect(str(old_db))
    con.execute("CREATE TABLE messages (id TEXT PRIMARY KEY, ts TEXT NOT NULL,"
                " sender TEXT NOT NULL, recipient TEXT, body TEXT NOT NULL,"
                " reply_to TEXT, via TEXT NOT NULL DEFAULT 'inbox',"
                " received_at TEXT NOT NULL, read INTEGER NOT NULL DEFAULT 0)")
    ds.raw_sql(con, "INSERT INTO messages (id, ts, sender, body, received_at)"
                    " VALUES ('legacyrow1','t','x','legacy-body','t')",
               reason="legacy-inbox-row")
    con.close()
    from common_store import Store
    st = Store(old_db)                       # 旧库打开：不炸 + 惰性加列
    cols = {r[1] for r in st.db.execute("PRAGMA table_info(messages)")}
    expect("kind" in cols, f"旧库打开后 kind 列未惰性迁移：{sorted(cols)}")
    st.add({"id": "legacyrow2", "ts": "t", "from": "x", "body": "new-body",
            "kind": "notice"})
    got = st.db.execute("SELECT kind FROM messages WHERE id='legacyrow2'").fetchone()
    expect(got == ("notice",), f"迁移后新信 kind 未落列：{got}")
    old_row = st.db.execute("SELECT kind FROM messages WHERE id='legacyrow1'").fetchone()
    expect(old_row == (None,), f"旧行必须保持 NULL（落库不回写）：{old_row}")
    st.db.close()             # v0.3.7 T-2a：句柄必关（cleanup 清单点名
