"""ops 领域 case 第 5 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import os
import shutil
import subprocess
import uuid
from matrix.core import CaseError, UTF8_ENV, _card, _status, expect
from matrix.paths import APP_DIR, ASSETS_DIR, HERE, TESTS_DIR, REPO_ROOT
from matrix.ports import _free_port
from matrix.supervisor import MAX_JOBS, NESTED_BLOCK_SIZE, PORT_WINDOW_SIZE
from matrix.support_b10 import _b10_archive_count, _b10_msg, _b10_poll, _b10_publish
from matrix.support_b11 import _B11_EQUIV_SUBSET, _B11_NESTED_JOBS, _B11_RELOCATE_TRIES, _b11_ack, _b11_alloc_port_block, _b11_block_free, _b11_has_msg, _b11_messages, _b11_nested_budget, _b11_no_residual, _b11_parse_verdicts, _b11_read_retained, _b11_topic
from matrix.support_b9 import _b9_spawn, _b9_wait_seat
from matrix.webui_support import _a6b_json, _seed_card, _space_js_text, _wait_card_archived, _webui_ready



def case_b11_webui_acked_badge(env: Env) -> None:
    """V-1-1（R-1）：跨 ns ack 落原信 ns，同页可聚合出「已回执」。

    强制跨 ns 双腿（禁同 ns 假绿）：
      A) human-user@public → AI 席 inbox@mqtt-agent；ack 按 D-15 发到
         v2/local/public/tasks/human-user/results ⇒ 归档须落 mqtt-agent（原信 ns），
         /api/ns/mqtt-agent/messages 同页含原信+ack；public 不得残留该 ack。
      B) panel send（ns=mqtt-agent）→ AI 席；ack 发到
         v2/local/public/tasks/webui-gateway/results ⇒ 同样落 mqtt-agent。
    去重腿：同一 target 两条 ack（不同 msg id）均落 mqtt-agent；
    前端单流 isReceipt 按原信 id 聚合（静态锚见 L109-113 的 ack:<8+hex> 与双 via）。
    同 ns 回归腿：public 内原信+ack 仍同落 public（行为零变化）。
    ack 信封全部由 common.build_message 同源构造（修复令①/P3-1）；A/B 的
    acker=AI 席@mqtt-agent（V-1-1「AI 席 ack」生产路径），C 的
    acker=webui-gateway@public（_maybe_ack_inbox 生产路径），并逐腿断言
    ack 行 from 与生产 tooltip 回执席位口径一致。
    """
    if not _webui_ready():
        raise CaseError("webui_server.py 缺失——本格不得 skip")
    seat = "b11-badge-seat"
    p, data, port, tok = _b9_spawn(env)
    try:
        _b9_wait_seat(port, tok, "public", "webui-gateway")
        _seed_card(env, "mqtt-agent", seat)
        _wait_card_archived(port, "mqtt-agent", seat, timeout=15)

        # ---- 腿 A：human-user@public 来信 → ack 发回 public results ----
        mid_a = uuid.uuid4().hex
        _b10_publish(env, _b11_topic("mqtt-agent", "inbox", seat),
                     _b10_msg(mid_a, "human-user", "public", seat,
                              "b11-badge-legA"))
        _b10_poll(lambda: _b10_archive_count(data, mid_a), 10,
                  "腿A 原信落库（mqtt-agent）")
        ack_a_payload = _b11_ack("mqtt-agent", seat, "human-user", mid_a)
        ack_a = ack_a_payload["id"]
        _b10_publish(env, _b11_topic("public", "results", "human-user"),
                     ack_a_payload)

        def leg_a_ready():
            msgs = _b11_messages(port, tok, "mqtt-agent")
            row = next((m for m in msgs if m.get("msg_id") == ack_a), None)
            if row is None:
                return None
            return (row if row.get("reply_to") == mid_a
                    and row.get("from") == seat
                    and row.get("via") in ("result", "sync-result")
                    and _b11_has_msg(msgs, mid_a) else None)

        _b10_poll(leg_a_ready, 10, "腿A ack 落 mqtt-agent 且与原信同页")
        pub_msgs = _b11_messages(port, tok, "public")
        expect(not _b11_has_msg(pub_msgs, ack_a),
               "腿A ack 仍留 public（未按原信 ns 落库）")

        # ---- 腿 B：panel send（mqtt-agent 视图）→ ack 发回 public results ----
        st, resp = _a6b_json(port, "/api/send", tok, method="POST", csrf=True,
                             body={"ns": "mqtt-agent", "to": seat,
                                   "body": "b11-badge-legB"})
        expect(st == 200 and resp.get("msg_id"),
               f"panel send 失败 st={st} resp={resp}")
        mid_b = str(resp["msg_id"])
        expect(resp.get("ns") == "mqtt-agent",
               f"panel send 目标 ns 应为 mqtt-agent：{resp}")
        ack_b_payload = _b11_ack("mqtt-agent", seat, "webui-gateway", mid_b)
        ack_b = ack_b_payload["id"]
        _b10_publish(env, _b11_topic("public", "results", "webui-gateway"),
                     ack_b_payload)

        def leg_b_ready():
            msgs = _b11_messages(port, tok, "mqtt-agent")
            row = next((m for m in msgs if m.get("msg_id") == ack_b), None)
            return (row if row is not None and row.get("reply_to") == mid_b
                    and row.get("from") == seat
                    and _b11_has_msg(msgs, mid_b) else None)

        _b10_poll(leg_b_ready, 10, "腿B send 行+ack 同落 mqtt-agent")

        # 去重腿：同 target 第二条 ack（QoS1 重投形态），两行均落原信 ns；
        # 前端单流 isReceipt 按原信 id 聚合 ⇒ 同 target 两条 ack 只亮一个徽标。
        ack_b2_payload = _b11_ack("mqtt-agent", seat, "webui-gateway", mid_b)
        ack_b2 = ack_b2_payload["id"]
        _b10_publish(env, _b11_topic("public", "results", "webui-gateway"),
                     ack_b2_payload)
        _b10_poll(
            lambda: len([m for m in _b11_messages(port, tok, "mqtt-agent")
                         if m.get("reply_to") == mid_b
                         and str(m.get("body") or "").startswith("ack:")]) >= 2,
            10, "去重腿：同 target 两条 ack 均落 mqtt-agent")
        pub_msgs = _b11_messages(port, tok, "public")
        expect(not any(m.get("msg_id") in (ack_b, ack_b2) for m in pub_msgs),
               "腿B ack 仍留 public（未按原信 ns 落库）")
        space_js = _space_js_text()
        expect("^ack:[0-9a-f]{8,}$" in space_js
               and "m.via === 'result'" in space_js
               and "m.via === 'sync-result'" in space_js,
               "单流回执过滤锚缺失（isReceipt ack:<hex> 收窄/双 via 判据）")

        # ---- 同 ns 回归腿：public 内原信+ack 仍同落 public ----
        mid_c = uuid.uuid4().hex
        _b10_publish(env, _b11_topic("public", "inbox", "webui-gateway"),
                     _b10_msg(mid_c, "b11-badge-pub", "public",
                              "webui-gateway", "b11-badge-legC"))
        _b10_poll(lambda: _b10_archive_count(data, mid_c), 10,
                  "同ns 原信落库（public）")
        ack_c_payload = _b11_ack("public", "webui-gateway", "b11-badge-pub",
                                 mid_c)
        ack_c = ack_c_payload["id"]
        _b10_publish(env, _b11_topic("public", "results", "b11-badge-pub"),
                     ack_c_payload)

        def leg_c_ready():
            msgs = _b11_messages(port, tok, "public")
            row = next((m for m in msgs if m.get("msg_id") == ack_c), None)
            return (row if row is not None
                    and row.get("from") == "webui-gateway"
                    and _b11_has_msg(msgs, mid_c) else None)

        _b10_poll(leg_c_ready, 10,
                  "同ns ack 仍落 public 且 acker=webui-gateway@public")
        print("[b11-webui-acked-badge] 腿A/腿B 跨 ns ack 均落原信 ns；"
              "同 target 双 ack 均落 mqtt-agent（前端单流 isReceipt 聚合）；"
              "同 ns 腿零变化；ack 信封全部 build_message 同源（A/B "
              "acker=AI 席，C acker=webui-gateway@public）")
    finally:
        if p.poll() is None:
            p.terminate()




def case_b11_fromlabel_fromns(env: Env) -> None:
    """V-2-1（R-1 改写）：fromLabel 按「跨 ns id@ns / 同 ns 裸 id（无空格）」。

    4 腿（批13 R-1 预登记改写，原 6 腿 A-7 旧口径作废）：
      · 同 ns 裸 id（机端）
      · 跨 ns id@ns（机端 + 双池 human-user）
      · 历史行无 from_ns ⇒ 回退 msg.ns（同 ns ⇒ 裸）
      · 双池席位同规则（public 视图 human-user/webui-gateway 均裸）
    """
    node = shutil.which("node")
    expect(node, "未找到 node：V-2-1 需真执行 space_threads.js 当前源码")
    js_root = env.tmp / f"b11-fromlabel-js-{uuid.uuid4().hex[:6]}"
    js_root.mkdir(parents=True, exist_ok=True)
    shutil.copy2(ASSETS_DIR / "js" / "pages" / "space_threads.js",
                 js_root / "space_threads.js")
    probe = env.tmp / f"b11-fromlabel-probe-{uuid.uuid4().hex[:6]}.mjs"
    probe.write_text(
        "import { pathToFileURL } from 'node:url';\n"
        f"const mod = await import(pathToFileURL({json.dumps(str(js_root / 'space_threads.js'))}).href);\n"
        "const fromLabel = mod.fromLabel;\n"
        "const failures = [];\n"
        "if (typeof fromLabel !== 'function') {\n"
        "  failures.push({ leg: 'export', reason: 'space_threads.js 未导出 fromLabel' });\n"
        "} else {\n" + """
const legs = [
  ['同ns裸', [
    [{ from: 'zcode-main', from_ns: 'mqtt-agent' }, 'mqtt-agent', 'zcode-main'],
  ]],
  ['跨ns@', [
    [{ from: 'zcode-main', from_ns: 'other-ns' }, 'mqtt-agent', 'zcode-main@other-ns'],
    [{ from: 'human-user', from_ns: 'public' }, 'mqtt-agent', 'human-user@public'],
  ]],
  ['历史回退', [
    [{ from: 'human-user', ns: 'mqtt-agent' }, 'mqtt-agent', 'human-user'],
    [{ from: 'human-user', ns: 'other-ns' }, 'mqtt-agent', 'human-user@other-ns'],
  ]],
  ['双池同规则', [
    [{ from: 'human-user', from_ns: 'public' }, 'public', 'human-user'],
    [{ from: 'webui-gateway', from_ns: 'public' }, 'public', 'webui-gateway'],
  ]],
];
for (const [leg, pairs] of legs) {
  for (const [msg, viewNs, want] of pairs) {
    const got = fromLabel(msg, viewNs);
    if (got !== want) failures.push({ leg, msg, viewNs, want, got });
    if (got.includes(' @ ')) failures.push({ leg, msg, viewNs, want, got, reason: '格式含空格' });
  }
}
""" + "}\n"
        "console.log('__B11_FROMLABEL__=' + JSON.stringify({ ok: failures.length === 0, failures }));\n"
        "process.exit(0);\n",
        encoding="utf-8")
    r = subprocess.run([node, str(probe)], capture_output=True, text=True,
                       encoding="utf-8", errors="replace", timeout=60,
                       cwd=str(HERE), env=env.subenv)
    result = None
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B11_FROMLABEL__="):
            result = json.loads(line[len("__B11_FROMLABEL__="):])
            break
    expect(result is not None,
           f"fromLabel 探针未输出（exit={r.returncode}）；"
           f"stdout尾={(r.stdout or '')[-400:]!r} "
           f"stderr尾={(r.stderr or '')[-400:]!r}")
    expect(r.returncode == 0 and result.get("ok") is True,
           f"fromLabel 断言失败：{result.get('failures')}；"
           f"stderr尾={(r.stderr or '')[-300:]!r}")
    print("[b11-fromlabel-fromns] 4 腿：同 ns 裸 / 跨 ns id@ns（无空格）/ "
          "历史回退 msg.ns / 双池同规则")




def case_b11_unregister_ns_prefix(env: Env) -> None:
    """V-4-1 四腿：前缀命中单选 / 嵌套 ns rsplit / 不命中回落 / 裸 id 消歧+legacy 警告。

    R-4 语义（D-6）：前缀命中判定只看中心库，raw 对 raw（stem==id_part 且
    cfg.namespace==ns_part）；不命中/裸 id 整体回落 find_identity 现行为。
    """
    # 夹具：同 id 两 ns（消歧+前缀单选）、嵌套 ns 同名 id（rsplit 只切最后 /）
    for aid, ns in (("b11-hu", "b11-orale"), ("b11-hu", "b11-other"),
                    ("b11-nest", "b11-a/b"), ("b11-nest", "b11-a")):
        rc, out, err = env.register(aid, ns=ns)
        expect(rc == 0, f"B11 注册失败 {aid}@{ns}：{out}{err}")
    for ns in ("b11-orale", "b11-other"):
        env.seed(ns, "b11-hu", _card("b11-hu", []), _status("online"))

    # 腿①a 裸 id 两 ns 同名 ⇒ 消歧 rc2（行为不变）
    rc, out, err = env.cli("unregister", "b11-hu")
    expect(rc == 2 and "多个项目" in (out + err),
           f"B11 裸 id 应消歧 rc2，实得 {rc}: {out}{err}")

    # 腿①b 前缀命中单选：--purge --yes 只删 b11-orale，另一 ns 身份与
    # retained 不动（默认档只清 retained，不删 toml——用不可逆档才能验证
    # 「单选」落到正确文件；两档行为与裸 id 一致由下方 1c 覆盖）。
    rc, out, err = env.cli("unregister", "b11-orale/b11-hu",
                           "--purge", "--yes")
    expect(rc == 0 and "已清总线记录：b11-orale/b11-hu" in out,
           f"B11 前缀命中应 rc0，实得 {rc}: {out}{err}")
    expect(not env.central("b11-orale", "b11-hu").exists(),
           "B11 前缀 --purge 未删除选中 ns 的身份文件")
    expect(env.central("b11-other", "b11-hu").exists(),
           "B11 前缀清错 ns：另一 ns 的身份被误删")
    snap = _b11_read_retained(env, [
        _b11_topic("b11-orale", "card", "b11-hu"),
        _b11_topic("b11-other", "card", "b11-hu")])
    expect(_b11_topic("b11-orale", "card", "b11-hu") not in snap,
           f"B11 前缀 unregister 未清选中 retained：{snap}")
    expect(_b11_topic("b11-other", "card", "b11-hu") in snap,
           f"B11 前缀 unregister 误清另一 ns retained：{snap}")

    # 腿①d 默认档前缀（修复令② P3）：只清 retained，不删 toml
    rc, out, err = env.cli("unregister", "b11-other/b11-hu")
    expect(rc == 0 and "已清总线记录：b11-other/b11-hu" in out,
           f"B11 前缀默认档应 rc0，实得 {rc}: {out}{err}")
    expect(env.central("b11-other", "b11-hu").exists(),
           "B11 前缀默认档误删本地配置（应只清 retained）")
    snap_default = _b11_read_retained(
        env, [_b11_topic("b11-other", "card", "b11-hu")])
    expect(_b11_topic("b11-other", "card", "b11-hu") not in snap_default,
           f"B11 前缀默认档未清 retained：{snap_default}")

    # 腿①c 清掉一个后裸 id 唯一 ⇒ rc0（裸 id 行为不变）
    rc, out, err = env.cli("unregister", "b11-hu")
    expect(rc == 0 and "已清总线记录：b11-other/b11-hu" in out,
           f"B11 裸 id 唯一命中应 rc0，实得 {rc}: {out}{err}")

    # 腿② 嵌套 ns：rsplit('/',1) 切出 ns='b11-a/b'、id='b11-nest'
    rc, out, err = env.cli("unregister", "b11-a/b/b11-nest")
    expect(rc == 0 and "已清总线记录：b11-a/b/b11-nest" in out,
           f"B11 嵌套 ns 前缀应命中 b11-a/b，实得 {rc}: {out}{err}")
    expect(env.central("b11-a", "b11-nest").exists(),
           "B11 嵌套切分错误：b11-a 下的同名身份被误清")

    # 腿③ 不命中回落现行为：rc2（legacy 兜底路径/无法确定 ns），不静默成功
    rc, out, err = env.cli("unregister", "b11-nope/b11-nest")
    expect(rc == 2 and "无法确定" in (out + err),
           f"B11 前缀不命中应回落 rc2，实得 {rc}: {out}{err}")

    # 腿④ 中心库检索仍可用（旧 legacy 栈退役后不依赖遗留扫描）
    import confsel_identity
    found = confsel_identity.find_identity("b11-hu")
    central_other = env.central("b11-other", "b11-hu")
    expect(any(str(p) == str(central_other) for p, _cfg in found),
           f"B11 中心库身份检索异常：{found}")
    print("[b11-unregister-ns-prefix] 前缀单选/另一 ns retained 保留/默认档只清 retained/"
          "裸 id 消歧与唯一/嵌套 rsplit/不命中回落/中心库检索 七腿全过")




def case_b11_parallel_equivalence(env: Env) -> None:
    """V-3-1/V-3-2 等价腿（主裁 A 案）：jobs=1 vs jobs=4 六个轻/中档格双跑。

    逐格判定必须一致；两跑 EXIT=0；跑后本 run broker 口无 LISTEN、无
    cmdline 含 run tmp 前缀的 mosquitto。重档 12-15 格 A/B 是合流前一次性
    门禁（交付信实测），不在每轮全量内——否则单格 ~6min 会破 ≤8min。
    修复令②：附加 --jobs>1 与 --port 互斥负向腿；嵌套 jobs=4 改走内部
    MATRIX_BASE_PORT 通道；嵌套基址用连续 4 口空闲块。
    """
    # 腿⓪：--jobs>1 与 --port 互斥（rc2 用法错误，不得起 broker）
    r_neg = subprocess.run(
        [env.python, str(TESTS_DIR / "selftest_matrix.py"),
         "--jobs", "4", "--port", str(_free_port()),
         "--case-exact", "compile", "--allow-dirty"],
        capture_output=True, text=True, encoding="utf-8",
        errors="replace", cwd=str(HERE), env=dict(env.subenv), timeout=120)
    neg_text = (r_neg.stdout or "") + (r_neg.stderr or "")
    expect(r_neg.returncode == 2 and
           ("仅与 --jobs 1 同用" in neg_text or "不得并用" in neg_text),
           f"B11 互斥腿应 rc2（--jobs>1 与 --port）：{r_neg.returncode}: "
           f"{neg_text[-400:]}")

    nested_env_base = os.environ.get("MATRIX_NESTED_BASE")
    if nested_env_base:
        base = int(nested_env_base)
        # ⭐ 批16 T4（R-6）继承路径审计结论：**此处缺越界校验**。
        #   外层 `_validate_jobs_layout` 只保证 `base + 100*(jobs+1) + 500 - 1 <= 65535`
        #   （预留块=500 口），但本格嵌套 matrix 的 jobs=4 档实际需要
        #   `base + 100*(4+1) + 500 - 1 = base + 999` —— 差的正是 500。
        #   ⇒ 外层 jobs 较小时（如 jobs=1：只保证 base+699<=65535），继承来的
        #     base 可落在 [64537..64536+500] 区，内层 jobs=4 起不来 ⇒ 同一假红。
        #   这里补同一预算校验：越界即明确失败（不静默走到内层 rc2）。
        _budget = _b11_nested_budget()
        expect(base + _budget <= 65535,
               f"B11 继承基址 {base} 越界：base+嵌套预算({_budget})="
               f"{base + _budget} > 65535（外层预留块只留了 "
               f"{NESTED_BLOCK_SIZE} 口，内层 jobs={MAX_JOBS} 需 "
               f"{_budget}，差 {_budget - NESTED_BLOCK_SIZE}）")
        if not _b11_block_free(base, 4):
            # 批24 T3（R-4c/L-37·D-6）：继承基址的 4 口 broker 锚点可能被
            # 本机外部服务占用（实测 OINA 占 21200-21203）。此时正向沿
            # PORT_WINDOW_SIZE 扫 ≤20 步，取首个同时满足嵌套预算与 4 口
            # 空闲的块；不向低扫——低段是外层 worker 窗口，会撞并发跑格。
            # 嵌套子格只固定 bind base..base+3，其余端口由内层动态分配，
            # 故 4 口锚点判据足够（D-6 人裁锁定）。
            old_base = base
            for _step in range(1, _B11_RELOCATE_TRIES + 1):
                cand = old_base + PORT_WINDOW_SIZE * _step
                if cand + _budget > 65535:
                    break
                if _b11_block_free(cand, 4):
                    base = cand
                    break
            expect(base != old_base,
                   f"B11 外层预留嵌套块 {old_base}-{old_base + 3} 被占，"
                   f"且正向 {_B11_RELOCATE_TRIES} 步内未找到满足预算"
                   f"（c+{_budget}<=65535）的空闲 4 口块（环境冲突）")
            print(f"      · b11 继承嵌套基址 {old_base} 的 4 口锚点被占——"
                  f"正向改址 {old_base}→{base}"
                  f"（+{base - old_base}，嵌套预算 {_budget} 保持）")
    else:
        base = _b11_alloc_port_block(4)
    runs: dict[int, dict[str, str]] = {}
    for jobs in _B11_NESTED_JOBS:
        cenv = dict(env.subenv)
        # 嵌套 matrix 用自己的一整套端口布局：清掉外层 worker 窗口/内部基址，
        # 避免 jobs=1 的 _free_port 落回外层窗口（父进程阻塞时虽不撞，但会让
        # 「jobs=1=旧路径」失真）；MATRIX_KEEP 也不外传（避免嵌套留目录）。
        cenv.pop("MATRIX_PORT_WINDOW", None)
        cenv.pop("MATRIX_NESTED_BASE", None)
        cenv.pop("MATRIX_BASE_PORT", None)
        cenv.pop("MATRIX_KEEP", None)
        cenv["PYTHONUNBUFFERED"] = "1"
        argv = [env.python, str(TESTS_DIR / "selftest_matrix.py"),
                "--jobs", str(jobs),
                "--case-exact", ",".join(_B11_EQUIV_SUBSET),
                "--allow-dirty"]
        if jobs == 1:
            argv += ["--port", str(base)]      # jobs=1：--port 合法
        else:
            # 修复令② P1 配套：并行基址走内部通道，不再用 --port（互斥）
            cenv["MATRIX_BASE_PORT"] = str(base)
        r = subprocess.run(
            argv, capture_output=True, text=True, encoding="utf-8",
            errors="replace", cwd=str(HERE), env=cenv, timeout=900)
        combined = (r.stdout or "") + "\n" + (r.stderr or "")
        expect(r.returncode == 0,
               f"B11 等价腿 jobs={jobs} 应 EXIT=0，实得 {r.returncode}："
               f"{combined[-800:]}")
        verdicts = _b11_parse_verdicts(combined)
        expect(set(verdicts) == set(_B11_EQUIV_SUBSET),
               f"B11 等价腿 jobs={jobs} 逐格判定不全：{verdicts}")
        runs[jobs] = verdicts
        _b11_no_residual(base, 1 if jobs == 1 else 4)
    expect(runs[1] == runs[4],
           f"B11 并行/串行逐格判定不一致：jobs1={runs[1]} jobs4={runs[4]}")
    print("[b11-parallel-equivalence] 互斥 rc2 腿过；jobs=1 vs jobs=4 六格判定一致；"
          "两跑 broker 口无 LISTEN、无残留 mosquitto")




def case_b15_bundle_sync(env: Env) -> None:
    """V-6-1/2（批15 R-6）：sync 子命令七腿——同步/只报不删/rc 契约/双锚防半同步。

    沙箱铁律（矩阵腿绝不碰真实 ~/.zcode/skills 与真实 .agents）：整格在
    env.tmp 里的 scratch 主检出上跑，**user 锚经 Path.home 打补丁**指到
    scratch/fakehome；产品侧锚点发现一律经该补丁解析（confsel_bundle 的
    discover_bundle_anchors 用 Path.home()）。补丁在 finally 还原，即使断言
    红也不污染后续格。

    模块加载：importlib 只读加载**本工作树** code/confsel_bundle.py（照 b8 腿
    spec_from_file_location 形态）——被测的是本槽新写的 sync_bundle，不是
    用户级旧副本。sync 收尾的 bundle_check 经 here 透传定域到 scratch（修复令
    ①：同步哪个仓库就复核哪个仓库；早期版本的模块级 __file__ 补丁随之拆除）。

    七腿：
      ① 正向（V-6-1）：user 某 manifest 文件改脏 + proj 某文件删除 → sync
         rc0、字节恢复==源、输出含 SYNC 与 drift=0；
      ② EXTRA 只报不删：user/scripts/x_extra.py → 输出 EXTRA、rc1、文件仍在；
      ③ UNLISTED 只报不删：code/y_unlisted.py → 输出 UNLISTED、rc1、文件仍在；
      ④ 非主检出 rc2：.git 是文件 ⇒ rc2 + 「仅限主检出」；
      ⑤ 锚缺失 rc1 防半同步：删 user 锚 → rc1 + 「锚缺失」+ proj 脏文件未被恢复
         （证明**一件都没拷**）；
      ⑥ CLI 接线：agentc.py sync --help rc0 且措辞含「只报不删」「仅限主检出」；
      ⑦ SKILL 版本行不动：同步后两锚 SKILL.md 与源逐字节一致（内容原样拷，
         版本行不自动递增）。
    """
    import contextlib
    import importlib.util
    import io as _io
    import tempfile as _tf

    spec = importlib.util.spec_from_file_location(
        "b15_confsel_bundle", str(APP_DIR / "confsel_bundle.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    expect(hasattr(mod, "sync_bundle") and hasattr(mod, "discover_bundle_anchors"),
           "b15 sync：confsel_bundle 缺 sync_bundle/discover_bundle_anchors"
           "（R-6 未实现——基线红即可）")
    manifest = mod.BUNDLE_MANIFEST

    root = Path(_tf.mkdtemp(prefix="b15-sync-", dir=str(env.tmp)))
    scratch = root / "scratch"
    fakehome = scratch / "fakehome"
    (scratch / ".git").mkdir(parents=True)     # 主检出：.git 是**目录**
    # scratch code/ 按 manifest 的相对路径铺齐（含 deploy/mosquitto.conf）
    for rel in manifest.values():
        dst = scratch / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(REPO_ROOT / rel, dst)
    (scratch / "references").mkdir()
    shutil.copyfile(REPO_ROOT / "references" / "README.md",
                    scratch / "references" / "README.md")

    proj = scratch / ".agents" / "skills" / "mqtt-agent"
    user = fakehome / ".zcode" / "skills" / "mqtt-agent"

    def _build_anchor(anchor: Path, skill_text: str | None = None) -> None:
        """按 bundle 目录形态铺一整套副本（scripts/+references/+SKILL.md）。"""
        (anchor / "scripts").mkdir(parents=True)
        (anchor / "references").mkdir(parents=True)
        for name, rel in manifest.items():
            dst = anchor / "scripts" / name
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(scratch / rel, dst)
        shutil.copyfile(scratch / "references" / "README.md",
                        anchor / "references" / "README.md")
        # SKILL 源=proj（现状真源，repo 根 canonical 由 T3 入库）；版本行故意
        # 与真实值不同——腿⑦ 只断言「拷过去不改写」，不锚具体版本号。
        anchor.joinpath("SKILL.md").write_text(
            skill_text if skill_text is not None else
            "---\nname: mqtt-agent\n---\n**skill 版本：0.0.0-b15-fixture**\n"
            "（矩阵 b15 沙箱夹具）\n", encoding="utf-8")

    _build_anchor(proj)
    # user 锚 deliberately 用**过期** SKILL（内容不同）⇒ 腿① 的同步必然真拷它，
    # 腿⑦ 的「拷过去≠改写」才有可观测面（两边内容相同就测不出改写）。
    _build_anchor(user, "**skill 版本：0.0.0-stale**\n（过期副本，待同步）\n")

    def _sync() -> tuple[int, str]:
        """就地调 sync_bundle（stdout/stderr 合并捕获，断言文案用）。"""
        buf = _io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
            rc = mod.sync_bundle(here=scratch / "code")
        return rc, buf.getvalue()

    def _check() -> tuple[int, str]:
        """就地调 bundle_check（here 定域 scratch；捕获形态与 _sync 同款）。"""
        buf = _io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
            rc = mod.bundle_check(here=scratch / "code")
        return rc, buf.getvalue()

    prev_home = Path.__dict__["home"]          # 类字典里的原始 classmethod 描述符
    # Path.home 补丁：产品侧 discover_bundle_anchors 用它解析 user 锚 ⇒ 只指向
    # scratch 内的 fakehome，真实 ~/.zcode/skills 全程不可达。
    Path.home = classmethod(lambda cls: fakehome)
    try:
        # ── 沙箱自证（先于任何同步动作；失败即「腿在测真实锚点」）──
        _r, _c, _p, _u = mod.discover_bundle_anchors(scratch / "code")
        expect(_r == scratch.resolve(),
               f"沙箱自证：repo_root 应解析到 scratch（实得 {_r}）")
        expect(_p == proj.resolve(),
               f"沙箱自证：proj 锚应解析到 scratch 内（实得 {_p}）")
        expect(_u.resolve() == user.resolve(),
               f"沙箱自证：user 锚应经 Path.home 补丁落到 fakehome（实得 {_u}）"
               f"——补丁失效时会读到真实 ~/.zcode/skills")

        # ── 腿① 正向（V-6-1）：造漂移 → sync 后回到源 ──
        (user / "scripts" / "common_config.py").write_text("drift-by-matrix\n", encoding="utf-8")
        (proj / "scripts" / "agentc.py").unlink()
        rc, out = _sync()
        expect(rc == 0,
               f"腿① sync 应 rc0（同步后一致），实得 {rc}：\n{out[-1200:]}")
        expect((user / "scripts" / "common_config.py").read_bytes()
               == (scratch / "code" / "common_config.py").read_bytes(),
               "腿① user 锚被改脏的 manifest 文件未恢复为源字节")
        expect((proj / "scripts" / "agentc.py").is_file()
               and (proj / "scripts" / "agentc.py").read_bytes()
               == (scratch / "code" / "agentc.py").read_bytes(),
               "腿① proj 锚被删的 manifest 文件未补齐为源字节")
        expect("SYNC" in out, f"腿① 输出必须含「SYNC」行（文件清单）：\n{out[-800:]}")
        expect("drift=0" in out,
               f"腿① 输出必须含自动复跑 bundle-check 的「drift=0」：\n{out[-800:]}")

        # ── 腿⑦ SKILL 版本行不动：两锚 SKILL.md 与源逐字节一致 ──
        # user 锚起点是过期内容 ⇒ 本次同步必然**真拷** SKILL.md（于是「拷过去
        # ≠ 改写」有可观测面；若两边同内容，「改写」突变测不出来 —— 实测踩到）。
        expect("SKILL.md" in out, f"腿⑦ 同步输出须列 SKILL.md：\n{out[-800:]}")
        expect((proj / "SKILL.md").is_file() and (user / "SKILL.md").is_file(),
               "腿⑦ 同步后两锚都应有 SKILL.md")
        expect((user / "SKILL.md").read_bytes()
               == (proj / "SKILL.md").read_bytes(),
               "腿⑦ user/SKILL.md 与 proj/SKILL.md 应逐字节一致（未改写）")
        expect(b"0.0.0-b15-fixture" in (user / "SKILL.md").read_bytes(),
               "腿⑦ SKILL.md 内容被改写（版本行不得自动递增/重写）")

        # ── 腿⑦a 前向兼容：repo 根 canonical SKILL.md 优先于 proj 真源 ──
        # T3 把 SKILL.md 入库到 repo 根后，源解析第一档必须生效；此处先造出
        # canonical 再断言两锚取它——防止将来顺序写反（回退到 proj 就测不到）。
        canonical = scratch / "SKILL.md"
        canonical.write_text("**skill 版本：0.0.0-b15-canonical**\n", encoding="utf-8")
        try:
            # 修复令②（task 互审 78c7b2ea / D-13 补一半）：canonical 与双副本
            # 不同 ⇒ check 的 repo 列必须改指 root canonical 并报 DIFF——否则
            # T3 入库真源成为 check 盲区（漂移恒绿）。
            crc, cout = _check()
            expect(crc == 1 and "SKILL.md" in cout and "DIFF" in cout
                   and "drift=1" in cout,
                   f"腿⑦a canonical 与双副本不同时 check 应报 SKILL DIFF/"
                   f"drift=1，实得 rc={crc}：\n{cout[-800:]}")
            rc, out = _sync()
            expect(rc == 0,
                   f"腿⑦a canonical SKILL.md 在场时 sync 应 rc0，实得 {rc}：\n{out[-800:]}")
            expect("drift=0" in out,
                   f"腿⑦a canonical 在场 sync 后应 drift=0（repo 列已改指 "
                   f"canonical），实得：\n{out[-800:]}")
            for label, anchor in (("proj", proj), ("user", user)):
                expect((anchor / "SKILL.md").read_bytes() == canonical.read_bytes(),
                       f"腿⑦a canonical 在场时 {label} 锚 SKILL.md 应取 repo 根版本"
                       f"（源解析顺序第一档失效）")
        finally:
            canonical.unlink(missing_ok=True)

        # ── 腿② EXTRA 只报不删 ──
        extra = user / "scripts" / "x_extra.py"
        extra.write_text("x_extra = 1\n", encoding="utf-8")
        rc, out = _sync()
        expect("EXTRA" in out, f"腿② 多余文件必须报 EXTRA：\n{out[-800:]}")
        expect("x_extra.py" in out, f"腿② EXTRA 行应指名文件：\n{out[-800:]}")
        expect(rc == 1, f"腿② EXTRA 在场时 sync 应 rc1（复跑 check 定码），实得 {rc}")
        expect(extra.is_file(), "腿② EXTRA 文件被删（只报不删铁律失守）")
        extra.unlink()

        # ── 腿③ UNLISTED 只报不删 ──
        unlisted = scratch / "code" / "y_unlisted.py"
        unlisted.write_text("y_unlisted = 1\n", encoding="utf-8")
        rc, out = _sync()
        expect("UNLISTED" in out, f"腿③ 未登记源文件必须报 UNLISTED：\n{out[-800:]}")
        expect("y_unlisted.py" in out, f"腿③ UNLISTED 行应指名文件：\n{out[-800:]}")
        expect(rc == 1, f"腿③ UNLISTED 在场时 sync 应 rc1，实得 {rc}")
        expect(unlisted.is_file(), "腿③ UNLISTED 文件被删（只报不删铁律失守）")
        unlisted.unlink()

        # ── 腿⑤ 锚缺失 rc1 防半同步：删 user 锚 + 弄脏 proj → 一件不拷 ──
        shutil.rmtree(user)
        dirty_proj = proj / "scripts" / "common_config.py"
        dirty_proj.write_text("must-not-be-restored\n", encoding="utf-8")
        rc, out = _sync()
        expect(rc == 1, f"腿⑤ 单锚缺失 sync 应 rc1（rc2 属基准/非主检出族），实得 {rc}：\n{out[-800:]}")
        expect("锚缺失" in out, f"腿⑤ 必须报「锚缺失」：\n{out[-800:]}")
        expect(dirty_proj.read_text(encoding="utf-8") == "must-not-be-restored\n",
               "腿⑤ 锚缺失时仍发生拷贝（静默半同步）：proj 脏文件被恢复")
        expect(not user.exists(), "腿⑤ 锚缺失时不得顺手补建 missing 锚")
        # 复原 user 锚供 subsequent 断言面（腿⑥ 只用 --help，不需锚）
        _build_anchor(user)

        # ── 腿④ 非主检出 rc2：.git 是**文件**（worktree 形态）──
        scratch2 = root / "scratch2"
        (scratch2 / "code").mkdir(parents=True)
        for f in ("agentc.py", "config.example.toml"):
            shutil.copyfile(APP_DIR / f, scratch2 / "code" / f)
        (scratch2 / ".git").write_text("gitdir: /nowhere/.git/worktrees/x\n",
                                       encoding="utf-8")
        buf = _io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
            rc2 = mod.sync_bundle(here=scratch2 / "code")
        out2 = buf.getvalue()
        expect(rc2 == 2, f"腿④ worktree 形态（.git 为文件）必须 rc2，实得 {rc2}：{out2[-500:]}")
        expect("仅限主检出" in out2, f"腿④ rc2 文案须含「仅限主检出」：{out2[-500:]}")
    finally:
        Path.home = prev_home

    # ── 腿⑥ CLI 接线：sync 子命令可达且措辞合规（--help 无副作用）──
    r = subprocess.run([sys.executable, str(APP_DIR / "agentc.py"), "sync", "--help"],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", cwd=str(REPO_ROOT), env=dict(UTF8_ENV),
                       timeout=60)
    helped = (r.stdout or "") + (r.stderr or "")
    expect(r.returncode == 0, f"腿⑥ sync --help 应 rc0，实得 {r.returncode}：{helped[:500]}")
    expect("只报不删" in helped, f"腿⑥ help 文本须含「只报不删」：{helped[:500]}")
    expect("仅限主检出" in helped, f"腿⑥ help 文本须含「仅限主检出」：{helped[:500]}")
    print("[b15-bundle-sync] 七腿：正向 rc0/drift=0 + SKILL 原样 + EXTRA/UNLISTED "
          "只报不删 rc1 + 非主检出 rc2 + 锚缺失 rc1 零拷贝 + CLI 接线")
