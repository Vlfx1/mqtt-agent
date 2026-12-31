"""ops 领域 case 第 6 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import os
import re
import subprocess
import time
from matrix.core import CaseError, FAR_MACHINE, SCRATCH_NS, _card, _cfg_of, _status, _status_far_machine, dead_pid, expect, wait_online
from matrix.fixtures import _delivered_at, _ensure_sender_fixture, _inject_undelivered_row, _msg_state_by_body, _read_flag, spawn_receiver
from matrix.paths import HERE, TESTS_DIR
from matrix.support_b19 import _b19_burst_publish, _check_verdict_normalize, _strip_judged_at



def case_b15_delivered_state(env: Env) -> None:
    """V-1-1/V-1-2（R-1，exp T1）：呈递状态维度——真跑 `undelivered()` 状态机。

    ⭐ 为什么用「探针真跑状态机」而不是「跑真总线碰竞态」：
       R-1 的原缺陷（信落库标读但会话未唤醒）在真实总线里是**提交窗口竞态**，
       复现要赌时序，做不出确定性。本格用确定性注入点直接构造四种状态行，
       对 `undelivered()`/`mark_delivered()`/迁移 backfill 做状态机级断言。

    三腿（探针内 5 腿聚合为 18 断言）：
      ① 正常跑 ⇒ rc0 全绿（四态矩阵 + 互斥性 + 幂等性 + 迁移 backfill + 兜底语义）
      ② 变异 backfill-removed ⇒ rc1（**升级首挂载重放风暴**可观测——
         本机实测存量 526/810 行全 read=1，不 backfill 即全量重放）
      ③ 变异 no-read-filter / overwrite-first ⇒ rc1（互斥条件与 IS NULL 保护
         都不是装饰）

    ⚠️ V-1-1 的「退出输出含每封落库信完整块」这一面由 `receive-loop` 既有格
        + `isatty_deliver_read` 覆盖（真总线呈递块格式）；本格补的是**状态机
        契约**（修复前没有任何格能断言「已读未呈递」这个形态存在）。
    """
    probe = TESTS_DIR / "probes" / "b15_delivered_probe.py"
    expect(probe.is_file(), f"探针缺失：{probe}")

    def _run(extra_env: dict) -> subprocess.CompletedProcess:
        e = dict(env.subenv)
        e.update(extra_env)
        # 批20 T4（R-3）：本处原**不带 -I**——只改另外 6 处则 V-3-1 依旧不可能红
        # （spec v1.1 钉死落点）。补 -I 同时加 -X utf8：-I 会丢弃
        # PYTHONUTF8/PYTHONIOENCODING ⇒ stdio 回落 gbk ⇒ 打印 ✓/✗ 即炸；
        # -X utf8 是命令级强制（不依赖环境变量），与探针侧 reconfigure 双保险。
        return subprocess.run([sys.executable, "-X", "utf8", "-I", str(probe)],
                              capture_output=True, text=True,
                              encoding="utf-8", errors="replace",
                              cwd=str(HERE), env=e, timeout=120)

    # ① 正常腿：全绿
    r = _run({})
    expect(r.returncode == 0,
           f"探针正常腿应 rc0，实得 {r.returncode}\n{r.stdout[-800:]}{r.stderr[-400:]}")
    expect("全绿" in r.stdout, f"探针应报全绿：{r.stdout[-400:]}")

    # ② backfill 变异腿：存量已读信被当「未呈递」⇒ 重放风暴（必红）
    r = _run({"B15_MUTATION": "backfill-removed"})
    expect(r.returncode == 1,
           f"变异 backfill-removed 应 rc1（重放风暴必红），实得 {r.returncode}")
    expect("backfill" in r.stdout and "失败" in r.stdout,
           f"变异腿应精确指认 backfill 断言：{r.stdout[-600:]}")

    # ③ 互斥变异腿：朴素谓词与 unread() 重叠（必红）
    r = _run({"B15_MUTATION": "no-read-filter"})
    expect(r.returncode == 1,
           f"变异 no-read-filter 应 rc1（互斥断言必红），实得 {r.returncode}")
    expect("重叠" in r.stdout, f"变异腿应报重叠：{r.stdout[-600:]}")

    # ④ 幂等变异腿：朴素覆盖写改掉首次呈递时刻（必红）
    r = _run({"B15_MUTATION": "overwrite-first"})
    expect(r.returncode == 1,
           f"变异 overwrite-first 应 rc1（幂等断言必红），实得 {r.returncode}")

    # ── ⑤ live 腿 (a)：同窗两封连发 ⇒ 单封制只呈递 1 封 ─────────────────
    # 批19 T1（R-1，A1）：本腿断言**方向反转**（spec §六-5 点名改写）。
    # 批15 原断言「合并窗第二封也须呈递」+「须有 ≥2 个完整 id 行」建立在
    # 「打印=已消费」模型上——而该模型被批18 三席会签信漏读证伪。合并窗退役后
    # 同窗多封只呈递 1 封，其余保持未读、下窗重放。
    #
    # ⚠️ 不删本腿而改写：本腿价值在「同窗多封到达时 pull 的呈递数与库状态」，
    #   这正是 A1 的核心契约；删掉会让「多封到达」失去基线覆盖。
    rc, _, _ = env.register("tmp-b15-live")
    expect(rc == 0, "register tmp-b15-live 失败")
    cfg_live = _cfg_of(env, "tmp-b15-live")
    cfg_snd = _ensure_sender_fixture(env)

    out_live = env.tmp / "b15-live-deliver.log"
    p = spawn_receiver(env, cfg_live, timeout="40", out_path=out_live)
    wait_online(env, cfg_live, "tmp-b15-live")

    markers = ["b15-live-first-marker", "b15-live-second-marker"]
    # ⚠️ 批19 实测教训（本腿第一版改完即踩）：**不能用两次 `env.cli("send")`**。
    #   单封制下第一封到达 ⇒ pull 呈递后立即退出 ⇒ 第二次 send 时对端已离线，
    #   `send --ack` 因「15s 内未收到送达确认」返回非 0 ⇒ 本腿当场红（假红：
    #   测的是「第二次 send 时对端还在不在」而不是「同窗多封的呈递面」）。
    #   ⇒ 改为一次连接突发两封（毫秒级全部到达同一个活着的 pull）。
    mids_live = _b19_burst_publish(env, cfg_snd, cfg_live, markers,
                                   ns=SCRATCH_NS)
    expect(len(mids_live) == 2, f"live 腿(a)：突发发送失败，mids={mids_live}")
    try:
        p.wait(timeout=60)
    except subprocess.TimeoutExpired:
        p.kill()
        raise CaseError("live 腿(a)：pull 未退出（60s 未结束）")

    text = out_live.read_text(encoding="utf-8", errors="replace")
    ids = re.findall(r"([0-9a-f]{32})（reply 可直接用前 8 位）", text)
    expect(len(ids) == 1,
           f"live 腿(a)：单封制下同窗两封只应呈递 1 封，实得 {len(ids)} 个 id 行"
           f"（{[x[:8] for x in ids]}）：{text[-600:]}")
    expect("收信 1 封" in text,
           f"live 腿(a)：rc0 注脚应为「收信 1 封」：{text[-400:]}")
    for mid in ids:                       # 呈递封：read=1 + delivered 非空
        flag = _read_flag(env, cfg_live, mid)
        dl = _delivered_at(env, cfg_live, mid)
        expect(flag == 1, f"live 腿(a)：呈递封 {mid[:8]} 应 read=1，实得 {flag}")
        expect(dl is not None,
               f"live 腿(a)：呈递封 {mid[:8]} 应 delivered_at 非空（呈递即标）")
    # 未呈递那封：已入库（P-2）但 read=0 + delivered NULL（零重复标读）
    un_presented = [mk for mk in markers if mk not in text]
    expect(len(un_presented) == 1,
           f"live 腿(a)：应恰有 1 封未出现在输出里（未呈递），实得 {un_presented}")
    for mk in un_presented:
        st = _msg_state_by_body(env, cfg_live, mk)
        expect(st is not None,
               f"live 腿(a)：未呈递信 {mk} 仍须已入库（P-2 入库不受单封制影响）")
        if st is not None:
            expect(st[0] == 0 and st[1] is None,
                   f"live 腿(a)：未呈递信 {mk} 须 read=0 + delivered NULL"
                   f"（零重复标读），实得 {st}")

    # ── ⑥ live 腿 (b)：事故态行 → 兜底段补呈且仅一次（V-1-2 全句）──────
    rc, _, _ = env.register("tmp-b15-rescue")
    expect(rc == 0, "register tmp-b15-rescue 失败")
    cfg_res = _cfg_of(env, "tmp-b15-rescue")

    # 注入 id：31 字符（'b15rescue' + 22 个 '0'）。刻意**不必与产品 uuid4 hex
    # 等长（32）**：id 只是主键字符串，断言不依赖长度。前缀保证不与本格其它
    # fixture 撞。task 互审 049849b6 顺手件②指认初版注释误写「32 hex」，已更正。
    inj_id = "b15rescue" + "0" * 22
    body_marker = "b15-rescue-body-marker"
    _inject_undelivered_row(env, cfg_res, {"id": inj_id, "body": body_marker})
    expect(_read_flag(env, cfg_res, inj_id) == 1,
           "live 腿(b) 前置：注入行应 read=1")
    expect(_delivered_at(env, cfg_res, inj_id) is None,
           "live 腿(b) 前置：注入行 delivered_at 应为 NULL（事故形态）")

    out_res = env.tmp / "b15-live-rescue.log"
    p2 = spawn_receiver(env, cfg_res, timeout="25", out_path=out_res)
    try:
        p2.wait(timeout=45)
        rc2 = p2.returncode
    except subprocess.TimeoutExpired:
        p2.kill()
        raise CaseError("live 腿(b)：兜底 pull 未按时退出")
    expect(rc2 == 0, f"live 腿(b)：兜底 pull 应 rc0（收到补呈即退），实得 {rc2}")

    text2 = out_res.read_text(encoding="utf-8", errors="replace")
    expect("补呈未递" in text2,
           f"live 腿(b)：stdout 须有「补呈未递」标签：{text2[-800:]}")
    expect(body_marker in text2,
           f"live 腿(b)：补呈须含正文：{text2[-800:]}")
    expect(inj_id in text2,
           f"live 腿(b)：补呈须含完整 id 行：{text2[-800:]}")
    expect(_delivered_at(env, cfg_res, inj_id) is not None,
           "live 腿(b)：补呈后 delivered_at 须非空")
    expect(_read_flag(env, cfg_res, inj_id) == 1,
           "live 腿(b)：read 须仍=1（兜底段只标 delivered，不标 read）")

    # 二次挂载：**不得**重放（V-1-2「已呈递信不重放」）
    out_res2 = env.tmp / "b15-live-rescue2.log"
    p3 = spawn_receiver(env, cfg_res, timeout="15", out_path=out_res2)
    try:
        p3.wait(timeout=30)
    except subprocess.TimeoutExpired:
        p3.kill()
        raise CaseError("live 腿(b)：二次挂载未按时退出")
    text3 = out_res2.read_text(encoding="utf-8", errors="replace")
    expect(body_marker not in text3,
           f"live 腿(b)：已呈递信不得重放（二次挂载仍打印了正文）：{text3[-600:]}")
    # 批15 窗② 自曝：本格起过 3 次 pull 子进程，都写过 tmp-b15-rescue 的
    # inbox.db(-wal/-shm)。Windows 的 sqlite 文件锁在进程退出后有短暂释放
    # 延迟 ⇒ **全量窗**里紧随其后的格/Env.cleanup 偶发 PermissionError 告警
    # （单格单跑不复现；窗①旧矩阵无本格故 0 条）。给一次短等让锁落，是最小
    # 且无副作用的加固（不改变任何断言语义）。
    time.sleep(0.5)
    expect("补呈未递" not in text3,
           f"live 腿(b)：二次挂载不应再有补呈块：{text3[-600:]}")

    print("[b15-delivered-state] 状态机 18 断言全绿 + 三变异精确翻红"
          " + live 腿(a)双封合并窗全呈递 + live 腿(b)事故态补呈且仅一次")




# ══════════════════ 批16 T4（exp）：R-6 b11 嵌套预算 ══════════════════
def case_b16_b11_nested_budget(env: Env) -> None:
    """V-6-1/V-6-2（R-6，exp T4）：alloc 纳入嵌套预留块预算。

    ⭐ 缺陷（批15 终窗 b11 一红一绿实证）：
      `_b11_alloc_port_block` 只校验 `base + count - 1 <= 65535`（本层 4 口），
      未管格内嵌套 matrix 需要 `base + 100*(jobs+1) + 500 - 1 = base + 999`。
      `_free_port()` 顺序分配、游标上移后会给出高段端口 ⇒ base 落进**996 口
      越界区**（64537..65532，命中率 996/16384 = 6.08%）⇒ 格内嵌套 jobs=4 起不
      来 ⇒ 概率假红（重跑即过，难定性）。

    修复口径：
      · 越界区 → 启动即拒并重抽（把「跑一半才假红」前移为干净拒绝）
      · 真可用布局（base+999<=65535）→ 不误拒（V-6-2）
      · 预算从**嵌套实跑档位** max(_B11_NESTED_JOBS)=4 推导，**不得**从
        MAX_JOBS=8 推导——后者会误拒 64137..64536 这 400 口真可用布局

    四腿（探针内）：预算推导+反向断言 / 996 口数学窗 / 边界精确 / 耗尽文案。
    """
    probe = TESTS_DIR / "probes" / "b16_t4_nested_budget.py"
    expect(probe.is_file(), f"探针缺失：{probe}")
    r = subprocess.run([sys.executable, "-X", "utf8", "-I", str(probe)],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", cwd=str(HERE),
                       env=dict(env.subenv), timeout=120)
    expect(r.returncode == 0,
           f"T4 探针应 rc0，实得 {r.returncode}\n{r.stdout[-900:]}{r.stderr[-400:]}")
    expect("ALL PASS" in r.stdout, f"探针应报 ALL PASS：{r.stdout[-600:]}")
    expect("越界区宽度应为 996 口" in r.stdout,
           f"必须断言 996 口越界区（req 数学窗）：{r.stdout[-700:]}")

    print("[b16-b11-nested-budget] 预算常量推导（拒 MAX_JOBS 误用）"
          " + 996 口越界区数学窗 + 边界精确 + 耗尽文案点名")




# ============ B20 T4：探针编码扫描断言格 ============

def case_b20_probe_encoding_scan(env: Env) -> None:
    """B20 T4：13 探针模块级 reconfigure 扫描断言（V-3-1 的守卫格）。

    ⭐ 为什么需要这一格（而不是只手工补齐两个探针）：
      补完就完，**下一个新探针漏了没人会知道**。本格把「模块级 reconfigure
      必须存在」变成结构性断言，新增探针漏写即红。

    ⚠️ 判据必须接受**多种合法写法**（我第一版脚本就因此假红过）：
      · `sys.stdout.reconfigure(...)` 直调
      · `for _s in ("stdout","stderr"): getattr(sys,_s).reconfigure(...)`（循环形态）
      · `if __name__ == "__main__":` 内的调用**也算**（模块级可执行语句）
      我第一版只匹配 `.reconfigure(` 字面直调，漏了 `getattr(...)` 循环形态，
      于是把 `b19_single_present_probe.py` 误判为「缺」——**检查命令自己假阳**
      （批19 方法论 #7 同族）。本格用 **AST** 扫 Call(func.attr=='reconfigure')，
      因此任何嵌套形态都能正确识别。

    ⚠️ 判据只要求「模块级可执行语句里出现 reconfigure 调用」，**不要求**具体写法。
       这样不锁死实现形态，也不会因重构（循环展开成两行直调）而假红。

    ⚠️ 但**不要**换成等价替代写法而不留 reconfigure（exp P2-2，批20 汇裁转办）：
      例如改用 `io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")` 重建
      stdout —— 功能上确实解决了编码问题，但**本扫描器只看 reconfigure 调用**，
      会判它「缺」= 假红。两条路二选一：
        (a) 保留 reconfigure 调用（哪怕不生效，写明缘由）—— 推荐，判据不用动；
        (b) 真要用替代写法 ⇒ **同时改本扫描器**（加对应 AST 判据分支），
            并补一条自证腿证明新写法被识别。
      ⇒ 这个约束本身有价值：它逼着「换编码方案」显式化，而不是让扫描器
         悄悄失效（批20 方法论：注释里的承诺也要当判据验）。

    反向/正向自证腿（防止扫描器恒绿）：
      · 反向：一段不含 reconfigure 的源码 ⇒ 必须判「无命中」
      · 正向：`for` + `getattr` 循环形态 ⇒ 必须判「有命中」（我第一版假红的那种）
    """
    import ast as _ast

    probes_dir = TESTS_DIR / "probes"
    probes = sorted(probes_dir.glob("*.py"))
    expect(probes, f"探针目录为空或不可读：{probes_dir}")

    def _module_level_reconfig_hits(tree) -> list:
        """模块级可执行语句（含 if/for/while/try/with 体内）里的 reconfigure 行号。

        递归下钻控制流语句——`for _s in (...): getattr(sys,_s).reconfigure(...)`
        这种循环形态必须被识别，否则会假红。
        """
        hits: list = []

        def _walk_no_funcs(node):
            """遍历节点树但**不下钻函数/类定义**——函数体内的调用不是模块级。

            ⚠️ 这是本格负向腿抓到的真缺陷：第一版用 `_ast.walk(st)` 直接扫，
                它会把 `def main(): sys.stdout.reconfigure(...)` 也算成模块级
                ⇒ 「被 import 时无效」的写法逃过检查（负向腿红）。
            """
            yield node
            for child in _ast.iter_child_nodes(node):
                if isinstance(child, (_ast.FunctionDef, _ast.AsyncFunctionDef,
                                      _ast.ClassDef, _ast.Lambda)):
                    continue
                yield from _walk_no_funcs(child)

        def scan(stmts) -> None:
            for st in stmts:
                # ⚠️ 顶层若就是 def/class，整棵子树都不是模块级可执行语句——
                #    必须**先跳过**，不能指望 _walk_no_funcs 内部过滤（它从 st
                #    本身开始 yield，会先吐出 FunctionDef 节点本身）。
                if isinstance(st, (_ast.FunctionDef, _ast.AsyncFunctionDef,
                                   _ast.ClassDef)):
                    continue
                for node in _walk_no_funcs(st):
                    if (isinstance(node, _ast.Call)
                            and isinstance(node.func, _ast.Attribute)
                            and node.func.attr == "reconfigure"):
                        hits.append(node.lineno)
                if isinstance(st, _ast.If):
                    scan(st.body)
                    scan(st.orelse)
                elif isinstance(st, (_ast.For, _ast.While)):
                    scan(st.body)
                    scan(st.orelse)
                elif isinstance(st, _ast.Try):
                    scan(st.body)
                    scan(st.orelse)
                    scan(st.finalbody)
                    for h in st.handlers:
                        scan(h.body)
                elif isinstance(st, _ast.With):
                    scan(st.body)

        scan(tree.body)
        return hits

    missing: list = []
    for probe in probes:
        src = probe.read_text(encoding="utf-8", errors="replace")
        try:
            tree = _ast.parse(src)
        except SyntaxError as exc:
            raise CaseError(f"探针语法错误：{probe.name}: {exc}") from exc
        if not _module_level_reconfig_hits(tree):
            missing.append(probe.name)

    expect(not missing,
           "以下探针缺**模块级** reconfigure（`-X utf8 -I` 下打印勾叉会 "
           f"UnicodeEncodeError）：{missing} —— "
           "在被 `python -I` 拉起的独立进程里，`-I` 丢弃 PYTHONUTF8/"
           "PYTHONIOENCODING ⇒ stdio 回落 locale（Windows=gbk）。"
           " 修法：在模块级（import 段之后，不要放 __main__ 内）写 "
           "for _s in ('stdout', 'stderr'): "
           "getattr(sys, _s).reconfigure(encoding='utf-8', errors='replace')")

    # ── 反向腿：不含 reconfigure 的源码必须判「无命中」（防恒绿） ──
    _bare = _ast.parse("import sys\nprint('x')\n")
    expect(not _module_level_reconfig_hits(_bare),
           "扫描器反向腿失败：不含 reconfigure 的源码竟被判为有命中 ⇒ 判据失真")

    # ── 正向腿：for + getattr 循环形态必须被认出（我第一版假红的形态） ──
    _loop_src = (
        "import sys\n"
        "for _s in ('stdout', 'stderr'):\n"
        "    try:\n"
        "        getattr(sys, _s).reconfigure(encoding='utf-8')\n"
        "    except (AttributeError, OSError):\n"
        "        pass\n"
    )
    expect(_module_level_reconfig_hits(_ast.parse(_loop_src)),
           "扫描器正向腿失败：for+getattr 循环形态未被识别 ⇒ 会误判合法探针为缺")

    # ── 负向腿：仅出现在函数体内的 reconfigure **不算**模块级 ──
    _func_only = (
        "import sys\n"
        "def main():\n"
        "    sys.stdout.reconfigure(encoding='utf-8')\n"
    )
    expect(not _module_level_reconfig_hits(_ast.parse(_func_only)),
           "扫描器负向腿失败：仅函数体内的 reconfigure 被误判为模块级 ⇒ "
           "会让「被 import 时无效」的写法逃过检查")

    print(f"    （{len(probes)} 探针扫描：全部有模块级 reconfigure；"
          "扫描器反向/正向/负向三腿自证通过）")
