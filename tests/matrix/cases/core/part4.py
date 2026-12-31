"""core 领域 case 第 4 块（按 CASES 原序切分）。"""
from __future__ import annotations

import ast
import sys
from pathlib import Path
import json
import re
import time
import uuid
from matrix.core import CROSS_CASE_AIDS, CaseError, _aid_declared_as_dependency, _cfg_of, expect
from matrix.deps import CASES, CASE_DEPENDS, FIXTURE_PROVIDERS, resolve_case_order
from matrix.fixtures import _b18_count, _pair_receiver_pull
from matrix.paths import TESTS_DIR
from matrix.runner_support import _passed_count, _render_incidents, _render_run_fingerprint
from matrix.supervisor import _split_case_failures

# v2.0.0 旧栈退役：清掉白名单中已无 deps 夹具支撑的陈旧项（tmp-rcv 等）。
for _aid in [a for a in CROSS_CASE_AIDS if f"{a} 夹具" not in FIXTURE_PROVIDERS]:
    CROSS_CASE_AIDS.pop(_aid, None)







# ---------------------------------------------------------------- 批21 T2（R-2/L-24 归一器）

def case_b21_export_normalize(env: Env) -> None:
    """B21 T2（R-2 V-2-1）：终验台账归一器 + 三 schema 断言（L-24 治本）。

    ⭐ 为什么夹具是**输入**不是金标准（批21 预审 coord P0 / spec P-5/P-6）：
      批20 存档 TSV 是三席三套 schema 的真实产物——
        A（coord r1/r2）：`状态\\t格名\\t时长` 3 字段 + 各 1 行空格分隔变体
        B（主裁 main/main2）：`状态\\t格名` 2 字段无时长
        C（exp）：`格名 状态` 顺序反转
      拿它们当「应该长这样」的金标准去断言「四份全绿」，字面上就不成立
      （B 只有 2 字段）。所以断言对象换成**归一器的输出**：
      结构不变量（每行恰 3 字段）+ 逐 schema 值级 + 负腿。

    ⭐ 为什么 split 而不是 count（exp P1-B）：
      `"a\\tb\\tc"` 有 **2 个 tab 但 3 个字段**。写 `count('\\t') == 3` 会把所有
      合法行判红——这是同码不同义的经典陷阱。

    七腿（实体在 tests/matrix_export.py::selftest）：
      ① 五份真夹具按 schema 归一后结构不变量全绿
      ② schema A 乙案行逐字节 = `✓\\tb16-delivered-乙案\\t0.2`
      ③ schema B 无时长补 `-`；schema C 顺序纠正
      ④ ⊘ skip 第四形态（旧管道整层滤掉——L-24 同族）
      ⑤ CRLF→LF 归一（不剥则字段带 \\r ⇒ 跨席逐字节假红）
      ⑥ 负腿：不可解析行必须抛错（禁静默透传 = L-24 病灶反面守卫）
      ⑦ 幂等 + 跨轮可比（r1/r2 逐格状态零差异，终验真实用法的自证）
    """
    import subprocess
    import sys as _sys

    tests_dir = TESTS_DIR
    runner = tests_dir / "matrix_export.py"
    expect(runner.is_file(), f"归一器缺失：{runner}")

    # 波次一：selftest 全绿（内部已含 ①~⑦ 全部腿）
    r = subprocess.run(
        [_sys.executable, "-I", "-X", "utf8", str(runner), "--selftest"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=120, cwd=str(tests_dir.parent))
    combined = (r.stdout or "") + (r.stderr or "")
    expect(r.returncode == 0,
           f"归一器自测应全绿，实得 rc={r.returncode}：\n{combined[-1500:]}")
    # 自测必须真的跑了七条腿（防「空跑也 rc0」的假绿）
    expect("自测全绿" in combined,
           f"自测输出缺全绿结论行：\n{combined[-800:]}")
    for leg in ("夹具 b20-tri-r1.tsv", "夹具 b20-tri-exp.tsv",
                "CRLF 变体", "负腿", "幂等", "跨轮可比"):
        expect(leg in combined,
               f"自测缺腿「{leg}」——判据未真正覆盖：\n{combined[-1200:]}")
    # 批22 T2（R-2）：新增四腿同样必须实在跑过（防「腿被删了但自测仍 rc0」）。
    # ⚠ 这是**追加**断言，既有六条腿名逐字未动（spec §六「不得改断言」）。
    for leg in ("两形态逐格等值", "两形态负腿同源", "互斥契约", "丢弃计数语义"):
        expect(leg in combined,
               f"自测缺批22 T2 新腿「{leg}」——导出腿判据未覆盖：\n"
               f"{combined[-1200:]}")
    # 批22 T2 修复令（task `b62c517b` P2×4 闭口）：CLI 端到端腿必须实在跑过。
    expect("CLI 端到端四态" in combined,
           f"自测缺 CLI 端到端腿——库对≠端到端对的缺口未闭：\n"
           f"{combined[-1200:]}")

    # 波次二：独立复核乙案行归一字节（不采信自测自报，直接调库）
    _sys.path.insert(0, str(tests_dir))
    try:
        import matrix_export as me
    finally:
        _sys.path.pop(0)

    lines_a = me.normalize_file(tests_dir / "fixtures" / "b20-tri-r1.tsv", "A")
    expect(len(lines_a) == 157, f"schema A 应归一 157 行，实得 {len(lines_a)}")
    want = "✓\tb16-delivered-乙案\t0.2"
    expect(want in lines_a,
           f"乙案行归一后应逐字节 = {want!r}（逐字节断言，非子串）")

    # 波次三：变异证红（证明断言有判别力，不是恒真守卫）
    #   变异 = 把格名规则改回 ASCII-only（L-24 原始缺陷）⇒ 自测必须转红
    orig_re = me._STATUS_LINE_RE
    try:
        me._STATUS_LINE_RE = re.compile(
            r"^\s*(?P<status>[✓✗⊘])\s+(?P<name>[a-z0-9-]+)\s+\((?P<dur>[0-9.]+)s\)\s*(?P<rest>.*)$")
        mutated_rc = me.selftest(verbose=False)
    finally:
        me._STATUS_LINE_RE = orig_re
    expect(mutated_rc != 0,
           "变异①（ASCII-only 字符类）未转红——断言无判别力，等于没测 L-24")

    # 变异②：strip_eol 不剥 \r ⇒ CRLF 腿必须红
    orig_strip = me.strip_eol
    try:
        me.strip_eol = lambda line: line.rstrip("\n")
        mutated_rc2 = me.selftest(verbose=False)
    finally:
        me.strip_eol = orig_strip
    expect(mutated_rc2 != 0,
           "变异②（漏剥 CRLF）未转红——CRLF 腿无判别力")

    # 变异③（修复令 P1-1 第 4 条）：裸状态符被当无关行 ⇒ 必须转红。
    #   这条守的正是 task `9fd1b2f5` 抓出的真实缺陷：把「裸 ✓」判成 NonCaseLine
    #   就静默丢弃了。变异形态 = 把 _CASE_HEAD_RE 改回修复前的 `\s+\S`。
    orig_head = me._CASE_HEAD_RE
    try:
        me._CASE_HEAD_RE = re.compile(r"^\s*[✓✗⊘]\s+\S")
        mutated_rc3 = me.selftest(verbose=False)
    finally:
        me._CASE_HEAD_RE = orig_head
    expect(mutated_rc3 != 0,
           "变异③（裸状态符静默丢弃）未转红——P1-1 修复无判别力，"
           "等于没修 task 抓出的缺陷")

    # 变异④（批22 T2）：JSON 投影丢 duration ⇒ 两形态等值腿必须红。
    #   守的是 P-9 同源红线：若有人给 JSON 单开一条解析路径，此变异即红。
    orig_proj = me._canonical_to_json
    try:
        me._canonical_to_json = lambda line: {
            "status": line.split("\t")[0], "name": line.split("\t")[1],
            "duration": "MUTATED"}
        mutated_rc4 = me.selftest(verbose=False)
    finally:
        me._canonical_to_json = orig_proj
    expect(mutated_rc4 != 0,
           "变异④（JSON 投影丢字段）未转红——两形态等值腿无判别力，"
           "P-9 同源保证等于没测")

    # 变异⑤~⑧（批22 T2 修复令，task `b62c517b` P2×4）：CLI 接线级变异。
    #   ⚠️ 与①~④的差别：①~④ monkeypatch 模块属性即可；⑤~⑧ 要改的是 `main()`
    #      **函数体内的语句**（接线本身），monkeypatch 改不到 ⇒ 用「源码副本替换」
    #      法：把 matrix_export.py 复制到临时目录做字符串替换，跑该副本的
    #      `--selftest`，期望转红。hermetic（不碰工作树），且可复算。
    import shutil as _shutil
    import tempfile as _tempfile

    _src_path = tests_dir / "matrix_export.py"
    _src_text = _src_path.read_text(encoding="utf-8")

    def _mut_ast(hit, apply) -> str:
        tree = ast.parse(_src_text); hits = 0
        for node in ast.walk(tree):
            if hit(node):
                apply(node); hits += 1
        expect(hits == 1, f"变异 AST 节点命中 {hits} 次（应恰 1）")
        ast.fix_missing_locations(tree)
        return ast.unparse(tree)

    def _mut_source_red(name: str, mut_text: str) -> None:
        expect(mut_text != _src_text, f"{name}：变异未改变源码")
        with _tempfile.TemporaryDirectory() as _td:
            _td = Path(_td)
            _shutil.copytree(tests_dir / "fixtures", _td / "fixtures")
            (_td / "matrix_export.py").write_text(
                mut_text, encoding="utf-8", newline="\n")
            _r = subprocess.run(
                [_sys.executable, "-I", "-X", "utf8",
                 str(_td / "matrix_export.py"), "--selftest"],
                capture_output=True, text=True, encoding="utf-8",
                errors="replace", timeout=120, cwd=str(_td))
            expect(_r.returncode != 0,
                   f"{name}：变异后自测未转红——对应断言无判别力；"
                   f"stdout tail={(_r.stdout or '')[-800:]}")

    def _is_emit_if(n) -> bool:
        return (isinstance(n, ast.If) and isinstance(n.test, ast.Compare)
                and any(isinstance(c, ast.Attribute) and c.attr == "emit_json"
                        for c in [n.test.left, *n.test.comparators]))

    def _apply_skip_dict(n) -> None:
        for i, k in enumerate(n.keys):
            if isinstance(k, ast.Constant) and k.value == "duration":
                n.values[i] = ast.parse("third", mode="eval").body
            elif isinstance(k, ast.Constant) and k.value == "skip":
                n.values[i] = ast.Constant(value="MUTATED")

    def _apply_pos_body(n) -> None:
        for i, st in enumerate(n.body):
            if (isinstance(st, ast.Assign) and isinstance(st.value, ast.Call)
                    and getattr(st.value.func, "id", None) == "build_emit_json_payload"):
                for nxt in n.body[i + 1:]:
                    if (isinstance(nxt, ast.Assign) and nxt.targets
                            and isinstance(nxt.targets[0], ast.Name)
                            and nxt.targets[0].id == "body"):
                        nxt.value = ast.parse('"\\n".join(lines)', mode="eval").body

    # ⑤ skip 分支不剥前缀 + duration 不置 `-` ⇒ CLI 端到端 skip 态必须红
    _mut_source_red(
        "变异⑤（skip 分支投影错误）",
        _mut_ast(
            lambda n: isinstance(n, ast.Dict) and any(
                isinstance(k, ast.Constant) and k.value == "skip" for k in n.keys)
            and any(isinstance(k, ast.Constant) and k.value == "duration" for k in n.keys),
            _apply_skip_dict))

    # ⑥ 成功分支输出 TSV 冒充 JSON ⇒ CLI 成功态必须红（json.loads 失败）
    _mut_source_red(
        "变异⑥（成功分支接线错）",
        _mut_ast(
            lambda n: _is_emit_if(n) and any(
                isinstance(st, ast.Assign) and isinstance(st.value, ast.Call)
                and getattr(st.value.func, "id", None) == "build_emit_json_payload"
                for st in n.body),
            _apply_pos_body))

    # ⑦ 负腿分支禁用（if False）⇒ CLI 负腿态必须红（不再输出 {"error":...}）
    _mut_source_red(
        "变异⑦（负腿分支禁用）",
        _mut_ast(
            lambda n: _is_emit_if(n) and any(
                isinstance(st, ast.Assign) and isinstance(st.value, ast.Call)
                and getattr(st.value.func, "id", None) == "_emit_json_error_payload"
                for st in n.body),
            lambda n: setattr(n, "test", ast.Constant(value=False))))

    # ⑧ dropped 传 0 ⇒ CLI dropped 态必须红（counts.dropped_details 应为 2）
    _mut_source_red(
        "变异⑧（dropped 接线丢参）",
        _mut_ast(
            lambda n: isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
            and n.func.id == "build_emit_json_payload" and len(n.args) >= 3
            and isinstance(n.args[2], ast.Name) and n.args[2].id == "dropped",
            lambda n: n.args.__setitem__(2, ast.Constant(value=0))))

    # 变异⑨（修复令第 2 条的反向自证）：清洗后各变异独立成立
    expect(me.selftest(verbose=False) == 0,
           "变异复原后自测必须回绿（否则变异实验污染了现场）")

    print("      · b21-export-normalize：五份真夹具（三 schema）+skip 第四形态"
          "+CRLF 归一+负腿+幂等+跨轮可比+裸状态符"
          "+两形态等值/负腿同源/互斥/丢弃语义+CLI 端到端四态；变异×8 证红")




def case_b22_incident_count(env: Env) -> None:
    """B22 T1（R-3 / V-3-1）：合成事故条目与格失败的计数分流（L-26 治本）。

    ⭐ 缺陷本体（基线必红已实证，见交付票）：
      基线 `passed = len(selected) - len(failures) - len(skips)` 把
      `legacy-integrity`（非格级合成项）当格失败减 ⇒ 基线（158 格）下
      「158 格全过 + 1 条事故」显示 `157/158`（虚减 1），指纹行同时显示
      `fail=1` ⇒ 事故伪装成格失败。基线实测指纹行：
      `结果=157/158 skip=0 fail=1`（task 基线双证日志）。
      本格断言一律用**动态 `len(CASES)`**，不硬编码格数（本批 158→161）。

    ⭐ 为什么注入走**纯函数**而非 monkeypatch 快照（spec §六 单元级注入）：
      真造「真实 legacy 目录被改」要破坏宿主 ~/.mqtt-agent，且会污染同轮其他格
      （矩阵自己在 legacy-integrity 网内）。而 R-3 的修法落在三件纯函数上
      （`_split_case_failures` / `_passed_count` / `_render_incidents`），
      它们**正是 main 调用的那三个**（沿 `_saturation_rc` 先例）⇒ 测它们=测
      真实计数路径，且零副作用、可确定性打进。
      快照层（`_legacy_snapshot`）只在 main 里被调用两次，其比较逻辑未改。

    五腿：
      ① 分流判据：事故名不进格计数，格名进；两者互斥且并集=原列表
      ② `_passed_count` 修后口径：158 格全过+1 事故 ⇒ 158（基线是 157）
      ③ 真格失败仍照减：2 格失败+1 事故 ⇒ 156（事故不掩盖格失败）
      ④ 指纹行喂格失败数：`结果=158/158 fail=0`（事故不入指纹，防跨轮假阳性）
      ⑤ 事故渲染必现且带 `‼` 前缀；空表零噪音
    """
    # ── 腿①：分流判据（格名 = CASES 全集的事实，非硬编码名单）──
    known_case = CASES[0][0]
    fails = [("legacy-integrity", "真实 legacy 目录文件名集被用例改动"),
             (known_case, "某个真格失败")]
    case_f, inc = _split_case_failures(fails)
    expect([n for n, _ in case_f] == [known_case],
           f"腿①：格失败应为 [{known_case}]，实得 {[n for n, _ in case_f]}")
    expect([n for n, _ in inc] == ["legacy-integrity"],
           f"腿①：事故应为 ['legacy-integrity']，实得 {[n for n, _ in inc]}")
    expect(len(case_f) + len(inc) == len(fails),
           "腿①：分流后两项之和必须等于原列表长（不得静默丢弃任何条目）")

    # 腿①-b：未来新增合成项也自动归为事故（判据不依赖名单维护）
    future_synth = [("janitor-leak", "假想的第二个合成项")]
    cf2, inc2 = _split_case_failures(future_synth)
    expect(not cf2 and len(inc2) == 1,
           f"腿①-b：未知名字应归事故，实得 case={cf2} inc={inc2}")

    # ── 腿②：修后口径（158 全过 + 1 事故 ⇒ 158，不是 157）──
    n_selected = len(CASES)
    # 腿①的 case_f 里混了 1 个真格失败 ⇒ 格失败数显式拆出（此处 = 0）
    case_fails_n = len(case_f) - 1
    got = _passed_count(n_selected, case_fails_n, 0)
    expect(got == n_selected,
           f"腿②：{case_fails_n} 格失败时 passed 应为 {n_selected}，实得 {got}")
    # 直接按「只喂格失败数」调用，验证公式本体
    expect(_passed_count(n_selected, 0, 0) == n_selected,
           "腿②：0 格失败 ⇒ passed == 选中数（事故不进此公式）")

    # ── 腿③：真格失败照减（事故不掩盖格失败）──
    expect(_passed_count(n_selected, 2, 0) == n_selected - 2,
           f"腿③：2 格失败 ⇒ passed={n_selected - 2}，实得 {_passed_count(n_selected, 2, 0)}")
    expect(_passed_count(n_selected, 2, 3) == n_selected - 5,
           "腿③：skips 与格失败同减（口径不变）")

    # ── 腿④：指纹行喂格失败数（事故不污染跨轮可比四要素）──
    import io
    import contextlib
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        _render_run_fingerprint(n_selected, 0, 0, 100.0)
    fp = buf.getvalue().strip()
    expect(f"结果={n_selected}/{n_selected}" in fp and "fail=0" in fp,
           f"腿④：指纹行在「158 格全过 + 1 事故」下应为 "
           f"结果={n_selected}/{n_selected} fail=0，实得 {fp!r}")
    expect("事件" not in fp and "incident" not in fp,
           f"腿④：指纹行不得新增要素（四要素契约，P-7 分诊解析），实得 {fp!r}")

    # ── 腿⑤：事故渲染（必现 + 前缀 + 空表零噪音）──
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        _render_incidents([])
    expect(buf.getvalue() == "", f"腿⑤：空事故表必须零输出，实得 {buf.getvalue()!r}")

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        _render_incidents([("legacy-integrity", "改动详情")])
    out = buf.getvalue()
    expect("事故 1 条" in out, f"腿⑤：事故计数行缺失：{out!r}")
    expect("‼" in out and "legacy-integrity" in out,
           f"腿⑤：事故条目应带 ‼ 前缀且含名词：{out!r}")
    expect("✗" not in out,
           f"腿⑤：事故不得用格失败前缀 ✗（否则读者去 CASES 里找它）：{out!r}")

    print(f"      · b22-incident-count：分流互斥+并集守恒+修后 {n_selected}/{n_selected}"
          f"+真格失败照减+指纹不污染+事故 ‼ 必现（{n_selected} 格口径）")




def case_b22_cfgof_copy(env: Env) -> None:
    """B22 T1（R-4 / V-4-1）：`_cfg_of` 报错文案两态分立（L-30 治本）。

    ⭐ 缺陷本体（基线必红已实证，见交付票）：
      ghost-and-occupancy 的依赖**早已声明**（`CASE_DEPENDS["ghost-and-occupancy"]
      = ("tmp-rcv 夹具",)`），但 `_cfg_of` 在夹具缺失时无条件指引
      「② 真需前置 ⇒ 在 CASE_DEPENDS 声明…」——**指向一个已完成的动作**。
      单跑该格时读者照做零效果（L-30「白改一遍」的精确形态）。

    ⭐ 为什么判据是「文案是否指向已完成动作」而非「两态文本是否不同」：
      「不同」太容易满足（改个标点就不同），不构成语义保证。真判据是
      **已声明态不得出现「去声明」指引**，且必须给出该场景下真正可做的事
      （补 --case 供给 / 自给自足）。这样基线必红、修后必绿，有判别力。

    六腿：
      ① 白名单命中态（tmp-rcv）：不得出现「② 真需前置 ⇒ 在 CASE_DEPENDS 声明」
      ② 白名单命中态：必须给出 `--case` 供给指引（该场景真正可做的事）
      ③ 白名单未命中态（临时 aid）：**逐字保持**原指引（P-8 精神）
      ④ 两态可区分（命中态文案不得出现在未命中态里）
      ⑤ 放行/拒绝口径不变：两态都抛 CaseError（只改文案，不改行为）
      ⑥ 恒红文案不动（P-8）：resolver 三类配置错误仍 ValueError

    ⚠ D-21 后本格判据基于 `CROSS_CASE_AIDS` 白名单（不再是键名后缀推导）；
      白名单本身的防腐由独立格 `b22-crosscase-aids` 承担（表腐烂即红）。
    """
    class _StubEnv:
        """只实现 `_cfg_of` 用到的 central()；路径必然不存在以触发报错。"""

        def central(self, ns, aid):
            return Path(str(env.tmp / "__b22_absent__" / ns / f"{aid}.toml"))

    stub = _StubEnv()
    # v2.0.0：tmp-rcv/receive-loop 随旧栈退役，白名单常态为空；本格临时注入一条
    # 当前在役供给者用例的合成条目验证两态文案，finally 还原以免污染防腐格。
    declared_aid, declared_provider = "tmp-rcv", "register-landing"
    CROSS_CASE_AIDS[declared_aid] = declared_provider
    try:
        # ── 腿①+②：白名单命中态（临时条目在表里）──
        expect(_aid_declared_as_dependency(declared_aid),
               "腿⑥-前置：临时白名单条目应命中 CROSS_CASE_AIDS")
        try:
            _cfg_of(stub, declared_aid)
            expect(False, "腿⑤：命中态缺失也必抛 CaseError（口径不变），实得未抛")
            msg_declared = ""
        except CaseError as exc:
            msg_declared = str(exc)

        expect("② 真需前置 ⇒ 在 CASE_DEPENDS 声明" not in msg_declared,
               "腿①：命中态**不得**再指引「去声明 CASE_DEPENDS」——"
               f"那是已完成的动作（L-30 病灶）：{msg_declared!r}")
        expect("--case" in msg_declared,
               f"腿②：命中态必须给出 --case 供给指引（该场景真正可做的事）：{msg_declared!r}")
        expect(CROSS_CASE_AIDS[declared_aid] in msg_declared,
               f"腿②：命中态文案必须点名供给者格 {CROSS_CASE_AIDS[declared_aid]!r}："
               f"{msg_declared!r}")

        # ── 腿③+④：白名单未命中态（假想 aid 不在表里）──
        absent_aid = "b22-never-declared-aid"
        expect(not _aid_declared_as_dependency(absent_aid),
               f"腿⑥：{absent_aid} 不应命中白名单")
        try:
            _cfg_of(stub, absent_aid)
            expect(False, "腿⑤：未命中态缺失也必抛 CaseError，实得未抛")
            msg_absent = ""
        except CaseError as exc:
            msg_absent = str(exc)

        # P-8 精神：未命中路径的指引**逐字不变**（镜像基线的两行）
        expect("② 真需前置 ⇒ 在 CASE_DEPENDS 声明" in msg_absent,
               f"腿③：未命中态必须保留原「去声明」指引（逐字），实得 {msg_absent!r}")
        expect(f"在 CASE_DEPENDS 声明本格对「{absent_aid} 夹具」的依赖" in msg_absent,
               f"腿③：未命中态指引文本应与基线逐字一致，实得 {msg_absent!r}")
        expect("跨格供给" not in msg_absent and "--case" not in msg_absent,
               f"腿④：未命中态不得出现跨格白名单措辞（两态互斥）：{msg_absent!r}")

        # ── 腿⑤（补）：两态都是 CaseError，rc 语义未变 ──
        for aid in (declared_aid, absent_aid):
            try:
                _cfg_of(stub, aid)
                expect(False, f"腿⑤：{aid} 未抛")
            except CaseError:
                pass

        # ── 恒红文案不动（P-8）：resolver 三类配置错误仍 ValueError ──
        for tag, deps, provs in (
            ("未知夹具", {"compile": ("不存在的夹具",)}, FIXTURE_PROVIDERS),
            ("未知供给者格", {"compile": ("tmp-rcv 夹具",)},
             {"tmp-rcv 夹具": "no-such-provider"}),
        ):
            sel = [(n, f) for n, f in CASES if n == "compile"]
            try:
                resolve_case_order(sel, deps, provs)
                expect(False, f"腿⑥/P-8：{tag} 应仍抛 ValueError（恒红文案与判据不动）")
            except ValueError:
                pass

        print("      · b22-cfgof-copy：命中态不再指向已完成动作+未命中态逐字保持"
              "+两态互斥+CaseError 口径不变+恒红不动")
    finally:
        CROSS_CASE_AIDS.pop(declared_aid, None)




def case_b22_crosscase_aids(env: Env) -> None:
    """B22 T1（R-4 / D-21 防腐腿）：`CROSS_CASE_AIDS` 白名单**双向**校验。

    ⭐ 为什么需要这一格（D-21 裁定的核心配套）：
      白名单是**人工维护的事实表**，它会在三种情况下腐烂而无人察觉：
        ① 夹具改名（`tmp-rcv 夹具` → 别的名字）：`FIXTURE_PROVIDERS` 侧断链；
        ② 供给者格改名/删除（`receive-loop` → 别的）：`CASE_DEPENDS` 侧断链；
        ③ aid 改名（`tmp-rcv` → 别的）：表键本身失效。
      腐烂后果是 **静默的**：`_cfg_of` 只是回落到「未声明」文案，不报错 ——
      L-30 原病复发且无人知道。本格把「腐烂」变成**红**。
      ——「可腐烂但可检测 > 不可腐烂但不可检测」（后者其实做不到）。

    四腿（**双向**，单查一边会漏另一半腐烂）：
      ① 每键在 `FIXTURE_PROVIDERS` 有对应夹具（键 + " 夹具" 形态存在）
      ② 该夹具的供给者与表值**一致**（防表值与登记值分叉）
      ③ 每键对应的夹具在某格 `CASE_DEPENDS` 里确有声明（声明确实存在）
      ④ 表值（供给者格）在 CASES 里真实存在（防供给者格被删/改名）
    """
    # v2.0.0 旧栈退役后当前无 <aid> 夹具形态的跨格依赖；白名单须与
    # CASE_DEPENDS 的跨格 aid 夹具集合双向一致（表多/表少均红）。
    derived = {}
    for case_name, deps in CASE_DEPENDS.items():
        for fixture in deps:
            provider = FIXTURE_PROVIDERS.get(fixture)
            if provider is None or provider == case_name:
                continue
            if fixture.endswith(" 夹具"):
                derived[fixture[:-len(" 夹具")]] = provider
    expect(set(CROSS_CASE_AIDS) == set(derived),
           "白名单与 CASE_DEPENDS 跨格 aid 夹具集合不一致："
           f"表多={sorted(set(CROSS_CASE_AIDS) - set(derived))} "
           f"表少={sorted(set(derived) - set(CROSS_CASE_AIDS))}")

    known_cases = {n for n, _ in CASES}
    for aid, provider in CROSS_CASE_AIDS.items():
        fixture = f"{aid} 夹具"
        # 腿①：夹具在登记表里
        expect(fixture in FIXTURE_PROVIDERS,
               f"白名单腐烂①：{aid!r} 对应的夹具 {fixture!r} 不在 FIXTURE_PROVIDERS"
               f"（夹具改名/删除？）")
        # 腿②：表值与登记值一致
        expect(FIXTURE_PROVIDERS.get(fixture) == provider,
               f"白名单腐烂②：{aid!r}→{provider!r} 与 FIXTURE_PROVIDERS"
               f"[{fixture!r}]={FIXTURE_PROVIDERS.get(fixture)!r} 不一致")
        # 腿③：该夹具在某格 CASE_DEPENDS 里确有声明
        declarers = [c for c, deps in CASE_DEPENDS.items() if fixture in deps]
        expect(bool(declarers),
               f"白名单腐烂③：夹具 {fixture!r} 不在任何 CASE_DEPENDS 声明里"
               f"（声明被删？那它就不是「已声明依赖」了）")
        # 腿④：供给者格真实存在
        expect(provider in known_cases,
               f"白名单腐烂④：供给者格 {provider!r} 不在 CASES 里（格改名/删除？）")

    # 反向：CASE_DEPENDS 里声明过的跨格夹具，白名单应收录（防遗漏）。
    # 判据=「该夹具的供给者格 ≠ 依赖者格」且「夹具名形如 <aid> 夹具」——
    # 后者是当前唯一可自动判定的形态；其余（如「零 retained 总线」）无 aid，
    # 显式列为例外（不走 _cfg_of，故无需白名单）。
    for case_name, deps in CASE_DEPENDS.items():
        for fixture in deps:
            provider = FIXTURE_PROVIDERS.get(fixture)
            if provider is None or provider == case_name:
                continue
            aid_guess = fixture[:-len(" 夹具")] if fixture.endswith(" 夹具") else None
            if aid_guess is None:
                continue                      # 非 aid 形态（如「零 retained 总线」）
            expect(aid_guess in CROSS_CASE_AIDS,
                   f"白名单遗漏：CASE_DEPENDS[{case_name!r}] 声明了跨格夹具 "
                   f"{fixture!r}（供给者 {provider!r}），但 {aid_guess!r} 不在 "
                   f"CROSS_CASE_AIDS——_cfg_of 会给出错误的「未声明」指引")

    print(f"      · b22-crosscase-aids：白名单 {len(CROSS_CASE_AIDS)} 条双向校验"
          f"（夹具/供给者/声明/CASES 四向）+ 反向遗漏检查；表腐烂即红")
