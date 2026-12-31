#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""批21 T2（R-2/L-24）：终验台账导出归一器 + 断言器。
批22 T2（R-2/W-1）：新增 `--emit-json` 单文件结构化导出腿（P-9 同源）。

## 为什么需要这个模块

批20 终验的跨席逐格比对本靠席侧**临时 sed 管道**，病灶两次显形：

1. **ASCII-only 字符类 + 不匹配即静默透传**（L-24 原始实锤）：
   `sed -E 's/^\\s+([✓✗]) ([a-z0-9-]+) +\\(([0-9.]+)s\\).*/\\1\\t\\2\\t\\3/'`
   `[a-z0-9-]+` 吃不下「乙案」两字 ⇒ 该行**原样输出**，空格分隔行混进 TSV
   而无人报错。「改正则」不是治本——**「不匹配就静默透传」才是设计错误**。

2. **三席三套 schema**（批21 预审 coord 实测，L-24 真全貌）：
   - schema A（coord r1/r2）：`状态\\t格名\\t时长` —— 3 字段
   - schema B（主裁 main/main2）：`状态\\t格名` —— 2 字段，无时长
   - schema C（exp）：`格名 状态` —— 顺序相反
   一次「四份存档全绿」的断言在旧判据（夹具=金标准）下**字面不可能成立**。

⇒ 本模块把夹具当**归一器的输入**，不是金标准。断言对象是归一器的**输出**：
结构不变量（每行恰 3 个 tab 字段）+ 逐 schema 值级断言 + 负腿（不可解析即红）。

## canonical 形态

`状态\\t格名\\t时长`（3 字段）：
  - 状态 : `✓` / `✗` / `⊘`（⊘ 为第四形态，批21 新增；旧管道把它整层滤掉了）
  - 格名 : 用例名，不限定字符集（**这是 L-24 的正面修法**——`[a-z0-9-]+` 那种
           ASCII-only 假设正是缺陷本体）
  - 时长 : `0.2` 形态（无 `s` 后缀）；schema B 无时长 ⇒ 补 `-`；
          ⊘ 行的第三字段是 `skip:原因`

## 纪律

- **split 计数不是 count('\\t')**（spec P-6 / exp P1-B）：2 个 tab = 3 个字段，
  用 `count('\\t') == 3` 会把合法的 3 字段行判错。一律 `len(line.split('\\t')) == 3`。
- CRLF→LF：Windows raw log 必带 `\\r`，不剥则 `cut -f3` 拿到 `0.2\\r`，跨席逐字节
  比对必假红（L-24 同族换字符）。
- 负腿：不可解析行**必须抛错**，绝不 `return line` 静默透传。

## 用法

    python -I -X utf8 tests/matrix_export.py --selftest
    python -I -X utf8 tests/matrix_export.py --normalize <raw.log> [-o out.tsv]
    python -I -X utf8 tests/matrix_export.py --emit-json <raw.log> [-o out.json]

`--normalize`（TSV 文本面）与 `--emit-json`（结构化机器面）**互斥**（同用 rc2）：
两者是同一归一结果的两个投影，不是两套解析。同源保证见 `_canonical_to_json()`。
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

# ── canonical 形态常量（断言与夹具共用，改这里即改契约）────────────────────
STATUS_PASS = "✓"
STATUS_FAIL = "✗"
STATUS_SKIP = "⊘"
STATUSES = (STATUS_PASS, STATUS_FAIL, STATUS_SKIP)

NO_DURATION = "-"           # schema B（无时长）归一后的占位
SKIP_PREFIX = "skip:"       # ⊘ 行第三字段前缀
FIELD_COUNT = 3             # canonical 字段数

# 丢弃的 ✗ 详情计数（单元素列表当可变计数器；修复令 P1-1 第 3 条）
# 归一化会丢掉 ✗ 行末尾的异常详情（那不是台账字段）。丢多少要能看见——
# 否则「详情消失了」这种事实在输出面完全不可见，与 L-24 静默透传同族。
_DROPPED_DETAILS: list[int] = [0]

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"

# 五份存档夹具 → 其 schema（原样入库，不改一个字节；schema 是事实不是要求）
FIXTURES: dict[str, str] = {
    "b20-tri-r1.tsv": "A",
    "b20-tri-r2.tsv": "A",
    "b20-tri-main.tsv": "B",
    "b20-tri-main2.tsv": "B",
    "b20-tri-exp.tsv": "C",
}

# CRLF 变体内联夹具（spec P-10：Windows raw log 必带 \r，不剥则跨席假红）
# 逐行以 \r\n 结尾，覆盖三态 + 一格含中文名（L-24 原始病灶字符）
CRLF_FIXTURE = (
    "  ✓ compile  (1.3s)\r\n"
    "  ✓ register-landing  (6.8s)\r\n"
    "  ✓ b16-delivered-乙案  (0.2s)\r\n"
    "  ✗ broken-case  (0.7s)  AssertionError: boom\r\n"
    "  ⊘ skipped-case  (0.1s)  skip: 环境不具备\r\n"
)

# 负腿夹具：不可解析行（✓ 后无格名）——归一器必须抛错，禁静默透传
NEGATIVE_FIXTURE = "  ✓   (0.2s)\n"

# 负腿夹具（批21 T2 修复令 P1-1）：**裸状态符行**——日志截断/写入竞态的第一形态。
# 必须抛 NormalizeError（≠ NonCaseLine）。修复前此路径无任何断言覆盖，
# 表现为静默丢弃（返回空列表），是最隐蔽的 L-24 丢弃变体。
BARE_STATUS_FIXTURE = "  ✓\n"
BARE_STATUS_FIXTURES = ("  ✓\n", "  ✗\n", "  ⊘\n", "✓\n", "✗")


class NormalizeError(ValueError):
    """不可解析的行——**必须**抛出，绝不原样返回（L-24 病灶的反面守卫）。"""


class NonCaseLine(Exception):
    """非用例行（横幅/副本自报/汇总行等）。

    ⚠ 这与 `NormalizeError` 是**两种东西**，混为一谈就会把 L-24 修回 L-24：

      · 非用例行 = 日志里本来就不该进台账的行（副本自报 7 行、`[✓] agentc.py`
        这种资产检查行、`── 横幅 ──`、空行、`结果：…` 汇总行）。**跳过它对**，
        台账只收用例行。
      · 坏用例行 = 本该是用例行却解析不出来（`  ✓   (0.2s)` 缺格名）。
        **必须红**——静默跳过它就是 L-24 原病灶（该报的没报）。

    区分判据：行内**是否出现状态符开头的用例形态**。含 `✓/✗/⊘` 但解析失败
    ⇒ `NormalizeError`（坏用例行）；不含 ⇒ `NonCaseLine`（无关行）。
    """


def _looks_like_case(raw: str) -> bool:
    """该行是否**意图**是用例行——用于区分「坏用例行」与「无关行」。

    ⚠ 判据是「状态符在**行首**（允许前导空白）」，不是「含状态符」。
      真实 raw log 里有 7 行 `  [✓] agentc.py` 这类资产检查行——它们含 ✓ 却
      根本不是用例行。若按「含 ✓ 即用例行」判，这 7 行会全被判成坏行报错，
      真实日志一次都导不出来。这个坑与本批主题同族：**形态假设错一层就全错**。
    """
    return _CASE_HEAD_RE.match(raw) is not None


# ── 行级归一 ────────────────────────────────────────────────────────────────

# 状态行：可选前导空白 + 状态符 + 空白 + 格名(非空白，允许非 ASCII) + 空白 + (时长s) + 余量
# ⚠ 格名用 `\S+` 而**不是** `[a-z0-9-]`——ASCII-only 假设正是 L-24 缺陷本体。
_STATUS_LINE_RE = re.compile(
    r"^\s*(?P<status>[✓✗⊘])\s+(?P<name>\S+)\s+\((?P<dur>[0-9.]+)s\)\s*(?P<rest>.*)$"
)
# schema C（exp）：`格名 状态`，无时长
_REVERSED_LINE_RE = re.compile(
    r"^\s*(?P<name>\S+)\s+(?P<status>[✓✗⊘])\s*$"
)
# 行首状态符（区分「坏用例行」与「无关行」用；不匹配 `[✓]` 括号形态）
#
# ⚠ 批21 T2 修复令 P1-1（task `9fd1b2f5` 实测抓出）：原为 `[✓✗⊘]\s+\S`——
#   要求状态符后**必须**跟非空白字符，于是「裸状态符行」`  ✓`（日志截断/
#   写入竞态的第一形态）不匹配 ⇒ NonCaseLine ⇒ 缺省 skip_non_case=True 下
#   **静默丢弃**。这是 L-24 的**丢弃变体，比透传更隐蔽**：透传至少在输出里
#   留痕迹，丢弃连痕迹都没有。
#   现改为「状态符 + 空白**或行尾**」，两者都判为用例行意图 ⇒ 走到解析失败
#   ⇒ NormalizeError ⇒ 必红。
#   `  [✓] agentc.py` 资产检查行仍安全：状态符后是 `[` 不是空白/行尾 ⇒ 不匹配。
_CASE_HEAD_RE = re.compile(r"^\s*[✓✗⊘](?:\s|$)")


def strip_eol(line: str) -> str:
    """行尾归一：CRLF → LF（spec P-10）。丢掉尾部所有 `\\r`/`\\n`。"""
    return line.rstrip("\r\n")


def normalize_line(line: str, schema: str = "A") -> str:
    """把一行归一成 canonical `状态\\t格名\\t时长`（skip 行第三字段 `skip:原因`）。

    ## 幂等（关键性质）

    存档夹具**本身是混合形态**：r1/r2 各 156 行已是 canonical（tab 分隔）+
    1 行变体仍是 raw（空格分隔）；main/main2 全为 2 字段 tab 形态。所以归一器
    **按行自适应形态**而不是按文件：

      · 行内含 tab  ⇒ 已是表格形态，按字段数解析（3 字段 = 完整；2 字段 = 补 `-`）
      · 行内无 tab  ⇒ raw log 形态，由 `schema` 消解「格名/状态先后」歧义

    保证 `normalize(normalize(x)) == normalize(x)`——否则「用存档当输入」这条路
    会自己炸。schema 只影响**空格分隔**行的解析方向（真歧义只在那一侧）。

    不可解析 ⇒ 抛 `NormalizeError`。**绝不静默透传**。
    """
    raw = strip_eol(line)

    if not raw.strip():
        raise NormalizeError(f"空行不可归一：{raw!r}")

    # ── 形态一：已是表格（含 tab）——按字段数解析 ──────────────────────────
    if "\t" in raw:
        fields = raw.split("\t")
        if len(fields) == FIELD_COUNT:
            status, name, third = (f.strip() for f in fields)
            if status not in STATUSES:
                raise NormalizeError(f"状态符非法：{raw!r}")
            if not name:
                raise NormalizeError(f"格名为空：{raw!r}")
            if not third:
                raise NormalizeError(f"第三字段为空：{raw!r}")
            return _join(status, name, third, "")
        if len(fields) == 2:
            # schema B 形态：无时长 ⇒ 补占位
            status, name = (f.strip() for f in fields)
            if status not in STATUSES or not name:
                raise NormalizeError(f"2 字段行不可解析：{raw!r}")
            return _join(status, name, NO_DURATION, "")
        if not _looks_like_case(raw):
            raise NonCaseLine(raw)
        raise NormalizeError(
            f"字段数 {len(fields)} 不可归一（只认 2/3 字段）：{raw!r}")

    # ── 形态二：raw log 行（空格分隔）——schema 定方向 ─────────────────────
    if schema == "C":
        m = _REVERSED_LINE_RE.match(raw)
        if not m:
            if not _looks_like_case(raw):
                raise NonCaseLine(raw)
            raise NormalizeError(f"schema C 行不可解析：{raw!r}")
        return _join(m.group("status"), m.group("name"), NO_DURATION, "")

    m = _STATUS_LINE_RE.match(raw)
    if not m:
        if not _looks_like_case(raw):
            raise NonCaseLine(raw)
        raise NormalizeError(f"行不可解析（状态符/格名/时长三元缺失）：{raw!r}")

    status = m.group("status")
    name = m.group("name")
    dur = m.group("dur")
    rest = (m.group("rest") or "").strip()

    if status == STATUS_SKIP:
        # ⊘ 第四形态：第三字段承载 skip 原因（spec P-10，禁静默滤除）
        reason = rest.lstrip()
        if reason.lower().startswith(SKIP_PREFIX):
            reason = reason[len(SKIP_PREFIX):].strip()
        if not reason:
            raise NormalizeError(f"⊘ 行缺 skip 原因：{raw!r}")
        return _join(status, name, f"{SKIP_PREFIX}{reason}", "")

    return _join(status, name, dur, rest)


def _join(status: str, name: str, third: str, rest: str) -> str:
    """拼 canonical 行（三元组）。

    ⚠ 详情绝不能塞进第三字段——那会破坏「恰 3 字段」不变量。
    设计选择：canonical 只保留三元组，✗ 的详情丢弃（导出面是台账不是日志全文；
    详情在 raw log 里仍可查，且 V-2-2 指纹行的结果计数承担分诊）。
    `rest` 参数保留以记录「这里曾有内容被丢」——丢弃计数由调用方
    `_dropped_details` 统计（修复令 P1-1 第 3 条：防后人重查）。
    """
    if rest:
        _DROPPED_DETAILS[0] += 1
    fields = [status, name, third]
    line = "\t".join(fields)
    if len(line.split("\t")) != FIELD_COUNT:      # 自护：拼错立即炸，不进文件
        raise AssertionError(f"canonical 拼装破字段数：{line!r}")
    return line


# ── 文件级归一 ──────────────────────────────────────────────────────────────

def normalize_text(text: str, schema: str = "A", *,
                   skip_non_case: bool = True) -> list[str]:
    """把整份文本归一成 canonical 行列表。

    空行跳过；非用例行（横幅/副本自报/资产检查/汇总）由 `NonCaseLine` 标出后
    **跳过**（`skip_non_case=True`——raw log 直接可用的默认形态）。
    `skip_non_case=False` 则把非用例行也当错误（严格模式，用于「该文件只应
    含用例行」的场景，如已归一的 TSV）。

    ⚠ 坏用例行（含状态符但解析不出）**恒抛 NormalizeError**，不受此开关影响——
    那正是 L-24 病灶，跳过它等于把缺陷修回来了。
    """
    out: list[str] = []
    for raw in text.split("\n"):
        if not strip_eol(raw).strip():
            continue
        try:
            out.append(normalize_line(raw, schema))
        except NonCaseLine:
            if skip_non_case:
                continue
            raise
    return out


def normalize_file(path: Path, schema: str = "A", *,
                   skip_non_case: bool = True) -> list[str]:
    """读文件并归一。**读取时不假设行尾**（CRLF 由 strip_eol 统一处理）。"""
    return normalize_text(Path(path).read_text(encoding="utf-8"), schema,
                          skip_non_case=skip_non_case)


# ── 断言器（结构不变量 + 逐 schema 值级）──────────────────────────────────

def assert_canonical(lines: list[str], *, where: str = "") -> None:
    """结构不变量：每行 `len(split('\\t')) == 3`（split 计数，不是 count）。"""
    for i, line in enumerate(lines, 1):
        n = len(line.split("\t"))
        if n != FIELD_COUNT:
            raise AssertionError(
                f"{where} 第 {i} 行字段数 = {n}，应为 {FIELD_COUNT}"
                f"（split 计数；行：{line!r}）")
        status = line.split("\t")[0]
        if status not in STATUSES:
            raise AssertionError(
                f"{where} 第 {i} 行状态符 {status!r} 不在 {STATUSES}（行：{line!r}）")


def assert_fixture(schema: str, lines: list[str], *, where: str = "") -> None:
    """逐 schema 值级断言（spec §六-2②）。"""
    assert_canonical(lines, where=where)

    if schema == "A":
        # 乙案行必须逐字节 = `✓\tb16-delivered-乙案\t0.2`
        # ⚠ 不推广硬编码别的 duration（task 备忘-3）——只锚这一条真实存档字节
        expect = f"{STATUS_PASS}\tb16-delivered-乙案\t0.2"
        if expect not in lines:
            raise AssertionError(
                f"{where} schema A 乙案行归一后应逐字节 = {expect!r}，"
                f"实际缺该行")
    elif schema == "B":
        # 无时长 ⇒ 第三字段补 `-`
        if not lines:
            raise AssertionError(f"{where} schema B 夹具为空")
        bad = [ln for ln in lines if ln.split("\t")[2] != NO_DURATION]
        if bad:
            raise AssertionError(
                f"{where} schema B 无时长行第三字段应为 {NO_DURATION!r}，"
                f"实得 {bad[0]!r}")
    elif schema == "C":
        # 顺序反转 ⇒ 归一成 `状态\t格名\t-`
        bad = [ln for ln in lines if ln.split("\t")[0] not in STATUSES]
        if bad:
            raise AssertionError(
                f"{where} schema C 顺序纠正失败：{bad[0]!r}")
    else:
        raise AssertionError(f"未知 schema：{schema!r}")


# ── 结构化导出腿（批22 T2 / R-2 / W-1）─────────────────────────────────────
#
# P-9 同源的**机制保证**（不是靠测试去发现分歧）：
#   emit-json 内部走与 TSV 完全相同的 `normalize_text()`，把 canonical 行
#   `split("\t")` 投影成对象。两形态共用一次归一，绝不做第二套解析。
#   若将来有人给 JSON 单开解析路径，`selftest` 腿⑧ 的逐格等值断言会立刻红。

def _reset_dropped() -> None:
    """丢弃计数归零——语义锚定「本次导出」（spec §六-2 点名 `:65` 进程累计）。

    ⚠ 只在 **CLI 入口**调用，不在 `normalize_text()` 里调：库函数保持纯函数
      语义（自测内部多次调用互不串味）。
    """
    _DROPPED_DETAILS[0] = 0


def _canonical_to_json(line: str) -> dict:
    """canonical 行 → JSON 对象（TSV ↔ JSON 的唯一投影点）。

    字段契约（spec §六-2 定形）：
      · `status`   : `✓` / `✗` / `⊘`
      · `name`     : 格名（不限定字符集——L-24 正面修法）
      · `duration` : `0.2` 形态；schema B 无时长 ⇒ `-`
      · `skip`     : **仅 ⊘ 行出现**其值（`skip:` 前缀已剥）；其余行无此键
                     （不写 `skip: null`——「无此语义」与「值为空」是两回事）

    ⚠ 字段数与语义必须与 TSV 第三字段严格对应：⊘ 行的第三字段是 `skip:原因`，
      而 TSV 的 `duration` 位承载它。JSON 面把它拆成 `duration="-"` + `skip=原因`
      ——这不是形态分歧，是同一条 canonical 信息的两处必然落位；等值断言
      （`_json_equals_tsv()`）按此映射逐格核。
    """
    fields = line.split("\t")
    if len(fields) != FIELD_COUNT:
        raise AssertionError(f"投影输入字段数异常：{line!r}")
    status, name, third = fields

    if status == STATUS_SKIP:
        reason = third[len(SKIP_PREFIX):] if third.startswith(SKIP_PREFIX) else third
        return {"status": status, "name": name, "duration": NO_DURATION,
                "skip": reason}
    return {"status": status, "name": name, "duration": third}


def emit_json_lines(lines: list[str]) -> list[dict]:
    """canonical 行列表 → JSON 行对象列表（保持原序）。"""
    return [_canonical_to_json(ln) for ln in lines]


def build_emit_json_payload(lines: list[str], schema: str,
                            dropped: int) -> dict:
    """组装 `--emit-json` 顶层载荷。

    计数口径（spec §六-2）：
      · `total/pass/fail/skip` : 逐格状态面计数
      · `dropped_details`      : **本次导出**丢弃的 ✗ 详情条数（入口已重置）
    跨轮比对列（抖动/分歧）**不在本载荷内**（P-10 非目标）。
    """
    rows = emit_json_lines(lines)
    counts = {
        "total": len(rows),
        "pass": sum(1 for r in rows if r["status"] == STATUS_PASS),
        "fail": sum(1 for r in rows if r["status"] == STATUS_FAIL),
        "skip": sum(1 for r in rows if r["status"] == STATUS_SKIP),
        "dropped_details": dropped,
    }
    return {"schema": schema, "lines": rows, "counts": counts}


def _json_equals_tsv(lines: list[str]) -> None:
    """两形态逐格等值断言（selftest 腿⑧ 的核心，也是 P-9 的可执行定义）。

    核法：JSON 投影 → 反投影回 canonical 行，必须与 TSV 行**逐字节相等**。
    反投影是投影的严格逆（`skip` 键存在 ⇒ 第三字段 `skip:<值>`），因此
    任何一边多/少/改字段都会在此炸出来。
    """
    rows = emit_json_lines(lines)
    if len(rows) != len(lines):
        raise AssertionError(
            f"两形态行数不等：JSON {len(rows)} vs TSV {len(lines)}")
    for i, (row, canonical) in enumerate(zip(rows, lines), 1):
        if "skip" in row:
            back = f"{row['status']}\t{row['name']}\t{SKIP_PREFIX}{row['skip']}"
        else:
            back = f"{row['status']}\t{row['name']}\t{row['duration']}"
        if back != canonical:
            raise AssertionError(
                f"第 {i} 格两形态分歧（P-9 红线）：TSV={canonical!r} "
                f"JSON 反投影={back!r}")
        if row["status"] not in STATUSES:
            raise AssertionError(f"第 {i} 格 JSON 状态符非法：{row!r}")


def _emit_json_error_payload(msg: str) -> dict:
    """JSON 面负腿载荷：与 TSV 面同源同一异常，只是落面形态不同。"""
    return {"error": f"归一失败（禁止静默透传）：{msg}"}




def selftest(verbose: bool = True) -> int:
    """归一器自测：五份真夹具 + CRLF 变体 + 负腿。返回 rc（0=全过）。

    批22 T2 扩展：⑧两形态逐格等值 / ⑨两形态负腿同源 / ⑩互斥契约 / ⑪丢弃计数
    语义「本次导出」。**既有 12 腿一字未改**（spec §六「不得改断言」）。
    """
    failures: list[str] = []

    def check(name: str, fn) -> None:
        try:
            fn()
        except Exception as exc:                      # noqa: BLE001 — 自测汇总
            failures.append(f"{name}: {type(exc).__name__}: {exc}")
            if verbose:
                print(f"  ✗ {name}: {exc}")
        else:
            if verbose:
                print(f"  ✓ {name}")

    # ① 五份真夹具：三 schema 结构不变量 + 值级断言
    for fname, schema in FIXTURES.items():
        path = FIXTURES_DIR / fname
        def _one(path=path, schema=schema, fname=fname) -> None:
            lines = normalize_file(path, schema)
            assert_fixture(schema, lines, where=fname)
            if verbose:
                print(f"      {fname} [{schema}] → {len(lines)} 行 canonical")
        check(f"夹具 {fname} (schema {schema})", _one)

    # ② CRLF 变体：三态 + 中文名 + ⊘ 第四形态全部归一
    def _crlf() -> None:
        # ②a strip_eol 单元断言（变异证红的唯一支点——见下方备注）
        for src, want in (("x\r\n", "x"), ("x\n", "x"), ("x\r", "x"), ("x", "x")):
            got = strip_eol(src)
            if got != want:
                raise AssertionError(f"strip_eol({src!r}) = {got!r}，应为 {want!r}")

        lines = normalize_text(CRLF_FIXTURE, "A")
        assert_canonical(lines, where="CRLF 变体")
        if len(lines) != 5:
            raise AssertionError(f"CRLF 变体应归一出 5 行，实得 {len(lines)}")
        # ⚠ 真回车符（"\r"），不是字面量 "\\r" —— 后者永远不成立=假断言
        joined = "\n".join(lines)
        if "\r" in joined:
            raise AssertionError(
                f"CRLF 变体归一后仍残留 CR（字段会带 \\r ⇒ 跨席逐字节比对假红）："
                f"{joined!r}")
        # 中途行也不得残留（逐行查，join 会掩盖行尾）
        for i, ln in enumerate(lines, 1):
            if "\r" in ln:
                raise AssertionError(f"CRLF 归一第 {i} 行残留 CR：{ln!r}")
        # 中文名（L-24 原始病灶字符）必须过
        if not any("乙案" in ln for ln in lines):
            raise AssertionError("CRLF 变体中的中文格名丢失")
        # ⊘ 第四形态
        skip_lines = [ln for ln in lines if ln.startswith(STATUS_SKIP)]
        if len(skip_lines) != 1:
            raise AssertionError(f"⊘ 行应为 1 行，实得 {len(skip_lines)}")
        third = skip_lines[0].split("\t")[2]
        if not third.startswith(SKIP_PREFIX):
            raise AssertionError(f"⊘ 第三字段应以 {SKIP_PREFIX!r} 开头：{third!r}")
    check("CRLF 变体 + skip 第四形态", _crlf)

    # ③ 负腿：不可解析行必须抛错（禁静默透传——L-24 反面守卫）
    def _negative() -> None:
        try:
            normalize_text(NEGATIVE_FIXTURE, "A")
        except NormalizeError:
            return
        raise AssertionError(
            f"负腿失效：不可解析行未抛错（静默透传正是 L-24 病灶）："
            f"{NEGATIVE_FIXTURE!r}")
    check("负腿 不可解析行必红", _negative)

    # ③a 裸状态符行（批21 T2 修复令 P1-1，task `9fd1b2f5` 抓出）：
    #     日志截断/写入竞态的第一形态 `  ✓` —— 必须 NormalizeError，**不是**
    #     NonCaseLine。修复前此路径静默丢弃（返回 []），是最隐蔽的 L-24 变体。
    def _bare_status() -> None:
        for probe in BARE_STATUS_FIXTURES:
            try:
                got = normalize_text(probe, "A")
            except NormalizeError:
                continue                      # 期望路径
            except NonCaseLine:
                raise AssertionError(
                    f"裸状态符 {probe!r} 被判为无关行（NonCaseLine）⇒ 静默丢弃。"
                    f"这是 L-24 的丢弃变体，比透传更隐蔽")
            else:
                raise AssertionError(
                    f"裸状态符 {probe!r} 静默通过，输出 {got!r}"
                    f"（应为 NormalizeError）")
        # schema C 下同样必须红（修复令点名 A/C 两 schema）
        for probe in BARE_STATUS_FIXTURES:
            try:
                normalize_text(probe, "C")
            except NormalizeError:
                continue
            raise AssertionError(
                f"schema C 下裸状态符 {probe!r} 未抛 NormalizeError")
    check("裸状态符必红（A/C 双 schema）", _bare_status)

    # ③c 资产检查行仍安全（修复令要求「`[✓] agentc.py` 不被误伤」）
    #     ⚠ 断言形态：normalize_text 会吞掉 NonCaseLine 并返回 []，所以判据是
    #     「返回空列表且不抛 NormalizeError」——不能靠 except NonCaseLine 捕获。
    def _asset_line_safe() -> None:
        for probe in ("  [✓] agentc.py", "  [✗] x", "── 横幅 ──", "  HERE = D:\\r"):
            try:
                got = normalize_text(probe, "A")
            except NormalizeError:
                raise AssertionError(
                    f"资产/横幅行 {probe!r} 被误判为坏用例行（会炸真日志）")
            if got:
                raise AssertionError(
                    f"非用例行 {probe!r} 不应产出 canonical 行，实得 {got!r}")
        # 严格模式下非用例行应报 NonCaseLine（证明它们确实走了 NonCaseLine 路径，
        # 而不是被别的分支悄悄吃掉）
        try:
            normalize_text("  [✓] agentc.py", "A", skip_non_case=False)
        except NonCaseLine:
            pass
        else:
            raise AssertionError("严格模式下资产检查行未报 NonCaseLine")
    check("资产检查行不被误伤", _asset_line_safe)

    # ③b 分界线：非用例行（无状态符）跳过 vs 坏用例行（有状态符）必红
    #     这条守的是「别把 L-24 修回 L-24」：若把「含 ✓ 但解析失败」也当无关行跳过，
    #     就回到了「不匹配即静默透传」的原病灶。
    def _non_case_boundary() -> None:
        raw = ("── 副本自报 ──\n"
               "  HERE   = D:\\repo\n"
               "  [✓] agentc.py\n"
               "  ✓ compile  (1.3s)\n"
               "  ✓   (0.2s)\n")          # ← 含 ✓ 但缺格名 = 坏用例行
        try:
            normalize_text(raw, "A")
        except NormalizeError:
            pass
        else:
            raise AssertionError(
                "坏用例行（含状态符缺格名）未红——被当无关行跳过了，"
                "等于把 L-24 静默透传修回来了")
        # 去掉坏行后：非用例行必须被跳过、用例行必须留下
        good = "\n".join(raw.split("\n")[:4])
        lines = normalize_text(good, "A")
        if len(lines) != 1:
            raise AssertionError(
                f"非用例行应被跳过只留 1 行用例行，实得 {len(lines)}：{lines!r}")
        # 严格模式：非用例行也当错
        try:
            normalize_text(good, "A", skip_non_case=False)
        except NonCaseLine:
            pass
        else:
            raise AssertionError("严格模式未把非用例行报错")
    check("分界 非用例行跳过/坏用例行必红", _non_case_boundary)

    # ④ 反向自证：正常行不得被误判为不可解析（负腿不能把正常的也吃掉）
    def _positive_control() -> None:
        line = normalize_line("  ✓ compile  (1.3s)")
        if line != f"{STATUS_PASS}\tcompile\t1.3":
            raise AssertionError(f"正常行归一错误：{line!r}")
    check("正向对照 正常行归一正确", _positive_control)

    # ⑤ 幂等：normalize(normalize(x)) == normalize(x)
    #    存档夹具本身是混合形态（156 canonical + 1 raw 变体），若归一器不幂等，
    #    「用存档当输入」这条路会在第二轮自己炸。
    def _idempotent() -> None:
        for fname, schema in FIXTURES.items():
            once = normalize_file(FIXTURES_DIR / fname, schema)
            twice = [normalize_line(ln, schema) for ln in once]
            if once != twice:
                diff = [(a, b) for a, b in zip(once, twice) if a != b][:1]
                raise AssertionError(
                    f"{fname} 非幂等（第二轮改变了内容）：{diff!r}")
    check("幂等 normalize² == normalize", _idempotent)

    # ⑥ 跨轮可比：r1 与 r2 归一后按「格名」排序的 (状态,格名) 集合必须相等
    #    ——这正是终验「两轮逐格比对」的真实用法，验证归一器确实承载该场景。
    def _cross_round() -> None:
        def keys(fname: str) -> list[tuple[str, str]]:
            lines = normalize_file(FIXTURES_DIR / fname, "A")
            out = []
            for ln in lines:
                st, name, _third = ln.split("\t")
                out.append((name, st))
            return sorted(out)
        a, b = keys("b20-tri-r1.tsv"), keys("b20-tri-r2.tsv")
        if a != b:
            only_a = set(a) - set(b)
            only_b = set(b) - set(a)
            raise AssertionError(
                f"r1/r2 逐格状态不一致：仅 r1 有 {sorted(only_a)[:3]}，"
                f"仅 r2 有 {sorted(only_b)[:3]}")
        if len(a) != 157:
            raise AssertionError(f"r1 归一后应 157 格，实得 {len(a)}")
    check("跨轮可比 r1/r2 逐格状态零差异", _cross_round)

    # ⑦ 变体行确有其所（防「夹具其实没问题」式的自欺）
    #    r1/r2 的乙案行必须存在且归一后正确 —— 若夹具被人修好，本腿失效即报错。
    def _variant_present() -> None:
        for fname in ("b20-tri-r1.tsv", "b20-tri-r2.tsv"):
            raw = (FIXTURES_DIR / fname).read_text(encoding="utf-8")
            variant = [ln for ln in raw.split("\n") if "乙案" in ln]
            if len(variant) != 1:
                raise AssertionError(
                    f"{fname} 应恰含 1 行乙案变体，实得 {len(variant)}")
            if "\t" in variant[0]:
                raise AssertionError(
                    f"{fname} 乙案变体已被改成 tab 形态，variance 腿失效："
                    f"{variant[0]!r}")
    check("夹具完整 乙案变体仍在（未被修改）", _variant_present)

    # ⑧ 两形态逐格等值（批22 T2 / P-9 的可执行定义）
    #    五夹具三 schema 全覆盖：JSON 投影反投影回 canonical 必须逐字节等于 TSV。
    def _two_form_equivalence() -> None:
        for fname, schema in FIXTURES.items():
            lines = normalize_file(FIXTURES_DIR / fname, schema)
            _json_equals_tsv(lines)               # 逐格炸出分歧
            payload = build_emit_json_payload(lines, schema, 0)
            if payload["counts"]["total"] != len(lines):
                raise AssertionError(
                    f"{fname} 计数 total 与行数不等："
                    f"{payload['counts']['total']} vs {len(lines)}")
            # 计数三分且互斥、加总等于 total
            c = payload["counts"]
            if c["pass"] + c["fail"] + c["skip"] != c["total"]:
                raise AssertionError(f"{fname} 状态计数加总不等于 total：{c}")
            if payload["schema"] != schema:
                raise AssertionError(f"{fname} 载荷 schema 错：{payload['schema']!r}")
    check("两形态逐格等值（五夹具三 schema）", _two_form_equivalence)

    # ⑨ 两形态负腿同源：同一坏输入，TSV 与 JSON 两面都必须红且错误串同源
    def _two_form_negative() -> None:
        for probe in (NEGATIVE_FIXTURE,) + BARE_STATUS_FIXTURES:
            # TSV 面
            try:
                normalize_text(probe, "A")
            except NormalizeError as tsv_exc:
                tsv_msg = str(tsv_exc)
            else:
                raise AssertionError(f"TSV 面负腿未红：{probe!r}")

            # JSON 面：同一异常路径 → 同一 error 载荷
            try:
                normalize_text(probe, "A")
            except NormalizeError as exc:
                payload = _emit_json_error_payload(str(exc))
            else:
                raise AssertionError(f"JSON 面负腿未红：{probe!r}")
            if "error" not in payload:
                raise AssertionError(f"JSON 负腿载荷缺 error 键：{payload!r}")
            if "禁止静默透传" not in payload["error"]:
                raise AssertionError(f"JSON 负腿错误串失契约：{payload['error']!r}")
            if tsv_msg not in payload["error"]:
                raise AssertionError(
                    f"两形态错误串不同源：TSV={tsv_msg!r} "
                    f"JSON={payload['error']!r}")
    check("两形态负腿同源（坏输入两面皆红）", _two_form_negative)

    # ⑩ 互斥契约：--emit-json 与 --normalize 同用 ⇒ rc2（关键词可断言）
    #    用真实临时文件而非假路径——否则「互斥判定缺失」这一变异会被
    #    FileNotFoundError 抢先报错，红是红了但红因错位（变异②实测教训：
    #    断言必须锚在**要守的那条契约**上，不能被旁路异常掩蔽）。
    def _mutual_exclusion() -> None:
        import contextlib
        import io as _io
        import tempfile
        with tempfile.TemporaryDirectory() as td:
            probe = Path(td) / "probe.log"
            probe.write_text("  ✓ compile  (1.3s)\n", encoding="utf-8")
            buf = _io.StringIO()
            with contextlib.redirect_stderr(buf):
                rc = main(["--emit-json", str(probe),
                           "--normalize", str(probe)])
            if rc != 2:
                raise AssertionError(f"两旗标同用应 rc2，实得 rc={rc}")
            if MUTEX_KEYWORD not in buf.getvalue():
                raise AssertionError(
                    f"互斥错误关键词缺失：期望含 {MUTEX_KEYWORD!r}，"
                    f"stderr={buf.getvalue()!r}")
    check("互斥契约 --emit-json×--normalize ⇒ rc2", _mutual_exclusion)

    # ⑪ 丢弃计数语义=「本次导出」：入口重置后逐次独立，不进程累计
    def _dropped_semantics() -> None:
        raw = "  ✗ a  (0.1s)  boom\n  ✗ b  (0.2s)  bang\n"
        _reset_dropped()
        normalize_text(raw, "A")
        first = _DROPPED_DETAILS[0]
        if first != 2:
            raise AssertionError(f"本次应丢 2 条详情，实得 {first}")
        # 再归一同内容：入口不重置 ⇒ 累计翻倍（这是**库层**语义，CLI 层会重置）
        normalize_text(raw, "A")
        if _DROPPED_DETAILS[0] != 4:
            raise AssertionError(
                f"库层应累计（4），实得 {_DROPPED_DETAILS[0]}——"
                f"若此处变成 2，说明 reset 被错放进 normalize_text")
        # CLI 入口重置 ⇒ 本次导出语义
        _reset_dropped()
        normalize_text(raw, "A")
        if _DROPPED_DETAILS[0] != 2:
            raise AssertionError(
                f"入口重置后应为 2（本次导出语义），实得 {_DROPPED_DETAILS[0]}")
        _reset_dropped()                          # 收尾归零，不污染后续腿
    check("丢弃计数语义=本次导出", _dropped_semantics)

    # ⑫ CLI 端到端（批22 T2 修复令，task `b62c517b` P2×4 统一闭口）
    #
    # 为什么必须有这条腿：⑧⑨⑪ 都落在**库层**（直接调函数），CLI 接线零覆盖。
    # task 四个变异实证：把 main() 的成功/负腿接线改坏、把 dropped 传 0、
    # 把 skip 分支改坏，selftest 全绿——「库对 ≠ 端到端对」。
    # 本腿经 `main(argv)` 真实临时文件走完四态，断言落到**输出物**上。
    def _cli_end_to_end() -> None:
        import contextlib
        import io as _io
        import json as _json
        import tempfile
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)

            def run(argv: list[str]) -> tuple[int, str]:
                buf = _io.StringIO()
                with contextlib.redirect_stdout(buf):
                    rc = main(argv)
                return rc, buf.getvalue()

            # 态① 成功：stdout 可 json.loads，且 JSON 行数 == TSV 行数
            f = td / "ok.log"
            f.write_text("  ✓ compile  (1.3s)\n"
                         "  ✓ b16-delivered-乙案  (0.2s)\n", encoding="utf-8")
            rc, out = run(["--emit-json", str(f)])
            if rc != 0:
                raise AssertionError(f"CLI 成功态应 rc0，实得 rc={rc}：{out!r}")
            try:
                payload = _json.loads(out)
            except ValueError as exc:
                raise AssertionError(
                    f"CLI 成功态 stdout 不可 json.loads（接线错？）：{exc}；"
                    f"输出前 200 字={out[:200]!r}") from None
            if not isinstance(payload, dict) or "lines" not in payload:
                raise AssertionError(f"CLI 输出不是期望载荷：{out[:200]!r}")
            rc_tsv, tsv_out = run(["--normalize", str(f)])
            if rc_tsv != 0:
                raise AssertionError(f"TSV 对照运行 rc={rc_tsv}")
            tsv_lines = [ln for ln in tsv_out.split("\n") if ln.strip()]
            if len(payload["lines"]) != len(tsv_lines):
                raise AssertionError(
                    f"CLI 两形态行数不等：JSON {len(payload['lines'])} vs "
                    f"TSV {len(tsv_lines)}")

            # 态② skip：现成 CRLF_FIXTURE（⊘ 行）⇒ JSON 该行带 skip 键 +
            #     duration=="-"；反投影回 TSV 逐字节相等
            f2 = td / "skip.log"
            f2.write_text(CRLF_FIXTURE, encoding="utf-8", newline="")
            rc, out = run(["--emit-json", str(f2)])
            if rc != 0:
                raise AssertionError(f"CLI skip 态应 rc0，实得 rc={rc}")
            payload2 = _json.loads(out)
            skips = [r for r in payload2["lines"] if r["status"] == STATUS_SKIP]
            if len(skips) != 1:
                raise AssertionError(f"CLI skip 态 ⊘ 行应为 1，实得 {len(skips)}")
            row = skips[0]
            if "skip" not in row:
                raise AssertionError(f"CLI skip 行缺 skip 键：{row!r}")
            if row.get("duration") != NO_DURATION:
                raise AssertionError(
                    f"CLI skip 行 duration 应为 {NO_DURATION!r}：{row!r}")
            rc_tsv2, tsv_out2 = run(["--normalize", str(f2)])
            tsv_lines2 = [ln for ln in tsv_out2.split("\n") if ln.strip()]
            for i, (a, r) in enumerate(zip(tsv_lines2, payload2["lines"]), 1):
                back = (f"{r['status']}\t{r['name']}\t{SKIP_PREFIX}{r['skip']}"
                        if "skip" in r
                        else f"{r['status']}\t{r['name']}\t{r['duration']}")
                if back != a:
                    raise AssertionError(
                        f"CLI 第 {i} 格两形态分歧：TSV={a!r} JSON 反投影={back!r}")

            # 态③ 负腿：坏输入 ⇒ rc≠0 + {"error":...} 含「禁止静默透传」
            f3 = td / "bad.log"
            f3.write_text(NEGATIVE_FIXTURE, encoding="utf-8")
            rc, out = run(["--emit-json", str(f3)])
            if rc == 0:
                raise AssertionError("CLI 负腿态应 rc≠0")
            try:
                err = _json.loads(out)
            except ValueError as exc:
                raise AssertionError(
                    f"CLI 负腿态 stdout 不是 JSON：{exc}；{out[:200]!r}") from None
            if "error" not in err:
                raise AssertionError(f"CLI 负腿载荷缺 error 键：{err!r}")
            if "禁止静默透传" not in err["error"]:
                raise AssertionError(
                    f"CLI 负腿错误串失契约：{err['error']!r}")

            # 态④ dropped：✗ 详情行 ⇒ counts.dropped_details == 行数（非 0）
            f4 = td / "dropped.log"
            f4.write_text("  ✗ a  (0.1s)  boom\n"
                          "  ✗ b  (0.2s)  bang\n", encoding="utf-8")
            rc, out = run(["--emit-json", str(f4)])
            if rc != 0:
                raise AssertionError(f"CLI dropped 态应 rc0，实得 rc={rc}")
            payload4 = _json.loads(out)
            got = payload4["counts"]["dropped_details"]
            if got != 2:
                raise AssertionError(
                    f"CLI dropped_details 应为 2（本次导出语义接进 payload），"
                    f"实得 {got}")
        _reset_dropped()                          # 收尾归零
    check("CLI 端到端四态（成功/skip/负腿/dropped）", _cli_end_to_end)

    if verbose:
        print()
        if failures:
            print(f"自测失败 {len(failures)} 项：")
            for f in failures:
                print(f"  · {f}")
        else:
            print("自测全绿：五份真夹具（三 schema）+ CRLF 变体 + 负腿 + 裸状态符"
                  " + 资产行安全 + 幂等 + 跨轮可比 + 两形态等值/负腿/互斥/丢弃语义")
    return 1 if failures else 0


MUTEX_KEYWORD = "--emit-json 与 --normalize 互斥"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="批21 T2 终验台账归一器/断言器（批22 T2 增 --emit-json）")
    ap.add_argument("--selftest", action="store_true", help="自测（矩阵格用）")
    ap.add_argument("--normalize", metavar="RAW", default=None,
                    help="归一 raw log（默认 schema A）；不给则读 stdin")
    ap.add_argument("--emit-json", metavar="RAW", default=None,
                    help="结构化导出 raw log 为 JSON（与 --normalize 互斥）")
    ap.add_argument("--schema", default="A", choices=["A", "B", "C"],
                    help="输入 schema（默认 A）")
    ap.add_argument("-o", "--output", default=None, help="输出路径（缺省 stdout）")
    args = ap.parse_args(argv)

    if args.selftest:
        return selftest()

    # ── 互斥契约（spec §六-2）：两形态是同一归一结果的两个投影 ──────────────
    # ⚠ 不用 argparse 的 mutually_exclusive_group：两者都有「缺省读 stdin」语义，
    #   互斥组会改变既有 `--normalize` 无参读 stdin 的行为。手写判定更可控且
    #   关键词可被自测断言（selftest 腿⑩）。
    if args.emit_json is not None and args.normalize is not None:
        print(f"✗ {MUTEX_KEYWORD}（同一次只导出一种形态）", file=sys.stderr)
        return 2

    raw_path = args.emit_json if args.emit_json is not None else args.normalize
    if raw_path is not None:
        text = Path(raw_path).read_text(encoding="utf-8")
    elif not sys.stdin.isatty():
        text = sys.stdin.read()
    else:
        ap.error("需 --selftest / --normalize <raw> / --emit-json <raw>（或 stdin）")
        return 2

    # 丢弃计数语义=「本次导出」（spec §六-2 点名 `:65` 进程累计）：CLI 入口重置。
    _reset_dropped()

    try:
        lines = normalize_text(text, args.schema)
    except NormalizeError as exc:
        if args.emit_json is not None:
            # JSON 面负腿：rc≠0 + {"error": ...}（与 TSV 面同源同一异常）
            payload_obj = _emit_json_error_payload(str(exc))
            body = json.dumps(payload_obj, ensure_ascii=False, indent=2) + "\n"
            if args.output:
                Path(args.output).write_text(body, encoding="utf-8", newline="\n")
                print(f"✗ 归一失败，错误载荷已写出 → {args.output}",
                      file=sys.stderr)
            else:
                sys.stdout.write(body)
            return 1
        print(f"✗ 归一失败（禁止静默透传）：{exc}", file=sys.stderr)
        return 1

    assert_canonical(lines, where="归一输出")     # 输出面自护

    # 丢弃详情统计（修复令 P1-1 第 3 条）：✗ 行的异常详情不进台账，但丢了要能看见。
    # 与「静默透传」的分界：这不是隐瞒，是显式告知丢了多少。
    dropped = _DROPPED_DETAILS[0]

    if args.emit_json is not None:
        payload_obj = build_emit_json_payload(lines, args.schema, dropped)
        body = json.dumps(payload_obj, ensure_ascii=False, indent=2) + "\n"
        if args.output:
            Path(args.output).write_text(body, encoding="utf-8", newline="\n")
            print(f"已写出 {len(lines)} 行 → {args.output}")
        else:
            sys.stdout.write(body)
        return 0

    payload = "\n".join(lines) + "\n"
    if args.output:
        Path(args.output).write_text(payload, encoding="utf-8", newline="\n")
        print(f"已写出 {len(lines)} 行 → {args.output}")
        if dropped:
            print(f"（丢弃 ✗ 详情 {dropped} 条——详情不在台账字段内，"
                  f"raw 日志仍可查）")
    else:
        sys.stdout.write(payload)
        if dropped:
            print(f"（丢弃 ✗ 详情 {dropped} 条）", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
