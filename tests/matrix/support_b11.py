"""b11 批夹具：嵌套并行预算/端口块/残留探测。"""
from __future__ import annotations

import sys
from pathlib import Path
import re
import socket
import subprocess
import uuid
from matrix.core import CaseError, expect
from matrix.env import SeedMqtt
from matrix.ports import _free_port
from matrix.supervisor import NESTED_BLOCK_SIZE, PORT_WINDOW_SIZE
from matrix.webui_support import _a6b_json



# ---------------------------------------------------------------- B11 批11（T1 task）
# ---------------------------------------------------------------- B11 批11（T1 task）
# V-1-1/V-2-1 两格：真起 b9 网关 + scratch broker；R-1 断言只走公开 API
# （/api/ns/<ns>/messages），不依赖浏览器渲染。

def _b11_messages(port: int, tok: str, ns: str) -> list[dict]:
    """读某 ns 的归档消息页（limit 上限 200，scratch 库远小于此）。"""
    st, data = _a6b_json(port, f"/api/ns/{ns}/messages?limit=200", tok)
    expect(st == 200, f"/api/ns/{ns}/messages 应 200，实得 {st}")
    return list(data.get("messages") or [])




def _b11_cfg(ns: str, aid: str):
    """构造 ack 信封用的最小 Config（build_message 只读 namespace/agent_id）。"""
    from common_config import Config
    cfg = Config()
    cfg.namespace = ns
    cfg.agent_id = aid
    return cfg




def _b11_ack(ns: str, aid: str, to: str, target: str) -> dict:
    """与生产 ack 同源：common.build_message（publish_reply 同一构造函数）。

    批11 修复令①（exp P3-1）：不再手搓 from/from_ns——id/ts/from/from_ns/
    to/body/reply_to/kind 全由 build_message 生成，与 webui_server.py:1476-1483
    _maybe_ack_inbox→publish_reply 的字段集同源。acker 身份按生产路径取：
    跨 ns 两腿=AI 席@mqtt-agent（V-1-1 明文「AI 席 ack」，pull/agentd 自动
    ack 路径）；同 ns 腿=webui-gateway@public（_maybe_ack_inbox 路径）——
    tooltip 回执席位显示与生产一致。
    """
    from common_proto import build_message
    return build_message(_b11_cfg(ns, aid), to, f"ack:{target}",
                         reply_to=target, kind="ack")




def _b11_has_msg(msgs: list[dict], mid: str) -> bool:
    return any(m.get("msg_id") == mid for m in msgs)


def _b11_topic(ns: str, kind: str, aid: str) -> str:
    """b11 主题统一走 common_proto 构造器（v2 六段业务主题，禁手写 1.x topic）。"""
    from common_proto import card_topic, inbox_topic, results_topic
    cfg = _b11_cfg(ns, aid)
    fn = {"inbox": inbox_topic, "results": results_topic, "card": card_topic}[kind]
    return fn(cfg, aid)



# V-4-1 四腿 + V-3-1/V-3-2 并行等价腿（主裁 A 案：6 轻/中档格双跑，重档 A/B 留合流门禁）。

def _b11_read_retained(env: Env, topics: list[str]) -> dict[str, bytes]:
    m = SeedMqtt("127.0.0.1", env.port, f"b11-r4-{uuid.uuid4().hex[:6]}")
    try:
        return m.read_retained(topics, timeout=2.0)
    finally:
        m.close()




_B11_EQUIV_SUBSET = [
    "compile",
    "b9-frontend-noagg",
    "webui-topic-pattern",
    "b9-pool-decouple",
    "b9-route-split",
    "b10-public-badge",
]




def _b11_parse_verdicts(text: str) -> dict[str, str]:
    """从矩阵 stdout 抠逐格判定（✓/⊘/✗ name）；用于 A/B 逐格一致断言。"""
    out: dict[str, str] = {}
    for line in text.splitlines():
        m = re.match(r"^\s+([✓⊘✗])\s+(\S+)\s+\(", line)
        if m:
            out[m.group(2)] = {"✓": "pass", "⊘": "skip", "✗": "fail"}[m.group(1)]
    return out




def _b11_block_free(base: int, count: int) -> bool:
    """bind 探测 base..base+count-1 全空闲（全 bind 成功才算；句柄最后统一关）。"""
    socks: list[socket.socket] = []
    try:
        for p in range(base, base + count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                s.bind(("127.0.0.1", p))
            except OSError:
                s.close()
                return False
            socks.append(s)
        return True
    finally:
        for s in socks:
            try:
                s.close()
            except OSError:
                pass




# 批16 T4（R-6）：b11 格内嵌套 matrix 的双跑档位（`for jobs in _B11_NESTED_JOBS`）。
# 提到模块级常量，供 `_b11_nested_budget()` 推导嵌套预算——避免三处硬编码漂移。
_B11_NESTED_JOBS = (1, 4)



# 批17 T1（R-1 d)）：scan-path 起点（`_b11_alloc_port_block` 兜底取址用）。
# ⚠️ 这是**保守选择值**，不是数学推导值：
#   · 20000 低于 Windows 动态端口起点 49152（netsh int ipv4 show dynamicport tcp）
#     ⇒ 不与系统临时端口段重叠，避免与大量 bind(0) 的并发进程抢段；
#   · 远高于特权口段（<1024）与 RESERVED_PORTS（1883/1884/1886/11883）。
#     20000 本身也高于 11883 且不与任何保留口同段。
#   · 步长沿用 PORT_WINDOW_SIZE（100）使候选块与 worker 端口窗口同构，
#     便于人读与排障（scan 命中的 base 天然是「窗口对齐」的）。
# 若将来动态端口范围变更（netsh 显示起点下移），本值仍安全（只会更保守）。
_B11_SCAN_LO = 20000



# 批24 T3（R-4c/L-37·D-6）：继承基址的 4 口 broker 锚点被外部服务占用时，
# 沿 `+PORT_WINDOW_SIZE` 正向扫描的最大候选数（人裁锁定：只探 4 口锚点、≤20 步）。
_B11_RELOCATE_TRIES = 20




def _b11_nested_budget() -> int:
    """嵌套并行预留块所需的最大偏移（批16 T4 / R-6）。

    格内嵌套 matrix 以本格分配的 base 为**基址**再跑一层，最坏档取
    `_B11_NESTED_JOBS` 的最大值（=4）：
        nested_base = base + PORT_WINDOW_SIZE * (jobs_max + 1)
        nested_hi   = nested_base + NESTED_BLOCK_SIZE - 1
    故 base 必须满足 `base + 嵌套预算 - 1 <= 65535`。

    ⚠️ **为什么用 `max(_B11_NESTED_JOBS)` 而不是 `MAX_JOBS=8`**（本席施工时
       先写成 MAX_JOBS，被自己的探针抓出来）：
       `MAX_JOBS` 是**外层 CLI** 的并行档位上限，而嵌套 matrix 实际只跑
       `_B11_NESTED_JOBS`（1 和 4）。按 8 推导得预算 1399、越界区 1396 口
       （64137..65532）——其中 **64137..64536 这 400 口本来是可用布局**
       （嵌套 jobs=4 只需 base+999），按 8 会**误拒** ⇒ 违反 V-6-2
       「真可用布局不误拒（不缩合法域）」。
       ⇒ 预算必须从**嵌套实跑档位**推导（=999，越界区 996 口，命中率 6.08%，
         与 req/spec 数学一致），不能从 CLI 上限推导。
    """
    return (PORT_WINDOW_SIZE * (max(_B11_NESTED_JOBS) + 1)
            + NESTED_BLOCK_SIZE - 1)




def _b11_alloc_port_block(count: int = 4, tries: int = 200) -> int:
    """串行外层路径：找一段连续 count 口空闲块（避免 base+1..3 被无关监听
    占住后嵌套 matrix rc99 假红）。

    ⭐ 批16 T4（R-6 V-6-1）：**必须同时纳入嵌套预留块预算**。
    原实现只校验 `base + count - 1 <= 65535`（本层 4 口），未管格内嵌套 matrix
    需要 `base + PORT_WINDOW_SIZE*(jobs+1) + NESTED_BLOCK_SIZE - 1`。当 `_free_port()`
    给出高段端口（Windows 临时端口池随游标顺序上移）时，base 落在**996 口越界区**
    （64537..65532，命中率 996/16384=6.08%），格内嵌套 jobs=4 起不来 ⇒
    `嵌套并行预留块越界` rc2 ⇒ 概率假红（批15 终窗 b11 一红一绿即此）。

    修复语义：
      · 真可用布局（base+嵌套预算 <=65535 且段内空闲）→ 照常放行（不误拒，V-6-2）
      · 越界区 → **启动即拒并重抽**（把「跑一半才假红」前移为干净拒绝）
      · 重抽预算内仍找不到 → 抛 CaseError 并点名约束（可诊断）

    ⭐⭐ 批17 T1（R-1 d)，V-1-0）：**「重抽」在顺序分配器上不成立**。
    上面批16 的修复有个隐含假设——「越界就 `continue` 再抽一次，总能抽到
    合法值」。Windows 临时端口是**顺序分配**（`bind(("127.0.0.1", 0))` 每次
    严格 +1，实测连续 30 次 52568..52597 无一跳号）。游标一旦越过 max_base，
    每次 `_free_port()` 都返回越界区，200 次 `continue` = **直线前进 200 步**，
    全部命中越界区 ⇒ 100% 失败（不是概率假红，是确定性失败）。

    批17 实测（exp f3781bdc）：真推游标 10003 次（54442→64537）后调本函数
    ⇒ CaseError「200 次尝试未找到可用基址」。批16 串行验收未暴露是因 bind
    次数少游标走得慢；`--jobs 4` 下 4 worker + 嵌套子矩阵并发 bind 把游标
    快速推高即触发（批17 run2 唯一红格 b16-b11-nested-budget 即此）。

    修法（越界即 `break` 退出快路径 → 确定性扫描段）：
      · 快路径不变：正常态照旧 `_free_port()` 抽样，段内空闲即返回（腿④锚定）
      · 一旦观测到越界值 ⇒ 记 `out_of_range` 并 **break**（顺序分配器不会回头）
      · 随后走 scan-path：从 SCAN_LO 起按 PORT_WINDOW_SIZE 步长逐块试
        （不依赖系统分配器；`_b11_block_free` 实测端口占用）
      · scan 也失败才抛 CaseError（文案保留既有指纹要素 + 补 scan-path 语义）
      · `tries=0` 等「从未观测到越界」的耗尽路径 **不触发 scan**（沿用原文案）
        —— 这是 b16_t4_nested_budget 腿④ 的既有判据，不得改。
    """
    budget = _b11_nested_budget()
    hi = 65535
    max_base = hi - budget
    last_reject = None
    out_of_range = False
    for _ in range(tries):
        base = _free_port()
        if base > max_base:
            # 越界区：点名区间与可用上界，供排障（不静默重抽到底）
            last_reject = base
            out_of_range = True
            # ⭐ 批17 d)：顺序分配器越界后不会回头 ⇒ 再抽只是直线前进，
            #    必须立刻离开快路径转扫描段（否则 200 次全灭）。
            break
        if base + count - 1 <= hi and _b11_block_free(base, count):
            return base
    if out_of_range:
        # scan-path：不依赖系统分配器，从低段确定性地逐块试。
        # 起止值语义：SCAN_LO=20000 是**保守选择**（低于 Windows 动态端口
        # 起点 49152，远离系统保留段与 RESERVED_PORTS），不是数学推导值；
        # 步长沿用 PORT_WINDOW_SIZE 使候选块与 worker 窗口同构。
        for base in range(_B11_SCAN_LO, max_base + 1, PORT_WINDOW_SIZE):
            if base + count - 1 <= hi and _b11_block_free(base, count):
                return base
    raise CaseError(
        f"B11 等价腿：{tries} 次尝试未找到可用基址"
        f"（约束：base <= {max_base}，即 base+{budget} 须 <= {hi}；"
        f"嵌套预算={PORT_WINDOW_SIZE}*(jobs_max={max(_B11_NESTED_JOBS)}+1)"
        f"+{NESTED_BLOCK_SIZE}={budget}，本层还需连续 {count} 口空闲"
        + (f"；最近一次落越界区 base={last_reject}" if last_reject else "")
        + ("；scan-path 也未找到空闲块（已扫 "
           f"{_B11_SCAN_LO}..{max_base} 步长 {PORT_WINDOW_SIZE}）"
           if out_of_range else "")
        + "）")




def _b11_no_residual(base: int, count: int) -> None:
    """V-3-2：嵌套 layout 的 broker 口无 LISTEN + 无本 run 前缀的 mosquitto。

    jobs=1 只起 base 一个 broker；jobs=4 起 base..base+3。按实际 count 检查
    （修复令② P2-1：jobs=1 不再误检 base+1..3）。
    """
    for p in range(base, base + count):
        try:
            socket.create_connection(("127.0.0.1", p), timeout=0.3).close()
        except OSError:
            continue
        raise CaseError(f"B11 等价腿跑后端口 {p} 仍 LISTEN（残留 broker）")
    try:
        ps = subprocess.run(
            ["powershell", "-NoProfile", "-Command",
             "Get-CimInstance Win32_Process | Where-Object "
             "{ $_.Name -eq 'mosquitto.exe' } | ForEach-Object { $_.CommandLine }"],
            capture_output=True, text=True, encoding="utf-8",
            errors="replace", timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return                        # 无 PowerShell/超时：端口判据已覆盖主面
    lines = (ps.stdout or "").splitlines()
    for i in range(count):
        prefix = f"selftest-matrix-p{base + i}-"
        hit = [ln for ln in lines if prefix in ln]
        expect(not hit, f"B11 等价腿跑后仍有 mosquitto 残留（{prefix}）：{hit}")
