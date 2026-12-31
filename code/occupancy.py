"""批20 T2（R-1）占用探测的**门控判定**：三态结论 + 跨机/namespace 双门。

为什么单独成模块（而不是散在 pull.py / agentd.py 两处各写一遍）：
  批20 预审实测坐实——两处 exit5 文案是**逐字重复**的两份拷贝
  （`code/pull.py:233-239` 与 `code/agentd.py:380-385`），改一处漏一处
  是结构性的（批19 我已经在一处修过 `presented` 语义、另一处没跟）。
  判定逻辑集中一份，两处只调函数 ⇒ 「两边口径不一致」变成写不出来的形态。

═══ 判据可信度分层（本模块的核心语义）═══

| 信号 | 可信度 | 为什么 |
|---|---|---|
| **本机 flock 拿不到** | **确证**：有活进程在收 | 内核在进程死亡时释放锁（`agentd_receiver.py:47-52`）；锁在手 = 人还活着。**跨机也成立**（锁是本机的） |
| broker holder 的 PID | **线索**：需 machine 门解锁 | 跨机 PID 在本机必然不存在；即使同机也可能被 PID 复用 |
| broker holder 的心跳 | **线索**：宏观佐证 | retained 有 TTL，死后仍可存活一段时间 |

⇒ 结论句式按**最强可用信号**下，且显式标注可信度（不把线索说成确证）。

═══ 门控序（spec §四 T2 口径）═══

1. **machine 门**：跨机 ⇒ PID 信号降级为中性提示，**不判死、不接管**（红线）
2. **pid_ns 门**：同机但 PID namespace 不等（容器 vs 宿主）⇒ `_pid_alive`
   恒 False（`common_proto.py:79-86` 生产实证：cloud 心跳 fresh 却不被判在线）
   ⇒ 同样不判死，回退心跳判据
3. **`_pid_alive`**：只有前两门都开（同机 + 同 ns / 双 None 平台）才用它判死

对齐 `code/webui_delivery.py:464-478` 的双门范式（本模块把它移植到
收件侧——同一判据在面板侧早已存在，收件侧一直是单门）。
"""
from __future__ import annotations

from datetime import datetime

from common_config import machine_id
from common_proto import pid_namespace
from node_identity import (can_probe_local_pid, infer_connection_mode,
                           infer_machine_local, local_instance_id)

# 三态结论（exit5 文案与 peers 五态共用的词汇表；改动须同步两侧断言）
CONCLUSION_LIVE = "在岗"        # 有人正持有收件角色，让位
CONCLUSION_STALE = "残留"       # 无人收信，可接管
CONCLUSION_FAR = "他人占"       # 跨机/跨 ns：本地无法判定，维持人工路径


def now_clock() -> str:
    """默认时钟源：本地 `HH:MM:SS`（判据时刻的**唯一**取值口径）。

    为什么不是 full ISO：结论行是**人读**面，`[14:32:07]` 足够定序且不挤压
    行宽；跨日歧义由调用方场景决定（exit5/自检都是当次现场判读，不是台账）。
    `judged_at`/`concl_line` 的 `clock` 参数可注入本函数以便单测确定性构造
    （沿 `classify_occupancy(pid_alive=...)` 注入先例）。
    """
    return datetime.now().strftime("%H:%M:%S")


def _parse_holder_pid(holder: str | None) -> int | None:
    """holder 形态 `PID-hash`（如 `11888-4683a35e`）⇒ PID 或 None。"""
    head = str(holder or "").split("-", 1)[0].strip()
    return int(head) if head.isdigit() else None


def classify_occupancy(busy: dict | None, *, local_busy_pid: int | None = None,
                       pid_alive=None, will_delay: float = 15.0,
                       clock=None, connection_mode: str | None = None
                       ) -> dict:
    """判定「这个 id 的收件角色被谁占着」——返回结构化结论。

    参数
      busy           : `probe_occupancy()` 的返回（对方 status 原文）；None=云端无占用
      local_busy_pid : 本机 pidfile 锁的持有者 PID；None=本机锁拿到/不存在
      pid_alive      : 存活判定函数（仅过 `can_probe_local_pid` 门后调用，缺省 `bus_ops.pid_alive`；
                        门未过一律短路零调用——显式注入不放宽 V-3-2）
      will_delay     : Will Delay Interval（秒），用于「刚强杀」窗口径句
      clock          : 时钟源（注入以便单测，缺省 `now_clock`）——**只在入口读一次**
                        （P-2 单次读钟：一次判定一个时刻，防同判定跨秒⇒单调性断言抖动）

    返回 dict：
      state      : "live" | "stale" | "far" | "unknown"
      conclusion : 三态人话（CONCLUSION_*）
      certainty  : "confirmed"（锁在手/同机同 ns PID 死）| "clue"（跨机等）
      reason     : 一句话判据（直接进 exit5 文案）
      judged_at  : 判据时刻 `HH:MM:SS`（批21 R-1/L-23：时效维度）——**数据层键，
                   不进 reason 文本**（P-1 判定与装饰分离）；渲染走 `concl_line`
      pid        : 被判定的占用者 PID（可解析时）
      pid_alive  : True/False/None（None=未判或不可判）
      machine_ok : machine 门是否开（同机）——None=对方无该字段（旧版）
      ns_ok      : pid_ns 门是否开（同 namespace）——None=无字段/非 Linux
    """
    # P-2 单次读钟：本函数入口读一次，全部 reason 构造点共用。
    judged_at = (clock or now_clock)()

    local_mid = machine_id()
    local_ns = pid_namespace()

    out = {
        "state": "unknown",
        "conclusion": CONCLUSION_FAR,
        "certainty": "clue",
        "reason": "",
        "judged_at": judged_at,
        "pid": None,
        "pid_alive": None,
        "machine_ok": None,
        "ns_ok": None,
        "window_hint": "",
    }

    # ── 信号源 A：本机 flock 拿不到 ⇒ 确证有活进程（跨机也成立）──
    # 这是本模块唯一能给出 "confirmed" 的信号：锁由内核随进程死亡释放。
    if local_busy_pid is not None:
        out.update(state="live", conclusion=CONCLUSION_LIVE, certainty="confirmed",
                   pid=local_busy_pid,
                   reason=(f"本机 pidfile 锁被 PID={local_busy_pid} 持有"
                           "（内核在进程死亡时释放锁 ⇒ 这是活人被占的确证）"))
        return out

    if busy is None:
        # 云端无 holder 且本机无锁 ⇒ 没人占（调用方不该走到这，但保持完备）
        out.update(state="stale", conclusion=CONCLUSION_STALE, certainty="confirmed",
                   reason="云端无 holder 记录且本机无锁 ⇒ 无人收信")
        return out

    # ── 信号源 B：broker holder（线索，需过门）──
    holder = busy.get("holder")
    pid = _parse_holder_pid(holder)
    out["pid"] = pid

    peer_mid = busy.get("machine")
    peer_ns = busy.get("pid_ns")
    out["machine_ok"] = (peer_mid == local_mid) if peer_mid is not None else None

    # 门①：machine。跨机 ⇒ 红线，不判死。
    if peer_mid is not None and peer_mid != local_mid:
        out.update(state="far", conclusion=CONCLUSION_FAR, certainty="clue",
                   pid_alive=None,
                   reason=(f"跨机席位（对方 machine={peer_mid} ≠ 本机 {local_mid}）"
                           "——holder PID 在本机无意义，本地无法判定"))
        out["ns_ok"] = None
        return out

    if pid is None:
        out.update(state="unknown", conclusion=CONCLUSION_FAR, certainty="clue",
                   reason="holder 格式不可解析（无 PID）⇒ 无法判定，按占用处理")
        return out

    conn_mode = connection_mode or infer_connection_mode(None, busy)
    m_local = infer_machine_local(
        None, busy, my_machine_id=local_mid,
        my_instance_id=local_instance_id(), connection_mode=conn_mode)
    # 批62 V-3-2：本机 PID 探测（含显式注入 pid_alive）一律仅放行 local 且 machine_local is True，
    # 无 machine（None）/异实例/跨机/非 local 全部短路零调用，杜绝生产传 _pid_alive 触发旁路。
    if not can_probe_local_pid(conn_mode, m_local):
        out.update(state="far", conclusion=CONCLUSION_FAR, certainty="clue",
                   pid_alive=None, ns_ok=None,
                   reason=(f"非本地 local 席位（connection_mode={conn_mode}，"
                           f"machine_local={m_local}）⇒ 跳过本机 PID 探测，按占用处理"))
        return out

    if pid_alive is None:                       # 延迟导入（过门后才需用）：避免循环 import
        from bus_ops import pid_alive as pid_alive
    alive = pid_alive(pid)
    out["pid_alive"] = alive

    # 门②：pid_ns（同机前提下）。容器私 ns ⇒ 宿主 PID 引导的判死不可信。
    ns_ok = (peer_ns == local_ns) if peer_ns is not None else None
    out["ns_ok"] = ns_ok
    if peer_ns is not None and peer_ns != local_ns:
        out.update(state="far", conclusion=CONCLUSION_FAR, certainty="clue",
                   pid_alive=None,
                   reason=(f"同机但不同 PID namespace（对方 {peer_ns} ≠ 本机 {local_ns}）"
                           "——PID 在本机不可见属正常，不判死（容器 vs 宿主）"))
        return out

    # 两门全开 ⇒ PID 判活可信
    if alive is False:
        out.update(state="stale", conclusion=CONCLUSION_STALE, certainty="confirmed",
                   reason=(f"同机同 namespace 且 holder PID={pid} 已不存在"
                           "⇒ 无人在收信（残留）"),
                   window_hint=(f"⚠ 若是刚强杀的旧进程，{will_delay:g}s 内属正常残留窗"
                                "（Will Delay 未到期）"))
        return out

    out.update(state="live", conclusion=CONCLUSION_LIVE, certainty="clue",
               reason=f"同机且 holder PID={pid} 存活 ⇒ 有人持有收件角色")
    return out


def concl_line(head: str, judged_at: str | None = None,
               reason: str | None = None, indent: str = "   ") -> str:
    """**全仓唯一**结论行格式函数（批21 R-1/P-3）。

    两渲染面（`render_conclusion` 与 `agentc_cmds_peers.do_self_check` 的 8 处）
    必须全部走本函数——时刻格式只有这一处定义，防「改一处漏一处」（批20 T2
    收编两处 exit5 逐字拷贝的同型结构风险）。

    形态（**时刻一律行尾**，绝不进 `⇒ 结论：{词}` 前段）：
      · 有 reason：`{indent}⇒ 结论：{head}（{reason}）[HH:MM:SS]`
      · 无 reason：`{indent}⇒ 结论：{head} [HH:MM:SS]`   ← `:312`（无 card 早退）用此
      · judged_at 为空/None ⇒ **无时刻回退**（原样两形态，不因装饰失败改判定）

    `indent` 参数的存在理由（判据零变更 > 形式统一）：两渲染面的**历史缩进不同**
    ——`render_conclusion` 用 3 空格（exit5 文案），`peers --self` 用 2 空格。
    强行统一会改动 peers 输出的字节形态，超出「只加时刻」边界。⇒ 缩进作为
    参数由调用方给，格式（括号/时刻位置）仍单点定义。

    ⚠️ `reason` 判据用 `is not None` 而**不是真值判断**：改前 `render_conclusion`
    无条件加 `（{reason}）` 括号，`reason=""` 时输出 `（）`。用真值判断会把这个
    形态悄悄改掉——「判定零变更」要求除时刻外逐字节同构，故保留原判据。

    ⚠️ 为什么时刻在行尾而不是 `reason` 前缀：矩阵 4 子串锚
    （`tests/selftest_matrix.py:1358/1369/1385/1424`）断言的是
    `"⇒ 结论：残留" in combined`——时刻插在结论词之后会把这 4 条全打红。
    `[HH:MM:SS]` 放在最末，子串匹配零影响。
    """
    body = f"{head}（{reason}）" if reason is not None else head
    tail = f" [{judged_at}]" if judged_at else ""
    return f"{indent}⇒ 结论：{body}{tail}"


def render_conclusion(c: dict, busy: dict | None) -> list[str]:
    """把结论渲染成 exit5 文案行（**pull 与 agentd 共用同一份**，禁各写一遍）。"""
    lines = [
        concl_line(c["conclusion"], c.get("judged_at"), c.get("reason")),
    ]
    if c.get("window_hint"):
        lines.append(f"   {c['window_hint']}")
    if c["state"] == "live":
        if c["certainty"] == "confirmed" and c.get("pid"):
            lines.append("   建议：让位（等对方收完退出再挂），不要 --force-start"
                         "——会与活进程互踢（同 client_id 无限循环）")
        else:
            lines.append("   建议：确认对方真在收信则让位；确认已退出 ⇒ --force-start 接管")
    elif c["state"] == "stale":
        lines.append("   建议：可 --force-start 接管（无人收信）")
    elif c["state"] == "far":
        lines.append("   建议：本地无法判定，维持人工路径"
                     "（跨机/跨 namespace 不判死是本批红线）")
    else:                                   # unknown
        lines.append("   建议：fail-closed——不判死不清，按占用处理；"
                     "确认对端已退出再 --force-start")
    return lines
