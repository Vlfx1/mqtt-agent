"""agentc 命令实现：席位自检与对账运维面（do_self_check 供 doctor 调用，cmd_reconcile 对账）。"""
from __future__ import annotations

import time

from common_config import iter_identities, load_config, machine_id
from bus_ops import _scan_spaces, _liveness_tier, pid_alive as _pid_alive
from node_identity import (can_probe_local_pid, infer_connection_mode,
                           infer_machine_local, local_instance_id)
import occupancy
from occupancy import classify_occupancy, concl_line


def _self_local_pid(cfg) -> int | None:
    for _src in (cfg.data_dir / "receiver.owner", cfg.data_dir / "receiver.pid"):
        try:
            _head = _src.read_text(encoding="utf-8", errors="replace").split("|")[0].strip()
        except OSError:
            continue
        if _head.isdigit():
            return int(_head)
    return None


def do_self_check(cfg) -> int:
    """本席位在岗自检——**批20 T2 起五态显式输出**（spec §六 V-1-4）。

    改前只有两态（在岗 / 不在岗）。实测坐实它的歧义（批20 预审 exp P2-1）：
      · 「他人占（跨机）」与「残留（同机死 PID）」**输出完全相同**
        （都是「① ✗ PID 不存在 ② ✗ holder 对不上 ⇒ 不在岗 1/3」）
      · 同机两收件进程互踢时，① ② ③ 可能同时通过 ⇒ 报「在岗」= **误报**

    五态（判据见 `occupancy.py` 的 `classify_occupancy`；本函数只做渲染 +
    owner 比对这一件本地事）：
      · **在岗**   持锁者存活且 holder 对得上 ⇒ rc0
      · **自撞**   同机 holder 活着，但**与本地 owner/pidfile 记录的 PID 不一致**
                   ⇒ 两个收件进程在互踢（同 client_id 无限循环）
      · **他人占** 跨机 / 跨 PID namespace ⇒ 本地无法判定（红线：不判死）
      · **残留**   同机同 ns 且 holder PID 已不存在 ⇒ 可接管
      · **不在岗** 无 card / offline / 无法判定

    退出码：0=在岗；2=其余四态（脚本口径不变：非 0 一律「不是我在收信」）；
            3=连不上 broker（无法核对云端，不等于不在岗）。

    ⚠️ owner 的用法（spec §二 P-5）：**线索不是判据**。它只是「持锁者 PID 的
       持久化视图」，可能滞后于真实持锁者 ⇒ 只用于「与 holder PID 比对」，
       不单独下结论；owner 缺失时**不作任何结论的正面证据**。

    ⚠️ 本函数**不搭车 janitor**：自检是只读动作，且常被用在「我怀疑出事了」时，
       顺手删配置是越权（同 reconcile 的理由）。

    ⚠️ 不用进程命令行验身份（task 负面结论）：映像路径分不清身份（多个
       python 进程同名），WMI 查询秒级开销 —— 判据只用 PID + owner + holder。
    """
    cards, statuses = _scan_spaces(cfg, 1.2)
    me = (cfg.namespace, cfg.agent_id)
    local_pid: int | None = _self_local_pid(cfg)
    if me not in cards and (
            (local_pid is not None and _pid_alive(local_pid) is True)
            or me in statuses):
        time.sleep(0.4)
        cards, statuses = _scan_spaces(cfg, 0.8)
    sp = statuses.get(me) or {}
    card = cards.get(me)

    print(f"=== 本席位自检：{cfg.namespace}/{cfg.agent_id} ===")
    if card is None:
        print("  ✗ broker 上找不到本席位的 card（从未上线，或已过 TTL 被清）")
        # 批21 R-1/P-9：早退分支**自取时刻**——本分支在 classify（:378）之前，
        # 拿不到 occ["judged_at"]。读钟不提前到函数入口（那会把「无 card 早退」
        # 的时刻语义污染成「函数进入时刻」）。两分支互斥不共存。
        print(concl_line("不在岗", occupancy.now_clock(), indent="  "))
        return 2

    problems: list[str] = []
    ok = 0

    # ① 进程侧
    holder = str(sp.get("holder") or "")
    pid_txt = holder.split("-", 1)[0]
    pid = int(pid_txt) if pid_txt.isdigit() else None
    alive = None
    conn_mode = infer_connection_mode(card, sp)
    m_local = infer_machine_local(
        card, sp, my_machine_id=machine_id(),
        my_instance_id=local_instance_id(), connection_mode=conn_mode)
    probe_ok = can_probe_local_pid(conn_mode, m_local)
    if pid is None:
        print("  ① 进程：✗ status 里没有可解析的 holder PID")
        problems.append("无法确定收件进程")
    elif not probe_ok:
        print(f"  ① 进程：— 非本地 local 席位（{conn_mode}/machine_local={m_local}），跳过本机 PID 探测")
        problems.append("非本地席位跳过本机 PID 判活")
    else:
        alive = _pid_alive(pid)
        if alive is True:
            print(f"  ① 进程：✓ PID {pid} 在本机存活")
            ok += 1
        else:
            print(f"  ① 进程：✗ PID {pid} 在本机不存在"
                  f"{'（跨机席位？本地无法判定）' if not alive else ''}")
            problems.append(f"PID {pid} 不存在")

    # ② holder 一致性：status 的 holder 必须与「谁在收信」对得上
    if pid is not None and probe_ok and _pid_alive(pid) is True:
        print(f"  ② holder：✓ {holder}（与 ① 的 PID 一致）")
        ok += 1
    else:
        print(f"  ② holder：✗ {holder or '（无）'} 无法与存活进程对上")
        problems.append("holder 对不上活进程")

    # ③ 心跳新鲜度（批32 T2：card 参与现代/旧版分流）
    tier, detail = _liveness_tier(sp, cfg, card=card)
    mark = {"fresh": "✓", "stale": "⚠", "legacy": "⚠", "missing": "✗"}[tier]
    print(f"  ③ 心跳：{mark} {tier}（{detail}）")
    if tier == "fresh":
        ok += 1
    else:
        problems.append(detail)

    # ④ 本地持锁者（批20 T2 新增；owner 是线索，P-5）──────────────────
    # local_pid 已在入口随首次扫描读取（UX-2 短重试复用同一线索）。
    if pid is not None and alive is True and local_pid is not None:
        if local_pid == pid:
            print(f"  ④ 持锁者：✓ 本地记录 PID={local_pid} 与 holder 一致")
        else:
            print(f"  ④ 持锁者：⚠ 本地记录 PID={local_pid} ≠ holder PID={pid}"
                  f" ⇒ 疑似双收件进程")
            problems.append("本地持锁者与 holder 不一致")

    # ── 结论：五态（覆盖率优先级高于三源计数）────────────────────────────
    # 批62 V-3-2：busy 带齐 instance_id（status 优先回落 card，与上方 m_local 同源）与
    # connection_mode；恒传 _pid_alive（绝不传 None 触发懒导入），由 classify_occupancy
    # 内部统一 can_probe_local_pid 门决定是否调用——非本机/异实例/未知一律零 PID 探测。
    _busy_occ = {"holder": holder, "connection_mode": conn_mode}
    for _bk in ("machine", "instance_id", "pid_ns"):
        _bv = (sp.get("instance_id") or card.get("instance_id")) if _bk == "instance_id" else sp.get(_bk)
        if _bv is not None and _bv != "":
            _busy_occ[_bk] = _bv
    occ = classify_occupancy(
        _busy_occ,
        local_busy_pid=(local_pid if (local_pid is not None and local_pid != pid) else None),
        pid_alive=_pid_alive)
    print()
    # 批21 R-1：本函数全部结论行走 `concl_line`（唯一格式函数，时刻在行尾）。
    # `judged_at` 取自 classify 返回值（P-1/P-2）；`:312` 早退分支例外（自取）。
    _jt = occ.get("judged_at")
    if ok == 3:
        if occ["state"] == "far":
            print(concl_line("他人占", _jt, occ["reason"], indent="  "))
            print("     · 本地无法判定，维持人工路径；跨机/跨 ns 不判死是本批红线")
            return 2
        if local_pid is not None and pid is not None and local_pid != pid:
            print(concl_line("自撞", _jt,
                             f"持锁者 PID={local_pid} ≠ holder PID={pid}"
                             " ——两个本机收件进程在抢同一把锁，会无限互踢",
                             indent="  "))
            print("     · 处置：只留一个。停掉旧进程再挂，勿 --force-start（会加剧互踢）")
            return 2
        # ── 批20 T2 修复（task P1 `f19469ed`）：无本地锁证据 ⇒ **不得报在岗** ──
        #
        # ⭐ 缺口本体（主裁修复令 `0084320a`，实测可复现）：
        #   三个源（进程/holder/心跳）**全部来自 broker 的 retained status**——
        #   它们不是三个独立证据，是**同一个载荷**的三个字段。所以 ok==3 只证明
        #   「有个 PID 活着 + 心跳新鲜」，**不证明这个 PID 在收信**：
        #     · 场景 A：无人收信，holder PID 恰好被**无关进程复用**（本机有同名 PID）
        #       ⇒ ①②③ 全过 ⇒ 报「在岗」= **假阳性**
        #     · 场景 B：真在岗 ⇒ 同样 ①②③ 全过
        #   ⇒ 两者结论逐字相同，spec §六:144 的 A/B 判别力注入法**根本满足不了**。
        #
        # 唯一能区分 A/B 的本地证据 = **pidfile/owner 里的持锁者**（flock 由内核
        # 随进程死亡释放 ⇒ 有锁必然有活收件进程）。local_pid is None 意味着
        # **本地无任何持锁证据** ⇒ 判据不足 = fail-closed（spec §二 P-2）。
        if local_pid is None:
            print(concl_line("无法确证", _jt,
                             "三源皆来自云端 retained status，非独立证据",
                             indent="  "))
            print("     · 本地无 pidfile/owner 持锁记录 ⇒ 不能断言「有人在收信」")
            print("     · 可能原因：①他机席位（跨机请用 `peers <id>` 看 machine 判定）")
            print("                 ②holder PID 被本机**无关进程复用**（同名 PID 不等于收件者）")
            print("     · 判据：只有「进程 + holder + 心跳 + **本地持锁**」四源齐备才算在岗")
            print("     · 若你刚挂上 pull：等一个心跳周期（默认 300s）再看")
            return 2
        print(concl_line("在岗", _jt,
                         "四源一致：进程+holder+心跳+本地持锁，有人在收信",
                         indent="  "))
        return 0
    if occ["state"] == "stale":
        print(concl_line("残留", _jt, occ["reason"], indent="  "))
        print(f"     · 无人收信，可 --force-start 接管（{'；'.join(problems)}）")
        return 2
    if occ["state"] == "far":
        print(concl_line("他人占", _jt, occ["reason"], indent="  "))
        print("     · 本地无法判定，维持人工路径；跨机/跨 ns 不判死是本批红线")
        return 2
    print(concl_line("不在岗", _jt, f"{ok}/3 源通过：{'；'.join(problems)}",
                   indent="  "))
    print("     · 若你刚挂上 pull，等一个心跳周期再看（默认 300s）")
    print("     · 若是别的进程在收：peers 的 online 只代表它 24h 内宣告过，不代表现在有人收")
    return 2


def cmd_reconcile(cfg, args) -> int:
    """C6：本地身份库 ↔ 云端 retained 对账。**第一版只列不修。**

    ⚠️ 绝不能复用 cmd_peers：它搭车 `janitor.run()`
       （agentc.py 里紧跟 _scan_spaces 之后）。#21 后 janitor 的 tier-1 已改
       「只列不修」（不再删配置），但 tier-2 仍会**删数据目录**（shutil.rmtree），
       且出清打印会混进对账输出——对账若走那个入口，
       报告与搭车输出交叉、语义不纯。
       所以这里直接调 _scan_spaces + iter_identities，绕开所有写盘逻辑。

    为什么不自动修（spec §八）：**地面真值不存在** —— 「哪个身份该在云端」
    是策略问题（会不会是别人在另一台机器上正用着这个名字？），不是事实问题。
    自动修等于替用户做这个决定，越权。
    """
    cards, statuses = _scan_spaces(cfg, args.settle)
    cloud = set(cards) | set(statuses)          # {(raw_ns, agent_id)}

    local: dict[tuple[str, str], str] = {}
    for path, _slug, aid in iter_identities():
        try:
            c = load_config(str(path), mkdir=False,
                            resolve_broker=False)  # 本地扫描：profile 缺失不阻断
        except (ValueError, OSError):
            local[(f"<无法解析:{path.name}>", aid)] = str(path)
            continue
        local[(c.namespace, aid)] = str(path)

    if args.namespace:
        local = {k: v for k, v in local.items() if k[0] == args.namespace}
        cloud = {k for k in cloud if k[0] == args.namespace}

    orphans = sorted(cloud - set(local))        # 云端有、本地无
    dead = sorted(set(local) - cloud)           # 本地有、云端无
    ghosts: list[tuple[str, str, str]] = []
    for ns, aid in sorted(cloud & set(local)):
        sp = statuses.get((ns, aid)) or {}
        if sp.get("status") == "online":
            tier, detail = _liveness_tier(sp, cfg)
            if tier in ("stale", "missing"):
                ghosts.append((ns, aid, detail))

    def _show(title: str, items: list, note: str) -> None:
        print(f"\n{title}（{len(items)}）")
        if not items:
            print("  （无）")
            return
        for it in items:
            print(f"  · {it}")
        print(f"  → {note}")

    print(f"对账：本地 {len(local)} 个身份 ↔ 云端 {len(cloud)} 条 retained"
          f"（settle={args.settle:g}s）")
    _show("① 孤儿 retained（云端有、本地无此身份）", [f"{ns}/{aid}" for ns, aid in orphans],
          "可能是别的机器/别的 bundle 注册的；确认无主后可手工清 retained")
    _show("② 死亡配置（本地有、云端无任何记录）", [f"{ns}/{aid}  {local[(ns,aid)]}"
                                          for ns, aid in dead],
          "云端 TTL 已过期；若确认弃用可 agentc unregister/prune")
    _show("③ 幽灵 online（状态 online 但心跳陈旧/无时间戳）",
          [f"{ns}/{aid}  {d}" for ns, aid, d in ghosts],
          "宣告过 online 但可能已无人在收；peers 的 online 不能当活判据")

    print("\n（本命令只列不修 —— 地面真值取决于策略，不替用户决定）")
    total = len(orphans) + len(dead) + len(ghosts)
    if args.strict and total:
        return 1
    return 0
