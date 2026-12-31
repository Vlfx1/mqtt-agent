"""janitor —— 出清扫描器（搭便车：agentd/pull 启动 + peers 顺手跑，无常驻进程）。

出清模型 v3（#21 修复批：tier-1 改「只列不修」）：

    · 登记 = broker 上的 retained card/status（agentd/pull 心跳每 heartbeat_seconds
      续期，默认 300s —— 与 TTL 无关：TTL 是租约，心跳是判活精度）
    · 死亡 ≡ 云端无记录（MessageExpiry 到期，broker 自动执行 —— 不再有独立的
      「死亡检测」子系统，也没有本地 last_seen 缓存）
    · tier-1（发现）：本地配置在云端无记录 且 配置 mtime > 24h → **只列不修**
      —— 打印候选清单 + 指路手动出路（agentc unregister / prune --yes），
      绝不静默删配置文件。旧版直删（v2）与 unregister --purge 的双确认不对等：
      搭 peers 顺手跑的低频只读动作不该有不可逆删除权（判据同源：
      reconcile「只列不修——地面真值取决于策略，不替用户决定」）。
      （C8 起扫描面 = 中心身份库两级，跨 ns 僵尸均可发现）
    · tier-2（慢，7 天）：孤儿数据目录（无任何本地配置引用）且 mtime > 7d → 删
      —— 信件查账 / 删除后重建的宽限窗口；与 broker 持久会话的
        session_expiry_days=7 天然同频。数据目录不是身份凭据（配置在则身份在），
        且 7 天窗口足够发现，维持自动清。
      批8 R-6：伴生 toml 存在但 load 失败（坏配置）的目录豁免出清——配置坏≠
        身份亡，留给用户修复窗口；「无 toml」的孤儿仍按原语义自动删。

⚠️ 前提：broker persistence=true（否则 broker 重启 = 云端记录全灭 = 误报一批
   离线中身份为 tier-1 候选）。这是部署清单项，不是本模块能兜的。

安全闩（按序；tier-1 发现与旧删除版共用）：
    1. 云端有记录（card 或 status 任一存在）→ 活，跳过
    2. status 说 online → 跳过（双保险）
    3. 配置 mtime < 24h → 跳过（年龄闩：手抄配置还没来得及跑的宽限）
    4. 不报调用者自己的配置（自保闩）
    5. 无效配置永不碰（那是 prune 的领域）
    · 全程吞异常：扫描失败只打印，绝不阻塞业务
"""

from __future__ import annotations

import shutil
import sys
import time
from pathlib import Path

from common_config import (
    Config,
    DEFAULT_HOME,
    get_default_home,
    iter_identities,
    legacy_slugify_for_path,
    load_config,
    slugify_for_path,
)

TIER1_HOURS = 24.0    # 配置：云端无记录 + 超龄 → 删
TIER2_DAYS = 7.0      # 孤儿数据目录：超龄 → 删（查账/重建窗口）
_ = DEFAULT_HOME      # 保留属性面（旧测试 monkeypatch janitor.DEFAULT_HOME）


def run(own_cfg: Config, own_path: str | None, cards: dict, statuses: dict,
        config_dir: Path | None = None,
        home_root: Path | None = None,
        quiet: bool = False) -> tuple[list[str], list[str]]:
    """顺跑一轮扫描。cards/statuses 来自 agentc._scan_spaces（键 (ns, id)）。

    own_cfg / own_path = 调用者自己的身份与配置路径（自保闩）。
    config_dir（R2 测试注入）：给了就只扫这一个扁平目录（旧行为，单测用）；
        缺省 = 全库视角：中心库两级 + 各 bundle legacy 扁平落点。
    home_root（R2 测试注入）：中心库所在的 home 根（对齐 common.iter_identities
        的 home 语义：其下 identities/ 即中心库；缺省 ~/.mqtt-agent）。
    quiet（批10 T4/R-4）：True = 抑制 tier-1 候选清单/tier-2 出清明细/坏 toml
        保护明细等全文输出，改打一行「有实际动作」摘要；出清逻辑与返回值
        **完全不变**（P-4：quiet≠停摆）。缺省 False ⇒ 全部既有调用点零变化。
    返回 (tier1_candidates, tier2_removed)：tier-1 是「只列不修」的发现清单
    （#21），tier-2 是已删除的孤儿目录。任何异常都只打印不抛出（返回空清单）。
    """
    try:
        return _sweep(own_cfg, own_path, cards, statuses, config_dir, home_root,
                      quiet=quiet)
    except Exception as exc:  # noqa: BLE001
        print(f"（自动出清跳过：{exc}）", file=sys.stderr)
        return [], []


def _sweep(own_cfg: Config, own_path: str | None, cards: dict, statuses: dict,
           config_dir: Path | None, home_root: Path | None = None,
           quiet: bool = False) -> tuple[list[str], list[str]]:
    now = time.time()
    own_real = Path(own_path).resolve() if own_path else None

    # ── 候选收集（C8/R2）：注入 config_dir = 单层扁平（测试注入，旧行为）；
    #    缺省 = 中心身份库两级。
    if config_dir is not None:
        sources = sorted(config_dir.glob("*.toml"))
    else:
        sources = [p for p, _ns, _who in iter_identities(home_root)]

    # ── tier-1：死亡配置（云端无记录 + 超龄）—— #21：只列不修 ──
    candidates: list[str] = []
    referenced: set[tuple[str, str]] = set()
    # 批8 R-6：坏 toml 落点台账——load 失败 ≠ 该身份不存在，tier-2 据此豁免
    # 伴生数据目录。两套落点形态分开记：中心库两级按 (ns 目录名, toml stem)，
    # legacy 扁平落点按 stem（其父目录名是 bundle 的 agents/，与 ns 无关）。
    bad_toml: set[tuple[str, str]] = set()
    # 批16 T1（R-1）：pending 清理量台账——用于摘要行上报（可观测性）。
    # 旧形态把 clean_expired_pending() 的 rowcount 直接丢弃 ⇒「清理是否生效」
    # 完全不可观测（与 R-4「静默失败」同类问题，exp a88eb071 发现）。
    cleaned_targets: list[tuple[str, int]] = []
    seen: set[Path] = set()
    for path in sources:
        rp = path.resolve()
        if rp in seen:
            continue                        # 中心库与 legacy 理论不相交，防御性去重
        seen.add(rp)
        if own_real is not None and rp == own_real:
            referenced.add((slugify_for_path(own_cfg.namespace), own_cfg.agent_id))
            referenced.add((legacy_slugify_for_path(own_cfg.namespace), own_cfg.agent_id))
            continue                                    # 自保闩
        try:
            c = load_config(str(path), mkdir=False, resolve_broker=False)
            # C4：顺带清理已确认/过期的 pending 记账记录
            # 批16 T1（R-1）：**他席库一律 migrate=False**——janitor 搭便车巡检
            #   不该是「所有库的迁移触发器」。原先裸 Store(...) 会把当时代码版本的
            #   惰性迁移推到全库（迁移时点与代码版本解耦 ⇒ 混合版本窗 ⇒ 批15
            #   四库 46 封事故态，exp 14a31f61 架构发现）。
            #   migrate=False 语义见 common_store.Store docstring
            #   （可写连接 + 零 schema 动作；**不是**只读连接）。
            # ⚠️ exists() 前置检查是 migrate=False 的配套前提：连接不存在的库
            #   会由 sqlite3 静默建 0 字节空文件（也是一种副作用）。
            if c.inbox_db().exists():
                try:
                    from common_store import Store
                    cleaned = Store(c.inbox_db(),
                                    migrate=False).clean_expired_pending()
                    if cleaned:
                        cleaned_targets.append(
                            (f"{c.namespace}/{c.agent_id}", cleaned))
                except Exception:
                    pass
        except Exception:
            # 批8 R-6：伴生坏 toml 记账（配置坏≠无配置）。tier-2 出清时据此
            # 豁免对应数据目录，避免把仅存的身份线索连同收件箱一起删掉。
            bad_toml.add((path.parent.name, path.stem))
            continue                                    # 无效配置不碰（prune 的领域）
        referenced.add((slugify_for_path(c.namespace), c.agent_id))
        referenced.add((legacy_slugify_for_path(c.namespace), c.agent_id))
        key = (c.namespace, c.agent_id)
        if key in cards or key in statuses:
            continue                                    # 闩1：云端有记录 = 活
        if (statuses.get(key) or {}).get("status") == "online":
            continue                                    # 闩2：在线（双保险）

        # C5：ttl_expires_at 绝对过期时间检测
        # 测试 ns（test-* 前缀）+ ttl 过期双条件才进快速出清候选
        # （防真实身份撞前缀误报；#21 后同样只列不修）
        if c.ttl_expires_at:
            try:
                from datetime import datetime, timezone
                exp_dt = datetime.fromisoformat(c.ttl_expires_at)
                now_dt = datetime.now(timezone.utc).astimezone()
                if now_dt >= exp_dt and c.namespace.startswith("test-"):
                    candidates.append(f"{path}（{c.agent_id} @ {c.namespace}，"
                                      f"TTL 已于 {c.ttl_expires_at} 到期且云端无记录）")
                    continue
            except (ValueError, TypeError):
                pass

        age_h = (now - path.stat().st_mtime) / 3600
        if age_h < TIER1_HOURS:
            continue                                    # 闩3：年龄闩
        candidates.append(f"{path}（{c.agent_id} @ {c.namespace}，"
                          f"云端无记录且已 {age_h:.0f}h）")
    if candidates and not quiet:
        print(f"🧹 发现 tier-1 候选（死亡配置，只列不修）{len(candidates)} 个：",
              file=sys.stderr)
        for r in candidates:
            print(f"  · {r}", file=sys.stderr)
        print("  ⇒ 确认弃用：agentc unregister <id>（清总线记录）"
              "或 unregister <id> --purge --yes（连本地配置一并删，不可逆）；"
              "批量策略走 agentc prune（默认 dry-run，--yes 执行）", file=sys.stderr)

    # ── tier-2：孤儿数据目录（无配置引用 + 超龄）──
    # 范围：默认数据根 ~/.mqtt-agent/agents/*/*（自定义 home 的用户走手动 prune）
    # 批8 R-6：豁免判据 = 该目录「有伴生 toml 但 load 失败」——坏 toml ≠ 无 toml：
    #   无 toml 的孤儿照删（原语义）；正常 toml 引用的目录本就不在候选；只有
    #   坏配置目录保留（给用户留修复窗口，配置坏≠身份亡）。
    removed2 = []
    protected2: list[str] = []
    if own_cfg is not None:
        try:
            base = own_cfg.data_dir.parent.parent
        except Exception:  # noqa: BLE001 — 异常配置回退默认根
            base = get_default_home() / "agents"
    else:
        _root = Path(home_root).expanduser() if home_root is not None else get_default_home()
        base = _root if _root.name == "agents" else _root / "agents"
    if base.is_dir():
        for ns_dir in sorted(base.iterdir()):
            if not ns_dir.is_dir():
                continue
            for id_dir in sorted(ns_dir.iterdir()):
                if not id_dir.is_dir():
                    continue
                if (ns_dir.name, id_dir.name) in referenced:
                    continue
                age_d = (now - id_dir.stat().st_mtime) / 86400
                if age_d < TIER2_DAYS:
                    continue
                # 批8 R-6：伴生坏 toml 命中 → 跳过 rmtree。中心库两级形态按
                # (ns_dir, id) 精确匹配；legacy 扁平落点按 stem 匹配。
                if (ns_dir.name, id_dir.name) in bad_toml:
                    protected2.append(f"{ns_dir.name}/{id_dir.name}"
                                      f"（伴生坏 toml，已 {age_d:.0f} 天，保留）")
                    continue
                shutil.rmtree(id_dir, ignore_errors=True)
                removed2.append(f"{ns_dir.name}/{id_dir.name}（孤儿，已 {age_d:.0f} 天）")
            if ns_dir.is_dir() and not any(ns_dir.iterdir()):
                ns_dir.rmdir()                          # 顺手清空父目录
    if removed2 and not quiet:
        print(f"🧹 自动出清 tier-2（孤儿数据目录，查账窗口 {TIER2_DAYS:.0f} 天已过）：",
              file=sys.stderr)
        for r in removed2:
            print(f"  ✂ {r}", file=sys.stderr)
    if protected2 and not quiet:
        # 批8 R-6：固定文案供运维/单测识别（配置坏≠身份亡）
        print(f"🛡 坏 toml 保护 {len(protected2)} 个目录跳过出清"
              f"（批8 R-6：配置坏≠身份亡）", file=sys.stderr)
        for r in protected2:
            print(f"  · {r}", file=sys.stderr)
    if cleaned_targets and not quiet:
        # 批16 T1（R-1）：pending 清理量明细（非 quiet 面）。旧形态 rowcount
        # 被丢弃 ⇒ 清理是否生效不可观测。
        total_cleaned = sum(n for _n, n in cleaned_targets)
        print(f"🧹 pending 出清 {total_cleaned} 条（{len(cleaned_targets)} 席）：",
              file=sys.stderr)
        for who, n in cleaned_targets:
            print(f"  · {who}: {n} 条", file=sys.stderr)
    # 批27 T3（D-4）：inbox.db 群消息留存清理（本席库；migrate=False 零 DDL）。
    # 搭 janitor 便车 ⇒ agentd/pull 无需改文件即天然覆盖；0/0 时整段跳过。
    group_pruned = 0
    try:
        _db = own_cfg.inbox_db()
        _keep_days = int(getattr(own_cfg, "group_keep_days", 30))
        _keep_room = int(getattr(own_cfg, "group_keep_per_room", 1000))
        if _db.exists() and (_keep_days or _keep_room):
            from common_store import Store as _Store
            group_pruned = _Store(_db, migrate=False).prune_group_messages(
                keep_days=_keep_days, keep_per_room=_keep_room)
            if group_pruned and not quiet:
                print(f"🧹 群消息留存清理 {group_pruned} 条", file=sys.stderr)
    except Exception as exc:  # noqa: BLE001 — 清理失败不阻塞业务
        if not quiet:
            print(f"（群消息留存清理跳过：{exc}）", file=sys.stderr)
    if quiet and (candidates or removed2 or protected2 or cleaned_targets
                  or group_pruned):
        # 批10 T4（R-4）：落盘收信路径只要一行「有实际动作」摘要——清单全文
        # 是 peers/reconcile 侧的运维面（照旧打全文，见 case_janitor_latches）。
        # 摘要置函数末尾：此时 candidates/removed2/protected2 均已就绪。
        # 批16 T1（R-1）：pending 清理量入摘要（D-13 可观测性）——旧形态该量
        # 被完全丢弃，无法判断清理是否生效（与 R-4「静默失败」同类）。
        pending_part = ""
        if cleaned_targets:
            pending_part = (f"/pending 已清 "
                            f"{sum(n for _n, n in cleaned_targets)}")
        if group_pruned:
            pending_part += f"/群消息已清 {group_pruned}"
        print(f"🧹 自动出清摘要：tier-1 候选 {len(candidates)}（只列不修）/"
              f"tier-2 已清 {len(removed2)}/坏 toml 保护 {len(protected2)}"
              f"{pending_part}"
              f" —— 详情见 peers/reconcile", file=sys.stderr)
    return candidates, removed2
