"""agentc 命令实现：运维面（prune / bundle-check / bundle-sync；outbox/settle 已退役废弃）。"""
from __future__ import annotations

import sys

from confsel_bundle import bundle_check, sync_bundle
from bus_ops import _config_paths, _probe_namespace


def cmd_prune(cfg, args) -> int:
    """按策略出清长期未上线的 agent 的**配置与数据**。

    默认 dry-run（只打印将做什么）。真正执行要 --yes。
    """
    import prune as prune_mod
    paths = _config_paths(args)
    if not paths:
        print("没有找到任何配置（*.toml）")
        return 0

    def _probe(ns: str) -> dict:
        if cfg.broker_profile and not cfg.broker_url:
            return {}                 # 未解析 profile：本地出清不猜默认端口
        return _probe_namespace(cfg, ns, args.settle)

    policy = args.policy or cfg.stale_policy
    if (cfg.broker_profile and not cfg.broker_url and args.yes
            and policy in ("delete", "archive")):
        print("✗ 环境 profile 未解析、无法核验在线态，拒绝执行 destructive prune"
              "（--policy delete/archive --yes 一律拒绝；先修复 profile 或改用 dry-run）",
              file=sys.stderr)
        return 2

    cands = prune_mod.collect_candidates(paths, probe=_probe)

    threshold = args.stale_after if args.stale_after is not None else cfg.stale_after_days
    targets = [c for c in cands
               if c.status != "online"
               and (c.idle_days is not None and c.idle_days >= threshold)]
    if not targets:
        print(f"没有需要出清的 agent（阈值 {threshold:g} 天，策略 {policy}）")
        return 0

    dry = not args.yes
    print(f"策略 = {policy}    阈值 = {threshold:g} 天"
          f"{'    [dry-run，加 --yes 才真执行]' if dry else ''}")
    print()
    total_unread = 0
    for c in targets:
        if c.unread > 0:
            total_unread += c.unread
        print(f"· {c.agent_id}  ({c.status}, 闲置 {c.idle_days:.1f} 天, "
              f"未读 {c.unread})")
        print(f"    配置   : {c.config_path}")
        print(f"    数据   : {c.data_dir}")
        note = prune_mod.apply(c, policy, home=cfg.home_root,
                               dry_run=dry)
        print(f"    → {note}")
    if policy == "delete" and total_unread > 0 and dry:
        print()
        print(f"⚠ 将被删除的收件箱里共有 {total_unread} 条未读 —— delete 不可恢复")
    return 0


def cmd_bundle_check(args) -> int:
    return bundle_check(strict=args.strict)


def cmd_bundle_sync(args) -> int:
    """批15 T5 R-6：sync 子命令入口（运维面，与 bundle-check 同通道）。

    args 不参与决策（sync 无参数）——签名与兄弟 cmd_* 同形，便于
    set_defaults(func=...) 单通道分发。
    """
    return sync_bundle()
