"""agentc 命令实现：身份面（register/unregister）。"""
from __future__ import annotations

import sys

from confsel_identity import move_identity, register_oneshot, unregister


def cmd_unregister(args) -> int:
    """C4：下线身份。默认档只清 retained（可恢复）；--purge --yes 才删本地配置。"""
    return unregister(args.id, purge=args.purge, yes=args.yes)


def cmd_register(args) -> int:
    """单发注册：不依赖任何既有配置（全新机器也要能跑），无交互。"""
    if args.move:
        # C4：换坐标 = 改现有配置的 worktree 字段（不是新建身份）。
        # --move 下 --namespace/--worktree 无意义：静默忽略会让用户以为跨 ns 搬成了
        # （acc-l2 P-4），所以显式拒绝。
        if args.namespace or args.worktree:
            print("✗ --move 只改工作区坐标，不接受 --namespace / --worktree：",
                  file=sys.stderr)
            print("  跨 namespace 搬迁不支持（namespace 是房间）——换房间请换 id 重新注册；",
                  file=sys.stderr)
            print("  新坐标直接写在 --move 后面：register --id <id> --move <新工作区>",
                  file=sys.stderr)
            return 2
        if getattr(args, "profile", None) or getattr(args, "url", None):
            print("✗ --move 只改工作区坐标，不接受 --profile / --url：", file=sys.stderr)
            return 2
        return move_identity(args.id, args.move)
    if getattr(args, "profile", None) and (
            args.host is not None or args.port is not None
            or getattr(args, "url", None)):
        print("✗ --profile 与 --host/--port/--url 互斥（整源切换，不能混写）",
              file=sys.stderr)
        return 2
    if getattr(args, "url", None) and (args.host is not None or args.port is not None):
        print("✗ --url 与 --host/--port 互斥（同层双真源）", file=sys.stderr)
        return 2
    try:
        register_oneshot(host=args.host, port=args.port,
                                 url=getattr(args, "url", None),
                                 profile=getattr(args, "profile", None),
                                 ns=args.namespace,
                                 wt=args.worktree, agent_id=args.id,
                                 name=args.name,
                                 description=args.description,
                                 capabilities=args.capabilities,
                                 ttl=args.ttl)
    except (ValueError, OSError) as exc:
        print(f"✗ {exc}", file=sys.stderr)
        return 2
    return 0
