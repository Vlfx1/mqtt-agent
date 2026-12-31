"""agentc —— v2.1.0 运维与云端薄代理 CLI。

活跃 10 子命令：register / unregister / prune / bundle-check / sync / reconcile /
doctor / env / wake / bus。旧直连 1883/本地收件席位命令已退役（parse 前 exit 2 迁移提示）。
"""

from __future__ import annotations

import argparse
import contextlib
import io
import sys


from common_config import load_config, resolve_connection
from common_config import iter_identities
from confsel_identity import load_config_reconciled, resolve
from bus_ops import _apply_broker_flags, _add_broker_flags
from agentc_cmds_identity import cmd_register, cmd_unregister
from agentc_cmds_peers import cmd_reconcile
from agentc_cmds_ops import cmd_bundle_check, cmd_bundle_sync, cmd_prune
from agentc_cmds_doctor import cloud_seat_match, cmd_doctor
from agentc_cmds_env import add_env_parser
from agentc_cmds_wake import add_wake_parser
from agentc_cmds_bus import add_bus_parser

def _check_config_flag_position(argv: list) -> int | None:
    """预检 -c/--config 是否被写在子命令之后。

    argparse 对后置的 -c 只报 unrecognized arguments（exit 2），不给修法；
    这里给出明确指引。返回 None=通过，2=应退出。
    """
    known = _known_command_names()
    seen_cmd = False
    skip_value = False          # 批23 T1（R-2）：--body-file 的取值位不是 flag
    for tok in argv:
        if skip_value:
            skip_value = False
            continue
        if tok == "--":
            break               # -- 之后全是位置参数（argparse 惯例），预检不再扫描
        if not seen_cmd:
            if tok in known:
                seen_cmd = True
            continue
        # 批23 T1（R-2）：`--body-file -c` 里的 -c 是文件路径取值，不是全局参数——
        # 跳过取值位，防误判（exp P3-2 采纳）。`--body-file=-c` 单 token 本就不命中。
        if tok == "--body-file":
            skip_value = True
            continue
        if tok in ("-c", "--config"):
            print("✗ -c 是全局参数，必须放在子命令之前："
                  "python agentc.py -c <toml> <子命令> …", file=sys.stderr)
            print("  （若参数值本身以 -c 开头，请改用 -- 分隔或文件传参）",
                  file=sys.stderr)
            return 2
        if tok == "--dir":
            # C8 破坏性变更：prune 的 --dir 已废弃（R1 裁定 c 案）；v0.3.7 起 list 别名已删
            print("✗ --dir 已废弃（C8 身份库中心化）：prune 现在默认扫**全局身份库**"
                  "（~/.mqtt-agent/identities/），不再按目录收集。", file=sys.stderr)
            print("  ⇒ 要限定范围请用 --namespace <项目名>（缺省=全部项目）",
                  file=sys.stderr)
            return 2
    return None



def _known_command_names() -> set[str]:
    """子命令名唯一真源：由 argparse subparsers 自动派生（禁手写第二份）。"""
    ap = _build_parser()
    for action in ap._actions:
        if isinstance(action, argparse._SubParsersAction):
            return set(action.choices)
    return set()


# ============================================================================
# CLI 注册表（argparse + dispatch）—— 多线共编唯一热点，纪律：
#   1. 新增子命令/参数只允许**追加**到本区尾部，禁止重排既有行序；
#   2. 并行分支合并时按追加顺序拼接——把 rebase 冲突从「代码语义冲突」
#      降为「行序拼接」；
#   3. 本区只描述接口，实现一律留在各自 cmd_* 函数（本区不含业务逻辑）。
# 维护者注意：本区含全部子命令名，`_check_config_flag_position` 的 known
# 集合需同步（新增子命令时两处一起改）。
# ============================================================================





_RETIRED_COMMAND_HINTS = {
    "send": "发信改用 agentc bus send --to <ns>/<seat> \"<正文>\"（群聊用 --room <room>）。",
    "reply": "回复改用 agentc bus send --reply-to <msg_id> \"<正文>\"（可配 --to <ns>/<seat>）。",
    "inbox": "收信总览改用 agentc bus brief；按域检索用 agentc bus query messages。",
    "peers": "席位活性查询改用 agentc bus query seats（--peer-ns '*' 查全部 space）；本地体检用 agentc doctor。",
    "outbox": "发信台账只读查询改用 agentc bus query outbox；旧凭证核销子命令已随 D-6=A 正式废弃。",
    "group": "群聊发言改用 agentc bus send --room <room>；群史/单查改用 agentc bus query group --room <room>。",
}

_PRE_CMD_VALUE_OPTS = frozenset({
    "-c", "--config", "-b", "--broker", "--host", "--port", "--url",
    "--username", "--password-file", "--password-env", "--ca-cert",
    "--client-cert", "--client-key", "--webui-url", "--profile",
})


def _retired_command_guard(argv: list) -> int | None:
    """argparse 解析前拦截 6 个退役旧令：跳过前置全局选项（含 -c/-b/--port 及 = 形态）。

    只检查首个子命令位置参数（不误伤 `bus send` 等二级子命令，也不回显用户参数值）；
    命中即往 stderr 打印迁移指引并返回退出码 2。
    """
    i = 0
    n = len(argv)
    while i < n:
        tok = argv[i]
        if tok == "--":
            i += 1
            break
        if tok.startswith("--"):
            if "=" in tok:
                i += 1
            elif tok in _PRE_CMD_VALUE_OPTS:
                i += 2
            else:
                i += 1
            continue
        if tok.startswith("-") and tok != "-":
            if tok in ("-c", "-b"):
                i += 2
            else:
                i += 1
            continue
        break
    if i < n and argv[i] in _RETIRED_COMMAND_HINTS:
        cmd = argv[i]
        print(f"✗ 子命令 {cmd!r} 已于 v2.1.0 退役（旧直连 1883/本地收件库栈已物理删除，零回退）。",
              file=sys.stderr)
        print("  迁移指引：" + _RETIRED_COMMAND_HINTS[cmd], file=sys.stderr)
        print("  命令行阻塞等云端唤醒：agentc wake wait [--seat <ns>/<seat>]。",
              file=sys.stderr)
        return 2
    return None


def _build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="agentc", description="MQTT agent CLI")
    ap.add_argument("-c", "--config", default=None,
                    help="配置文件路径；缺省时自动发现 agents/*.toml 并选择")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("register", help="注册新身份（单发，AI/脚本路径；无交互）")
    p.add_argument("--id", default=None, help="身份标识（必填）")
    p.add_argument("--namespace", default=None,
                   help="项目可见域（必填；向错误信息里看现存项目名单）")
    p.add_argument("--worktree", default=None,
                   help="工作副本名（必填；惯例与分支同名，主检出 master）")
    p.add_argument("--name", default=None, help="展示名（缺省用 id）")
    p.add_argument("--description", default=None, help="一句话说明")
    p.add_argument("--capabilities", default=None, help="能力标签，逗号分隔")
    p.add_argument("--ttl", type=float, default=None,
                   help="身份生存期（小时）；过期后由 janitor 列为 tier-1 候选（只列不修，"
                        "处置走 unregister/prune；绝对时间写入 toml）")
    p.add_argument("--move", default=None, metavar="新工作区",
                   help="换 worktree 坐标（改现有配置；跨 namespace 不支持）")
    p.add_argument("--host", default=None,
                   help="broker 地址（缺省继承 env.toml 默认 profile 或 config.example.toml）")
    p.add_argument("--port", type=int, default=None,
                   help="broker 端口（缺省继承 env.toml 默认 profile 或 config.example.toml）")
    p.add_argument("--url", default=None, metavar="URL",
                   help="broker URL（tcp:// / ws:// / wss://；与 --host/--port 互斥）")
    p.add_argument("--profile", default=None, metavar="NAME",
                   help="环境区 profile（与 --host/--port/--url 互斥；落盘只写 profile）")
    p.set_defaults(func=cmd_register)

    p = sub.add_parser("unregister", help="下线身份：默认只清总线记录（可恢复）")
    p.add_argument("id")
    p.add_argument("--purge", action="store_true",
                   help="追加删除本地配置（不可逆；需再叠 --yes；数据目录保留 7 天）")
    p.add_argument("--yes", action="store_true", help="确认 --purge 的不可逆删除")
    p.set_defaults(func=cmd_unregister)

    p = sub.add_parser("prune", help="按策略出清长期未上线的 agent（默认 dry-run）")
    p.add_argument("--namespace", default=None,
                   help="只处理该项目下的身份（缺省=全部项目）")
    p.add_argument("--policy", choices=["none", "archive", "delete"], default=None,
                   help="覆盖配置里的 stale_policy")
    p.add_argument("--stale-after", type=float, default=None,
                   help="超过多少天未上线才出清（默认取配置 stale_after_days）")
    p.add_argument("--settle", type=float, default=1.5)
    p.add_argument("--yes", action="store_true", help="真的执行（默认 dry-run）")
    p.set_defaults(func=cmd_prune)

    p = sub.add_parser("bundle-check", help="检查 repo/项目级/用户级 三副本代码一致性")
    p.add_argument("--strict", action="store_true",
                   help="严格模式：任一副本目录缺失即视为错误（退出码 1）")
    p.set_defaults(func=cmd_bundle_check)

    # 批15 T5 R-6：把整个 bundle 目录同步到双锚（运维面；日常 6 条命令面不含它）
    # description= 与 help= 同文：argparse 的 help= 只出现在父命令的子命令清单里，
    # `sync --help` 要想看到同一套措辞（只报不删/仅限主检出）须另给 description=。
    _sync_help = ("向项目级/用户级双锚同步 bundle（整个目录：scripts/+references/+SKILL.md；"
                  "EXTRA/UNLISTED 只报不删；仅限主检出）")
    p = sub.add_parser("sync", help=_sync_help, description=_sync_help)
    p.set_defaults(func=cmd_bundle_sync)

    p = sub.add_parser("reconcile",
                       help="本地身份库 ↔ 云端 retained 对账（只列不修；绕开自动出清）")
    p.add_argument("--namespace", default=None,
                   help="只看这个项目（缺省=全部项目）")
    p.add_argument("--settle", type=float, default=0.2,
                   help="retained 收敛窗口秒数（默认 0.2，一次全量扫描）")
    p.add_argument("--strict", action="store_true",
                   help="发现任何不一致即退出码 1（供 CI/收口门禁用）")
    p.set_defaults(func=cmd_reconcile)

    # 批28 T3（D-2）：只读一键体检。可无 -c 跑本地环境+bundle 两项；
    # 带 -c 增验身份四源/钩子桥/broker 端口。严禁写库/发 card/抢 holder。
    p = sub.add_parser("doctor",
                       help="只读一键体检（四源/钩子与桥/端口/bundle；不写库不发 card）")
    p.add_argument("--json", action="store_true",
                   help="输出机器可读 JSON（checks: id/status/detail）")
    # 批32 T3（R-3）：broker 覆盖参数——无 -c 时也可直探新环境 profile；
    # 是否覆盖/如何分离 seat_cfg 与 broker_cfg 由 cmd_doctor 内部裁决。
    _add_broker_flags(p)
    p.set_defaults(func=cmd_doctor)

    # 批31 T3（冻结契约 C）：仓外统一环境配置区。env 子命令全程不依赖席位
    # 配置（`env show -c <seat>` 由命令内部按需 resolve，避免 main 预载把
    # profile 缺失升级成「连 env 管理命令都跑不了」）。
    p = sub.add_parser("env", help="仓外统一环境配置区（init/set/use/列举/show/adopt）")
    add_env_parser(p)

    # 批46 T3（R-3）：ZCode 云端唤醒辅助命令（setup/bind/unbind/status；无需 -c）。
    p = sub.add_parser("wake", help="云端唤醒辅助命令（setup/bind/unbind/status/agy-sync）")
    add_wake_parser(p)

    # 批66 T2（D-1=A）：极薄云端 HTTPS /mcp 代理（免 -c、零本地收件库）。
    p = sub.add_parser("bus", help="云端 /mcp 薄代理（send/brief/query/doctor，纯 HTTPS 免 -c）")
    add_bus_parser(p)

    return ap

def _command_index(argv: list) -> int:
    """定位子命令 token（跳过全局 -c/--config 及其取值）。-1=无命令。"""
    i = 0
    while i < len(argv):
        tok = argv[i]
        if tok in ("-c", "--config"):
            i += 2
            continue
        if tok.startswith("--config="):
            i += 1
            continue
        return i
    return -1


_ENV_VALUE_FLAGS = (
    "--url", "--host", "--port", "--username", "--password-file",
    "--password-env", "--ca-cert", "--client-cert", "--client-key",
    "--webui-url", "--profile",
)
_ENV_SINGLE_POSITIONAL = ("init", "set", "use", "show")


def _env_password_guard(argv: list) -> int | None:
    """`agentc env` 明文/可疑密码 argv 前置闸：拒绝且**零回显参数值**。

    覆盖 5 类形态（canonical + 4 绕过）：
      `--password <v>` / `agentc --password <v> env …` / `--pass=<v>` /
      `--password-stdin=<v>` / `--password-stdin <v>`。
    密码只走不带值的 `--password-stdin`（或交互 getpass）；其余 token 仅
    `--password-file/--password-env`（引用，非密码原文）可带值。
    """
    def _reject() -> int:
        print("✗ env 参数含明文/可疑密码形态（为避免泄密不回显任何参数值）；"
              "密码只走 --password-stdin 或交互输入", file=sys.stderr)
        return 2

    in_env = False
    env_cmd = ""
    bare = 0
    skip_value = False
    for i, tok in enumerate(argv):
        if skip_value:
            skip_value = False
            continue
        if tok in ("-c", "--config", "--body-file"):
            skip_value = True
            continue
        if tok.startswith("--config="):
            continue
        # ── 密码形态闸（env 前后都扫，防 `agentc --password v env …`）──
        if tok == "--password" or tok.startswith("--password="):
            return _reject()
        if tok.startswith("--pass") and not (
                tok in ("--password-stdin", "--password-file", "--password-env")
                or tok.startswith("--password-file=")
                or tok.startswith("--password-env=")):
            return _reject()
        if tok == "--password-stdin":
            # 顶层（命令前）或非 init/set 子命令出现该 flag：一律拒绝；
            # init/set 的“紧跟裸 token”由下方 bare 计数兜底。
            if not in_env or env_cmd not in ("init", "set"):
                return _reject()
            continue
        if not in_env:
            if tok == "env":
                in_env = True
            continue
        if not env_cmd:
            if not tok.startswith("-"):
                env_cmd = tok
            continue
        if tok in _ENV_VALUE_FLAGS:
            skip_value = True
            continue
        if any(tok.startswith(flag + "=") for flag in _ENV_VALUE_FLAGS):
            continue
        if tok.startswith("-"):
            continue
        bare += 1
        if env_cmd == "list":
            return _reject()          # list 无位置参数：任何裸 token 都回拒
        if env_cmd in _ENV_SINGLE_POSITIONAL and bare > 1:
            # 单位置名之外的多余裸 token：多半是 `--password-stdin <secret>`
            return _reject()
    return None


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    pre = _retired_command_guard(argv)
    if pre is not None:
        return pre
    pre = _check_config_flag_position(argv)
    if pre is not None:
        return pre
    pre = _env_password_guard(argv)
    if pre is not None:
        return pre
    _ci = _command_index(argv)
    is_env = _ci >= 0 and argv[_ci] == "env"
    ap = _build_parser()
    if is_env and not any(tok in ("-h", "--help") for tok in argv):
        # env 顶层 argparse 报错面统一脱敏（敏感值隐藏）。
        try:
            with contextlib.redirect_stderr(io.StringIO()):
                args = ap.parse_args(argv)
        except SystemExit as exc:
            if exc.code == 0:
                raise
            print("✗ env 参数非法（敏感值已隐藏）；用法见 agentc env --help",
                  file=sys.stderr)
            return 2
    else:
        args = ap.parse_args(argv)
    if args.cmd in ("register", "unregister", "bundle-check", "sync", "env",
                    "wake", "bus"):
        # 不依赖既有身份 toml 的命令（全新机器/纯云端配置可跑），豁免 resolve/load_config。
        return args.func(args)
    args.config_raw = args.config
    if args.cmd == "doctor" and args.config is None:
        return args.func(None, args)
    _local_view = args.cmd == "prune"
    cloud_ref, resolved = None, False
    if args.cmd == "doctor" and args.config_raw:
        cloud_ref = cloud_seat_match(args.config_raw)
    if cloud_ref is not None:
        diag = io.StringIO()
        try:
            with contextlib.redirect_stderr(diag):
                args.config = resolve(args.config)
                resolved = True
        except (SystemExit, ValueError, OSError):
            if any(stem == cloud_ref[1] for _p, _slug, stem in iter_identities()):
                sys.stderr.write(diag.getvalue())
                raise
            args.cloud_seat_ref = cloud_ref
            return args.func(None, args)
        sys.stderr.write(diag.getvalue())
    try:
        if not resolved:
            args.config = resolve(args.config)
        # doctor 只读子命令加载零 TOML 写回（保留非只读路径的惰性快照对账）。
        _ro_toml = args.cmd == "doctor"
        if _ro_toml:
            cfg = load_config(args.config, resolve_broker=not _local_view)
        else:
            cfg = load_config_reconciled(args.config, resolve_broker=not _local_view)
        if _local_view and cfg.broker_profile:
            try:
                resolve_connection(cfg)
            except ValueError:
                pass
    except SystemExit:
        raise
    except (ValueError, OSError) as exc:
        print(f"✗ 配置有问题（{args.config}）：\n  {exc}", file=sys.stderr)
        return 2
    _has_flags = any(getattr(args, k, None) is not None
                     for k in ("host", "port", "url", "profile"))
    # doctor 的覆盖参数由 cmd_doctor 内部解析 broker_cfg，main 不原地覆盖。
    if args.cmd != "doctor" and (not _local_view or _has_flags):
        _apply_broker_flags(cfg, args)
    return args.func(cfg, args)


if __name__ == "__main__":
    raise SystemExit(main())
