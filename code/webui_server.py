"""webui_server —— WebUI 面板 gateway 组装入口（批12 R-5b 9 模块）。

本文件只做 bootstrap/assembly：Handler(HttpBase, ApiMixin) /
Gateway(AuthMixin, PoolMixin, DeliveryMixin, GatewayCore) + CLI main。
"""
from __future__ import annotations

import argparse
import os
import signal
import sys
import threading

from pathlib import Path

from common_config import slugify_for_path
from webui_auth import *  # noqa: F401,F403
from webui_auth import (ADMIN_TOKEN_FILE, AUTH_PASSWORD_MAX, AUTH_PASSWORD_MIN,
                        AuthMixin, LoginLimiter, _auth_env_mode, _auth_mode_path,
                        _derive_password_token, _read_admin_token, _read_kdf,
                        _set_admin_password,
                        _password_problem, _read_auth_mode_raw, _read_cli_password,
                        _token_id, _write_auth_mode, _xff_real_remote, log,
                        rotate_admin_token)
from webui_archive import Archive
from webui_pool import (GATEWAY_DESC, GATEWAY_NAME, PUBLIC_NS,
                        PoolMember, PoolMixin, _same_ns)
from webui_gateway import GatewayCore
from webui_delivery import DeliveryMixin
from webui_http import HttpBase, _SingleBindHTTPServer
from webui_api import ApiMixin


class Handler(HttpBase, ApiMixin):
    """组装：HTTP 基座 + API mixin（方法只搬不改）。"""


class Gateway(AuthMixin, PoolMixin, DeliveryMixin, GatewayCore):
    """组装：Gateway 核心 + 鉴权/池/消息 mixin（单组装类，避免跨文件重复状态）。"""


WebUIGateway = Gateway


def _example_broker() -> tuple[str, int]:
    from confsel_config import _example_broker as eb
    return eb()


def _cli_audit(data_dir: Path, detail: dict) -> None:
    """CLI 模式切换审计（best-effort 落 archive.db；失败不阻断切换）。"""
    try:
        arc = Archive(data_dir / "archive.db")
        try:
            arc.add_event("admin", None, detail)
        finally:
            try:
                arc.db.close()
            except Exception:              # noqa: BLE001
                pass
    except Exception as exc:               # noqa: BLE001
        print(f"⚠ CLI 审计写入失败（不影响切换）：{type(exc).__name__}: {exc}",
              file=sys.stderr)


def _cli_auth_mode(data_dir: Path, mode: str, password_stdin: bool) -> int:
    """--auth-mode on|off：写持久 marker 后退出（不启服务，需求单 §七）。"""
    try:
        _auth_env_mode()
    except ValueError as exc:
        print(f"✗ {exc}", file=sys.stderr)
        return 2
    cur = False
    invalid_from = False
    try:
        marker = _read_auth_mode_raw(data_dir)
        if marker is not None:
            cur = bool(marker["enabled"])
    except ValueError as exc:
        # CLI 是损坏 marker 的修复通道：允许覆盖（from=invalid），否则无法修复。
        print(f"⚠ 既有 auth-mode.json 损坏，将覆盖修复：{exc}", file=sys.stderr)
        invalid_from = True
    from_state = "invalid" if invalid_from else ("on" if cur else "off")
    path = _auth_mode_path(data_dir)

    if mode == "off":
        _write_auth_mode(data_dir, False, by="cli")
        print(f"✓ 鉴权已关闭：{path}（enabled=false；admin-token 保留不动）")
        _cli_audit(data_dir, {"action": "auth_mode_change", "remote": "cli",
                              "path": str(path), "result": "ok",
                              "from": from_state, "to": "off", "source": "panel"})
        return 0

    tok = _read_admin_token(data_dir / ADMIN_TOKEN_FILE)
    token_id = _token_id(tok) if tok else None
    if tok is None:
        password = _read_cli_password(password_stdin)
        prob = _password_problem(password) if password is not None else "password-required"
        if prob:
            print(f"✗ 开启鉴权需要设置管理密码（{AUTH_PASSWORD_MIN}~{AUTH_PASSWORD_MAX} "
                  f"字符）：请加 --password-stdin（管道/脚本）或交互输入",
                  file=sys.stderr)
            return 2
        _tok, token_id = _set_admin_password(data_dir, password)
        print(f"  密码已派生写入（0600）：cat {data_dir / ADMIN_TOKEN_FILE}")
    _write_auth_mode(data_dir, True, by="cli")
    print(f"✓ 鉴权已开启：{path}（enabled=true；token_id={token_id}）")
    _cli_audit(data_dir, {"action": "auth_mode_change", "remote": "cli",
                          "path": str(path), "result": "ok",
                          "from": from_state, "to": "on", "source": "panel",
                          "new_token_id": token_id})
    return 0


def main(argv=None) -> int:
    bh, bp = _example_broker()
    ap = argparse.ArgumentParser(
        allow_abbrev=False,
        description="WebUI 面板 gateway（spec docs/spec/20261104-webui面板-phase1-spec.md）",
        epilog="日志去向（#23）：log() 全部走 stdout（单行 ISO+文本）。生产形态必须"
               "重定向留存，否则事故无法回溯：Windows `python webui_server.py ... "
               ">> webui-data/gateway.log 2>&1`（或服务包装 systemd/nssm 自带日志），"
               "stdout 流向终端/宿主 temp 不算留存。")
    ap.add_argument("--port", type=int, default=8619, help="HTTP 监听端口（只绑 127.0.0.1）")
    ap.add_argument("--data", default="webui-data", help="运行时数据目录")
    ap.add_argument("--updater-sock", default="",
                    help="兼容壳（批16 T2 ②host 形态）：非空=旧边车 unix socket "
                         "代理（第三方部署）；空（生产缺省）=读 /data/updater 卷内 "
                         "stamp/result，升级请求写 /data/update-request.json")
    ap.add_argument("--assets", default=str(Path(__file__).resolve().parent / "webui"),
                    help="静态资源目录")
    ap.add_argument("--base", default="", help="URL 前缀（反代子路径挂载用，如 /webui）")
    ap.add_argument("--broker-host", default=bh)
    ap.add_argument("--broker-port", type=int, default=bp)
    ap.add_argument("--broker-username",
                    default=os.environ.get("MQTT_BROKER_USERNAME", ""),
                    help="1883 broker 用户名（缺省读环境变量 MQTT_BROKER_USERNAME）")
    ap.add_argument("--broker-password-file",
                    default=os.environ.get("MQTT_BROKER_PASSWORD_FILE", ""),
                    help="1883 broker 密码文件（与 mqtt_conn.read_password 同语义；"
                         "缺省读环境变量 MQTT_BROKER_PASSWORD_FILE；"
                         "不接受命令行明文密码)")
    ap.add_argument("--pending-warn", type=float, default=600.0,
                    help="pending 超时告警阈值（秒，与席位 pending_warn_seconds 同语义）")
    ap.add_argument("--pending-scan", type=float, default=30.0, help="pending 扫描周期（秒）")
    ap.add_argument("--heartbeat", type=float, default=300.0, help="card/status 心跳周期（秒）")
    ap.add_argument("--rescan", type=float, default=60.0, help="ns 重枚举周期（秒）")
    ap.add_argument("--scan-settle", type=float, default=1.5, help="retained 枚举静置秒")
    # R4（v0.3.0）：定时 prune 两个参数。窗口默认 100d（人裁终裁统一保留期，
    # day 粒度上限 90d 外的 sample 是死数据）；周期默认 86400s=每日，冒烟/
    # 验收可用短周期手动触发（钩子 b 的独立可断路径）。
    ap.add_argument("--prune-window", type=int, default=100,
                    help="定时 prune 保留窗口（天），messages/events 同窗同清；"
                         "events(kind='sample') 有效保留期为 min(--sample-retention-days, --prune-window)")
    ap.add_argument("--sample-retention-days", type=int, default=30,
                    help="events(kind='sample') 独立保留期（天，1..365，默认 30）；"
                         "有效窗为 min(--sample-retention-days, --prune-window)")
    ap.add_argument("--sample-every", type=int, default=300,
                    help="席位快照采样周期（秒，≥1，默认 300；冷启动与新席位触发首拍）")
    ap.add_argument("--prune-every", type=float, default=86400.0,
                    help="定时 prune 触发周期（秒）；启动即补跳一次")
    ap.add_argument("--public-ns", default=PUBLIC_NS,
                    help="Public space 名（启动 seed；池仅此 ns，网关身份="
                         "webui-gateway）。产品唯一形态=Public 单点")
    ap.add_argument("--trusted-proxy", default="127.0.0.1,::1",
                    help="批9 R-3：受信代理地址（逗号分隔）；仅这些直连 peer 的 "
                         "X-Forwarded-For 末跳被采信，其余回落直连地址")
    ap.add_argument("--stats", action="store_true", help="打印各库体积后退出")
    ap.add_argument("--prune", action="store_true",
                    help="清理 messages/events（含 sample，v0.3.0 起同窗同清；seats 行保留，不随 prune 删除）")
    ap.add_argument("--before", default=None, help="配合 --prune/--prune-ns 的 ISO 时刻")
    ap.add_argument("--prune-ns", default=None, help="删除某 ns 的全部归档与池库")
    # 批40 T2（R-2b）：席位失联软归档阈值。首扫排在连接后首次 rescan + 稳定窗之后，
    # 此后每小时及每次 prune 顺带扫描；≤0 关闭（seats 永不软归档）。
    ap.add_argument("--seat-archive-days", type=float, default=7.0,
                    help="席位失联软归档阈值（天）；≤0 关闭")
    admin_group = ap.add_mutually_exclusive_group()
    admin_group.add_argument("--rotate-admin-token", action="store_true",
                    help="重建 admin token（<data>/admin-token）后退出——旧 token/cookie "
                         "立即失效。人裁 2026-11-12：token 管理只有本 CLI 入口"
                         "（agentc 不新增子命令）")
    admin_group.add_argument("--auth-mode", choices=("on", "off"), default=None,
                    help="写 <data>/auth-mode.json 后退出（不启动服务）——与面板等价。"
                         "on 且无既有凭据时须配 --password-stdin。")
    ap.add_argument("--password-stdin", action="store_true",
                    help="从 stdin 读一行管理密码（仅 --auth-mode on 用；≥12 字符；不回显）")
    # 批38 T1：云端 Remote MCP（机器 Token + 席位登记 + 冷启动窗口）。
    ap.add_argument("--mcp-coldstart-window", type=float, default=3600.0,
                    help="云端 MCP 统一信箱冷启动水位窗口（秒，默认 3600）")
    ap.add_argument("--mcp-token", choices=("issue", "list", "revoke", "rotate"),
                    default=None,
                    help="机器级 Bearer Token 运维（写完即退，不启服务）")
    ap.add_argument("--machine", default=None,
                    help="--mcp-token issue/revoke/rotate 的机器名（[A-Za-z0-9._-]，≤64）")
    ap.add_argument("--mcp-seat", choices=("allow", "list", "revoke"), default=None,
                    help="云端 MCP 席位登记（allow/revoke 需配 --seat id@ns）")
    ap.add_argument("--seat", default=None,
                    help="--mcp-seat 的席位标识：<id>@<ns>")
    ap.add_argument("--broadcast", action="store_true",
                    help="--mcp-seat allow 时同时授予跨 ns 发送资格")
    ap.add_argument("--wake-heartbeat", type=float, default=30.0,
                    help="云端唤醒租约心跳/status 代发周期（秒）")
    ap.add_argument("--wake-ttl", type=float, default=120.0,
                    help="云端唤醒租约 TTL（秒）")
    ap.add_argument("--wake-ping", type=float, default=15.0,
                    help="云端唤醒 SSE ping 间隔（秒）")
    args = ap.parse_args(argv)
    # P2-2（exp 互审获裁）：定时 prune 参数下限。窗口≤0 ⇒ before=未来时刻，
    # 启动补跳即删光全库；every≤0 ⇒ 主循环每 0.5s 一跳 prune。冒烟/验收用
    # 小正数不受影响（钩子 b 用 1s 级即可）。
    if args.prune_window < 1 or args.prune_every <= 0:
        print("✗ --prune-window 须 ≥1（天），--prune-every 须 >0（秒）——"
              "防误配把归档窗口外/全库删除或高频空转", file=sys.stderr)
        return 2
    if not (1 <= args.sample_retention_days <= 365):
        print("✗ --sample-retention-days 须在 1..365（天）范围内", file=sys.stderr)
        return 2
    if args.sample_every < 1:
        print("✗ --sample-every 须 ≥1（秒）", file=sys.stderr)
        return 2
    if not (args.mcp_coldstart_window >= 0):
        print("✗ --mcp-coldstart-window 须 ≥0（秒）", file=sys.stderr)
        return 2
    if min(args.wake_heartbeat, args.wake_ttl, args.wake_ping) <= 0:
        print("✗ --wake-heartbeat/--wake-ttl/--wake-ping 须 >0（秒）",
              file=sys.stderr)
        return 2

    # 批39 T1（V-2-1③）：运维单动作总闸——一次只能选一个运维/管理动作；
    # 旧行为同传时后半参数被静默忽略并 rc0，现一律显式 rc2。
    _actions = [args.mcp_token, args.mcp_seat, args.auth_mode,
                args.rotate_admin_token, args.stats, args.prune, args.prune_ns]
    if sum(1 for a in _actions if a) > 1:
        print("✗ 运维动作互斥：--mcp-token/--mcp-seat/--auth-mode/"
              "--rotate-admin-token/--stats/--prune/--prune-ns 一次只能选一个",
              file=sys.stderr)
        return 2
    # 批38 T1：MCP 运维子操作写完即退（必须在 Gateway() 之前；不启服务）。
    if args.mcp_token and args.mcp_seat:
        print("✗ --mcp-token 与 --mcp-seat 互斥", file=sys.stderr)
        return 2
    if args.machine is not None and not args.mcp_token:
        print("✗ --machine 仅与 --mcp-token 同用", file=sys.stderr)
        return 2
    if (args.seat is not None or args.broadcast) and not args.mcp_seat:
        print("✗ --seat/--broadcast 仅与 --mcp-seat 同用", file=sys.stderr)
        return 2
    if args.mcp_token:
        from webui_mcp_auth import cli_mcp_token
        return cli_mcp_token(Path(args.data), args.mcp_token, args.machine)
    if args.mcp_seat:
        if args.mcp_seat != "list" and not args.seat:
            print("✗ --mcp-seat allow/revoke 需要 --seat <id@ns>",
                  file=sys.stderr)
            return 2
        try:
            from webui_mcp_tools import cli_mcp_seat
        except ImportError:
            print("✗ 云端工具层 webui_mcp_tools 未分发"
                  "（T2 合流后可用）", file=sys.stderr)
            return 2
        return int(cli_mcp_seat(Path(args.data), args.mcp_seat, args.seat,
                                broadcast=bool(args.broadcast)))

    # v0.5.0 S-B：--auth-mode 写持久 marker 后退出（不启服务；在 Gateway 之前，
    # 以便修复 marker 损坏/无凭据等启动失败态）。
    if args.auth_mode is not None:
        return _cli_auth_mode(Path(args.data), args.auth_mode, args.password_stdin)

    # v0.4.0 A-6a：轮换必须在 Gateway() 之前——Gateway.__init__ 会对非法 token
    # 抛 ValueError（启动失败），而轮换的用途之一正是修复那种状态。
    if args.rotate_admin_token:
        data_dir = Path(args.data)
        try:
            env_enabled = _auth_env_mode()
            marker = _read_auth_mode_raw(data_dir)
        except ValueError as exc:
            print(f"✗ 鉴权配置不可用：{exc}", file=sys.stderr)
            return 2
        enabled = bool(marker["enabled"]) if marker is not None else (
            env_enabled if env_enabled is not None else False)
        if not enabled:
            print("✗ 鉴权未启用（off）——无需轮换；如需启用请 "
                  "--auth-mode on --password-stdin", file=sys.stderr)
            return 2
        if _read_kdf(data_dir) is not None:
            print("✗ 当前为密码模式：轮换请用 --auth-mode on --password-stdin"
                  "（重设密码）", file=sys.stderr)
            return 2
        old_path = data_dir / ADMIN_TOKEN_FILE
        old_id = _token_id(_read_admin_token(old_path) or "")
        _tok, new_id = rotate_admin_token(data_dir)
        print(f"✓ admin token 已重建：{old_path}")
        print(f"  旧 token_id={old_id or '（无/非法）'} → 新 token_id={new_id}")
        print("  ⚠️ 旧 Bearer 与已注入的 cookie 下一请求即失效，浏览器需重新注入一次。")
        print(f"  token 明文仅在文件内（0600）：cat {old_path}")
        return 0

    try:
        gw = Gateway(args)
    except ValueError as exc:
        # v0.5.0 S-B：auth-mode.json/env/token 任一非法 ⇒ **显式启动失败**
        # （不静默回 off、不静默换钥匙）。指路 CLI 修复通道。
        print(f"✗ 鉴权初始化失败（auth-mode/token）：{exc}", file=sys.stderr)
        return 2
    if args.stats:
        info = gw.archive.counts()
        print(f"archive.db: {info}")
        pool_dir = gw.data / "humanuser"
        if pool_dir.is_dir():
            for db in sorted(pool_dir.glob("*.db")):
                print(f"  humanuser/{db.name}: {db.stat().st_size} B")
        return 0
    if args.prune:
        if not args.before:
            print("✗ --prune 需要 --before <ISO 时刻>", file=sys.stderr)
            return 2
        m, e, g = gw.archive.prune(args.before)
        print(f"已清理 messages={m} events={e} group_messages={g}"
              f"（早于 {args.before}）")
        return 0
    if args.prune_ns:
        # 批9 R-1：Public 是保留名（池库 humanuser/public.db）——b9 形态下维护
        # 命令不得删它（slug 碰撞一并拦：public!/Public/尾随空格）。
        if _same_ns(args.prune_ns, gw.public_ns):
            print(f"✗ 拒绝 --prune-ns {args.prune_ns!r}：Public 池库受保护"
                  "（批9 R-1）", file=sys.stderr)
            return 2
        n = gw.archive.prune_ns(args.prune_ns)
        db = gw._pool_db_path(args.prune_ns)
        if db.exists():
            db.unlink()
            pool_state = "池库已删"
        else:
            pool_state = "池库不存在"
        print(f"ns {args.prune_ns!r}：归档行 {n} 条，{pool_state}")
        return 0

    for sig_name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        s = getattr(signal, sig_name, None)
        if s is not None:
            try:
                signal.signal(s, gw.stop)
            except (ValueError, OSError):
                pass

    try:
        httpd = _SingleBindHTTPServer(("127.0.0.1", args.port),
                                      type("Bound", (Handler,), {"gw": gw}))
    except OSError as exc:
        print(f"✗ HTTP 端口 {args.port} 绑定失败：{exc}", file=sys.stderr)
        print("  同端口可能已有 gateway 在监听（allow_reuse_address=False 拒绑）；"
              "请先停旧实例或换 --port", file=sys.stderr)
        return 2
    httpd.daemon_threads = True
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()
    log(f"HTTP 已监听 http://127.0.0.1:{args.port}{args.base or ''}"
        f"（instance {gw.holder}，数据 {gw.data}）")
    try:
        rc = gw.run()
    finally:
        httpd.shutdown()
        httpd.server_close()
    return rc


if __name__ == "__main__":
    raise SystemExit(main())


# 批14 R-2（A 案）：re-export 白名单——webui_auth/webui_pool 的 6 个符号（selftest_matrix 消费 4 个；GATEWAY_* 为 §七 红线）
# 下游模块经本 facade 取这些名字（跨模块消费实证），故保留 import。
# pyflakes 只认「本模块内使用」；模块级 __all__ 声明对外 API 后不再报 unused。
__all__ = [
    "LoginLimiter",
    "_derive_password_token",
    "_xff_real_remote",
    "PoolMember",
    "GATEWAY_NAME",
    "GATEWAY_DESC",
]
