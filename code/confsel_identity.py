"""confsel 身份面：发现/解析/machine 快照（注册面见 confsel_register）。"""
from __future__ import annotations

import sys
from pathlib import Path

from common_config import (
    Config,
    _validate_agent_id,
    _validate_namespace,
    iter_identities,
    load_config,
)
from confsel_config import _broker_reachable, _example_broker, _scan_raw, resolve_shortname
from mqtt_conn import broker_group_key, redact_broker_display
from bus_ops import _connect, _wait_connected

# 批35 T2：注册簇已物理下沉；显式再导出保持
# `getattr(confsel_identity, "_warn_missing_agents_bundle")` 测试面不变。
from confsel_register import (register, register_oneshot,
                              _warn_missing_agents_bundle, _toml_str)


def find_identity(agent_id: str) -> list[tuple[Path, Config | None]]:
    """按 id 在中心身份库查找身份文件；cfg 为 None 表示文件存在但解析失败。"""
    try:
        agent_id = _validate_agent_id(str(agent_id or ""))
    except ValueError:
        return []
    found: list[tuple[Path, Config | None]] = []
    for p, _ns_slug, who in iter_identities():
        if who != agent_id:
            continue
        try:
            found.append((p, load_config(str(p), mkdir=False,
                                         resolve_broker=False)))
        except Exception:      # noqa: BLE001  解析失败也要让调用方看见文件存在
            found.append((p, None))
    return found


def discover() -> list[tuple[Path, Config | None, str]]:
    """枚举中心身份库（两级）：返回 (路径, Config或None, 错误摘要)。"""
    out: list[tuple[Path, Config | None, str]] = []
    for p, _ns, _id in iter_identities():
        if p.name == "config.example.toml":
            continue
        try:
            out.append((p, load_config(str(p), mkdir=False,
                                       resolve_broker=False), ""))
        except Exception as exc:  # 无效配置要展示原因，不能静默消失
            out.append((p, None, str(exc)))
    return out


def _menu_and_pick(entries: list[tuple[Path, Config | None, str]]) -> Path:
    usable = [(p, cfg) for p, cfg, _ in entries if cfg is not None]
    broken = [(p, err) for p, cfg, err in entries if cfg is None]

    print("未指定 -c —— 身份目录：中心身份库")
    if broken:
        print(f"⚠ {len(broken)} 份无效配置（不可选）：")
        for p, err in broken:
            print(f"  [x] {p.name}  （无效：{err}）")

    status_map: dict = {}
    brokers: dict = {}
    for p, cfg in usable:
        brokers.setdefault(broker_group_key(cfg), []).append(cfg)
    for cfgs in brokers.values():
        _, statuses = _scan_raw(cfgs[0])
        for k, v in statuses.items():
            status_map[k] = v.get("status")

    for i, (p, cfg) in enumerate(usable, 1):
        st = status_map.get((cfg.namespace, cfg.agent_id))
        st_txt = {"online": "● online", "offline": "○ offline",
                  "dead": "× dead"}.get(st, "－ 未知")
        print(f"  [{i}] {cfg.agent_id:<16} {st_txt:<10} {cfg.namespace:<16} ({p.name})")
    if not usable:
        print("  （还没有任何有效身份）")
    print("  [0] ✚ 注册新身份")

    for _ in range(3):
        try:
            raw = input(f"选择 [1-{max(len(usable), 1)}] / 0=注册 / 回车=注册: ").strip()
        except EOFError:
            print("\n✗ 未选择。", file=sys.stderr)
            raise SystemExit(2)
        if raw == "" or raw == "0":
            return register()
        if raw.isdigit() and 1 <= int(raw) <= len(usable):
            return usable[int(raw) - 1][0]
        print("  输入无效。")
    print("✗ 连续 3 次无效输入，放弃。", file=sys.stderr)
    raise SystemExit(2)


def resolve(config_arg: str | None) -> str:
    """把可能为空的 -c 参数解析成确定的绝对配置路径；失败退出码 2。

    显式值：路径/`.toml`/本地存在 → 路径；裸短名或 `<id>@<ns>` → 全局身份库解析。
    缺省：中心身份库枚举；TTY 弹菜单，非 TTY 仅唯一候选自动采用。
    """
    if config_arg:
        cand = Path(config_arg).expanduser()
        if config_arg.endswith(".toml") or cand.exists():
            return str(cand.resolve())
        if "@" in config_arg:
            return resolve_shortname(config_arg)
        if "\\" in config_arg or "/" in config_arg:
            return str(cand.resolve())
        return resolve_shortname(config_arg)

    entries = discover()
    usable = [(p, cfg) for p, cfg, _ in entries if cfg is not None]
    if not sys.stdin.isatty():
        if len(usable) == 1:
            p, cfg = usable[0]
            print(f"（未指定 -c，自动使用 {p} —— {cfg.agent_id}）", file=sys.stderr)
            return str(p)
        print("✗ 未指定 -c，且当前不是交互环境（stdin 非 TTY）：", file=sys.stderr)
        if not usable:
            print("  （中心身份库下没有可用配置）", file=sys.stderr)
            for p, _, err in entries:
                print(f"  [x] {p.name}  （无效：{err}）", file=sys.stderr)
            print("  开始：python agentc.py register --id <id> --namespace <项目> "
                  "--worktree <副本>", file=sys.stderr)
        else:
            for p, cfg in usable:
                print(f"  {p}  （{cfg.agent_id}）", file=sys.stderr)
        print("  自动化环境请显式指定：python agentc.py -c <id>@<ns> <子命令>",
              file=sys.stderr)
        raise SystemExit(2)
    return str(_menu_and_pick(entries))


def _machine_id_soft() -> str | None:
    """读本机 machine id；common 侧尚未提供该函数时返回 None（不崩）。

    C-1 接口冻结（2026-11-03）：`common.machine_id() -> str`，惰性读写
    `~/.mqtt-agent/machine-id`，返回 8 字符小写 hex。**真源在 common，本模块
    只消费**（生成/落盘归 exp 线，勿在此实现——双实现会分叉）。
    """
    try:
        from common_config import machine_id
    except ImportError:
        return None
    try:
        return str(machine_id())
    except Exception:      # noqa: BLE001  机器属性读取失败绝不能挡住注册/加载
        return None


def _read_machine_snapshot(path: Path) -> str | None:
    """读身份 toml 里的 machine 快照字段（缺字段/不可解析 ⇒ None，旧 toml 常态）。"""
    import tomllib
    try:
        with open(path, "rb") as fh:
            raw = tomllib.load(fh)
    except (OSError, ValueError):
        return None
    val = (raw.get("agent") or {}).get("machine")
    return str(val).strip() or None if val is not None else None


def _rewrite_machine_snapshot(path: Path, machine: str) -> bool:
    """把 machine 快照写回身份 toml（惰性回写/迁移共用）。

    只动 `[agent]` 段里的 `machine = "..."` 一行：有则替换、无则追加在
    `worktree` 行之后（保持模板可读性）。**其余行原样保留**——用户可能手工
    加了注释或字段，重写整个文件会把它们抹掉。

    返回 True=已写入，False=无需改动/失败。
    """
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return False
    new_line = f"machine = {_toml_str(machine)}"
    lines = text.splitlines()
    out: list[str] = []
    replaced = False
    in_agent = False
    insert_at: int | None = None
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            in_agent = stripped == "[agent]"
            out.append(line)
            continue
        if in_agent and stripped.startswith("machine") and "=" in stripped:
            out.append(new_line)
            replaced = True
            continue
        out.append(line)
        if in_agent and stripped.startswith("worktree") and "=" in stripped:
            insert_at = len(out)          # worktree 之后插（模板里的自然位置）
    if replaced:
        new_text = "\n".join(out) + "\n"
    elif insert_at is not None:
        out.insert(insert_at, new_line)
        new_text = "\n".join(out) + "\n"
    else:
        return False                      # 没有 [agent] 段：不是身份文件，不碰
    if new_text == text:
        return False
    import os
    import tempfile
    tmp = None
    try:
        fd, tmp = tempfile.mkstemp(prefix=".machine-snap-", dir=str(path.parent))
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(new_text)
        os.replace(tmp, path)
        tmp = None
    except OSError:
        return False
    finally:
        if tmp and os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass
    return True


def reconcile_machine_snapshot(path: Path, *, quiet: bool = False) -> str | None:
    """C-1 不一致防线 + 惰性迁移（配置加载路径的统一入口）。

    三种情形（spec §十 C-1 第 6/7 条）：

    | toml 快照 | 根文件 | 处置 |
    |-----------|--------|------|
    | 有，且 == 根文件 | — | 无动作 |
    | 有，≠ 根文件 | 有 | **以根文件为准** + 告警 + 惰性回写快照 |
    | 无（旧 toml） | 有 | 惰性迁移：补写快照，不告警（正常升级） |

    返回：应生效的 machine（根文件值；拿不到则快照值；都没有则 None）。

    ⚠️ 本函数只读根文件、只写**身份 toml**——绝不写根文件（pull/agentd 启动
       零写放大，spec §十 C-1 第 3 条）。
    ⚠️ 任何失败都只告警不抛出：配置加载是业务入口，机器属性问题不该让席位起不来。
    """
    snapshot = _read_machine_snapshot(path)
    truth = _machine_id_soft()
    if truth is None:
        return snapshot                   # 拿不到真源：维持现状，不做判断
    if snapshot is None:
        # 旧 toml 首次加载 ⇒ 惰性迁移（正常升级路径，不告警）
        if _rewrite_machine_snapshot(path, truth) and not quiet:
            print(f"（已为旧配置补写 machine 快照：{path.name} → {truth}）",
                  file=sys.stderr)
        return truth
    if snapshot != truth:
        if not quiet:
            print(f"⚠ machine id 不一致：{path.name} 快照 {snapshot} ≠ 本机 {truth}",
                  file=sys.stderr)
            print("  ⇒ 以本机根文件为准（身份配置可能被从别的机器拷来）；"
                  "已惰性回写快照", file=sys.stderr)
        _rewrite_machine_snapshot(path, truth)
        return truth
    return snapshot








def unregister(agent_id: str, *, purge: bool = False, yes: bool = False) -> int:
    """C4：下线一个身份（二批工单 §4.2 两档设计）。

    默认档（可恢复）：只清 broker 上的 retained card/status。
        · 重新 register 同 id 即回来；本地配置与数据一律不动
        · 幂等：本来就没有 retained 也算成功

    --purge 档（不可逆，需再叠 --yes）：追加删除本地 toml。
        · **数据目录不删**（工单 §4.2 会签修正）：inbox 数据保留 7 天，
          重注册同 id 可接回；7 天后 janitor tier-2 自然出清
        · 为什么需要 --yes：这是唯一不可逆动作，且删的是身份入口
    """
    raw_id = str(agent_id or "")
    try:
        if "/" in raw_id:
            ns_part, id_part = raw_id.rsplit("/", 1)
            _validate_namespace(ns_part)
            _validate_agent_id(id_part)
        else:
            _validate_agent_id(raw_id)
    except ValueError as exc:
        print(f"✗ 非法身份标识 {raw_id!r}：{exc}", file=sys.stderr)
        return 2
    # 批11 R-4：支持 <ns>/<id> 前缀定位（rsplit 切分、只看中心库 raw 对 raw、不命中回落 find_identity；仅 unregister 层）。
    disp_id = raw_id
    if "/" in raw_id:
        ns_part, id_part = raw_id.rsplit("/", 1)
        if ns_part and id_part:
            pref: list[tuple[Path, Config | None]] = []
            for p, _slug, who in iter_identities():
                if who != id_part:
                    continue
                try:
                    cand = load_config(str(p), mkdir=False,
                                       resolve_broker=False)
                except (ValueError, OSError):
                    continue          # 解析失败的身份不参与前缀精确匹配
                if cand.namespace == ns_part:
                    pref.append((p, cand))
            if pref:
                matches = pref
                disp_id = id_part
            else:
                matches = find_identity(raw_id)   # 不命中 ⇒ 整体回落现行为
        else:
            matches = find_identity(raw_id)
    else:
        matches = find_identity(raw_id)
    if len(matches) > 1:
        print(f"✗ id {raw_id!r} 在多个项目下都存在，无法确定清哪一个：", file=sys.stderr)
        for p, c in matches:
            where = c.namespace if c else "（配置无法解析）"
            print(f"    {p}  项目 {where}", file=sys.stderr)
        print("  ⇒ 先手工删掉不要的那份配置", file=sys.stderr)
        return 2
    if not matches:
        print("✗ 无法确定该 id 的 namespace（本地无配置）——先 register 再 unregister；"
              "跨 bundle 的孤儿 retained 需在注册它的那个 bundle 里执行",
              file=sys.stderr)
        return 2
    path = matches[0][0]
    if purge and not yes:
        print(f"✗ --purge 会删除本地身份配置 {path}（不可逆）——确认请再加 --yes",
              file=sys.stderr)
        print("  提示：只想让它从总线上消失（可恢复）就不要 --purge，"
              "默认档只清 retained。", file=sys.stderr)
        return 2
    if purge and not path.exists():
        print(f"✗ 本地没有 {path}（要清远端残留用默认档：不加 --purge）",
              file=sys.stderr)
        return 2
    if not purge and not path.exists():
        print(f"⚠ 本地没有 {path}——仍将尝试清该 id 在总线的 retained 记录",
              file=sys.stderr)

    # 清 retained 需要完整连接配置：优先本地配置（含 URL/TLS/账密），无则部署模板
    ns = None
    local_cfg = None            # 保留完整 Config（含 home）——数据目录提示要用它
    if path.exists():
        try:
            local_cfg = load_config(path, mkdir=False)
            ns = local_cfg.namespace
        except (ValueError, OSError) as exc:
            print(f"⚠ 本地配置无法解析（{exc}）——回退到部署模板的 broker 地址",
                  file=sys.stderr)
    if not ns:
        print("✗ 无法确定该 id 的 namespace（本地无配置）——先 register 再 unregister；"
              "跨 bundle 的孤儿 retained 需在注册它的那个 bundle 里执行",
              file=sys.stderr)
        return 2
    base_host, base_port = _example_broker()
    probe_cfg = local_cfg or Config(host=base_host, port=base_port, namespace=ns)
    display = redact_broker_display(probe_cfg)

    cleared = None
    if _broker_reachable(probe_cfg, timeout=3.0):
        # 批11 R-4：前缀命中时清的是真实 id（id_part），不是 `ns/id` 整串
        cleared = _clear_retained(probe_cfg, disp_id)

    if cleared is None:
        if not purge:
            print(f"✗ 清 retained 失败：broker {display} 不可达", file=sys.stderr)
            print("  ⇒ 身份在总线上仍会显示到 TTL 过期；稍后重跑本命令即可",
                  file=sys.stderr)
            return 3
        print(f"⚠ 清 retained 失败或 broker {display} 不可达"
              f"（总线记录将在 TTL 到期后自动出清）", file=sys.stderr)
    else:
        print(f"✓ 已清总线记录：{ns}/{disp_id}（card + status）")

    if not purge:
        print("  本地配置保留 —— 重新 register 同 id 即可恢复上线")
        return 0

    path.unlink()
    print(f"✓ 已删除本地配置 {path}")
    if local_cfg is not None:
        data = local_cfg.data_dir          # 复用已解析的 Config：home 才是真实数据根
    else:
        data = None
    if data is None:
        print("  （本地配置无法解析，无法确定数据目录；数据本身未被本命令改动）")
    elif data.exists():
        print(f"  数据目录保留：{data}")
        print("  （inbox 数据保留 7 天，重注册同 id 可接回；之后由 janitor 自然出清）")
    else:
        print(f"  （该身份从未上线，无数据目录：{data}）")
    return 0


def _clear_retained(cfg, agent_id: str) -> int | None:
    """空 payload 发布清掉 card/status 两个 retained 主题。返回清掉的条数，失败 None。"""
    from common_proto import card_topic, status_topic
    try:
        c = _connect(cfg)
    except SystemExit:          # _connect 连不上会 raise SystemExit(3)
        return None
    except Exception:
        return None
    try:
        if not _wait_connected(c):
            return None
        n = 0
        for topic in (card_topic(cfg, agent_id), status_topic(cfg, agent_id)):
            info = c.publish(topic, payload=b"", qos=1, retain=True)
            info.wait_for_publish(timeout=5)
            n += 1
        return n
    except Exception:
        return None
    finally:
        try:
            c.loop_stop()
            c.disconnect()
        except Exception:
            pass


def move_identity(agent_id: str, new_wt: str) -> int:
    """C4：同 id 换 worktree 坐标（重写 toml 字段；跨 namespace 不支持）。"""
    from common_config import validate_token
    matches = find_identity(agent_id)
    if len(matches) > 1:
        print(f"✗ id {agent_id!r} 在多个项目下都存在，无法确定改哪一个：", file=sys.stderr)
        for p, c in matches:
            print(f"    {p}  项目 {c.namespace if c else '（无法解析）'}", file=sys.stderr)
        return 2
    if not matches:
        print(f"✗ 找不到 id {agent_id!r} 的身份配置（中心身份库无此 id）",
              file=sys.stderr)
        return 2
    path = matches[0][0]
    try:
        wt_v = validate_token(new_wt, "工作区名")
    except ValueError as exc:
        print(f"✗ {exc}", file=sys.stderr)
        return 2
    try:
        cfg = load_config(path, mkdir=False, resolve_broker=False)
    except (ValueError, OSError) as exc:
        print(f"✗ 配置无法解析（{exc}）", file=sys.stderr)
        return 2
    if cfg.worktree == wt_v:
        print(f"（工作区已是 {wt_v}，无改动）")
        return 0

    text = path.read_text(encoding="utf-8")
    import re
    new_text, n = re.subn(r'(?m)^(\s*worktree\s*=\s*)"[^"]*"',
                          lambda m: f'{m.group(1)}"{wt_v}"', text)
    if n == 0:
        print("✗ 配置里找不到 worktree 字段（请手工检查）", file=sys.stderr)
        return 2
    path.write_text(new_text, encoding="utf-8")
    print(f"✓ 已更新 {path.name}：worktree {cfg.worktree} → {wt_v}")
    print("  注意：新坐标的 card 要等该身份下次启动收信进程时才发布；"
          "旧的 card 仍是旧坐标，直到被覆盖或 TTL 过期。")
    print("  跨 namespace 搬迁不支持——namespace 是房间，换房间请换 id 重新注册。")
    return 0


def load_config_reconciled(path: str, *, mkdir: bool = True,
                           resolve_broker: bool = True):
    """加载配置并顺带做 C-1 machine 快照对账（agentc/agentd 的业务入口）。

    这是 confsel 对「配置加载路径」的唯一包装：真加载仍归 common.load_config，
    本函数只在**加载成功后**追加一次快照对账（不一致 ⇒ 告警 + 惰性回写；
    旧 toml ⇒ 静默补写）。零失败传播——机器属性问题不该让席位起不来。
    `resolve_broker=False` 透传给 load_config：纯本地视图（peers --local）
    在 profile 缺失时仍可读身份。
    """
    from common_config import load_config
    cfg = load_config(path, mkdir=mkdir, resolve_broker=resolve_broker)
    try:
        reconcile_machine_snapshot(Path(path))
    except Exception:      # noqa: BLE001  对账失败绝不影响加载结果
        pass
    return cfg
