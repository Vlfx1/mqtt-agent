"""confsel 配置面：broker 模板/扫描/菜单/短名解析。"""
from __future__ import annotations

import sys
from pathlib import Path

from common_config import (
    Config,
    identities_root,
    iter_identities,
    legacy_slugify_for_path,
    load_config,
    slugify_for_path,
)
from bus_ops import _scan_spaces
from mqtt_conn import probe_broker, redact_broker_display



def _example_broker() -> tuple[str, int]:
    """从 config.example.toml（脚本根目录）读 broker 地址。

    它是显式 flag 之外**唯一**的地址来源 —— 模板缺失、损坏或缺 host/port
    字段 → 直接报错退出，不回落任何代码默认（默默猜 1883 正是指南里的
    头号坑：报错现场远离配置现场）。
    ⚠️ 范围：仅 register 链。agent 配置文件自身的字段默认（load_config 层）
    不受此影响 —— 那有指南文档背书（host 默认 127.0.0.1 对本机 agent 成立）。
    """
    import tomllib
    example = Path(__file__).resolve().parent / "config.example.toml"
    try:
        with open(example, "rb") as fh:
            raw = tomllib.load(fh)
    except OSError as exc:
        print(f"✗ 打不开 {example}：{exc}", file=sys.stderr)
        print("  它是 broker 地址在显式 flag 之外的唯一来源："
              "从仓库恢复该模板，或显式传 --host/--port。", file=sys.stderr)
        raise SystemExit(2)
    b = raw.get("broker", {})
    missing = [k for k in ("host", "port") if k not in b]
    if missing:
        print(f"✗ config.example.toml 的 [broker] 段缺 {'/'.join(missing)}。",
              file=sys.stderr)
        print("  它是 broker 地址在显式 flag 之外的唯一来源："
              "补全模板，或显式传 --host/--port。", file=sys.stderr)
        raise SystemExit(2)
    return str(b["host"]), int(b["port"])


def _broker_reachable(cfg, timeout: float = 3.0) -> bool:
    """统一连接工厂探活（tcp/ws/wss + 账密/TLS）；失败即 False（离线注册合法）。"""
    try:
        return probe_broker(cfg, timeout=timeout).ok
    except Exception:  # noqa: BLE001 探活失败=不可达，不阻断离线注册
        return False


def _scan_raw(cfg) -> tuple[dict, dict]:
    """原始扫描：返回 (cards, statuses)，键 (ns, id)。失败返回空对（离线合法）。"""
    try:
        return _scan_spaces(cfg, 1.5)
    except (Exception, SystemExit):
        return {}, {}


def check_bus_uniqueness(cards: dict, ns: str, agent_id: str,
                         cfg) -> str | None:
    """C3：把身份唯一性从「目录级」补到「总线级」（二批工单 §六 C3）。

    返回 None = 放行；返回错误文本 = 应拒绝（调用方打印后 exit 2）。

    规则（首批 spec §九-1 已裁）：
      · 同 namespace 同 id 且 card 在 → **拒绝**，报错带对方 card 坐标
      · 跨 namespace 同 id           → 警告不阻断（同 id 不同房间是合法用法）
      · broker 不可达                → 跳过检查 + 一行 stderr 提示（保住离线注册）
    """
    if not cards:
        # 扫不到任何 card：可能是空 broker，也可能是连不上。后者要明说，
        # 否则用户以为「检查过了没问题」。
        if not _broker_reachable(cfg):
            print(f"⚠ broker {redact_broker_display(cfg)} 不可达 —— 跳过总线唯一性检查"
                  "（离线注册；上线后若撞名需自行处理）", file=sys.stderr)
        return None
    for (pns, who), card in cards.items():
        if who != agent_id:
            continue
        if pns == ns:
            coord = f"{pns}/{who}"
            return (f"该 id 在项目 {ns} 已有活跃名片：{coord}\n"
                    "  ⇒ 跨 bundle 重复注册同一身份。要么换 id，要么用该 bundle 的配置；\n"
                    "  ⇒ 若确认对方已死（card 是残留），等其 24h TTL 过期或清 retained 后重试。")
        print(f"⚠ 跨项目同 id：{pns}/{who} 已存在——同 id 不同房间是合法用法，继续注册",
              file=sys.stderr)
    return None




def resolve_shortname(name: str) -> str:
    """v0.3.6 T3：`-c <短名>` 从全局身份库解析成绝对路径（机械化 M1）。

    命中判据是**解析后的 agent_id**（exp P3-2 / 槽⑤ P1-1：不是文件 stem——
    手工改名/拷贝 toml 是真实运维动作，stem 命中会静默指错身份）。
    invalid 文件无法解析 id ⇒ 不参与命中；仅当**文件名 stem 恰等于短名**时
    进未命中信息（看得见才处置得了）。

    三分支（失败即退出码 2，沿「前提不成立即拒绝」判据）：
      · 唯一命中 ⇒ 确定性解析，stderr 一行自证回显（对抗点 A 裁定：维持不加
        确认门——提示是噪声；回显是「完成态以命令回执为准」同族的自证线）；
      · 多命中 ⇒ 全列候选（含各自 namespace），**绝不静默取第一个**；
      · 未命中 ⇒ 列可用 id（解析后的，非文件名），提示指 `peers --local`
        （exp P2-7：不指 list——list 本批已并入；文案指纹「未命中」区别于
        「toml 路径坏」族，spec §六）。
    """
    matches: list[tuple[Path, Config, str]] = []          # 有效且 id 命中
    invalid_same_stem: list[tuple[Path, str]] = []        # (path, err) 仅 stem 相等
    all_ids: set[str] = set()
    # 批23 R-1（P-1/P-2）：`<id>@<ns>` 形态分流——单 `@` 切分，命中判据是
    # (cfg.agent_id, cfg.namespace) 精确区分大小写匹配（真源同为 iter_identities）。
    if "@" in name:
        return _resolve_id_at_ns(name, invalid_same_stem)
    for p, _ns_slug, stem in iter_identities():
        try:
            cfg = load_config(str(p), mkdir=False, resolve_broker=False)
        except Exception as exc:  # noqa: BLE001  invalid 不命中，但要让人看见
            if stem == name:
                invalid_same_stem.append((p, str(exc)))
            continue
        all_ids.add(cfg.agent_id)
        if cfg.agent_id == name:
            matches.append((p, cfg, ""))

    if len(matches) > 1:
        print(f"✗ 短名 {name!r} 命中 {len(matches)} 个身份（跨 namespace 同名），"
              "无法确定取哪一个——绝不静默取第一个：", file=sys.stderr)
        for p, cfg, _ in matches:
            print(f"    {p}  （{cfg.namespace}）", file=sys.stderr)
        # 批23 R-1：多命中指引升级——推荐 id@ns（仍兼容全路径）
        sample = f"{matches[0][1].agent_id}@{matches[0][1].namespace}"
        print(f"  ⇒ 请改用 `-c <id>@<ns>`（如 `-c {sample}`）或全路径 "
              "-c <ns>/<id>.toml（peers --local 可看全落点）", file=sys.stderr)
        raise SystemExit(2)
    if len(matches) == 1:
        p, cfg, _ = matches[0]
        print(f"（-c {name} → {cfg.namespace}/{cfg.agent_id} {p}）", file=sys.stderr)
        return str(p)
    print(f"✗ 短名 {name!r} 未命中任何身份（全局身份库无此 id）：", file=sys.stderr)
    if all_ids:
        shown = "、".join(sorted(all_ids)[:20]) + ("…" if len(all_ids) > 20 else "")
        print(f"  可用 id：{shown}", file=sys.stderr)
    else:
        print("  （身份库为空）", file=sys.stderr)
    if invalid_same_stem:  # 只有 invalid 文件同名：不静默吞掉，列出来给人修
        print("  ⚠ 同名但配置不可读的落点：", file=sys.stderr)
        for p, err in invalid_same_stem:
            print(f"    {p}  （无效：{err}）", file=sys.stderr)
    print("  ⇒ 用 `peers --local` 看全库身份，或 register 新建", file=sys.stderr)
    raise SystemExit(2)


def _resolve_id_at_ns(spec: str, invalid_same_stem: list[tuple[Path, str]]) -> str:
    """批23 R-1（P-2）：`<id>@<ns>` 短名解析。

    · 单 `@` 切分；空段 / 多 `@` / 含 `\\` / id 段含 `/` / ns 含 `.`、`..` 段
      ⇒ 语法非法 rc2（不静默兜底）；
    · 命中真源 = `iter_identities()` 解析后的 `(cfg.agent_id, cfg.namespace)`
      **精确区分大小写**匹配（不把用户输入拼进文件路径，防目录穿越）；
    · ns 存在性双源：任一可解析 `cfg.namespace == ns`，或主库目录
      `identities_root()/slugify_for_path(ns)` 存在（全坏 toml 目录不漏判；
      批24 R-4a：目录源须枚举真实项**精确比对大小写**——NTFS 大小写不敏感，
      `is_dir()` 会把 `MQTT-AGENT` 误判为存在）；
    · 零命中分级报错：ns 不存在（列现有 ns）/ ns 存在但无此 id（列该 ns 已有 id），
      均不诱导 register（区别于裸短名未命中族）。
    """
    parts = spec.split("@")
    aid = ns = ""
    bad = ""
    if len(parts) != 2:
        bad = f"出现 {len(parts) - 1} 个 @（应恰 1 个）"
    else:
        aid, ns = parts
        if not aid or not ns:
            bad = "id 段或 ns 段为空"
        elif "\\" in aid or "\\" in ns:
            bad = "含路径分隔符 \\"
        elif "/" in aid:
            bad = "id 段含 /（id 不允许路径分隔符）"
        elif any(seg in (".", "..") for seg in ns.split("/")):
            bad = "ns 段含 '.' 或 '..'（路径穿越形态）"
        elif aid.strip() != aid or ns.strip() != ns:
            bad = "含首尾空白"
    if bad:
        print(f"✗ 短名语法非法 {spec!r}：{bad}——形式应为 <id>@<ns>"
              "（单 @ 切分；id 为 agent_id，ns 可含 / 多段）", file=sys.stderr)
        raise SystemExit(2)

    matches: list[tuple[Path, Config]] = []
    all_ns: set[str] = set()
    ids_in_ns: set[str] = set()
    for p, _ns_slug, stem in iter_identities():
        try:
            cfg = load_config(str(p), mkdir=False, resolve_broker=False)
        except Exception as exc:  # noqa: BLE001  invalid 不命中，但要让人看见
            if stem == aid:
                invalid_same_stem.append((p, str(exc)))
            continue
        all_ns.add(cfg.namespace)
        if cfg.namespace == ns:
            ids_in_ns.add(cfg.agent_id)
        if cfg.agent_id == aid and cfg.namespace == ns:
            matches.append((p, cfg))

    ns_exists = ns in all_ns
    if not ns_exists:
        # 批24 T3（R-4a/L-36）：不能再用 `is_dir()` 判目录存在——NTFS 默认
        # 大小写不敏感，`(root/"MQTT-AGENT").is_dir()` 会命中真实的
        # `mqtt-agent`，把「ns 不存在」误归入「ns 存在但无此 id」。改为枚举
        # 真实目录项做**精确大小写**比对。
        # 只扫一层：`slugify_for_path()` 已把嵌套 ns（如 `a2a/v1`）压成单段
        # `a2a_v1`，身份库不存在多级目录。目录根缺失/权限异常一律按
        # 「不存在」安全降级（目录源只是双源之一，失败不致命）。
        try:
            slugs = {slugify_for_path(ns), legacy_slugify_for_path(ns)}
            ns_exists = any(
                entry.is_dir() and entry.name in slugs
                for entry in identities_root().iterdir()
            )
        except Exception:  # noqa: BLE001  目录源只是双源之一，失败不致命
            pass

    if len(matches) == 1:
        p, cfg = matches[0]
        print(f"（-c {spec} → {cfg.namespace}/{cfg.agent_id} {p}）", file=sys.stderr)
        return str(p)
    if len(matches) > 1:
        print(f"✗ 短名 {spec!r} 在同一命名空间命中 {len(matches)} 个副本"
              "（配置重复）——绝不静默取第一个：", file=sys.stderr)
        for p, cfg in matches:
            print(f"    {p}  （{cfg.namespace}/{cfg.agent_id}）", file=sys.stderr)
        print("  ⇒ 请删除/改名重复副本，或用全路径 -c <ns>/<id>.toml 精确指定",
              file=sys.stderr)
        raise SystemExit(2)
    if not ns_exists:
        print(f"✗ 命名空间 {ns!r} 不存在（短名 {spec!r} 的 ns 段无匹配）：",
              file=sys.stderr)
        if all_ns:
            shown = "、".join(sorted(all_ns)[:20]) + ("…" if len(all_ns) > 20 else "")
            print(f"  现有命名空间：{shown}", file=sys.stderr)
        else:
            print("  （身份库为空）", file=sys.stderr)
    else:
        print(f"✗ 命名空间 {ns!r} 下没有身份 {aid!r}：", file=sys.stderr)
        if ids_in_ns:
            shown = ("、".join(sorted(ids_in_ns)[:20])
                     + ("…" if len(ids_in_ns) > 20 else ""))
            print(f"  该命名空间已有 id：{shown}", file=sys.stderr)
        else:
            print("  （该命名空间下没有可解析的身份配置）", file=sys.stderr)
        print("  ⇒ 核对 id 拼写（区分大小写）与所属命名空间（peers --local 可看全量）",
              file=sys.stderr)
    if invalid_same_stem:  # 同名但配置不可读：列出给人修（不静默吞）
        print("  ⚠ 同名但配置不可读的落点：", file=sys.stderr)
        for p, err in invalid_same_stem:
            print(f"    {p}  （无效：{err}）", file=sys.stderr)
    raise SystemExit(2)
