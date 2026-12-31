"""confsel 注册面（批35 T2 从 confsel_identity.py 拆出，纯结构零行为变更）。

职责：交互式注册向导、单发 `register_oneshot`、身份文件生成与 machine 快照写入、
链接工作树缺 `.agents` 的提示。`confsel_identity` 顶部显式再导出
`register` / `register_oneshot` / `_warn_missing_agents_bundle` / `_toml_str`，
保持 `confsel.py` facade 与测试 monkeypatch 面不变。

零环：本模块不 import confsel_identity；`_machine_id_soft` 在调用点惰性导入。
"""
from __future__ import annotations

import difflib
import json
import sys
from pathlib import Path

import env_store
from bus_ops import print_project_roster
from common_config import (
    Config,
    _validate_agent_id,
    _validate_namespace,
    load_config,
    slugify_for_path,
)
from confsel_config import (_broker_reachable, _example_broker, _scan_raw,
                            check_bus_uniqueness)

def _ask_line(prompt: str) -> str:
    try:
        return input(prompt).strip()
    except EOFError:
        print("\n✗ 输入中断，放弃注册。", file=sys.stderr)
        raise SystemExit(2)


def _ask_id(d: Path, known_ids: list[str]) -> str:
    """必填、合法、不与 agents/ 里现有文件撞名；与现存主体名相似时警告（不阻断）。"""
    for _ in range(3):
        raw = _ask_line("[agent].id（必填：小写字母/数字/`-._`，≤64 字符）: ")
        if not raw:
            print("  id 不能为空。")
            continue
        try:
            _validate_agent_id(raw)
        except ValueError as exc:
            print(f"  {exc}")
            continue
        path = d / f"{raw}.toml"
        if path.exists():
            print(f"  {path.name} 已存在（要直接用它就从上面菜单选）；换一个 id。")
            continue
        close = difflib.get_close_matches(raw, known_ids, n=2, cutoff=0.75)
        if close:
            print(f"  ⚠ 与现有主体名相似（{', '.join(close)}）—— id 即地址，拼错 = 静默丢信，请确认拼写")
        return raw
    print("✗ 连续 3 次无效输入，放弃。", file=sys.stderr)
    raise SystemExit(2)


def _ask_int(prompt: str, default: int) -> int:
    for _ in range(3):
        raw = _ask_line(prompt)
        if raw == "":
            return default
        try:
            v = int(raw)
            if 0 < v < 65536:
                return v
        except ValueError:
            pass
        print("  请输入 1-65535 的整数。")
    print("✗ 连续 3 次无效输入，放弃。", file=sys.stderr)
    raise SystemExit(2)


def _slug_workspace() -> str:
    """workspace 根目录名的 slug —— 仅作交互向导里「创建新项目」的预填建议。

    ⚠️ 两条已知误导路径：cwd 是容器（如 DevRepo 装着多个项目）时 slug 出的
    是容器名；中文/特殊名会塌缩成 workspace。所以单发注册（AI 路径）不提供
    建议名 —— AI 的项目名应取自任务语境。
    """
    import re
    slug = re.sub(r"[^a-z0-9_-]+", "-", Path.cwd().name.lower()).strip("-")
    return slug or "workspace"


def _toml_str(s: str) -> str:
    """TOML basic string 与 JSON 字符串转义兼容（常用范围内），直接复用。"""
    return json.dumps(s, ensure_ascii=False)

def _write_identity(d: Path, host: str, port: int, ns: str, wt: str,
                    agent_id: str, name: str, desc: str, caps: list[str],
                    ttl_expires_at: str | None = None,
                    broker_lines: list[str] | None = None) -> Path:
    """按模板生成配置并校验。人类向导与单发注册共用一份写盘逻辑。"""
    from common_config import _validate_capabilities, validate_token
    caps = _validate_capabilities(caps)      # 机读字段写盘前强校验（双路径共用闸口）
    wt = validate_token(wt, "工作区名")
    lines = [
        "# 由 confsel 注册流程生成；可随时手工编辑",
        "",
        "[broker]",
    ]
    lines += broker_lines if broker_lines is not None else [
        f"host = {_toml_str(host)}", f"port = {port}"]
    lines += [f"namespace = {_toml_str(ns)}", "",
              "[agent]",
        f"id = {_toml_str(agent_id)}",
        f"name = {_toml_str(name)}",
        f"worktree = {_toml_str(wt)}",
        'mode = "pull"',
    ]
    # C-1：machine 快照仅核对用；真源是 ~/.mqtt-agent/machine-id，跨机以根文件为准并惰性回写；拿不到则省略（旧 toml 读端容缺）。
    from confsel_identity import _machine_id_soft  # 惰性：避免模块级环
    machine = _machine_id_soft()
    if machine:
        lines.append(f"machine = {_toml_str(machine)}")
    if desc:
        lines.append(f"description = {_toml_str(desc)}")
    if ttl_expires_at:
        lines.append(f"ttl_expires_at = {_toml_str(ttl_expires_at)}")
    lines.append(f"capabilities = {json.dumps(caps, ensure_ascii=False)}")

    path = d / f"{agent_id}.toml"
    d.mkdir(parents=True, exist_ok=True)   # 中心库的 <ns>/ 可能尚不存在（首次注册）
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    load_config(str(path), mkdir=False)     # 生成后用正式通道校验一遍（双保险）
    return path

def _identity_target_dir(ns: str) -> Path:
    """注册落点：中心库的 `<identities>/<ns_slug>/`（C8 核心变更）。

    C8 前落点随 bundle 走（换 bundle = 换身份库）；现为全局唯一中心库。
    """
    from common_config import identities_root
    return identities_root() / slugify_for_path(ns)

def register() -> Path:
    """交互式注册一个新身份：写 agents/<id>.toml，返回其路径。仅 TTY 调用。

    项目（space）步骤：namespace 必填、无默认、不「跟随同伴」——同目录多
    space 共存时「同伴」没有定义；程序只陈列事实（broker 可达时列现存项目）。
    """
    print("── 注册新身份 ──")

    # broker 基础设施：env 默认 profile 优先；否则继承 config.example.toml（旧行为）。
    try:
        sel = env_store.registration_broker(fallback=_example_broker)
    except ValueError as exc:
        print(f"✗ {exc}", file=sys.stderr)
        raise SystemExit(2) from None
    host, port = sel["host"], sel["port"]
    broker_lines = sel["lines"]
    if sel["profile"]:
        print(f"（broker 继承统一环境区默认 profile：{sel['profile']}）")
    else:
        print(f"（broker 地址继承自 config.example.toml：{host}:{port}）")
        host = _ask_line(f"  [broker] host（回车={host}）: ") or host
        port = _ask_int(f"  [broker] port（回车={port}）: ", port)
        broker_lines = None
        sel = {"scan_cfg": Config(host=host, port=port)}

    # ── 项目（space）步骤：先定房间，再定坐标，最后定 id ──
    cards, statuses = _scan_raw(sel["scan_cfg"])
    agg: dict = {}
    for (pns, who) in cards:
        e = agg.setdefault(pns, {"total": 0, "online": 0})
        e["total"] += 1
        if (statuses.get((pns, who)) or {}).get("status") == "online":
            e["online"] += 1
    plist = sorted(agg)
    if plist:
        print("  broker 上现存项目：")
        for i, pns in enumerate(plist, 1):
            info = agg[pns]
            print(f"    [{i}] {pns}（{info['total']} 个主体，{info['online']} 在线）")
    prefill = _slug_workspace()
    raw = _ask_line(f"  项目名（回车=创建新项目 {prefill} / 编号=加入现存 / 或输入新名）: ")
    if raw == "":
        ns = prefill
        print(f"  → 创建新项目 {ns}")
    elif raw.isdigit() and 1 <= int(raw) <= len(plist):
        ns = plist[int(raw) - 1]
        print(f"  → 加入现存项目 {ns}")
    else:
        ns = raw
    try:
        ns = _validate_namespace(ns.rstrip("/"))
    except ValueError as exc:
        print(f"✗ {exc}", file=sys.stderr)
        raise SystemExit(2)
    if "/" in ns:
        print("  ⚠ 多级项目名可用，但推荐单段（更利于全景扫描与房间管理）")

    # ── 工作区步骤：跨机协同的坐标（必填；惯例与分支同名）──
    wt_prefill = _slug_workspace()
    wt_raw = _ask_line(f"  工作区 worktree（回车={wt_prefill}；惯例：分支 slug / 主检出 master）: ")
    wt = wt_raw or wt_prefill
    try:
        from common_config import validate_token
        wt = validate_token(wt, "工作区名")
    except ValueError as exc:
        print(f"✗ {exc}", file=sys.stderr)
        raise SystemExit(2)
    clashes = sorted(who for (pns, who), card in cards.items()
                     if pns == ns and card.get("worktree") and card.get("worktree") == wt)
    if clashes:
        print(f"  ⚠ 工作区撞名：{', '.join(clashes)} 也声明了 {wt}（项目 {ns}）——"
              "可能是同一棵树或平行副本（同机多席位场景下这可能是纯噪声），确认无冲突再继续")
    known_ids = [who for (pns, who) in cards if pns == ns]

    agent_id = _ask_id(_identity_target_dir(ns), known_ids)
    # 批60 PRE-14/V-1-3③：交互注册同样做总线级唯一性检查（与 register_oneshot 同源）
    clash_bus = check_bus_uniqueness(cards, ns, agent_id, sel["scan_cfg"])
    if clash_bus:
        print(f"✗ {clash_bus}", file=sys.stderr)
        raise SystemExit(2)
    name = _ask_line(f"  展示名 name（回车={agent_id}）: ") or agent_id
    desc = _ask_line("  一句话说明 description（可空）: ")
    from common_config import _validate_capabilities
    caps: list[str] = []
    for _ in range(3):
        caps_raw = _ask_line("  能力标签 capabilities（逗号分隔，可空；小写 kebab 如 code-review）: ")
        caps = ([c.strip() for c in caps_raw.replace("，", ",").split(",") if c.strip()]
                if caps_raw else [])
        try:
            caps = _validate_capabilities(caps)
            break
        except ValueError as exc:
            print(f"  {exc}")
    else:
        print("✗ 连续 3 次无效输入，放弃。", file=sys.stderr)
        raise SystemExit(2)

    path = _write_identity(_identity_target_dir(ns), host, port, ns, wt,
                           agent_id, name, desc, caps,
                           broker_lines=broker_lines)
    print(f"✓ 已写入 {path}（项目 {ns} · 工作区 {wt}）")
    return path

def register_oneshot(*, host: str | None = None, port: int | None = None,
                     url: str | None = None, profile: str | None = None,
                     ns: str | None = None, wt: str | None = None,
                     agent_id: str | None = None,
                     name: str | None = None, description: str | None = None,
                     capabilities: str | None = None,
                     ttl: float | None = None) -> Path:
    """环境区默认 profile 优先；旧 config.example.toml 仅无默认时兜底。

    `fallback()` 惰性调用（profile 模式不依赖模板存在）。
    """
    sel = env_store.registration_broker(host=host, port=port, url=url,
                                        profile=profile, fallback=_example_broker)
    h, p = sel["host"], sel["port"]
    broker_lines = sel["lines"]
    scan_cfg = sel["scan_cfg"]
    cards, statuses = _scan_raw(scan_cfg)   # 一次扫描，错误名单与相似警告共用

    problems: list[str] = []
    if not agent_id:
        problems.append("缺 --id")
    if not ns:
        problems.append("缺 --namespace（项目可见域，必填）")
    if not wt:
        problems.append("缺 --worktree（工作副本名，必填；惯例与分支同名，主检出 master）")
    if problems:
        print(f"✗ {'；'.join(problems)}。", file=sys.stderr)
        print_project_roster(cards, statuses, None)
        if not cards and not statuses and not _broker_reachable(scan_cfg):
            print(f"  ⚠ broker {h}:{p} 不可达（地址继承自 config.example.toml）——"
                  "本地测试 broker 用 --port 显式指定", file=sys.stderr)
        print("  加 --namespace <项目名>（加入现存或创建新项目）与 --id 重试",
              file=sys.stderr)
        raise SystemExit(2)

    ns_v: str
    try:
        ns_v = _validate_namespace(ns.rstrip("/"))
    except ValueError as exc:
        print(f"✗ namespace 非法：{exc}", file=sys.stderr)
        raise SystemExit(2)
    wt_v: str
    try:
        from common_config import validate_token
        wt_v = validate_token(wt, "工作区名")
    except ValueError as exc:
        print(f"✗ {exc}", file=sys.stderr)
        raise SystemExit(2)
    id_v: str
    try:
        id_v = _validate_agent_id(agent_id)
    except ValueError as exc:
        print(f"✗ id 非法：{exc}", file=sys.stderr)
        raise SystemExit(2)
    # 中心库同 ns 同 id = 同一路径 ⇒ 文件级天然拒绝（C8 后不再需要跨 bundle 排查）
    target = _identity_target_dir(ns_v) / f"{id_v}.toml"
    if target.exists():
        print(f"✗ 该身份已存在：{target}（要直接用它就 -c 指定；换一个 id）",
              file=sys.stderr)
        raise SystemExit(2)
    # C3：文件级唯一性之外再查总线级（覆盖「本地无文件但云端 card 活」的场景）
    clash = check_bus_uniqueness(cards, ns_v, id_v, scan_cfg)
    if clash:
        print(f"✗ {clash}", file=sys.stderr)
        raise SystemExit(2)
    clashes = sorted(who for (pns, who), card in cards.items()
                     if pns == ns_v and card.get("worktree") and card.get("worktree") == wt_v
                     and who != id_v)
    if clashes:
        print(f"⚠ 工作区撞名：{', '.join(clashes)} 也声明了 {wt_v}（项目 {ns_v}）——"
              "可能是同一棵树或平行副本（同机多席位场景下这可能是纯噪声），确认无冲突再继续",
              file=sys.stderr)
    known_ids = [who for (_, who) in cards if who != id_v]   # 排除自己（跨 bundle 同 id）
    close = difflib.get_close_matches(id_v, known_ids, n=2, cutoff=0.75)

    caps = ([c.strip() for c in (capabilities or "").replace("，", ",").split(",")
             if c.strip()])

    ttl_expires_at: str | None = None
    if ttl is not None:
        if ttl <= 0:
            print("✗ --ttl 必须大于 0（小时）", file=sys.stderr)
            raise SystemExit(2)
        from datetime import datetime, timezone, timedelta
        exp_dt = datetime.now(timezone.utc).astimezone() + timedelta(hours=ttl)
        ttl_expires_at = exp_dt.isoformat(timespec="seconds")

    try:
        path = _write_identity(_identity_target_dir(ns_v), h, p, ns_v, wt_v,
                               id_v, name or id_v, description or "", caps,
                               ttl_expires_at=ttl_expires_at,
                               broker_lines=broker_lines)
    except ValueError as exc:
        print(f"✗ {exc}", file=sys.stderr)
        raise SystemExit(2)
    print(f"✓ 已写入 {path}（项目 {ns_v}）")
    if ttl_expires_at:
        print(f"  （设置生存期 {ttl:g}h，将于 {ttl_expires_at} 到期由 janitor 自动出清）")
    print("  注意：card 尚未发布——名片随该身份的首次收信进程（pull/agentd）"
          "连接 broker 时才上线；\n"
          "        在此之前 peers 里看不到本 id，这是预期行为，不是注册失败。")
    if close:
        print(f"⚠ 与现有主体名相似（{', '.join(close)}）—— id 即地址，拼错 = 静默丢信",
              file=sys.stderr)
    _warn_missing_agents_bundle()
    return path

def _warn_missing_agents_bundle() -> None:
    """批20 T5（R-4 V-4-3）：无 .agents 的**链接工作树**启动期人话警告。

    最窄条件（spec §四 T5 硬口径，防噪声）——三条**同时**满足才提示：
      ① 是 git 工作树（`.git` 存在——文件或目录皆可，worktree 里是文件）
      ② 项目级 bundle 缺失（向上找不到 `.agents/skills/mqtt-agent`）
      ③ 是**链接工作树**（`.git` 是文件 = gitdir 指针，即 `git worktree add` 产物）

    为什么只报链接工作树：主检出缺 .agents 是「还没 seed」的常态（新克隆），
    噪音大；而 `git worktree add` 出来的树**结构性**不含 `.agents`（它不在版本
    控制里），新树一建就踩坑——批19 三席 100% 踩过（问卷共识#3、task 嵌套 cp
    自曝）。这种树是「一定缺、且当事人一定不知道」，提示价值最高。

    rc 恒不变（纯提示，不影响注册结果）；只在 register/bundle-check 调用
    （spec T5 落点）。bundle-check 侧复用本函数。
    """
    try:
        # ① 定位 git 入口：逐级向上找 .git
        here = Path.cwd().resolve()
        git_entry = None
        for cand in (here, *here.parents):
            p = cand / ".git"
            if p.exists():
                git_entry = p
                break
        if git_entry is None:
            return                      # 不是工作树（或不在仓库内）⇒ 不提示
        # ③ 链接工作树判据：.git 是**文件**（内含 `gitdir: <path>`）
        if not git_entry.is_file():
            return                      # 主检出（.git 是目录）⇒ 不提示
        # ② 项目级 bundle 缺失
        root = git_entry.parent
        if (root / ".agents" / "skills" / "mqtt-agent").is_dir():
            return                      # 已 seed ⇒ 不提示
        print("  ⚠ 本工作树缺 .agents/skills（git worktree 结构性不含它）：", file=sys.stderr)
        print("     skills 里的脚本/参考件在此树不可用，别处能跑的命令这里会失败。",
              file=sys.stderr)
        print(f"     修复：从主检出 seed ⇒ cp -r <主检出>/.agents/skills {root}/.agents/",
              file=sys.stderr)
        print("     （注意目标已存在时会嵌套成 .agents/.agents——先确认 .agents 目录是否存在）",
              file=sys.stderr)
    except (OSError, RuntimeError):
        return                          # 任何探测异常都不打扰注册主流程
