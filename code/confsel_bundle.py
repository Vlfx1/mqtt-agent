"""confsel 分发面：BUNDLE_MANIFEST + bundle_check（D-9）+ sync_bundle（R-6）。"""
from __future__ import annotations

import hashlib
import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path

# 批27 T1（spec §四）：manifest 键 = scripts/ 相对子路径（同步落点），值 = 仓库内
# 相对路径。平台钩子按 code/hooks/ 子目录分发后，键可以直接带子目录（如
# hooks/zcode/adapter.py），EXTRA/UNLISTED 也以同一相对路径口径比对。
BUNDLE_MANIFEST = {
    "agentc.py": "code/agentc.py",
    "agentc_cmds_identity.py": "code/agentc_cmds_identity.py",
    "mcp_tool_common.py": "code/mcp_tool_common.py",
    # 批66 T2：CLI 方案 B——旧 5 席位模块退役，新增薄 /mcp 代理与 SSE wake wait。
    "agentc_cmds_bus.py": "code/agentc_cmds_bus.py",
    "agentc_wake_wait.py": "code/agentc_wake_wait.py",
    "agentc_wake_status.py": "code/agentc_wake_status.py",
    "agentc_cmds_ops.py": "code/agentc_cmds_ops.py",
    "agentc_cmds_peers.py": "code/agentc_cmds_peers.py",
    "agentc_cmds_doctor.py": "code/agentc_cmds_doctor.py",
    "agentc_cmds_env.py": "code/agentc_cmds_env.py",
    "agentc_cmds_wake.py": "code/agentc_cmds_wake.py",
    "bus_ops.py": "code/bus_ops.py",
    "bus_receiver.py": "code/bus_receiver.py",
    "common_config.py": "code/common_config.py",
    "common_proto.py": "code/common_proto.py",
    "common_store.py": "code/common_store.py",
    "confsel_bundle.py": "code/confsel_bundle.py",
    "confsel_config.py": "code/confsel_config.py",
    "confsel_identity.py": "code/confsel_identity.py",
    # 批35 T2（R-2）：注册簇下沉；identity 顶部再导出，facade/测试面不变。
    "confsel_register.py": "code/confsel_register.py",
    "env_store.py": "code/env_store.py",
    "janitor.py": "code/janitor.py",
    "occupancy.py": "code/occupancy.py",
    "mqtt_conn.py": "code/mqtt_conn.py",
    "prune.py": "code/prune.py",
    "store_group.py": "code/store_group.py",
    "store_migrate.py": "code/store_migrate.py",
    "store_pending.py": "code/store_pending.py",
    "wake_render.py": "code/wake_render.py",
    "webui_api.py": "code/webui_api.py",
    "webui_api_mcp.py": "code/webui_api_mcp.py",
    "webui_archive.py": "code/webui_archive.py",
    "webui_archive_clean.py": "code/webui_archive_clean.py",
    "webui_archive_query.py": "code/webui_archive_query.py",
    "webui_auth.py": "code/webui_auth.py",
    "webui_delivery.py": "code/webui_delivery.py",
    "webui_gateway.py": "code/webui_gateway.py",
    "webui_http.py": "code/webui_http.py",
    "webui_http_pages.py": "code/webui_http_pages.py",
    "webui_mcp.py": "code/webui_mcp.py",
    "webui_mcp_actor.py": "code/webui_mcp_actor.py",
    "webui_mcp_archive.py": "code/webui_mcp_archive.py",
    "webui_mcp_auth.py": "code/webui_mcp_auth.py",
    "webui_mcp_enroll.py": "code/webui_mcp_enroll.py",
    "webui_mcp_oauth_admin.py": "code/webui_mcp_oauth_admin.py",
    "webui_mcp_oauth_core.py": "code/webui_mcp_oauth_core.py",
    "webui_mcp_oauth_flow.py": "code/webui_mcp_oauth_flow.py",
    "webui_mcp_oauth_store.py": "code/webui_mcp_oauth_store.py",
    "webui_mcp_tools.py": "code/webui_mcp_tools.py",
    "webui_mcp_helpers.py": "code/webui_mcp_helpers.py",
    "webui_pool.py": "code/webui_pool.py",
    "webui_seat_admin.py": "code/webui_seat_admin.py",
    "webui_seat_view.py": "code/webui_seat_view.py",
    "webui_server.py": "code/webui_server.py",
    "webui_sse.py": "code/webui_sse.py",
    "webui_topic_helpers.py": "code/webui_topic_helpers.py",
    "webui_update.py": "code/webui_update.py",
    "webui_wake.py": "code/webui_wake.py",
    "webui_wake_errors.py": "code/webui_wake_errors.py",
    "webui_wake_hub.py": "code/webui_wake_hub.py",
    "webui_wake_read_sync.py": "code/webui_wake_read_sync.py",
    "webui_wake_renamed.py": "code/webui_wake_renamed.py",
    "webui_wake_offline.py": "code/webui_wake_offline.py",
    "webui_wake_silent.py": "code/webui_wake_silent.py",
    "webui_archive_migrate.py": "code/webui_archive_migrate.py",
    "webui_archive_migrate_v3.py": "code/webui_archive_migrate_v3.py",
    "webui_name_map.py": "code/webui_name_map.py",
    "instance_store.py": "code/instance_store.py",
    "msg_semantics.py": "code/msg_semantics.py",
    "federation_config.py": "code/federation_config.py",
    "federation_crypto.py": "code/federation_crypto.py",
    "federation_router.py": "code/federation_router.py",
    "federation_bridge.py": "code/federation_bridge.py",
    "node_identity.py": "code/node_identity.py",
    "v2_addressing.py": "code/v2_addressing.py",
    "v2_contract.py": "code/v2_contract.py",
    "v2_wake_conformance.py": "code/v2_wake_conformance.py",
    "config.example.toml": "code/config.example.toml",
    "mosquitto.conf": "deploy/mosquitto.conf",
}

# 基准缺失文案（check 与 sync 共用同一句——两条入口对「没有可比仓库根」
# 的指路必须一字不差，否则人按 sync 提示去改、check 又按另一套判）。
_BASE_MISSING = ("✗ 基准缺失：未找到含 code/ 布局的仓库根；"
                 "探测条件 = 根下 code/agentc.py 与 code/config.example.toml 同存"
                 "（flat 根布局自批13 R-2 起不再支持）")

# 批27 T1 / 批37 T3：`hooks/<platform>/plugin/` 是宿主侧插件资产（ZCode Node /
# AstrBot Python），由宿主自行安装，不属于 Python 运行 bundle。EXTRA 侧只把
# 其 `.py` 当候选（JS/JSON/MD 忽略）；UNLISTED 侧整目录跳过（宿主资产不登记）。
# Docker 由 .dockerignore 的 `code/hooks/*/plugin/` 排除。
def _is_plugin_asset(rel: str) -> bool:
    """`hooks/<platform>/plugin/**` 判定（rel 为 `scripts/` 或 `code/` 相对路径）。"""
    parts = str(rel or "").split("/")
    return len(parts) >= 4 and parts[0] == "hooks" and parts[2] == "plugin"


_FILE_ATTRIBUTE_REPARSE_POINT = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)


def _looks_like_repo_root(cand: Path) -> bool:
    """可分发的仓库根：只认 code/ 三态布局（批13 R-2：flat 回退已删，S-4 届满）。"""
    return (cand / "code" / "agentc.py").is_file() and \
        (cand / "code" / "config.example.toml").is_file()


def _user_skill_path() -> Path:
    """用户级 bundle 路径（与 discover_bundle_anchors 同一来源）。"""
    return Path.home() / ".zcode" / "skills" / "mqtt-agent"


def _is_link_like(path: Path) -> bool:
    """路径本身是否为链接/联接（Windows Junction 无 os.path.isjunction 也能判）。

    Py3.11 容器没有 os.path.isjunction，故以 lstat 的 reparse 属性为主判据；
    POSIX symlink 由 os.path.islink 兜底。
    """
    try:
        st = os.lstat(path)
    except OSError:
        return False
    attrs = getattr(st, "st_file_attributes", 0)
    return bool(attrs & _FILE_ATTRIBUTE_REPARSE_POINT) or os.path.islink(path)


def _dangling_dir_link(path: Path) -> bool:
    """存在链接实体但目标目录不可达（悬空 Junction/symlink）。"""
    return _is_link_like(path) and not path.is_dir()


def _same_source(proj_skill: Path | None, user_skill: Path | None) -> bool:
    """proj/user 是否解析到同一物理目录（Junction 指针同源）。"""
    return (proj_skill is not None and user_skill is not None
            and proj_skill.resolve() == user_skill.resolve())


def discover_bundle_anchors(
        here: Path | None = None,
) -> tuple[Path | None, Path | None, Path | None, Path | None]:
    """四锚发现：(repo_root, code_root, proj_skill, user_skill)；缺者为 None。

    批15 R-6：check 与 sync **共用**本函数（spec「sync/check 共用同一 manifest
    与副本发现函数」）——两处各写一套发现逻辑，迟早出现「check 判绿、sync
    写到别处」的静默半同步。

    here 缺省 = 本文件所在目录（产品侧口径）；只做发现、不打印（错误文案由
    调用方按各自 rc 契约输出）。逐条语义：
      · 先问 git 要工作树根，再用 _looks_like_repo_root 校验（防 git 向上
        找到宿主仓库而实际是分发态目录）；
      · git 不可用/不命中 ⇒ 从 here 向上探测 6 层；
      · code_root = repo_root/"code"；
      · proj_skill = 从 repo_root 向上第一个 .agents/skills/mqtt-agent；
      · user_skill = ~/.zcode/skills/mqtt-agent，骨架副本（只有 scripts/agents/
        无任何 .py/SKILL.md，如矩阵 fakehome 夹具）判为不存在；悬空链接不在此
        吞掉——由 check/sync 用 _dangling_dir_link 显式报错。
    """
    base = Path(here).resolve() if here is not None else Path(__file__).resolve().parent
    repo_root: Path | None = None

    # 先问 git 要工作树根；再校验它确实是可分发的仓库根（code/ 布局）。
    try:
        top = subprocess.run(["git", "rev-parse", "--show-toplevel"],
                             capture_output=True, text=True,
                             encoding="utf-8", errors="replace",
                             cwd=str(base), timeout=10)
        if top.returncode == 0:
            cand = Path(top.stdout.strip())
            if _looks_like_repo_root(cand):
                repo_root = cand
    except (OSError, subprocess.SubprocessError):
        pass                                    # git 不可用 ⇒ 回退探测

    if repo_root is None:                        # 回退：按代码文件位置向上探测
        for cand in [base, *list(base.parents)[:6]]:
            if _looks_like_repo_root(cand):
                repo_root = cand
                break

    if repo_root is None:
        return None, None, None, None

    code_root = repo_root / "code"

    # 发现项目级 bundle
    proj_skill: Path | None = None
    for cand in [repo_root, *list(repo_root.parents)[:6]]:
        p = cand / ".agents" / "skills" / "mqtt-agent"
        if p.is_dir():
            proj_skill = p
            break

    user_skill: Path | None = _user_skill_path()
    # 骨架副本（只有 scripts/agents/ 无任何 .py/SKILL.md，如矩阵 fakehome 夹具）
    # 不参与比对：否则 user 列全 MISSING，drift 假红。
    if user_skill.is_dir():
        _us = user_skill / "scripts"
        _has_code = (_us.is_dir() and any(_us.glob("*.py"))) or \
            (user_skill / "SKILL.md").is_file()
        if not _has_code:
            user_skill = None
    else:
        user_skill = None

    return repo_root, code_root, proj_skill, user_skill


def _repo_reference_names(repo_root: Path | None) -> set[str]:
    """repo references/*.md 基准名（批61 T3；README.md 恒视为清单成员）。"""
    names = {"README.md"}
    if repo_root is not None and (repo_root / "references").is_dir():
        names |= {p.name for p in (repo_root / "references").glob("*.md") if p.is_file()}
    return names


def _extra_rel(p: Path, anchor: Path) -> str:
    """EXTRA 展示路径：scripts 内按 scripts 相对，references 等按锚相对。"""
    for base in (anchor / "scripts", anchor):
        try:
            return p.relative_to(base).as_posix()
        except ValueError:
            continue
    return p.name


def _bundle_extra_files(anchor: Path | None, repo_root: Path | None = None) -> list[Path]:
    """bundle 多（EXTRA）：scripts/ 未登记文件（递归）+ references/ 多余 md。

    只报不删（spec 批15 R-6）：check 与 sync 共用同一筛选口径。批27 T1 起
    按 scripts 相对路径比对，覆盖 hooks/** 子目录；`plugin/` 仅扫 `.py`，
    非 Python 资产（JS/JSON/MD）零误报。批61 T3：`anchor/references/*.md`
    中不在 repo `references/*.md` 的多余 `.md` 同样报 EXTRA（隐藏/`.bak` 跳过）。
    """
    if anchor is None:
        return []
    out: list[Path] = []
    base = anchor / "scripts"
    if base.is_dir():
        for p in base.rglob("*"):
            if not p.is_file():
                continue
            try:
                rel = p.relative_to(base).as_posix()
            except ValueError:
                continue
            parts = rel.split("/")
            # 批28 T3（L-48 #1）：只跳过**顶层** agents/（历史扁平分发副本残留）；
            # 旧版按任意路径段命中会误吞 hooks/agents/** 等子目录，新文件漏报 EXTRA。
            if "__pycache__" in parts or (len(parts) > 0 and parts[0] == "agents"):
                continue
            if any(part.startswith(".") for part in parts):
                continue
            if ".bak" in p.name:
                continue
            if _is_plugin_asset(rel):
                if p.suffix != ".py":
                    continue
            elif p.suffix not in (".py", ".toml", ".conf"):
                continue
            if rel not in BUNDLE_MANIFEST:
                out.append(p)
    ref_base = anchor / "references"
    if ref_base.is_dir():
        if repo_root is None:
            repo_root, *_rest = discover_bundle_anchors(anchor)
        if repo_root is not None:
            known = _repo_reference_names(repo_root)
            for p in sorted(ref_base.glob("*.md")):
                if not p.is_file() or p.name.startswith(".") or ".bak" in p.name:
                    continue
                if p.name not in known:
                    out.append(p)
    return sorted(out)


def _repo_unlisted_files(repo_root: Path) -> list[Path]:
    """repo 未登记（UNLISTED）：code/**/*.py + config + 部署 conf 不在 manifest。

    批37 T3（V-1-4）：`code/hooks/<platform>/plugin/**` 为宿主侧插件资产，整目录
    跳过（不要求登记 manifest）；非 plugin 的 `code/hooks/unlisted.py` 仍报
    UNLISTED（既有红锚不削弱）。
    """
    code_root = repo_root / "code"
    manifest_sources = {(repo_root / rel).resolve()
                        for rel in BUNDLE_MANIFEST.values()}
    candidates = []
    for p in sorted(code_root.rglob("*.py")):
        if "__pycache__" in p.parts:
            continue
        if _is_plugin_asset(p.relative_to(code_root).as_posix()):
            continue
        candidates.append(p)
    candidates.append(code_root / "config.example.toml")
    candidates.append(repo_root / "deploy" / "mosquitto.conf")
    out: list[Path] = []
    for p in candidates:
        if not p.is_file():
            continue
        if p.resolve() in manifest_sources:
            continue
        out.append(p)
    return out


def _shown_rel(p: Path, root: Path) -> str:
    """相对仓库根的展示路径（POSIX 分隔符，跨平台输出一致）。"""
    try:
        return p.relative_to(root).as_posix()
    except ValueError:
        return str(p)


def _extra_anchors(proj_skill: Path | None,
                   user_skill: Path | None) -> list[tuple[str, Path]]:
    """EXTRA 扫描锚点：同源指针只扫一次（防同一物理目录双计 drift）。"""
    if proj_skill is not None and _same_source(proj_skill, user_skill):
        return [("proj+user(link)", proj_skill)]
    out: list[tuple[str, Path]] = []
    if proj_skill is not None:
        out.append(("proj", proj_skill))
    if user_skill is not None:
        out.append(("user", user_skill))
    return out


_DOCKER_DEPLOY_PY_ALLOW = frozenset({"deploy/gen_broker_conf.py", "deploy/broker_passwd.py"})
_DOCKER_NONPY_ALLOW = frozenset({
    ("requirements.txt", "/app/requirements.txt"),
    ("code/config.example.toml", "/app/config.example.toml"),
    ("code/webui/", "/app/webui/"),
    ("deploy/mosquitto.container.conf", "/etc/mosquitto/mosquitto.container.conf"),
    ("deploy/entrypoint.sh", "/entrypoint.sh"),
    ("deploy/probe.sh", "/probe.sh"),
})


def _copy_target_file(src: str, dst: str) -> str:
    """规范化 COPY 目标文件路径（dst 以 / 结尾时拼接 src basename）。"""
    if dst.endswith("/"):
        return dst.rstrip("/") + "/" + src.rstrip("/").rsplit("/", 1)[-1]
    return dst


def check_dockerfile_manifest_sync(dockerfile_path, manifest=None) -> list[str]:
    """IN-15 构建单源守门：BUNDLE_MANIFEST ↔ Dockerfile 运行期模块双向一致。

    返回错误描述列表（空列表 = 通过）：
      - 合并 `\\` 续行解析 COPY；禁向 `/app/` 引入 `.py` 的目录级 COPY（仅放行
        `code/webui/ -> /app/webui/` 与非 `.py` 精确 (src, dst) 白名单）；
      - `code/<rel>.py` 目标须 `/app/<rel>.py` 且与 manifest `code/` `.py` 项双向集合一致；
      - `deploy/` `.py` 仅精确放行 gen_broker_conf/broker_passwd；`agentc_cmds_bus.py` 独占物理行。
    """
    manifest = BUNDLE_MANIFEST if manifest is None else manifest
    p = Path(dockerfile_path)
    if not p.is_file():
        return [f"Dockerfile missing: {p}"]
    raw_lines = p.read_text(encoding="utf-8").splitlines()
    # 去除整行注释后合并续行，记录逻辑行起始行号便于排障
    logical: list[tuple[int, str]] = []
    buf, start = "", 0
    for idx, line in enumerate(raw_lines, 1):
        if not buf and line.strip().startswith("#"):
            continue
        if not buf:
            start = idx
        cont = line.rstrip().endswith("\\")
        piece = line.rstrip()[:-1] if cont else line
        buf += (" " if buf else "") + piece.strip()
        if not cont:
            if buf.strip():
                logical.append((start, buf.strip()))
            buf = ""
    if buf.strip():
        logical.append((start, buf.strip()))

    errs: list[str] = []
    actual_pairs: set[tuple[str, str]] = set()
    bus_file_line = any(
        ln.strip() in ("code/agentc_cmds_bus.py", "code/agentc_cmds_bus.py \\")
        and not ln.strip().startswith("#") for ln in raw_lines)
    bus_target_ok, bus_single_copy = False, False
    expected_pairs: set[tuple[str, str]] = set()
    for key, rel in manifest.items():
        if not str(rel).startswith("code/") or not str(rel).endswith(".py"):
            continue
        sub = str(rel)[len("code/"):]
        if key != sub:
            errs.append(f"manifest key!=rel: {key} -> {rel} (expect key {sub})")
        expected_pairs.add((str(rel), f"/app/{key}"))

    for lineno, line in logical:
        if line.split(None, 1)[0].upper() != "COPY":
            continue
        parts = line.split()[1:]
        has_from = any(f.startswith("--from=") for f in parts)
        args = [x for x in parts if not x.startswith("--")]
        if len(args) < 2:
            errs.append(f"line {lineno}: malformed COPY")
            continue
        srcs, dst = args[:-1], args[-1]
        for src in srcs:
            target = _copy_target_file(src, dst)
            if has_from and (src.endswith(".py") or target.startswith("/app/")):
                errs.append(f"line {lineno}: --from COPY into /app or .py forbidden: {src} -> {target}")
                continue
            if src == "code/agentc_cmds_bus.py" and target == "/app/agentc_cmds_bus.py":
                bus_target_ok = True
                if len(srcs) == 1:
                    bus_single_copy = True
            if src.endswith("/"):
                if (src, dst) not in _DOCKER_NONPY_ALLOW:
                    errs.append(f"line {lineno}: dir COPY not allowed: {src} -> {dst}")
                elif src == "code/webui/":
                    for base in (p.resolve().parent.parent, p.resolve().parent):
                        wdir = base / "code" / "webui"
                        if wdir.is_dir():
                            py_hits = [str(x) for x in wdir.rglob("*.py")]
                            if py_hits:
                                errs.append(f"dir code/webui/ contains .py files: {py_hits[:3]}")
                            break
                continue
            if src.endswith(".py"):
                if target.startswith("/app/"):
                    if src.startswith("code/"):
                        rel = src[len("code/"):]
                        if target != f"/app/{rel}":
                            errs.append(f"line {lineno}: target mismatch {src} -> {target}")
                        actual_pairs.add((src, target))
                    elif src in _DOCKER_DEPLOY_PY_ALLOW:
                        if target != f"/app/{src.rsplit('/', 1)[-1]}":
                            errs.append(f"line {lineno}: deploy py bad dst {src} -> {target}")
                    else:
                        errs.append(f"line {lineno}: unallowed deploy py {src} -> {target}")
                else:
                    errs.append(f"line {lineno}: .py COPY outside /app: {src} -> {target}")
            elif (src, target) not in _DOCKER_NONPY_ALLOW and (src, dst) not in _DOCKER_NONPY_ALLOW:
                errs.append(f"line {lineno}: non-py COPY not whitelisted: {src} -> {dst}")

    missing, extra = sorted(expected_pairs - actual_pairs), sorted(actual_pairs - expected_pairs)
    if missing:
        errs.append(f"manifest modules missing in Dockerfile: {missing[:6]} (total {len(missing)})")
    if extra:
        errs.append(f"Dockerfile modules not in manifest: {extra[:6]} (total {len(extra)})")
    if not bus_target_ok or not (bus_file_line or bus_single_copy):
        errs.append("code/agentc_cmds_bus.py must be copied to /app via own source line or standalone COPY")
    return errs


def bundle_check(*, strict: bool = False,
                 here: Path | None = None,
                 docker_sync: bool | None = None) -> int:
    """C3：检查 repo / 项目级 / 用户级 三副本一致性（D-9 双锚+manifest+三向 diff）。

    锚点（批15 R-6 起经 discover_bundle_anchors 与 sync 共用）：
      repo_root = git 工作树根（或向上探测）；须命中 code/ 布局。
      code_root = repo_root/"code"（批13 R-2：flat 回退已删，S-4 届满）。
    here：锚点发现的起点；缺省 None=按 confsel_bundle.py 自身 __file__ 定位
    （生产正路）——sync 传自身 here，同步哪个仓库就复核哪个仓库（P3-①）。
    比对清单 = BUNDLE_MANIFEST keys + repo references/*.md（动态，含 README.md）+ SKILL.md。
    三向 diff：
      · manifest 项三副本 md5 一致（repo 缺 = MISSING）；
      · bundle 多 = scripts/ 递归 py/toml/conf 不在 manifest keys ⇒ EXTRA + drift；
      · repo 未登记 = code/**/*.py + 部署 conf 不在 manifest values ⇒ UNLISTED + drift；
      · 用户级锚为悬空链接（Junction/symlink 目标不存在）⇒ 显式 rc2，绝不静默跳过。
    退出码契约：
      0 = 一致（drift == 0）
      1 = 漂移（drift > 0），或严格模式（--strict）下存在副本缺失
      2 = 基准缺失（无可比目录或无基础代码文件），或用户级锚悬空失效
    """
    # code_root 由 _repo_unlisted_files 自取（同一 code_root 语义，不重复持有）
    repo_root, _code_root, proj_skill, user_skill = discover_bundle_anchors(here)

    if repo_root is None:
        print(_BASE_MISSING, file=sys.stderr)
        return 2

    # 批27 T1：悬空链接不是「没有副本」——必须显式报锚失效（非 strict 也不放绿）。
    if _dangling_dir_link(_user_skill_path()):
        print(f"✗ 锚失效：用户级 bundle 为悬空链接（{_user_skill_path()} → "
              "目标不存在）；请修复 Junction/symlink 或恢复物理副本",
              file=sys.stderr)
        return 2

    missing = []
    if proj_skill is None:
        missing.append("项目级 bundle (.agents/skills/mqtt-agent)")
    if user_skill is None:
        missing.append("用户级 bundle (~/.zcode/skills/mqtt-agent)")

    if strict and missing:
        print(f"✗ 严格模式：副本缺失（{', '.join(missing)}）", file=sys.stderr)
        return 1
    if proj_skill is None:
        print("（提示：项目级 bundle 不存在，已跳过比对）", file=sys.stderr)
    if user_skill is None:
        print("（提示：用户级 bundle 不存在，已跳过比对）", file=sys.stderr)
    if proj_skill is None and user_skill is None:
        print("✗ 基准缺失：未找到任何可比的项目级或用户级 bundle 副本", file=sys.stderr)
        return 2

    if _same_source(proj_skill, user_skill):
        print(f"（指针同源：user -> proj (link) {proj_skill}；EXTRA 去重）")

    ref_dir = repo_root / "references"
    ref_docs = sorted(p.name for p in ref_dir.glob("*.md") if p.is_file())         if ref_dir.is_dir() else []
    ref_names = set(ref_docs) | {"README.md"}
    files = (list(BUNDLE_MANIFEST.keys()) + ["README.md"]
             + [n for n in ref_docs if n != "README.md"] + ["SKILL.md"])

    def resolve_target(root: Path | None, is_repo: bool, fname: str) -> Path | None:
        if root is None or not root.exists():
            return None
        if is_repo:
            if fname == "SKILL.md":
                # 批15 D-13 补一半（修复令①，task 互审 78c7b2ea）：repo 列
                # SKILL 顺序 = 根 tracked canonical（T3 入库后）→ .agents 播种
                # 副本 → proj 真源。canonical 缺席时走原链——行为与基线逐字节
                # 相同（前向兼容；否则入库真源成为 check 盲区、漂移恒绿）。
                p = root / "SKILL.md"
                if p.is_file():
                    return p
                p = root / ".agents" / "skills" / "mqtt-agent" / "SKILL.md"
                if p.is_file():
                    return p
                if proj_skill and (proj_skill / "SKILL.md").is_file():
                    return proj_skill / "SKILL.md"
                return None
            if fname in ref_names:
                p = repo_root / "references" / fname
                return p if p.is_file() else None
            rel = BUNDLE_MANIFEST.get(fname)
            if rel is None:
                return None
            p = repo_root / rel
            return p if p.is_file() else None
        if fname in BUNDLE_MANIFEST:
            p = root / "scripts" / fname
            return p if p.is_file() else None
        if fname in ref_names:
            p = root / "references" / fname
            return p if p.is_file() else None
        if fname == "SKILL.md":
            p = root / "SKILL.md"
            return p if p.is_file() else None
        return None

    def md5_of(p: Path | None) -> str:
        if p and p.is_file():
            try:
                return hashlib.md5(p.read_bytes()).hexdigest()[:8]
            except OSError:
                return "ERR"
        return "MISSING"

    drift = 0
    print(f"{'   ':4} {'file':32} {'repo':9} {'proj':9} {'user':9}")
    for fname in files:
        r_p = resolve_target(repo_root, True, fname)
        p_p = resolve_target(proj_skill, False, fname)
        u_p = resolve_target(user_skill, False, fname)
        r_h = md5_of(r_p)
        p_h = md5_of(p_p) if proj_skill else "SKIP"
        u_h = md5_of(u_p) if user_skill else "SKIP"
        hashes = [h for h in (r_h, p_h, u_h) if h != "SKIP"]
        ok = (len(set(hashes)) == 1 and hashes[0] not in ("MISSING", "ERR"))
        if not ok:
            drift += 1
        print(f"{'OK ' if ok else 'DIFF':4} {fname:32} {r_h:9} {p_h:9} {u_h:9}")

    # ── bundle 多（EXTRA）/ repo 未登记（UNLISTED）── 与 sync 共用同一检测。
    for label, skill in _extra_anchors(proj_skill, user_skill):
        for p in _bundle_extra_files(skill, repo_root):
            print(f"EXTRA     {_extra_rel(p, skill):32} {label}")
            drift += 1

    for p in _repo_unlisted_files(repo_root):
        print(f"UNLISTED  {_shown_rel(p, repo_root):32}")
        drift += 1

    # IN-15 单源强门禁：W2 已摘除 COPY code/hooks/，strict 模式下默认开启
    # Dockerfile↔BUNDLE_MANIFEST 双向校验（可设 env=0 显式关闭）。
    if docker_sync is None:
        docker_sync = os.environ.get("MQTT_AGENT_DOCKER_MANIFEST_SYNC", "1") != "0"
    if strict and docker_sync:
        docker_errs = check_dockerfile_manifest_sync(
            repo_root / "deploy" / "Dockerfile", BUNDLE_MANIFEST)
        for err in docker_errs:
            print(f"DOCKER-SYNC {err}")
        drift += len(docker_errs)

    print(f"\ndrift={drift}")
    return 1 if drift > 0 else 0


def sync_bundle(*, here: Path | None = None) -> int:
    """R-6：把整个 bundle 目录同步到项目级/用户级双锚（批15 T5）。

    源 = 主检出（真源唯一，不双向合并）；范围 = BUNDLE_MANIFEST 全部项 +
    references/*.md + SKILL.md；锚点发现与 EXTRA/UNLISTED 筛选复用
    bundle_check 的同一套函数（spec 硬要求）。EXTRA/UNLISTED **只报不删**；
    SKILL.md 内容原样拷（版本行**不**自动递增——版本由人改）。

    批27 T1：user 锚为指向 proj 的同源 Junction/symlink 时按单锚同步一次
    （防双写与 EXTRA 双计）；悬空链接显式报锚缺失，绝不当空目录。

    退出码契约：
      0 = 同步后一致（以就地复跑 bundle_check 的 rc 为准）
      1 = 仍有漂移，或 EXTRA/UNLISTED，或锚缺失（双锚不齐防静默半同步）
      2 = 基准缺失（无含 code/ 布局的仓库根），或非主检出
          （worktree 的 .git 是文件、非检出根无 .git——都不能作同步源）
    """
    repo_root, _code_root, proj_skill, user_skill = discover_bundle_anchors(here)

    if repo_root is None:
        print(_BASE_MISSING, file=sys.stderr)
        return 2

    # 主检出判定：主检出的 .git 是**目录**；worktree 的是 gitdir 指针**文件**；
    # 非检出根没有 .git。后两者作同步源只会写出半生副本，一律拒。
    if not (repo_root / ".git").is_dir():
        print("✗ sync 仅限主检出（worktree/非检出根不可作同步源）", file=sys.stderr)
        return 2

    if _dangling_dir_link(_user_skill_path()):
        print(f"✗ 锚缺失：用户级 bundle 为悬空链接（{_user_skill_path()} → "
              "目标不存在）；请修复 Junction/symlink 或恢复物理副本",
              file=sys.stderr)
        return 1

    missing = []
    if proj_skill is None:
        missing.append("项目级 bundle (.agents/skills/mqtt-agent)")
    if user_skill is None:
        missing.append("用户级 bundle (~/.zcode/skills/mqtt-agent)")
    if missing:
        # 单锚缺失时**一件都不拷**：只同步一半会造成「一边绿一边旧」的静默半同步。
        for m in missing:
            print(f"✗ 锚缺失：{m}——sync 需双锚齐备（防静默半同步）",
                  file=sys.stderr)
        return 1

    same_source = _same_source(proj_skill, user_skill)
    if same_source:
        print(f"指针同源：user -> proj (link) {proj_skill}；按单锚同步一次")
        anchors: tuple[tuple[str, Path], ...] = (("proj+user(link)", proj_skill),)
    else:
        anchors = (("proj", proj_skill), ("user", user_skill))
    print(f"计划：源=主检出 ✓；范围=manifest {len(BUNDLE_MANIFEST)} 文件"
          f"+references/*.md+SKILL.md；"
          f"双锚=proj {proj_skill} / user {user_skill}")

    # SKILL.md 源解析：repo 根 canonical（批15 T3 入库后）→ proj（现状真源）
    # → user；三处皆无则由下面逐锚报 ✗（交给复跑的 check 定 rc）。
    skill_src = next((p for p in (repo_root / "SKILL.md",
                                  proj_skill / "SKILL.md",
                                  user_skill / "SKILL.md") if p.is_file()), None)

    units: list[tuple[str, Path]] = [(fname, repo_root / rel)
                                     for fname, rel in BUNDLE_MANIFEST.items()]
    # 批32 T4：references 下现存的 .md 全量随 sync 分发（README + mcp-stdio 等），
    # 避免 SKILL/README 指向的新参考文档在分发副本中缺失。
    ref_docs = sorted(p.name for p in (repo_root / "references").glob("*.md")
                      if p.is_file())
    units.extend((name, repo_root / "references" / name) for name in ref_docs)

    synced = same = failed = 0

    def _sync_one(src: Path, dst: Path, name: str, label: str) -> str:
        """单文件同步：md5 相同=跳过；不同/缺失=拷贝并回读断言。

        返回 "same"/"sync"/"fail"；输出行形态即契约（SYNC 行=本次真拷过）。
        """
        try:
            if dst.is_file() and hashlib.md5(src.read_bytes()).hexdigest() == \
                    hashlib.md5(dst.read_bytes()).hexdigest():
                if src.resolve() == dst.resolve():
                    print(f"OK   {name} -> {label}（就地一致）")
                else:
                    print(f"OK   {name} -> {label}（一致）")
                return "same"
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, dst)
            # 回读断言：拷贝「成功」但内容不对（编码/半写/杀毒锁）必须当失败报，
            # 不能留给下次 check 才发现。
            if hashlib.md5(src.read_bytes()).hexdigest() != \
                    hashlib.md5(dst.read_bytes()).hexdigest():
                print(f"✗    {name} -> {label}（回读 md5 不一致）", file=sys.stderr)
                return "fail"
            print(f"SYNC {name} -> {label}")
            return "sync"
        except OSError as exc:
            print(f"✗    {name} -> {label}（{exc}）", file=sys.stderr)
            return "fail"

    for label, anchor in anchors:
        for name, src in units:
            if name in ref_docs:
                dst = anchor / "references" / name
            else:
                dst = anchor / "scripts" / name
            if not src.is_file():
                print(f"✗    {name} -> {label}（源缺失："
                      f"{_shown_rel(src, repo_root)}）", file=sys.stderr)
                failed += 1
                continue
            res = _sync_one(src, dst, name, label)
            if res == "same":
                same += 1
            elif res == "sync":
                synced += 1
            else:
                failed += 1

        # SKILL.md：源为锚自身时就是就地一致（跳过拷贝属正常，不算漂移）。
        if skill_src is None:
            print(f"✗    SKILL.md -> {label}（源缺失：repo 根/proj/user 三处均无）",
                  file=sys.stderr)
            failed += 1
            continue
        res = _sync_one(skill_src, anchor / "SKILL.md", "SKILL.md", label)
        if res == "same":
            same += 1
        elif res == "sync":
            synced += 1
        else:
            failed += 1

    # ── EXTRA/UNLISTED：只报不删（同步范围之外的东西一律不碰）──
    extras: list[Path] = []
    for label, anchor in anchors:
        for p in _bundle_extra_files(anchor, repo_root):
            print(f"EXTRA     {_extra_rel(p, anchor):32} {label}")
            extras.append(p)
    unlisted = _repo_unlisted_files(repo_root)
    for p in unlisted:
        print(f"UNLISTED  {_shown_rel(p, repo_root):32}")

    print(f"\n同步摘要：拷贝 {synced}/一致 {same}/失败 {failed}；"
          f"EXTRA {len(extras)}/UNLISTED {len(unlisted)}")

    # spec 批15 R-6：sync 就地复跑 bundle-check，**以其 rc 为 sync 退出码**
    # ——「同步动作成功」不等于「副本一致」，最终判据只有 check。
    # P3-①（修复令顺手件）：here 透传——同步哪个仓库就复核哪个仓库；
    # 缺省 None=按 confsel_bundle.py 自身 __file__ 定位（生产正路不变）。
    return bundle_check(here=here)
