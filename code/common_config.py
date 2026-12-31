"""共享基座：Config/加载/身份路径/校验/machine id。"""
from __future__ import annotations

import hashlib
import math
import os
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_NAMESPACE = "a2a/v1"


DEFAULT_HOST = "127.0.0.1"


DEFAULT_PORT = 1883


MQTT_AGENT_VERSION = "2.3.1"


CARD_SCHEMA_VERSION = "3"


DEFAULT_HOME = Path(os.environ.get("MQTT_AGENT_HOME") or Path.home() / ".mqtt-agent")


def get_default_home() -> Path:
    """实时解析身份库根（批31 T3：环境区必须经此取根）。

    ⚠️ 不静态绑定 `DEFAULT_HOME`：矩阵 serial/worker 会在**运行时**设置
    `MQTT_AGENT_HOME`（并补丁 `common.DEFAULT_HOME`）；这里优先读环境变量，
    保证同一进程内晚到的环境区调用跟随隔离 home，不会拿到 import 时旧值。
    """
    raw = os.environ.get("MQTT_AGENT_HOME")
    if raw:
        return Path(raw).expanduser()
    return DEFAULT_HOME


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


@dataclass
class Config:
    host: str = DEFAULT_HOST
    port: int = DEFAULT_PORT
    namespace: str = DEFAULT_NAMESPACE
    agent_id: str = ""
    instance_id: str = ""    # v2.0.0 W0 契约：本实例 ID（空则由 node_identity 解析）
    agent_name: str = ""
    worktree: str = ""       # ⭐必填（load 强制）：工作副本名 —— 跨机协同的坐标
    description: str = ""
    mode: str = "pull"            # 收信端点形态："pull"（单发唤醒）|"agentd"（常驻守护）
    ttl_expires_at: str | None = None  # 绝对时间 ISO 格式，超时后由 janitor 出清
    capabilities: list[str] = field(default_factory=list)
    keepalive: int = 30
    session_expiry_days: int = 7
    # ⚠️ home 未显式配置时**不能**用全局共用目录：
    #    两个项目各有一个 id 相同的 agent（如都叫 "assistant"）会写进同一个
    #    inbox-assistant.db ⇒ 互相读到对方的私信（实测过，是真泄漏）。
    #    所以默认值推迟到「知道 agent_id 之后」才算 —— 见 resolve_home()。
    home: Path | None = None
    will_delay: int = 15          # Will Delay Interval：吸收网络抖动（规范建议 5–30s）
    status_ttl_hours: int = 24    # status retained 的存活期：超时由 broker 自动清空
                                  #   ⇒ 「离线」→「死亡」不需要任何清理进程
    # ⭐ 心跳周期（秒）：多久重发一次 retained card/status 给在场数据续期。
    #    与 status_ttl_hours **分离**（C 批 §2.9）：TTL 是 lease（多久算死亡），
    #    心跳是 liveness（多久算失联）——两件事量级差两个数量级。
    #    ⚠️ 历史：原实现用 status_ttl_hours/3 = 8h 当心跳周期，导致「online」
    #       这个布尔量在进程死后仍能骗人 8 小时（幽灵 online 实测，2026-11-02）。
    #    约束：心跳必须 << TTL（否则在场数据会先过期）。load 时校验。
    heartbeat_seconds: float = 300.0
    max_outage: float = 300.0     # 连续断线超过此秒数 ⇒ 退出，交会话侧处理
    on_message: str = ""          # 唤醒钩子：<cmd> --wake-payload <file>
    # 批25 R-1：统一平台钩子选择（[daemon].hook）。空=未配置（回落 on_message/cmd）；
    # 取值见 load 校验："none"|"cmd"|"auto"|<内置适配器名>。
    hook: str = ""
    exit_on_message: bool = False
    wake_on_message: bool = False  # ⭐ 收信即退出（靠进程退出唤醒会话）；空转永不退出
    settle_seconds: float = 3.0    # 收信后的合并窗口：窗口内的连发合并成一次唤醒
    hook_workers: int = 1         # 钩子线程池大小（1 = 批次串行、顺序可预期）
    hook_timeout: float = 60.0    # 单次钩子最长运行秒数
    # 批26 T1：群聊 `@` 增量唤醒的条数硬上限（[daemon].group_wake_limit）。
    #   与 UTF-16 总量预算（agentd 侧 30000 单元）构成双限，见 spec P-2。
    group_wake_limit: int = 20
    # 批27 T3（D-4）：inbox.db 群消息留存双限（[daemon] 段；0=关闭该维）。
    group_keep_days: int = 30
    group_keep_per_room: int = 1000
    ack_on_receipt: bool = True   # 消息落盘后立刻回执（供发送方确认送达）
    # C4：发信超时未获回执的提示阈值（秒）。默认 600（10 分钟，spec §九-2）。
    # 保留为字段是为了可测——端到端测试要能把它调小，否则得干等十分钟。
    pending_warn_seconds: float = 600.0

    # ⭐ 出清策略：agent「死亡」后怎么处理它的配置与数据。
    #   none    = 默认，什么都不做（只报告，不动任何文件）
    #   archive = 移到 <home>/_stale/<ns>/<id>/（配置与 inbox.db 都搬走，可找回）
    #   delete  = 彻底删除（配置 + 数据目录），不可恢复
    # ⚠️ 出清**必须显式触发**（`agentc prune`），绝不在启动时自动删 ——
    #    「死亡」只代表一段时间没上线，不等于「废弃」；自动删会造出孤儿收件箱。
    stale_policy: str = "none"
    stale_after_days: float = 30.0   # 超过这么久没上线才算「可出清」

    # ⭐ v0.3.6 T4：pull 缺省 toml 化（机械化 M2）。落 [daemon] 段——
    #    will_delay/settle_seconds 等同族运行参数都住这里，[agent] 是身份段。
    #    pull_timeout：None = 现行无限等待；deliver：False = 现行（TTY/显式 flag 才标读）。
    #    ⚠️ deliver=true ⇔ 「每次等价于显式 --deliver」——裸重定向形态也标读属
    #    **配置责任**（spec T4 方案 a：声明了却把输出丢掉仍是自欺，本机制防的是忘带 flag）。
    pull_timeout: float | None = None
    deliver: bool = False

    # ⭐ 批9 R-1（v3 修法②双轨·发送侧）：广播发送标志——本席可向任意 space 发信。
    #    toml [agent] broadcast=true 显式开启；缺省 false（fail-closed 防误配）。
    #    ⚠️ 这是**防误配缺省值，非防恶意权限控制**（§六信任模型口径，三席同证）——
    #    toml 是本机文件，写入权即控制权；服务端 ACL 强管控另批。
    broadcast: bool = False

    # ⭐ 批31 T2（spec 契约 B）：连接模型（tcp/ws/wss + 账密 + TLS/mTLS + profile）。
    #   席位 toml 的 [broker] 直接字段；T3 的 profile 解析会填充同一组字段。
    #   ⚠️ broker_profile 与 url/host/port 在同文件互斥（load_config 强校验）。
    broker_profile: str = ""
    broker_url: str = ""
    broker_username: str = ""
    broker_password_file: str = ""
    broker_password_env: str = ""
    broker_ca_cert: str = ""
    broker_client_cert: str = ""
    broker_client_key: str = ""
    broker_proxy: str = "none"        # 批31 收窄：仅支持 "none"（零新增依赖）
    config_base_dir: Path | None = None  # 相对凭据/证书路径的基准目录
    _broker_explicit_tcp: bool = False   # [broker] 显式写了 host/port
    broker_source: str = "default"       # default|toml|url|profile|cli

    # ⭐ 两个 client id 必须不同。CLI 用独立 id ⇒ 不会把常驻顶下线 ⇒ 不需要任何锁。
    @property
    def daemon_client_id(self) -> str:
        ns_hash = hashlib.sha256(self.namespace.encode("utf-8")).hexdigest()[:8]
        return f"agentd-{ns_hash}-{self.agent_id}"

    def cli_client_id(self) -> str:
        return f"agentc-{self.agent_id}-{uuid.uuid4().hex[:8]}"

    @property
    def data_dir(self) -> Path:
        """该 agent 的数据根 —— 按 **namespace + agent_id** 双重隔离。

        ⚠️ 只按 agent_id 不够：两个项目各有一个叫 "assistant" 的 agent
           （不同 namespace）仍会共用一个 inbox.db ⇒ 互相读到对方的私信。
           实测踩过：项目 A 的机密消息出现在项目 B 的收件箱里。

        ⚠️ 这里的隔离是**本地磁盘**层面。broker 层面靠 namespace 隔离，
           两者必须用同一套键，否则会出现「本地混着、远端分着」的错位。
        """
        base = self.home if self.home is not None else get_default_home() / "agents"
        new_dir = base / slugify_for_path(self.namespace) / self.agent_id
        old_dir = base / legacy_slugify_for_path(self.namespace) / self.agent_id
        if old_dir.exists() and not new_dir.exists():
            return old_dir
        return new_dir

    def inbox_db(self) -> Path:
        return self.data_dir / "inbox.db"

    @property
    def home_root(self) -> Path:
        """所有 agent 数据的根（`agents/` 的父目录）。

        data_dir = <home_root>/agents/<ns_slug>/<agent_id>
        """
        base = self.home if self.home is not None else get_default_home() / "agents"
        return base.parent if base.name == "agents" else base

    def log_path(self) -> Path:
        return self.data_dir / "agentd.log"


def legacy_slugify_for_path(text: str) -> str:
    """旧 1.x 碰撞编码（仅存量目录/池库双读兼容使用）。"""
    import re
    s = re.sub(r"[^A-Za-z0-9._-]+", "_", str(text or "")).strip("_")
    return s or "_"


_WIN_RESERVED_RE = re.compile(r"^(?:con|prn|aux|nul|com[1-9]|lpt[1-9])$")


def _slug_needs_forced_encoding(raw: str) -> bool:
    if raw in (".", "..") or raw.endswith("."):
        return True
    stem = raw.split(".", 1)[0]
    return bool(_WIN_RESERVED_RE.fullmatch(stem))


def slugify_for_path(text: str) -> str:
    """无碰撞路径编码：安全小写名保留原样，其余按 UTF-8 字节 %XX 编码。

    注入性：`%` 本身编码为 `%25`，大小写/斜杠/加号等不同原名得到不同段名；
    尾随 `.` 与 Windows 保留设备名强制编码（防 Win32 规范化碰撞/非法名）；
    与旧编码 `legacy_slugify_for_path` 双读用于存量目录与池库兼容。
    """
    import re
    import hashlib
    raw = str(text or "")
    if (re.fullmatch(r"[a-z0-9][a-z0-9._-]*", raw)
            and raw not in (".", "..")
            and not _slug_needs_forced_encoding(raw)):
        return raw
    out = []
    for b in raw.encode("utf-8"):
        ch = chr(b) if 32 <= b < 127 else ""
        if re.fullmatch(r"[a-z0-9._-]", ch or "") and not _slug_needs_forced_encoding(raw):
            out.append(ch)
        else:
            out.append(f"%{b:02X}")
    encoded = "".join(out) or "%00"
    if encoded in (".", ".."):
        encoded = "".join(f"%{b:02X}" for b in raw.encode("utf-8"))
    if len(encoded) > 120:
        encoded = encoded[:80] + "~" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    return encoded


def legacy_pool_db_candidates(pool_dir: Path, ns: str) -> list[Path]:
    """存量旧池库路径候选（与新版路径不同且实际存在者），供 --prune-ns 双清。"""
    root = Path(pool_dir)
    new_p = root / f"{slugify_for_path(ns)}.db"
    old_p = root / f"{legacy_slugify_for_path(ns)}.db"
    if old_p == new_p or not old_p.exists():
        return []
    return [old_p]


def resolve_pool_db_path(pool_dir: Path, ns: str) -> Path:
    """池库路径双读：新路径已存在优先；否则回退存量旧编码文件；都无则返回新路径。"""
    root = Path(pool_dir)
    new_p = root / f"{slugify_for_path(ns)}.db"
    if new_p.exists():
        return new_p
    for old_p in legacy_pool_db_candidates(root, ns):
        return old_p
    return new_p


IDENTITIES_DIRNAME = "identities"


def identities_root(home: Path | None = None) -> Path:
    """身份库根：`<home>/identities`。home 缺省 = 动态 `get_default_home()`。"""
    base = home if home is not None else get_default_home()
    return base / IDENTITIES_DIRNAME


def identity_path(namespace: str, agent_id: str, home: Path | None = None) -> Path:
    """某个身份在中心库里的**唯一**落点。

    同 ns 同 id ⇒ 同一路径（文件级天然拒绝重复）；跨 ns 同 id ⇒ 不同路径（合法）。
    namespace 经 slugify：`a2a/v1` 的 `/` 不会意外造出子目录；存量旧编码目录
    存在而新路径不存在时回落旧路径（双读兼容）。
    """
    root = identities_root(home)
    new_p = root / slugify_for_path(namespace) / f"{agent_id}.toml"
    old_p = root / legacy_slugify_for_path(namespace) / f"{agent_id}.toml"
    if old_p.exists() and not new_p.exists():
        return old_p
    return new_p


def iter_identities(home: Path | None = None) -> list[tuple[Path, str, str]]:
    """枚举中心库里全部身份文件：[(path, namespace_slug, agent_id)]，按路径排序。

    只扫两级（`<ns_slug>/*.toml`），不递归——层级是约定的一部分，
    多一层就是落点错误，应当显式失败而不是被静默发现。
    返回的 namespace 是**目录 slug**，不是原始 namespace（要原值请 load_config）。
    """
    root = identities_root(home)
    out: list[tuple[Path, str, str]] = []
    if not root.is_dir():
        return out
    for ns_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        for toml in sorted(ns_dir.glob("*.toml")):
            out.append((toml, ns_dir.name, toml.stem))
    return out


def _validate_namespace(ns: str) -> str:
    """namespace 校验：它是**手填的**协作约定，写错了只会表现为「谁也看不见谁」。

    ⚠️ 静默接受非法值是最糟的：`+`/`#` 会让订阅变成通配（收到别人的信），
       空格/`//` 会生成 broker 不认的 topic，而报错现场离配置现场很远。
    """
    if not ns:
        raise ValueError("namespace 不许为空")
    if any(ch in ns for ch in "+#"):
        raise ValueError(f"namespace 不许含通配符 + 或 #：{ns!r}")
    if any(ch.isspace() for ch in ns):
        raise ValueError(f"namespace 不许含空白字符：{ns!r}")
    if ns.startswith("/") or ns.endswith("/") or "//" in ns:
        raise ValueError(f"namespace 不能以 / 开头/结尾，也不能有连续 //：{ns!r}")
    # exp 互审 P2-1（批9 修复令②，主裁裁定=exp 段级方案）：按段拒绝 '.'/'..'
    # （路径穿越形态）——**不全局禁 '.'**：嵌套 ns 合法形态 'a.b/c' 的普通点号
    # 名保留（存量 namespace 含 '.' 的身份升级后 load 不炸；与 load_config:315
    # 消费路径兼容）。段级 '.'/'..' 让 topic 层级与字面语义错位（'a/../b' 在
    # MQTT 是两个独立段，不是目录上跳），只在【跨 ns 寻址】入口与注册路径同
    # 一函数内按段收口。
    if any(seg in (".", "..") for seg in ns.split("/")):
        raise ValueError(f"namespace 不许含 '.' 或 '..' 段（路径穿越形态）：{ns!r}")
    return ns


def _validate_agent_id(aid: str) -> str:
    """agent id 校验。

    ⚠️ id 直接进 topic 与 client id，非法字符会让 topic 失效或让两个主体撞车：
       · `/` `+` `#` 破坏 topic 结构（`+`/`#` 会被 broker 当通配符）
       · 空格/中文/大写在不同 broker 上行为不一致，且拼写易错
    规范（substrate §1.3）要求 `[a-z0-9][a-z0-9-]{0,63}`；这里允许 `.` 与 `_`
    （兼容既有 id），但仍限 ASCII 小写字母/数字/`-._`。
    """
    if not aid:
        raise ValueError("配置缺少 [agent].id（必填）")
    if len(aid) > 64:
        raise ValueError(f"[agent].id 太长（{len(aid)} > 64）：{aid!r}")
    bad = [ch for ch in aid if not (ch.isascii() and (ch.islower() or ch.isdigit()
                                                      or ch in "-._"))]
    if bad:
        raise ValueError(
            f"[agent].id 含非法字符 {sorted(set(bad))}：{aid!r}\n"
            "  只允许小写 ASCII 字母、数字、`-` `.` `_`；中文/大写/空格/`+`/`#`/`/` 都不行"
        )
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,63}", aid):
        raise ValueError(
            f"[agent].id 必须以小写字母或数字开头（不得以 . _ - 开头，"
            f"不得为 . 或 ..）：{aid!r}")
    return aid


def load_config(path: str, *, mkdir: bool = True,
                resolve_broker: bool = True) -> Config:
    """从 TOML 读配置。缺省段用默认值；agent.id 必填（由调用方校验）。

    mkdir=False 时只读解析、不创建数据目录（供枚举/选择器浏览用）。
    resolve_broker=False 时跳过 profile/URL 的连接态解析（身份枚举/短名解析
    专用：profile 缺失不能让 `-c <id>@<ns>` 失踪）。
    """
    cfg = Config()
    import tomllib

    with open(path, "rb") as fh:
        raw = tomllib.load(fh)

    # ⭐ 批7 R-1（L-3）：pull_timeout/deliver 段位硬校验（rc2）。
    #   值校验早已硬（下方 rc2 块），段位错却静默回落——同一校验面的双标。
    #   实测坑：误写 [agent]（SKILL B-1 段位警告的由来）、[broker]、顶层裸键，
    #   全部 rc0 静默回落 default，唯一线索=启动横幅来源标注。
    #   口径（拆槽单 P-2）：递归遍历所有表路径，两键所在路径 ≠ ("daemon",) 即拒；
    #   顶层合法键 stale_policy/stale_after_days/home 不在两键名内，不受影响；
    #   嵌套 [agent.daemon] 形态报错属收紧非误伤，矩阵列 known-gap 不单独测。
    #   ⚠️ 数组表 [[daemon]]（raw["daemon"] 为 list）不是本块职责但也不放过：
    #   原版对它 d.get 会 AttributeError（非 rc2 裸栈），一并升格为 ValueError rc2。
    _DAEMON_ONLY_KEYS = ("pull_timeout", "deliver", "group_wake_limit",
                            "group_keep_days", "group_keep_per_room")
    _section_errors: list[str] = []

    def _scan_sections(node: dict, prefix: tuple[str, ...]) -> None:
        # prefix = 当前 dict 的表路径（根=()）。键写在这里 ⇒ 落段即 prefix；
        # 标量键与表名同审（[agent.pull_timeout] 嵌套表形态一并拦下）。
        for key, val in node.items():
            if key in _DAEMON_ONLY_KEYS and prefix != ("daemon",):
                where = ".".join(prefix) if prefix else "顶层"
                _section_errors.append(
                    f"[{where}].{key} 只能写在 [daemon] 段")
            if isinstance(val, dict):
                _scan_sections(val, prefix + (key,))
            elif isinstance(val, list):
                # TOML 数组表 [[x]]：审其元素表内的两键（[[daemon]] 本身合法；
                # [[agent.daemon]] 之类误置形态与 dict 同罪）
                for item in val:
                    if isinstance(item, dict):
                        _scan_sections(item, prefix + (key,))

    _scan_sections(raw, ())
    if isinstance(raw.get("daemon"), list):
        _section_errors.append(
            "[daemon] 是数组表（[[daemon]]）——本实现只认单表 [daemon]，"
            "请改写为 [daemon] 段")
    if _section_errors:
        raise ValueError(
            "配置段位错误（批7 R-1：load 即 rc2，不再静默回落 default）——\n  "
            + "\n  ".join(_section_errors))
    # ⭐ 批7 R-1 收尾（主裁裁定 afd25ece 一行硬化收编）：daemon 标量形态
    #   （daemon = "x"/5，段头前顶层裸键）原走 d.get 抛 AttributeError 裸栈
    #   （基线同病，与 [[daemon]] 数组表同族）——升格为 rc2 指路，同根因一次收净。
    if "daemon" in raw and not isinstance(raw["daemon"], dict):
        raise ValueError(
            f"[daemon] 必须是表（[daemon] 段），得到标量 {raw['daemon']!r}——"
            "请改为 [daemon] 段书写（批7 R-1：load 即 rc2）")

    b = raw.get("broker", {})
    if not isinstance(b, dict):
        raise ValueError(
            f"[broker] 必须是表（[broker] 段），得到 {type(b).__name__}——"
            "请改写为 [broker] 段（load 即 rc2）")
    cfg.config_base_dir = Path(path).expanduser().resolve().parent
    _has_url = "url" in b
    _has_profile = "profile" in b
    _has_host = "host" in b
    _has_port = "port" in b
    # ⭐ 批31 P-4：同层双真源/明文凭据/代理收窄，一律 load 即 rc2。
    if "password" in b:
        raise ValueError(
            "[broker].password 明文禁止（批31 P-2 凭据零泄漏）——"
            "请改用 password_file 或 password_env")
    if _has_url and (_has_host or _has_port):
        raise ValueError(
            "[broker].url 与 host/port 不能同时配置（同层双真源）——"
            "二选一；跨层覆盖请走 CLI --url/--host/--port")
    if _has_profile and (_has_url or _has_host or _has_port):
        raise ValueError(
            "[broker].profile 与 url/host/port 不能同时配置（同层双真源）——"
            "profile 席位只写 profile；存量 host/port 请用 `agentc env adopt` 迁移")
    if "password_file" in b and "password_env" in b:
        raise ValueError(
            "[broker].password_file 与 password_env 不能同时配置（同层双真源）")
    _cert_ref = str(b.get("client_cert", "") or "").strip()
    _key_ref = str(b.get("client_key", "") or "").strip()
    if bool(_cert_ref) != bool(_key_ref):
        raise ValueError(
            "[broker].client_cert 与 client_key 必须成对配置（mTLS 三件套缺一不可）")
    _proxy = str(b.get("proxy", cfg.broker_proxy) or "").strip().lower()
    if _proxy != "none":
        # ⚠️ 不回显 proxy 值：proxy URL 可能含 user:password@（P-2 凭据零泄漏）。
        raise ValueError(
            "[broker].proxy 本版未支持：当前版本仅支持 proxy=\"none\""
            "（paho 2.1.0 的代理支持需 PySocks，违背零新增依赖红线；"
            "企业代理场景请等后续批）")
    cfg.broker_proxy = "none"
    # 写回连接字段（profile 由 T3 resolve_connection 填充）
    cfg.broker_profile = str(b.get("profile", "") or "").strip()
    cfg.broker_url = str(b.get("url", "") or "").strip()
    cfg.broker_username = str(b.get("username", "") or "").strip()
    cfg.broker_password_file = str(b.get("password_file", "") or "").strip()
    cfg.broker_password_env = str(b.get("password_env", "") or "").strip()
    cfg.broker_ca_cert = str(b.get("ca_cert", "") or "").strip()
    cfg.broker_client_cert = _cert_ref
    cfg.broker_client_key = _key_ref
    if _has_url and not cfg.broker_url:
        raise ValueError(
            "[broker].url 为空——禁止静默回落默认 127.0.0.1:1883；请填写完整 URL")
    if _has_profile and not cfg.broker_profile:
        raise ValueError(
            "[broker].profile 为空——禁止静默回落默认 127.0.0.1:1883；请填写 profile 名")
    cfg.host = str(b.get("host", cfg.host))
    cfg.port = int(b.get("port", cfg.port))
    cfg._broker_explicit_tcp = _has_host or _has_port
    cfg.broker_source = ("profile" if _has_profile
                         else "url" if _has_url
                         else "toml" if cfg._broker_explicit_tcp
                         else "default")
    if cfg.broker_url:
        # URL 语法在 load 边界校验（不等到连接现场）；host/port 同步为解析值，
        # 保证横幅/旧代码读 cfg.host/cfg.port 时不落空。
        from mqtt_conn import parse_broker_url
        _ep = parse_broker_url(cfg.broker_url)
        cfg.host, cfg.port = _ep.host, _ep.port
    if "namespace" not in b:
        # ⭐ v2 起必填：namespace = 项目可见域，是身份的房间号，不许有默认值 ——
        #    曾经默认 a2a/v1，等于所有人静默掉进同一间公共候车室
        raise ValueError(
            "[broker].namespace 必填（项目可见域；推荐单段项目名，如 mqtt-agent）")
    cfg.namespace = _validate_namespace(
        str(b["namespace"]).rstrip("/"))
    cfg.keepalive = int(b.get("keepalive", cfg.keepalive))
    cfg.session_expiry_days = int(b.get("session_expiry_days", cfg.session_expiry_days))

    a = raw.get("agent", {})
    if not isinstance(a, dict):
        raise ValueError(
            f"[agent] 必须是表（[agent] 段），得到 {type(a).__name__}——"
            "请改写为 [agent] 段（load 即 rc2）")
    cfg.agent_id = _validate_agent_id(str(a.get("id", "")).strip())
    cfg.agent_name = str(a.get("name") or cfg.agent_id)
    if "worktree" not in a:
        # ⭐ 必填（v2.1）：工作副本名 —— 跨机协同的坐标，可选字段=永久模糊态
        raise ValueError(
            "[agent].worktree 必填（工作副本名，如 master / 检出目录名；"
            "小写 kebab，≤32 字符；惯例与分支同名）")
    cfg.worktree = validate_token(str(a["worktree"]).strip(), "工作区名")
    cfg.mode = str(a.get("mode", cfg.mode or "pull")).strip()
    if cfg.mode not in ("pull", "agentd"):
        cfg.mode = "pull"
    cfg.ttl_expires_at = str(a.get("ttl_expires_at", "")).strip() or None
    cfg.description = str(a.get("description", cfg.description))
    caps = a.get("capabilities") or []
    if isinstance(caps, str):
        caps = [c.strip() for c in caps.split(",") if c.strip()]
    # ⭐ 机读字段在边界处强校验（与 id/namespace 同一哲学：静默接受非法值最糟）
    cfg.capabilities = _validate_capabilities(caps)
    # ⭐ 批9 R-1（v3 修法②）：[agent] broadcast 布尔解析——非布尔值 load 即 rc2
    #    （与 heartbeat_seconds 同哲学：配置错误在边界拒绝，不留到现场）。
    _b = a.get("broadcast", False)
    if not isinstance(_b, bool):
        raise ValueError(
            f"[agent].broadcast 必须是布尔（true/false），得到 {_b!r}——"
            "发送侧广播标志缺省 false（fail-closed，批9 R-1 修法②）")
    cfg.broadcast = _b

    d = raw.get("daemon", {})
    cfg.will_delay = int(d.get("will_delay", cfg.will_delay))
    cfg.status_ttl_hours = int(d.get("status_ttl_hours", cfg.status_ttl_hours))
    cfg.heartbeat_seconds = float(d.get("heartbeat_seconds", cfg.heartbeat_seconds))
    # ⭐ 心跳必须远小于 TTL，否则在场数据会在心跳之间先过期（静默掉线）。
    #    这是配置错误而非运行时状况 —— 在边界处拒绝，不留到现场。
    if cfg.heartbeat_seconds <= 0:
        raise ValueError("[daemon].heartbeat_seconds 必须 > 0")
    if cfg.heartbeat_seconds * 2 > cfg.status_ttl_hours * 3600:
        raise ValueError(
            f"[daemon].heartbeat_seconds={cfg.heartbeat_seconds:g}s 相对 "
            f"status_ttl_hours={cfg.status_ttl_hours}h 过大："
            "心跳间隔应不超过 TTL 的一半，否则在场数据会在两次心跳之间过期")
    cfg.max_outage = float(d.get("max_outage", cfg.max_outage))
    cfg.on_message = str(d.get("on_message", cfg.on_message))
    # 批25 R-1（D-3）：[daemon].hook 与 on_message 双真源互斥——同一 toml 同时
    # 配置非 cmd/none 的 hook 与非空 on_message ⇒ load 即 rc2（不静默回落）。
    # hook="none"/"cmd" 按规放行：none=显式关闭；cmd=旧命令的别名（依赖 on_message）。
    cfg.hook = str(d.get("hook", cfg.hook)).strip()
    if cfg.hook not in ("", "none", "cmd", "auto", "antigravity", "zcode"):
        raise ValueError(
            f"[daemon].hook 取值非法：{cfg.hook!r}——允许 "
            "\"\"（未配置）/none/cmd/auto/antigravity/zcode")
    if cfg.hook not in ("", "none", "cmd") and cfg.on_message.strip():
        raise ValueError(
            f"[daemon].hook={cfg.hook!r} 与 [daemon].on_message 不能同时配置"
            "（双真源歧义，批25 D-3：load 即 rc2）——"
            "请删除其一，或把 hook 改为 none/cmd")
    cfg.exit_on_message = bool(d.get("exit_on_message", cfg.exit_on_message))
    cfg.wake_on_message = bool(d.get("wake_on_message", cfg.wake_on_message))
    cfg.settle_seconds = float(d.get("settle_seconds", cfg.settle_seconds))
    cfg.hook_workers = int(d.get("hook_workers", cfg.hook_workers))
    cfg.hook_timeout = float(d.get("hook_timeout", cfg.hook_timeout))
    # 批27 T3（D-4）：[daemon].group_keep_days / group_keep_per_room 严整数 ≥0
    # （0=关闭该维；bool/负数/非整数/错段一律 rc2）。
    for _key in ("group_keep_days", "group_keep_per_room"):
        if _key in d:
            _val = d[_key]
            if isinstance(_val, bool) or not isinstance(_val, int):
                raise ValueError(
                    f"[daemon].{_key} 必须是整数（≥0，0=关闭），得到 {_val!r}")
            if _val < 0:
                raise ValueError(f"[daemon].{_key} 不能为负：{_val}")
            setattr(cfg, _key, _val)
    # 批26 T1（spec §四 T1-1）：[daemon].group_wake_limit 强校验 1..200。
    #   bool 是 int 子类，必须显式拒（true 会被 int() 静默吃成 1 的坑）。
    if "group_wake_limit" in d:
        gwl = d["group_wake_limit"]
        if isinstance(gwl, bool) or not isinstance(gwl, int):
            raise ValueError(
                f"[daemon].group_wake_limit 必须是整数（1..200），得到 {gwl!r}")
        if not (1 <= gwl <= 200):
            raise ValueError(
                f"[daemon].group_wake_limit 越界：{gwl}（允许 1..200）")
        cfg.group_wake_limit = gwl
    cfg.ack_on_receipt = bool(d.get("ack_on_receipt", cfg.ack_on_receipt))
    # C4：发信超时未确认的提示阈值（秒）。spec §九-2 定 600s 固定值、不做配置化；
    # 这里仍读配置只是为了**给测试和排障留一个旋钮**（把 600 写成不可测的黑盒，
    # 端到端就只能干等十分钟）。读取失败一律回落到默认值。
    try:
        cfg.pending_warn_seconds = float(
            d.get("pending_warn_seconds", cfg.pending_warn_seconds))
    except (TypeError, ValueError):
        cfg.pending_warn_seconds = 600.0
    if cfg.pending_warn_seconds < 0:
        cfg.pending_warn_seconds = 600.0

    # ⭐ v0.3.6 T4：pull 缺省 toml 化。机读字段边界强校验（与 id/namespace 同哲学：
    #   静默接受非法值最糟——pull_timeout 负数=永远立即超时，deliver 写字符串=静默假）。
    #   非法值 load 即 rc 2（coord P2-8），错误文案带字段名与实际值。
    #   v0.4.0 批4 乙段（人裁 Q4，2026-11-12）：加 isfinite——toml 写 inf/nan 即 rc2。
    #   无限是「这一挂」的决定，不沉淀成席位永久档位 ⇒ 无限 = 挂载时 --timeout inf。
    if "pull_timeout" in d:
        try:
            pt = float(d["pull_timeout"])
        except (TypeError, ValueError):
            raise ValueError(
                f"[daemon].pull_timeout 必须是数字（秒），得到 {d['pull_timeout']!r}")
        if pt <= 0 or not math.isfinite(pt):
            raise ValueError(
                f"[daemon].pull_timeout 必须是有限正数（秒）：inf/nan/0/负数一律拒绝，"
                f"得到 {d['pull_timeout']!r}。无限等待=删掉本行（或改有限值），"
                f"并在挂载时显式 --timeout inf（人裁 Q4：无限只属于「这一挂」）")
        cfg.pull_timeout = pt
    if "deliver" in d:
        dv = d["deliver"]
        if not isinstance(dv, bool):
            raise ValueError(
                f"[daemon].deliver 必须是布尔值 true/false，得到 {dv!r}")
        cfg.deliver = dv

    # 出清策略（也允许写在顶层）
    pol = str(raw.get("stale_policy", d.get("stale_policy", cfg.stale_policy))).strip().lower()
    if pol not in ("none", "archive", "delete"):
        raise ValueError(
            f"stale_policy 只能是 none / archive / delete，得到 {pol!r}")
    cfg.stale_policy = pol
    cfg.stale_after_days = float(
        raw.get("stale_after_days", d.get("stale_after_days", cfg.stale_after_days)))

    # home 允许写在顶层或 [daemon] 段 —— 两种写法都认。
    # ⚠️ 曾经只认顶层 ⇒ 写进 [daemon] 时**静默回落**到 ~/.mqtt-agent，
    #    表现为"配置没生效但也不报错"（本地收件箱莫名出现在别处）。
    home_raw = raw.get("home") or d.get("home")
    if home_raw:
        cfg.home = Path(str(home_raw)).expanduser()
    # 数据目录按 agent_id 隔离（未显式配置时不共用全局目录）
    if resolve_broker:
        resolve_connection(cfg)
    if mkdir:
        cfg.data_dir.mkdir(parents=True, exist_ok=True)
    return cfg


def resolve_connection(cfg: Config) -> Config:
    """连接态解析钩子（批31 T2 预留，T3 扩展 profile）。

    T2 处理直配 URL/host/port；T3 把 `broker_profile` 交给 `env_store`
    （`$MQTT_AGENT_HOME/brokers/<profile>.toml`）解析。签名不变。
    枚举/短名解析走 `load_config(..., resolve_broker=False)`，不触发本钩子。
    """
    if cfg.broker_profile:
        from env_store import resolve_connection as _resolve_profile
        return _resolve_profile(cfg)
    if cfg.broker_url:
        from mqtt_conn import parse_broker_url
        ep = parse_broker_url(cfg.broker_url)
        cfg.host, cfg.port = ep.host, ep.port
        cfg._broker_explicit_tcp = False
        cfg.broker_source = "url"
    return cfg



def validate_capability(token: str) -> str:
    """机读受控词表（capabilities）—— 语义见 card_payload / README。"""
    return validate_token(token, "能力标签")


def validate_token(token: str, kind: str = "标识") -> str:
    """通用机读 token：小写 kebab-case、≤32 字符（capabilities / worktree 共用）。

    ⭐ capabilities 是机读字段，词表必须受控 —— 自由文本请写 description：
       · 格式即语义：`code-review`、`python`、`translate-en-zh`（精确匹配检索，
         原子化的词，不是子串 —— "test" 不得误中 "protest"）
       · 无中心注册处：自申报 + 事实标准（同 Docker label 的思路）
    worktree 用同一规则：工作副本名是跨机协同的坐标，同样需要可预期格式。
    ⚠️ 分支名含 `/` 时必须先转 slug（`/`→`-`）再填：分支 `batch-web/task`
       的 worktree 坐标是 `batch-web-task`（#22 文档澄清：「惯例与分支同名」
       指分支的 slug 形态，不是字面同名——本校验不接受 `/`，照抄分支名会拒）。
    """
    t = str(token).strip()
    if not t or len(t) > 32 or not re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", t):
        raise ValueError(
            f"{kind}非法：{token!r}"
            "（只允许小写字母/数字，用 - 连接，如 code-review；≤32 字符）")
    return t


def _validate_capabilities(caps) -> list:
    return [validate_capability(c) for c in caps]


def machine_id() -> str:
    """本机全局唯一标识符（前 8 字符小写 hex）。

    真源在 `<home>/machine-id`（`get_default_home()` 动态解析，同机共享）；
    缺失时用同目录临时文件 + `os.link` 原子「不存在才创建」发布（不支持硬链
    则 `open(..., "x")` 排他创建回落），输家不覆写，所有并发调用方重读盘上
    同一胜者返回——杜绝半截文件与「并发返回值互异」。
    """
    import errno
    import tempfile
    import time

    def _clean(raw: str) -> str:
        v = raw.strip().lower()
        return v[:8] if len(v) >= 8 else ""

    p = get_default_home() / "machine-id"
    try:
        if p.is_file():
            v = _clean(p.read_text(encoding="utf-8"))
            if v:
                return v
    except OSError:
        pass
    mid = uuid.uuid4().hex[:8]
    tmp_name: str | None = None
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=".machine-id-", dir=str(p.parent))
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(mid)
        try:
            os.link(tmp_name, p)
        except FileExistsError:
            pass
        except OSError as exc:
            if exc.errno not in (errno.EPERM, errno.EACCES, errno.ENOTSUP,
                                 errno.EOPNOTSUPP, errno.EXDEV):
                raise
            try:
                with open(p, "x", encoding="utf-8") as fh:
                    fh.write(mid)
            except FileExistsError:
                pass
        if os.path.exists(tmp_name):
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
        tmp_name = None
        for _ in range(50):
            try:
                v = _clean(p.read_text(encoding="utf-8"))
                if v:
                    return v
            except OSError:
                pass
            time.sleep(0.02)
    except OSError:
        pass
    finally:
        if tmp_name and os.path.exists(tmp_name):
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
    try:
        v = _clean(p.read_text(encoding="utf-8"))
        if v:
            return v
    except OSError:
        pass
    return mid
