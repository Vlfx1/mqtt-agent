"""共享基座：CaseError/skip/expect、Env 无关夹具助手、路径/遗留 home、文件清理工具。"""
from __future__ import annotations

import sys
from pathlib import Path
import os
import shutil
import stat
import subprocess
import time
from matrix.paths import HERE

SCRATCH_NS = "l3selftest"                        # 测试专用 namespace（与生产隔离）


SCRATCH_NS2 = "l3selftest2"                      # 跨 ns / 消歧用例的第二房间


WAIT = 20.0                                      # 单条 CLI 默认超时（秒）



UTF8_ENV = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONUTF8="1")




# ---------------------------------------------------------------- 批24 T3（R-4b/L-42）
# Windows 缺 Git Bash PATH 时的自动探测（矩阵侧，不改宿主环境）。
#
# 为什么需要：矩阵宿主（PowerShell / Antigravity）常只有 `Git\cmd` 在 PATH，
# `shutil.which("bash")`/`which("sh")` 找不到；而 b14 的 batch5_probe 用
# `execFileSync('sh', ...)`、b19/b22 用 bash 跑 update.sh（脚本内部还要
# grep/sed/tr 等 Git usr/bin 工具）。缺了会 skip 或假红——批23 主裁终验
# 首跑 3 格假红即此（L-42）。
#
# 探测算法（有意不用 `<git_dir>/..`）：本机与多种安装形态下
# `shutil.which("git")` 可能是 `Git\cmd\git.exe` **或**
# `Git\mingw64\bin\git.exe`——后者的父级是 `mingw64`（其 bin/usr/bin
# 没有 bash/sh），只上一层会扑空。改为从 git.exe 所在目录**祖先上溯
# ≤4 层**，找同时含 `bin\bash.exe` 与 `usr\bin\sh.exe` 的 Git 根。
#
# 只追加、不前置、不删除：宿主 PATH 里已有的 bash/sh 优先级不变（req 口径
# “不覆盖前置优先级”）；POSIX 不启用（Git Bash 是 Windows 概念）。
_GITBASH_DIRS_CACHE: list[str] | None = None




def _gitbash_env_dirs() -> list[str]:
    """返回需追加到 PATH 尾部的 Git Bash 目录（Windows；进程内幂等缓存）。

    已能解析 bash+sh 时不追加（保持宿主优先级）；git 不可解析时返回空
    （调用方按原逻辑处理——`_b19_sh()` 照旧 CaseSkip）。
    """
    global _GITBASH_DIRS_CACHE
    if _GITBASH_DIRS_CACHE is not None:
        return _GITBASH_DIRS_CACHE
    dirs: list[str] = []
    if os.name == "nt" and not (shutil.which("bash") and shutil.which("sh")):
        git = shutil.which("git")
        if git:
            p = Path(git).resolve().parent
            for _ in range(5):          # 当前目录 + 至多 4 层上溯
                bash_exe = p / "bin" / "bash.exe"
                sh_exe = p / "usr" / "bin" / "sh.exe"
                if bash_exe.is_file() and sh_exe.is_file():
                    dirs = [str(p / "bin"), str(p / "usr" / "bin")]
                    break
                if p.parent == p:
                    break
                p = p.parent
    _GITBASH_DIRS_CACHE = dirs
    return dirs




def _enriched_path(base: str | None = None) -> str:
    """在 base PATH（缺省=当前进程 PATH）尾部追加 Git Bash 目录（去重）。"""
    path = base if base is not None else os.environ.get("PATH", "")
    parts = [p for p in path.split(os.pathsep) if p]
    seen = {os.path.normcase(p) for p in parts}
    for d in _gitbash_env_dirs():
        if os.path.normcase(d) not in seen:
            parts.append(d)
            seen.add(os.path.normcase(d))
    return os.pathsep.join(parts)




# ---------------------------------------------------------------- MQTT 种子器

def _enc_len(n: int) -> bytes:
    """MQTT 剩余长度变长编码。"""
    out = b""
    while True:
        d = n % 128
        n //= 128
        out += bytes([d | 0x80]) if n else bytes([d])
        if not n:
            return out




# ---------------------------------------------------------------- 落点助手

def _legacy_dirs() -> list[Path]:
    """与 agentc._known_bundle_agents_dirs 同构的枚举（stdlib 版，防误杀用）。

    ⚠️ B3-②：这里的枚举必须与**产品侧**（confsel._bundle_agents_dirs）在
    同一套环境下解析，否则矩阵侧与产品侧看到的落点不是同一批 ⇒ 夹具写到
    A 处、产品去 B 处找 ⇒ 「读不到卡」这类假失败。
    产品侧读 Path.home()，而 Env.subenv 已把 HOME/USERPROFILE 指到隔离区
    ⇒ 本函数也必须按同一套环境变量解析 home，不能用「本进程真实的 home」。
    """
    out: list[Path] = []
    here = HERE
    if (here / "agents").is_dir():
        out.append(here / "agents")
    for parent in list(here.parents)[:6]:
        base = parent / ".agents" / "skills"
        if base.is_dir():
            out += sorted(base.glob("*/scripts/agents"))
    # 用户级 bundle：home 取**子进程口径**（与产品侧同源，见上方 docstring）
    user_skills = _legacy_home() / ".zcode" / "skills"
    if user_skills.is_dir():
        out += sorted(user_skills.glob("*/scripts/agents"))
    seen, uniq = set(), []
    for d in out:
        rp = d.resolve()
        if d.is_dir() and rp not in seen:
            seen.add(rp)
            uniq.append(d)
    return uniq




# ⚠️ B3-②：矩阵**自身**的 home 与**子进程**的 home 不同——
#   · 矩阵自身：真 home（矩阵跑在开发机上，它要读宿主真实指纹）
#   · 子进程：隔离 home（Env.subenv 把 HOME/USERPROFILE 指过去）
# 而 legacy 枚举必须按**子进程**口径算（产品侧在子进程里解析 home），
# 否则矩阵侧与产品侧看到的落点不是同一批 ⇒ 夹具写到 A 处、产品去 B 处找
# ⇒ 「读不到卡」这类假失败。故用模块级变量由 Env 显式交接。
_LEGACY_HOME: Path | None = None




def _legacy_home() -> Path:
    """legacy 枚举所用的 home 根（= 子进程口径；未接管时回落真 home）。"""
    return _LEGACY_HOME if _LEGACY_HOME is not None else Path.home()




def _real_home() -> Path:
    """宿主真实 home（不受 B3-② 的隔离覆盖影响）。

    矩阵自身不改动自己的 os.environ（只改子进程的 subenv），故此处直接取
    Path.home() 即为真 home——刻意不读 _LEGACY_HOME。
    """
    return Path.home()




def _legacy_snapshot() -> dict[str, list[str]]:
    """各 legacy 落点的文件名快照（事故防线用：前后对账抓 rename/delete/add）。"""
    return {str(d): sorted(p.name for p in d.glob("*.toml"))
            for d in _legacy_dirs()}




def _arm_legacy_age_latch() -> None:
    """刷新各 bundle legacy toml 的 mtime（武装闩3 年龄闩）。

    隔离 home 已让生产中心库/数据零暴露；但 janitor 全库扫描仍会看见真实
    legacy 落点——scratch broker 下它们「云端无记录」，超 24h 的会被误判
    僵尸。只动 mtime，不动内容。
    """
    now = time.time()
    for d in _legacy_dirs():
        for p in d.glob("*.toml"):
            try:
                os.utime(p, (now, now))
            except OSError:
                pass




# ---------------------------------------------------------------- 断言工具

class CaseError(AssertionError):
    pass




class CaseSkip(Exception):
    """用例跳过（前置未就绪等正当理由，非失败亦非假绿）。"""
    pass




def skip(reason: str) -> None:
    raise CaseSkip(reason)




def expect(cond: bool, msg: str) -> None:
    if not cond:
        raise CaseError(msg)




def mqtt_peer_state(env: Env, config: Path, aid: str, *, settle: float = 0.6) -> str:
    """非 CLI 直连 broker 读目标席位状态，返回 online/offline/dead（与 bus_ops._probe_peer 同源）。"""
    import uuid as _uuid
    from common_config import load_config
    import bus_ops as _bo
    import mqtt_conn as _mc
    cfg = load_config(str(config), mkdir=False)
    cfg.instance_id = getattr(cfg, "instance_id", "") or getattr(env, "instance_id", "local")
    c = _mc.make_client(cfg, client_id=f"mq-pst-{_uuid.uuid4().hex[:10]}")
    try:
        res_c = _mc.connect_and_wait(c, cfg, timeout=5.0)
        if getattr(res_c, "code", None) != "OK":
            return "dead"
        return str(_bo._probe_peer(c, cfg, aid, settle=settle).get("state") or "dead")
    finally:
        try:
            c.disconnect()
            c.loop_stop()
        except Exception:
            pass


def mqtt_send_message(env: Env, config: Path, to_id: str, body: str, *,
                      reply_to: str | None = None, record: bool = True,
                      to_ns: str | None = None, per_msg_ack: bool = False, **kw) -> str:
    """直连 MQTT 发私信并本地记 pending（等价原 send 落库+投递语义），返回 msg_id。"""
    import uuid as _uuid
    from dataclasses import replace as _replace
    import paho.mqtt.client as mqtt
    from paho.mqtt.properties import Properties
    from paho.mqtt.packettypes import PacketTypes
    from common_config import load_config
    from common_proto import build_message, dumps, inbox_topic, task_result_topic
    from common_store import Store
    import mqtt_conn as _mc
    cfg = load_config(str(config), mkdir=False)
    cfg.instance_id = getattr(cfg, "instance_id", "") or getattr(env, "instance_id", "local")
    kw.setdefault("kind", "reply" if reply_to else "notice")
    msg = build_message(cfg, to_id, body, reply_to=reply_to, **kw)
    topic = inbox_topic(_replace(cfg, namespace=to_ns) if to_ns else cfg, to_id)
    if record:
        st = Store(cfg.inbox_db())
        try:
            st.record_pending(msg["id"], to_id, body,
                              explicit_self=(to_id == cfg.agent_id and not to_ns),
                              kind="fyi" if kw.get("track") is False else "notice")
        finally:
            st.close()
    props = None
    if per_msg_ack:
        props = Properties(PacketTypes.PUBLISH)
        props.ResponseTopic = task_result_topic(cfg, msg["id"])
        props.CorrelationData = str(msg["id"]).encode()
    c = _mc.make_client(cfg, client_id=f"mq-snd-{_uuid.uuid4().hex[:10]}")
    try:
        r = _mc.connect_and_wait(c, cfg, timeout=10.0)
        expect(getattr(r, "code", None) == "OK", f"直连发信连接失败：{getattr(r, 'code', None)}")
        info = c.publish(topic, dumps(msg), qos=1, properties=props)
        info.wait_for_publish(timeout=10)
    finally:
        c.loop_stop()
        c.disconnect()
    return str(msg["id"])


def mqtt_send_group(env: Env, config: Path, body: str, *, room: str = "default",
                    reply_to: str | None = None, **kw) -> str:
    """直连 MQTT 发群消息（等价原 group send 投递语义，不记私信 pending），返回 msg_id。"""
    import uuid as _uuid
    import paho.mqtt.client as mqtt
    from common_config import load_config
    from common_proto import build_group_message, dumps
    from webui_topic_helpers import group_topic
    cfg = load_config(str(config), mkdir=False)
    cfg.instance_id = getattr(cfg, "instance_id", "") or getattr(env, "instance_id", "local")
    from common_store import Store
    import mqtt_conn as _mc
    msg = build_group_message(cfg, room, body, reply_to=reply_to, **kw)
    topic = group_topic(cfg, room)
    if kw.get("track") is True:
        st = Store(cfg.inbox_db())
        try:
            st.record_pending(msg["id"], f"group:{room}", body, kind="notice")
        finally:
            st.close()
    c = _mc.make_client(cfg, client_id=f"mq-grp-{_uuid.uuid4().hex[:10]}")
    try:
        r = _mc.connect_and_wait(c, cfg, timeout=10.0)
        expect(getattr(r, "code", None) == "OK", f"群直发连接失败：{getattr(r, 'code', None)}")
        info = c.publish(topic, dumps(msg), qos=1)
        info.wait_for_publish(timeout=10)
    finally:
        c.loop_stop()
        c.disconnect()
    return str(msg["id"])


def wait_online(env: Env, config: Path, aid: str, timeout: float = 20) -> None:
    """轮询直到席位 online（直连 broker retained status，替代已退役 `peers` CLI）。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if mqtt_peer_state(env, config, aid, settle=0.5) == "online":
                return
        except Exception:
            pass
        time.sleep(0.3)
    raise CaseError(f"{aid} 在 {timeout}s 内未上线（MQTT status 直连单查始终非 online）")


def wait_agentd_started(out: Path, timeout: float = 20) -> None:
    """agentd 就绪门：等**新进程自己**的「已上线」日志行（+0.5s 订阅落位余量）。

    批40 R-1（去冗余轮询）：agentd 在 on_connect 里订阅完、发布 online 之后才打
    「已上线」（agentd.py on_connect）。老写法先 `wait_online` 轮询（每轮一次
    CLI，~1.6s）再等日志行——两道门判的是同一时刻，轮询纯等待：实测每起一个
    daemon 白等 ~1.5s（剖面：日志行 3.3s 到位，`peers` 确认再花 1.6s）。
    现只以日志行为门（与原第二道门同判据，且不受旧 retained 骗过），其后
    0.5s 余量覆盖 SUBACK/PUBACK 在回环上的落位（原写法确认后也留 0.3s）。
    """
    def _text() -> str:
        try:
            return out.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return ""

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if "已上线" in _text():
            time.sleep(0.5)
            return
        time.sleep(0.1)
    raise CaseError(f"agentd 未在 {timeout:g}s 内打印「已上线」（{out}）")


def register_parallel(env: Env, aids, ns: str = SCRATCH_NS,
                      workers: int = 4) -> dict:
    """批40 R-1：多席注册并行，返回 `{aid: (rc, out, err)}`（键序同入参）。

    `env.register` 各写各自 toml/数据目录且互不依赖；断言仍由调用方逐席做。
    """
    from concurrent.futures import ThreadPoolExecutor
    aids = list(aids)
    if len(aids) <= 1:
        return {a: env.register(a, ns=ns) for a in aids}
    with ThreadPoolExecutor(max_workers=min(workers, len(aids))) as ex:
        return dict(zip(aids, ex.map(lambda a: env.register(a, ns=ns), aids)))




def dead_pid() -> int:
    p = subprocess.Popen([sys.executable, "-c", "pass"])
    p.wait()
    return p.pid




# ---------------------------------------------------------------- 夹具

# 跨机判据的固定字面值（配 `_status_far_machine` / `_card(..., machine=...)`）。
# 本机 machine 理论上可能与之碰撞，故消费侧必须先断言不相等——
# 见 `case_b20_peers_five_states` 与 `_status_far_machine` docstring。
FAR_MACHINE = "deadbeef"

_TEST_INSTANCE_ID = "local"



def _card(aid: str, caps: list[str], ns: str = SCRATCH_NS, mode: str | None = None,
          machine: str | None = None) -> dict:
    """card 夹具。

    批20 T2（R-1）：`machine` 可选参——缺省**不落键**，与旧版席位（无该字段）
    逐字节相同，保证既有 100+ 处调用零扰动（向后兼容）。跨机判定腿显式传值。
    """
    _iid = _TEST_INSTANCE_ID or "local"
    _enc = ns.replace("/", "%2F")
    ep = {"inbox": f"v2/{_iid}/{_enc}/tasks/{aid}/inbox",
          "results": f"v2/{_iid}/{_enc}/tasks/{aid}/results",
          "status": f"v2/{_iid}/{_enc}/agents/{aid}/status"}
    if mode is not None:
        ep["mode"] = mode
    d = {"mqtt_agent_version": "0.1.3", "version": "1", "name": aid,
         "namespace": ns, "worktree": "selftest",
         "endpoints": ep,
         "capabilities": caps}
    if machine is not None:
        d["machine"] = machine
    return d




def _status(state: str, holder: str | None = None,
            machine: str | None = None, pid_ns: int | None = None) -> dict:
    """status 夹具。

    批20 T2（R-1）扩两参，**缺省不落键**（旧版席位形态，既有调用零扰动）：
      · `machine` —— 跨机判定门（`_ghost_note` / exit5 文案 / peers 五态的共同判据）
      · `pid_ns`  —— 容器私 PID namespace 门（webui_delivery 双门范式第二道）

    ⚠️ 为什么必须能造这两个字段：判据「跨机 holder 不判死」在**没有 machine
       字段的夹具**上测的其实是「旧版兼容」分支（`bus_ops.py:158-161`），
       不是跨机分支——测的不是要测的东西（批20 预审 exp P1-2 实测）。
    """
    d = {"status": state, "agent": "seed", "timestamp": "2026-11-01T00:00:00+08:00"}
    if holder:
        d["holder"] = holder
    if machine is not None:
        d["machine"] = machine
    if pid_ns is not None:
        d["pid_ns"] = pid_ns
    return d




def _status_far_machine(state: str = "online", holder: str | None = None) -> dict:
    """跨机 status 夹具：machine 固定为一个**不等于本机**的字面值。

    为什么不用随机值：判据必须确定性可复算（随机值碰巧等于本机 machine 的
    概率虽小，但「格林」时无法自证未踩中）。`deadbeef` 由调用方断言
    `_c.machine_id() != FAR_MACHINE`——不成立就 fail-closed 报错而非静默跑。
    """
    return _status(state, holder, machine=FAR_MACHINE)




def _aid_declared_as_dependency(aid: str) -> bool:
    """该 aid 是否为**已登记的跨格夹具**（R-4 两态判据的唯一实现点）。

    批22 T1（R-4 / L-30，D-21 修法）：`_cfg_of` 的报错文案原本只有一种形态，
    其中「② 真需前置 ⇒ 在 CASE_DEPENDS 声明」这条指引在**依赖早已声明**时
    指向一个已完成的动作 —— 读者照做零效果（L-30「白改一遍」的精确形态）。

    判据 = `CROSS_CASE_AIDS` 白名单查表（D-21 裁，见该表定义处的长篇理由：
    夹具名与 aid 无一般映射，反查案被 exp 实测否决）。
    """
    return aid in CROSS_CASE_AIDS




def _cfg_of(env: Env, aid: str, ns: str = SCRATCH_NS) -> Path:
    """已注册身份的中心库 toml（不存在则报可读错误）。

    批20 T3（方案 A，运行时守卫）：报错文案**直接给出修复动作**——这个异常
    唯一会出现的场合，就是某格消费了**别的格**建立的夹具却没自足。所以文案
    不再只说「顺序被破坏」（那只描述症状），而是指出怎么改：

      · 用 `_ensure_sender_fixture(env[, aid])` —— 存在即用、不存在自建（首选）
      · 或声明 `CASE_DEPENDS[<本格>] = ("<夹具名>",)` —— 真需要前置时（有
        resolver 校验，破坏序即红）

    ⚠ 为什么走运行时而非静态普查：静态分析分不清「循环变量注册 / 跨层播种 /
    字面量注册」三种合法自建形态，会把合法格误报成隐式依赖（批20 预审 task
    4 条假红实测、coord `be3f7f90` 认账）。运行时异常在**真出问题的那一刻**
    才报，且报的是确定的事实。

    批22 T1（R-4）**两态分立**：aid 命中 `CROSS_CASE_AIDS` 白名单（=已知跨格
    夹具）时，文案②不再指引「去声明」（那是已完成的动作），改为指引「补
    `--case` 供给或忽略」；未命中（=本格自建 aid 或真未声明）维持原指引。
    判据只改文案，不改任何放行/拒绝口径。
    """
    p = env.central(ns, aid)
    if not p.exists():
        if _aid_declared_as_dependency(aid):
            provider = CROSS_CASE_AIDS[aid]
            raise CaseError(
                f"夹具缺失：{p} 不存在。\n"
                f"  ⚠ 该夹具由**跨格供给**（{provider!r} 建立），依赖已在案——\n"
                f"    此处缺失属**子集跑的正常代价**（`--case` 未选中供给者格），"
                f"不是声明遗漏。\n"
                f"  处置（二选一）：\n"
                f"    ① 调试单格 ⇒ 把供给者格一并选入："
                f"`--case {provider},{aid}`（或直接跑全量）\n"
                f"    ② 只关心本格 ⇒ 改用 _ensure_sender_fixture(env, {aid!r}) "
                f"让本格自给自足（首选，免跨格顺序依赖）"
            )
        raise CaseError(
            f"夹具缺失：{p} 不存在。\n"
            f"  修复（二选一）：\n"
            f"    ① 本格自足 ⇒ 改用 _ensure_sender_fixture(env, {aid!r})（存在即用/不存在自建，首选）\n"
            f"    ② 真需前置 ⇒ 在 CASE_DEPENDS 声明本格对「{aid} 夹具」的依赖"
            f"（并在 FIXTURE_PROVIDERS 登记供给者；有 resolver 校验，破坏序即红）"
        )
    return p




# ---------------------------------------------------------------- cases（有顺序依赖）

# 批17 T1（R-1 附带缺陷，主裁 2229129d 裁 B 案）：compile 格的 cfile 隔离片段。
#
# ⚠️⚠️ 缺陷本体（task 8224d90e 实测定位，批17 新发现）：
#   `python -m py_compile <paths>` 把 .pyc 写进**源码旁的 __pycache__**，且
#   实现是「先写 .pyc.<临时名> 再 rename 到同名目标」。两个进程同时编同一批
#   .py ⇒ 后 rename 者在 Windows 上抛 `[WinError 5] 拒绝访问` ⇒ 整格红。
#   并发实测（task 5 轮/档）：2 路 2/5=40%；4 路 5/5=100%；8 路 5/5=100%。
#
#   触发链：`b11-parallel-equivalence` 的嵌套 leg 用 `--jobs 4 --case-exact
#   compile,...`（_B11_EQUIV_SUBSET 首项就是 compile）⇒ 4 路并发编 compile
#   ⇒ 100% 竞态；外层 --jobs 4 时若 compile 格与嵌套 leg 时间重叠也会红。
#   ⇒ **并行缺省口径下 compile 天然 flaky**，直接威胁 V-1-1 的「两轮均达」。
#
# ⚠️ A 案（`PYTHONDONTWRITEBYTECODE=1`）**无效**：该开关只影响 import 的
#   字节码缓存，`py_compile` 是显式写 .pyc 的，不受它管。task eef77dfd 实测
#   「并发 4 路仍 3/5 失败」。本席曾用「禁字节码下 RC=0」推断 A 案可行——
#   **那是无并发时的绿，推不出并发下的绿**（自曝，见批17 交付信）。
#
# B 案（主裁 dd5b9710 改裁，本片段）：`py_compile.compile(path, cfile=...)`
#   为每个文件指定**独立临时目录**里的 cfile ⇒ 不触碰源码旁 __pycache__ ⇒
#   cfile 天然唯一 ⇒ 跨 worker/跨席并发零竞态（task 12 路 0 失败）。
#   判据语义不变：仍是真编译（语法 + 字节码生成全跑），只是产物落到临时处。
_COMPILE_SNIPPET = r"""
import os
import sys
import py_compile

cdir = sys.argv[1]
rc = 0
for p in sys.argv[2:]:
    cfile = os.path.join(cdir, os.path.basename(p) + ".pyc")
    try:
        py_compile.compile(p, cfile=cfile, doraise=True)
    except py_compile.PyCompileError as exc:
        sys.stderr.write(str(exc) + "\n")
        rc = 1
sys.exit(rc)
"""



# 批22 T1（R-4 / D-21）：`_cfg_of` 收到的 **aid**（身份短名）→ 跨格供给者格名。
#
# 为什么必须是**显式白名单**而不是从 CASE_DEPENDS/FIXTURE_PROVIDERS 反查
# （D-21 裁定；exp `2aa137cf` 决定性实测否决了 (iii) 反查案）：
#   · `CASE_DEPENDS`/`FIXTURE_PROVIDERS` 的键是**夹具名**（`"tmp-rcv 夹具"`、
#     `"零 retained 总线"`），而 `_cfg_of` 收到的是**身份 aid**（`"tmp-rcv"`）。
#     两者只有对第一个夹具才是「aid + 后缀」的巧合关系——`零 retained 总线`
#     根本没有 aid 形态 ⇒ 反查无一般映射，任何字符串推导都只对样例成立。
#   · 全仓 91 个 `_cfg_of` 调用点的 aid 去重后，**跨格夹具只有 `tmp-rcv` 一个**
#     （其余 78 个 aid 都是本格自建，`_ensure_sender_fixture`）。
#   ⇒ 1 行显式表 = 把「谁是跨格夹具」这个**事实**写在明面上，而不是靠推导猜。
#
# ⚠️ 这张表会腐烂（夹具改名、供给者格改名、aid 改名）⇒ 配防腐自测格
# `b22-crosscase-aids`：每键双向校验（`CASE_DEPENDS` 有声明 + FIXTURE_PROVIDERS
# 有对应供给者且与表值一致）。**表腐烂即红**——这是白名单方案优于反查的根本
# 理由：可腐烂但可检测 > 不可腐烂但不可检测（后者其实做不到）。
CROSS_CASE_AIDS: dict[str, str] = {
    "tmp-rcv": "receive-loop",
}




# ---------------------------------------------------------------- 干净树前置断言（B-1）

def _git_cwd() -> Path:
    """git 检查的工作目录 = 被测仓库根（HERE）。

    ⚠️ 必须显式 cwd，不能靠调用者的 cwd：矩阵可从任意目录启动，而判的是
       「被测代码所在的那棵树」干不干净。
    """
    return HERE




def check_clean_tree(*, allow_dirty: bool, cwd: Path | None = None) -> int | None:
    """B-1 前置断言：矩阵必须在干净树上跑。

    返回 None = 通过（继续跑矩阵）；返回 99 = 环境故障通道（拦下，不跑）。

    为什么要有这条：矩阵跑的是「当前工作区的代码」，但用例会往 legacy 落点
    写夹具、并可能被并行工作改动的文件影响。树脏时跑出的绿是「某个中间态
    的绿」，不能作为验收凭证——四批 §7.1 的「diff=0 未写对象」同族：没有
    基线锚点的绿灯没有意义。

    三档行为（spec §四-3）：
      · 非 git 目录（git 不可用 / 不在工作树内）⇒ **跳过检查**，不要求 flag。
        分发态（bundle 拷到任意机器）天然没有 .git，不能因此拒绝运行。
      · git 仓库 + 干净 ⇒ 通过。
      · git 仓库 + 脏 ⇒ 红（rc=99），除非显式 --allow-dirty。

    cwd 参数仅测试注入用（默认=被测仓库根）；生产路径不传。
    """
    cwd = cwd or _git_cwd()
    try:
        probe = subprocess.run(
            ["git", "rev-parse", "--is-inside-work-tree"],
            capture_output=True, text=True, cwd=str(cwd), timeout=10)
    except (OSError, subprocess.SubprocessError):
        print("（跳过干净树检查：git 不可用——按分发态处理）")
        return None
    if probe.returncode != 0 or probe.stdout.strip() != "true":
        print("（跳过干净树检查：不在 git 工作树内——按分发态处理）")
        return None

    if allow_dirty:
        print("（--allow-dirty：跳过干净树检查）")
        return None

    try:
        st = subprocess.run(
            ["git", "status", "--porcelain"],
            capture_output=True, text=True, cwd=str(cwd), timeout=20)
    except (OSError, subprocess.SubprocessError) as exc:
        print(f"（跳过干净树检查：git status 失败 {exc}）")
        return None
    dirty = st.stdout.strip()
    if not dirty:
        return None

    lines = dirty.splitlines()
    print("✗ 环境故障：工作区不干净——矩阵拒绝在脏树上运行", file=sys.stderr)
    print(f"  仓库：{cwd}", file=sys.stderr)
    print(f"  git status --porcelain 输出（{len(lines)} 行，前 10 行）：", file=sys.stderr)
    for line in lines[:10]:
        print(f"    {line}", file=sys.stderr)
    if len(lines) > 10:
        print(f"    …（其余 {len(lines) - 10} 行略）", file=sys.stderr)
    print("  ⇒ 先提交/暂存/清理工作区再跑；确要在脏树上跑（如临时实验）加 --allow-dirty。",
          file=sys.stderr)
    print("  ⚠️ 脏树上的绿不能当验收凭证：它锚定的是中间态，不是某个 commit。",
          file=sys.stderr)
    return 99




# ---------------------------------------------------------------- v0.3.7 T-2 cleanup 强报错
#
# 案 A（三席全票）：EXIT 不变、清单必现——卫生面与验证面分离。
# 承载面=纯函数三件套（沿 _saturation_rc 先例：测它们=测 cleanup/main 真实路径，
# 且注入测试可在格内确定性打进，不真弄坏本矩阵的 tmp）。

def _chmod_tree(root: Path) -> None:
    """T-2b 自愈腿：整树 chmod u+w（只读 object 家族——git 对象/用例显式 chmod
    两源同治）。只在失败重试时调用（非预遍历）：预走全树对万级 git objects
    是每目录两遍的纯开销；失败驱动路径成本∝只读文件数，效果等价。
    尽力而为：chmod 不动的失败（句柄占用）留给调用方记录。"""
    stack = [root]
    while stack:
        d = stack.pop()
        try:
            for p in d.iterdir():
                try:
                    if p.is_dir():
                        stack.append(p)
                    p.chmod(p.stat().st_mode | stat.S_IWRITE)
                except OSError:
                    pass
            d.chmod(d.stat().st_mode | stat.S_IWRITE)
        except OSError:
            pass




def _rmtree_collect(path: Path) -> list[tuple[str, str]]:
    """带失败收集的 rmtree（T-2a 核心；cleanup 的真实调用面）。

    返回 [(失败路径, 异常摘要)]；空表=清理干净。
    · FileNotFoundError 豁免（条件 2：可能已被用例自删——删了就是成功）；
    · T-2b 自愈：失败时 _chmod_tree 后重试一次（只读族在此消解；句柄占用族
      chmod 无效 ⇒ 重试仍败 ⇒ 记录上报——旧 ignore_errors=True 的静默吞信
      从此必现）；重试后仍 FileNotFoundError 同样豁免；
    · Windows 句柄占用形态：文件 PermissionError + 父目录 OSError（同一根因
      多条，main 侧 _dedup_cleanup_failures 按「祖先让位子孙」收敛）。
    """
    out: list[tuple[str, str]] = []

    def _onexc(func, p, exc):
        if isinstance(exc, FileNotFoundError):
            return
        pp = Path(str(p))
        # 重试一次：清只读属性后再走该函数（父目录失败则整树 chmod）
        try:
            if pp.is_dir():
                _chmod_tree(pp)
            else:
                pp.chmod(pp.stat().st_mode | stat.S_IWRITE)
        except OSError:
            pass
        # 暂态句柄窗口：kill+wait 之后 OS 释放子进程继承句柄仍有滞后
        #（本批实测：残留目录数秒后即可删）——有界重试 3×0.25s 吸收；
        # 真占用（负向格全程持柄）重试后仍败 ⇒ 照常上报，判据不伤。
        last: OSError | None = None
        for _attempt in range(3):
            try:
                func(p)
                last = None
                break
            except FileNotFoundError:
                return                      # 重试时目标已消失 = 已清理
            except OSError as exc2:
                last = exc2
                if _attempt < 2:
                    time.sleep(0.25)
        if last is not None:
            out.append((str(p), f"{type(last).__name__}: {last}"))

    shutil.rmtree(path, onexc=_onexc)
    return out
