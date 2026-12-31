"""跨 case 夹具：sender/machine、pair-*、daemon/section 配置、角色文件、b18 查询。"""
from __future__ import annotations

import contextlib
import os
import sys
from pathlib import Path
import re
import time
from matrix.core import CaseError, SCRATCH_NS, _cfg_of, expect
from matrix.paths import APP_DIR

# 批69 T2：receiver 夹具整体抽离至 receiver_fixture.py，这里全量 re-export 保持旧调用面。
from matrix.receiver_fixture import (  # noqa: E402,F401
    _TestReceiver, _pair_drain, _pair_keep_sender_alive, _pair_receiver_pull,
    _rx_cli, receiver_command, spawn_receiver,
)

# ---------------------------------------------------------------- C-1 machine id 用例

def _ensure_machine_fixture(env: Env, aid: str = "mach-a") -> Path:
    """确保 machine 用例的注册夹具存在（用例自给自足，不依赖执行顺序）。

    ⚠️ 为什么必须自建：矩阵的 case 间有顺序依赖是既有事实（`--case` 单跑是
       调试手段），但**新增用例不该加剧它**——否则单跑/重排就假红，而假红
       会让人误以为实现坏了（本批已实测踩过：破坏性验证时三条用例全报
       「夹具缺失」而非「断言失败」，验证信号被噪声淹没）。
    """
    p = env.central(SCRATCH_NS, aid)
    if p.exists():
        return p
    rc, _, err = env.register(aid)
    expect(rc == 0, f"register {aid} 失败：{err}")
    return _cfg_of(env, aid)

# ---------------------------------------------------------------- C-2 isatty 双通道用例

def _ensure_sender_fixture(env: Env, aid: str = "tmp-a") -> Path:
    """确保发送方夹具存在（用例自给自足，不依赖执行顺序）。"""
    p = env.central(SCRATCH_NS, aid)
    if p.exists():
        return p
    rc, _, err = env.register(aid)
    expect(rc == 0, f"register {aid} 失败：{err}")
    return _cfg_of(env, aid)

def _has_deliver_support() -> bool:
    """测试层 v2 收信夹具恒定支持 --deliver（不再读取退役旧栈源码）。"""
    return True

def _read_flag(env: Env, cfg: Path, msg_id: str) -> int | None:
    """直查 inbox.db 读某条消息的 read 标志（None=查不到）。"""
    import sqlite3
    db = env.data_root / SCRATCH_NS / cfg.stem / "inbox.db"
    if not db.exists():
        return None
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        row = con.execute("select read from messages where id=?", (msg_id,)).fetchone()
    finally:
        con.close()
    return None if row is None else int(row[0])

def _msg_state_by_body(env: Env, cfg: Path, body: str) -> tuple | None:
    """按正文查 (read, delivered_at)——批19 T1 单封制判据读数（None=查不到行）。

    为什么需要它：呈递封的 mid 能从 stdout 拿到（`完整 id:` 行），但**未呈递
    封的 mid 拿不到**（它没被打印）——只能靠 marker 正文反查库行，断言
    「未呈递 ⇒ read=0 + delivered_at NULL」。
    """
    import sqlite3
    db = env.data_root / SCRATCH_NS / cfg.stem / "inbox.db"
    if not db.exists():
        return None
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        row = con.execute(
            "SELECT read, delivered_at FROM messages WHERE body = ?", (body,)
        ).fetchone()
    finally:
        con.close()
    return None if row is None else (int(row[0]), row[1])

# ---------------------------------------------------------------- 配对缺陷修复批（coord 线）
#
# 五格矩阵：send/reply 形态 × {无回执 / 自动 ack / 仅内容回信}
# 全格断言**发信方 pending_outbox 终态**；另加（reply×自动ack）格的
# ack 落点断言（必须落 {ns}/tasks/{from}/results，不得落伪 topic）。
#
# 缺陷背景（三条，详见 docs/spec/20261107-配对缺陷修复批-spec.md）：
#   D-A：publish_reply 的 topic 候选链含 original.get("reply_to")
#        ——reply_to 语义是**消息 id**不是 topic ⇒ reply 形态来信的
#        自动 ack 被发布到以消息 id 命名的伪 topic ⇒ 发信方收不到。
#   D-B：confirm_pending 只挂在 results / sync-result 两条路径；
#        inbox 路径（内容回信落点）从不调用 ⇒ 内容回信不核销对方 pending。
#   D-C：ack 在途一次性丢失（b3e3a517 案例）——由 warn 兜底暴露，
#        不属于可修复面，用例断言其**可观察性**而非强行闭合。
#
# ⭐ 基线语义：本组用例在**未修基线**上对应格必须红（缺陷可被抓住的证据），
#    在 task 修复头上全绿。跑法见文件尾 run_notes。

def _pair_pending_row(env: Env, sender_id: str, mid: str) -> tuple | None:
    """取该 pending 的**整行**；**行不存在返回 None**。

    ★ 为什么需要它（task ④ 槽 P2 意见，恒假断言家族）：
      `_pair_sender_pending` 对「行不存在」与「行存在但 confirmed_at=NULL」
      **都返回 (None, None)** ⇒ 负向断言 `expect(cat is None)` 无法区分
      「账在且未闭」与「压根没这条账」⇒ 若 record_pending 因故没落库，
      格子照样绿（假绿通道）。
      ⇒ 负向断言必须**先证明行存在**，再断言它未闭。
    """
    from common_config import load_config
    import sqlite3
    cfg = load_config(str(env.central(SCRATCH_NS, sender_id)), mkdir=False)
    if not cfg.inbox_db().exists():
        return None
    con = sqlite3.connect(f"file:{cfg.inbox_db()}?mode=ro", uri=True)
    try:
        return con.execute(
            "SELECT msg_id, recipient, confirmed_at, warned_at"
            " FROM pending_outbox WHERE msg_id = ?", (mid,)).fetchone()
    finally:
        con.close()

def _pair_sender_pending(env: Env, sender_id: str,
                         mid: str,
                         ns: str = SCRATCH_NS) -> tuple[str | None, str | None]:
    """用 config 里的 inbox_db 定位 pending（不靠目录拼接，防 ns/布局漂移）。

    批18 T1：`ns` 参数化（缺省 SCRATCH_NS 保持五格配对用例逐字不变）——
    新格 b18-send-comma 用自己的 ns，不能复用硬编码的 SCRATCH_NS。
    """
    from common_config import load_config
    cfg = load_config(str(env.central(ns, sender_id)), mkdir=False)
    import sqlite3
    con = sqlite3.connect(f"file:{cfg.inbox_db()}?mode=ro", uri=True)
    try:
        row = con.execute(
            "SELECT confirmed_at, warned_at FROM pending_outbox WHERE msg_id = ?",
            (mid,)).fetchone()
    finally:
        con.close()
    return (row[0], row[1]) if row else (None, None)

def _pair_send_raw(env: Env, sender_id: str, to: str, body: str, *,
                   reply_to: str | None = None) -> str:
    """发一封信并返回 msg_id。

    ★ 与 `agentc send` 的区别：**能指定 reply_to**。
    `agentc send` 不带 reply_to（那是 D-A 的关键：reply 形态必须自带
    reply_to 才会触发伪 topic）。所以本组用例用直连 MQTT 发布，
    走与 agentc send 相同的 build_message + inbox topic 路径。
    """
    import paho.mqtt.client as mqtt
    from common_config import load_config
    from common_proto import build_message, dumps, inbox_topic
    from common_store import Store
    cfg = load_config(str(env.central(SCRATCH_NS, sender_id)), mkdir=False)
    cfg.instance_id = getattr(cfg, "instance_id", "") or getattr(env, "instance_id", "local")
    msg = build_message(cfg, to, body, reply_to=reply_to)
    # ⚠️ 记账**先于**发布：本 helper 模拟「发信方已记账」的稳态，
    #    把「发信后 ack 抢跑」这个**另一条**竞态排除在本组用例外
    #    （该竞态已单独立项为 D-D，见 spec 与判据页坑位）。
    Store(cfg.inbox_db()).record_pending(msg["id"], to, body)
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                     client_id=f"pair-raw-{sender_id}")
    try:
        c.connect(cfg.host, cfg.port, 30)
        c.loop_start()
        info = c.publish(inbox_topic(cfg, to), dumps(msg), qos=1)
        info.wait_for_publish(timeout=10)
    finally:
        c.loop_stop()
        c.disconnect()
    return msg["id"]

def _pair_await_pending(env: Env, sender_id: str, mid: str,
                        timeout: float = 12.0,
                        ns: str = SCRATCH_NS) -> str | None:
    """轮询等待该 pending 被核销，返回 confirmed_at（超时返回 None）。

    批18 T1：`ns` 透传（缺省 SCRATCH_NS，既有调用零改动）。
    """
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        cat, _wat = _pair_sender_pending(env, sender_id, mid, ns=ns)
        last = cat
        if cat is not None:
            return cat
        time.sleep(0.1)
    return last
def _toml_lock(path: Path, timeout: float = 10.0):
    """身份 toml 读改写的跨进程排他锁：用 OS 级文件锁（msvcrt.locking / fcntl.flock）。

    进程崩溃由 OS 自动释放，无需 unlink 锁文件，从根上避免陈旧锁与 TOCTOU；
    锁字节固定为 offset 0（见 matrix.test_isolation._lock_file）。
    """
    from matrix.test_isolation import _lock_file, _unlock_file
    lock = path.with_name(path.name + ".lock")

    @contextlib.contextmanager
    def _cm():
        deadline = time.monotonic() + timeout
        fh = None
        while True:
            try:
                fh = open(lock, "a+b")
                if _lock_file(fh):
                    break
                try:
                    fh.close()
                except OSError:
                    pass
                fh = None
            except OSError:
                fh = None
            if time.monotonic() >= deadline:
                raise CaseError(f"等待 toml 文件锁超时：{path}")
            time.sleep(0.02)
        try:
            yield
        finally:
            if fh is not None:
                _unlock_file(fh)
                try:
                    fh.close()
                except OSError:
                    pass
    return _cm()


def _set_daemon_flag(cfg_path: Path, key: str, value: str) -> None:
    with _toml_lock(cfg_path):
        _set_daemon_flag_locked(cfg_path, key, value)


def _set_daemon_flag_locked(cfg_path: Path, key: str, value: str) -> None:
    """在身份 toml 的 [daemon] 段写一个开关（测试夹具专用）。

    ⚠️ 只允许改 [daemon] 段内本用例用到的键；不碰 [broker]/[agent] 段。
    """
    text = cfg_path.read_text(encoding="utf-8")
    if "[daemon]" not in text:
        text += "\n[daemon]\n"
    lines = text.splitlines()
    out: list[str] = []
    in_daemon = False
    written = False
    for line in lines:
        if line.strip().startswith("["):
            in_daemon = line.strip() == "[daemon]"
        if in_daemon and line.strip().startswith(f"{key} ") or \
           (in_daemon and line.strip().startswith(f"{key}=")):
            out.append(f"{key} = {value}")
            written = True
            continue
        out.append(line)
    if not written:
        out.append(f"{key} = {value}")
    cfg_path.write_text("\n".join(out) + "\n", encoding="utf-8")

def _set_section_flag(cfg_path: Path, section: str | None,
                      key: str, value: str) -> None:
    with _toml_lock(cfg_path):
        _set_section_flag_locked(cfg_path, section, key, value)


def _set_section_flag_locked(cfg_path: Path, section: str | None,
                             key: str, value: str) -> None:
    """在身份 toml 的**任意段**写一个键（测试夹具专用，R-1 段位格用）。

    section=None/"" ⇒ 顶层裸键（必须写在任何 [section] 之前）；
    段存在 ⇒ 段内原位替换（无则段末插入）；段缺失 ⇒ 文件尾新建 [section]。
    只按整行 `key\\s*=` 精确匹配（不误伤同前缀键）；不碰其他段。
    调用方传 TOML 字面量：数字 "30"、布尔 "true"、字符串 '\"none\"'。
    """
    text = cfg_path.read_text(encoding="utf-8")
    target = (section or "").strip().strip("[]").strip()
    lines = text.splitlines()
    out: list[str] = []
    cur = ""                       # 当前段名；""=顶层
    replaced = False

    def _hdr(line: str) -> str | None:
        s = line.strip()
        if not s.startswith("[") or s.startswith("[[") or "]" not in s:
            return None
        return s[1:s.index("]")].strip()

    for line in lines:
        name = _hdr(line)
        if name is not None:
            cur = name
            out.append(line)
            continue
        if cur == target and not replaced and \
                re.match(rf"^{re.escape(key)}\s*=", line.strip()):
            out.append(f"{key} = {value}")
            replaced = True
            continue
        out.append(line)

    if not replaced:
        if target == "":
            pos = next((i for i, l in enumerate(out) if _hdr(l) is not None),
                       len(out))
            out.insert(pos, f"{key} = {value}")
        else:
            start = next((i for i, l in enumerate(out) if _hdr(l) == target),
                         None)
            if start is None:
                if out and out[-1].strip():
                    out.append("")
                out.extend([f"[{target}]", f"{key} = {value}"])
            else:
                end = next((i for i in range(start + 1, len(out))
                            if _hdr(out[i]) is not None), len(out))
                out.insert(end, f"{key} = {value}")
    cfg_path.write_text("\n".join(out) + "\n", encoding="utf-8")

# ---------------------------------------------------------------- v0.3.6 新格
# （工单：docs/spec/20261109-命令面收敛与机械化批-spec.md §五，定稿 v2）

def _inbox_db(env: Env, aid: str, ns: str = SCRATCH_NS):
    """直查隔离区席位收件库（只读口径由调用方 SQL 自限）。"""
    import sqlite3
    db = env.data_root / ns / aid / "inbox.db"
    return sqlite3.connect(str(db))

def _delivered_at(env: Env, cfg: Path, msg_id: str) -> str | None:
    """直查 delivered_at（None=未呈递或查不到）。批15 T1 的 live 腿用。"""
    import sqlite3
    db = env.data_root / SCRATCH_NS / cfg.stem / "inbox.db"
    if not db.exists():
        return None
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        cols = {r[1] for r in con.execute("PRAGMA table_info(messages)")}
        if "delivered_at" not in cols:
            return None
        row = con.execute("select delivered_at from messages where id=?",
                          (msg_id,)).fetchone()
    finally:
        con.close()
    return None if row is None else row[0]

def _inject_undelivered_row(env: Env, cfg: Path, msg: dict) -> None:
    """往收件方 inbox.db **直接注入**「read=1 且 delivered_at IS NULL」的行。

    这是 V-1-2 的确定性注入点：不经过总线（避免依赖投递时序），直接造出
    批14 事故形态，然后挂 pull 验证兜底段能不能捞回来。

    ⚠️ 用 Store 而不是裸 SQL：复用产品侧 DDL/迁移逻辑（列名/默认值随代码走，
       测试不硬编码 schema）。
    """
    sys.path.insert(0, str(APP_DIR))
    st = None
    try:
        from common_store import Store   # noqa: PLC0415  测试内延迟导入
        st = Store(env.data_root / SCRATCH_NS / cfg.stem / "inbox.db")
        st.add({"id": msg["id"], "ts": msg.get("ts") or "2026-11-21T00:00:00",
                "from": msg.get("from") or "probe-sender",
                "body": msg["body"]}, via="inbox")
        st.mark_read([msg["id"]])       # 只标读，**不**标 delivered
    finally:
        # task 互审 049849b6 顺手件③：Store 持 sqlite 句柄，不关会让 Env
        # cleanup 报「句柄未释放」告警（Windows 上还会阻删除）。关掉再弹 path。
        if st is not None:
            try:
                st.db.close()
            except Exception:  # noqa: BLE001  关连接失败不掩盖注入结果
                pass
        sys.path.pop(0)

# ------------------------------------------------- B16 批16（T5）：R-8 repull

def _role_pidfile(env: Env, aid: str) -> Path:
    """收件角色 pidfile 落点（隔离 home 下 <home>/agents/<ns>/<id>/receiver.pid）。

    ⚠️ 口径来源：agentd_receiver.ReceiverLock.__init__ 取
    `cfg.data_dir / "receiver.pid"`，data_dir = <home>/agents/<ns>/<id>。
    矩阵侧不 import 产品运行时模块（置顶纪律：CLI 全走 subprocess 实测），
    按数据目录同构拼路径——这是**落点同构**，不是业务逻辑复制。
    """
    return env.data_root / SCRATCH_NS / aid / "receiver.pid"

def _role_owner_file(env: Env, aid: str) -> Path:
    """持仓者 pid 可读副本落点（ReceiverLock.info_path=receiver.owner）。

    Windows 上 msvcrt 锁住的字节别的进程读不到（产品注释有案），故产品另写
    一份不参与加锁的可读副本给排错用——本格用同一份做「谁是持仓者」观测。
    """
    return env.data_root / SCRATCH_NS / aid / "receiver.owner"

def _role_holder_pid(env: Env, aid: str) -> int | None:
    """读当前收件角色的持有者 PID（None=读不到）。

    ⚠️ 口径沿产品 ReceiverLock：pid **内容**只是人读线索、不当判据（PID 会复用、
    强杀后内容残留）。本格仅用它做形态观测（repull 的 pull 子进程是否已 acq），
    真正的角色唯一判据落在「另起 pull 是否 rc5」的真实 CLI 行为上。
    """
    for src in (_role_owner_file(env, aid), _role_pidfile(env, aid)):
        try:
            txt = src.read_text(encoding="utf-8").strip()
        except OSError:
            continue
        head = txt.split("|", 1)[0].strip()
        if head.isdigit():
            return int(head)
    return None

# ---------------------------------------------------------------- B18 批18（T1 exp）
# 两格真跑：真 broker + 真 pull/CLI。逗号列表是本批唯一新寻址面，
# 格一验「扇出/去重/单段回归」活路径，格二验「十种非法形态一票 rc2 零投递」。

def _b18_ro_query(env: Env, ns: str, aid: str, sql: str,
                  params: tuple = ()) -> list[tuple]:
    """只读查询本席 inbox.db；库不存在 ⇒ []（未建库=零行，**不造库**）。

    ⚠️ 不用 `load_config`：本 helper 要兼顾「从未挂过 pull 的收信席」——
      它们的库根本不存在，mode=ro 连接会抛错；这里显式把「库不存在」读成
       零行，才能让「零投递」断言在夹具缺库时也成立（而不是假红）。
    """
    import sqlite3
    db = env.data_root / ns / aid / "inbox.db"
    if not db.is_file():
        return []
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        return con.execute(sql, params).fetchall()
    finally:
        con.close()

def _b18_count(env: Env, ns: str, aid: str, sql: str,
               params: tuple = ()) -> int:
    rows = _b18_ro_query(env, ns, aid, sql, params)
    return int(rows[0][0]) if rows else 0
