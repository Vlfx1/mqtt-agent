"""存储面：SQLite 收件箱/本地账（Store + migrations）。"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from common_config import now_iso
from common_proto import PersistError
from store_group import GroupStoreMixin
from store_pending import StorePendingMixin
from store_migrate import (
    _ensure_composite_keys, _ensure_delivered_column, _ensure_explicit_column,
    _ensure_from_ns_column, _ensure_full_body_column, _ensure_kind_column,
    _ensure_pending_phase_columns, _ensure_settle_columns, _ensure_wal_journal_mode,
)


BUSY_TIMEOUT_MS = 300        # 单次锁短片等待（连接 timeout=0.3s 同步）；配合 ≤2s 循环预算快速可控退出
LOCK_BUDGET_S = 2.0          # locked/busy 有界重试总预算（秒）


def _validate_origin_id(value) -> str:
    """实例标识校验统一委托 node_identity（保持 b61 反向依赖白名单边界）。"""
    if not isinstance(value, str):
        raise ValueError(f"实例 instance_id 非法（fail-closed）：{value!r}")
    import node_identity
    validator = getattr(node_identity, "validate_instance_id", None)
    if not callable(validator):
        raise ValueError("node_identity.validate_instance_id 不可用（fail-closed）")
    return validator(value)


def _is_lock_busy(exc: sqlite3.OperationalError) -> bool:
    """仅判 locked/busy（含扩展码低 8 位主码），排除磁盘满/只读/schema 错等非锁错误。"""
    code = getattr(exc, "sqlite_errorcode", None)
    if code is not None:
        return (int(code) & 0xFF) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def commit_retry(db, *, budget_s: float = LOCK_BUDGET_S) -> None:
    """仅 locked/busy 的 commit 有界重试（不 rollback）；非锁错误原样上抛，锁错耗尽抛 PersistError。"""
    deadline = time.monotonic() + budget_s
    while True:
        try:
            db.commit()
            return
        except sqlite3.OperationalError as exc:
            if not _is_lock_busy(exc):
                raise
            rem = deadline - time.monotonic()
            if rem <= 0:
                raise PersistError(f"SQLite commit 锁重试（{budget_s:g}s）后仍失败") from exc
            time.sleep(min(0.05, max(0.005, rem)))


def run_write_unit(fn, db, *, budget_s: float = LOCK_BUDGET_S):
    """幂等写单元整体重试：仅 locked/busy 回滚后预算内重试；非锁错误原样上抛，锁错耗尽抛 PersistError。"""
    deadline = time.monotonic() + budget_s
    while True:
        try:
            return fn()
        except sqlite3.OperationalError as exc:
            try:
                db.rollback()
            except Exception:  # noqa: BLE001  无活动事务/fake db 安全忽略
                pass
            if not _is_lock_busy(exc):
                raise
            rem = deadline - time.monotonic()
            if rem <= 0:
                raise PersistError(f"SQLite 写单元锁重试（{budget_s:g}s）后仍失败") from exc
            time.sleep(min(0.05, max(0.005, rem)))


class Store(StorePendingMixin, GroupStoreMixin):
    """本地持久化收件箱。消息先落盘再见钩子 —— 唤醒失败也不丢消息。"""

    def __init__(self, path: Path, *, migrate: bool = True,
                 instance_id: str | None = None):
        """打开收件箱库。

        ⭐ 批16 T1（R-1）`migrate=False`：**只 connect + 读写既有表，零 schema 动作**。
        为什么需要：janitor 搭便车巡检会对他席库构造 Store（janitor.py:96-113），
        而 Store.__init__ 的惰性迁移链会把**当时代码版本**的迁移推到全库 ——
        迁移时点与代码版本解耦，必然产生混合版本窗（批15 四库 46 封事故态即由
        此放大，exp 14a31f61 架构发现）。

        ⚠️ `migrate=False` **不是只读连接**（≠ `mode=ro`）：janitor 的
        `clean_expired_pending()` 是 DELETE，只读连接会抛
        `attempt to write a readonly database` ⇒ 连**已迁移库**的清理也一起废。
        正确形态 = 可写连接 + 跳过下面全部五类副作用：

          ① 目录创建        （path.parent.mkdir）
          ② PRAGMA 写       （journal_mode=WAL）
          ③ DDL: CREATE TABLE messages / pending_outbox
          ④ 六条惰性迁移链  （full_body/settle*/kind/from_ns/explicit/delivered_at）
          ⑤ DDL: CREATE INDEX idx_pending_unconfirmed（+ commit）

        跳过范围是**整条**迁移链（不只 delivered_at）——否则 fresh 造库 fixture
        会被建出全套表，V-1-1（他席身份库不迁移）直接翻红。

        调用方口径（批16）：janitor 对**他席库**用 `migrate=False`；本席库开库
        （pull/agentc/agentd/webui 池库）一律缺省 `migrate=True` 照常迁移。
        ⚠️ 配套前提：janitor 侧须保留 `if c.inbox_db().exists()` 前置检查 ——
        migrate=False 下连接不存在的库会由 sqlite3 **静默建 0 字节空文件**。
        """
        if instance_id is not None:
            if not isinstance(instance_id, str):
                raise ValueError(f"实例 instance_id 非法（fail-closed）：{instance_id!r}")
            if instance_id != "":
                _validate_origin_id(instance_id)
        if migrate:
            path.parent.mkdir(parents=True, exist_ok=True)
        # check_same_thread=False：paho 的回调在它自己的网络线程里跑，
        #   而 Store 由主线程创建 ⇒ 必须放开线程检查。写入全部经 self._lock 串行化。
        self.db = sqlite3.connect(str(path), timeout=0.3, check_same_thread=False)
        self._closed = False
        self._instance_id = instance_id
        self._lock = threading.Lock()
        # busy_timeout 为连接级设置（零文件写入），migrate=False 同样安全启用
        self.db.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
        if not migrate:
            # 批16 T1：五类副作用全跳过，只留连接+锁。见 docstring。
            return
        _ensure_wal_journal_mode(self.db)   # 小修①：并发开库撞锁短等重试
        self.db.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")   # 覆盖迁移期 5000ms 设置
        self.db.execute(
            """CREATE TABLE IF NOT EXISTS messages (
                   origin_instance TEXT NOT NULL DEFAULT 'local',
                   id          TEXT NOT NULL,
                   ts          TEXT NOT NULL,
                   sender      TEXT NOT NULL,
                   recipient   TEXT,
                   body        TEXT NOT NULL,
                   reply_to    TEXT,
                   via         TEXT NOT NULL DEFAULT 'inbox',
                   received_at TEXT NOT NULL,
                   read        INTEGER NOT NULL DEFAULT 0,
                   kind        TEXT,
                   delivered_at TEXT,
                   PRIMARY KEY (origin_instance, id)
               )"""
        )
        # C4：发信方本地记账表（pending_outbox）
        self.db.execute(
            """CREATE TABLE IF NOT EXISTS pending_outbox (
                   origin_instance TEXT NOT NULL DEFAULT 'local',
                   msg_id       TEXT NOT NULL,
                   recipient    TEXT NOT NULL,
                   body_snippet TEXT,
                   sent_at      TEXT NOT NULL,
                   confirmed_at TEXT,
                   warned_at    TEXT,
                   PRIMARY KEY (origin_instance, msg_id)
               )"""
        )
        # F1（v0.3.2）：pending_outbox 增 full_body 列——「发信即验收」要正文全文
        #   （60 字 snippet 恰会截掉长正文后半段的关键命令，账本 17 缺损位）。
        #   旧记录 full_body 保持 NULL，`agentc outbox` 对 NULL 退回 snippet
        #   并显式标注，不静默冒充全文。迁移竞态语义见 _ensure_full_body_column。
        _ensure_full_body_column(self.db)
        # v0.3.3 交付物 3：凭证式核销 CLI 的 settle_* 三列（同竞态语义）。
        _ensure_settle_columns(self.db)
        # 批24 R-1（T1）：两阶段三列（replied_at / reply_msg_id / kind）。
        #   与 settle_* 同款惰性迁移；`Store(migrate=False)` 在下方整体跳过。
        _ensure_pending_phase_columns(self.db)
        # v0.3.6 T1：messages 增 kind 列（派生展示字段）。旧库 CREATE IF NOT EXISTS
        #   不会补列 ⇒ 惰性迁移同款竞态语义；旧行 NULL 不回写，展示层 derive_kind 回推。
        _ensure_kind_column(self.db)
        # 批9 R-1（P1-L）：messages 增 from_ns 列（信封来源 ns，reply 跨 ns 反查用）。
        _ensure_from_ns_column(self.db)
        # 批9 修复令③：pending_outbox 增 explicit 列（显式 self 信标记）。
        _ensure_explicit_column(self.db)
        # 批15 T1（R-1）：messages 增 delivered_at 列 + 存量 backfill。
        #   ⚠️ 位置在 CREATE TABLE + 全部既有迁移之后：须保证 read 列已存在
        #   （backfill 的 WHERE 依赖它）。
        _ensure_delivered_column(self.db)
        # 批26 T1（R-1）：共享群聊独立表——与私信 messages/pending_outbox 物理隔离。
        #   ⚠️ 本段位于 migrate=True 分支内；migrate=False 已在上方整体 return，
        #   零 DDL 契约（V-1-2）由结构保证，不靠额外判断。
        self.db.execute(
            """CREATE TABLE IF NOT EXISTS group_messages (
                   seq         INTEGER PRIMARY KEY AUTOINCREMENT,
                   origin_instance TEXT NOT NULL DEFAULT 'local',
                   id          TEXT NOT NULL,
                   room        TEXT NOT NULL DEFAULT 'default',
                   ts          TEXT NOT NULL,
                   sender      TEXT NOT NULL,
                   from_ns     TEXT,
                   body        TEXT NOT NULL,
                   reply_to    TEXT,
                   mentions    TEXT NOT NULL DEFAULT '[]',
                   mention_all INTEGER NOT NULL DEFAULT 0,
                   received_at TEXT NOT NULL,
                   UNIQUE (origin_instance, id)
               )"""
        )
        self.db.commit()
        _ensure_composite_keys(self.db)
        self.db.execute(
            "CREATE INDEX IF NOT EXISTS idx_group_messages_room_seq"
            " ON group_messages(room, seq)"
        )
        self.db.execute(
            "CREATE INDEX IF NOT EXISTS idx_group_messages_room_recv"
            " ON group_messages(room, received_at)"
        )
        self.db.execute(
            """CREATE TABLE IF NOT EXISTS group_cursors (
                   room               TEXT PRIMARY KEY,
                   last_delivered_seq INTEGER NOT NULL DEFAULT 0,
                   updated_at         TEXT NOT NULL
               )"""
        )
        self.db.execute(
            "CREATE INDEX IF NOT EXISTS idx_pending_unconfirmed"
            " ON pending_outbox (recipient, confirmed_at, warned_at)"
        )
        # 批60 V-1-4②：migrate=True 段内补 messages(received_at) 前导索引（migrate=False 零写）
        self.db.execute(
            "CREATE INDEX IF NOT EXISTS idx_messages_received_at"
            " ON messages (received_at)"
        )
        self._commit()
        self.db.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")

    def _commit(self) -> None:
        commit_retry(self.db)

    def _has_col(self, table: str, col: str) -> bool:
        """只读探测列是否存在（migrate=False 旧库兼容，不触 DDL）。"""
        cache = getattr(self, "_col_cache", None)
        if cache is None:
            cache = self._col_cache = {}
        key = (table, col)
        if key not in cache:
            try:
                cache[key] = any(r[1] == col for r in self.db.execute(
                    f"PRAGMA table_info({table})"))
            except sqlite3.Error:
                cache[key] = False
        return cache[key]

    def _default_origin(self) -> str:
        explicit = getattr(self, "_instance_id", None)
        if explicit is not None and str(explicit) != "":
            if not isinstance(explicit, str):
                raise ValueError(f"实例 instance_id 非法（fail-closed）：{explicit!r}")
            return _validate_origin_id(explicit)
        import node_identity
        resolver = getattr(node_identity, "resolve_instance_id", None)
        value = resolver() if callable(resolver) else node_identity.local_instance_id()
        return _validate_origin_id(value)

    def _origin_for(self, origin_instance: str | None = None) -> str:
        raw = origin_instance if origin_instance not in (None, "") else self._default_origin()
        if not isinstance(raw, str):
            raise ValueError(f"origin_instance 必须是字符串：{raw!r}")
        return _validate_origin_id(raw)

    def _origin_filter(self, table: str,
                       origin_instance: str | None = None) -> tuple[str, tuple]:
        """Composite 表 origin 过滤：缺省本席实例；显式 `'*'` 返回全源零过滤。"""
        if origin_instance == "*" or not self._has_col(table, "origin_instance"):
            return "", ()
        return " AND origin_instance = ?", (self._origin_for(origin_instance),)

    def _exec_write(self, sql, params=(), *, many: bool = False):
        with self._lock:
            def _go():
                cur = (self.db.executemany(sql, params) if many
                       else self.db.execute(sql, params))
                self.db.commit()
                return cur
            return run_write_unit(_go, self.db)

    def close(self) -> None:
        """关闭底层连接（幂等可重入）；不在持锁路径内自锁。"""
        if getattr(self, "_closed", False):
            return
        self._closed = True
        try:
            self.db.close()
        except sqlite3.ProgrammingError:
            pass

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()
        return False

    def add(self, msg: dict, via: str = "inbox") -> bool:
        """INSERT OR IGNORE：QoS1 允许重投，靠消息 id 去重。返回是否是新消息。

        v0.3.6 T1：envelope 带 kind ⇒ 落列；不带（旧发送端/旧信重放）⇒ NULL，
        展示层按 derive_kind 回推。落库不回写——列只存「当时信封里有什么」。

        批33 T1（spec v1.1 契约 2）：静默私信（信封 `wake: false`）落库时
        **强制把 kind 记为 'silent'**（复用既有 kind 列，零 DDL）。这是三处
        过滤（agentd 捎带 / pull 启动重放 / pull 退出附打）的唯一判据来源——
        内存集合跨进程/重启即失效，落库标记才是真值。
        """
        if not isinstance(msg, dict):
            return False
        mid = str(msg.get("id") or "").strip()
        if not mid:
            if via != "result":
                return False
            mid = hashlib.sha256(json.dumps(
                msg, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:32]
        kind = "silent" if msg.get("wake") is False else msg.get("kind")
        params_base = (mid, str(msg.get("ts") or ""), str(msg.get("from") or "?"), msg.get("to"),
                       str(msg.get("body") or ""), msg.get("reply_to"), via, now_iso(),
                       kind, msg.get("from_ns"))
        if self._has_col("messages", "origin_instance"):
            origin = self._origin_for(msg.get("origin_instance"))
            cur = self._exec_write(
                "INSERT OR IGNORE INTO messages"
                " (origin_instance, id, ts, sender, recipient, body, reply_to, via,"
                "  received_at, kind, from_ns) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (origin, *params_base))
        else:
            cur = self._exec_write(
                "INSERT OR IGNORE INTO messages"
                " (id, ts, sender, recipient, body, reply_to, via, received_at, kind, from_ns)"
                " VALUES (?,?,?,?,?,?,?,?,?,?)", params_base)
        return cur.rowcount > 0

    def unread(self, limit: int = 50, origin_instance: str | None = None) -> list[tuple]:
        """未读信件：(id, ts, sender, body, reply_to, received_at, kind)。"""
        with self._lock:
            sql = ("SELECT id, ts, sender, body, reply_to, received_at, kind"
                   " FROM messages WHERE read = 0 AND via = 'inbox'")
            filt, fargs = self._origin_filter("messages", origin_instance)
            sql += filt + " ORDER BY received_at, rowid LIMIT ?"
            return self.db.execute(sql, (*fargs, limit)).fetchall()

    def recent(self, limit: int = 20, origin_instance: str | None = None) -> list[tuple]:
        """只读最近 N 条私信（via='inbox'，含已读；received_at DESC 不回写）。"""
        with self._lock:
            sql = ("SELECT id, ts, sender, body, reply_to, received_at, kind, read"
                   " FROM messages WHERE via = 'inbox'")
            filt, fargs = self._origin_filter("messages", origin_instance)
            sql += filt + " ORDER BY received_at DESC, rowid DESC LIMIT ?"
            return self.db.execute(sql, (*fargs, limit)).fetchall()

    def count_unread(self, origin_instance: str | None = None) -> int:
        with self._lock:
            filt, fargs = self._origin_filter("messages", origin_instance)
            return self.db.execute(
                "SELECT COUNT(*) FROM messages WHERE read = 0 AND via = 'inbox'" + filt,
                fargs).fetchone()[0]

    def lookup(self, msg_id: str, origin_instance: str | None = None) -> tuple | None:
        """按消息 id 查 (sender, reply_to, from_ns)。reply 命令用来确定回给谁。"""
        with self._lock:
            filt, fparams = self._origin_filter("messages", origin_instance)
            row = self.db.execute(
                "SELECT sender, reply_to, from_ns FROM messages WHERE id = ?" + filt,
                (msg_id, *fparams)).fetchone()
            if row is not None:
                return row
            rows = self.db.execute(
                "SELECT id, sender, reply_to, from_ns FROM messages"
                " WHERE id LIKE ? || '%' ESCAPE '\\'" + filt +
                " ORDER BY received_at DESC LIMIT 10",
                (_escape_like(msg_id), *fparams),
            ).fetchall()
        if not rows:
            return None
        if len(rows) > 1:
            ids = [r[0] for r in rows]
            n = max((i for i in range(1, min(map(len, ids)) + 1)
                     if len({x[:i] for x in ids}) == len(ids)), default=min(map(len, ids)))
            cand = "、".join(x[:n] for x in ids)
            raise ValueError(
                f"消息 id 前缀 {msg_id!r} 命中 {len(rows)} 条，无法确定回哪一条：{cand}\n"
                f"  ⇒ 用更长前缀（完整 id 见收信呈递的「完整 id」行）"
            )
        return (rows[0][1], rows[0][2], rows[0][3])

    def mark_read(self, ids: list[str], origin_instance: str | None = None) -> None:
        filt, fargs = self._origin_filter("messages", origin_instance)
        self._exec_write("UPDATE messages SET read = 1 WHERE id = ?" + filt,
                         [(i, *fargs) for i in ids], many=True)

    def mark_delivered(self, ids: list[str], origin_instance: str | None = None) -> None:
        """已打印到 stdout（--deliver / isatty 双判据命中）。

        幂等：WHERE delivered_at IS NULL 不覆盖首次时刻；可选 origin_instance 精确到来源槽。
        """
        if not ids:
            return
        filt, fargs = self._origin_filter("messages", origin_instance)
        self._exec_write("UPDATE messages SET delivered_at = ?"
                         " WHERE id = ? AND delivered_at IS NULL" + filt,
                         [(now_iso(), i, *fargs) for i in ids], many=True)

    def undelivered(self, limit: int = 200, origin_instance: str | None = None) -> list[tuple]:
        """兜底重放源：已落库、未呈递且未进 unread() 的信。"""
        with self._lock:
            sql = ("SELECT id, ts, sender, body, reply_to, received_at, kind"
                   " FROM messages WHERE read = 1 AND delivered_at IS NULL AND via = 'inbox'")
            filt, fargs = self._origin_filter("messages", origin_instance)
            sql += filt + " ORDER BY received_at, rowid LIMIT ?"
            return self.db.execute(sql, (*fargs, limit)).fetchall()

    def count_undelivered(self, origin_instance: str | None = None) -> int:
        """「已读未呈递」计数（口径与 undelivered() 严格一致）。"""
        with self._lock:
            filt, fargs = self._origin_filter("messages", origin_instance)
            return self.db.execute(
                "SELECT COUNT(*) FROM messages"
                " WHERE read = 1 AND delivered_at IS NULL AND via = 'inbox'" + filt,
                fargs).fetchone()[0]

    def mark_all_read(self, origin_instance: str | None = None) -> int:
        """R7：本席实例全库标读（`'*'` 全源）；返回标读条数。"""
        filt, fargs = self._origin_filter("messages", origin_instance)
        cur = self._exec_write("UPDATE messages SET read = 1"
                               " WHERE read = 0 AND via = 'inbox'" + filt, fargs)
        return cur.rowcount

    def since(self, lower: datetime, limit: int = 50,
              origin_instance: str | None = None
              ) -> tuple[list[tuple], int, int, int]:
        """批24 R-2（批60 改 SQL 下推）：`inbox --since` 的唯一可信基准实现。

        语义：
          · 仅以本机 `received_at` 为基准，用 `julianday(received_at)` 按真实时刻比较
            （兼容混排 `+08:00`/`Z`/空格/T 格式，不做字符串字典序比较）；
          · SQL `ORDER BY julianday(received_at) DESC, rowid DESC LIMIT ?` 取最新 N 条后
            在 Python reverse 为时刻正序（同刻按 rowid 正序，与旧实现一致）；
          · 独立聚合 `COUNT(*)` / 条件计数给出截断前 `(total, n_inbox, n_result)`。
        返回 `(rows, total, n_inbox, n_result)`，row 为 9 元组原行形状。
        """
        lower_utc = lower.astimezone(timezone.utc)
        param = lower_utc.isoformat()
        where = " WHERE julianday(received_at) >= julianday(?)"
        with self._lock:
            ofilt, oargs = self._origin_filter("messages", origin_instance)
            where += ofilt
            qparams: list = [param, *oargs]
            agg = self.db.execute(
                f"SELECT COUNT(*), COALESCE(SUM(CASE WHEN via = 'inbox' THEN 1 ELSE 0 END), 0)"
                f" FROM messages{where}", tuple(qparams)).fetchone()
            total = int(agg[0]) if agg else 0
            n_inbox = int(agg[1]) if agg else 0
            rows = self.db.execute(
                "SELECT id, ts, sender, body, reply_to, received_at, read, kind, via"
                f" FROM messages{where}"
                " ORDER BY julianday(received_at) DESC, rowid DESC LIMIT ?",
                tuple([*qparams, int(limit)])).fetchall()
        rows.reverse()
        return list(rows), total, n_inbox, total - n_inbox


def _escape_like(text: str) -> str:
    """LIKE 前缀匹配前转义元字符（acc-l2 P-7：`________` 会匹配任意 8 字符）。

    msg_id 是 uuid4().hex，正常输入不含通配符；但「唯一命中即回信」的承诺
    不能在含元字符输入下变成「回给任意一条」。配合 SQL 里的 ESCAPE '\\'。
    """
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
