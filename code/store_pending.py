"""存储面：pending_outbox 发信记账与两阶段/人工核销 mixin（批60 自 common_store 拆出）。

由 `common_store.Store` 继承组合；方法体与原实现逐字一致，零对外行为变化。
"""
from __future__ import annotations

from datetime import datetime, timezone

from common_config import now_iso


class StorePendingMixin:

    def record_pending(self, msg_id: str, recipient: str, body: str,
                       sent_at: str | None = None,
                       explicit_self: bool = False,
                       kind: str | None = None,
                       origin_instance: str | None = None) -> None:
        """发信方写入一条待确认记录。

        批9 修复令③：explicit_self=True 仅当 send --to self（dest_to 字面
        "self"）路径——落 explicit=1；隐式自发自收（位置 to 恰为 own id）
        保持缺省 False（explicit=0）。pull/agentd 台账钥匙判据据此收窄，
        防自激护栏不被隐式路径击穿。

        F1（v0.3.2）：随记必写 full_body（正文全文）——outbox 子命令的验收口径；
        body_snippet 保留原 60 字截断（webui 聚合与 pending 警告文案沿用，不动）。

        D-D（v0.3.3 修复批）：INSERT OR REPLACE → UPSERT。REPLACE 整行重写会把
        ack 已置上的 confirmed_at 抹回 NULL ⇒ 记账一旦提前（先记后发），抢跑
        闭合的回执会被后到的记账抹掉（coord dd_race_probe 四态实测：只提前
        记账不修本语句，5/5 仍不闭）。DO UPDATE 只刷新内容列，**不动
        confirmed_at / warned_at**——闭合态只由配对通道写。
        P3-3（exp 126c3122 / 主裁 c5a7b6b4 裁定：注明不改行为）：sent_at 会随
        冲突刷新——正常路径 msg_id 每信新生成（uuid），冲突仅出现于显式复用
        id 的边角，账龄实际不受影响；coord 探针口径不刷 sent_at，两口径在
        正常路径等价，留作后续统一议题。

        批24 R-1（T1）：`kind` 记录出信来源——CLI `send`（含扇出/跨 ns）与
        面板发信落 `'notice'`，`cmd_reply` 落 `'reply'`；旧账保持 NULL。
        `outbox --unreplied` 据 `kind='reply'` 过滤「回信自身」（回信通常不
        期待再被回票，不过滤会把全部历史 reply 永久挂在未回票视图里）。
        """
        if self._has_col("pending_outbox", "origin_instance"):
            origin = self._origin_for(origin_instance)
            self._exec_write(
                "INSERT INTO pending_outbox"
                " (origin_instance, msg_id, recipient, body_snippet, full_body,"
                "  sent_at, explicit, kind)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(origin_instance, msg_id) DO UPDATE SET"
                "   recipient = excluded.recipient,"
                "   body_snippet = excluded.body_snippet,"
                "   full_body = excluded.full_body,"
                "   sent_at = excluded.sent_at,"
                "   explicit = excluded.explicit,"
                "   kind = COALESCE(excluded.kind, pending_outbox.kind)",
                (origin, msg_id, recipient, (body or "")[:60], body,
                 sent_at or now_iso(), 1 if explicit_self else 0, kind))
        else:
            self._exec_write(
                "INSERT INTO pending_outbox"
                " (msg_id, recipient, body_snippet, full_body, sent_at, explicit, kind)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(msg_id) DO UPDATE SET"
                "   recipient = excluded.recipient,"
                "   body_snippet = excluded.body_snippet,"
                "   full_body = excluded.full_body,"
                "   sent_at = excluded.sent_at,"
                "   explicit = excluded.explicit,"
                "   kind = COALESCE(excluded.kind, pending_outbox.kind)",
                (msg_id, recipient, (body or "")[:60], body,
                 sent_at or now_iso(), 1 if explicit_self else 0, kind))

    def delete_pending(self, msg_id: str, origin_instance: str | None = None) -> int:
        """D-D 幻影清理：publish 失败/超时路径删掉刚预记的 pending。

        只删未闭合行（confirmed_at/settle_at 皆空）：wait_for_publish 超时
        ≠ broker 未收到——若回执竟已到达并闭合，那条账是送达证据，保留不删。
        返回删除条数（0=行不存在或已闭合）。
        """
        ofilt, oargs = self._origin_filter("pending_outbox", origin_instance)
        cur = self._exec_write(
            "DELETE FROM pending_outbox WHERE msg_id = ?" + ofilt +
            " AND confirmed_at IS NULL AND settle_at IS NULL", (msg_id, *oargs))
        return cur.rowcount

    def confirm_pending(self, msg_ids: list[str],
                        origin_instance: str | None = None) -> int:
        """标记回执确认（收到 reply_to 或 results ack 时调用）。返回确认条数。"""
        if not msg_ids:
            return 0
        ofilt, oargs = self._origin_filter("pending_outbox", origin_instance)
        cur = self._exec_write(
            "UPDATE pending_outbox SET confirmed_at = ?"
            " WHERE msg_id = ?" + ofilt + " AND confirmed_at IS NULL",
            [(now_iso(), m, *oargs) for m in msg_ids], many=True)
        return cur.rowcount

    def mark_replied(self, pairs: list[tuple[str, str]],
                     origin_instance: str | None = None) -> int:
        """批24 R-1（T1）：写入业务回票两阶段状态（真实回信到达时调用）。

        pairs = [(原信 msg_id, 回信 msg_id), ...]。语义（spec §四 T1 口径 2）：
          · `replied_at` 记**首次**真实业务回信到达时刻（COALESCE 首写不覆盖）；
          · `reply_msg_id` 记首封回信 id（同理首写不覆盖）；
          · 同时补写 `confirmed_at`（COALESCE——回信到达本身即送达证据）；
          · **不过滤 settle_at**：晚到 reply 即使在人工核销之后也照写 replied_at，
            保留「人闭之后机器才回票」的审计痕（三通道独立、互不覆写）。
        与 `confirm_pending` 的分工：本方法只由收信端对 `replied_ids_from()`
        （via='inbox' 且 `reply_to` 非空、body 非 `ack:` 前缀）的真实业务回信
        调用；results/sync-result 的 ack 只走 `confirm_pending`，绝不写
        `replied_at`。
        幂等：QoS1 重投/重复调用不改变首次时刻与首封 id。返回受影响行数。
        """
        if not pairs:
            return 0
        ts = now_iso()
        ofilt, oargs = self._origin_filter("pending_outbox", origin_instance)
        cur = self._exec_write("UPDATE pending_outbox SET"
                               " replied_at = COALESCE(replied_at, ?),"
                               " reply_msg_id = COALESCE(reply_msg_id, ?),"
                               " confirmed_at = COALESCE(confirmed_at, ?)"
                               " WHERE msg_id = ?" + ofilt,
                               [(ts, rid or None, ts, orig, *oargs)
                                for orig, rid in pairs], many=True)
        return cur.rowcount

    def pending_row(self, msg_id: str,
                    origin_instance: str | None = None) -> tuple | None:
        """批9 R-6（P1-F/K）+修复令③：台账钥匙查询——按 msg_id 查 pending_outbox 行。

        返回 (recipient, confirmed_at, explicit) 或 None（无账）。
        收信端 self-mail 放行判据消费：
          · None                          ⇒ msg_id 不在本席台账（隐式/伪造）⇒ drop；
          · recipient != self             ⇒ 他人回放发给他的 msg_id（P1-K 回放洞）⇒ drop；
          · recipient == self 且 explicit=1 ⇒ 显式 self 信命中 ⇒ 放行+confirm_pending；
          · recipient == self 且 explicit≠1 ⇒ 隐式自发自收 ⇒ 照旧 drop（修复令③）。
        explicit 列 NULL（旧账/0.5.x 记录）视作 0。
        只读查询，不触 confirmed_at。
        """
        with self._lock:
            ofilt, oargs = self._origin_filter("pending_outbox", origin_instance)
            row = self.db.execute(
                "SELECT recipient, confirmed_at, explicit FROM pending_outbox"
                " WHERE msg_id = ?" + ofilt, (msg_id, *oargs)).fetchone()
        return (row[0], row[1], row[2] or 0) if row is not None else None

    def settle_pending(self, msg_ids: list[str], evidence: str,
                       *, require_replied: bool = True,
                       origin_instance: str | None = None
                       ) -> tuple[list[str], list[str]]:
        """凭证式人工核销（v0.3.3 交付物 3）：核销 pending_outbox 的未闭合旧账。

        写 settle_at / settle_evidence / settle_source='cli-settle' 三列。
        ⚠️ **不动 confirmed_at**——confirmed_at 是「对方回执到达」的机器配对通道
        专属字段；人工核销走独立通道，两种闭合在账上永久可分辨（审计判据：
        这条账是机制闭的还是人闭的、凭的什么）。未闭合判定的消费端
        （get_unconfirmed_pending / outbox 缺省视图 / webui 计数）统一加
        `settle_at IS NULL`。

        批24 R-1（T1，D-1(e) 锁定）：两阶段拆分后「已送达未回票」也是合法待
        核销态——skip 条件改为「不存在 / 已 settle / 已回票」；已回票行由机制
        闭合，人工再核销无意义（跳过）。`require_replied=False` 供 `settle --db`
        面对**缺 replied_at 列的旧库**回落旧判据（`confirmed_at` 非空 ⇒ 跳过），
        保证旧库上不抛 `OperationalError`。
        仍**绝不动** confirmed_at / replied_at 两列。

        幂等：已 settle 或已回票的行不重写，进 skipped 返回。
        返回 (cleared_ids, skipped_ids)。
        """
        if not msg_ids:
            return [], []
        ts = now_iso()
        cleared: list[str] = []
        skipped: list[str] = []
        with self._lock:
            cols = {r[1] for r in self.db.execute(
                "PRAGMA table_info(pending_outbox)")}
            use_replied = require_replied and "replied_at" in cols
            ofilt, oargs = self._origin_filter("pending_outbox", origin_instance)
            for m in msg_ids:
                if use_replied:
                    row = self.db.execute(
                        "SELECT confirmed_at, settle_at, replied_at"
                        " FROM pending_outbox WHERE msg_id = ?" + ofilt,
                        (m, *oargs)).fetchone()
                    if row is None or row[1] is not None or row[2] is not None:
                        skipped.append(m)   # 不存在 / 人工已闭 / 已回票
                        continue
                else:
                    row = self.db.execute(
                        "SELECT confirmed_at, settle_at"
                        " FROM pending_outbox WHERE msg_id = ?" + ofilt,
                        (m, *oargs)).fetchone()
                    if row is None or row[0] is not None or row[1] is not None:
                        skipped.append(m)   # 不存在 / 机器已闭（旧库回落判据）/ 人工已闭
                        continue
                self.db.execute(
                    "UPDATE pending_outbox"
                    " SET settle_at = ?, settle_evidence = ?, settle_source = 'cli-settle'"
                    " WHERE msg_id = ?" + ofilt, (ts, evidence, m, *oargs))
                cleared.append(m)
            self._commit()
        return cleared, skipped

    def get_unconfirmed_pending(self, warn_after_seconds: float = 600.0,
                                origin_instance: str | None = None) -> list[tuple]:
        """查超时未确认且未警告过的 pending。

        返回 [(msg_id, recipient, body_snippet, sent_at, elapsed_seconds)]

        v0.3.3：settle_at IS NULL——人工凭证核销的账不再进超时提醒（闭合通道
        独立于 confirmed_at，但消费端同样视为已闭）。
        批32 T3：kind='fyi'（无需回票）一并排除。
        """
        now_dt = datetime.now(timezone.utc).astimezone()
        with self._lock:
            ofilt, oargs = self._origin_filter("pending_outbox", origin_instance)
            rows = self.db.execute(
                "SELECT msg_id, recipient, body_snippet, sent_at"
                " FROM pending_outbox"
                " WHERE confirmed_at IS NULL AND warned_at IS NULL"
                " AND settle_at IS NULL"
                " AND COALESCE(kind, '') != 'fyi'" + ofilt +
                " ORDER BY sent_at", oargs
            ).fetchall()
        out = []
        for mid, rec, snip, sat in rows:
            try:
                s_dt = datetime.fromisoformat(sat)
                diff = (now_dt - s_dt).total_seconds()
                if diff >= warn_after_seconds:
                    out.append((mid, rec, snip, sat, diff))
            except (ValueError, TypeError):
                continue
        return out

    def pending_open(self, origin_instance: str | None = None) -> tuple[int, float | None]:
        """v0.3.6 T2：未闭合出信的「常驻总数 + 最老账龄」——官方口径的唯一机器入口。

        返回 (N, oldest_age_seconds)；N=0 时 oldest=None。
        口径（spec 钉死，三席同证）：`confirmed_at IS NULL AND settle_at IS NULL`
        ——与 `get_unconfirmed_pending`（减去 warned 过滤）、`outbox` 缺省视图、
        webui `Gateway.pending_open()` **同源**，不新增第四种口径。
        settled-but-unconfirmed（已人工核销但 ack 未回）一律不计入 N。
        批32 T3：kind='fyi'（无需回票）亦不计入。
        """
        with self._lock:
            ofilt, oargs = self._origin_filter("pending_outbox", origin_instance)
            rows = self.db.execute(
                "SELECT sent_at FROM pending_outbox"
                " WHERE confirmed_at IS NULL AND settle_at IS NULL"
                " AND COALESCE(kind, '') != 'fyi'" + ofilt +
                " ORDER BY sent_at", oargs
            ).fetchall()
        n = len(rows)
        if n == 0:
            return 0, None
        now_dt = datetime.now(timezone.utc).astimezone()
        oldest: float | None = None
        for (sat,) in rows:
            try:
                diff = (now_dt - datetime.fromisoformat(sat)).total_seconds()
            except (ValueError, TypeError):
                continue
            if oldest is None or diff > oldest:
                oldest = diff
        return n, oldest

    def mark_pending_warned(self, msg_ids: list[str],
                            origin_instance: str | None = None) -> None:
        """标记已输出超时警告，防重复轰炸。"""
        if not msg_ids:
            return
        ofilt, oargs = self._origin_filter("pending_outbox", origin_instance)
        self._exec_write(
            "UPDATE pending_outbox SET warned_at = ?"
            " WHERE msg_id = ?" + ofilt,
            [(now_iso(), m, *oargs) for m in msg_ids], many=True)

    def clean_expired_pending(self, keep_days: float = 7.0,
                              origin_instance: str | None = None) -> int:
        """janitor 出清：清理已机器闭且超 1 天的记录，或超 keep_days 的陈旧未闭记录。

        v0.3.3：人工凭证核销（settle_at 非空）的行**一律保留**——凭证侧档必须
        比机器闭的账活得更久，否则事后审计无从查证「当时凭什么核的」（P3-2 更正：
        旧 docstring 误写「已核销且超 1 天仍可清」，与 SQL 的 settle_at IS NULL
        双条件矛盾，以 SQL 为准）。settle 行只随整库轮换退场，不出清。

        小修④（v0.3.4，exp 实测隔离库 deleted=1）：keep_days 下限校验——
        负值会让 SQL 的「sent_at 比 keep_days 天更旧」条件恒真（julianday 差
        > 负数 ⇒ 全部命中），**未闭合的账被整表删光**（受害者连超时提醒都
        失去）。面板 --prune-window 已有 ≥1 护栏，此为 Store 直调路径的缺口；
        护栏放在方法本体（纵深防御：janitor/直调/未来调用方同口径），
        ≤0 一律 ValueError 显式拒绝——前提不成立必须显式失败（判据页）。

        ⭐ 批16 T1（R-1）**未迁移旧库降级**（D-13 方案② + 两级判据）：
        janitor 对他席库改用 `Store(migrate=False)` 后，他席库可能仍是**未迁移
        旧 schema**。而主 SQL 的 WHERE 引用 `settle_at`——那是
        `_ensure_settle_columns` 运行时 ALTER 加的列（不在 CREATE TABLE 里）。
        在无该列的库上执行主 SQL ⇒ `OperationalError: no such column: settle_at`
        ⇒ 被 janitor 的 `except Exception: pass` 吞掉 ⇒ **pending 清理静默永久失效**。

        故此处探**两级**条件（缺一不可）：
          ① `has_pending_table` —— `pending_outbox` 表是否存在；
          ② `has_settle_column` —— `settle_at` 列是否存在。
        三态处置：
          · 无表            ⇒ 直接返回 0（无从清理，非错误）
          · 有表 + 无 settle ⇒ 降级 SQL（不引用 settle_at）
          · 有表 + 有 settle ⇒ 主 SQL（现有语义，settle 行保留）

        ⭐ 批24 R-1（T1）再扩一态：新增 `replied_at` 列后，「有 settle、无
        replied」成为 **v0.7.3 存量库与 `b16_t1_r2_verify.py` leg2③** 的新中间
        态（janitor 跨席巡检的常态面）。若新主 SQL 直接引用 `replied_at`，该态
        上 `OperationalError` 会被 janitor 的 `except Exception: pass` 吞掉 ⇒
        pending 清理**静默永久失效**。故判据扩展为四态（表 → settle → replied）：
          · 无表 ⇒ 返回 0；
          · 无 settle ⇒ 旧降级 SQL；
          · 有 settle 无 replied ⇒ 次降级 SQL（旧主 SQL 语义，不引用新列）；
          · 全列 ⇒ 新主 SQL：已回票超 1 天可清；仅送达未回票保留至 keep_days；
            settle 行永不清（凭证侧档保留）。

        ⚠️ 为什么必须探「表在否」而不只探「列在否」：`PRAGMA table_info(<不存在
        的表>)` **静默返回空集合**（不报错），只探列会被误判为「无 settle 列
        ⇒ 走降级 SQL」，随后降级 SQL 抛 `no such table` 又被吞 ⇒ 日志会误报
        「清理 0 条」而不是「跳过」。

        ⚠️ 降级 SQL 与主 SQL 的语义差（D-13 必答）：降级 SQL 不引用 `settle_at`，
        因此**无法区分人工核销的 settle 行**——但旧库无 `settle_at` 列 ⇒
        该库**不可能存在 settle 数据**（列都没有）⇒ 全量按「机器核销口径」处理，
        **不存在误清人工核销行的可能**。这不是漏判，是旧库语义使然。
        """
        if keep_days <= 0:
            raise ValueError(
                f"keep_days 必须为正数（当前 {keep_days!r}）："
                "负值/零会使出清条件恒真，未闭合的 pending 将被整表误删")
        with self._lock:
            # 四态判据（批24 R-1）：表在否 → settle 列 → replied 列。顺序不可换。
            tables = {r[0] for r in self.db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
                " AND name='pending_outbox'")}
            if not tables:
                return 0        # 无表：无从清理（不是错误，也不该记作「清理 0 条」）
            cols = {r[1] for r in self.db.execute(
                "PRAGMA table_info(pending_outbox)")}
            has_settle = "settle_at" in cols
            has_replied = "replied_at" in cols
            ofilt, oargs = self._origin_filter("pending_outbox", origin_instance)
            if has_replied:
                # 新主 SQL：已回票超 1 天可清；仅送达未回票保留至 keep_days；
                # settle 行永不清（凭证侧档保留）。
                cur = self.db.execute(
                    "DELETE FROM pending_outbox WHERE ("
                    " (replied_at IS NOT NULL AND settle_at IS NULL"
                    "  AND (julianday('now') - julianday(replied_at)) > 1.0)"
                    " OR (settle_at IS NULL"
                    "  AND (julianday('now') - julianday(sent_at)) > ?))" + ofilt,
                    (keep_days, *oargs),
                )
            elif has_settle:
                # 次降级 SQL（v0.7.3 存量库 / b16 leg2③）：有 settle 无 replied，
                # 无法区分「已回票」⇒ 保持旧主 SQL 语义（confirmed>1d 可清），
                # 绝不引用 replied_at。
                cur = self.db.execute(
                    "DELETE FROM pending_outbox WHERE ("
                    " (confirmed_at IS NOT NULL AND settle_at IS NULL"
                    "  AND (julianday('now') - julianday(confirmed_at)) > 1.0)"
                    " OR ((julianday('now') - julianday(sent_at)) > ?"
                    "  AND settle_at IS NULL))" + ofilt,
                    (keep_days, *oargs),
                )
            else:
                # 降级 SQL：旧库无 settle 概念 ⇒ 全量按机器核销口径（见 docstring）。
                cur = self.db.execute(
                    "DELETE FROM pending_outbox WHERE ("
                    " (confirmed_at IS NOT NULL"
                    "  AND (julianday('now') - julianday(confirmed_at)) > 1.0)"
                    " OR ((julianday('now') - julianday(sent_at)) > ?))" + ofilt,
                    (keep_days, *oargs),
                )
            self._commit()
            return cur.rowcount
