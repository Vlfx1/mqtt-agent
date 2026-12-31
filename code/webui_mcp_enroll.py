"""批39 T1：云端 Remote MCP 机器自助准入（纯内存待准入队列）。

边界（spec §三 T1 / D-1=A / D-2=A）：
  · 纯内存，挂 `gw.mcp_enroll`；401 路径绝不写磁盘或 SQLite；
  · 仅当请求同时携带合法 64-hex Bearer 与合法 `X-MCP-Machine` 时才尝试入队；
  · 队列按 `machine.lower()` 唯一，先到先得；同 `(machine, digest)` 幂等刷新
    `attempts`/`last_seen_at`，TTL 从 `first_seen` 固定 `monotonic()` 计时、
    **绝不续期**；同机不同 token 静默忽略；同 token 拒绑不同机；
  · 单 IP 限速（有界 LRU ≤1024 桶，仅新槽计数）；容量 16，满则拒新（不驱逐）；
  · 未授权审计按 remote 60s 节流；入队只在首次记一行 `audit_mcp`，零明文/哈希。

批40 R-3（L-79 S1）：
  · `record()` 零 IO 内存判定先行，其后以**不扣槽**的 IP peek 短路读盘——
    幂等刷新/冲突/绑机/容量满既不读盘也不受限速影响；
  · `_revoked` 有界（cap=64、TTL=24h，均可注入），超限按最老时间戳淘汰。
"""
from __future__ import annotations

import hmac
import secrets
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from common_config import now_iso
from webui_auth import _token_id
from webui_mcp_auth import (_MACHINE_RE, _bearer, _digest, _load_tokens,
                            audit_mcp)
from v2_contract import V2_RATE_LIMIT_POLICY

_P_POL = V2_RATE_LIMIT_POLICY["mcp_enroll_pending"]
_IP_POL = V2_RATE_LIMIT_POLICY["mcp_enroll_ip"]
_DEN_POL = V2_RATE_LIMIT_POLICY["mcp_enroll_denied"]

_PENDING_CAP = int(_P_POL["capacity"])
_PENDING_TTL_S = float(_P_POL["ttl_s"])
_IP_LIMIT = int(_IP_POL["limit"])
_IP_WINDOW_S = float(_IP_POL["window_s"])
_MAX_IP_BUCKETS = int(_DEN_POL["max_buckets"])
_DENIED_WINDOW_S = float(_DEN_POL["window_s"])
_MAX_DENIED_BUCKETS = int(_DEN_POL["max_buckets"])
_REVOKED_CAP = 64
_REVOKED_TTL_S = 86400.0


def _iso_after(seconds: float) -> str:
    return (datetime.now(timezone.utc).astimezone()
            + timedelta(seconds=float(seconds))).isoformat(timespec="seconds")


class McpEnrollStore:
    """进程内待准入队列；所有公开方法线程安全（单 `threading.Lock`）。"""

    def __init__(self, *, cap: int = _PENDING_CAP, ttl_s: float = _PENDING_TTL_S,
                 ip_limit: int = _IP_LIMIT, ip_window_s: float = _IP_WINDOW_S,
                 max_ip_buckets: int = _MAX_IP_BUCKETS,
                 clock=time.monotonic,
                 revoked_cap: int = _REVOKED_CAP,
                 revoked_ttl_s: float = _REVOKED_TTL_S, now_fn=None):
        self.cap = int(cap)
        self.ttl_s = float(ttl_s)
        self.ip_limit = int(ip_limit)
        self.ip_window_s = float(ip_window_s)
        self.max_ip_buckets = int(max_ip_buckets)
        self.revoked_cap = int(revoked_cap)
        self.revoked_ttl_s = float(revoked_ttl_s)
        self._clock = clock
        self._revoked_clock = now_fn or clock
        self._lock = threading.Lock()
        self._items: dict[str, dict] = {}       # pending_id -> item
        self._by_machine: dict[str, str] = {}   # machine.lower() -> pending_id
        self._ip: dict[str, list] = {}          # remote -> [window_start, count]
        self._revoked: dict[str, float] = {}    # machine.lower() -> mono
        self._denied: dict[str, float] = {}     # remote -> last audit mono

    # ---------------------------------------------------------------- 内部
    def _evict_expired(self, now_mono: float) -> None:
        dead = [pid for pid, it in self._items.items()
                if it["expires_mono"] <= now_mono]
        for pid in dead:
            item = self._items.pop(pid, None)
            if item is not None:
                self._by_machine.pop(item["machine"].lower(), None)

    def _touch_ip(self, remote: str, now_mono: float) -> list:
        key = str(remote or "?")
        bucket = self._ip.pop(key, None)
        if bucket is None:
            if len(self._ip) >= self.max_ip_buckets:
                self._ip.pop(next(iter(self._ip)), None)   # 逐出最久未用
            bucket = [now_mono, 0]
        self._ip[key] = bucket                              # 移到队尾=最近使用
        return bucket

    def _allow_ip(self, remote: str, now_mono: float) -> bool:
        bucket = self._touch_ip(remote, now_mono)
        if now_mono - bucket[0] >= self.ip_window_s:
            bucket[0] = now_mono
            bucket[1] = 0
        if bucket[1] >= self.ip_limit:
            return False
        bucket[1] += 1
        return True

    def _ip_exhausted(self, remote: str, now_mono: float) -> bool:
        """不扣槽的限速 peek：桶在窗内且已满 ⇒ True（不动 LRU、不计数）。

        批42 T2（V-2-3）：调用方**在锁外**调本函数（`record` 在 `_quick` 出锁后
        用它短路读盘）。这里读 `self._ip` 不加锁是刻意的：CPython 下 dict 取值
        原子（无结构变更时），且本函数只读不写；最坏竞态是「刚被别的线程扣满」
        与「恰好读旧值」——前者只让我们多读一次盘，后者只是延后一拍限速，
        两者都不会破坏 `ip_limit` 的上界（真正的扣槽在 `_allow_ip` 的锁内）。
        因此**不要**为它加锁：锁内读盘会与 `record` 的短事务争锁，得不偿失。
        """
        bucket = self._ip.get(str(remote or "?"))
        return (bucket is not None
                and now_mono - bucket[0] < self.ip_window_s
                and bucket[1] >= self.ip_limit)

    def _quick(self, lowered: str, raw: str, now_mono: float,
               now_text: str):
        """零 IO 内存判定（须持锁）：命中返回原因串，可入队则返回 None。"""
        self._evict_expired(now_mono)
        pid = self._by_machine.get(lowered)
        if pid is not None:
            item = self._items.get(pid)
            if item is not None:
                if hmac.compare_digest(_digest(item["salt"], raw),
                                       item["sha256"]):
                    item["attempts"] += 1
                    item["last_seen_at"] = now_text
                    return "refreshed"     # TTL 不续期
                return "conflict"          # 同机不同 token：静默忽略
            self._by_machine.pop(lowered, None)
        for other in self._items.values():
            if hmac.compare_digest(_digest(other["salt"], raw),
                                   other["sha256"]):
                return "token-bound"       # 同 token 拒绑不同机
        if len(self._items) >= self.cap:
            return "full"                  # 不驱逐未过期项
        return None

    def _was_revoked(self, lowered: str, now_mono: float) -> bool:
        ts = self._revoked.get(lowered)
        return ts is not None and now_mono - ts < self.revoked_ttl_s

    def _sweep_revoked(self, now_mono: float) -> None:
        """过期标记清除 + 超限按最老时间戳淘汰（须持锁，`mark_revoked` 内调用）。"""
        for key, ts in list(self._revoked.items()):
            if now_mono - ts >= self.revoked_ttl_s:
                self._revoked.pop(key, None)
        while len(self._revoked) > self.revoked_cap:
            self._revoked.pop(min(self._revoked, key=self._revoked.get), None)

    @staticmethod
    def _public(item: dict) -> dict:
        return {k: item[k] for k in (
            "pending_id", "machine", "token_id", "remote", "first_seen_at",
            "last_seen_at", "expires_at", "attempts", "recently_revoked")}

    # ---------------------------------------------------------------- 入队
    def record(self, data_dir, headers, remote: str) -> str:
        """尝试入队；返回值仅供服务端日志/测试，绝不进入 HTTP 响应。"""
        raw = _bearer(headers)
        if raw is None:
            return "no-token"
        machine = str(headers.get("X-MCP-Machine") or "").strip()
        if not _MACHINE_RE.fullmatch(machine):
            return "bad-machine"
        lowered = machine.lower()
        now_mono = self._clock()
        now_text = now_iso()
        with self._lock:
            early = self._quick(lowered, raw, now_mono, now_text)
        if early is not None:
            return early
        if self._ip_exhausted(remote, now_mono):  # 桶满 ⇒ 短路读盘
            return "rate-limited"
        tokens = _load_tokens(Path(data_dir))
        if tokens is None:                     # 凭据表损坏：fail-closed 不入队
            return "corrupt"
        for rec in tokens["tokens"]:
            if rec["machine"].lower() == lowered:
                return "exists"
        with self._lock:                       # 锁已释放过 ⇒ 内存判定须复核
            early = self._quick(lowered, raw, now_mono, now_text)
            if early is not None:
                return early
            if not self._allow_ip(remote, now_mono):
                return "rate-limited"
            salt = secrets.token_hex(16)
            item = {
                "pending_id": secrets.token_hex(8),
                "machine": machine,
                "salt": salt,
                "sha256": _digest(salt, raw),
                "token_id": _token_id(raw),
                "remote": str(remote or "?"),
                "first_seen_at": now_text,
                "last_seen_at": now_text,
                "expires_at": _iso_after(self.ttl_s),
                "expires_mono": now_mono + self.ttl_s,
                "attempts": 1,
                "recently_revoked": self._was_revoked(lowered, self._revoked_clock()),
            }
            self._items[item["pending_id"]] = item
            self._by_machine[lowered] = item["pending_id"]
        audit_mcp(machine, item["token_id"], "", "mcp", "enroll_pending",
                  remote=str(remote or "?"), http_status=401)
        return "pending"

    # ---------------------------------------------------------------- 查询/审批
    def snapshot(self) -> dict:
        now_mono = self._clock()
        with self._lock:
            self._evict_expired(now_mono)
            items = [self._public(it) for it in self._items.values()]
        return {"cap": self.cap, "ttl_s": int(self.ttl_s), "items": items}

    def pop_for_approve(self, pending_id: str):
        now_mono = self._clock()
        with self._lock:
            self._evict_expired(now_mono)
            item = self._items.pop(str(pending_id or ""), None)
            if item is None:
                return None
            self._by_machine.pop(item["machine"].lower(), None)
            return item

    def restore(self, item: dict | None) -> None:
        """写盘失败回滚：仅当同机/同 id 未被新条目占用时放回（不丢唯一副本）。"""
        if not isinstance(item, dict) or not item.get("pending_id"):
            return
        now_mono = self._clock()
        with self._lock:
            if item["expires_mono"] <= now_mono:
                return
            lowered = item["machine"].lower()
            if lowered in self._by_machine or item["pending_id"] in self._items:
                return
            self._items[item["pending_id"]] = item
            self._by_machine[lowered] = item["pending_id"]

    def reject(self, pending_id: str):
        return self.pop_for_approve(pending_id)

    def clear_machine(self, machine: str) -> None:
        """签发/轮换/重命名成功：清同名 pending 与最近吊销标记。"""
        lowered = str(machine or "").strip().lower()
        if not lowered:
            return
        with self._lock:
            pid = self._by_machine.pop(lowered, None)
            if pid is not None:
                self._items.pop(pid, None)
            self._revoked.pop(lowered, None)

    def mark_revoked(self, machine: str) -> None:
        """吊销/被改名成功：清同名 pending，记最近标记（旧客户端再入队 UI 标红）。"""
        lowered = str(machine or "").strip().lower()
        if not lowered:
            return
        with self._lock:
            now_mono = self._revoked_clock()
            self._sweep_revoked(now_mono)
            pid = self._by_machine.pop(lowered, None)
            if pid is not None:
                self._items.pop(pid, None)
            self._revoked[lowered] = now_mono
            while len(self._revoked) > self.revoked_cap:
                self._revoked.pop(min(self._revoked, key=self._revoked.get), None)

    # ---------------------------------------------------------------- 审计节流
    def should_audit_denied(self, remote: str) -> bool:
        now_mono = self._clock()
        key = str(remote or "?")
        with self._lock:
            last = self._denied.pop(key, None)
            if last is not None and now_mono - last < _DENIED_WINDOW_S:
                self._denied[key] = last       # 保持最近使用顺序
                return False
            if len(self._denied) >= _MAX_DENIED_BUCKETS:
                self._denied.pop(next(iter(self._denied)), None)
            self._denied[key] = now_mono
            return True
