"""出清（prune）—— 把「长期没上线」的 agent 的配置与数据按策略处理。

## 为什么必须显式触发

「死亡」= status retained 过期（默认 24h 没心跳）。它只表示**一段时间没上线**，
不等于「废弃」：agent 可能只是放假三天。若在启动时自动删，会：

  · 把还在用的 agent 身份删掉
  · 留下没有配置指向的**孤儿收件箱**（数据在磁盘上但没人找得到）

所以本模块**只由 `agentc prune` 显式调用**，agentd 启动时一概不动文件。

## 三种策略

  none    （默认）只报告，不动任何文件
  archive 把配置与该 agent 的数据目录整体移到 <home>/_stale/ 下，可找回
  delete  彻底删除配置 + 数据目录（inbox.db / 日志 / payload），不可恢复

## 「数据」包括什么

配置只是入口；真正的内容是 `<home>/agents/<ns>/<id>/` 下的东西：

  inbox.db            收件箱（含未读消息）
  agentd.log          日志
  session.fingerprint 会话指纹
  wake-*.json         唤醒 payload

⚠️ **两者必须一起处理**：只删配置会留下孤儿数据，只删数据会让配置指向不存在的收件箱。
"""

from __future__ import annotations

import shutil
import time
from dataclasses import dataclass
from pathlib import Path

from common_config import Config, load_config


@dataclass
class Candidate:
    """一个待出清的 agent。"""
    config_path: Path
    agent_id: str
    namespace: str
    data_dir: Path
    status: str                # online / offline / dead / missing
    last_seen: str | None      # status 里的时间戳（有就填）
    unread: int                # 收件箱未读数（读不到算 -1）
    idle_days: float | None    # 距上次活跃的天数（估算）


def collect_candidates(config_paths: list[Path], *, probe) -> list[Candidate]:
    """收集所有配置文件对应的状态。

    `probe` = 形如 (namespace) -> {agent_id: status_dict} 的批量探测函数；
              由调用方提供，避免本模块依赖 MQTT 细节。
    """
    out: list[Candidate] = []
    cache: dict[str, dict] = {}
    for p in config_paths:
        try:
            cfg = load_config(str(p), mkdir=False,
                              resolve_broker=False)  # 只读列举，不建空数据目录
        except Exception:                       # noqa: BLE001 - 坏配置也列出来
            out.append(Candidate(p, "?", "?", Path(), "invalid", None, -1, None))
            continue
        ns = cfg.namespace
        if ns not in cache:
            cache[ns] = probe(ns) or {}
        st = cache[ns].get(cfg.agent_id) or {}
        status = st.get("status") or "missing"
        last_seen = st.get("timestamp")
        unread = _count_unread(cfg)
        idle = _idle_days(cfg, last_seen)
        out.append(Candidate(p, cfg.agent_id, ns, cfg.data_dir,
                             status, last_seen, unread, idle))
    return out


def _count_unread(cfg: Config) -> int:
    try:
        import sqlite3
        db = sqlite3.connect(f"file:{cfg.inbox_db().as_posix()}?mode=ro",
                             uri=True, timeout=2)
        try:
            return db.execute(
                "select count(*) from messages where read=0 and via='inbox'"
            ).fetchone()[0]
        finally:
            db.close()
    except Exception:                           # noqa: BLE001
        return -1


def _idle_days(cfg: Config, last_seen: str | None) -> float | None:
    """估算闲置天数：优先用 status 时间戳，其次用本地数据目录的 mtime。"""
    if last_seen:
        try:
            from datetime import datetime
            ts = datetime.fromisoformat(last_seen)
            return (time.time() - ts.timestamp()) / 86400
        except (ValueError, TypeError):
            pass
    try:
        return (time.time() - cfg.data_dir.stat().st_mtime) / 86400
    except OSError:
        return None


def apply(cand: Candidate, policy: str, *, home: Path, dry_run: bool) -> str:
    """按策略处理一个候选。返回一句人类可读的描述。"""
    if policy == "none":
        return "保留（策略 none）"

    if policy == "archive":
        from common_config import _validate_agent_id
        try:
            aid_dir = _validate_agent_id(str(cand.agent_id))
        except ValueError:
            aid_dir = slug(cand.agent_id)
        dest = home / "_stale" / slug(cand.namespace) / aid_dir
        if dry_run:
            return f"将归档到 {dest}"
        dest.parent.mkdir(parents=True, exist_ok=True)
        moved = []
        if cand.data_dir.is_dir():
            if dest.exists():
                shutil.rmtree(dest, ignore_errors=True)
            shutil.move(str(cand.data_dir), str(dest))
            moved.append("数据目录")
        dest.mkdir(parents=True, exist_ok=True)
        shutil.copy2(cand.config_path, dest / cand.config_path.name)
        moved.append("配置")
        try:
            cand.config_path.unlink()
        except OSError as exc:
            return f"归档了{'/'.join(moved)}，但删原配置失败：{exc}"
        return f"已归档{'/'.join(moved)} → {dest}"

    if policy == "delete":
        if dry_run:
            return "将删除配置与数据目录"
        errors = []
        if cand.data_dir.is_dir():
            try:
                shutil.rmtree(cand.data_dir)
            except OSError as exc:
                errors.append(f"数据目录：{exc}")
        try:
            cand.config_path.unlink()
        except OSError as exc:
            errors.append(f"配置：{exc}")
        return "已删除" + (f"（有错误：{'；'.join(errors)}）" if errors else "")

    return f"未知策略 {policy}"


def slug(text: str) -> str:
    import re
    s = re.sub(r"[^A-Za-z0-9._-]+", "_", text).strip("_")
    return s or "_"
