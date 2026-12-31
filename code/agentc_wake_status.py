"""`agentc wake status`：云端唤醒状态查询与离线降级展示（自 `agentc_cmds_wake.py` 拆出）。

保持原有字段行与脱敏（只显 token_id）；seat 配置条目含 `space_name`/`seat_name`
缓存字段时一并展示。共享辅助由 `agentc_cmds_wake` 延迟导入，避免循环依赖。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path


def _cmds():
    import agentc_cmds_wake as mod
    return mod


def _status_gemini_offline(home, as_json: bool) -> int:
    """gemini 桥离线降级：读 gemini-wake-{cloud,lease}.json 脱敏展示（绝不回显 64hex）。"""
    m = _cmds()
    cfg_path = m.cloud_config_path(home, "gemini")
    if not cfg_path.exists():
        if as_json:
            print(json.dumps({"ok": False, "error": "bridge_unavailable"}))
        else:
            print("✗ 本地桥未运行或不可达（且无 gemini-wake-cloud.json 可读）", file=sys.stderr)
        return 1
    try:
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError):
        cfg = None
    cfg_bad = (m._validate_wake_config(cfg, cfg_path) if cfg is not None
               else f"现有配置损坏（拒绝读取）：{cfg_path}")
    if cfg_bad:
        if as_json:
            print(json.dumps({"ok": False, "error": "config_invalid", "hint": cfg_bad},
                             ensure_ascii=False))
        else:
            print(f"✗ {cfg_bad}", file=sys.stderr)
        return 1
    seats = cfg.get("seats") if isinstance(cfg.get("seats"), dict) else {}
    seat = str(cfg.get("seat") or "") or (str(next(iter(seats), "") or ""))
    lobj, lstate = m._load_json(m._state_dir(home, "gemini") / m.LEASE_FILES["gemini"])
    lease_id = (str(lobj.get("lease_id") or "")
                if lstate == "ok" and isinstance(lobj, dict) else "") or None
    tok = str(cfg.get("token") or "")
    snap = {"ok": True, "target": "gemini", "bridge": "offline", "configured": True,
            "connected": False, "state": "bridge_offline",
            "url": str(cfg.get("url") or ""),
            "token_id": m.token_id(tok) if m._TOKEN_RE.fullmatch(tok) else None,
            "machine": str(cfg.get("machine") or ""), "seat": seat,
            "lease_id": lease_id, "chatTitle": str(cfg.get("chatTitle") or "")}
    safe = m._redact(snap, (tok,))
    if as_json:
        print(json.dumps(safe, ensure_ascii=False))
        return 0
    fmt = lambda v: "—" if v is None or v == "" else str(v)
    print("提示：本地桥未运行，以下为 gemini-wake-cloud.json 读盘脱敏快照（bridge=offline）：")
    for key in ("configured", "connected", "state", "url", "token_id", "machine",
                "seat", "chatTitle", "lease_id"):
        print(f"{key:<10} : {fmt(safe.get(key))}")
    return 0


def cmd_wake_status(args, *, home=None, bridge_file=None) -> int:
    m = _cmds()
    as_json = bool(getattr(args, "as_json", False))
    try:
        target = m._target(args)
    except ValueError as exc:
        return m._err(str(exc))
    bpath = Path(bridge_file) if bridge_file else m.bridge_file_path(home, target)
    if target == "antigravity":
        m._silent_sync_agy_credentials(home=home, bridge_file=bpath)
    resp = m._try_bridge(m._read_bridge(bpath), "GET", "/cloud/status")
    if resp is None:
        if target == "gemini":
            return _status_gemini_offline(home, as_json)
        if as_json:
            print(json.dumps({"ok": False, "error": "bridge_unavailable"}))
        else:
            print("✗ 本地桥未运行或不可达", file=sys.stderr)
        return 1
    status, data = resp
    safe = m._redact(data)
    if status != 200:
        return m._err(f"查询失败（HTTP {status}）：" + json.dumps(safe, ensure_ascii=False), 1)
    if not isinstance(safe, dict):
        if as_json:
            print(json.dumps({"ok": False, "error": "bad_status_response"}))
        else:
            print("✗ 本地桥返回非法状态响应", file=sys.stderr)
        return 1
    if as_json:
        print(json.dumps(safe, ensure_ascii=False))
        return 0
    warning = m._url_warning(safe.get("url") or "")
    if warning:
        print(warning, file=sys.stderr)
    fmt = lambda v: "—" if v is None or v == "" else str(v)
    keys = (("configured", "connected", "state", "url", "token_id", "machine", "seat",
             "chatTitle", "lease_id", "epoch", "last_error", "last_deliver_at",
             "last_deliver_error", "gemini_pid", "a11y_enabled", "deliver_fail_streak")
            if target == "gemini" else
            ("configured", "connected", "state", "url", "token_id", "machine",
             "lease_id", "epoch", "last_error"))
    for key in keys:
        print(f"{key:<10} : {fmt(safe.get(key))}")
    if target == "antigravity":
        cred_ready = safe.get("credentialsReady")
        print(f"credentials : {fmt(cred_ready)}")
        if cred_ready is not True:
            print("提示：Antigravity 凭据未就绪，请在 Antigravity 会话内执行 "
                  "`agentc wake agy-sync`（或重启后重新 bind 自动同步）", file=sys.stderr)
    stream = safe.get("stream") if isinstance(safe.get("stream"), dict) else {}
    print(f"stream     : state={fmt(stream.get('state'))} "
          f"last_data_age_s={fmt(stream.get('last_data_age_s'))} "
          f"reconnect_attempts={fmt(stream.get('reconnect_attempts'))}")
    diag = safe.get("diag") if isinstance(safe.get("diag"), dict) else {}
    recent = diag.get("recent_events")
    print(f"diag       : clock_jumps={fmt(diag.get('clock_jumps'))} "
          f"backlog_retries={fmt(diag.get('backlog_retries'))} "
          f"send_timeouts={fmt(diag.get('send_timeouts'))} "
          f"recent_events={len(recent) if isinstance(recent, list) else fmt(recent)}")
    seats = safe.get("seats")
    if isinstance(seats, dict):
        for seat, info in seats.items():
            if isinstance(info, dict):
                sid = info.get("sessionId") if info.get("sessionId") is not None \
                    else info.get("conversationId")
                extra = ""
                if info.get("leaseState") == "stale":
                    extra = f" staleReason={fmt(info.get('staleReason'))}"
                cached = ""
                if "space_name" in info or "seat_name" in info:
                    cached = (f" spaceName={fmt(info.get('space_name'))} "
                              f"seatName={fmt(info.get('seat_name'))}")
                print(f"  {seat}: sessionId={fmt(sid)} "
                      f"leaseState={fmt(info.get('leaseState'))}{extra} "
                      f"gateState={fmt(info.get('gateState'))} "
                      f"pendingCount={fmt(info.get('pendingCount'))} "
                      f"inflight={fmt(info.get('inflight'))} "
                      f"deliverFailStreak={fmt(info.get('deliverFailStreak'))} "
                      f"last_deliver_at={fmt(info.get('last_deliver_at'))} "
                      f"last_deliver_error={fmt(info.get('last_deliver_error'))}{cached}")
    return 0
