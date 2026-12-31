"""b9 批夹具：gateway/席位/登录/广播助手。"""
from __future__ import annotations

import sys
from pathlib import Path
import time
from matrix.core import CaseError
from matrix.ports import _free_port
from matrix.webui_support import _a6b_json, _acquire_webui, _spawn_webui_port



# ---------------------------------------------------------------- runner

# ---------------------------------------------------------------- B9 批9（T2 exp）
# 网格口径：V-1-1（四格/回信闭环/presence/归档/面板）+ V-3-1（限速）。
# 说明：webui 侧格在 b9 模式（--public-ns public）下自证；协议格（cross-ns/self）
# 依赖 T1（agentc/pull/common），T1 未合流时显式 skip（合流后自动生效）。

def _b9_spawn(env: Env, port: int | None = None, data_dir: Path | None = None,
              extra: list[str] | None = None,
              auth_mode: str | None = "on", exempt: bool = False):
    """批18 T2：exempt=True 直通 _spawn_webui 旧路径（豁免格专用，
    b9-route-split/b10-webui-ack 在 _WEBUI_EXEMPT——计数归零断言不复用）。"""
    port = port or _free_port()
    args = ["--public-ns", "public", "--heartbeat", "1", "--rescan", "1",
            "--scan-settle", "0.2"] + (extra or [])
    if exempt:
        p, port, data = _spawn_webui_port(env, port=port, data_dir=data_dir,
                                          extra_args=args, auth_mode=auth_mode)
    else:
        p, port, data = _acquire_webui(env, port=port, data_dir=data_dir,
                                 extra_args=args, auth_mode=auth_mode)
    tok = ""
    try:
        tok = (data / "admin-token").read_text(encoding="utf-8").strip()
    except OSError:
        pass
    return p, data, port, tok




def _b9_card(aid: str, ns: str, *, broadcast: bool = False,
             inbox_ns: str | None = None) -> dict:
    enc = lambda n: n.replace("/", "%2F")
    _iid = "local"
    card = {"name": aid, "namespace": ns, "worktree": "selftest",
            "machine": "selftest",
            "endpoints": {
                "inbox": f"v2/{_iid}/{enc(inbox_ns or ns)}/tasks/{aid}/inbox",
                "results": f"v2/{_iid}/{enc(inbox_ns or ns)}/tasks/{aid}/results",
                "status": f"v2/{_iid}/{enc(ns)}/agents/{aid}/status", "mode": "pull"}}
    if broadcast:
        card["space_attrs"] = {"broadcast": True}
    return card




def _b9_status(aid: str, holder: str = "b9-fake") -> dict:
    return {"status": "online", "agent": aid, "machine": "selftest",
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S+08:00"),
            "holder": holder}




def _b9_wait_seat(port: int, tok: str, ns: str, aid: str,
                  timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        st, last = _a6b_json(port, f"/api/ns/{ns}/seats", tok)
        if st == 200 and any(s.get("id") == aid for s in last.get("seats") or []):
            return last
        time.sleep(0.2)
    raise CaseError(f"B9：{ns}/{aid} 未进入面板席位（最后：{last}）")




def _b9_wait_pull(log_path: Path, timeout: float = 15.0) -> None:
    """等 pull 打出「pull 已挂起」（订阅就绪）再 publish——QoS0/无会话会丢首发。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            text = log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            text = ""
        if "pull 已挂起" in text:
            return
        time.sleep(0.2)
    raise CaseError(f"B9 pull 未在 {timeout:g}s 内就绪（{log_path}）")




def _b9_login(port: int, password: str, xff: str | None = None):
    """POST /api/admin/login，返回 (status, headers dict)。"""
    import urllib.error
    import urllib.request
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/admin/login", data=b"", method="POST",
        headers={"Authorization": f"Bearer {password}"})
    if xff is not None:
        req.add_header("X-Forwarded-For", xff)
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, dict(r.headers)
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers)






def _b9_mark_broadcast(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    out, done = [], False
    for line in text.splitlines():
        out.append(line)
        if not done and line.strip() == "[agent]":
            out.append("broadcast = true")
            done = True
    path.write_text("\n".join(out) + "\n", encoding="utf-8")
