"""b48-webui-seat-crud：批48 T1 WebUI 席位 ID CRUD / 在线删卡 409 / 前端 UI 探针格。
覆盖 V-1-1..V-1-4：真 webui_server + broker 验 401/403 闸序、GET 总览、新建
（name 分配 ag_<8hex> + retained card 先行 + seats/mcp_agents + 审计 + SSE）、严格白名单
编辑（旧 6 键清除、在线 warning）、已归档 409、MCP 登记/
广播/撤销、D-1 在线 DELETE /api/cards 409 且零副作用、保留席保护；CDP 探针
覆盖管理页三卡/Space 2 字与禁用/筛选联动/三页基线。4 条真红变异：M1 在线
删卡门、M2 编辑白名单 merge、M3 已归档编辑拦截、M4 双源广播。
"""
from __future__ import annotations
import sys
from pathlib import Path
if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)
import json
import os
import re
import shutil
import socket
import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from matrix.core import expect, skip
from matrix.env import Env, SeedMqtt
from matrix.paths import APP_DIR, HERE, TESTS_DIR
from matrix.ports import _free_port
from matrix.tiers import skip_mutations
from contextlib import nullcontext
try:
    from matrix.cdp_gate import cdp_browser_slot
except ImportError:  # T1 独立分支兼容（合流后必走真闸门，由 T3 b45 守卫强制静态核查）
    def cdp_browser_slot(label: str = "", timeout_s: float = 420.0):
        return nullcontext({"enabled": False})
from matrix.webui_support import (_a6a_http, _a6a_token, _a6b_json, _spawn_webui_port, _webui_ready)


def _b62_v2e(obj, code, legacy=None):
    from v2_contract import V2_ERROR_CATALOG
    e = obj.get("error") if isinstance(obj, dict) and obj.get("ok") is False and set(obj) == {"ok", "error"} else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return (isinstance(e, dict) and e.get("code") == code and code in V2_ERROR_CATALOG and isinstance(e.get("message"), str) and bool(e["message"])
            and isinstance(e.get("hint"), str) and bool(e["hint"]) and e.get("retryable") is V2_ERROR_CATALOG[code]["retryable"]
            and (legacy is None or d.get("legacy_error") == legacy))

NS = "b48ns"
S_ON, S_OFF, S_EDIT, S_ARCH = "b48on", "b48off", "b48edit", "b48arch"
SEATS = (S_ON, S_OFF, S_EDIT, S_ARCH)
def _now(offset=0):
    return (datetime.now(timezone.utc).astimezone() - timedelta(seconds=offset)).isoformat(timespec="seconds")
def _status(online):
    return {"status": "online" if online else "offline", "timestamp": _now(),
            "machine": "remote-x", "holder": "1-dead" if online else "",
            "heartbeat_seconds": 300.0}
def _card(aid, **extra):
    card = {"id": aid, "agent_id": aid, "name": aid, "namespace": NS,
            "worktree": "wt-" + aid, "capabilities": ["review"],
            "machine": "remote-x", "version": "3", "mqtt_agent_version": "1.9.0",
            "endpoints": {"inbox": f"v2/local/{NS}/tasks/{aid}/inbox"},
            "space_attrs": {"broadcast": True}, "description": "seed " + aid}
    card.update(extra)
    return card
def _stop(p):
    if p is None:
        return
    try:
        p.terminate()
        p.wait(timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        try:
            p.kill()
        except OSError:
            pass
def _retained(env, topics, timeout=0.8):
    m = SeedMqtt("127.0.0.1", env.port, f"b48rd-{uuid.uuid4().hex[:6]}")
    try:
        return m.read_retained(topics, timeout=timeout)
    finally:
        m.close()
def _retained_json(env, topic):
    got = _retained(env, [topic]).get(topic)
    return json.loads(got.decode("utf-8")) if got else None
def _get_admin(port, tok):
    st, data = _a6b_json(port, "/api/admin/seats", tok)
    expect(st == 200 and data.get("ok") is True, f"GET /api/admin/seats 应 200：{st} {data}")
    return data
def _audit_has(port, tok, kind, sid):
    st, data = _a6b_json(port, f"/api/events?kind={kind}&ns={NS}&limit=50", tok)
    expect(st == 200, f"审计查询 {kind} 应 200：{st}")
    raw = json.dumps(data, ensure_ascii=False)
    expect(tok not in raw, f"{kind} 审计泄露 admin token")
    def _match(e):
        d = json.loads(e.get("detail") or "{}")
        return d.get("seat_id") == sid or d.get("card_id") == sid
    return any(e.get("kind") == kind and _match(e) for e in data.get("events") or [])
def _sse_open(port, tok):
    s = socket.create_connection(("127.0.0.1", port), timeout=8)
    s.sendall((f"GET /api/events/stream HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
               f"Authorization: Bearer {tok}\r\nAccept: text/event-stream\r\n"
               "Connection: close\r\n\r\n").encode("ascii"))
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = s.recv(4096)
        if not chunk:
            break
        buf += chunk
    head, _, rest = buf.partition(b"\r\n\r\n")
    expect(b" 200 " in head.split(b"\r\n", 1)[0], f"SSE 未 200：{head[:120]!r}")
    return s, rest

def _sse_expect(s, buf, needle, timeout=6.0):
    data = buf
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            if needle.encode("utf-8") in data:
                return True
            s.settimeout(max(0.05, deadline - time.monotonic()))
            try:
                chunk = s.recv(4096)
            except (socket.timeout, TimeoutError, OSError):
                break
            if not chunk:
                break
            data += chunk
    finally:
        try:
            s.close()
        except OSError:
            pass
    return needle.encode("utf-8") in data

def _wait_seats(port, tok, fn, desc, timeout=15):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            data = _get_admin(port, tok)
            last = data
            if fn(data):
                return data
        except Exception as exc:                   # noqa: BLE001
            last = exc
        time.sleep(0.25)
    raise AssertionError(f"等待 {desc} 超时：{last}")

def _leg_gates(port, tok):
    st, _ = _a6a_http(port, "/api/admin/seats", method="GET")
    expect(st == 401, f"无 token GET /api/admin/seats 应 401：{st}")
    st, _ = _a6a_http(port, "/api/seats", method="POST", body=b"{}", headers={"Content-Type": "application/json"})
    expect(st == 401, f"无 token POST /api/seats 应 401：{st}")
    for path, method, body in (
            ("/api/seats", "POST", {"ns": NS, "name": "x"}),
            (f"/api/seats/{S_EDIT}/edit?ns={NS}", "POST", {"name": "x"}),
            ("/api/admin/mcp/seats", "POST", {"ns": NS, "id": "x"}),
            (f"/api/admin/mcp/seats/x?ns={NS}", "DELETE", None)):
        st, _ = _a6b_json(port, path, tok, method=method, csrf=False, body=body)
        expect(st == 403, f"缺 CSRF {method} {path} 应 403：{st}")

def _leg_admin(env, port, data, tok):
    info = _get_admin(port, tok)
    expect(NS in (info.get("spaces") or []), f"admin seats spaces 缺 {NS}：{info}")
    ids = {s["id"] for s in info.get("seats") or []}
    expect(set(SEATS) <= ids, f"admin seats 缺种子席：{sorted(ids)}")
    item = next(s for s in info["seats"] if s["id"] == S_ON)
    expect(item["online"] is True and item["archived"] is False
           and item["card"]["machine"] == "remote-x" and item["mcp_registered"] is False,
           f"GET 席位项形状/语义不符：{item}")
    for bad, want in (
            ({"ns": "nosuch-ns-b48", "name": "x"}, 404),
            ({"ns": NS, "name": "webui-gateway"}, 403),
            ({"ns": NS, "name": "human-user"}, 403),
            ({"ns": NS, "name": "bad/id"}, 400),
            ({"ns": NS, "name": "n" * 65}, 400)):
        st, obj = _a6b_json(port, "/api/seats", tok, method="POST", csrf=True, body=bad)
        expect(st == want, f"新建非法输入 {bad} 应 {want}：{st} {obj}")
    # 批68 v3 name 新建重名冲突按 V-1-2 返 HTTP 409（semantic_conflict 信封）
    st, obj = _a6b_json(port, "/api/seats", tok, method="POST", csrf=True, body={"ns": NS, "name": S_ON})
    expect(st == 409 and (obj.get("error") or {}).get("code") == "semantic_conflict",
           f"重复新建应 HTTP 409 semantic_conflict：{st} {obj}")
    # 批68：GET ?ns= 过滤 / 未知 ns 空集 / 新建非法 broadcast·description / mcp-only 重名 409
    st, sub = _a6b_json(port, f"/api/admin/seats?ns={NS}", tok)
    expect(st == 200 and sub.get("spaces") == [NS]
           and sub.get("seats") and all(s["ns"] == NS for s in sub["seats"]),
           f"GET ?ns= 过滤失败：{st} {sub}")
    st, sub = _a6b_json(port, "/api/admin/seats?ns=no-such-ns", tok)
    expect(st == 200 and sub.get("spaces") == [] and sub.get("seats") == [], f"GET ?ns= 未知空间应空：{st} {sub}")
    for bad in ({"broadcast": "yes"}, {"description": "x" * 513}):
        st, obj = _a6b_json(port, "/api/seats", tok, method="POST", csrf=True,
                            body={"ns": NS, "name": "capbad", **bad})
        expect(st == 400, f"新建非法广播/说明应 400：{bad} {st} {obj}")
    st, obj = _a6b_json(port, "/api/admin/mcp/seats", tok, method="POST", csrf=True,
                        body={"ns": NS, "id": "mcp-only", "broadcast": True})
    expect(st == 200 and obj.get("mcp_registered") is True, f"mcp-only 登记失败：{st} {obj}")
    st, obj = _a6b_json(port, "/api/seats", tok, method="POST", csrf=True, body={"ns": NS, "name": "mcp-only"})
    expect(st == 409 and (obj.get("error") or {}).get("code") == "semantic_conflict",
           f"仅 mcp_agents 同名新建应 HTTP 409 semantic_conflict：{st} {obj}")
    st, sub = _a6b_json(port, f"/api/admin/seats?ns={NS}", tok)
    expect(any(s["id"] == "mcp-only" and s["mcp_registered"] and s["mcp_broadcast"]
               for s in sub.get("seats") or []), f"GET ?ns= 未含 mcp-only：{sub}")

def _leg_create_edit(env, port, data, tok):
    sse, rest = _sse_open(port, tok)
    try:
        st, obj = _a6b_json(port, "/api/seats", tok, method="POST", csrf=True, body={
            "ns": NS, "name": "新席", "description": "新建说明", "broadcast": True})
        expect(st == 201 and obj.get("created") is True and obj.get("id")
               and obj.get("mcp_registered") is True and obj.get("mcp_broadcast") is True,
               f"新建席位应 201：{st} {obj}")
        new_id = obj.get("id")
        expect(_sse_expect(sse, rest, new_id), "新建成功未在 SSE events/stream 广播 seat")
    finally:
        try:
            sse.close()
        except OSError:
            pass
    expect(_audit_has(port, tok, "seat_create", new_id), "新建未写 _audit_manage(seat_create) 审计")
    card = _retained_json(env, f"v2/local/{NS}/agents/{new_id}/card")
    six = {"endpoints", "version", "mqtt_agent_version", "capabilities", "worktree", "agent_id"}
    expect(isinstance(card, dict) and isinstance(new_id, str) and re.fullmatch(r"ag_[0-9a-f]{8}", new_id)
           and card.get("name") == "新席" and card.get("description") == "新建说明"
           and not (six & set(card)) and card.get("namespace") == NS
           and "machine" not in card and card.get("updated_at"),
           f"broker retained card 形状不符：{card}")
    info = _get_admin(port, tok)
    item = next((s for s in info.get("seats") or [] if s["id"] == new_id), None)
    expect(item and item["mcp_registered"] is True and item["mcp_broadcast"] is True
           and item["archived"] is False and item["online"] is False,
           f"新建席位未落 archive/GET：{item}")
    # 重复新建（同 name） -> HTTP 409 semantic_conflict（V-1-2）
    st, obj = _a6b_json(port, "/api/seats", tok, method="POST", csrf=True, body={"ns": NS, "name": "新席"})
    expect(st == 409 and (obj.get("error") or {}).get("code") == "semantic_conflict",
           f"重复新建应 HTTP 409 semantic_conflict：{st} {obj}")

    # 批68：编辑清旧 6 键 + 合并 description/space_attrs；machine 篡改被忽略
    old = _card(S_EDIT)
    sse2, rest2 = _sse_open(port, tok)
    st, obj = _a6b_json(port, f"/api/seats/{S_EDIT}/edit?ns={NS}", tok,
                        method="POST", csrf=True, body={
                            "name": "改名席", "description": "改后说明",
                            "machine": "HACK", "version": "9", "endpoints": {"bad": True}})
    expect(_sse_expect(sse2, rest2, S_EDIT), "编辑成功未在 SSE events/stream 广播 seat")
    expect(st == 200 and obj.get("edited") is True and "warning" not in obj, f"编辑离线席应 200 无 warning：{st} {obj}")
    ec = obj.get("card") or {}
    expect(ec.get("name") == "改名席" and ec.get("description") == "改后说明"
           and ec.get("machine") == old["machine"]
           and ec.get("space_attrs") == old["space_attrs"] and not (six & set(ec)),
           f"编辑未清旧 6 键或破坏合并字段：{ec}")
    rc = _retained_json(env, f"v2/local/{NS}/agents/{S_EDIT}/card") or {}
    expect(rc.get("machine") == old["machine"] and rc.get("name") == "改名席"
           and not (six & set(rc)),
           f"编辑后 retained card 未同步/残留旧 6 键：{rc}")
    expect(_audit_has(port, tok, "seat_edit", S_EDIT), "编辑未写 _audit_manage(seat_edit) 审计")
    # 批49 T1：edit_seat 一步同步 mcp_broadcast；关闭仅置 0 不吊销登记
    # legacy card-only：无 mcp 行 + card.space_attrs.broadcast=true，关闭必须落行 false
    st, obj = _a6b_json(port, f"/api/seats/{S_EDIT}/edit?ns={NS}", tok,
                        method="POST", csrf=True, body={"mcp_broadcast": False})
    expect(st == 200 and obj.get("mcp_registered") is True
           and obj.get("mcp_broadcast") is False,
           f"legacy card-only 关广播失败：{st} {obj}")
    st, obj = _a6b_json(port, f"/api/seats/{S_EDIT}/edit?ns={NS}", tok,
                        method="POST", csrf=True, body={"mcp_broadcast": True})
    expect(st == 200 and obj.get("mcp_registered") is True
           and obj.get("mcp_broadcast") is True,
           f"edit mcp_broadcast=True 失败：{st} {obj}")
    st, obj = _a6b_json(port, f"/api/seats/{S_EDIT}/edit?ns={NS}", tok,
                        method="POST", csrf=True, body={"mcp_broadcast": False})
    expect(st == 200 and obj.get("mcp_registered") is True
           and obj.get("mcp_broadcast") is False,
           f"edit mcp_broadcast=False 应保留登记：{st} {obj}")
    item = next(s for s in _get_admin(port, tok)["seats"] if s["id"] == S_EDIT)
    expect(item["mcp_registered"] is True and item["mcp_broadcast"] is False, f"edit mcp_broadcast 未反映 GET：{item}")
    st, sub = _a6b_json(port, f"/api/ns/{NS}/seats?include_archived=1", tok)
    item = next((s for s in sub.get("seats") or [] if s["id"] == S_EDIT), None)
    expect(st == 200 and item and item.get("mcp_registered") is True
           and item.get("mcp_broadcast") is False,
           f"GET /api/ns seats 未附 mcp 字段：{st} {item}")
    st, sub = _a6b_json(port, f"/api/ns/{NS}/seats/{S_EDIT}", tok)
    expect(st == 200 and sub.get("mcp_registered") is True
           and sub.get("mcp_broadcast") is False,
           f"GET seat detail 未附 mcp 字段：{st} {sub}")
    # 在线席编辑回 warning
    st, obj = _a6b_json(port, f"/api/seats/{S_ON}/edit?ns={NS}", tok,
                        method="POST", csrf=True, body={"name": "在线改名"})
    expect(st == 200 and obj.get("warning") == "online_seat_heartbeat_overwrite", f"在线席编辑应带 warning：{st} {obj}")
    # 已归档席编辑 -> 409 seat_archived（先归档 S_ARCH）
    st, obj = _a6b_json(port, f"/api/seats/{S_ARCH}/archive?ns={NS}", tok, method="POST", csrf=True, body={})
    expect(st == 200 and obj.get("archived") is True, f"S_ARCH 归档应 200：{st} {obj}")
    st, obj = _a6b_json(port, f"/api/seats/{S_ARCH}/edit?ns={NS}", tok,
                        method="POST", csrf=True, body={"name": "不应生效"})
    expect(st == 422 and _b62_v2e(obj, "semantic_conflict", "seat_archived"), f"已归档编辑应 422 semantic_conflict（seat_archived）：{st} {obj}")
    still = _retained_json(env, f"v2/local/{NS}/agents/{S_ARCH}/card") or {}
    expect(still.get("name") == S_ARCH, f"已归档编辑仍被发布：{still}")
    # 不存在 / 保留席
    st, obj = _a6b_json(port, "/api/seats/nosuch/edit?ns=" + NS, tok, method="POST", csrf=True, body={"name": "x"})
    expect(st == 404 and _b62_v2e(obj, "not_found", "seat_not_found"), f"编辑不存在席应 404 not_found（seat_not_found）：{st} {obj}")
    st, obj = _a6b_json(port, "/api/seats/webui-gateway/edit?ns=" + NS, tok,
                        method="POST", csrf=True, body={"name": "x"})
    expect(st == 403 and _b62_v2e(obj, "forbidden", "reserved_seat"), f"编辑保留席应 403 forbidden（reserved_seat）：{st} {obj}")

    # MCP 登记/广播/撤销
    st, obj = _a6b_json(port, "/api/admin/mcp/seats", tok, method="POST",
                        csrf=True, body={"ns": NS, "id": S_EDIT, "broadcast": True})
    expect(st == 200 and obj.get("mcp_registered") is True
           and obj.get("mcp_broadcast") is True, f"MCP 登记应 200：{st} {obj}")
    item = next(s for s in _get_admin(port, tok)["seats"] if s["id"] == S_EDIT)
    expect(item["mcp_registered"] is True and item["mcp_broadcast"] is True, f"MCP 登记未反映到 GET：{item}")
    expect(_audit_has(port, tok, "mcp_seat_allow", S_EDIT), "MCP 登记未写审计")
    st, obj = _a6b_json(port, "/api/admin/mcp/seats/webui-gateway?ns=" + NS, tok, method="DELETE", csrf=True)
    expect(st == 403 and _b62_v2e(obj, "forbidden", "reserved_seat"), f"撤销保留席应 403 forbidden（reserved_seat）：{st} {obj}")
    st, obj = _a6b_json(port, f"/api/admin/mcp/seats/{S_EDIT}?ns={NS}", tok, method="DELETE", csrf=True)
    expect(st == 200 and obj.get("mcp_registered") is False, f"MCP 撤销应 200：{st} {obj}")
    item = next(s for s in _get_admin(port, tok)["seats"] if s["id"] == S_EDIT)
    expect(item["mcp_registered"] is False and item["mcp_broadcast"] is False, f"MCP 撤销未反映到 GET：{item}")
    expect(_audit_has(port, tok, "mcp_seat_revoke", S_EDIT), "MCP 撤销未写审计")
    # 保留席 mcp allow（webui-gateway 403；human-user 软保留允许）
    st, obj = _a6b_json(port, "/api/admin/mcp/seats", tok, method="POST",
                        csrf=True, body={"ns": NS, "id": "webui-gateway"})
    expect(st == 403 and _b62_v2e(obj, "forbidden", "reserved_seat"), f"MCP 登记 webui-gateway 应 403 forbidden（reserved_seat）：{st} {obj}")
    st, obj = _a6b_json(port, "/api/admin/mcp/seats", tok, method="POST",
                        csrf=True, body={"ns": NS, "id": "human-user", "broadcast": True})
    expect(st == 200 and obj.get("mcp_registered") is True, f"MCP 登记 human-user 应 200：{st} {obj}")
    st, obj = _a6b_json(port, f"/api/admin/mcp/seats/human-user?ns={NS}", tok, method="DELETE", csrf=True)
    expect(st == 200 and obj.get("revoked") is True, f"撤销 human-user 登记应 200：{st} {obj}")

def _leg_d1_cards(env, port, tok):
    # 在线席删卡：409 seat_online 且零副作用（retained/status/行仍在）
    st, obj = _a6b_json(port, f"/api/cards/{S_ON}?ns={NS}", tok, method="DELETE", csrf=True)
    expect(st == 422 and _b62_v2e(obj, "semantic_conflict", "seat_online"), f"在线席 DELETE /api/cards 应 422 semantic_conflict（seat_online）：{st} {obj}")
    got = _retained(env, [f"v2/local/{NS}/agents/{S_ON}/card", f"v2/local/{NS}/agents/{S_ON}/status"])
    expect(got.get(f"v2/local/{NS}/agents/{S_ON}/card")
           and got.get(f"v2/local/{NS}/agents/{S_ON}/status"),
           f"在线删卡 409 前误清 retained：{got}")
    info = _get_admin(port, tok)
    expect(any(s["id"] == S_ON and s["online"] for s in info["seats"]), "在线删卡 409 后席位丢失")
    # 保留席保护
    st, obj = _a6b_json(port, f"/api/cards/webui-gateway?ns={NS}", tok, method="DELETE", csrf=True)
    expect(st == 403 and _b62_v2e(obj, "forbidden", "reserved_seat"),
           f"DELETE webui-gateway 应 403 forbidden（reserved_seat）：{st} {obj}")
    st, obj = _a6b_json(port, f"/api/cards/human-user?ns={NS}", tok, method="DELETE", csrf=True)
    expect(st == 403 and _b62_v2e(obj, "forbidden", "reserved_seat"), f"非 public human-user 应 403 forbidden（reserved_seat）：{st} {obj}")
    st, obj = _a6b_json(port, "/api/cards/human-user?ns=public", tok, method="DELETE", csrf=True)
    expect(st == 403 and _b62_v2e(obj, "forbidden", "human-user-protected"), f"public human-user 保留 403 forbidden（human-user-protected）：{st} {obj}")
    # 离线新席删卡：200 + seats 清空
    st, obj = _a6b_json(port, "/api/seats", tok, method="POST", csrf=True,
                        body={"ns": NS, "name": "待删", "mcp_allow": False})
    expect(st == 201 and obj.get("id"), f"建待删席失败：{st} {obj}")
    del_id = obj.get("id")
    st, obj = _a6b_json(port, f"/api/cards/{del_id}?ns=" + NS, tok, method="DELETE", csrf=True)
    expect(st == 200 and obj.get("ok") is True and int(obj.get("seats_removed") or 0) >= 1, f"离线删卡应 200：{st} {obj}")
    info = _get_admin(port, tok)
    expect(del_id not in {s["id"] for s in info["seats"]}, "离线删卡后席位仍在 GET")
    expect(_audit_has(port, tok, "card_delete", del_id), "离线删卡未写 card_delete 审计")


# ---------------------------------------------------------------- in-process probe
_MUTS = (
    ("m1", "webui_pool.py",
     "if _seat_is_live(self.seat_view(ns, agent_id)):",
     "if False:"),
    ("m2", "webui_seat_admin.py",
     "    new_card = dict(base_card)\n",
     "    new_card = {}\n"),
    ("m3", "webui_seat_admin.py",
     "    if meta.get(\"archived\"):\n        return 409, {\"error\": \"seat_archived\"}\n",
     "    if False:\n        return 409, {\"error\": \"seat_archived\"}\n"),
    ("m4", "webui_mcp_tools.py",
     "    row = _agent_row(gw, actor_ns, seat)\n    if row is not None:\n        return bool(row[\"broadcast\"])\n",
     "    row = _agent_row(gw, actor_ns, seat)\n    if False:\n        return bool(row[\"broadcast\"])\n"),
)

_INPROC_PROBE = Path(__file__).resolve().parent / "b48_inproc_probe.py"

def _run_probe(env, code_dir):
    return subprocess.run([env.python, str(_INPROC_PROBE), str(code_dir)],
                          capture_output=True, text=True, encoding="utf-8",
                          errors="replace", cwd=str(HERE), env=env.subenv,
                          timeout=60)

def _leg_mutations(env):
    base = _run_probe(env, APP_DIR)
    expect(base.returncode == 0 and "PROBE_OK" in base.stdout,
           f"b48 探针基线失败：rc={base.returncode} {base.stdout[-400:]}{base.stderr[-400:]}")
    if skip_mutations():
        print("      · b48-webui-seat-crud：探针基线全绿（fast 跳过 M1-M4 真红变异）")
        return
    for tag, rel, old, new in _MUTS:
        mut = env.tmp / f"b48-mut-{tag}-{uuid.uuid4().hex[:6]}"
        shutil.copytree(APP_DIR, mut, ignore=shutil.ignore_patterns("__pycache__"))
        tgt = mut / rel
        src = tgt.read_text(encoding="utf-8")
        expect(src.count(old) == 1, f"{tag} 变异锚点不唯一/缺失：{rel} {old[:60]!r}")
        tgt.write_text(src.replace(old, new, 1), encoding="utf-8")
        r = _run_probe(env, mut)
        expect(r.returncode != 0 and "PROBE_OK" not in r.stdout,
               f"{tag} 变异未翻红：rc={r.returncode} {r.stdout[-300:]}{r.stderr[-300:]}")
    print("      · b48-webui-seat-crud：M1（在线删卡门）/ M2（白名单 merge）/ M3（已归档编辑拦截）/ M4（双源广播）真红变异均成立")

def _run_ui_probe(env):
    node = shutil.which("node")
    expect(node, "b48 需 Node >= 22 运行 UI 探针")
    probe = TESTS_DIR / "probes" / "b48_webui_seat_ui_probe.cjs"
    expect(probe.is_file(), f"b48 UI 探针缺失：{probe}")
    skipped = skip_mutations()
    tmp_dirs = []
    manifest = env.tmp / f"b48-ui-batch-{uuid.uuid4().hex[:8]}.json"
    try:
        if skipped:
            args = [node, str(probe), "--post", str(HERE)]
        else:
            legs = [{"name": "post", "tree": str(HERE)}]
            for tag, patches, expected in _UI_MUTS:
                mut = env.tmp / f"b48-ui-mut-{tag}-{uuid.uuid4().hex[:6]}"
                shutil.copytree(APP_DIR, mut, ignore=shutil.ignore_patterns("__pycache__"))
                tmp_dirs.append(mut)
                tgt = mut / "webui/js/pages/space_stream.js"
                src = tgt.read_text(encoding="utf-8")
                for old, new, cnt in patches:
                    expect(src.count(old) == cnt, f"space_stream {tag} 变异锚点异常：{src.count(old)} != {cnt}")
                    src = src.replace(old, new)
                tgt.write_text(src, encoding="utf-8")
                legs.append({"name": tag, "tree": str(mut), "expectedRed": list(expected)})
            manifest.write_text(json.dumps({"legs": legs}, ensure_ascii=False), encoding="utf-8")
            args = [node, str(probe), "--batch", str(manifest)]
        with cdp_browser_slot(label="b48-webui-seat-crud"):
            r = subprocess.run(args, capture_output=True, text=True, encoding="utf-8",
                               errors="replace", timeout=360, cwd=str(HERE), env=env.subenv)
        result = None
        for line in reversed((r.stdout or "").splitlines()):
            if line.startswith("__B48_SEAT_UI_RESULT__="):
                try:
                    result = json.loads(line[len("__B48_SEAT_UI_RESULT__="):])
                except ValueError:
                    result = None
                break
        if r.returncode == 3 and result and str(result.get("error") or "").startswith(
                ("浏览器不可用", "Node ", "被测树无效", "环境不可用")):
            skip(f"b48 UI 探针环境不可用：{result.get('error')}")
        expect(result is not None,
               f"b48 UI 探针未输出结果（exit={r.returncode}）；stdout={(r.stdout or '')[-500:]!r} "
               f"stderr={(r.stderr or '')[-500:]!r}")
        failed = [a for a in result.get("assertions", []) if not a.get("ok")]
        expect(r.returncode == 0 and result.get("ok") is True and not failed,
               f"b48 UI 探针断言失败（exit={r.returncode}）：{failed}")
        ids = [a.get("id", "") for a in result.get("assertions", [])]
        for key in ("card-order", "no-mcp-register-copy", "create-in-card",
                    "manage-overflow", "space-no-gutter", "xss-literal",
                    "create-request", "edit-whitelist-warning", "edit-archived-disabled",
                    "create-modal", "edit-modal", "online-buttons", "offline-buttons",
                    "edit-broadcast-toggle", "legacy-card-off", "reserved-active-readonly",
                    "archived-reserved-no-actions", "archived-buttons",
                    "expand-sets-filter", "collapse-clears-filter",
                    "switch-filter", "close-panel-clears", "esc-clears", "backdrop-clears",
                    "desktop-esc-closes", "viewport-reset",
                    "V2-1-initial-bottom", "V2-1-filter-group-bottom",
                    "V2-1-filter-dm-bottom", "V2-1-filter-all-bottom",
                    "V2-1-seat-filter-bottom", "V2-1-seat-toggle-off-bottom",
                    "V2-1-chip-clear-bottom", "V2-1-close-panel-bottom",
                    "V2-1-same-filter-noyank", "V2-1-close-nofilter-noyank",
                    "V3-4-archive-clears-chip", "V3-4-delete-clears-chip",
                    "V3-4-sse-delete-clears-chip", "V3-4-archived-view-keep",
                    "first-card-aligned", "update-card-gap", "mobile-no-overflow"):
            expect(any(i.endswith(f"-{key}") for i in ids), f"b48 UI 缺少 {key} 断言：{ids}")
        if not skipped:
            legs_out = result.get("legs") or {}
            for tag, _patches, expected in _UI_MUTS:
                leg = legs_out.get(tag) or {}
                red_ids = leg.get("redIds") or []
                expect(leg.get("mutationRed") is True and all(x in red_ids for x in expected),
                       f"UI {tag} 变异未翻红：mutationRed={leg.get('mutationRed')} "
                       f"expected={expected} redIds={red_ids} error={leg.get('error')}")
        print(f"      · b48 UI 探针：{len(ids)} 断言全绿（V-1-1..V-1-4 + V-2-1 + V-3-1/V-3-4 桌面+390）"
              + ("" if skipped else "；UI bottom/early-return 双变异同进程证红"))
    finally:
        for d in tmp_dirs:
            shutil.rmtree(d, ignore_errors=True)
        try:
            manifest.unlink()
        except OSError:
            pass

_UI_MUTS = (
    ("bottom", (("    render();\n    stickToBottom();", "    render();", 2),),
     ("B48-V2-1-filter-all-bottom",)),
    ("early-return", (
        ("    if (filter === key) return;", "    if (false) return;", 1),
        ("    if (next === seatFilter) return;", "    if (false) return;", 1),
    ), ("B48-V2-1-same-filter-noyank", "B48-V2-1-close-nofilter-noyank")),
)

def case_b48_webui_seat_crud(env: Env) -> None:
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    for aid in SEATS:
        rc, out, err = env.register(aid, ns=NS)
        expect(rc == 0, f"register {aid} 失败：{out}{err}")
        card = _card(aid)
        if aid == S_EDIT:
            card = _card(aid, endpoints={"inbox": f"v2/local/{NS}/tasks/{aid}/inbox"}, space_attrs={"broadcast": True})
        env.seed(NS, aid, card, _status(aid == S_ON))
    port = _free_port()
    data = env.tmp / "b48-data"
    with ThreadPoolExecutor(max_workers=3) as ex:
        f_ui = ex.submit(_run_ui_probe, env)
        f_mut = ex.submit(_leg_mutations, env)
        p, port, data = _spawn_webui_port(env, port=port, data_dir=data, auth_mode="on")
        try:
            tok = _a6a_token(data)
            _wait_seats(port, tok, lambda d: set(SEATS) <= {s["id"] for s in d.get("seats") or []}, "种子席位可见")
            _wait_seats(port, tok, lambda d: any(
                s["id"] == S_ON and s["online"] for s in d.get("seats") or []),
                "在线席 online")
            _leg_gates(port, tok)
            _leg_admin(env, port, data, tok)
            _leg_create_edit(env, port, data, tok)
            _leg_d1_cards(env, port, tok)
        finally:
            _stop(p)
        f_mut.result()
        f_ui.result()
    print("[b48-webui-seat-crud] V-1-1..V-1-4 + V-2-1 全绿：闸序/CRUD/白名单/归档409/"
          "D-1在线409零副作用/保留席/审计/SSE/筛选置底/三页基线 + M1-M4 + UI 置底/早退双变异")

run = case_b48_webui_seat_crud

if __name__ == "__main__":
    _env = Env(int(os.environ.get("B48_PORT", "18910")), sys.executable)
    try:
        _env.start_broker()
        case_b48_webui_seat_crud(_env)
        print("[b48-webui-seat-crud] PASS")
    finally:
        _env.cleanup()
