"""批27 T2：WebUI 群聊删除面与真 gateway 写口 e2e（V-3-2 archive / V-3-3 S3/L-43#6）。

黑盒口径：真实起 webui_server gateway，经受保护 HTTP API 建 space、发群聊、
查归档、purge；另以临时 archive.db 直调 `Archive.prune` 验群聊同窗清理。
覆盖：
  ① `POST /api/group/send` 真 gateway 写口 → archive.group_messages 落行
     （L-43 #6 真 gateway 端到端，不再只测 mixin 单元腿；`group_send` 审计事件
     受 QoS1 回环竞态影响，只保证白名单不报错，见 ③）；
  ② purge-preview `counts_ns` 含 group_messages，`space_purge` 后群聊清零且
     GET /api/ns/<ns>/group/messages 无旧数据；
  ③ `_EVENT_KINDS` 已含 `group_send`：`/api/events?exclude=group_send` 不 400；
  ④ `Archive.prune(before)` 三元组返回且群聊旧行同窗删除、新行保留。
"""
from __future__ import annotations

import importlib.util
import json
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request

from matrix.core import expect, skip
from matrix.db_seed import seed_group_message
from matrix.paths import APP_DIR
from matrix.ports import _free_port
from matrix.webui_support import _acquire_webui, _auth_headers, _webui_ready


def case_b27_webui_group_purge_and_e2e(env: Env) -> None:
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    port = _free_port()
    _p, port, data_dir = _acquire_webui(
        env, port=port, data_dir=env.tmp / "webui-b27-purge")
    base = f"http://127.0.0.1:{port}"
    ns = "b27-grp-purge-ns"

    def http(method, path, body=None, *, authed=True, csrf=False, timeout=8):
        headers = _auth_headers(port) if authed else {}
        data = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if csrf:
            headers["Origin"] = base
            headers["X-WebUI"] = "1"
        req = urllib.request.Request(base + path, data=data, method=method,
                                     headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8") or "{}")
        except urllib.error.HTTPError as exc:
            try:
                payload = json.loads(exc.read().decode("utf-8") or "{}")
            except (ValueError, UnicodeDecodeError):
                payload = {}
            return exc.code, payload

    # ── ① 建 space（进入观测集；后续群聊发送/清理的目标为不可变 space_id）──
    st, data = http("POST", "/api/spaces", {"name": ns}, csrf=True)
    sp_id = str(data.get("space_id") or "")
    expect(st in (200, 201) and sp_id.startswith("sp_") and data.get("ns") == sp_id
           and data.get("name") == ns,
           f"B27 T2 建 space 应 200/201 + sp_8hex，实得 {st} {data}")

    group_path = f"/api/ns/{urllib.parse.quote(sp_id, safe='')}/group/messages"
    marker = "B27_T2_PURGE_MARKER"
    mids = []
    for i in range(2):
        st, resp = http("POST", "/api/group/send",
                        {"ns": sp_id, "body": f"{marker} {i}"}, csrf=True)
        expect(st == 200 and resp.get("ok") is True,
               f"B27 T2 群聊发送 {i} 应 200：{st} {resp}")
        mids.append(resp.get("msg_id"))
    # L-48 #3：轮询 archive 稳定（替代固定 sleep(0.3)），避免 QoS1 自回环
    # 竞态下迟到落库与 purge 交错造成假红/假绿。
    db_path = data_dir / "archive.db"
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        con = sqlite3.connect("file:" + str(db_path) + "?mode=ro", uri=True)
        try:
            got = [r[0] for r in con.execute(
                "SELECT msg_id FROM group_messages WHERE ns=? ORDER BY seq",
                (sp_id,)).fetchall()]
        finally:
            con.close()
        if got == mids:
            break
        time.sleep(0.05)

    # ── ② L-43 #6：真 gateway 写口 e2e（归档行 + group_send 审计事件）──
    con = sqlite3.connect("file:" + str(db_path) + "?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    try:
        rows = con.execute(
            "SELECT msg_id, ns, from_id FROM group_messages"
            " WHERE ns=? ORDER BY seq", (sp_id,)).fetchall()
        expect([r["msg_id"] for r in rows] == mids and all(r["ns"] == sp_id for r in rows),
               f"B27 T2 真 gateway 写口归档不符：{[dict(r) for r in rows]}")
        expect(all(r["from_id"] == "webui-gateway" for r in rows),
               "B27 T2 群聊归档发件人必须 webui-gateway")
        # 注：group_send 审计事件仅在 send_group 本地首插时写（QoS1 回环先到时
        # is_new=False 不重复记）；事件白名单由下方 ?exclude=group_send 断言覆盖。
    finally:
        con.close()

    st, page = http("GET", group_path + "?limit=10")
    expect(st == 200 and len(page.get("messages") or []) == 2,
           f"B27 T2 purge 前群聊应 2 条：{st} {page}")

    # ── ③ _EVENT_KINDS 含 group_send：exclude 过滤不 400 且排除生效 ──
    st, data = http("GET", "/api/events?exclude=group_send&limit=50")
    expect(st == 200, f"B27 T2 exclude=group_send 不应 400：{st} {data}")
    kinds = [e.get("kind") for e in data.get("events") or []]
    expect("group_send" not in kinds,
           f"B27 T2 exclude=group_send 未生效：{kinds}")
    st, data = http("GET", "/api/events?kind=group_send&limit=50")
    expect(st == 200 and isinstance(data.get("events"), list),
           f"B27 T2 kind=group_send 应可查（可为空）：{st} {data}")

    # ── ④ purge-preview 计数含群聊 → space_purge 清零 → GET 无残留 ──
    st, data = http("GET", f"/api/spaces/{sp_id}/purge-preview")
    expect(st == 200, f"B27 T2 purge-preview 应 200：{st} {data}")
    counts = data.get("counts") or {}
    expect(counts.get("group_messages") == 2,
           f"B27 T2 purge-preview 群聊计数应 2：{counts}")
    st, data = http("DELETE", f"/api/spaces/{sp_id}?mode=purge",
                    {"confirm": sp_id}, csrf=True)
    expect(st == 200 and data.get("mode") == "purge",
           f"B27 T2 purge 应 200 mode=purge：{st} {data}")
    deleted = data.get("deleted") or {}
    expect(deleted.get("group_messages") == 2,
           f"B27 T2 purge 回执群聊删除数应 2：{deleted}")
    st, page = http("GET", group_path + "?limit=10")
    expect(st == 200 and page.get("messages") == [],
           f"B27 T2 purge 后群聊 API 仍有残留：{st} {page}")
    st, data = http("GET", f"/api/spaces/{sp_id}/purge-preview")
    counts = (data.get("counts") or {})
    expect(counts.get("group_messages") == 0,
           f"B27 T2 purge 后 counts_ns 群聊应归零：{counts}")

    # ── ⑤ Archive.prune 三元组 + 群聊同窗清理（直调纯函数）──
    spec = importlib.util.spec_from_file_location(
        "_b27_wui", APP_DIR / "webui_server.py")
    wui = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(wui)
    tmp_db = env.tmp / "b27-grp-prune.db"
    arch = wui.Archive(tmp_db)
    try:
        now = time.time()
        day = 86400.0
        for tag, age in (("keep99", 99 * day), ("drop101", 101 * day)):
            at = time.strftime("%Y-%m-%dT%H:%M:%S+08:00",
                               time.localtime(now - age))
            seed_group_message(arch, msg_id=f"g27-{tag}", ns=ns, room="default",
                               from_id="w27", from_ns=None, body="p", reply_to=None,
                               mentions=[], mention_all=0, ts=at, received_at=at)
        before = time.strftime("%Y-%m-%dT%H:%M:%S+08:00",
                                time.localtime(now - 100 * day))
        m_del, e_del, g_del = arch.prune(before)
        expect(g_del == 1,
               f"B27 T2 prune 应删 1 条旧群聊行，实删 {g_del}")
        left = [r[0] for r in arch.db.execute(
            "SELECT msg_id FROM group_messages ORDER BY msg_id")]
        expect(left == [f"g27-keep99"],
               f"B27 T2 prune 群聊保留集不符：{left}")
        expect(all(isinstance(x, int) for x in (m_del, e_del, g_del)),
               f"B27 T2 prune 三元组计数必须均为 int：{(m_del, e_del, g_del)}")
    finally:
        arch.db.close()
