"""daemon 领域 case 第 1 块（按 CASES 原序切分）。"""
from __future__ import annotations

from pathlib import Path
import re
import time
from matrix.core import (CaseError, SCRATCH_NS, _cfg_of, expect,
                         skip, wait_online)
from matrix.db_seed import seed_event
from matrix.fixtures import _ensure_sender_fixture, _has_deliver_support, _read_flag
from matrix.ports import _free_port
from matrix.webui_support import _a6a_token, _a6b_json, _spawn_webui, _wait_card_archived, _webui_ready, _spawn_webui_port








# ---------------------------------------------------------------- B8 批8 新格

def case_b8_online_rate_ghost(env: Env) -> None:
    """B8 R-2（V-2-1）：online_rate 计算侧活跃集过滤 + 批14 R-6 键回落。

    造数：scratch archive.db 直插**新鲜** ghost sample（30m/2m 龄）——ghost ns 无身份/
    retained/seats 行 ⇒ 不在 active=_known_ns|pool；另插活跃 ns（mqtt-agent）sample。
    断言：1d/7d/30d online_rate 均不含 ghost、含活跃 ns；反向腿 ghost sample 仍在
    events（计算侧过滤，非删数据）。
    批14 R-6 扩展（V-6-1）：mqtt-agent 插**旧格式** detail（online_ai/total_ai）⇒
    服务端回落路径取到 AI 值 0.5（回落缺失时为 0.0）；public 插**新格式**
    detail（online_seats/total_seats，含 human/gateway 计数）且更晚 ⇒ 取新键
    2/3≈0.667（>0，新键路径生效；若误读旧键则为 0.0）；同 ns 多行按最新行取。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import sqlite3

    port = _free_port()
    p, port, data_dir = _spawn_webui_port(env, port=port)
    try:
        arch_db = data_dir / "archive.db"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if arch_db.exists():
                break
            time.sleep(0.2)
        expect(arch_db.exists(), f"archive.db 未就绪：{arch_db}")
        tok = _a6a_token(data_dir)

        now = time.time()
        def _iso(sec_ago: float) -> str:
            return time.strftime("%Y-%m-%dT%H:%M:%S+08:00",
                                 time.localtime(now - sec_ago))

        ghost = "b8-ghost-ns"
        con = sqlite3.connect(str(arch_db))
        try:
            rows = [
                ("sample", ghost, '{"online_ai": 0, "total_ai": 1}', _iso(1800)),
                ("sample", ghost, '{"online_ai": 0, "total_ai": 1}', _iso(120)),
                # 旧格式行（批10 AI 口径键）：断言服务端回落读 online_ai/total_ai
                ("sample", "mqtt-agent", '{"online_ai": 1, "total_ai": 2}', _iso(300)),
                # public 三行：旧格式更早、新格式次之、双键同行最新 ⇒ 每 ns
                # 最新行=双键行。双键行钉「新键优先」语义（exp 代审 eeca8158
                # M1 盲区：纯新键行证不了优先级——若误读旧键 0/1=0.0 必红）
                ("sample", "public", '{"online_ai": 2, "total_ai": 4}', _iso(240)),
                ("sample", "public",
                 '{"online_seats": 2, "total_seats": 3}', _iso(120)),
                ("sample", "public",
                 '{"online_seats": 3, "total_seats": 3, "online_ai": 0, "total_ai": 1}',
                 _iso(60)),
            ]
            for kind, ns, detail, at in rows:
                seed_event(con, kind, ns, detail, at=at)
            con.commit()
        finally:
            con.close()

        for win in ("1d", "7d", "30d"):
            st, data = _a6b_json(
                port, f"/api/metrics?window={win}&granularity=day", tok, timeout=15)
            expect(st == 200, f"B8 R-2 {win} metrics 应 200，实得 {st}: {data}")
            rates = data.get("online_rate") or {}
            expect(ghost not in rates,
                   f"B8 R-2 {win} online_rate 出现幽灵 ns {ghost}：{rates}——活跃集过滤未生效")
            expect("mqtt-agent" in rates,
                   f"B8 R-2 {win} online_rate 丢了活跃 ns mqtt-agent：{rates}")
            # 批14 R-6 回落腿：旧格式行 online_ai/total_ai=1/2 ⇒ 0.5
            expect(rates.get("mqtt-agent") == 0.5,
                   f"B8 R-2 {win} 旧格式 sample 应回落取 AI 值 1/2=0.5，"
                   f"实得 {rates.get('mqtt-agent')!r}：{rates}")
            # 批14 R-6 新键腿+优先级腿：public 最新行=双键同行（新键 3/3=1.0，
            # 旧键 0/1=0.0——取 1.0 即钉死新键优先；M1 盲区补钉）
            expect("public" in rates,
                   f"B8 R-2 {win} online_rate 丢了活跃 ns public：{rates}")
            expect(rates.get("public") == 1.0,
                   f"B8 R-2 {win} public 双键同行应新键优先 3/3=1.0"
                   f"（误读旧键=0.0），实得 "
                   f"{rates.get('public')!r}：{rates}")

        # 反向腿：ghost sample 行仍在 events（计算侧过滤，不是删数据）
        st, data = _a6b_json(port, f"/api/events?kind=sample&ns={ghost}&limit=10", tok)
        expect(st == 200, f"B8 R-2 反向腿 /api/events 应 200，实得 {st}")
        evs = data.get("events") or []
        expect(len(evs) == 2,
               f"B8 R-2 反向腿：ghost sample 应恰为插入的 2 条（实得 {len(evs)}）——"
               "禁止删数据凑绿")
    finally:
        p.terminate()


def case_b8_card_delete_seats(env: Env) -> None:
    """B8 R-3（V-3-1）：card_delete 连带删 seats 两 kind + 两态语义。

    dead 席：删后 API 不渲染/DB 行=0/他席不动/二次删幂等/2s 不回归/send 409。
    live 席：删后消失，重发 retained（模拟心跳）→回归=预期（A 案）。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import sqlite3

    aids = ("b8-del-a", "b8-del-b", "b8-del-live")
    for aid in aids:
        rc, out, err = env.register(aid)
        expect(rc == 0, f"B8 R-3 register {aid} 失败：{out}{err}")
        card = {"id": aid, "name": aid, "worktree": "selftest",
                "capabilities": ["review"]}
        env.seed(SCRATCH_NS, aid, card, {"status": "offline", "holder": ""})

    port = _free_port()
    p, port, data_dir = _spawn_webui_port(env, port=port)
    try:
        tok = _a6a_token(data_dir)
        for aid in aids:
            _wait_card_archived(port, SCRATCH_NS, aid)

        arch_db = data_dir / "archive.db"

        def _seat_rows(aid: str) -> int:
            con = sqlite3.connect(str(arch_db))
            try:
                return con.execute(
                    "SELECT COUNT(*) FROM seats WHERE ns=? AND seat_id=?",
                    (SCRATCH_NS, aid)).fetchone()[0]
            finally:
                con.close()

        # 两 kind 都归档齐全再删（三席各自 card+status=2；B 席也须等满，
        # 否则 retained 回放竞态会在后续断言处假红——子代理复核 P2）。
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and any(_seat_rows(a) < 2 for a in aids):
            time.sleep(0.1)
        expect(all(_seat_rows(a) == 2 for a in aids),
               f"B8 R-3 前置：三席 seats 行均应=2，实得 "
               f"{ {a: _seat_rows(a) for a in aids} }")

        def _seat_ids() -> set[str]:
            st, data = _a6b_json(port, f"/api/ns/{SCRATCH_NS}/seats", tok)
            expect(st == 200, f"B8 R-3 seats API 应 200，实得 {st}: {data}")
            return {str(s.get("id")) for s in (data.get("seats") or [])}

        ids0 = _seat_ids()
        expect(set(aids) <= ids0, f"B8 R-3 前置：三席应都在席位栏，实得 {sorted(ids0)}")

        # 删死席 A：200 + seats_removed=2
        st, resp = _a6b_json(port, f"/api/cards/b8-del-a?ns={SCRATCH_NS}", tok,
                             method="DELETE", csrf=True)
        expect(st == 200 and resp.get("ok") is True,
               f"B8 R-3 删 b8-del-a 应 200 ok，实得 {st}: {resp}")
        expect(int(resp.get("seats_removed") or 0) == 2,
               f"B8 R-3 响应 seats_removed 应为 2，实得 {resp.get('seats_removed')}")
        expect("b8-del-a" not in _seat_ids(),
               "B8 R-3 删除后席位栏仍渲染 b8-del-a（seats 行未连带删）")
        expect(_seat_rows("b8-del-a") == 0,
               f"B8 R-3 b8-del-a seats 行应=0，实为 {_seat_rows('b8-del-a')}")
        expect(_seat_rows("b8-del-b") == 2,
               f"B8 R-3 同 ns 他席 b8-del-b 应保留 2 行，实为 {_seat_rows('b8-del-b')}")

        # 二次删幂等 200；2s 后不回归
        st, resp2 = _a6b_json(port, f"/api/cards/b8-del-a?ns={SCRATCH_NS}", tok,
                              method="DELETE", csrf=True)
        expect(st == 200 and resp2.get("ok") is True,
               f"B8 R-3 二次删除应仍 200，实得 {st}: {resp2}")
        time.sleep(2.0)
        expect("b8-del-a" not in _seat_ids(), "B8 R-3 死席删除 2s 后回归（不应发生）")

        # 死席发信 409 no-card
        st, resp3 = _a6b_json(port, "/api/send", tok, method="POST", csrf=True,
                              body={"ns": SCRATCH_NS, "to": "b8-del-a", "body": "hi"})
        expect(st == 404 and (resp3.get("error") or {}).get("code") == "not_found"
               and (resp3.get("error") or {}).get("details", {}).get("legacy_error") == "no-card",
               f"B8 R-3 删后 send 死席应 404 not_found(no-card)，实得 {st}: {resp3}")

        # 活席腿：删后消失 → 重发 retained（模拟心跳）→ 回归=预期
        st, resp4 = _a6b_json(port, f"/api/cards/b8-del-live?ns={SCRATCH_NS}", tok,
                              method="DELETE", csrf=True)
        expect(st == 200, f"B8 R-3 删 live 席应 200，实得 {st}")
        expect("b8-del-live" not in _seat_ids(), "B8 R-3 live 席删后应消失")
        env.seed(SCRATCH_NS, "b8-del-live",
                 {"id": "b8-del-live", "name": "b8-del-live",
                  "worktree": "selftest", "capabilities": ["review"]},
                 {"status": "offline", "holder": ""})
        _wait_card_archived(port, SCRATCH_NS, "b8-del-live")
        expect("b8-del-live" in _seat_ids(),
               "B8 R-3 live 席重发 retained 后应回归（A 案预期语义）")
    finally:
        p.terminate()


def case_b19_single_present(env: Env) -> None:
    """v2 基线：单窗单封呈递 + 离线积压次窗补呈 + 空窗无幻影重放。

    v2.0 旧 `pull` 栈退役后，原 `85dc033` 基线红锚已无被测对象；本格改以
    保留模块（`common_proto` 主题构造、`v2_test_receiver` 收信夹具、
    `Store`/CLI 真实落库标读）为基线，验证单封呈递、持久会话离线积压、
    空窗 rc4 与无幻影重放。所有主题均经 `common_proto` 构造，T2 切默认
    `v2/` 后自动跟随，不再硬编码 1.x 路径。
    """
    import sqlite3
    from common_config import load_config
    from common_proto import inbox_topic
    from matrix.v2_test_receiver import (spawn_receiver, topics_for,
                                         wait_receiver_ready)

    ns = "b19sp"
    for aid in ("b19-s", "b19-r"):
        rc, out, err = env.register(aid, ns=ns)
        expect(rc == 0, f"B19 单封格：注册 {aid} 失败：{out}{err}")
    cfg_s = env.central(ns, "b19-s")
    cfg_r = env.central(ns, "b19-r")
    cfg_obj = load_config(str(cfg_r), mkdir=False, resolve_broker=False)
    topics = topics_for(cfg_obj, "both")
    expect(inbox_topic(cfg_obj) in topics["inbox"],
           f"B19 v2 基线：common_proto inbox topic 未纳入收信夹具："
           f"{inbox_topic(cfg_obj)} vs {topics['inbox']}")

    def _window(tag: str, timeout: str):
        log = env.tmp / f"b19-v2-{tag}.log"
        p = spawn_receiver(env, cfg_r, timeout=timeout,
                           exit_on_message=True, out_path=log)
        wait_receiver_ready(log)
        return p, log

    def _finish(p, log: Path, timeout: float = 30.0) -> tuple[int, str]:
        try:
            rc = p.wait(timeout=timeout)
        except Exception:  # noqa: BLE001
            p.kill()
            rc = p.wait(timeout=10)
        try:
            text = log.read_text(encoding="utf-8", errors="replace")
        except OSError:
            text = ""
        return rc, text

    def _id_lines(text: str) -> list[str]:
        return re.findall(
            r"^完整 id: ([0-9a-f]{32})（reply 可直接用前 8 位）$", text, re.M)

    db_path = Path(cfg_obj.inbox_db())

    def _row(mid: str):
        con = sqlite3.connect(str(db_path))
        try:
            return con.execute(
                "SELECT read, delivered_at FROM messages WHERE id = ?",
                (mid,)).fetchone()
        finally:
            con.close()

    # ── 窗 1：单封呈递（活着的收信器收到 1 封即退出；标读+标递）────────
    p1, log1 = _window("w1", "30")
    wait_online(env, cfg_r, "b19-r")
    marker1 = f"b19-v2-single-{int(time.time())}"
    from matrix.core import mqtt_send_message
    mid1 = mqtt_send_message(env, cfg_s, "b19-r", marker1)
    rc1, text1 = _finish(p1, log1)
    ids1 = _id_lines(text1)
    expect(rc1 == 0 and ids1 == [mid1] and marker1 in text1,
           f"B19 窗1：应恰呈递 1 封并 rc0：rc={rc1} ids={ids1} "
           f"mid={mid1} log={text1[-400:]}")
    row1 = _row(mid1)
    expect(row1 is not None and row1[0] == 1 and row1[1] is not None,
           f"B19 窗1：呈递封应 read=1 + delivered 非空，实得 {row1}")

    # ── 窗 2：离线积压一封，次窗单封补呈（持久会话）───────────────────
    marker2 = f"b19-v2-queued-{int(time.time())}"
    mid2 = mqtt_send_message(env, cfg_s, "b19-r", marker2)
    p2, log2 = _window("w2", "30")
    rc2, text2 = _finish(p2, log2)
    ids2 = _id_lines(text2)
    expect(rc2 == 0 and ids2 == [mid2] and marker2 in text2,
           f"B19 窗2：离线积压封应被下一窗单封呈递：rc={rc2} ids={ids2} "
           f"mid={mid2} log={text2[-400:]}")
    row2 = _row(mid2)
    expect(row2 is not None and row2[0] == 1 and row2[1] is not None,
           f"B19 窗2：补呈封应 read=1 + delivered 非空，实得 {row2}")

    # ── 窗 3：空窗超时 rc4，无幻影重放 ─────────────────────────────────
    p3, log3 = _window("w3", "2")
    rc3, text3 = _finish(p3, log3, timeout=20.0)
    expect(rc3 == 4 and not _id_lines(text3) and marker1 not in text3
           and marker2 not in text3,
           f"B19 窗3：空窗应 rc4 且零幻影重放：rc={rc3} log={text3[-400:]}")

    # ── 库终态：两封均已入库、均已标读标递，无重复行 ─────────────────────
    con = sqlite3.connect(str(db_path))
    try:
        total = con.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        unread = con.execute(
            "SELECT COUNT(*) FROM messages WHERE read=0").fetchone()[0]
    finally:
        con.close()
    expect(total == 2 and unread == 0,
           f"B19 库终态：应 2 封均已读，实得 total={total} unread={unread}")
    print("      · B19 v2 基线：单封呈递 + 离线积压补呈 + 空窗 rc4 无幻影重放")
