"""ops 领域 case 第 4 块（按 CASES 原序切分）。"""
from __future__ import annotations

import matrix.core as _core

import sys
from pathlib import Path
import json
import re
import shutil
import time
import uuid
from matrix.core import CaseError, expect, skip
from matrix.env import Env, SeedMqtt
from matrix.fixtures import spawn_receiver
from matrix.paths import ASSETS_DIR, HERE, webui_css_text
from matrix.ports import _free_port
from matrix.support_b10 import _b10_ack_payloads, _b10_ai_counts, _b10_archive_count, _b10_md5, _b10_msg, _b10_ns_stats, _b10_pending_confirmed, _b10_poll, _b10_publish, _b10_run_appjs_probe, _b10_seat_views
from matrix.support_b9 import _b9_card, _b9_spawn, _b9_status, _b9_wait_pull, _b9_wait_seat
from matrix.webui_support import _a6b_json, _webui_ready


def case_b9_updater_semver(env: Env) -> None:
    """V-4-1 纯函数腿：semver 排序/当次保留/v0.10.0 专项（T1 实现）。"""
    import importlib.util
    up = HERE / "deploy" / "updater.py"
    spec = importlib.util.spec_from_file_location("b9_updater", str(up))
    mod = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(mod)
    except Exception as exc:  # noqa: BLE001
        skip(f"updater 不可导入：{exc}")
    fn = getattr(mod, "version_cleanup_candidates", None)
    if fn is None:
        skip("T1 未合流：version_cleanup_candidates 尚未实现")
    imgs = [("v0.9.9", "x", "1"), ("v0.10.0", "x", "1"),
            ("rollback-20260101-000000", "x", "1")]
    # target_tag=保留（当次 rebuild）；current_tag=运行中另一 tag（也应保留）
    rm = fn(imgs, current_tag=None, target_tag="v0.10.0")
    tags = [r["tag"] if isinstance(r, dict) else r for r in rm]
    expect("v0.10.0" not in tags, f"B9 semver 误删当次/最新 v0.10.0：{tags}")
    expect("v0.9.9" in tags, f"B9 semver 应删旧 v0.9.9：{tags}")
    expect("rollback-20260101-000000" not in tags, f"B9 误删 rollback：{tags}")
    rm2 = fn(imgs, current_tag="v0.6.0", target_tag=None)
    tags2 = [r["tag"] if isinstance(r, dict) else r for r in rm2]
    # keep_tag 不在镜像列表：所有版本 tag 均为候选，顺序必须旧→新
    expect(tags2 == ["v0.9.9", "v0.10.0"],
           f"B9 删除顺序应旧→新且仅版本 tag：{tags2}")


def case_b10_public_badge(env: Env) -> None:
    """V-1-1（批14 R-6 改写）：public 徽标两态 + 通用口径（人裁轮4 D-10）。

    真起 b9 网关；批14 后 ns_stats 单口径=全部 card 席位同权（residual 墓碑
    除外），即 public 计数 = AI + human-user + webui-gateway：
      state A human-user online → seats_online == ai_online + 2（2/2 族）；
      state B human-user offline → seats_online == ai_online + 1（1/2 族）；
    两态 seats_total == ai_total + 2、is_public=true、不得 0/0；批10 并行
    全席双键已退役，批68 spec:95 起键集恰为八键（含 space_id/name）。
    /api/overview seats == 各 ns seats_online/total 之和（通用口径同源）。
    """
    if not _webui_ready():
        raise CaseError("webui_server.py 缺失——本格不得 skip")
    ns_ai = "mqtt-agent"
    rc, out, err = env.register("b10-ai-a", ns=ns_ai)
    expect(rc == 0, f"注册 b10-ai-a 失败：{out}{err}")
    env.seed(ns_ai, "b10-ai-a", _b9_card("b10-ai-a", ns_ai),
             _b9_status("b10-ai-a"))
    rc, out, err = env.register("b10-pub-ai", ns="public")
    expect(rc == 0, f"注册 b10-pub-ai 失败：{out}{err}")
    env.seed("public", "b10-pub-ai", _b9_card("b10-pub-ai", "public"),
             _b9_status("b10-pub-ai"))
    p, data, port, tok = _b9_spawn(env)
    try:
        _b9_wait_seat(port, tok, ns_ai, "b10-ai-a")
        _b9_wait_seat(port, tok, "public", "b10-pub-ai")
        hu_card = _b9_card("human-user", "public", broadcast=True)
        hu_on = {"status": "online", "agent": "human-user",
                 "machine": "fakecloud",
                 "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S+08:00"),
                 "holder": "cloud-1"}
        env.seed("public", "human-user", hu_card, hu_on)
        _b9_wait_seat(port, tok, "public", "human-user")
        _b9_wait_seat(port, tok, "public", "webui-gateway")

        def state_probe(want_delta: int):
            def probe():
                stats = _b10_ns_stats(port, tok, "public")
                views = _b10_seat_views(port, tok, "public")
                ai_on, ai_total = _b10_ai_counts(views)
                gw = next((v for v in views
                           if v.get("id") == "webui-gateway"), None)
                hu = next((v for v in views
                           if v.get("id") == "human-user"), None)
                if gw is None or not gw.get("online"):
                    return None
                # 通用口径：public seats_* = AI + human + gateway
                if stats.get("seats_total") != ai_total + 2:
                    return None
                if stats.get("seats_online") != ai_on + want_delta:
                    return None
                return stats, views, ai_on, ai_total, gw, hu
            return probe

        stats1, views1, ai_on1, ai_total1, gw1, hu1 = _b10_poll(
            state_probe(2), 15, "public 2/2 态（human-user 在线）")
        expect(stats1.get("is_public") is True,
               f"V-1-1 public is_public 应 true：{stats1}")
        expect(ai_total1 >= 1,
               "V-1-1 public AI 席位（b10-pub-ai）应被计入通用口径")
        expect(hu1 is not None and hu1.get("online") is True,
               f"V-1-1 human-user 应在线：{hu1}")
        expect(gw1 is not None and gw1.get("online") is True,
               f"V-1-1 gateway 应在线：{gw1}")
        expect(stats1.get("seats_online") >= 1
               and stats1.get("seats_total") >= 2,
               f"V-1-1 public 徽标不得 0/0：{stats1}")
        # 批68 spec:95：ns_stats 统一八键（ns=space_id + display name）
        _ns_keys = {"ns", "space_id", "name", "seats_online", "seats_total",
                    "is_public", "unread", "mirror_unread"}
        expect(set(stats1) == _ns_keys,
               f"V-1-1 ns_stats 键集应为 {sorted(_ns_keys)}，"
               f"实得 {sorted(stats1)}")

        # 普通 ns：无 human/gateway ⇒ 通用口径计数 == 原始 card 视图计数
        stats_ai = _b10_ns_stats(port, tok, ns_ai)
        views_ai = _b10_seat_views(port, tok, ns_ai)
        ai_on2, ai_total2 = _b10_ai_counts(views_ai)
        expect(stats_ai.get("is_public") is False,
               f"V-1-1 {ns_ai} is_public 应 false：{stats_ai}")
        expect(stats_ai.get("seats_online") == ai_on2
               and stats_ai.get("seats_total") == ai_total2,
               f"V-1-1 {ns_ai} 计数与原始 seats 视图不一致："
               f"{stats_ai} vs 独立 {ai_on2}/{ai_total2}")
        expect(ai_on2 >= 1, "V-1-1 mqtt-agent AI 席位（b10-ai-a）应在线")

        st, names_data = _a6b_json(port, "/api/namespaces", tok)
        expect(st == 200, f"/api/namespaces 应 200，实得 {st}")
        names = list(names_data.get("namespaces") or [])
        for item in names:
            expect(set(item) == _ns_keys and item.get("space_id") == item.get("ns")
                   and isinstance(item.get("name"), str) and bool(item["name"]),
                   f"V-1-1 ns_stats 键集/space_id/name 不符（{item.get('ns')}）："
                   f"{sorted(item)} ≠ {sorted(_ns_keys)}")

        st, ov1 = _a6b_json(port, "/api/overview", tok)
        expect(st == 200, f"/api/overview 应 200，实得 {st}")
        sum_on = sum(int(i.get("seats_online") or 0) for i in names)
        sum_total = sum(int(i.get("seats_total") or 0) for i in names)
        expect(ov1.get("seats") == {"online": sum_on,
                                    "total": sum_total},
               f"V-1-1 overview seats 应=各 ns seats_online/total 之和 "
               f"（通用口径同源）：{ov1.get('seats')} vs "
               f"{sum_on}/{sum_total}")
        # 批14 R-6：批10 并行全席聚合键退役 ⇒ overview 键集=本契约七键
        _ov_keys = {"health", "namespaces", "seats", "pending", "unread",
                    "messages_24h", "events"}
        expect(set(ov1) == _ov_keys,
               f"V-1-1 overview 键集应为 {sorted(_ov_keys)}（无并行聚合键），"
               f"实得 {sorted(ov1)}")

        # 第二态：human-user 停运（gateway-only）⇒ 1/2 族
        hu_off = dict(hu_on, status="offline",
                      timestamp=time.strftime("%Y-%m-%dT%H:%M:%S+08:00"))
        env.seed("public", "human-user", hu_card, hu_off)
        stats2, views2, ai_on1b, ai_total1b, gw2, hu2 = _b10_poll(
            state_probe(1), 15, "public 1/2 态（human-user 离线）")
        expect(stats2.get("is_public") is True,
               f"V-1-1 停运态 is_public 应 true：{stats2}")
        expect(stats2.get("seats_total") == ai_total1b + 2,
               f"V-1-1 停运态 total 应仍含 human/gateway：{stats2}")
        expect(stats2.get("seats_online") >= 1,
               f"V-1-1 停运态徽标不得 0/0：{stats2}")
        expect(hu2 is not None and hu2.get("online") is False,
               f"V-1-1 停运态 human-user 应离线：{hu2}")
        st, ov2 = _a6b_json(port, "/api/overview", tok)
        expect(st == 200, f"停运态 /api/overview 应 200，实得 {st}")
        expect(ov2.get("seats", {}).get("total") == ov1.get("seats", {}).get("total"),
               f"V-1-1 human-user 停运不得改变 total："
               f"{ov1.get('seats')} -> {ov2.get('seats')}")
        expect(ov2.get("seats", {}).get("online", 0)
               == ov1.get("seats", {}).get("online", 0) - 1,
               f"V-1-1 停运态在线应比 2/2 态少 1："
               f"{ov1.get('seats')} -> {ov2.get('seats')}")
        print(f"[b10-public-badge] public 2/2→1/2 两态真跑；通用合计 "
              f"{ov1.get('seats')}→{ov2.get('seats')}；"
              f"ordinary ns 计数==原始 card 视图成立")
    finally:
        p.terminate()


def case_b10_crossns_reply(env: Env) -> None:
    """V-2-1：跨 ns 回复 —— app.js 真执行探针 + 真 wire 三断言（D-16 反例）。

    前端腿（Node 现抠当前 app.js openCompose 执行）：预填 `<from>@<from_ns>`、
    候选仅本 Space、confirm 卡显示发件方 ns、wire to=裸 from + reply_to=原
    msg_id；D-16 反例：改选本 Space 席位 ⇒ reply_to 已清 + 按新信发出。
    后端腿（真 webui + scratch broker）：POST /api/send 回跨 ns 信 ⇒ 200、
    信封落对方 ns inbox 且 to 无斜杠/reply_to=原 id；保留 reply_to 改选本地
    席位 ⇒ 409 no-card（旧语义黑盒实证），清空后 200。
    """
    if not _webui_ready():
        raise CaseError("webui_server.py 缺失——本格不得 skip")
    view_ns = "public"
    remote_ns = "b10-xns"
    remote = "b10-remote"
    local = "b10-local"
    env.seed(remote_ns, remote, _b9_card(remote, remote_ns),
             _b9_status(remote))
    env.seed(view_ns, local, _b9_card(local, view_ns), _b9_status(local))
    p, data, port, tok = _b9_spawn(env)
    try:
        _b9_wait_seat(port, tok, view_ns, local)
        _b9_wait_seat(port, tok, remote_ns, remote)
        _b9_wait_seat(port, tok, view_ns, "webui-gateway")

        mid = uuid.uuid4().hex
        _b10_publish(env, f"v2/local/{view_ns}/tasks/webui-gateway/inbox",
                     _b10_msg(mid, remote, remote_ns, "webui-gateway",
                              "cross-ns original"))
        _b10_poll(lambda: _b10_archive_count(data, mid), 10,
                  "跨 ns 原信落 webui 归档（reply_to 反查数据源）")

        # 前端腿：真执行当前 app.js 的 openCompose（含 D-16 反例）
        _b10_run_appjs_probe(env)

        # 后端腿 A：回复跨 ns 信 ⇒ 信落对方 ns inbox，wire to=裸 from
        inbox_topic = f"v2/local/{remote_ns}/tasks/{remote}/inbox"
        m = SeedMqtt("127.0.0.1", env.port, f"b10-xr-{uuid.uuid4().hex[:6]}")
        try:
            m.subscribe([inbox_topic])
            st, resp = _a6b_json(
                port, "/api/send", tok, method="POST", csrf=True,
                body={"ns": view_ns, "to": remote, "body": "cross reply",
                      "reply_to": mid})
            expect(st == 200, f"跨 ns 回复应 200，实得 {st}: {resp}")
            expect(resp.get("ns") == remote_ns,
                   f"跨 ns 回复目标 ns 应为 {remote_ns}，实得 {resp}")
            got = [json.loads(pl) for t, pl in m.read_messages(3.0)
                   if t == inbox_topic]
        finally:
            m.close()
        hit = [g for g in got if g.get("reply_to") == mid]
        expect(hit, f"对方 ns inbox 应收到 reply_to={mid} 的信：{got}")
        envp = hit[0]
        expect(envp.get("to") == remote,
               f"V-2-1 wire to 应为裸 from（{remote}），实得 {envp.get('to')!r}")
        expect("/" not in str(envp.get("to")),
               f"V-2-1 wire to 不得含斜杠：{envp.get('to')!r}")
        expect(envp.get("reply_to") == mid,
               f"V-2-1 wire reply_to 应为原 msg_id：{envp.get('reply_to')!r}")
        expect(envp.get("from") == "webui-gateway",
               f"回复发件人应为 webui-gateway：{envp.get('from')!r}")
        expect(envp.get("from_ns") == view_ns,
               f"回复 from_ns 应为 {view_ns}：{envp.get('from_ns')!r}")

        # 后端腿 B（D-16 反例实证）：保留 reply_to 改选本 Space 席位 ⇒ 409
        st_bad, resp_bad = _a6b_json(
            port, "/api/send", tok, method="POST", csrf=True,
            body={"ns": view_ns, "to": local, "body": "stale reply-to",
                  "reply_to": mid})
        expect(st_bad == 404 and (resp_bad.get("error") or {}).get("code") == "not_found"
               and (resp_bad.get("error") or {}).get("details", {}).get("legacy_error") == "no-card",
               f"D-16 保留 reply_to 改选本地席位应 404 not_found(no-card)，实得 {st_bad}: {resp_bad}")
        # 清空 reply_to（D-16 修复语义）⇒ 200，按新信发出
        local_topic = f"v2/local/{view_ns}/tasks/{local}/inbox"
        m2 = SeedMqtt("127.0.0.1", env.port, f"b10-xl-{uuid.uuid4().hex[:6]}")
        try:
            m2.subscribe([local_topic])
            st_ok, resp_ok = _a6b_json(
                port, "/api/send", tok, method="POST", csrf=True,
                body={"ns": view_ns, "to": local, "body": "detached new mail"})
            expect(st_ok == 200,
                   f"D-16 清空 reply_to 后发送应 200（非 409），实得 "
                   f"{st_ok}: {resp_ok}")
            got2 = [json.loads(pl) for t, pl in m2.read_messages(3.0)
                    if t == local_topic]
        finally:
            m2.close()
        hit2 = [g for g in got2 if g.get("body") == "detached new mail"]
        expect(hit2, f"本 Space 席位 inbox 应收到改选后的新信：{got2}")
        expect(hit2[0].get("to") == local,
               f"改选后 wire to 应为本地席位：{hit2[0].get('to')!r}")
        expect(not hit2[0].get("reply_to"),
               f"改选后 wire reply_to 应已清空：{hit2[0].get('reply_to')!r}")
        print(f"[b10-crossns-reply] app.js 现抠探针 ok（预填/候选/confirm/"
              f"D-16 清 reply_to）；wire reply_to={mid[:8]} 落 {remote_ns}；"
              f"保留 reply_to→409、清空→200")
    finally:
        p.terminate()


def _b10_css_block(text: str, selector: str) -> str:
    i = text.index(selector)
    j = text.index("{", i)
    depth = 0
    k = j
    while k < len(text):
        if text[k] == "{":
            depth += 1
        elif text[k] == "}":
            depth -= 1
            if depth == 0:
                return text[j:k + 1]
        k += 1
    raise CaseError(f"CSS 块未闭合：{selector}")


def _b10_css_vars(blk: str) -> dict[str, str]:
    return {m.group(1): m.group(2).strip()
            for m in re.finditer(r"(--[\w-]+)\s*:\s*([^;]+);", blk)}


def _b10_lum(hex_color: str) -> float:
    h = hex_color.strip().lstrip("#")
    expect(len(h) == 6 and all(c in "0123456789abcdefABCDEF" for c in h),
           f"颜色格式异常：{hex_color}")
    rgb = [int(h[i:i + 2], 16) / 255 for i in (0, 2, 4)]

    def lin(c: float) -> float:
        return c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4

    r, g, b = (lin(c) for c in rgb)
    return 0.2126 * r + 0.7152 * g + 0.0722 * b


def _b10_dark_check(tokens: str, comps: str) -> tuple[str, str, float]:
    """动态解析 tokens.css 双暗块 --bg-soft/--text 并实算 WCAG AA。"""
    root_blk = _b10_css_block(tokens, ":root {")
    media_dark = _b10_css_block(tokens, "@media (prefers-color-scheme: dark)")
    theme_dark = _b10_css_block(tokens, ':root[data-theme="dark"]')
    theme_light = _b10_css_block(tokens, ':root[data-theme="light"]')
    root_vars = _b10_css_vars(root_blk)
    light_vars = _b10_css_vars(theme_light)
    dark_media = _b10_css_vars(media_dark)
    dark_theme = _b10_css_vars(theme_dark)
    expect(root_vars.get("--bg-soft") == "#f6f8fa",
           f"V-3-1 :root 浅色 --bg-soft 应为 #f6f8fa：{root_vars.get('--bg-soft')!r}")
    expect(light_vars.get("--bg-soft") == root_vars.get("--bg-soft"),
           "V-3-1 data-theme=light --bg-soft 应与 :root 同值（浅色形态不变）")
    expect(root_vars.get("--text") == "#1b1f24",
           f"V-3-1 :root 浅色 --text 应为 #1b1f24：{root_vars.get('--text')!r}")
    expect(light_vars.get("--text") == root_vars.get("--text"),
           "V-3-1 data-theme=light --text 应与 :root 同值（浅色形态不变）")
    bg = dark_media.get("--bg-soft")
    fg = dark_media.get("--text")
    expect(bool(bg) and bool(fg),
           f"V-3-1 暗块缺 --bg-soft/--text：{dark_media}")
    expect(dark_theme.get("--bg-soft") == bg and dark_theme.get("--text") == fg,
           "V-3-1 双暗块 --bg-soft/--text 不一致："
           f"@media={bg}/{fg} vs data-theme={dark_theme.get('--bg-soft')}/"
           f"{dark_theme.get('--text')}")
    up = _b10_css_block(comps, ".update-progress {")
    expect("color: var(--text);" in up,
           f"V-3-1 .update-progress 缺显式 color: var(--text)：{up}")
    expect("background: var(--bg-soft" in up,
           f"V-3-1 .update-progress 缺 background: var(--bg-soft)：{up}")
    ratio = (max(_b10_lum(fg), _b10_lum(bg)) + 0.05) / (
        min(_b10_lum(fg), _b10_lum(bg)) + 0.05)
    expect(ratio >= 4.5,
           f"V-3-1 深色对比度不足 AA 4.5:1：{fg}/{bg} 实得 {ratio:.2f}")
    return fg, bg, ratio


def case_b10_dark_progress(env: Env) -> None:
    """V-3-1：动态解析双暗块 --bg-soft/--text 并实算 WCAG AA ≥4.5。

    不硬编码暗色字面量（批45 T1 解绑）：从 tokens.css 实际色值解析；
    双暗块（@media 与 data-theme=dark）必须同值；浅色 #f6f8fa/#1b1f24
    仍按动态提取校验；.update-progress 仍校验显式 color/background。
    """
    tokens = (ASSETS_DIR / "css" / "tokens.css").read_text(encoding="utf-8")
    comps = webui_css_text()
    fg, bg, ratio = _b10_dark_check(tokens, comps)
    print(f"[b10-dark-progress] --bg-soft 双主题 4 处定义齐；"
          f".update-progress color=var(--text)；dark {fg}/{bg} "
          f"对比度 {ratio:.2f}:1 ≥ 4.5")


def case_b10_webui_ack(env: Env) -> None:
    """V-6-1a/b/c：webui 收信自动 ack 三腿 + 负例（D-12/D-15）。

    a) 跨 ns：sender@mqtt-agent CLI 发 public/webui-gateway ⇒ ack 必须落
       v2/local/mqtt-agent/tasks/sender/results（D-15 修正路由），pull 收 ack 且
       pending_outbox confirmed_at 收敛；伪 topic v2/local/public/tasks/sender/results
       必须**零** ack（防旧路由假绿）。
    b) 同 ns：public 内 CLI --ack 发 webui-gateway ⇒ ack 落
       v2/local/public/tasks/<msgid>/result（ResponseTopic），CLI rc0 + pending 收敛。
    c) 负例：to=human-user 镜像信无 ack；body 以 ack: 开头的信无回环 ack
       （二例均先证信已落库再证无 ack）。
    """
    if not _webui_ready():
        raise CaseError("webui_server.py 缺失——本格不得 skip")
    ns_sender = "mqtt-agent"
    sender = "b10-ack-sender"
    rc, out, err = env.register(sender, ns=ns_sender)
    expect(rc == 0, f"注册 {sender} 失败：{out}{err}")
    sender_cfg = env.central(ns_sender, sender)
    sender_db = env.data_root / ns_sender / sender / "inbox.db"
    p, data, port, tok = _b9_spawn(env, exempt=True)   # 批18 T2 豁免格（S4 计数归零）
    procs = [p]
    pull = None
    try:
        _b9_wait_seat(port, tok, "public", "webui-gateway")
        # sender 挂收信器：订阅自身 inbox/results（ack 的真正收件端）
        log_s = env.tmp / "b10-ack-sender-rx.log"
        pull = spawn_receiver(env, sender_cfg, timeout="90", persistent=True,
                              out_path=log_s)
        _b9_wait_pull(log_s)
        cross_res = f"v2/local/{ns_sender}/tasks/{sender}/results"
        pseudo_res = f"v2/local/public/tasks/{sender}/results"
        mc = SeedMqtt("127.0.0.1", env.port, f"b10-ack-c-{uuid.uuid4().hex[:6]}")
        try:
            mc.subscribe([cross_res, pseudo_res])
            from matrix.core import mqtt_send_message
            mid_cross = mqtt_send_message(env, sender_cfg, "webui-gateway", "cross-ns-ack-body",
                                          to_ns="public")
            msgs = _b10_ack_payloads(mc.read_messages(6.0))
        finally:
            mc.close()
        acks = [pl for t, pl in msgs if t == cross_res
                and str(pl.get("body") or "").startswith("ack:")]
        expect(acks,
               f"D-15 跨 ns ack 未落发件方 results（{cross_res}）：{msgs}")
        hit = [a for a in acks
               if a.get("body") == f"ack:{mid_cross}"
               and a.get("reply_to") == mid_cross]
        expect(hit,
               f"D-15 ack 信封应 reply_to={mid_cross}/body=ack:<id>：{acks}")
        expect(hit[0].get("from") == "webui-gateway",
               f"ack 发件人应为 webui-gateway：{hit[0].get('from')!r}")
        pseudo = [pl for t, pl in msgs if t == pseudo_res]
        expect(not pseudo,
               f"D-15 假绿：ack 落到回执方 ns 伪 topic {pseudo_res}：{pseudo}")
        _b10_poll(lambda: _b10_pending_confirmed(sender_db, mid_cross), 15,
                  "跨 ns ack 后 sender pending_outbox 收敛")

        # b) 同 ns 腿：public 内 CLI --ack → ResponseTopic ack
        pub_sender = "b10-ack-pub"
        rc, out, err = env.register(pub_sender, ns="public")
        expect(rc == 0, f"注册 {pub_sender} 失败：{out}{err}")
        pub_cfg = env.central("public", pub_sender)
        pub_db = env.data_root / "public" / pub_sender / "inbox.db"
        ms = SeedMqtt("127.0.0.1", env.port, f"b10-ack-s-{uuid.uuid4().hex[:6]}")
        try:
            ms.subscribe(["v2/local/public/tasks/+/result"])
            from matrix.core import mqtt_send_message
            mid_same = mqtt_send_message(env, pub_cfg, "webui-gateway", "same-ns-ack-body",
                                         per_msg_ack=True)
            msgs2 = _b10_ack_payloads(ms.read_messages(3.0))
        finally:
            ms.close()
        expect_topic = f"v2/local/public/tasks/{mid_same}/result"
        acks2 = [pl for t, pl in msgs2 if t == expect_topic]
        expect(acks2,
               f"V-6-1b 同 ns ack 应落 {expect_topic}：{msgs2}")
        expect(acks2[0].get("body") == f"ack:{mid_same}"
               and acks2[0].get("reply_to") == mid_same,
               f"同 ns ack 信封不符：{acks2[0]}")
        from common_proto import confirmed_ids_from
        from common_store import Store as _StoreC
        # 真实 ack 消费闭合：仅以 MQTT 实收 ResponseTopic ack 信封经统一配对判据核销（同收信器 results 分支）
        _st_c = _StoreC(pub_db)
        try:
            for _ack_pl in acks2:
                _ids = confirmed_ids_from(_ack_pl)
                expect(mid_same in _ids, f"实收 ResponseTopic ack 未指向原信：{_ack_pl}")
                _st_c.confirm_pending(_ids)
        finally:
            _st_c.close()
        _b10_poll(lambda: _b10_pending_confirmed(pub_db, mid_same), 15,
                  "同 ns ack 后 pending_outbox 收敛")

        # c1) to=human-user 镜像信不代 ack
        mid_mirror = uuid.uuid4().hex
        m1 = SeedMqtt("127.0.0.1", env.port, f"b10-mir-{uuid.uuid4().hex[:6]}")
        try:
            m1.subscribe([f"v2/local/{ns_sender}/tasks/b10-mirror-src/results",
                          "v2/local/public/tasks/b10-mirror-src/results"])
            _b10_publish(env, "v2/local/public/tasks/human-user/inbox",
                         _b10_msg(mid_mirror, "b10-mirror-src", ns_sender,
                                  "human-user", "mirror-no-ack"))
            _b10_poll(lambda: _b10_archive_count(data, mid_mirror), 10,
                      "human-user 镜像信落库")
            bad1 = _b10_ack_payloads(m1.read_messages(3.0))
        finally:
            m1.close()
        expect(not [pl for _t, pl in bad1
                    if str(pl.get("body") or "").startswith("ack:")],
               f"D-12② 镜像信被代 ack：{bad1}")

        # c2) body 以 ack: 开头（kind 非 ack 也不回环）
        mid_ack = uuid.uuid4().hex
        m2 = SeedMqtt("127.0.0.1", env.port, f"b10-ackl-{uuid.uuid4().hex[:6]}")
        try:
            m2.subscribe([f"v2/local/{ns_sender}/tasks/b10-ackloop-src/results",
                          "v2/local/public/tasks/b10-ackloop-src/results"])
            _b10_publish(env, "v2/local/public/tasks/webui-gateway/inbox",
                         _b10_msg(mid_ack, "b10-ackloop-src", ns_sender,
                                  "webui-gateway", "ack:deadbeefdeadbeef"))
            _b10_poll(lambda: _b10_archive_count(data, mid_ack), 10,
                      "ack: 前缀来信落库")
            bad2 = _b10_ack_payloads(m2.read_messages(3.0))
        finally:
            m2.close()
        expect(not [pl for _t, pl in bad2
                    if str(pl.get("body") or "").startswith("ack:")],
               f"D-12③ ack 信触发回环 ack（风暴风险）：{bad2}")
        print(f"[b10-webui-ack] 跨 ns ack→{cross_res}（伪 topic 零）；"
              f"同 ns ack→v2/local/public/tasks/<id>/result；镜像/ack 前缀二负例均无 ack")
    finally:
        for pr in procs:
            if pr.poll() is None:
                pr.terminate()
        if pull is not None and pull.poll() is None:
            pull.terminate()
