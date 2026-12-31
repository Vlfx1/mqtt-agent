"""cli 领域 case 第 2 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import re
import time
from matrix.core import SCRATCH_NS, _card, _cfg_of, _rmtree_collect, _status, expect, wait_online
from matrix.fixtures import _pair_await_pending, _pair_pending_row, _pair_send_raw, _set_daemon_flag
from matrix.v2_test_receiver import _pair_drain, _pair_keep_sender_alive, _pair_receiver_pull
from matrix.ports import _free_port



def case_cleanup_handle_occupy(env: Env) -> None:
    """T-2a/T-2b 句柄占用族（负向）：打开文件不共享删除（Windows 语义）⇒
    _rmtree_collect 必须**把失败报出来**（PermissionError 条目、路径点名）——
    旧 ignore_errors=True 形态在此静默吞掉，正是 §九-1 的「自报已清理不可尽信」。
    句柄释放后再清 ⇒ 自愈成功（失败是暂态，不是泄漏）。"""
    import tempfile as _tf
    d = Path(_tf.mkdtemp(prefix="cleanup-ho-", dir=str(env.tmp)))
    locked = d / "locked.txt"
    locked.write_text("x", encoding="utf-8")
    fh = open(locked, "r")                        # 不共享删除的打开句柄
    try:
        fails = _rmtree_collect(d)
        expect(fails, "句柄占用时 _rmtree_collect 必须上报失败（不得静默吞）")
        expect(any("locked.txt" in p for p, _ in fails),
               f"失败清单应点名被占文件：{fails}")
        expect(any("PermissionError" in why for _, why in fails),
               f"句柄占用应落 PermissionError 族：{fails}")
    finally:
        fh.close()
    fails2 = _rmtree_collect(d)                   # 释放后自愈
    expect(fails2 == [] and not d.exists(),
           f"句柄释放后应删净（失败是暂态非泄漏）：{fails2} / exists={d.exists()}")




# ---------------------------------------------------------------- B1/F1（v0.3.2）













def case_pairing_send_no_receipt(env: Env) -> None:
    """五格①：send 形态 × 对端**无任何回执** ⇒ pending 必不闭合（契约即如此）。

    格位语义：无回执 ⇒ 无核销来源 ⇒ pending 保持未确认。
    这是**规格行为**，不是缺陷 ⇒ 本格在基线与修复头上都应绿。
    断言的是「不闭合」这一确定事实，不是「碰巧没闭合」。
    """
    rc, _, _ = env.register("tmp-pair-s1")
    expect(rc == 0, "register 发送席失败")
    rc, _, _ = env.register("tmp-pair-r1")
    expect(rc == 0, "register 收信席失败")
    cfg_tx = _cfg_of(env, "tmp-pair-s1")
    cfg_rx = _cfg_of(env, "tmp-pair-r1")

    # 收信席**在线但 ack_on_receipt=false** ⇒ 不产生自动 ack（= 无回执）
    _set_daemon_flag(cfg_rx, "ack_on_receipt", "false")
    p = _pair_receiver_pull(env, "tmp-pair-r1", cfg_rx)
    _stop_tx: list = []
    _pair_keep_sender_alive(env, "tmp-pair-s1", cfg_tx, _stop_tx)   # 发信席在岗收 ack

    mid = _pair_send_raw(env, "tmp-pair-s1", "tmp-pair-r1", "pair-send-no-receipt")
    _pair_drain(p)

    # ★ 前置断言：**账必须存在**（task ④ 槽 P2 意见，恒假断言家族加固）
    #   负向断言 `cat is None` 单用无法区分「账在且未闭」与「压根没这条账」——
    #   若 record_pending 没落库，格子照样绿（假绿通道）。
    #   ⇒ 先证行存在且未闭，再断言「未闭」；负向断言收紧为「账在且未闭」。
    row = _pair_pending_row(env, "tmp-pair-s1", mid)
    expect(row is not None,
           f"无回执格：pending 行应存在（否则本格测的是『根本没这条账』而非"
           f"『无回执⇒不闭合』）——查不到 msg_id={mid[:8]}")
    cat, wat = row[2], row[3]
    expect(cat is None,
           f"无回执格：pending 不应闭合（confirmed_at 应为 NULL），实得 {cat!r}")
    print(f"      · 无回执格：{mid[:8]} 账在且未闭 confirmed_at={cat!r}"
          f" warned_at={wat!r}（符合契约）")
    _stop_tx.append(1)




def case_pairing_send_auto_ack(env: Env) -> None:
    """五格②：send 形态 × 对端**自动 ack** ⇒ pending 必须闭合。

    这是 send 形态的**唯一活路径**（auto-ack 落 {ns}/tasks/{from}/results）。
    基线应绿（该路径本来就通）；修复后仍须绿 ⇒ 防回归护栏。
    """
    rc, _, _ = env.register("tmp-pair-s2")
    expect(rc == 0, "register 发送席失败")
    rc, _, _ = env.register("tmp-pair-r2")
    expect(rc == 0, "register 收信席失败")
    cfg_tx = _cfg_of(env, "tmp-pair-s2")
    cfg_rx = _cfg_of(env, "tmp-pair-r2")
    _set_daemon_flag(cfg_rx, "ack_on_receipt", "true")

    p = _pair_receiver_pull(env, "tmp-pair-r2", cfg_rx)
    _stop_tx: list = []
    _pair_keep_sender_alive(env, "tmp-pair-s2", cfg_tx, _stop_tx)
    mid = _pair_send_raw(env, "tmp-pair-s2", "tmp-pair-r2", "pair-send-auto-ack")
    _pair_drain(p)

    cat = _pair_await_pending(env, "tmp-pair-s2", mid, timeout=12)
    expect(cat is not None,
           f"自动 ack 格：pending 应闭合（confirmed_at 非空），实得 {cat!r}")
    print(f"      · 自动 ack 格：{mid[:8]} 已闭合")
    _stop_tx.append(1)




def case_pairing_send_content_reply(env: Env) -> None:
    """五格③：send 形态 × 对端**仅内容回信**（不回 ack）⇒ pending 必须闭合。

    ★ D-B 的核心格：内容回信走 **inbox 路径**，基线上该路径不调
    confirm_pending ⇒ pending 永闭；修复后必须闭合。
    """
    rc, _, _ = env.register("tmp-pair-s3")
    expect(rc == 0, "register 发送席失败")
    rc, _, _ = env.register("tmp-pair-r3")
    expect(rc == 0, "register 收信席失败")
    cfg_tx = _cfg_of(env, "tmp-pair-s3")
    cfg_rx = _cfg_of(env, "tmp-pair-r3")
    # 对端**关闭自动 ack** ⇒ 只可能靠内容回信核销（D-B 的唯一通路）
    _set_daemon_flag(cfg_rx, "ack_on_receipt", "false")

    p = _pair_receiver_pull(env, "tmp-pair-r3", cfg_rx)
    _stop_tx: list = []
    _pair_keep_sender_alive(env, "tmp-pair-s3", cfg_tx, _stop_tx)
    mid = _pair_send_raw(env, "tmp-pair-s3", "tmp-pair-r3", "pair-send-content-reply")
    out = _pair_drain(p)
    m = re.search(r"\[[^\]]+\]\s+([0-9a-f]{8})\s+tmp-pair-s[0-9]\s*->\s*tmp-pair-r[0-9]", out)
    expect(m is not None, f"收信席未呈递原信：{out[:300]}")

    # 收信席用**内容回信**（reply）回原信：reply_to 指回原信 id
    from matrix.core import mqtt_send_message
    rmid = mqtt_send_message(env, cfg_rx, "tmp-pair-s3", "pair-content-reply",
                             reply_to=mid, record=False)
    expect(bool(rmid), "内容回信发布失败")

    cat = _pair_await_pending(env, "tmp-pair-s3", mid, timeout=12)
    expect(cat is not None,
           f"仅内容回信格：pending 应被内容回信核销（confirmed_at 非空），实得 {cat!r}")
    print(f"      · 仅内容回信格：{mid[:8]} 已闭合")
    _stop_tx.append(1)




def case_pairing_reply_auto_ack(env: Env) -> None:
    """五格④：reply 形态 × 对端**自动 ack** ⇒ pending 必须闭合，且 ack 不得落伪 topic。

    ★ D-A 的核心格：发信侧自带 reply_to（reply 形态）⇒ 基线上 ack 被发到
    伪 topic（以 reply_to 的消息 id 命名）⇒ 发信方收不到 ⇒ pending 永闭。
    修复后 ack 必须落 {ns}/tasks/{from}/results。

    ★★ 两层断言：
      (a) ack **落点**：不得落伪 topic（reply_to 那个 id 串当 topic）。
      (b) 发信方 pending **闭合**。
    落点断言是本批的独立价值——只断言 pending 闭合，会漏掉「ack 落错地方
    但恰好被别处补上」的假绿。
    """
    rc, _, _ = env.register("tmp-pair-s4")
    expect(rc == 0, "register 发送席失败")
    rc, _, _ = env.register("tmp-pair-r4")
    expect(rc == 0, "register 收信席失败")
    cfg_tx = _cfg_of(env, "tmp-pair-s4")
    cfg_rx = _cfg_of(env, "tmp-pair-r4")
    _set_daemon_flag(cfg_rx, "ack_on_receipt", "true")

    # reply 形态：发信侧自带 reply_to（指向一个**不存在的**原信——
    # 真实场景是回复某封信；这里只要它非空即可复现 D-A 的路由分支）
    fake_parent = "a" * 32

    # ⚠️ 探针必须**先订阅再发信**：MQTT 对无订阅者不投递 ⇒ 先发后订必然收不到，
    #   那样测的是「探针订阅时机」而不是「ack 落点」。
    #   探针同时订两处：正确的 results topic + **伪 topic**（reply_to 的 id 串）
    #   —— 只有两处都没收到，才说明 ack 去了别的地方（真丢）；
    #   若伪 topic 收到了，就是 D-A 的确证。
    import paho.mqtt.client as mqtt
    from common_config import load_config
    from common_proto import results_topic as _results_topic
    cfg_rxc = load_config(str(cfg_rx), mkdir=False)
    results_topic = _results_topic(cfg_rxc, "tmp-pair-s4")
    pseudo_topic = fake_parent
    seen: list[tuple[str, str]] = []
    probe = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pair-probe")
    probe.on_message = lambda cl, u, msg: seen.append(
        (msg.topic, json.loads(msg.payload.decode("utf-8")).get("body", "")))
    probe.connect(cfg_rxc.host, cfg_rxc.port, 30)
    probe.loop_start()
    probe.subscribe(results_topic, qos=1)
    probe.subscribe(pseudo_topic, qos=1)
    probe.subscribe(results_topic.rsplit("/", 2)[0] + "/#", qos=1)  # 兜底：任何 topic 都抓
    time.sleep(0.8)

    p = _pair_receiver_pull(env, "tmp-pair-r4", cfg_rx)
    _stop_tx: list = []
    _pair_keep_sender_alive(env, "tmp-pair-s4", cfg_tx, _stop_tx)
    mid = _pair_send_raw(env, "tmp-pair-s4", "tmp-pair-r4", "pair-reply-auto-ack",
                         reply_to=fake_parent)

    _pair_drain(p)
    time.sleep(2.0)
    probe.loop_stop()
    probe.disconnect()

    # (a) 落点断言：ack 必须落在 {ns}/tasks/{from}/results
    acked = [b for t, b in seen if t == results_topic and b.startswith("ack:")]
    expect(acked,
           f"reply×自动 ack 格：发信方 results topic 上应收到底 ack，"
           f"实收 topic={ [t for t, _ in seen] }")
    # 伪 topic = 把 reply_to 的 id 当 topic 用 ⇒ 该 id 串不应成为 topic
    pseudo_hits = [t for t, _ in seen if pseudo_topic in t]
    expect(not pseudo_hits,
           f"reply×自动 ack 格：ack 落到了伪 topic（reply_to 的 id 串当 topic 用）：{pseudo_hits}")
    print(f"      · reply×自动 ack 格：ack 落点={results_topic}（未落伪 topic）")

    # (b) 闭合断言
    cat = _pair_await_pending(env, "tmp-pair-s4", mid, timeout=12)
    expect(cat is not None,
           f"reply×自动 ack 格：pending 应闭合（confirmed_at 非空），实得 {cat!r}")
    print(f"      · reply×自动 ack 格：{mid[:8]} 已闭合")
    _stop_tx.append(1)




def case_pairing_reply_content_reply(env: Env) -> None:
    """五格⑤：reply 形态 × 对端**仅内容回信**（不回 ack）⇒ pending 必须闭合。

    ★ **D-A + D-B + D-E 三叠加格**：发信侧自带 reply_to（ack 必丢），
    对端又只做内容回信 ⇒ 基线上**三重永闭**。

    ★★ 闭合**依赖 D-E**（不是「D-A/D-B 任一修好即可」）——
    这句是 task ④ 槽 P3 意见的整改（原 docstring 写「两处修好任一即可闭合」，
    已被 fab9103 实测**证伪**：D-A+D-B 均已修的 fab9103 上本格**仍红**，
    直到 4783dce 落 D-E（reply_to 恒指被回信）才转绿）。
    三者各自的角色：
      D-A ⇒ ack 落伪 topic，回执根本到不了；
      D-B ⇒ 内容回信走 inbox 路径，该路径不核销；
      D-E ⇒ 内容回信的 reply_to 挂会话根而非被回信 ⇒ 即使核销发生也打不中。
    ⇒ 缺任何一条，本格都不闭合。
    """
    rc, _, _ = env.register("tmp-pair-s5")
    expect(rc == 0, "register 发送席失败")
    rc, _, _ = env.register("tmp-pair-r5")
    expect(rc == 0, "register 收信席失败")
    cfg_tx = _cfg_of(env, "tmp-pair-s5")
    cfg_rx = _cfg_of(env, "tmp-pair-r5")
    _set_daemon_flag(cfg_rx, "ack_on_receipt", "false")

    fake_parent = "b" * 32
    p = _pair_receiver_pull(env, "tmp-pair-r5", cfg_rx)
    _stop_tx: list = []
    _pair_keep_sender_alive(env, "tmp-pair-s5", cfg_tx, _stop_tx)
    mid = _pair_send_raw(env, "tmp-pair-s5", "tmp-pair-r5", "pair-reply-content-reply",
                         reply_to=fake_parent)
    out = _pair_drain(p)
    m = re.search(r"\[[^\]]+\]\s+([0-9a-f]{8})\s+tmp-pair-s[0-9]\s*->\s*tmp-pair-r[0-9]", out)
    expect(m is not None, f"收信席未呈递原信：{out[:300]}")

    from matrix.core import mqtt_send_message
    rmid = mqtt_send_message(env, cfg_rx, "tmp-pair-s5", "pair-reply-content-answer",
                             reply_to=mid, record=False)
    expect(bool(rmid), "内容回信发布失败")

    cat = _pair_await_pending(env, "tmp-pair-s5", mid, timeout=12)
    expect(cat is not None,
           f"reply×仅内容回信格：pending 应闭合（confirmed_at 非空），实得 {cat!r}")
    print(f"      · reply×仅内容回信格：{mid[:8]} 已闭合")
    _stop_tx.append(1)




