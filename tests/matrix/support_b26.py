"""b26 批夹具：群聊 wire observer/游标/agentd 起停。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import subprocess
import time
import uuid
from matrix.core import CaseError, SCRATCH_NS
from matrix.env import SeedMqtt
from matrix.fixtures import spawn_receiver



# ---------------------------------------------------------------- 批26 T2（R-2）

_B26_IM_CHECK_SRC = r'''import json
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, sys.argv[1])
from wake_render import render_group_wake_block, render_im_items

failures = []
tz = timezone(timedelta(hours=8))
now = datetime(2026, 12, 5, 15, 30, tzinfo=tz)


def expect(cond, msg):
    if not cond:
        failures.append(msg)


single = [{"id": "a" * 32, "ts": "2026-12-05T15:20:00+08:00",
           "from": "zcode-main", "from_ns": "mqtt-agent", "body": "单封正文"}]
items, text = render_im_items(single, now_local=now, local_ns="mqtt-agent")
expect(text == "[15:20] zcode-main (私聊) #aaaaaaaa\n单封正文",
       f"单封私聊输出不应有装饰：{text!r}")
expect(items[0]["chat"] == "private", "items.chat 单封应为 private")

multi = [
    {"id": "b" * 32, "ts": "2026-12-05T15:20:00+08:00", "from": "zcode-main",
     "from_ns": "mqtt-agent", "body": "一"},
    {"id": "c" * 32, "ts": "2026-12-05T15:21:00+08:00", "from": "webui-gateway",
     "from_ns": "public", "chat": "broadcast", "body": "二"},
    {"id": "d" * 32, "ts": "2026-12-05T15:22:00+08:00", "from": "zcode-task",
     "from_ns": "mqtt-agent", "chat": "group", "room": "dev", "body": "三"},
]
items, text = render_im_items(multi, now_local=now, local_ns="mqtt-agent")
expect("(1/3)" in text and "(3/3)" in text, f"多封应带 (n/N)：{text!r}")
expect("\n\n---\n\n" in text, "多封应有 --- 分隔")
expect("(多目标私信)" in text and "webui-gateway@public" in text,
       "广播应标 (多目标私信) 且跨 ns 带 @ns")
expect("(群聊:dev)" in text, "非默认房间应标 (群聊:<room>)")
expect(items[2].get("room") == "dev", "群聊 items 应带 room")

rows = [
    {"id": "e" * 32, "seq": 1, "ts": "2026-12-05T15:10:00+08:00",
     "from": "zcode-task", "from_ns": "mqtt-agent", "body": "旧"},
    {"id": "f" * 32, "seq": 2, "ts": "2026-12-05T15:11:00+08:00",
     "from": "zcode-task", "from_ns": "mqtt-agent", "body": "新"},
]
gitems, gtext = render_group_wake_block(
    "default", rows, truncated_count=5, now_local=now, local_ns="mqtt-agent")
expect(gtext.startswith("… 已省略更早 5 条群聊消息")
       and "bus_query" in gtext and "agentc group history" not in gtext,
       f"缺 bus_query 省略提示：{gtext!r}")
expect("(群聊)" in gtext and "#eeeeeeee" in gtext, "群聊块五要素缺失")
gitems, gtext = render_group_wake_block(
    "dev", rows, truncated_count=1, now_local=now, local_ns="mqtt-agent")
expect("dev" in gtext and "bus_query" in gtext and "agentc group history" not in gtext,
       f"非默认房间省略提示应带 room 与 bus_query：{gtext!r}")
expect("(群聊:dev)" in gtext, "非默认房间应标 (群聊:<room>)")

print("__B26_IM_RESULT__=" + json.dumps(
    {"ok": not failures, "failures": failures}, ensure_ascii=False))
sys.exit(0 if not failures else 1)
'''




def _b26_read_owner(data_dir: Path) -> int | None:
    """读 receiver.owner（可读副本；Windows 下 receiver.pid 被锁时读不到）。"""
    try:
        head = (data_dir / "receiver.owner").read_text(encoding="utf-8").strip()
    except OSError:
        return None
    return int(head) if head.isdigit() else None




def _b26_wait_owner(data_dir: Path, pid: int, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if _b26_read_owner(data_dir) == pid:
            return True
        time.sleep(0.1)
    return False




def _b26_stop(p: subprocess.Popen) -> None:
    if p is None:
        return
    if p.poll() is None:
        p.terminate()
    try:
        p.wait(timeout=8)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait(timeout=5)




# ---------------------------------------------------------------- 批26 T2（群聊防风暴）

_B26_WIRE_OBSERVER_SRC = r'''import sys, time
import paho.mqtt.client as mqtt

host, port, ns, out, seconds = (sys.argv[1], int(sys.argv[2]), sys.argv[3],
                                sys.argv[4], float(sys.argv[5]))
seen = []
client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                     client_id="b26-wire-observer")
client.on_message = lambda c, u, m: seen.append(m.topic)
client.connect(host, port, 10)
client.subscribe(f"v2/local/{ns}/tasks/+/results", qos=1)
client.subscribe(f"v2/local/{ns}/tasks/+/result", qos=1)
client.loop_start()
time.sleep(seconds)
client.loop_stop()
client.disconnect()
open(out, "w", encoding="utf-8").write("\n".join(seen))
'''




def _b26_db_path(env: Env, aid: str) -> Path:
    return env.data_root / SCRATCH_NS / aid / "inbox.db"




def _b26_sql_one(env: Env, aid: str, sql: str, args=()):
    import sqlite3
    path = _b26_db_path(env, aid)
    if not path.exists():
        return None
    con = sqlite3.connect(str(path))
    try:
        try:
            row = con.execute(sql, args).fetchone()
        except sqlite3.OperationalError:
            return None
        return row[0] if row else None
    finally:
        con.close()




def _b26_group_count(env: Env, aid: str, room: str = "default") -> int:
    v = _b26_sql_one(env, aid, "SELECT COUNT(*) FROM group_messages WHERE room=?",
                     (room,))
    return int(v or 0)




def _b26_cursor(env: Env, aid: str, room: str = "default") -> int:
    v = _b26_sql_one(env, aid, "SELECT last_delivered_seq FROM group_cursors"
                               " WHERE room=?", (room,))
    return int(v or 0)




def _b26_max_seq(env: Env, aid: str, room: str = "default") -> int:
    v = _b26_sql_one(env, aid, "SELECT MAX(seq) FROM group_messages"
                               " WHERE room=?", (room,))
    return int(v or 0)




def _b26_private_count(env: Env, aid: str) -> int:
    v = _b26_sql_one(env, aid, "SELECT COUNT(*) FROM messages")
    return int(v or 0)




def _b26_pending_count(env: Env, aid: str) -> int:
    v = _b26_sql_one(env, aid, "SELECT COUNT(*) FROM pending_outbox")
    return int(v or 0)




def _b26_wait(pred, timeout: float = 10.0, interval: float = 0.1) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(interval)
    return False




def _b26_group_publish_many(env: Env, sender: str, items: list[tuple],
                            from_ns: str | None = None) -> list[str]:
    """同一连接按序发布群聊信封（items: (body, mentions, mention_all, room)）。

    ⚠️ 必须同一 TCP 连接：跨连接 QoS0 无全序，触发器可能先于静默条目到达，
       游标语义断言会不稳定。
    `from_ns` 缺省 = 本 scratch ns；批29 T3 用它在同 topic 上伪造「跨 ns 同 id」
    信封（默认值不变，旧腿零改动）。
    """
    m = SeedMqtt("127.0.0.1", env.port, f"b26-gpub-{uuid.uuid4().hex[:6]}")
    ids: list[str] = []
    try:
        for body, mentions, mention_all, room in items:
            mid = uuid.uuid4().hex
            payload = {
                "id": mid, "ts": "", "from": sender,
                "from_ns": SCRATCH_NS if from_ns is None else from_ns,
                "chat": "group", "room": room or "default", "body": body,
                "mentions": list(mentions or []),
                "mention_all": bool(mention_all),
            }
            m.publish(f"v2/local/{SCRATCH_NS}/groups/{room or 'default'}/messages",
                      json.dumps(payload, ensure_ascii=False).encode("utf-8"))
            ids.append(mid)
    finally:
        m.close()
    return ids




def _b26_start_agentd(env: Env, cfg: Path, tag: str, mode: str = "direct"):
    """起 B 常驻，并以新进程自己的「已上线」行作为订阅就绪门（防旧 retained 骗过）。

    批40 R-1：就绪门改走 `core.wait_agentd_started`（只等「已上线」行）——
    去掉与之重复的 `wait_online` CLI 轮询（每起一次省 ~1.5s）。
    """
    env.subenv["B25_HOOK_MODE"] = mode
    out = env.tmp / f"b26-rx-{tag}.log"
    out.unlink(missing_ok=True)
    p = spawn_receiver(env, cfg, timeout="60", persistent=True,
                       out_path=out)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            if "pull 已挂起" in out.read_text(encoding="utf-8", errors="replace"):
                return p
        except OSError:
            pass
        time.sleep(0.1)
    raise CaseError(
        f"b26 收信器未就绪（{out}）："
        f"{out.read_text(encoding='utf-8', errors='replace')[-600:]}")




def _b26_wait_private(env: Env, aid: str, body: str, timeout: float):
    """返回 (read, delivered_at) 或 None。"""
    import sqlite3
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        path = _b26_db_path(env, aid)
        if path.exists():
            con = sqlite3.connect(str(path))
            try:
                try:
                    row = con.execute(
                        "SELECT read, delivered_at FROM messages WHERE body=?",
                        (body,)).fetchone()
                except sqlite3.OperationalError:
                    row = None
            finally:
                con.close()
            if row is not None:
                return row
        time.sleep(0.1)
    return None
