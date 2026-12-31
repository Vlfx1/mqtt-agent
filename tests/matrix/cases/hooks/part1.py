"""hooks 领域 case 第 1 块（按 CASES 原序切分）。"""
from __future__ import annotations

import json
import shutil
import subprocess
from matrix.core import expect
from matrix.paths import APP_DIR, HERE


# ---------------------------------------------------------------- 批25 T3（R-4）

def case_b25_hook_zcode(env: Env) -> None:
    """批25 T3 R-4：ZCode Extension Host 云端插件单测（V-4-1/V-4-2 保留腿）。

    Node 插件单测（`node --test`，mock ExtensionContext）——127.0.0.1:0、
    256-bit token、401、403(Origin)、413、400、四端点契约、
    not-granted/forbidden 透传、deactivate 同 PID 清理。
    真机 ZCode 4.1.2 dogfood（V-4-3）不在矩阵面，归交付票人工窗。
    """
    plugin_dir = APP_DIR / "hooks" / "zcode" / "plugin"
    test_file = plugin_dir / "test" / "plugin.test.mjs"
    expect(test_file.is_file(), f"缺 ZCode 插件单测文件：{test_file}")
    node = shutil.which("node")
    expect(node, "未找到 node（ZCode 插件单测需 Node >= 22）")
    node_run = subprocess.run(
        [node, "--test", str(test_file)],
        cwd=str(plugin_dir), capture_output=True, text=True, encoding="utf-8",
        errors="replace", timeout=180, env=env.subenv,
    )
    expect(node_run.returncode == 0,
           f"Node 插件单测失败（exit={node_run.returncode}）；"
           f"stdout尾={node_run.stdout[-700:]!r} stderr尾={node_run.stderr[-700:]!r}")
    expect("fail 0" in (node_run.stdout or "") or "fail 0" in (node_run.stderr or ""),
           f"Node 单测未报 0 失败：{node_run.stdout[-400:]!r}")
    print("      · b25-hook-zcode：Node 插件单测全绿（含批26 summary→messages "
          "降级三腿）")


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


def case_b26_im_render_and_force_lock(env: Env) -> None:
    """批26 T2：极简 IM 4 项（V-2-4，wake_render 纯函数黑盒）。

    render_im_items / render_group_wake_block 子进程检查：私聊无装饰、
    广播带多目标与跨 ns @ns、群聊房间标注、多封分隔、省略提示与正文截断。
    """
    script = env.tmp / "b26_im_check.py"
    script.write_text(_B26_IM_CHECK_SRC, encoding="utf-8")
    r = subprocess.run(
        [env.python, str(script), str(APP_DIR)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=60, cwd=str(HERE), env=env.subenv,
    )
    result = None
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B26_IM_RESULT__="):
            result = json.loads(line.split("=", 1)[1])
            break
    expect(result is not None,
           f"IM 渲染检查未输出结果（exit={r.returncode}）；"
           f"stdout尾={r.stdout[-500:]!r} stderr尾={r.stderr[-500:]!r}")
    expect(r.returncode == 0 and result.get("ok") is True,
           f"IM 4 项检查失败：{result.get('failures')}")
    print("      · b26-im-render-and-force-lock：IM 4 项纯函数（wake_render）全绿")
