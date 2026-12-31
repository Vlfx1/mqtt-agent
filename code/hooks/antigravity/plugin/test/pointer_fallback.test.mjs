// 批 66 T1：AGY 超长私信/群聊/多条/缺 msg_id 安全指针回归（拆分自 antigravity_plugin.test.mjs 控 800L）。
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import * as A from "../lib/agentapi.mjs";

test("agentapi: oversized single/group/multi/bare pointers stay safe and bounded", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "agy-ptr-"));
  try {
    const big = `${'引号"与\\\\反斜杠 😀 '.repeat(2200)}`;
    const msgId = "a".repeat(32);
    const single = A.prepareSendArgv([process.execPath, "agentapi"], "conv-1", big, dir,
      undefined, { msgId, kind: "message", ns: "mqtt-agent", seat: "s1" });
    assert.equal(single.pointer, true);
    assert.ok(single.argv[single.argv.length - 1].includes(
      `bus_query(agent="mqtt-agent/s1", scope="messages", msg_id="${msgId}")`));

    const group = A.prepareSendArgv([process.execPath, "agentapi"], "conv-1", big, dir,
      undefined, { msgId, kind: "group_message", room: "ops", ns: "mqtt-agent", seat: "s1" });
    assert.equal(group.pointer, true);
    assert.ok(group.argv[group.argv.length - 1].includes(
      `bus_query(agent="mqtt-agent/s1", scope="group", room="ops", msg_id="${msgId}")`));

    const msgId2 = "b".repeat(32);
    const multi = A.prepareSendArgv([process.execPath, "agentapi"], "conv-1", big, dir,
      undefined, {
        items: [
          { msgId, kind: "message", ns: "ns1", seat: "s1" },
          { msgId: msgId2, kind: "group_message", room: "ops", ns: "ns1", seat: "s1" },
        ],
      });
    assert.equal(multi.pointer, true);
    const multiText = multi.argv[multi.argv.length - 1];
    assert.ok(multiText.includes(
      `bus_query(agent="ns1/s1", scope="messages", msg_id="${msgId}")`));
    assert.ok(multiText.includes(
      `bus_query(agent="ns1/s1", scope="group", room="ops", msg_id="${msgId2}")`));

    const explicit = A.prepareSendArgv([process.execPath, "agentapi"], "conv-1", big, dir,
      undefined, { msgId, kind: "message", agent: "ns2/s2" });
    assert.equal(explicit.pointer, true);
    assert.ok(explicit.argv[explicit.argv.length - 1].includes(
      `bus_query(agent="ns2/s2", scope="messages", msg_id="${msgId}")`));

    // 缺 msg_id / 席位上下文时同样不得硬 spawn 超长命令行
    const bare = A.prepareSendArgv([process.execPath, "agentapi"], "conv-1", big, dir);
    assert.equal(bare.pointer, true);
    assert.ok(A.lineUnits(bare.argv) <= A.SAFE_LINE_UNITS);
    assert.ok(bare.argv[bare.argv.length - 1].includes("bus_query"));
    assert.equal(fs.existsSync(path.join(dir, "wake-oversize")), false, "绝不写 wake-oversize");
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
