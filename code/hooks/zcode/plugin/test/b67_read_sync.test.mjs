// 批67 T2：ZCode read_sync 墓碑/竞态/300s 护栏与 wake_core 控制帧回归。
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { CloudClient } from "../lib/cloud_sse.js";
import { SeatGate } from "../lib/idle_gate.js";
import { sseFrame } from "../lib/wake_core.mjs";
import { createDeliver } from "../lib/deliver.js";

const NS = "b67ns";
const MID = "0123456789abcdef0123456789abcdef";
const TOKEN = "a".repeat(64);
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 2000, step = 5, label = "") {
  const started = performance.now();
  let lastError = null;
  for (;;) {
    try {
      const v = await fn();
      if (v) return v;
      lastError = null;
    } catch (error) {
      lastError = error;
    }
    const elapsed = performance.now() - started;
    if (elapsed >= timeoutMs) {
      const who = label || String(fn).replace(/\s+/g, " ").slice(0, 140);
      throw new Error(`waitFor timeout after ${elapsed.toFixed(0)}ms (limit ${timeoutMs}ms): ${who}`
        + (lastError ? `; last error: ${lastError.message}` : ""));
    }
    await wait(step);
  }
}
function tmpDir(prefix) {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

test("b67 wake_core sseFrame: read_sync 合法不投递/不推进，畸形安全忽略", () => {
  const ok = sseFrame({ event: "read_sync", frame_id: "e1-9",
    data: { ns: NS, seat: "s1", items: [{ msg_id: MID, origin_instance: "inst-a" }] } });
  assert.equal(ok.valid, true);
  assert.equal(ok.deliver, false);
  assert.equal(ok.advance, false);
  assert.equal(ok.code, null);
  assert.equal(ok.blocking, false);
  assert.deepEqual(ok.readSync, { ns: NS, seat: "s1",
    items: [{ msg_id: MID, origin_instance: "inst-a" }] });
  for (const data of [null, { ns: NS, seat: "s1" }, { ns: "", seat: "s1", items: [] },
    { ns: NS, seat: "s1", items: "bad" }]) {
    const bad = sseFrame({ event: "read_sync", data });
    assert.equal(bad.valid, false);
    assert.equal(bad.deliver, false);
    assert.equal(bad.advance, false);
    assert.equal(bad.code, "invalid_read_sync");
    assert.equal(bad.blocking, false);
  }
});

test("b67 ZCode SeatGate: 早到/移除/失败回灌/ack 失败 releaseSeen 与 TTL 上限", async () => {
  const gate = new SeatGate({
    seat: "s1", waitIdle: true,
    probe: async () => ({ state: "busy" }),
    dispatch: async () => ({ ok: true, mode: "direct" }),
    timings: { pollIntervalMs: 5, idleSettleMs: 5, waitIdleTimeoutMs: 100000,
      errorCooldownMs: 5, readTombstoneCap: 2, readTombstoneTtlMs: 30 },
  });
  const ev = { origin_instance: "inst-a", msg_id: MID, ns: NS, seat: "s1", prompt: "x" };
  const key = gate.dedupKeyFor(ev);
  gate.markReadKeys([key]);
  assert.equal(gate.pending.length, 0);
  assert.equal(gate.enqueue(ev), false, "早到 read_sync 后同帧不得入队");
  assert.equal(gate.seen.has(key), true);
  assert.equal(gate.isReadTombstoned(key), true);
  gate.releaseSeen(new Set([key]));
  assert.equal(gate.seen.has(key), true, "readTombstone 键不得被 releaseSeen 删除");
  const other = "inst-b:2".concat(MID.slice(1));
  gate.seen.set(other, 1);
  gate.releaseSeen(new Set([other]));
  assert.equal(gate.seen.has(other), false, "未读键仍保留原有释放语义");
  gate.markReadKeys(["k1", "k2", "k3"]);
  assert.equal(gate.readTombstones.size, 2, "readTombstones 有界 LRU cap");
  await waitFor(() => !gate.isReadTombstoned("k3"), 1000, 5, "readTombstone TTL expiry");
  assert.equal(gate.isReadTombstoned("k3"), false, "TTL 到期清理");
  gate.dispose();

  let finish;
  const inflight = new SeatGate({
    seat: "s2", waitIdle: false,
    probe: async () => ({ state: "idle" }),
    dispatch: () => new Promise((resolve) => { finish = resolve; }),
    timings: { pollIntervalMs: 5, idleSettleMs: 5, postPushCooldownMs: 0,
      errorCooldownMs: 100000 },
  });
  const ev2 = { origin_instance: "inst-c", msg_id: MID, ns: NS, seat: "s2", prompt: "y" };
  const key2 = inflight.dedupKeyFor(ev2);
  inflight.enqueue(ev2);
  await waitFor(() => Boolean(finish));
  inflight.markReadKeys([key2]);
  assert.equal(inflight.inflight, true, "read_sync 不取消在途批次");
  finish({ ok: false, error: "timeout" });
  await waitFor(() => inflight.inflight === false);
  assert.equal(inflight.pending.length, 0, "inflight 失败回灌必须过滤已读墓碑");
  inflight.dispose();

  const defaultGate = new SeatGate({
    seat: "s3", probe: async () => ({ state: "idle" }),
    dispatch: async () => ({ ok: true, mode: "direct" }),
  });
  assert.equal(defaultGate.waitIdleTimeoutMs, 300000, "ZCode 300s busy 退避护栏必须保留");
  defaultGate.dispose();
});

test("b67 ZCode CloudClient: read_sync 按 (ns, seat) 精确摘除，畸形零影响，cursor 不推进", async () => {
  const dir = tmpDir("b67-zcode-rs-");
  const client = new CloudClient({
    ctx: {}, bridgeToken: "", cloudConfigFile: path.join(dir, "cloud.json"),
    options: { pollIntervalMs: 5, idleSettleMs: 5, postPushCooldownMs: 0,
      queuedCooldownMs: 0, errorCooldownMs: 5 },
    probe: async () => ({ state: "busy" }),
    deliver: async () => ({ ok: true, mode: "direct" }), log: () => {},
  });
  try {
    client.useConfig({
      version: 1, config_schema_version: 2, url: "http://127.0.0.1:1",
      token: TOKEN, machine: "m1", self_instance_id: "host-zcode",
      seats: {
        [`s1@${NS}`]: { sessionId: "c1", waitIdle: true, waitIdleTimeoutS: 300 },
        [`s2@${NS}`]: { sessionId: "c2", waitIdle: true, waitIdleTimeoutS: 300 },
      },
    });
    client.lease = { leaseId: "a".repeat(32), epoch: "e1", lastEventId: "e1-0" };
    const g1 = client.gates.get(`s1@${NS}`);
    const g2 = client.gates.get(`s2@${NS}`);
    const base = { ns: NS, kind: "message", origin_instance: "inst-a", msg_id: MID, prompt: "x" };
    client.onWakeEvent({ ...base, seat: "s1" }, "message");
    client.onWakeEvent({ ...base, seat: "s2" }, "message");
    assert.equal(g1.pending.length, 1);
    assert.equal(g2.pending.length, 1);
    client.onSseEvent({ event: "read_sync", id: "e1-bad",
      data: JSON.stringify({ ns: NS, seat: "s1",
        items: [{ msg_id: MID, origin_instance: "inst-a" }] }) });
    assert.equal(g1.pending.length, 0, "目标席已读项必须摘除");
    assert.equal(g2.pending.length, 1, "同租约其他席不得误删");
    assert.equal(client.lease.lastEventId, "e1-0", "read_sync 绝不推进 cursor");
    const MID2 = "fedcba9876543210fedcba9876543210";
    const earlyKey = `inst-a:${MID2}`;
    // 早到下一帧：先由 read_sync 预置墓碑，再让 message 帧到达
    client.onSseEvent({ event: "read_sync",
      data: JSON.stringify({ ns: NS, seat: "s1",
        items: [{ msg_id: MID2, origin_instance: "inst-a" }] }) });
    client.onWakeEvent({ ...base, msg_id: MID2, seat: "s1" }, "message");
    assert.equal(g1.pending.length, 0, "早到 read_sync 抑制后续 message 入队");
    assert.equal(g1.isReadTombstoned(earlyKey), true);
    client.onSseEvent({ event: "read_sync",
      data: JSON.stringify({ ns: NS, seat: "s2", items: "bad" }) });
    assert.equal(g2.pending.length, 1, "畸形 read_sync 安全忽略");
  } finally {
    client.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b67 ZCode deliver lateAcked/uncertain: ack 失败不绕过 readTombstones", async () => {
  const seat = `s1@${NS}`;
  const gate = new SeatGate({
    seat, waitIdle: true, probe: async () => ({ state: "busy" }),
    dispatch: async () => ({ ok: true, mode: "direct" }), timings: { pollIntervalMs: 5 },
  });
  let resolvePending;
  let ackCalls = 0;
  const cloud = {
    config: { seats: { [seat]: { sessionId: "c1" } } },
    options: { sendTimeoutMs: 20 },
    diag: { bump: () => {} }, diagEvent: () => {}, logLine: () => {},
    ack: async () => { ackCalls += 1; return false; },
    gates: new Map([[seat, gate]]),
    dedupKeyFor: (item) => gate.dedupKeyFor(item),
    deliveredLedger: { remember: () => {} },
  };
  const ctx = { sessions: { sendToSession: () => new Promise((r) => { resolvePending = r; }) } };
  const deliverer = createDeliver({
    getCtx: () => ctx, getCloud: () => cloud, options: { sendTimeoutMs: 20 },
  });
  const item = { msg_id: MID, origin_instance: "inst-a", prompt: "late" };
  const key = gate.dedupKeyFor(item);
  try {
    const pending = deliverer.deliver(seat, [item]);
    gate.seen.set(key, 1);
    gate.pending.push({ ...item, _dedup_key: key });
    gate.markReadKeys([key]);
    assert.equal(gate.pending.length, 0, "read_sync 先移除 pending");
    const r = await pending;
    assert.equal(r.error, "send_timeout");
    resolvePending({ admission: "accepted", delivery: "start_now" });
    await waitFor(() => ackCalls === 1);
    await waitFor(() => deliverer.uncertain.size === 0, 1000, 5, "late ack settled");
    assert.equal(gate.pending.length, 0, "迟到成功路径不得回灌已读项");
    assert.equal(gate.seen.has(key), true, "ack 失败不得删除已读墓碑键的 seen");
  } finally {
    deliverer.dispose();
    gate.dispose();
  }
});
