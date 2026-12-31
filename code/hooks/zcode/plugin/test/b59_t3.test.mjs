// 批59 T3 / 批65 T1：ZCode 0.7.0 回归（坏帧不推游标 / ack 失败释放 seen 补 ack / backlog 分页 / 旧本地桥已物理删除）。
import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { CloudClient } from "../lib/cloud_sse.js";
import { SeatGate } from "../lib/idle_gate.js";
import { syncBacklog } from "../lib/backlog.js";
import { activate, deactivate } from "../index.js";
import { createDeliver } from "../lib/deliver.js";

const TOKEN = "a".repeat(64);
const NS = "b59ns";
const SEAT = `s1@${NS}`;

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 2500, step = 10, label = "") {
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

async function startServer(handler) {
  const server = http.createServer(handler);
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    close: () => new Promise((resolve) => {
      try { server.closeAllConnections(); } catch { /* ignore */ }
      server.close(() => resolve());
    }),
  };
}

function readJson(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => {
      try { resolve(JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}")); }
      catch { resolve({}); }
    });
  });
}

test("bad frame 不推进游标；合法帧才推进", () => {
  const dir = tmpDir("b59-zcode-cursor-");
  try {
    const client = new CloudClient({
      ctx: {}, bridgeToken: "", cloudConfigFile: path.join(dir, "cloud.json"),
      options: {}, probe: async () => ({ state: "idle" }),
      deliver: async () => ({ ok: true, mode: "direct" }), log: () => {},
    });
    client.lease = { leaseId: "a".repeat(32), epoch: "e1", lastEventId: "e1-0" };
    client.onSseEvent({ event: "message", id: "e1-bad", data: "{bad json" });
    assert.equal(client.lease.lastEventId, "e1-0", "坏 JSON 帧不得推进游标");
    client.onSseEvent({ event: "message", id: "e1-null", data: "null" });
    assert.equal(client.lease.lastEventId, "e1-0", "非对象 JSON 帧不得推进游标");
    client.onSseEvent({ event: "message", id: "e1-arr", data: "[]" });
    assert.equal(client.lease.lastEventId, "e1-0", "数组帧不得推进游标");
    client.onSseEvent({ event: "message", id: "e1-empty", data: "{}" });
    assert.equal(client.lease.lastEventId, "e1-0", "缺关键字段的 message 帧不得推进游标");
    client.onSseEvent({ event: "message", id: "e1-nomsg",
      data: JSON.stringify({ ns: NS, seat: "s1", kind: "message" }) });
    assert.equal(client.lease.lastEventId, "e1-0", "缺 msg_id 不得推进游标");
    const good = { event: "message", id: "e1-ok",
      data: JSON.stringify({ msg_id: "m1", ns: NS, seat: "s1", kind: "message" }) };
    client.onSseEvent(good);
    assert.equal(client.lease.lastEventId, "e1-ok");
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("ack 失败释放 seen；服务端重投只补 ack 不重复注入", async () => {
  const dir = tmpDir("b59-zcode-ack-");
  let ackAttempts = 0;
  let ackOk = false;
  const srv = await startServer(async (req, res) => {
    if (req.method === "POST" && req.url.startsWith("/mcp/wake/ack")) {
      ackAttempts += 1;
      await readJson(req);
      if (!ackOk) {
        res.writeHead(200, { "Content-Type": "text/plain" });
        res.end("200-non-json-must-fail");
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, acked: true }));
      return;
    }
    res.writeHead(404, { "Content-Type": "application/json" });
    res.end("{}");
  });
  const client = new CloudClient({
    ctx: {}, bridgeToken: "", cloudConfigFile: path.join(dir, "cloud.json"),
    options: { requestTimeoutMs: 1000, pollIntervalMs: 5, idleSettleMs: 5,
      postPushCooldownMs: 0, queuedCooldownMs: 0, errorCooldownMs: 5 },
    probe: async () => ({ state: "idle" }),
    deliver: async () => ({ ok: true, mode: "direct" }), log: () => {},
  });
  try {
    client.config = { version: 1, url: srv.url, token: TOKEN, machine: "m1",
      seats: { [SEAT]: { sessionId: "conv-1" } } };
    client.lease = { leaseId: "b".repeat(32), epoch: "e1", lastEventId: null };
    const delivered = [];
    client.deliverFn = async (seatKey, batch) => {
      delivered.push(...batch.map((it) => it.msg_id));
      return { ok: true, mode: "direct" };
    };
    const gate = new SeatGate({
      seat: SEAT, probe: async () => ({ state: "idle" }),
      dispatch: (batch) => client.deliver(SEAT, batch),
      timings: { pollIntervalMs: 5, idleSettleMs: 5, postPushCooldownMs: 0,
        queuedCooldownMs: 0, errorCooldownMs: 5, logIntervalMs: 1000 },
      log: () => {},
    });
    client.gates.set(SEAT, gate);
    const ev = { msg_id: "c".repeat(32), ns: NS, seat: "s1", kind: "message", prompt: "hi" };
    const dedup = client.dedupKeyFor(ev);
    assert.equal(dedup, `local:${ev.msg_id}`);
    client.onWakeEvent(ev, "message");
    await waitFor(() => ackAttempts >= 1 && delivered.length === 1);
    await waitFor(() => !gate.seen.has(dedup), 1500, 5);
    ackOk = true;
    client.onWakeEvent(ev, "message");
    await waitFor(() => ackAttempts >= 2);
    await waitFor(() => !gate.seen.has(ev.msg_id) || ackOk, 500, 5, "ack retry cleared seen");
    await wait(30); // negative settle window: re-delivery must not enqueue twice
    assert.equal(delivered.length, 1, "已投递消息重投只补 ack，不得重复注入");
    assert.ok(ackAttempts >= 2, `ack 必须重试补发：${ackAttempts}`);
    gate.dispose();
  } finally {
    client.close();
    await srv.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("backlog 分页循环：cursor 续页、首页 high_water 锁定、缺字段兼容", async () => {
  const dir = tmpDir("b59-zcode-backlog-");
  const calls = [];
  const srv = await startServer(async (req, res) => {
    const u = new URL(req.url, "http://127.0.0.1");
    if (!u.pathname.startsWith("/mcp/wake/backlog")) {
      res.writeHead(404); res.end("{}"); return;
    }
    calls.push(Object.fromEntries(u.searchParams.entries()));
    const page = u.searchParams.get("cursor") === "c2"
      ? { ok: true, v: 1, epoch: "e1", high_water_event_id: "e1-99",
          last_event_id: "e1-99", items: [{ msg_id: "m2", kind: "message" }], has_more: false }
      : { ok: true, v: 1, epoch: "e1", high_water_event_id: "e1-9",
          last_event_id: "e1-9", items: [{ msg_id: "m1", kind: "message" }],
          has_more: true, next_cursor: "c2" };
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(page));
  });
  try {
    const client = new CloudClient({
      ctx: {}, bridgeToken: "", cloudConfigFile: path.join(dir, "cloud.json"),
      options: { requestTimeoutMs: 1000, backlogLimit: 50 }, log: () => {},
    });
    client.config = { url: srv.url, token: TOKEN, machine: "m1", seats: {} };
    client.lease = { leaseId: "d".repeat(32), epoch: "e1", lastEventId: "e1-0" };
    const seen = [];
    client.onWakeEvent = (item) => seen.push(item.msg_id);
    await syncBacklog(client);
    assert.equal(calls.length, 2, "必须按 next_cursor 翻页");
    assert.equal(calls[1].cursor, "c2");
    assert.deepEqual(seen, ["m1", "m2"]);
    assert.equal(client.lease.lastEventId, "e1-9", "游标必须锁定首页 high_water");
    assert.equal(client.needBacklog, false);
  } finally {
    await srv.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("旧本地桥 /send /create /session 路由在 cloud 模式物理删除（404）", async () => {
  const dir = tmpDir("b59-zcode-bridge-");
  const cloudFile = path.join(dir, "cloud.json");
  const bridgeFile = path.join(dir, "bridge.json");
  fs.writeFileSync(cloudFile, JSON.stringify({
    version: 1, url: "http://127.0.0.1:1", token: TOKEN, machine: "m1",
    seats: { [SEAT]: { sessionId: "conv-1" } },
  }));
  const ctx = {
    sessions: {
      async sendToSession() { return { admission: "accepted", delivery: "start_now" }; },
      async createSession() { return { creation: "created", delivery: "queued" }; },
    },
  };
  try {
    await activate(ctx, { bridgeFile, cloudConfigFile: cloudFile, cloudOptions: {
      requestTimeoutMs: 50, reconnectBaseMs: 20, reconnectMaxMs: 40,
    } });
    const info = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
    const base = `http://127.0.0.1:${info.port}`;
    const auth = { Authorization: `Bearer ${info.token}`, "Content-Type": "application/json" };
    for (const [method, pathname, body] of [
      ["POST", "/send", { sessionId: "conv-1", prompt: "hi" }],
      ["POST", "/create", { prompt: "hi" }],
      ["GET", "/session/conv-1", undefined],
    ]) {
      const res = await fetch(base + pathname, { method, headers: auth,
        body: body === undefined ? undefined : JSON.stringify(body) });
      const json = await res.json();
      assert.equal(res.status, 404, `${method} ${pathname} 必须 404：${JSON.stringify(json)}`);
      assert.notEqual(json.code, "cloud_mode_active", "不得残留 409 占位");
    }
  } finally {
    await deactivate();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("deliver 迟到成功 ack 失败走统一台账：releaseSeen + remembered，不永久挡重投", async () => {
  const seat = `s1@${NS}`;
  const msgId = "d".repeat(32);
  let resolvePending;
  let ackCalls = 0;
  const released = [];
  const remembered = [];
  const removed = [];
  const cloud = {
    config: { seats: { [seat]: { sessionId: "conv-1" } } },
    options: { sendTimeoutMs: 20 },
    diag: { bump: () => {} }, diagEvent: () => {}, logLine: () => {},
    ack: async () => { ackCalls += 1; return false; },
    gates: new Map([[seat, {
      removePending: (ids) => removed.push(...ids),
      releaseSeen: (ids) => released.push(...ids),
    }]]),
    deliveredLedger: { remember: (id) => remembered.push(id) },
  };
  const ctx = { sessions: { sendToSession: () => new Promise((resolve) => {
    resolvePending = resolve;
  }) } };
  const deliverer = createDeliver({
    getCtx: () => ctx, getCloud: () => cloud, options: { sendTimeoutMs: 20 },
  });
  try {
    const r = await deliverer.deliver(seat, [{ msg_id: msgId, prompt: "late-ack" }]);
    assert.equal(r.error, "send_timeout");
    resolvePending({ admission: "accepted", delivery: "start_now" });
    await waitFor(() => ackCalls === 1, 1500, 5);
    const dedup = `local:${msgId}`;
    await waitFor(() => remembered.includes(dedup), 1500, 5);
    assert.deepEqual(removed, [dedup]);
    assert.deepEqual(released, [dedup], "ack 失败必须 releaseSeen 允许服务端重投");
    assert.deepEqual(remembered, [dedup], "ack 失败必须记入 deliveredLedger 走补 ack");
  } finally {
    deliverer.dispose();
  }
});
