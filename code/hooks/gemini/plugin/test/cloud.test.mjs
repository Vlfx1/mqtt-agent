// b57 T1：cloud.mjs 单测（冷启动补拉/主链去重/409/404/续租保留/补拉退避/热重载/offline）。
import { test } from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { CloudClient } from "../lib/cloud.mjs";

const TOKEN = "0123456789abcdef".repeat(4);
const BASE = "https://bus.example/mqtt-agent";
const SEAT = "gemini-app@mqtt-agent";
const LEASE_OK = {
  status: 200,
  body: {
    ok: true, v: 1, lease_id: "echo-ignored", holder: "cloud-01234567",
    ttl_s: 60, heartbeat_s: 30, epoch: "ep1", last_event_id: "", seats: [],
  },
};

function config(overrides = {}) {
  return {
    url: BASE, token: TOKEN, machine: "gemini-desktop", seat: SEAT,
    seatId: "gemini-app", namespace: "mqtt-agent",
    chatTitle: "", fallbackToCurrentChat: false, strictBackground: false,
    waitIdle: true, waitIdleTimeoutS: 180, ...overrides,
  };
}

function event(msgId, overrides = {}) {
  return {
    v: 1, event_id: `ep1-${msgId}`, kind: "message", ns: "mqtt-agent",
    seat: "gemini-app", msg_id: msgId, from: "agy-referee", from_ns: "mqtt-agent",
    to: "gemini-app", ts: "2026-12-25T00:00:00+08:00", wake: true, track: true,
    body: "hello", prompt: "请处理：收到", extra: {}, ...overrides,
  };
}

function fakeStream() {
  const res = new EventEmitter();
  res.destroyed = false;
  res.destroy = () => {
    if (res.destroyed) return;
    res.destroyed = true;
    res.emit("close");
  };
  res.resume = () => {};
  return res;
}

class FakeTransport {
  constructor() {
    this.calls = [];
    this.leaseQueue = [LEASE_OK];
    this.backlogQueue = [];
    this.backlogDefault = { status: 200, body: { ok: true, v: 1, items: [] } };
    this.routes = new Map();
    this.streams = [];
  }

  async requestJson(url, opts = {}) {
    const pathname = new URL(url).pathname;
    this.calls.push({ pathname, opts });
    if (pathname.endsWith("/mcp/wake/lease")) {
      const next = this.leaseQueue.length > 1
        ? this.leaseQueue.shift() : this.leaseQueue[0];
      return typeof next === "function" ? next(opts) : next;
    }
    if (pathname.endsWith("/mcp/wake/backlog")) {
      const next = this.backlogQueue.length
        ? this.backlogQueue.shift() : this.backlogDefault;
      return typeof next === "function" ? next(opts) : next;
    }
    for (const [suffix, fn] of this.routes) {
      if (pathname.endsWith(suffix)) {
        return typeof fn === "function" ? fn(opts) : fn;
      }
    }
    return { status: 200, body: { ok: true } };
  }

  openSse(url, opts = {}) {
    const res = fakeStream();
    if (opts.signal) {
      opts.signal.addEventListener("abort", () => res.destroy(), { once: true });
    }
    const handle = {
      status: 200, headers: {}, req: null, res, url, opts,
      emit: (text) => { if (!res.destroyed) res.emit("data", Buffer.from(text)); },
      end: () => { if (!res.destroyed) res.emit("end"); },
    };
    this.streams.push(handle);
    return Promise.resolve(handle);
  }

  _bySuffix(suffix) {
    return this.calls.filter((call) => call.pathname.endsWith(suffix));
  }

  leaseCalls() { return this._bySuffix("/mcp/wake/lease"); }
  ackCalls() { return this._bySuffix("/mcp/wake/ack"); }
  offlineCalls() { return this._bySuffix("/mcp/wake/offline"); }
  backlogCalls() { return this._bySuffix("/mcp/wake/backlog"); }
}

async function waitUntil(fn, message, timeoutMs = 4000) {
  const started = performance.now();
  let lastError = null;
  for (;;) {
    try {
      if (await fn()) return;
      lastError = null;
    } catch (error) {
      lastError = error;
    }
    const elapsed = performance.now() - started;
    if (elapsed >= timeoutMs) {
      throw new Error(`等待超时（${elapsed.toFixed(0)}ms/${timeoutMs}ms）：${message}`
        + (lastError ? `；last error: ${lastError.message}` : ""));
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

function makeClient({ transport = new FakeTransport(), deliverer = null, configOverrides = {}, options = {} } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b57-cloud-"));
  const client = new CloudClient({
    config: config(configOverrides), dataDir: dir, transport, deliverer,
    options: {
      leaseBackoffBaseMs: 5, streamBackoffBaseMs: 5,
      ackBackoffMs: 5, deliverBackoffMs: 5, backlogGapMs: 1, ...options,
    },
  });
  return { client, transport, dir };
}

function cleanup(dir) {
  fs.rmSync(dir, { recursive: true, force: true });
}

async function shutdown(client, run) {
  await client.stop();
  if (run) await run.catch(() => {});
}

// ---------------------------------------------------------------- 冷启动补拉

test("冷启动即使 resync_required=false 也先补投 backlog 并对齐游标", async () => {
  const transport = new FakeTransport();
  transport.leaseQueue = [{
    status: 200, body: { ...LEASE_OK.body, last_event_id: "ep1-5" },
  }];
  transport.backlogQueue.push({
    status: 200,
    body: { ok: true, v: 1, epoch: "ep1", last_event_id: "ep1-42",
      items: [event("msg-c001")] },
  });
  transport.routes.set("/mcp/wake/ack", { status: 200, body: { ok: true, acked: true } });
  const delivered = [];
  const deliverer = {
    async deliver(params) { delivered.push(params); return { ok: true }; },
  };
  const { client, dir } = makeClient({ transport, deliverer, options: { deliverRetries: 0 } });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected" && delivered.length === 1,
      "冷启动补投并建流");
    assert.equal(transport.backlogCalls().length, 1, "新租约后必须先拉一次 backlog");
    assert.ok(delivered[0].text.includes("msg-c001"));
    await waitUntil(() => transport.ackCalls().length === 1, "补投信 ack");
    assert.equal(transport.streams[0].opts.lastEventId, "ep1-42", "游标须对齐 last_event_id");
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});

// ---------------------------------------------------------------- 主链路

test("投递→ack direct→去重落盘；重放只补 ack 不重投；群消息仅顶层 room", async () => {
  const transport = new FakeTransport();
  const deliverCalls = [];
  const deliverer = {
    async deliver(params) {
      deliverCalls.push(params);
      return { ok: true, mode: "uia_silent" };
    },
  };
  const { client, dir } = makeClient({ transport, deliverer, options: { deliverRetries: 0 } });
  transport.routes.set("/mcp/wake/ack", { status: 200, body: { ok: true, acked: true } });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "SSE 连接建立");
    const record = JSON.parse(
      fs.readFileSync(path.join(dir, "gemini-wake-lease.json"), "utf8"));
    assert.match(record.lease_id, /^[0-9a-f]{32}$/);
    assert.equal(record.token_id, client.status().token_id);

    const stream = transport.streams[0];
    stream.emit(`event: message\ndata: ${JSON.stringify(event("msg-0001"))}\n\n`);
    await client.queue;

    assert.equal(deliverCalls.length, 1);
    assert.ok(deliverCalls[0].text.includes("msg_id=msg-0001"));
    assert.ok(deliverCalls[0].text.includes("BUS_MESSAGE"));
    assert.ok(deliverCalls[0].text.includes("bus_send"), "回信指引必须是 v2 bus_send");
    assert.ok(!deliverCalls[0].text.includes("bus_reply"), "不得残留 bus_reply");
    assert.ok(deliverCalls[0].text.includes('"agent":"mqtt-agent/gemini-app"'), "回信 agent 必须是 ns/seat");
    assert.ok(!deliverCalls[0].text.includes('"agent":"agy-referee"'));
    assert.equal(deliverCalls[0].chatTitle, "");
    assert.equal(deliverCalls[0].waitIdle, true);
    assert.equal(deliverCalls[0].waitIdleTimeoutMs, 180000);

    const acks = transport.ackCalls();
    assert.equal(acks.length, 1);
    assert.equal(acks[0].opts.body.delivery, "direct");
    assert.equal(acks[0].opts.body.msg_id, "msg-0001");
    assert.equal(acks[0].opts.body.seat, SEAT);
    assert.equal(acks[0].opts.token, TOKEN);

    stream.emit(`event: message\ndata: ${JSON.stringify(event("msg-0001"))}\n\n`);
    await client.queue;
    assert.equal(deliverCalls.length, 1, "重放同 msg_id 不得重复注入");
    assert.equal(transport.ackCalls().length, 2, "重放应只补 ack 结算");
    const dedup = JSON.parse(
      fs.readFileSync(path.join(dir, "gemini-wake-dedup.json"), "utf8"));
    assert.deepEqual(dedup.items.map((item) => item.id), [client._dedupId(event("msg-0001"), "msg-0001")]);

    stream.emit(`event: group_message\ndata: ${
      JSON.stringify(event("msg-g001", { kind: "group_message", room: "ops",
        extra: { room: "ignored" } }))}\n\n`);
    await client.queue;
    assert.equal(deliverCalls.length, 2);
    assert.ok(deliverCalls[1].text.includes('bus_send {"room":"ops"'),
      "群房间必须取服务端顶层 room");
    assert.ok(!deliverCalls[1].text.includes('"room":"ignored"'));
    assert.equal(transport.ackCalls().length, 2, "群消息不得 ack");

    const status = client.status();
    assert.equal(status.delivered, 2);
    assert.equal(status.connected, true);
    assert.equal(status.last_deliver_error, "");
    assert.match(status.token_id, /^[0-9a-f]{8}$/);
    assert.ok(!JSON.stringify(status).includes(TOKEN), "状态严禁泄露 64hex Token");
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});

test("deliverer 收到非 0 pid 与 exeRoot（T1↔T2 传递链）", async () => {
  const transport = new FakeTransport();
  const delivered = [];
  const deliverer = {
    async deliver(params) { delivered.push(params); return { ok: true }; },
  };
  const exeDir = path.resolve("Google", "Gemini");
  const exePath = path.join(exeDir, "Gemini.exe");
  const { client, dir } = makeClient({
    transport, deliverer, configOverrides: { geminiExe: exePath },
    options: { deliverRetries: 0 },
  });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "SSE 连接建立");
    client.setRuntime({ geminiPid: 4321 });
    assert.equal(client.config.geminiPid, 4321, "setRuntime 必须回填共享 config");
    transport.streams[0].emit(
      `event: message\ndata: ${JSON.stringify(event("msg-p001"))}\n\n`);
    await client.queue;
    assert.equal(delivered.length, 1);
    assert.equal(delivered[0].pid, 4321);
    assert.equal(delivered[0].exeRoot, exeDir);
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});

test("非法事件：信封拒绝且不投递不崩溃", async () => {
  const transport = new FakeTransport();
  const deliverCalls = [];
  const deliverer = {
    async deliver(params) { deliverCalls.push(params); return { ok: true }; },
  };
  const { client, dir } = makeClient({ transport, deliverer, options: { deliverRetries: 0 } });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "SSE 连接建立");
    transport.streams[0].emit('event: message\ndata: {"kind":"message","msg_id":"x"}\n\n');
    transport.streams[0].emit("event: message\ndata: {bad json\n\n");
    await client.queue;
    assert.equal(deliverCalls.length, 0);
    assert.ok(client.status().diag.recent_events.some((line) => line.event === "envelope_reject"));
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});

// ---------------------------------------------------------------- 租约异常

test("b67 Gemini read_sync 原始瞬态帧：零报错/零入队/零断连/零游标推进", async () => {
  const transport = new FakeTransport();
  const delivered = [];
  const deliverer = {
    async deliver(params) { delivered.push(params); return { ok: true }; },
  };
  const { client, dir } = makeClient({ transport, deliverer, options: { deliverRetries: 0 } });
  transport.routes.set("/mcp/wake/ack", { status: 200, body: { ok: true, acked: true } });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "SSE 连接建立");
    const stream = transport.streams[0];
    const beforeCursor = client.cursor;
    const readSync = [
      "event: read_sync",
      `data: ${JSON.stringify({ ns: "mqtt-agent", seat: "gemini-app",
        items: [{ msg_id: "00112233445566778899aabbccddeeff", origin_instance: "inst-a" }] })}`,
      "", "",
    ].join("\n");
    stream.emit(readSync);
    await new Promise((resolve) => setTimeout(resolve, 30)); // negative settle: read_sync must not deliver
    assert.equal(delivered.length, 0, "read_sync 不得入队投递");
    assert.equal(client.streamState, "connected", "read_sync 不得断连");
    assert.equal(transport.streams.length, 1, "read_sync 不得触发重连");
    assert.equal(client.cursor, beforeCursor, "read_sync 不得推进游标");
    stream.emit('event: read_sync\ndata: {"ns":"mqtt-agent"}\n\n');
    await new Promise((resolve) => setTimeout(resolve, 20)); // negative settle: malformed read_sync ignored
    assert.equal(delivered.length, 0, "畸形 read_sync 安全忽略");
    assert.equal(client.streamState, "connected");
    assert.equal(client.cursor, beforeCursor);
    stream.emit(`event: message\ndata: ${JSON.stringify(event("msg-r001"))}\n\n`);
    await client.queue;
    await waitUntil(() => delivered.length === 1, "read_sync 后正常消息仍投递");
    assert.ok(delivered[0].text.includes("msg-r001"));
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});

test("409 租约冲突：force=false 抖动重试，每次新 32hex lease_id", async () => {
  const transport = new FakeTransport();
  transport.leaseQueue = [
    { status: 409, body: { ok: false, error: "lease_conflict", seat: SEAT } },
    LEASE_OK,
  ];
  const { client, dir } = makeClient({ transport });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "冲突后租约成功");
    const calls = transport.leaseCalls();
    assert.ok(calls.length >= 2);
    const ids = calls.map((call) => call.opts.body.lease_id);
    for (const id of ids) assert.match(id, /^[0-9a-f]{32}$/);
    assert.notEqual(ids[0], ids[1], "409 后必须换新 lease_id（旧值已被服务端 tombstone）");
    for (const call of calls) {
      assert.notEqual(call.opts.body.force, true, "严禁默认强抢租约");
    }
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});

test("流 404 unknown_lease：重建租约（新 lease_id）而非死循环旧值", async () => {
  const transport = new FakeTransport();
  let firstOpen = true;
  const origOpenSse = transport.openSse.bind(transport);
  transport.openSse = (url, opts) => {
    if (firstOpen) {
      firstOpen = false;
      return Promise.resolve({
        status: 404, headers: {}, req: null,
        res: fakeStream(), url, opts,
      });
    }
    return origOpenSse(url, opts);
  };
  const { client, dir } = makeClient({ transport });
  const run = client.start();
  try {
    await waitUntil(
      () => transport.leaseCalls().length >= 2 && client.streamState === "connected",
      "404 后重建租约并重连");
    const ids = transport.leaseCalls().map((call) => call.opts.body.lease_id);
    assert.notEqual(ids[0], ids[1]);
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});

test("致命码：unknown_seat / 401 直接停租不再重试", async () => {
  for (const [response, fatal] of [
    [{ status: 404, body: { ok: false, error: "unknown_seat" } }, "unknown_seat"],
    [{ status: 401, body: { ok: false, error: "unauthorized" } }, "unauthorized"],
  ]) {
    const transport = new FakeTransport();
    transport.leaseQueue = [response];
    const { client, dir } = makeClient({ transport });
    await client.start();
    assert.equal(client.fatal, fatal);
    assert.equal(client.status().state, `error:${fatal}`);
    assert.ok(transport.leaseCalls().length >= 1);
    cleanup(dir);
  }
});

test("续租瞬时失败：保留原 lease_id 在 TTL 窗内重试，不中断健康 SSE", async () => {
  const transport = new FakeTransport();
  const { client, dir } = makeClient({ transport });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "首轮租约");
    const leaseId = client.leaseId;
    transport.leaseQueue = [{ status: 500, body: { ok: false, error: "server_error" } }];
    await client._renewTick();
    assert.equal(client.leaseId, leaseId, "瞬时续租失败不得换新 lease_id");
    assert.equal(client.renewFails, 1);
    assert.equal(client.streamState, "connected", "续租失败不得中断健康 SSE");
    assert.ok(client.renewTimer, "必须安排 TTL 窗内重试");
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});

// ---------------------------------------------------------------- 补拉失败

test("ready.resync_required：补拉成功投递并对齐游标", async () => {
  const transport = new FakeTransport();
  transport.backlogQueue.push({ status: 200, body: { ok: true, v: 1, items: [] } });
  transport.backlogQueue.push({
    status: 200,
    body: { ok: true, v: 1, epoch: "ep1", last_event_id: "ep1-9",
      items: [event("msg-b001")] },
  });
  transport.routes.set("/mcp/wake/ack", { status: 200, body: { ok: true, acked: true } });
  const delivered = [];
  const deliverer = {
    async deliver(params) { delivered.push(params); return { ok: true }; },
  };
  const { client, dir } = makeClient({ transport, deliverer, options: { deliverRetries: 0 } });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "首条流建立");
    transport.streams[0].emit('event: ready\ndata: {"v":1,"resync_required":true}\n\n');
    await waitUntil(() => delivered.length === 1 && transport.streams.length >= 2,
      "补拉后重连");
    await client.queue;
    assert.equal(transport.backlogCalls().length, 2, "冷启动 + resync 各一次");
    assert.ok(delivered[0].text.includes("msg-b001"));
    await waitUntil(() => transport.ackCalls().length === 1, "补拉信 ack");
    assert.equal(transport.streams[1].opts.lastEventId, "ep1-9");
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});

test("/backlog 恒 500：走指数退避，绝不免退避狂刷", async () => {
  const transport = new FakeTransport();
  transport.backlogDefault = { status: 500, body: { ok: false, error: "server_error" } };
  const { client, dir } = makeClient({
    transport, options: { streamBackoffBaseMs: 40 },
  });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "首条流建立");
    transport.streams[0].emit('event: ready\ndata: {"v":1,"resync_required":true}\n\n');
    await new Promise((resolve) => setTimeout(resolve, 250)); // bounded retry observation window
    const backlogCalls = transport.backlogCalls().length;
    assert.ok(backlogCalls >= 2, `补拉应被重试（实得 ${backlogCalls}）`);
    assert.ok(backlogCalls <= 6, `补拉失败必须受限退避（实得 ${backlogCalls} 次/250ms）`);
    assert.ok(transport.streams.length >= 2, "补拉失败后应重连流");
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});

// ---------------------------------------------------------------- 热重载/offline

test("热重载：清 fatal 并自动重启主循环（401 等待修配置不自杀）", async () => {
  const transport = new FakeTransport();
  transport.leaseQueue = [
    { status: 401, body: { ok: false, error: "unauthorized" } },
    LEASE_OK,
  ];
  const { client, dir } = makeClient({ transport });
  const run = client.start();
  try {
    await waitUntil(() => client.fatal === "unauthorized" && client.runPromise === null,
      "401 后停租");
    assert.equal(client.status().state, "error:unauthorized");
    await client.applyConfig(config());
    assert.equal(client.fatal, "", "热重载必须清 fatal");
    await waitUntil(() => client.streamState === "connected", "热重载后自动重启并建流");
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});

test("stopAndOffline:旧租约用旧配置 best-effort 释放并清快照", async () => {
  const transport = new FakeTransport();
  transport.routes.set("/mcp/wake/offline", { status: 200, body: { ok: true } });
  const { client, dir } = makeClient({ transport });
  client.leaseId = "c".repeat(32);
  const leaseFile = path.join(dir, "gemini-wake-lease.json");
  fs.writeFileSync(leaseFile, JSON.stringify({ v: 1, lease_id: "c".repeat(32) }));
  await client.stopAndOffline();
  const calls = transport.offlineCalls();
  assert.equal(calls.length, 1);
  assert.equal(calls[0].opts.body.lease_id, "c".repeat(32));
  assert.deepEqual(calls[0].opts.body.seats, [SEAT]);
  assert.equal(calls[0].opts.token, TOKEN);
  assert.ok(calls[0].opts.timeoutMs <= 600, "offline 请求须带 600ms 硬超时");
  assert.equal(client.leaseId, "");
  assert.equal(fs.existsSync(leaseFile), false, "租约快照应被清理");
  cleanup(dir);
});

test("offline 对端挂死：仍在硬超时内返回且不抛异常", async () => {
  const transport = new FakeTransport();
  transport.routes.set("/mcp/wake/offline", () => new Promise(() => {}));
  const { client, dir } = makeClient({ transport, options: { offlineTimeoutMs: 80 } });
  client.leaseId = "d".repeat(32);
  const started = performance.now();
  await client.stopAndOffline();
  assert.ok(performance.now() - started < 1500);
  assert.equal(client.leaseId, "");
  cleanup(dir);
});

test("stop 立即打断退避睡眠（不等待退避定时器自然到期）", async () => {
  const { client, dir } = makeClient({});
  const pending = client._sleep(30000);
  const started = performance.now();
  await client.stop();
  await pending;
  assert.ok(performance.now() - started < 1000);
  cleanup(dir);
});

test("重启（stopAndOffline 后 start）必换新 lease_id", async () => {
  const transport = new FakeTransport();
  const { client, dir } = makeClient({ transport });
  let run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "首轮租约");
    const first = transport.leaseCalls()[0].opts.body.lease_id;
    await client.stopAndOffline();
    await run;
    run = client.start();
    await waitUntil(
      () => transport.leaseCalls().length >= 2 && client.streamState === "connected",
      "二轮租约");
    const second = transport.leaseCalls()[1].opts.body.lease_id;
    assert.match(first, /^[0-9a-f]{32}$/);
    assert.match(second, /^[0-9a-f]{32}$/);
    assert.notEqual(first, second);
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});

test("真机回归：周期续租成功后仍保持 streamState=connected 且 status().connected=true", async () => {
  const transport = new FakeTransport();
  const { client, dir } = makeClient({ transport });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "首轮建流");
    await client._renewTick();
    assert.ok(transport.leaseCalls().length >= 2, "必须完成一次续租调用");
    const st = client.status();
    assert.equal(st.stream.state, "connected");
    assert.equal(st.connected, true);
  } finally {
    await shutdown(client, run);
    cleanup(dir);
  }
});
