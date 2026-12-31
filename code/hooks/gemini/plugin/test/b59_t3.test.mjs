// 批59 T3：Gemini 0.2.0 回归（分页/游标/串行/延迟重试/超时/配置/信封/生命周期）。
import { test } from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { CloudClient } from "../lib/cloud.mjs";
import { buildEnvelope, ENVELOPE_MAX_CHARS } from "../lib/envelope.mjs";
import { requestJson, validateCloudConfig } from "../lib/config.mjs";
import { runCompanion } from "../lib/singleton.mjs";
import { ShortcutManager, MANIFEST_NAME } from "../lib/shortcut.mjs";

const TOKEN = "0123456789abcdef".repeat(4);
const BASE = "https://bus.example/mqtt-agent";
const SEAT = "gemini-app@mqtt-agent";

function cfg(overrides = {}) {
  return {
    url: BASE, token: TOKEN, machine: "gemini-desktop", seat: SEAT,
    seatId: "gemini-app", namespace: "mqtt-agent", chatTitle: "",
    fallbackToCurrentChat: false, strictBackground: false,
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
    this.lease = {
      status: 200, body: {
        ok: true, v: 1, lease_id: "x", holder: "h", ttl_s: 60,
        heartbeat_s: 30, epoch: "ep1", last_event_id: "ep1-0", seats: [],
      },
    };
    this.backlog = [];
    this.backlogDefault = { status: 200, body: { ok: true, v: 1, items: [] } };
    this.routes = new Map();
    this.streams = [];
    this.openSseImpl = null;
  }

  async requestJson(url, opts = {}) {
    const pathname = new URL(url).pathname;
    this.calls.push({ pathname, url, opts });
    if (pathname.endsWith("/mcp/wake/lease")) return this.lease;
    if (pathname.endsWith("/mcp/wake/backlog")) {
      return this.backlog.length ? this.backlog.shift() : this.backlogDefault;
    }
    for (const [suffix, value] of this.routes) {
      if (pathname.endsWith(suffix)) {
        return typeof value === "function" ? value(opts) : value;
      }
    }
    return { status: 200, body: { ok: true } };
  }

  openSse(url, opts = {}) {
    if (this.openSseImpl) return this.openSseImpl(url, opts);
    const res = fakeStream();
    if (opts.signal) opts.signal.addEventListener("abort", () => res.destroy(), { once: true });
    const handle = {
      status: 200, headers: {}, req: null, res, url, opts,
      emit: (text) => { if (!res.destroyed) res.emit("data", Buffer.from(text)); },
    };
    this.streams.push(handle);
    return Promise.resolve(handle);
  }

  callsEnding(suffix) { return this.calls.filter((c) => c.pathname.endsWith(suffix)); }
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

function makeClient({ transport = new FakeTransport(), deliverer = null, options = {} } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b59-gemini-"));
  const client = new CloudClient({
    config: cfg(), dataDir: dir, transport, deliverer,
    options: {
      leaseBackoffBaseMs: 5, streamBackoffBaseMs: 5,
      ackBackoffMs: 5, deliverBackoffMs: 5, backlogGapMs: 1,
      deliverRetries: 0, ...options,
    },
  });
  return { client, dir };
}

async function shutdown(client, run) {
  await client.stop();
  if (run) await run.catch(() => {});
}

test("envelope：超 maxInline 在信封内改发短指针（保留 nonce 与 bus_send，不落盘）", () => {
  const msgId = "a".repeat(32);
  const full = `HEAD-${"Z".repeat(ENVELOPE_MAX_CHARS + 500)}-TAIL`;
  const r = buildEnvelope({ ...event(msgId), prompt: full });
  assert.equal(r.ok, true);
  assert.equal(r.pointer, true);
  assert.equal(r.truncated, true);
  assert.equal(r.diskText, undefined, "diskText 必须物理删除");
  assert.ok(r.text.length <= 4000, `指针信封必须行内：len=${r.text.length}`);
  assert.ok(!r.text.includes("-TAIL"), "不得含完整原文尾部");
  assert.ok(!r.text.includes("Z".repeat(210)), "指针不得含超出预览的正文");
  assert.ok(r.text.includes(msgId), "必须含完整 32hex msg_id");
  assert.ok(r.text.includes(
    `bus_query(agent="mqtt-agent/gemini-app", scope="messages", msg_id="${msgId}")`));
  assert.ok(r.text.includes("预览：HEAD-"), "应含前 ~200 字预览");
  assert.ok(r.text.includes("bus_send"), "必须保留 bus_send 回信指引");
  const nonce = r.text.match(/<<<BUS_MESSAGE ([0-9a-f]{12}) BEGIN>>>/)[1];
  assert.ok(r.text.includes(`<<<BUS_MESSAGE ${nonce} END>>>`));
  assert.equal((r.text.match(/BEGIN>>>/g) || []).length, 1);
  assert.ok(r.text.includes("安全边界"));
});

test("cloud：超长事件经信封短指针投递（无全文、无落盘）", async () => {
  const transport = new FakeTransport();
  transport.routes.set("/mcp/wake/ack", { status: 200, body: { ok: true, acked: true } });
  const delivered = [];
  const deliverer = {
    async deliver(p) { delivered.push(p); return { ok: true, mode: "uia_silent" }; },
  };
  const { client, dir } = makeClient({ transport, deliverer, options: { deliverRetries: 0 } });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "建流");
    const msgId = "e".repeat(32);
    const body = `长文预览-${"X".repeat(6000)}-尾`;
    transport.streams[0].emit(
      `event: message\ndata: ${JSON.stringify(event(msgId, { prompt: body }))}\n\n`);
    await waitUntil(() => delivered.length === 1, "短指针投递");
    const p = delivered[0];
    assert.ok(p.text.length <= 4000, `注入必须行内：len=${p.text.length}`);
    assert.ok(p.text.includes(
      `bus_query(agent="mqtt-agent/gemini-app", scope="messages", msg_id="${msgId}")`));
    assert.ok(p.text.includes("长文预览-"));
    assert.ok(!p.text.includes("-尾"), "注入不得含完整正文");
    assert.equal(Object.hasOwn(p, "diskText"), false);
    assert.equal(Object.hasOwn(p, "summaryText"), false);
    assert.equal(fs.existsSync(path.join(dir, "gemini-oversize")), false);
  } finally {
    await shutdown(client, run);
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("config：多席配置明确报错，旧 oversizeDir 静默忽略（不报错/不保留）", () => {
  const base = { url: BASE, token: TOKEN };
  const multi = validateCloudConfig({
    ...base, seats: { "a@ns": {}, "b@ns": {} },
  });
  assert.equal(multi.ok, false);
  assert.equal(multi.error, "config-multi-seat");
  for (const oversizeDir of ["relative/dir", path.resolve("oversize-x"), 123, null]) {
    const r = validateCloudConfig({ ...base, seat: SEAT, oversizeDir });
    assert.equal(r.ok, true, `oversizeDir=${String(oversizeDir)} 不得报错`);
    assert.equal(r.error, undefined);
    assert.equal(Object.hasOwn(r.config, "oversizeDir"), false,
      "归一化配置不得保留旧 oversizeDir");
  }
});

test("requestJson：正常完成移除 abort 监听器，不随请求次数泄漏", async () => {
  const server = http.createServer((req, res) => {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = server.address().port;
  try {
    const ctl = new AbortController();
    let added = 0;
    let removed = 0;
    const origAdd = ctl.signal.addEventListener.bind(ctl.signal);
    const origRemove = ctl.signal.removeEventListener.bind(ctl.signal);
    ctl.signal.addEventListener = (...args) => { added += 1; return origAdd(...args); };
    ctl.signal.removeEventListener = (...args) => { removed += 1; return origRemove(...args); };
    for (let i = 0; i < 5; i += 1) {
      const resp = await requestJson(`http://127.0.0.1:${port}/x`, { signal: ctl.signal });
      assert.equal(resp.status, 200);
    }
    assert.equal(added, 5);
    assert.equal(removed, 5, "每次完成都必须 removeEventListener");
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("cloud：/backlog 分页循环 + 首页锁定 high_water + 全页成功后才推游标", async () => {
  const transport = new FakeTransport();
  transport.lease.body.last_event_id = "ep1-0";
  transport.backlog.push(
    {
      status: 200, body: {
        ok: true, v: 1, epoch: "ep1", high_water_event_id: "ep1-9",
        last_event_id: "ep1-9", items: [event("msg-p1")], has_more: true,
        next_cursor: "cursor-2",
      },
    },
    {
      status: 200, body: {
        ok: true, v: 1, epoch: "ep1", high_water_event_id: "ep1-99",
        last_event_id: "ep1-99", items: [event("msg-p2")], has_more: false,
      },
    },
  );
  transport.routes.set("/mcp/wake/ack", { status: 200, body: { ok: true, acked: true } });
  const delivered = [];
  const deliverer = { async deliver(p) { delivered.push(p.msgId); return { ok: true }; } };
  const { client, dir } = makeClient({ transport, deliverer });
  const run = client.start();
  try {
    await waitUntil(() => delivered.length === 2 && client.streamState === "connected",
      "两页补拉后建流");
    const calls = transport.callsEnding("/mcp/wake/backlog");
    assert.equal(calls.length, 2);
    assert.ok(calls[0].url.includes("limit=50"));
    assert.ok(!calls[0].url.includes("cursor="));
    assert.ok(calls[1].url.includes("cursor=cursor-2"));
    assert.deepEqual(delivered, ["msg-p1", "msg-p2"]);
    assert.equal(transport.streams[0].opts.lastEventId, "ep1-9",
      "游标取首页锁定的 high_water_event_id，不被后页覆盖");
    assert.equal(transport.callsEnding("/mcp/wake/ack").length, 2);
  } finally {
    await shutdown(client, run);
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("cloud：分页中途失败绝不推进游标", async () => {
  const transport = new FakeTransport();
  transport.lease.body.last_event_id = "ep1-0";
  transport.backlog.push(
    {
      status: 200, body: {
        ok: true, v: 1, epoch: "ep1", last_event_id: "ep1-9",
        items: [event("msg-f1")], has_more: true, next_cursor: "cursor-2",
      },
    },
    { status: 500, body: { ok: false, error: "server_error" } },
  );
  const delivered = [];
  const deliverer = { async deliver(p) { delivered.push(p.msgId); return { ok: true }; } };
  const { client, dir } = makeClient({ transport, deliverer });
  const run = client.start();
  try {
    await waitUntil(() => transport.callsEnding("/mcp/wake/backlog").length >= 2,
      "第二页失败");
    await waitUntil(() => transport.streams.length >= 1, "失败后重连流");
    assert.equal(client.cursor, "ep1-0", "分页失败不得推进游标");
    assert.equal(transport.streams[0].opts.lastEventId, "ep1-0");
    assert.deepEqual(delivered, ["msg-f1"], "已投递页不丢，但游标不推进");
  } finally {
    await shutdown(client, run);
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("cloud：缺 has_more/next_cursor 视同末页（兼容旧服务端）", async () => {
  const transport = new FakeTransport();
  transport.backlog.push({
    status: 200, body: {
      ok: true, v: 1, epoch: "ep1", last_event_id: "ep1-3",
      items: [event("msg-old1")],
    },
  });
  const delivered = [];
  const deliverer = { async deliver(p) { delivered.push(p.msgId); return { ok: true }; } };
  const { client, dir } = makeClient({ transport, deliverer });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "建流");
    assert.equal(transport.callsEnding("/mcp/wake/backlog").length, 1);
    assert.deepEqual(delivered, ["msg-old1"]);
    assert.equal(transport.streams[0].opts.lastEventId, "ep1-3");
  } finally {
    await shutdown(client, run);
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("cloud：window_unavailable 不 ack，延迟恢复重试定时器自动补投", async () => {
  const transport = new FakeTransport();
  transport.routes.set("/mcp/wake/ack", { status: 200, body: { ok: true, acked: true } });
  let calls = 0;
  const deliverer = {
    async deliver() {
      calls += 1;
      return calls === 1
        ? { ok: false, code: "window_unavailable", retryable: false }
        : { ok: true, mode: "uia_silent" };
    },
  };
  const { client, dir } = makeClient({
    transport, deliverer, options: { recoveryRetryMs: 120, recoveryRetryMaxMs: 240 },
  });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "建流");
    transport.streams[0].emit(
      `event: message\ndata: ${JSON.stringify(event("msg-win1"))}\n\n`);
    await waitUntil(() => calls === 1, "首次失败");
    await new Promise((resolve) => setTimeout(resolve, 30)); // negative window before retry
    assert.equal(transport.callsEnding("/mcp/wake/ack").length, 0,
      "window_unavailable 绝不 ack");
    await waitUntil(() => calls === 2, "恢复重试");
    await waitUntil(() => transport.callsEnding("/mcp/wake/ack").length === 1, "恢复后 ack");
    assert.ok(client.status().diag.recent_events.some(
      (line) => line.event === "recovery_retry_scheduled"));
  } finally {
    await shutdown(client, run);
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("cloud：chat_not_found 同样不 ack 并调度恢复重试", async () => {
  const transport = new FakeTransport();
  let calls = 0;
  const deliverer = {
    async deliver() {
      calls += 1;
      return { ok: false, code: "chat_not_found", retryable: false };
    },
  };
  const { client, dir } = makeClient({
    transport, deliverer, options: { recoveryRetryMs: 15, recoveryRetryMaxMs: 15 },
  });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "建流");
    transport.streams[0].emit(
      `event: message\ndata: ${JSON.stringify(event("msg-chat1"))}\n\n`);
    await waitUntil(() => calls >= 2, "定时器再次重试");
    assert.equal(transport.callsEnding("/mcp/wake/ack").length, 0);
    assert.equal(client.status().pending_retries, 1);
  } finally {
    await shutdown(client, run);
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("cloud：SSE idle 超时触发重连，connect 超时不死等", async () => {
  const transport = new FakeTransport();
  const { client, dir } = makeClient({
    transport, options: { sseIdleTimeoutMs: 60, streamBackoffBaseMs: 5 },
  });
  const run = client.start();
  try {
    await waitUntil(() => transport.streams.length >= 2, "idle 超时后重连", 3000);
    assert.ok(client.status().diag.recent_events.some(
      (line) => line.event === "stream_idle_timeout"));
  } finally {
    await shutdown(client, run);
    fs.rmSync(dir, { recursive: true, force: true });
  }
  const t2 = new FakeTransport();
  t2.openSseImpl = () => new Promise(() => {});
  const c2 = makeClient({
    transport: t2, options: { sseConnectTimeoutMs: 50, streamBackoffBaseMs: 5 },
  });
  const r2 = c2.client.start();
  try {
    await waitUntil(() => c2.client.status().diag.recent_events.some(
      (line) => line.event === "stream_connect_timeout"), "connect 超时");
  } finally {
    await shutdown(c2.client, r2);
    fs.rmSync(c2.dir, { recursive: true, force: true });
  }
});

test("cloud：clock-jump 与 streamIsStale 最小 parity", () => {
  const clock = { wall: 1000, mono: 100 };
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b59-gemini-"));
  try {
    const client = new CloudClient({
      config: cfg(), dataDir: dir,
      now: () => clock.wall,
      options: {
        monoNow: () => clock.mono, clockJumpThresholdMs: 1000,
        streamStaleMs: 500,
      },
    });
    assert.equal(client.checkClockJump(), false);
    clock.wall += 5000;
    clock.mono += 10;
    assert.equal(client.checkClockJump(), true);
    client.lease = { ttl: 60 };
    client.streamState = "connected";
    client.abort = new AbortController();
    client.streamLastMono = clock.mono - 600;
    assert.equal(client.streamIsStale(), true);
    client.streamLastMono = clock.mono;
    assert.equal(client.streamIsStale(), false);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

function fakeStubSpawn(records, { hang = false } = {}) {
  return (cmd, args, opts) => {
    records.push({ cmd, args, opts });
    const child = new EventEmitter();
    child.kill = () => { child.killed = true; };
    if (!hang) setImmediate(() => child.emit("exit", 2, null));
    return child;
  };
}

test("singleton：stub 等待有 deadline；listProcesses 单次瞬错不误判退出", async () => {
  const exePath = path.resolve("Google", "Gemini", "Gemini.exe");
  const root = path.dirname(exePath);
  const main = { pid: 5100, commandLine: path.join(root, "app-1", "Gemini.exe") };
  await assert.rejects(runCompanion({
    exePath, spawnImpl: fakeStubSpawn([], { hang: true }),
    listProcesses: async () => [main],
    stubTimeoutMs: 30, launchTimeoutMs: 100, log: () => {},
  }), (error) => error && error.code === "launch_timeout");

  let idx = 0;
  const sequence = [[main], "throw", [main], [], [], [], [], [], []];
  const exits = [];
  const result = await runCompanion({
    exePath,
    spawnImpl: fakeStubSpawn([]),
    listProcesses: async () => {
      const next = sequence[Math.min(idx++, sequence.length - 1)];
      if (next === "throw") throw new Error("transient");
      return next;
    },
    pollIntervalMs: 5, fastPollIntervalMs: 5, emptyConfirmMs: 30,
    launchTimeoutMs: 1000, offlineTimeoutMs: 100,
    now: () => Date.now(),
    sleep: (ms) => new Promise((resolve) => setTimeout(resolve, Math.min(ms, 5))),
    onExit: async (info) => exits.push(info),
    log: () => {},
  });
  assert.equal(result.reason, "gemini_exit");
  assert.equal(exits.length, 1);
});

test("shortcut：改写回读校验失败保留唯一备份，不删 .lnk 原件副本", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b59-shortcut-"));
  try {
    const lnk = path.join(dir, "Gemini.lnk");
    const original = Buffer.from("ORIGINAL-LNK-BYTES");
    fs.writeFileSync(lnk, original);
    const io = {
      async read() {
        return {
          targetPath: path.join(dir, "Google", "Gemini", "Gemini.exe"),
          arguments: "--orig", iconLocation: "", workingDirectory: dir,
        };
      },
      async write(payload) {
        fs.writeFileSync(payload.path, "WRITTEN-BUT-READBACK-MISMATCH");
        return { ok: true };
      },
    };
    const manager = new ShortcutManager({ dataDir: dir, io });
    await assert.rejects(manager.install(lnk, {
      nodeExe: path.resolve("node.exe"),
      wakeMjs: path.resolve("bin", "gemini-wake.mjs"),
      vbsPath: path.resolve("bin", "gemini-launch.vbs"),
    }), (error) => error && error.code === "write_verify_failed");
    const backupDir = path.join(dir, "gemini-shortcut-backup");
    const files = fs.readdirSync(backupDir).filter((name) => name.endsWith(".lnk"));
    assert.equal(files.length, 1, "校验失败后备份必须保留");
    assert.ok(fs.readFileSync(path.join(backupDir, files[0])).equals(original));
    assert.equal(fs.existsSync(path.join(backupDir, MANIFEST_NAME)), false);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("cloud：backlog 单条 window_unavailable 触发受控重试，补齐后续页后才推游标", async () => {
  const transport = new FakeTransport();
  transport.lease.body.last_event_id = "ep1-0";
  transport.backlog.push(
    {
      status: 200, body: {
        ok: true, v: 1, epoch: "ep1", high_water_event_id: "ep1-9",
        last_event_id: "ep1-9", items: [event("msg-fail1"), event("msg-p2")],
      },
    },
    {
      status: 200, body: {
        ok: true, v: 1, epoch: "ep1", high_water_event_id: "ep1-9",
        last_event_id: "ep1-9", items: [event("msg-fail1"), event("msg-p2")],
      },
    },
  );
  transport.routes.set("/mcp/wake/ack", { status: 200, body: { ok: true, acked: true } });
  const attempts = new Map();
  const delivered = [];
  const deliverer = {
    async deliver(p) {
      const n = (attempts.get(p.msgId) || 0) + 1;
      attempts.set(p.msgId, n);
      if (p.msgId === "msg-fail1" && n === 1) {
        return { ok: false, code: "window_unavailable", retryable: false };
      }
      delivered.push(p.msgId);
      return { ok: true, mode: "uia_silent" };
    },
  };
  const { client, dir } = makeClient({
    transport, deliverer,
    options: {
      recoveryRetryMs: 15, recoveryRetryMaxMs: 30,
      backlogRetryMs: 15, backlogRetryMaxMs: 40,
      streamBackoffBaseMs: 5,
    },
  });
  const run = client.start();
  try {
    await waitUntil(() => delivered.includes("msg-fail1") && delivered.includes("msg-p2"),
      "恢复后补齐剩余未读");
    await waitUntil(() => client.cursor === "ep1-9", "全部补齐后才推进游标");
    assert.ok(transport.callsEnding("/mcp/wake/backlog").length >= 2,
      "单条失败必须触发 backlog 重试");
    assert.equal(attempts.get("msg-fail1"), 2, "失败项由恢复重试补投一次");
    assert.equal(attempts.get("msg-p2"), 1, "后续未读不得被搁置");
    assert.ok(client.status().diag.recent_events.some(
      (line) => line.event === "backlog_retry_scheduled"));
    assert.ok(transport.callsEnding("/mcp/wake/ack").length >= 2);
  } finally {
    await shutdown(client, run);
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("cloud：applyConfig 清理旧 recovery 定时器，旧事件不得按新配置重投/ack", async () => {
  const transport = new FakeTransport();
  transport.routes.set("/mcp/wake/ack", { status: 200, body: { ok: true, acked: true } });
  let calls = 0;
  const deliverer = {
    async deliver() {
      calls += 1;
      return { ok: false, code: "window_unavailable", retryable: false };
    },
  };
  const { client, dir } = makeClient({
    transport, deliverer,
    options: { recoveryRetryMs: 50, recoveryRetryMaxMs: 50 },
  });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "建流");
    transport.streams[0].emit(
      `event: message\ndata: ${JSON.stringify(event("msg-cfg1"))}\n\n`);
    await waitUntil(() => calls === 1 && client.status().pending_retries === 1,
      "旧 recovery 定时器已排程");
    await client.applyConfig(cfg({ chatTitle: "new-room", fallbackToCurrentChat: true }));
    assert.equal(client.status().pending_retries, 0, "热重载必须清空旧 recovery 定时器");
    await new Promise((resolve) => setTimeout(resolve, 100)); // negative window: old timer must stay cleared
    assert.equal(calls, 1, "旧事件恢复定时器已被清理，不得按新配置重投");
    assert.equal(transport.callsEnding("/mcp/wake/ack").length, 0);
  } finally {
    await shutdown(client, run);
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
