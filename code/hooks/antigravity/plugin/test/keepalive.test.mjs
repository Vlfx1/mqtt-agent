// 批52 T2：Antigravity 插件后台保活/抗抖/诊断单测（V-2-1/2/4 同步 + H3/H6）。
import test, { after } from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";

import {
  openSse, validateCloudConfig, writeCloudConfigAtomic,
} from "../lib/config.mjs";
import { CloudClient } from "../lib/cloud_sse.mjs";
import { buildStatus } from "../lib/cloud_status.mjs";
import { probeOneConflict } from "../lib/conflict_probe.mjs";
import { bindManual, runAutoBind } from "../lib/auto_bind.mjs";
import { SeatGate } from "../lib/idle_gate.mjs";
import {
  DIAG_CAP, WakeDiag, backlogSinceMs, makeClockChecker, redactDiagText,
} from "../lib/wake_health.mjs";

const NS = "kns";
const TOKEN = "f".repeat(64);
const TOK64 = "1".repeat(64);
const ID1 = "9".repeat(32);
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
const TMP_DIRS = [];
after(() => { for (const dir of TMP_DIRS) {
  try { fs.rmSync(dir, { recursive: true, force: true }); } catch { /* ignore */ }
} });
function tmpDir(prefix = "agy-ka-") {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  TMP_DIRS.push(dir);
  return dir;
}
function listen(server) {
  return new Promise((resolve) => server.listen(0, "127.0.0.1",
    () => resolve(server.address().port)));
}
function closeServer(server) {
  return new Promise((resolve) => {
    try { server.closeAllConnections(); } catch { /* ignore */ }
    server.close(() => resolve());
  });
}
function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
  });
}
function setupClient(base, { options = {}, now = Date.now, monoNow,
  seats = { [`s1@${NS}`]: { conversationId: "conv-1", waitIdle: true,
    waitIdleTimeoutS: 300 } } } = {}) {
  const dir = tmpDir();
  const cloudFile = path.join(dir, "cloud.json");
  writeCloudConfigAtomic(cloudFile, {
    version: 1, url: base, token: TOKEN, machine: "m1", seats,
  });
  const checked = validateCloudConfig({ version: 1, url: base, token: TOKEN,
    machine: "m1", seats });
  assert.equal(checked.ok, true);
  const client = new CloudClient({
    cloudConfigFile: cloudFile, dataDir: dir,
    options: {
      requestTimeoutMs: 500, sseIdleTimeoutMs: 300, connectTimeoutMs: 1000,
      reconnectBaseMs: 10, reconnectMaxMs: 30, reconnectJitter: 0,
      heartbeatFallbackMs: 1000, backlogRetryBaseMs: 10, backlogRetryMaxMs: 20,
      ...options,
    },
    now, monoNow, log: () => {},
  });
  client.useConfig(checked.config);
  client.state = "connected";
  client.lease = { leaseId: ID1, epoch: "e1", lastEventId: null, ttlMs: 5000,
    heartbeatMs: 1000, lastRenewAt: now(), seats: new Set(Object.keys(seats)) };
  for (const key of Object.keys(seats)) client.seatsState.set(key, "active");
  return { client, dir, cloudFile };
}

test("V-2-1 AGY openSse: 挂起建连/挂起非200响应体 + KeepAlive + onActivity", async () => {
  const sockets = [];
  const hang = net.createServer((s) => sockets.push(s));
  const port = await listen(hang);
  try {
    const r = await openSse(`http://127.0.0.1:${port}/stream`, {
      connectTimeoutMs: 80, idleTimeoutMs: 5000,
    });
    assert.equal(r.endedBy, "connect_timeout");
  } finally {
    for (const s of sockets) s.destroy();
    await closeServer(hang);
  }
  const hanging500 = http.createServer((req, res) => {
    res.writeHead(500, { "Content-Type": "text/plain" });
    res.write("partial-body");
  });
  const port2 = await listen(hanging500);
  try {
    const r = await openSse(`http://127.0.0.1:${port2}/stream`, {
      connectTimeoutMs: 80, idleTimeoutMs: 5000,
    });
    assert.equal(r.endedBy, "connect_timeout");
  } finally { await closeServer(hanging500); }

  const origRequest = http.request;
  let keepAliveArgs = null;
  http.request = () => {
    const req = new EventEmitter();
    req.end = () => setImmediate(() => req.emit("socket", {
      setKeepAlive: (...args) => { keepAliveArgs = args; },
    }));
    req.destroy = () => req.emit("error",
      Object.assign(new Error("aborted"), { code: "ABORT_ERR" }));
    return req;
  };
  try {
    const ac = new AbortController();
    const p = openSse("http://127.0.0.1:1/stream", {
      signal: ac.signal, connectTimeoutMs: 1000,
    });
    await waitFor(() => keepAliveArgs !== null, 1000, 5, "socket keepAlive configured");
    ac.abort();
    const r = await p;
    assert.equal(r.endedBy, "abort");
    assert.deepEqual(keepAliveArgs, [true, 30000]);
  } finally { http.request = origRequest; }

  const chunks = [];
  const server = http.createServer((req, res) => {
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.write(": ping\n\n");
    const iv = setInterval(() => res.write(": ping\n\n"), 20);
    res.on("close", () => clearInterval(iv));
  });
  const port3 = await listen(server);
  const ac = new AbortController();
  try {
    const p = openSse(`http://127.0.0.1:${port3}/stream`, {
      signal: ac.signal, idleTimeoutMs: 90, connectTimeoutMs: 500,
      onActivity: (n) => chunks.push(n),
    });
    let ended = null;
    p.then((r) => { ended = r; });
    await waitFor(() => chunks.length >= 5, 2500, 10, "keepalive pings received");
    assert.ok(chunks.length >= 5);
    assert.equal(ended, null);
    ac.abort();
    await p;
  } finally {
    ac.abort();
    await closeServer(server);
  }
});

test("V-2-1 AGY 云端客户端: 挂起 stream 由 connectTimeout 退避重连", async () => {
  let streamHits = 0;
  const server = http.createServer(async (req, res) => {
    const u = new URL(req.url, "http://127.0.0.1");
    if (req.method === "POST" && u.pathname === "/mcp/wake/lease") {
      const body = JSON.parse((await readBody(req)) || "{}");
      const seats = Array.isArray(body.seats) ? body.seats : [];
      const leaseId = body.lease_id || crypto.randomBytes(16).toString("hex");
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({
        ok: true, v: 1, lease_id: leaseId, holder: `cloud-${leaseId.slice(0, 8)}`,
        machine: "m1", ttl_s: 5, heartbeat_s: 5, epoch: "e1",
        seats: seats.map((k) => {
          const at = k.indexOf("@");
          return { id: k.slice(0, at), ns: k.slice(at + 1), state: "active" };
        }),
      }));
      return;
    }
    if (req.method === "GET" && u.pathname === "/mcp/wake/stream") {
      streamHits += 1;
      return;
    }
    res.writeHead(404, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: false, error: "not_found" }));
  });
  const port = await listen(server);
  const dir = tmpDir();
  const cloudFile = path.join(dir, "cloud.json");
  writeCloudConfigAtomic(cloudFile, {
    version: 1, url: `http://127.0.0.1:${port}`, token: TOKEN, machine: "m1",
    seats: { [`s1@${NS}`]: { conversationId: "conv-1", waitIdle: true,
      waitIdleTimeoutS: 300 } },
  });
  const client = new CloudClient({
    cloudConfigFile: cloudFile, dataDir: dir,
    options: {
      connectTimeoutMs: 60, reconnectBaseMs: 10, reconnectMaxMs: 20,
      reconnectJitter: 0, requestTimeoutMs: 300, sseIdleTimeoutMs: 300,
      heartbeatFallbackMs: 1000,
    },
    log: () => {},
  });
  try {
    client.start();
    await waitFor(() => streamHits >= 2, 2500, 10);
    assert.ok(client.streamReconnects >= 1);
    assert.ok(client.diag.snapshot().some((e) => e.type === "stream_end"
      && e.code === "connect_timeout"));
  } finally {
    client.close();
    await closeServer(server);
  }
});

test("V-2-2 AGY H10/黑洞: ping 刷新活性，静默超阈值判 stale", async () => {
  let pingOn = true;
  const server = http.createServer((req, res) => {
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    const iv = setInterval(() => { if (pingOn) res.write(": ping\n\n"); }, 20);
    res.on("close", () => clearInterval(iv));
  });
  const port = await listen(server);
  let mono = 0;
  const { client } = setupClient(`http://127.0.0.1:${port}`, {
    monoNow: () => mono,
    options: { streamStaleMs: 150, sseIdleTimeoutMs: 1000, connectTimeoutMs: 500 },
  });
  const tick = setInterval(() => { mono += 20; }, 20);
  try {
    client.openStream();
    await waitFor(() => client.state === "connected");
    await waitFor(() => mono > 150 && client.lastStreamDataAt > 100, 3000, 10,
      "fake-mono stream activity");
    assert.ok(mono > 150);
    assert.ok(client.lastStreamDataAt > 100);
    assert.equal(client.streamIsStale(), false);
    pingOn = false;
    await waitFor(() => client.streamIsStale(), 3000, 10,
      "stream stale after ping stop");
    assert.equal(client.streamIsStale(), true);
  } finally {
    clearInterval(tick);
    client.close();
    await closeServer(server);
  }
});

test("V-2-2 AGY 时钟跳变/H1/H4: 跳变重建、断流/TTL 置 backlog、renew 401 与空席", async () => {
  let wall = 100000;
  let mono = 1000;
  const { client } = setupClient("http://127.0.0.1:1", {
    now: () => wall, monoNow: () => mono,
    options: { clockJumpThresholdMs: 5000, reconnectMaxMs: 777 },
  });
  let aborts = 0;
  let opens = 0;
  client.abortStream = () => { aborts += 1; };
  client.openStream = () => { opens += 1; };
  client.scheduleHeartbeat = () => {};
  client.scheduleReconnect = () => {};
  client.leaseRequest = async () => ({ status: 500, error: "temporary" });
  try {
    wall += 100; mono += 100;
    await client.renewLease();
    assert.equal(client.diag.stats().clock_jumps, 0);
    wall -= 10000; mono += 100;
    await client.renewLease();
    assert.equal(client.diag.stats().clock_jumps, 1);
    assert.equal(client.needBacklog, true);
    assert.ok(aborts >= 1 && opens >= 1);
    assert.ok(client.diag.snapshot().some((e) => e.type === "clock_jump"));
  } finally { client.close(); }

  const c2 = setupClient("http://127.0.0.1:1", {
    options: { reconnectMaxMs: 777 },
  }).client;
  let rec2 = [];
  c2.scheduleReconnect = (d) => rec2.push(d);
  c2.scheduleHeartbeat = () => {};
  c2.leaseRequest = async () => ({ status: 401, error: "unauthorized" });
  try {
    await c2.renewLease();
    assert.equal(c2.state, "auth_error");
    assert.deepEqual(rec2, [777]);
    assert.ok(c2.diag.snapshot().some((e) => e.type === "renew_401"));
  } finally { c2.close(); }

  const c3 = setupClient("http://127.0.0.1:1", {
    options: { reconnectMaxMs: 88 },
  }).client;
  try {
    c3.needBacklog = false;
    c3.scheduleReconnect = () => {};
    c3.onStreamEnd({ endedBy: "eof" });
    assert.equal(c3.needBacklog, true);
    assert.ok(c3.diag.snapshot().some((e) => e.type === "stream_end"));
    c3.needBacklog = false;
    c3.onStreamEnd({ endedBy: "abort" });
    assert.equal(c3.needBacklog, false);
    c3.onStreamEnd({ endedBy: "replaced" });
    assert.equal(c3.needBacklog, false);
  } finally { c3.close(); }

  const c4 = setupClient("http://127.0.0.1:1", {}).client;
  try {
    c4.scheduleHeartbeat = () => {};
    c4.lease.lastRenewAt = 0;
    c4.lease.ttlMs = 1000;
    c4.now = () => 5000;
    c4.needBacklog = false;
    const res = { status: 200, json: { ok: true, v: 1, lease_id: ID1,
      ttl_s: 5, heartbeat_s: 1, epoch: "e1",
      seats: [{ id: "s1", ns: NS, state: "active" }] } };
    assert.equal(c4.applyLease(res, "renew"), true);
    assert.equal(c4.needBacklog, true);
  } finally { c4.close(); }

  const c5 = setupClient("http://127.0.0.1:1", {
    options: { conflictProbeIntervalMs: 100000 },
  }).client;
  let heartbeats = 0;
  c5.seatsState.set(`s1@${NS}`, "conflict");
  c5.scheduleHeartbeat = () => { heartbeats += 1; };
  c5.leaseRequest = async () => { throw new Error("不应空席续租"); };
  try {
    await c5.renewLease();
    assert.equal(heartbeats, 1);
    assert.ok(c5.conflictTimer, "空活跃席应保留冲突探针");
  } finally { c5.close(); }

  const c6 = setupClient("http://127.0.0.1:1", {
    options: { streamStaleMs: 100 },
  }).client;
  let opens6 = 0;
  try {
    c6.state = "connected";
    c6.streamAbort = {};
    c6.lastStreamDataAt = 0;
    c6.monoNow = () => 10000;
    c6.needBacklog = false;
    c6.abortStream = () => {};
    c6.openStream = () => { opens6 += 1; };
    c6.scheduleHeartbeat = () => {};
    c6.applyLease = () => true;
    c6.leaseRequest = async () => ({ status: 200, json: { ok: true, v: 1,
      lease_id: ID1, ttl_s: 5, heartbeat_s: 1, epoch: "e1",
      seats: [{ id: "s1", ns: NS, state: "active" }] } });
    await c6.renewLease();
    assert.equal(c6.needBacklog, true);
    assert.equal(opens6, 1);
    assert.ok(c6.diag.snapshot().some((e) => e.type === "stream_rebuild"));
  } finally { c6.close(); }
});

test("V-2-2 AGY H2: backlog since 有界 + 非 200 退避重试", async () => {
  const nowMs = 1_700_000_000_000;
  assert.equal(backlogSinceMs({ nowMs, lastSyncAt: null }), nowMs - 600000);
  assert.equal(backlogSinceMs({ nowMs, lastSyncAt: nowMs - 30 * 60 * 1000 }),
    nowMs - 30 * 60 * 1000);
  assert.equal(backlogSinceMs({ nowMs, lastSyncAt: nowMs - 48 * 3600 * 1000 }),
    nowMs - 24 * 3600 * 1000);
  assert.equal(makeClockChecker({ now: () => 1000, monoNow: () => 500,
    thresholdMs: 5000 })(), false);
  const hits = [];
  let failFirst = true;
  const server = http.createServer(async (req, res) => {
    const u = new URL(req.url, "http://127.0.0.1");
    if (u.pathname === "/mcp/wake/backlog") {
      hits.push(Object.fromEntries(u.searchParams.entries()));
      if (failFirst) {
        failFirst = false;
        res.writeHead(503, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: false, error: "temporary" }));
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, v: 1, epoch: "e1",
        last_event_id: "e1-9", items: [] }));
      return;
    }
    res.writeHead(404, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: false, error: "not_found" }));
  });
  const port = await listen(server);
  const { client } = setupClient(`http://127.0.0.1:${port}`, {
    now: () => nowMs, options: { backlogLimit: 50 },
  });
  try {
    client.lastSyncAt = nowMs - 30 * 60 * 1000;
    await client.syncBacklog();
    assert.equal(client.needBacklog, true);
    assert.equal(client.backlogRetries, 1);
    await waitFor(() => hits.length >= 2, 1500, 10);
    await waitFor(() => client.needBacklog === false && client.backlogRetries === 0,
      1500, 10, "backlog retry settled");
    assert.equal(client.needBacklog, false);
    assert.equal(client.backlogRetries, 0);
    assert.equal(hits[0].since, new Date(nowMs - 30 * 60 * 1000).toISOString());
    assert.equal(hits[0].limit, "50");
  } finally {
    client.close();
    await closeServer(server);
  }
});

test("V-2-2 AGY H6: conflict probe/bindManual/auto_bind 加席均置 backlog + syncBacklog", async () => {
  const { client } = setupClient("http://127.0.0.1:1", {});
  let syncs = 0;
  try {
    client.seatsState.set(`s1@${NS}`, "conflict");
    client.leaseRequest = async () => ({ status: 200, json: { ok: true, v: 1,
      lease_id: ID1, ttl_s: 5, heartbeat_s: 1, epoch: "e1",
      seats: [{ id: "s1", ns: NS, state: "active" }] } });
    client.applyLease = () => true;
    client.abortStream = () => {};
    client.openStream = () => {};
    client.syncBacklog = async () => { syncs += 1; };
    client.needBacklog = false;
    await probeOneConflict(client, `s1@${NS}`);
    assert.equal(client.needBacklog, true);
    assert.equal(syncs, 1);
  } finally { client.close(); }

  const b = setupClient("http://127.0.0.1:1", {}).client;
  let bSyncs = 0;
  try {
    b.leaseRequest = async () => ({ status: 200, json: { ok: true, v: 1,
      lease_id: ID1, ttl_s: 5, heartbeat_s: 1, epoch: "e1",
      seats: [{ id: "s1", ns: NS, state: "active" },
        { id: "s2", ns: NS, state: "active" }] } });
    b.applyLease = () => true;
    b.abortStream = () => {};
    b.openStream = () => {};
    b.syncBacklog = async () => { bSyncs += 1; };
    b.needBacklog = false;
    const out = await bindManual(b, { seat: `s2@${NS}`, conversationId: "conv-2" });
    assert.equal(out.status, 200);
    assert.equal(b.needBacklog, true);
    assert.equal(bSyncs, 1);
  } finally { b.close(); }

  const a = setupClient("http://127.0.0.1:1", {}).client;
  let aSyncs = 0;
  try {
    a.syncBacklog = async () => { aSyncs += 1; };
    a.needBacklog = false;
    await runAutoBind(a, { seatKey: `s1@${NS}`, conversationId: "conv-new",
      configEpoch: a.configEpoch });
    assert.equal(a.needBacklog, true);
    assert.equal(aSyncs, 1);
  } finally { a.close(); }
});

test("V-2-4 AGY WakeDiag 白名单/脱敏/cap 与 status 旧键+新键", () => {
  const diag = new WakeDiag({ cap: DIAG_CAP,
    redact: (text) => redactDiagText(text, [TOKEN]) });
  const e = diag.push({
    type: "probe", seat: TOK64, msg_id_prefix: TOKEN,
    code: `body=${TOKEN} prompt=SECRET http://evil.example/p ${TOK64}`,
    elapsed_ms: 9.4, body: "SECRET-BODY", url: "http://evil.example/x",
    umo: "user:full-umo",
  });
  assert.deepEqual(Object.keys(e).sort(),
    ["code", "elapsed_ms", "msg_id_prefix", "seat", "ts", "type"]);
  assert.equal(e.elapsed_ms, 9);
  const se = JSON.stringify(e);
  for (const bad of [TOKEN, TOK64, "SECRET-BODY", "PROMPT", "evil.example",
    "full-umo"]) assert.equal(se.includes(bad), false);
  const parsed = diag.pushLogLine(
    `send_timeout seat=s1 body=SECRET-BODY prompt=SECRET url=http://evil ${TOKEN} code=timeout elapsed_ms=12`);
  assert.equal(parsed.type, "send_timeout");
  assert.equal(parsed.elapsed_ms, 12);
  const sp = JSON.stringify(parsed);
  for (const bad of [TOKEN, "SECRET-BODY", "SECRET", "evil"]) {
    assert.equal(sp.includes(bad), false);
  }
  for (let i = 0; i < 100; i += 1) diag.push({ type: "t", code: String(i) });
  assert.equal(diag.snapshot().length, DIAG_CAP);
  const stats = diag.stats();
  assert.deepEqual(Object.keys(stats).sort(),
    ["backlog_retries", "clock_jumps", "recent_events", "send_timeouts"]);
  diag.bump("clockJumps"); diag.bump("backlogRetries"); diag.bump("sendTimeouts");
  assert.equal(diag.stats().clock_jumps, 1);
  assert.equal(diag.stats().backlog_retries, 1);
  assert.equal(diag.stats().send_timeouts, 1);
  assert.equal(redactDiagText(`x ${TOKEN} ${TOK64}`, [TOKEN]).includes(TOKEN), false);

  let mono = 5000;
  const { client } = setupClient("http://127.0.0.1:1", {
    monoNow: () => mono,
  });
  try {
    client.streamAbort = {};
    client.state = "connected";
    client.streamConnectedAt = "2026-12-21T00:00:00.000Z";
    client.lastStreamDataAt = 3000;
    client.streamReconnects = 2;
    client.diagEvent("send_timeout", { seat: `s1@${NS}`, code: "send_timeout",
      elapsed_ms: 15, body: "SECRET-BODY", url: "http://evil.example" });
    client.logLine(`deliver seat=s1 body=SECRET-BODY prompt=SECRET ${TOKEN}`);
    const st = buildStatus(client);
    for (const key of ["ok", "configured", "connected", "state", "url",
      "token_id", "machine", "lease_id", "epoch", "last_error", "seats",
      "credentialsReady", "credentialsSource", "warnings", "stream", "diag"]) {
      assert.ok(Object.hasOwn(st, key), `缺键 ${key}`);
    }
    assert.equal(st.stream.state, "connected");
    assert.equal(st.stream.connected_at, "2026-12-21T00:00:00.000Z");
    assert.equal(st.stream.last_data_age_s, 2);
    assert.equal(st.stream.reconnect_attempts, 2);
    const seat = st.seats[`s1@${NS}`];
    for (const key of ["sessionId", "conversationId", "waitIdle", "leaseState",
      "gateState", "pendingCount", "inflight", "last_deliver_at",
      "last_deliver_error"]) assert.ok(Object.hasOwn(seat, key), `席位缺键 ${key}`);
    const text = JSON.stringify(st);
    for (const bad of [TOKEN, TOK64, "SECRET-BODY", "PROMPT", "evil.example",
      "full-umo"]) assert.equal(text.includes(bad), false);
  } finally { client.close(); }
});

test("V-2-3 AGY H3 IdleGate: inflight 零 0ms 自旋 + 单调时钟回拨保护 + status", async () => {
  let release;
  let calls = 0;
  const gate = new SeatGate({
    seat: "s1",
    probe: async () => ({ state: "idle" }),
    dispatch: () => {
      calls += 1;
      if (calls === 1) return new Promise((resolve) => { release = resolve; });
      return Promise.resolve({ ok: true, mode: "direct" });
    },
    timings: { pollIntervalMs: 1, idleSettleMs: 1, postPushCooldownMs: 0,
      queuedCooldownMs: 0, errorCooldownMs: 1, logIntervalMs: 1000,
      waitIdleTimeoutMs: 1000 },
    log: () => {},
  });
  const origSetTimeout = globalThis.setTimeout;
  try {
    gate.enqueue({ msg_id: "m1", prompt: "a" });
    await waitFor(() => calls === 1);
    let zero = 0;
    globalThis.setTimeout = (fn, ms, ...args) => {
      if ((Number(ms) || 0) === 0) zero += 1;
      return origSetTimeout(fn, ms, ...args);
    };
    for (let i = 0; i < 40; i += 1) gate.enqueue({ msg_id: `p${i}`, prompt: "x" });
    await wait(35); // negative settle window: any 0ms spin timer would fire here
    assert.equal(gate.inflight, true);
    assert.equal(zero, 0);
    assert.equal(gate.status().inflight, true);
    assert.equal(gate.status().pendingCount, 40);
    globalThis.setTimeout = origSetTimeout;
    release({ ok: true, mode: "direct" });
    await waitFor(() => gate.pending.length === 0 && gate.inflight === false);
    assert.ok(gate.lastDeliverAt);
  } finally {
    globalThis.setTimeout = origSetTimeout;
    gate.dispose();
  }

  let wall = 100000;
  let mono = 0;
  let dispatched = 0;
  const gateMono = new SeatGate({
    seat: "s2",
    probe: async () => ({ state: "busy" }),
    dispatch: async () => { dispatched += 1; return { ok: true, mode: "direct" }; },
    timings: { pollIntervalMs: 1000, idleSettleMs: 5, postPushCooldownMs: 0,
      queuedCooldownMs: 0, errorCooldownMs: 100, waitIdleTimeoutMs: 100000,
      logIntervalMs: 100000 },
    now: () => wall, monoNow: () => mono, log: () => {},
  });
  try {
    gateMono.enqueue({ msg_id: "m", prompt: "x" });
    await waitFor(() => gateMono.busySince === 0);
    wall = -99999;
    mono += 10;
    assert.equal(gateMono.status().gateState, "busy");
    assert.equal(gateMono.busySince, 0);
  } finally { gateMono.dispose(); }

  let wall2 = 100000;
  const gateBack = new SeatGate({
    seat: "s3",
    probe: async () => ({ state: "busy" }),
    dispatch: async () => ({ ok: true, mode: "direct" }),
    timings: { pollIntervalMs: 1000, idleSettleMs: 5, postPushCooldownMs: 0,
      queuedCooldownMs: 0, errorCooldownMs: 100, waitIdleTimeoutMs: 100000,
      logIntervalMs: 100000 },
    now: () => wall2, log: () => {},
  });
  try {
    gateBack.enqueue({ msg_id: "b", prompt: "x" });
    await waitFor(() => gateBack.busySince === 100000);
    wall2 = 500;
    gateBack.status();
    assert.equal(gateBack.busySince, null);
    assert.equal(gateBack.lastProbeAt, null);
    gateBack.dispose();
  } finally { gateBack.dispose(); }
});
