// 批52 T2：后台保活/抗抖/诊断单测（V-2-1..V-2-4：openSse 挂起、H1/H2/H3/H4/H6/H10、
// 迟到 resolve、白名单脱敏状态与本地桥超时）。
import test, { after } from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import path from "node:path";
import { activate, deactivate } from "../index.js";
import {
  openSse, validateCloudConfig, writeCloudConfigAtomic,
} from "../lib/config.js";
import { CloudClient } from "../lib/cloud_sse.js";
import { buildCloudStatus, disabledCloudStatus } from "../lib/cloud_status.js";
import { probeOneConflict } from "../lib/conflict_probe.js";
import { createDeliver, withTimeout } from "../lib/deliver.js";
import { SeatGate } from "../lib/idle_gate.js";
import {
  DIAG_CAP, WakeDiag, backlogSinceMs, makeClockChecker, redactDiagText,
} from "../lib/wake_health.js";
import { NS, TOKEN, TOK64, ID1, wait, waitFor, tmpDir, cleanupTmpDirs, listen, closeServer, readBody, setupClient } from "./keepalive_helpers.mjs";
after(cleanupTmpDirs);
test("V-2-1 openSse: 挂起建连/挂起非200响应体均按 connectTimeoutMs 结束", async () => {
  const sockets = [];
  const hang = net.createServer((s) => sockets.push(s));
  const port = await listen(hang);
  try {
    const started = performance.now();
    const r = await openSse(`http://127.0.0.1:${port}/stream`, {
      connectTimeoutMs: 80, idleTimeoutMs: 5000,
    });
    assert.equal(r.endedBy, "connect_timeout");
    assert.ok(performance.now() - started < 1500, "挂起建连应在 connectTimeoutMs 附近结束");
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
    const started = performance.now();
    const r = await openSse(`http://127.0.0.1:${port2}/stream`, {
      connectTimeoutMs: 80, idleTimeoutMs: 5000,
    });
    assert.equal(r.endedBy, "connect_timeout");
    assert.ok(performance.now() - started < 1500, "挂起 500 响应体应由 connectTimeoutMs 销毁");
  } finally {
    await closeServer(hanging500);
  }
});
test("V-2-1 openSse: socket KeepAlive(true,30000) 与原始字节 onActivity（含 : ping）", async () => {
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
    await waitFor(() => keepAliveArgs !== null, 1000, 5, "http socket keepAlive args");
    ac.abort();
    const r = await p;
    assert.equal(r.endedBy, "abort");
    assert.deepEqual(keepAliveArgs, [true, 30000]);
  } finally {
    http.request = origRequest;
  }
  const chunks = [];
  const server = http.createServer((req, res) => {
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.write(": ping\n\n");
    const iv = setInterval(() => res.write(": ping\n\n"), 20);
    res.on("close", () => clearInterval(iv));
  });
  const port = await listen(server);
  const ac = new AbortController();
  let ended = null;
  try {
    const p = openSse(`http://127.0.0.1:${port}/stream`, {
      signal: ac.signal, idleTimeoutMs: 90, connectTimeoutMs: 500,
      onActivity: (n) => chunks.push(n),
    });
    p.then((r) => { ended = r; });
    await waitFor(() => chunks.length >= 5, 1000, 5, "onActivity ping chunks");
    assert.equal(ended, null, "持续 : ping 原始字节不应误触发 idle");
    assert.ok(chunks.length >= 5, "onActivity 应收到原始 ping 字节");
    ac.abort();
    const r = await p;
    assert.equal(r.endedBy, "abort");
  } finally {
    ac.abort();
    await closeServer(server);
  }
});

test("V-2-1 云端客户端: 挂起 stream 由 connectTimeout 退避重连（不永久卡死）", async () => {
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
      return; // 故意不回响应头
    }
    res.writeHead(404, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: false, error: "not_found" }));
  });
  const port = await listen(server);
  const dir = tmpDir();
  const cloudFile = path.join(dir, "cloud.json");
  writeCloudConfigAtomic(cloudFile, {
    version: 1, url: `http://127.0.0.1:${port}`, token: TOKEN, machine: "m1",
    seats: { [`s1@${NS}`]: { sessionId: "conv-1", waitIdle: true, waitIdleTimeoutS: 300 } },
  });
  const client = new CloudClient({
    ctx: {}, bridgeToken: "b".repeat(32), cloudConfigFile: cloudFile,
    options: {
      connectTimeoutMs: 60, reconnectBaseMs: 10, reconnectMaxMs: 20,
      reconnectJitter: 0, requestTimeoutMs: 300, sseIdleTimeoutMs: 300,
      heartbeatFallbackMs: 1000,
    },
    log: () => {}, probe: async () => ({ state: "idle" }),
    deliver: async () => ({ ok: true, mode: "direct" }),
  });
  try {
    client.start();
    await waitFor(() => streamHits >= 2, 2500, 10);
    assert.ok(client.streamReconnects >= 1, "重连应计入 streamReconnects");
    const diag = client.diag.stats();
    assert.ok(diag.recent_events.some((e) => e.type === "stream_end"
      && e.code === "connect_timeout"), "诊断环应记录 connect_timeout");
  } finally {
    client.close();
    await closeServer(server);
  }
});

test("V-2-2 H10/黑洞: : ping 刷新活性不误判，静默超阈值判 stale", async () => {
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
    await waitFor(() => client.state === "connected", 2000, 10, "stream connected");
    await waitFor(() => mono > 150, 1500, 10, "mono clock past stale threshold");
    assert.ok(mono > 150, "测试应已越过 stale 阈值");
    assert.equal(client.streamIsStale(), false, "ping 原始字节应刷新 lastStreamDataAt");
    assert.ok(client.lastStreamDataAt > 100, "lastStreamDataAt 应随 ping 前进");
    pingOn = false;
    await waitFor(() => client.streamIsStale(), 1500, 10, "stream stale after silence");
    assert.equal(client.streamIsStale(), true, "静默超阈值应判 stale");
  } finally {
    clearInterval(tick);
    client.close();
    await closeServer(server);
  }
});

test("V-2-2 时钟跳变/H1/H4: 跳变重建、非 abort 断流置 backlog、TTL 过期同 ID 置 backlog、renew 401 重连", async () => {
  let wall = 100000;
  let mono = 1000;
  const { client } = setupClient("http://127.0.0.1:1", {
    now: () => wall, monoNow: () => mono,
    options: { clockJumpThresholdMs: 5000, reconnectMaxMs: 777 },
  });
  let aborts = 0;
  let opens = 0;
  let reconnects = [];
  client.abortStream = () => { aborts += 1; };
  client.openStream = () => { opens += 1; };
  client.scheduleHeartbeat = () => {};
  client.scheduleReconnect = (d) => reconnects.push(d);
  client.leaseRequest = async () => ({ status: 500, error: "temporary" });
  try {
    wall += 100; mono += 100;
    await client.renewLease();
    assert.equal(client.diag.stats().clock_jumps, 0);
    wall -= 10000; mono += 100;
    await client.renewLease();
    assert.equal(client.diag.stats().clock_jumps, 1);
    assert.equal(client.needBacklog, true);
    assert.ok(aborts >= 1 && opens >= 1, "时钟跳变应重建 SSE 流");
    assert.ok(client.diag.snapshot().some((e) => e.type === "clock_jump"));
  } finally {
    client.close();
  }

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
  } finally {
    c2.close();
  }

  const c3 = setupClient("http://127.0.0.1:1", { options: { reconnectMaxMs: 88 } }).client;
  try {
    c3.needBacklog = false;
    c3.scheduleReconnect = () => {};
    c3.onStreamEnd({ endedBy: "eof" });
    assert.equal(c3.needBacklog, true);
    assert.ok(c3.diag.snapshot().some((e) => e.type === "stream_end"));
    c3.needBacklog = false;
    c3.onStreamEnd({ endedBy: "abort" });
    assert.equal(c3.needBacklog, false, "abort 不应置 backlog");
    c3.onStreamEnd({ endedBy: "replaced" });
    assert.equal(c3.needBacklog, false, "replaced 不应置 backlog");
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
    assert.equal(c4.needBacklog, true, "距上次续租超过 ttlMs 必须置 backlog");
  } finally { c4.close(); }

  const c5 = setupClient("http://127.0.0.1:1", {}).client;
  let heartbeats = 0;
  let conflicts = 0;
  c5.seatsState.set(`s1@${NS}`, "conflict");
  c5.scheduleHeartbeat = () => { heartbeats += 1; };
  c5.scheduleConflictProbe = () => { conflicts += 1; };
  c5.leaseRequest = async () => { throw new Error("不应在空活跃席时续租"); };
  try {
    await c5.renewLease();
    assert.equal(heartbeats, 1, "空活跃席应继续心跳排程");
    assert.equal(conflicts, 1, "存在 conflict 席应继续冲突探针");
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
    c6.leaseRequest = async () => ({ status: 200, json: { ok: true, v: 1,
      lease_id: ID1, ttl_s: 5, heartbeat_s: 1, epoch: "e1",
      seats: [{ id: "s1", ns: NS, state: "active" }] } });
    await c6.renewLease();
    assert.equal(c6.needBacklog, true);
    assert.equal(opens6, 1, "续租 200 但流静默应重建");
    assert.ok(c6.diag.snapshot().some((e) => e.type === "stream_rebuild"));
  } finally { c6.close(); }
});

test("V-2-2 H2: backlog since 有界（>10min 补收 / 24h 上限）且非 200 退避重试", async () => {
  const nowMs = 1_700_000_000_000;
  assert.equal(backlogSinceMs({ nowMs, lastSyncAt: null }),
    nowMs - 600000);
  assert.equal(backlogSinceMs({ nowMs, lastSyncAt: nowMs - 30 * 60 * 1000 }),
    nowMs - 30 * 60 * 1000);
  assert.equal(backlogSinceMs({ nowMs, lastSyncAt: nowMs - 48 * 3600 * 1000 }),
    nowMs - 24 * 3600 * 1000);
  assert.equal(backlogSinceMs({ nowMs, lastSyncAt: nowMs - 60 * 1000 }),
    nowMs - 600000);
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
    assert.equal(client.needBacklog, true, "503 后必须保留 needBacklog");
    assert.equal(client.backlogRetries, 1);
    await waitFor(() => hits.length >= 2, 1500, 10);
    await waitFor(() => client.needBacklog === false && client.backlogRetries === 0, 1000, 5, "backlog retry recovered");
    assert.equal(client.needBacklog, false);
    assert.equal(client.backlogRetries, 0);
    assert.equal(hits[0].since, new Date(nowMs - 30 * 60 * 1000).toISOString());
    assert.equal(hits[0].limit, "50");
  } finally {
    client.close();
    await closeServer(server);
  }
});

test("V-2-2 H6: conflict probe 同租约重获也强制 backlog + syncBacklog", async () => {
  const { client } = setupClient("http://127.0.0.1:1", {});
  let syncs = 0;
  try {
    client.seatsState.set(`s1@${NS}`, "conflict");
    client.lease = { leaseId: ID1, epoch: "e1", seats: new Set([`s1@${NS}`]),
      ttlMs: 5000, heartbeatMs: 1000, lastRenewAt: Date.now() };
    client.leaseRequest = async () => ({ status: 200, json: { ok: true, v: 1,
      lease_id: ID1, ttl_s: 5, heartbeat_s: 1, epoch: "e1",
      seats: [{ id: "s1", ns: NS, state: "active" }] } });
    client.applyLease = (res) => {
      client.lease.epoch = res.json.epoch;
      client.seatsState.set(`s1@${NS}`, "active");
      return true;
    };
    client.abortStream = () => {};
    client.openStream = () => {};
    client.syncBacklog = async () => { syncs += 1; };
    client.needBacklog = false;
    await probeOneConflict(client, `s1@${NS}`);
    assert.equal(client.needBacklog, true);
    assert.equal(syncs, 1);
  } finally { client.close(); }
});

test("V-2-2 H6: auto_bind 本地活跃租约加席也置 backlog + syncBacklog", async () => {
  const { client, cloudFile } = setupClient("http://127.0.0.1:1", {});
  let syncs = 0;
  try {
    client.probeFn = async () => ({ state: "missing" });
    client.syncBacklog = async () => { syncs += 1; };
    client.seatInActiveLease = () => true;
    client.lease.seats = new Set([`s1@${NS}`]);
    client.seatsState.set(`s1@${NS}`, "active");
    client.needBacklog = false;
    await client.processAutoBind({ seatKey: `s1@${NS}`, sessionId: "conv-new",
      configEpoch: client.configEpoch });
    assert.equal(client.needBacklog, true);
    assert.equal(syncs, 1);
    assert.equal(JSON.parse(fs.readFileSync(cloudFile, "utf8")).seats[`s1@${NS}`]
      .sessionId, "conv-new");
  } finally { client.close(); }
});

test("V-2-4 WakeDiag 白名单/双 Token+64hex 脱敏/环 cap=64", () => {
  const diag = new WakeDiag({ cap: DIAG_CAP,
    redact: (text) => redactDiagText(text, [TOKEN]) });
  const e = diag.push({
    type: "probe", seat: TOK64, msg_id_prefix: TOKEN,
    code: `body=${TOKEN} prompt=SECRET http://evil.example ${TOK64}`,
    elapsed_ms: 12.6, body: "SECRET-BODY", prompt: "PROMPT-SECRET",
    url: "http://evil.example/private", umo: "user:full-umo",
  });
  assert.deepEqual(Object.keys(e).sort(),
    ["code", "elapsed_ms", "msg_id_prefix", "seat", "ts", "type"]);
  assert.equal(e.elapsed_ms, 13);
  const serialized = JSON.stringify(e);
  for (const bad of [TOKEN, TOK64, "SECRET-BODY", "PROMPT-SECRET",
    "evil.example", "full-umo"]) assert.equal(serialized.includes(bad), false);
  const parsed = diag.pushLogLine(
    `send_timeout seat=s1 body=SECRET-BODY prompt=SECRET url=http://evil ${TOKEN} code=send_timeout elapsed_ms=44`);
  assert.equal(parsed.type, "send_timeout");
  assert.equal(parsed.seat, "s1");
  assert.equal(parsed.code, "send_timeout");
  assert.equal(parsed.elapsed_ms, 44);
  const pl = JSON.stringify(parsed);
  for (const bad of [TOKEN, "SECRET-BODY", "SECRET", "evil"]) {
    assert.equal(pl.includes(bad), false);
  }
  for (let i = 0; i < 100; i += 1) diag.push({ type: "t", code: String(i) });
  assert.equal(diag.snapshot().length, DIAG_CAP);
  const stats = diag.stats();
  assert.deepEqual(Object.keys(stats).sort(),
    ["backlog_retries", "clock_jumps", "recent_events", "send_timeouts"]);
  assert.equal(stats.recent_events.length, DIAG_CAP);
  diag.bump("clockJumps"); diag.bump("backlogRetries"); diag.bump("sendTimeouts");
  assert.deepEqual(
    { c: diag.stats().clock_jumps, b: diag.stats().backlog_retries,
      s: diag.stats().send_timeouts }, { c: 1, b: 1, s: 1 });
  assert.equal(redactDiagText(`x ${TOKEN} ${TOK64}`, [TOKEN]).includes(TOKEN), false);
});

test("V-2-4 /cloud/status: 保留旧键 + stream/diag/席位新键 + 全链路脱敏", () => {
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
    const st = buildCloudStatus(client);
    for (const key of ["ok", "configured", "connected", "state", "url",
      "token_id", "machine", "lease_id", "epoch", "last_error", "seats",
      "stream", "diag"]) assert.ok(Object.hasOwn(st, key), `缺键 ${key}`);
    assert.equal(st.stream.state, "connected");
    assert.equal(st.stream.connected_at, "2026-12-21T00:00:00.000Z");
    assert.equal(st.stream.last_data_age_s, 2);
    assert.equal(st.stream.reconnect_attempts, 2);
    assert.deepEqual(Object.keys(st.diag).sort(),
      ["backlog_retries", "clock_jumps", "recent_events", "send_timeouts"]);
    const seat = st.seats[`s1@${NS}`];
    for (const key of ["sessionId", "waitIdle", "leaseState", "gateState",
      "pendingCount", "inflight", "last_deliver_at", "last_deliver_error"]) {
      assert.ok(Object.hasOwn(seat, key), `席位缺键 ${key}`);
    }
    const text = JSON.stringify(st);
    for (const bad of [TOKEN, TOK64, "SECRET-BODY", "PROMPT", "evil.example"]) {
      assert.equal(text.includes(bad), false);
    }
    const dis = disabledCloudStatus();
    assert.equal(dis.configured, false);
    assert.equal(dis.stream.state, "disabled");
    assert.deepEqual(dis.diag,
      { clock_jumps: 0, backlog_retries: 0, send_timeouts: 0, recent_events: [] });
  } finally { client.close(); }
});

test("V-2-3 deliver: sendToSession 超时/迟到 resolve 幂等 ack/requestId 固化", async () => {
  const item = { msg_id: "1".repeat(32), prompt: "hello", kind: "message" };
  let resolver;
  const calls = [];
  const acks = [];
  const bumps = [];
  const events = [];
  const removed = [];
  const cloud = {
    config: { seats: { [`s1@${NS}`]: { sessionId: "conv-1" } } },
    options: { sendTimeoutMs: 25 },
    diag: { bump: (k) => bumps.push(k) },
    diagEvent: (type, fields) => events.push({ type, ...fields }),
    logLine: () => {},
    ack: async (seatKey, it, delivery) => acks.push({ seatKey, it, delivery }),
    gates: new Map([[`s1@${NS}`, { removePending: (ids) => removed.push([...ids]) }]]),
  };
  const ctx = { sessions: { sendToSession: (input) => {
    calls.push(input);
    return new Promise((resolve) => { resolver = resolve; });
  } } };
  const deliverer = createDeliver({ getCtx: () => ctx, getCloud: () => cloud,
    options: { sendTimeoutMs: 25 } });
  try {
    const t0 = performance.now();
    const r1 = await deliverer.deliver(`s1@${NS}`, [item]);
    assert.deepEqual(r1, { ok: false, error: "send_timeout" });
    assert.ok(performance.now() - t0 >= 20);
    assert.equal(calls[0].requestId, item.msg_id);
    assert.ok(bumps.includes("sendTimeouts"));
    assert.ok(events.some((e) => e.type === "send_timeout"));
    assert.equal(deliverer.uncertain.size, 1);
    resolver({ admission: "accepted", delivery: "start_now" });
    await waitFor(() => acks.length === 1 && events.some((e) => e.type === "send_late_ok"), 1000, 5, "late ack processed");
    assert.equal(acks.length, 1);
    assert.equal(acks[0].it.msg_id, item.msg_id);
    assert.equal(acks[0].delivery, "direct");
    assert.deepEqual(removed.flat(), [`local:${item.msg_id}`]);
    assert.ok(events.some((e) => e.type === "send_late_ok"));
    assert.equal(deliverer.uncertain.size, 0);
    // 已迟到 ack 的项再次返回时不再重复 ack
    ctx.sessions.sendToSession = () => Promise.resolve({
      admission: "accepted", delivery: "start_now",
    });
    const r2 = await deliverer.deliver(`s1@${NS}`, [item]);
    assert.equal(r2.ok, true);
    assert.deepEqual(r2.ackItems, []);
    assert.equal(acks.length, 1, "重复投递不得重复 ack");
  } finally { deliverer.dispose(); }
  // 迟到 reject -> send_late_err；无 ack
  const rejEvents = [];
  const rejAcks = [];
  let rejectPending;
  const cloud2 = {
    config: { seats: { [`s1@${NS}`]: { sessionId: "conv-1" } } },
    options: { sendTimeoutMs: 20 },
    diag: { bump: () => {} },
    diagEvent: (type, fields) => rejEvents.push({ type, ...fields }),
    logLine: () => {},
    ack: async (...args) => rejAcks.push(args),
    gates: new Map(),
  };
  const ctx2 = { sessions: { sendToSession: () => new Promise((_, reject) => {
    rejectPending = reject;
  }) } };
  const d2 = createDeliver({ getCtx: () => ctx2, getCloud: () => cloud2,
    options: { sendTimeoutMs: 20 } });
  try {
    const r = await d2.deliver(`s1@${NS}`, [{ msg_id: "2".repeat(32), prompt: "x" }]);
    assert.equal(r.error, "send_timeout");
    rejectPending(Object.assign(new Error("no"), { code: "not-granted" }));
    await waitFor(() => rejEvents.some((e) => e.type === "send_late_err" && e.code === "not-granted"), 1000, 5, "late reject processed");
    assert.equal(rejAcks.length, 0);
    assert.ok(rejEvents.some((e) => e.type === "send_late_err"
      && e.code === "not-granted"));
  } finally { d2.dispose(); }
  // 无合法 msg_id 时 requestId 固化且重试复用
  const reqIds = [];
  let resolveFirst;
  let callNo = 0;
  const cloud3 = {
    config: { seats: { [`s1@${NS}`]: { sessionId: "conv-1" } } },
    options: { sendTimeoutMs: 20 },
    diag: { bump: () => {} }, diagEvent: () => {}, logLine: () => {},
    ack: async () => {}, gates: new Map(),
  };
  const ctx3 = { sessions: { sendToSession: (input) => {
    reqIds.push(input.requestId);
    callNo += 1;
    if (callNo === 1) return new Promise((resolve) => { resolveFirst = resolve; });
    return Promise.resolve({ admission: "accepted", delivery: "queued" });
  } } };
  const d3 = createDeliver({ getCtx: () => ctx3, getCloud: () => cloud3,
    options: { sendTimeoutMs: 20 } });
  const anon = { prompt: "anon", kind: "message" };
  try {
    const r1 = await d3.deliver(`s1@${NS}`, [anon]);
    assert.equal(r1.error, "send_timeout");
    const r2 = await d3.deliver(`s1@${NS}`, [anon]);
    assert.equal(r2.ok, true);
    assert.equal(reqIds.length, 2);
    assert.match(reqIds[0], /^[0-9a-f]{32}$/);
    assert.equal(reqIds[1], reqIds[0], "同批次对象重试必须复用 requestId");
    resolveFirst({ admission: "not-accepted", delivery: "rejected" });
    await wait(10); // tiny settle: allow late reject observer to run before dispose
  } finally { d3.dispose(); }
  assert.equal((await withTimeout(Promise.resolve("v"), 50)).value, "v");
  const to = await withTimeout(new Promise(() => {}), 15);
  assert.equal(to.timedOut, true);
});

test("V-2-3 H3 IdleGate: inflight 期间零 0ms 定时器自旋 + 墙钟回拨复位 + status 字段", async () => {
  let release;
  let calls = 0;
  const gate = new SeatGate({
    seat: "s1",
    probe: async () => ({ state: "idle" }),
    dispatch: (batch) => {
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
    for (let i = 0; i < 60; i += 1) {
      gate.enqueue({ msg_id: `p${i}`, prompt: "x" });
    }
    await wait(40); // negative settle window: any 0ms spin timer would fire here
    assert.equal(gate.inflight, true);
    assert.equal(zero, 0, "inflight=true 时 kick/pump 不得调度 0ms 定时器");
    const st = gate.status();
    assert.equal(st.inflight, true);
    assert.equal(st.pendingCount, 60);
    globalThis.setTimeout = origSetTimeout;
    release({ ok: true, mode: "direct" });
    await waitFor(() => gate.pending.length === 0 && gate.inflight === false);
    assert.equal(gate.lastDeliverError, null);
    assert.ok(gate.lastDeliverAt);
  } finally {
    globalThis.setTimeout = origSetTimeout;
    gate.dispose();
  }
  let dispatched2 = 0;
  let wall2 = 100000;
  const gate2 = new SeatGate({
    seat: "s2",
    probe: async () => ({ state: "busy" }),
    dispatch: async () => { dispatched2 += 1; return { ok: true, mode: "direct" }; },
    timings: { pollIntervalMs: 1000, idleSettleMs: 5, postPushCooldownMs: 0,
      queuedCooldownMs: 0, errorCooldownMs: 100, waitIdleTimeoutMs: 100000,
      logIntervalMs: 100000 },
    now: () => wall2,
    log: () => {},
  });
  try {
    gate2.enqueue({ msg_id: "b", prompt: "x" });
    await waitFor(() => gate2.busySince === 100000);
    wall2 = 500;
    gate2.status();
    assert.equal(gate2.busySince, null, "回拨应复位 busy 计时");
    assert.equal(gate2.lastProbeAt, null);
    assert.equal(gate2.cooldownUntil, 0);
    gate2.probe = async () => ({ state: "idle" });
    gate2.enqueue({ msg_id: "c", prompt: "y" });
    await waitFor(() => dispatched2 >= 1);
  } finally { gate2.dispose(); }
  let wall = 100000;
  let mono = 0;
  const gateMono = new SeatGate({
    seat: "s3",
    probe: async () => ({ state: "busy" }),
    dispatch: async () => ({ ok: true, mode: "direct" }),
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
    const st = gateMono.status();
    assert.equal(st.gateState, "busy", "单调时钟应不受墙钟回拨影响");
    assert.equal(gateMono.busySince, 0);
  } finally { gateMono.dispose(); }

  const gate3 = new SeatGate({
    seat: "s4",
    probe: async () => ({ state: "idle" }),
    dispatch: async () => ({ ok: false, error: "send_timeout" }),
    timings: { pollIntervalMs: 1, idleSettleMs: 1, postPushCooldownMs: 0,
      queuedCooldownMs: 0, errorCooldownMs: 200, waitIdleTimeoutMs: 1000,
      logIntervalMs: 1000 },
    log: () => {},
  });
  try {
    gate3.enqueue({ msg_id: "z", prompt: "x" });
    await waitFor(() => gate3.lastDeliverError === "send_timeout");
    const st = gate3.status();
    assert.equal(st.lastDeliverError, "send_timeout");
    assert.ok(st.lastDeliverAt);
    assert.equal(st.inflight, false);
  } finally { gate3.dispose(); }
});
