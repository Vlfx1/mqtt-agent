// 批47 T2：自动切绑（D-2/D-3/D-4）、启动 forbidden 验活、connect 过滤、
// hook fail-open 与 SSE 字节上限单测（零三方依赖；真实 Node http mock 云端）。
import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { performance } from "node:perf_hooks";
import { fileURLToPath } from "node:url";

import { activate, deactivate } from "../index.js";
import { openSse, urlWarnings, isLoopbackHost } from "../lib/config.js";

const pluginDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const work = fs.mkdtempSync(path.join(os.tmpdir(), "zcode-auto-bind-"));
const home = path.join(work, "home");
const bridgeFile = path.join(home, ".mqtt-agent", "zcode-wake-bridge.json");
const cloudFile = path.join(work, "cloud.json");
const cloudToken = "b".repeat(64);
const ns = "b47ns";
const seat = (id, n = ns) => `${id}@${n}`;

function extError(code, message) {
  const err = new Error(message || code);
  err.code = code;
  return err;
}
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 4000, step = 10, label = "") {
  const started = performance.now();
  let lastError = null;
  for (;;) {
    try {
      const value = await fn();
      if (value) return value;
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

function mkCloud() {
  const st = {
    epoch: "e4700001", leaseId: null, leases: [], streams: [], requests: [],
    conflictSeat: null, seq: 0, backlog: [],
  };
  const server = http.createServer((req, res) => {
    const u = new URL(req.url, "http://127.0.0.1");
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => {
      let body = null;
      if (chunks.length) {
        try { body = JSON.parse(Buffer.concat(chunks).toString("utf8")); } catch { body = null; }
      }
      st.requests.push({ method: req.method, path: u.pathname, body });
      const json = (code, obj) => {
        res.writeHead(code, { "Content-Type": "application/json", "Cache-Control": "no-store" });
        res.end(JSON.stringify(obj));
      };
      if (req.headers.authorization !== `Bearer ${cloudToken}`) {
        json(401, { ok: false, error: "unauthorized" }); return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/lease") {
        st.leases.push(body || {});
        const seats = Array.isArray(body?.seats) ? body.seats : [];
        if (st.conflictSeat && seats.includes(st.conflictSeat) && body?.force !== true) {
          json(409, { ok: false, error: "lease_conflict", seat: st.conflictSeat,
            holder: "cloud-deadbeef", machine: "other", heartbeat_age_s: 3 });
          return;
        }
        const leaseId = body?.lease_id || crypto.randomBytes(16).toString("hex");
        st.leaseId = leaseId;
        json(200, {
          ok: true, v: 1, lease_id: leaseId, holder: `cloud-${leaseId.slice(0, 8)}`,
          machine: body?.machine || "m1", ttl_s: 5, heartbeat_s: 10, epoch: st.epoch,
          last_event_id: `${st.epoch}-0`,
          seats: seats.map((key) => {
            const at = key.indexOf("@");
            return { id: key.slice(0, at), ns: key.slice(at + 1), state: "active" };
          }),
          warnings: [], caps: ["ack", "group"],
        });
        return;
      }
      if (req.method === "GET" && u.pathname === "/mcp/wake/stream") {
        const leaseId = u.searchParams.get("lease_id");
        if (!st.leaseId || st.leaseId !== leaseId) {
          json(404, { ok: false, error: "unknown_lease" }); return;
        }
        res.writeHead(200, { "Content-Type": "text/event-stream; charset=utf-8",
          "Cache-Control": "no-store", "X-Accel-Buffering": "no" });
        const stream = { res, leaseId, heartbeat: null };
        st.streams.push(stream);
        res.write(`event: ready\ndata: ${JSON.stringify({ v: 1, epoch: st.epoch,
          lease_id: leaseId, resync_required: false, seats: [] })}\n\n`);
        // 周期心跳（100ms < sseIdleTimeoutMs=500）：避免长测期间被 idle 超时断流。
        stream.heartbeat = setInterval(() => {
          if (res.writableEnded || res.destroyed) return;
          try { res.write(": ping\n\n"); } catch { /* closed */ }
        }, 100);
        if (typeof stream.heartbeat.unref === "function") stream.heartbeat.unref();
        res.on("close", () => {
          if (stream.heartbeat) clearInterval(stream.heartbeat);
          const i = st.streams.indexOf(stream);
          if (i >= 0) st.streams.splice(i, 1);
        });
        return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/ack") {
        json(200, { ok: true, v: 1, acked: true, duplicate: false }); return;
      }
      if (req.method === "GET" && u.pathname === "/mcp/wake/backlog") {
        const sinceRaw = u.searchParams.get("since");
        const sinceMs = sinceRaw ? Date.parse(sinceRaw) : NaN;
        const items = st.backlog
          .filter((it) => !Number.isFinite(sinceMs) || it.at >= sinceMs)
          .map((it) => ({ ...it.data }));
        json(200, { ok: true, v: 1, epoch: st.epoch,
          last_event_id: `${st.epoch}-${st.seq}`, items });
        return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/offline") {
        json(200, { ok: true, v: 1, released: body?.seats || [] }); return;
      }
      json(404, { ok: false, error: "not_found" });
    });
  });
  function emit(event, data) {
    st.seq += 1;
    const line = `id: ${st.epoch}-${st.seq}\nevent: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
    // 事件先入 backlog，流尚未挂载/断线时由 /backlog 重放，避免丢事件。
    if (event === "message" || event === "group_message") {
      st.backlog.push({ event, data: { ...data }, at: Date.now() });
    }
    for (const s of [...st.streams]) {
      try { s.res.write(line); } catch { /* closed */ }
    }
  }
  function closeStreams() {
    for (const s of [...st.streams]) {
      if (s.heartbeat) clearInterval(s.heartbeat);
      try { s.res.destroy(); } catch { /* ignore */ }
    }
    st.streams = [];
  }
  return {
    st, server, emit, closeStreams,
    listen: () => new Promise((resolve) =>
      server.listen(0, "127.0.0.1", () => resolve(server.address().port))),
    close: () => new Promise((resolve) => {
      closeStreams();
      server.close(() => resolve());
    }),
  };
}

const cloud = mkCloud();
const port = await cloud.listen();
const cloudBase = `http://127.0.0.1:${port}`;

const sess = {
  status: new Map(), errors: new Map(), readCalls: [], sendCalls: [],
};
const ctx = {
  extension: { id: "zcode-mqtt-wake", version: "0.4.1", path: work, dataPath: work },
  sessions: {
    async readSession(input) {
      sess.readCalls.push({ ...input });
      if (sess.errors.has(input.sessionId)) throw sess.errors.get(input.sessionId);
      const status = sess.status.get(input.sessionId) || "idle";
      return { view: "summary", summary: { sessionId: input.sessionId, status } };
    },
    async sendToSession(input) {
      sess.sendCalls.push({ ...input });
      return { admission: "accepted", delivery: "start_now" };
    },
  },
};

// 启动前预置配置：ghost=forbidden（重试后 stale）、busy=internal（不得误杀）。
fs.mkdirSync(path.dirname(bridgeFile), { recursive: true });
fs.writeFileSync(cloudFile, JSON.stringify({
  version: 1, url: cloudBase, token: cloudToken, machine: "m1",
  seats: {
    [seat("s-live")]: { sessionId: "sess-live", waitIdle: true, waitIdleTimeoutS: 120 },
    [seat("s-ghost")]: { sessionId: "sess-ghost", waitIdle: true, waitIdleTimeoutS: 300 },
    [seat("s-busy")]: { sessionId: "sess-busy", waitIdle: false, waitIdleTimeoutS: 300 },
    [seat("s-dup", ns)]: { sessionId: "sess-dup1", waitIdle: true, waitIdleTimeoutS: 300 },
    [seat("s-dup", "otherns")]: { sessionId: "sess-dup2", waitIdle: true, waitIdleTimeoutS: 300 },
    [seat("s-conf")]: { sessionId: "sess-conf-old", waitIdle: true, waitIdleTimeoutS: 300 },
    [seat("s-stale")]: { sessionId: "sess-stale-old", waitIdle: true, waitIdleTimeoutS: 300 },
  },
}, null, 2));
sess.errors.set("sess-ghost", extError("forbidden", "Target is outside the trusted scope"));
sess.errors.set("sess-busy", extError("internal", "sessions.readSession failed"));
sess.errors.set("sess-conf-old", extError("forbidden", "Target is outside the trusted scope"));
sess.errors.set("sess-stale-old", extError("forbidden", "Target is outside the trusted scope"));

await activate(ctx, {
  bridgeFile, cloudConfigFile: cloudFile,
  cloudOptions: {
    pollIntervalMs: 10, idleSettleMs: 10, postPushCooldownMs: 5,
    queuedCooldownMs: 10, waitIdleTimeoutMs: 100, errorCooldownMs: 10,
    reconnectBaseMs: 10, reconnectMaxMs: 40, reconnectJitter: 0,
    sseIdleTimeoutMs: 500, requestTimeoutMs: 500, heartbeatFallbackMs: 10000,
    probeTimeoutMs: 200, verifyRetries: 2, verifyRetryMs: 5,
  },
});
const bridge = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
const bridgeBase = `http://127.0.0.1:${bridge.port}`;
const bridgeAuth = { Authorization: `Bearer ${bridge.token}` };

async function local(pathname, { method = "GET", headers = {}, body } = {}) {
  const opts = { method, headers: { ...bridgeAuth, ...headers } };
  if (body !== undefined) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const res = await fetch(bridgeBase + pathname, opts);
  const text = await res.text();
  let json = null;
  try { json = JSON.parse(text); } catch { /* non-JSON */ }
  return { status: res.status, json, text };
}
async function status() { return (await local("/cloud/status")).json; }
function configSeats() { return JSON.parse(fs.readFileSync(cloudFile, "utf8")).seats; }
function leaseCount() { return cloud.st.leases.length; }
async function streamReady() {
  return waitFor(async () => {
    const s = await status();
    return s.connected === true && s.stream?.state === "connected"
      && cloud.st.streams.length > 0;
  }, 4000, 10, "cloud stream handshake (connected && streams.length > 0)");
}
async function autoBindSkipCount(seatKey) {
  const s = await status();
  return (s.diag?.recent_events || [])
    .filter((e) => e.type === "auto_bind_skip" && e.seat === seatKey)
    .reduce((n, e) => n + (Number(e.count) || 1), 0);
}

function runHook(payload, envHome = home) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path.join(pluginDir, "hooks", "post-tool.mjs")], {
      env: { ...process.env, USERPROFILE: envHome, HOME: envHome },
      stdio: ["pipe", "pipe", "pipe"],
    });
    let out = "";
    let err = "";
    child.stdout.on("data", (c) => { out += c; });
    child.stderr.on("data", (c) => { err += c; });
    child.on("error", reject);
    child.on("close", (code) => resolve({ code, out, err }));
    child.stdin.end(JSON.stringify(payload));
  });
}

test("startup verify: forbidden retried -> stale excluded; internal not stale; full lease", async () => {
  await streamReady();
  const s = await status();
  assert.equal(s.seats[seat("s-ghost")].leaseState, "stale");
  assert.equal(s.seats[seat("s-ghost")].staleReason, "session_not_found");
  assert.equal(s.seats[seat("s-busy")].leaseState, "active");
  assert.equal(s.seats[seat("s-live")].leaseState, "active");
  assert.equal(sess.readCalls.filter((c) => c.sessionId === "sess-ghost").length, 3,
    "forbidden 应重试 1-2 次后确认 stale");
  assert.ok(configSeats()[seat("s-ghost")], "stale 不得删盘");
  const firstLease = cloud.st.leases[0];
  assert.ok(!firstLease.seats.includes(seat("s-ghost")), "stale 不得申请云端租约");
  assert.ok(firstLease.seats.includes(seat("s-busy")), "internal 不得误杀");
  assert.ok(!("force" in firstLease) || firstLease.force === false);
  assert.ok(!JSON.stringify(s).includes(cloudToken) && !JSON.stringify(s).includes(bridge.token));
});

test("config: URL warning helper + SSE buffer counts UTF-8 bytes", async () => {
  assert.equal(isLoopbackHost("127.0.0.1"), true);
  assert.equal(isLoopbackHost("::1"), true);
  assert.deepEqual(urlWarnings("http://127.0.0.1:9/x"), []);
  assert.deepEqual(urlWarnings("https://wake.test/x"), []);
  assert.deepEqual(urlWarnings("http://wake.test/x"), ["insecure_http_url"]);
  const big = "中".repeat(700 * 1024); // ~2.1MiB UTF-8, 700k UTF-16 units
  const server = http.createServer((req, res) => {
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.write(`event: message\ndata: ${big}\n\n`);
  });
  const p = await new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve(server.address().port)));
  try {
    const result = await openSse(`http://127.0.0.1:${p}/sse`, { idleTimeoutMs: 500 });
    assert.equal(result.endedBy, "toolarge");
    assert.equal(result.error, "sse-buffer-too-large");
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test("auto bind: force:true rejected 400 auto_force_forbidden; no dirty write", async () => {
  const before = leaseCount();
  const r = await local("/cloud/bind", { method: "POST", body: {
    auto: true, seat: seat("s-live"), sessionId: "sess-force", force: true,
  } });
  assert.equal(r.status, 400);
  assert.equal(r.json.ok, false);
  assert.equal(r.json.error, "auto_force_forbidden");
  assert.equal(configSeats()[seat("s-live")].sessionId, "sess-live");
  assert.equal(leaseCount(), before);
});

test("auto bind: skipped on missing/ambiguous bare agent; unchanged same session", async () => {
  const before = leaseCount();
  const miss = await local("/cloud/bind", { method: "POST", body: {
    auto: true, agent: "no-such-seat", sessionId: "sess-x",
  } });
  assert.equal(miss.status, 200);
  assert.equal(miss.json.skipped, true);
  assert.equal(miss.json.reason, "ambiguous_or_unknown_agent");
  const none = await local("/cloud/bind", { method: "POST", body: {
    auto: true, sessionId: "sess-x",
  } });
  assert.equal(none.status, 200);
  assert.equal(none.json.skipped, true);
  const amb = await local("/cloud/bind", { method: "POST", body: {
    auto: true, agent: "s-dup", sessionId: "sess-x",
  } });
  assert.equal(amb.status, 200);
  assert.equal(amb.json.skipped, true);
  const same = await local("/cloud/bind", { method: "POST", body: {
    auto: true, agent: "s-live", sessionId: "sess-live",
  } });
  assert.equal(same.status, 200);
  assert.equal(same.json.unchanged, true);
  assert.equal(leaseCount(), before);
});

test("auto bind: busy/internal/unknown old session never stolen", async () => {
  const before = leaseCount();
  for (const mode of ["running", "internal", "unknown"]) {
    if (mode === "running") {
      sess.errors.delete("sess-live");
      sess.status.set("sess-live", "running");
    } else if (mode === "internal") {
      sess.errors.set("sess-live", extError("internal", "sessions.readSession failed"));
    } else {
      sess.errors.set("sess-live", extError("weird", "not trusted scope"));
    }
    const beforeSkips = await autoBindSkipCount(seat("s-live"));
    const r = await local("/cloud/bind", { method: "POST", body: {
      auto: true, agent: "s-live", sessionId: `sess-steal-${mode}`,
    } });
    assert.equal(r.status, 202);
    await waitFor(async () => (await autoBindSkipCount(seat("s-live"))) > beforeSkips,
      2500, 10, `auto bind skip handshake (${mode})`);
    assert.equal(configSeats()[seat("s-live")].sessionId, "sess-live",
      `旧会话 ${mode} 不得被抢`);
    assert.equal(leaseCount(), before);
  }
  sess.errors.delete("sess-live");
  sess.status.set("sess-live", "idle");
});

test("auto bind: old idle switches active seat locally (0 cloud), preserves options", async () => {
  const before = leaseCount();
  const r = await local("/cloud/bind", { method: "POST", body: {
    auto: true, agent: "s-live", sessionId: "sess-new", tool: "mcp__mqtt-agent__bus_brief",
  } });
  assert.equal(r.status, 202);
  assert.equal(r.json.queued, true);
  await waitFor(() => configSeats()[seat("s-live")].sessionId === "sess-new",
    3000, 10, "auto bind local config write");
  const entry = configSeats()[seat("s-live")];
  assert.equal(entry.waitIdle, true);
  assert.equal(entry.waitIdleTimeoutS, 120);
  assert.equal(leaseCount(), before, "同席已在活跃租约内应 0 云请求");
  await waitFor(async () => (await status()).seats[seat("s-live")].leaseState === "active",
    3000, 10, "s-live leaseState active");
  await streamReady();
  const ev = { v: 1, kind: "message", ns, seat: "s-live",
    msg_id: crypto.randomBytes(16).toString("hex"), from: "peer", from_ns: ns,
    to: "s-live", ts: "2026-12-19T19:00:00+08:00", wake: true,
    prompt: "to-new-session", body: "to-new-session" };
  cloud.emit("message", ev);
  await waitFor(() => sess.sendCalls.some((c) => c.sessionId === "sess-new"),
    3000, 10, "message delivered to sess-new");
});

test("auto bind: missing old session allowed, full non-stale seats lease, no force", async () => {
  const before = leaseCount();
  const r = await local("/cloud/bind", { method: "POST", body: {
    auto: true, agent: "s-ghost", sessionId: "sess-ghost-new",
  } });
  assert.equal(r.status, 202);
  await waitFor(() => configSeats()[seat("s-ghost")].sessionId === "sess-ghost-new");
  await waitFor(() => leaseCount() > before);
  const lease = cloud.st.leases[cloud.st.leases.length - 1];
  assert.ok(lease.seats.includes(seat("s-ghost")));
  assert.ok(lease.seats.includes(seat("s-live")));
  assert.ok(lease.seats.includes(seat("s-busy")));
  assert.ok(lease.seats.includes(seat("s-dup", "otherns")));
  assert.ok(!("force" in lease) || lease.force === false);
  await waitFor(async () => (await status()).seats[seat("s-ghost")].leaseState === "active");
});

test("auto bind: explicit id@ns new seat adds to full lease; conflict 409 no dirty write + recovery", async () => {
  const before = leaseCount();
  const fresh = seat("s-new");
  const r = await local("/cloud/bind", { method: "POST", body: {
    auto: true, agent: fresh, sessionId: "sess-new-seat",
  } });
  assert.equal(r.status, 202);
  await waitFor(() => configSeats()[fresh]?.sessionId === "sess-new-seat");
  await waitFor(() => leaseCount() > before);
  const lease = cloud.st.leases[cloud.st.leases.length - 1];
  assert.ok(lease.seats.includes(fresh));
  assert.ok(lease.seats.includes(seat("s-live")));
  assert.ok(!("force" in lease) || lease.force === false);
  await waitFor(async () => (await status()).seats[fresh].leaseState === "active");

  const conflictSeat = seat("s-conf");
  cloud.st.conflictSeat = conflictSeat;
  const beforeConflict = leaseCount();
  const c = await local("/cloud/bind", { method: "POST", body: {
    auto: true, seat: conflictSeat, sessionId: "sess-conf-new",
  } });
  assert.equal(c.status, 202);
  await waitFor(async () => (await status()).seats[conflictSeat].leaseState === "conflict");
  assert.equal(configSeats()[conflictSeat].sessionId, "sess-conf-old",
    "409 不得脏写配置");
  const leaseC = cloud.st.leases[cloud.st.leases.length - 1];
  assert.ok(leaseCount() > beforeConflict);
  assert.ok(!("force" in leaseC) || leaseC.force === false);
  cloud.st.conflictSeat = null;
  const recover = await local("/cloud/bind", { method: "POST", body: {
    auto: true, seat: conflictSeat, sessionId: "sess-conf-new",
  } });
  assert.equal(recover.status, 202);
  await waitFor(() => configSeats()[conflictSeat].sessionId === "sess-conf-new");
  await waitFor(async () => (await status()).seats[conflictSeat].leaseState === "active");
});

test("connect(): excludes conflict+stale seats after reconnect, other seats stay leased", async () => {
  await streamReady();
  cloud.emit("lease_lost", { v: 1, reason: "holder_overwritten", seat: seat("s-busy") });
  await waitFor(async () => (await status()).seats[seat("s-busy")].leaseState === "conflict",
    3000, 10, "s-busy marked conflict");
  const before = leaseCount();
  cloud.closeStreams();
  await waitFor(() => leaseCount() > before, 4000, 10, "reconnect lease request after stream close");
  const lease = cloud.st.leases[cloud.st.leases.length - 1];
  assert.ok(!lease.seats.includes(seat("s-busy")), "connect 必须跳过 conflict");
  assert.ok(!lease.seats.includes(seat("s-stale")), "connect 必须跳过 stale");
  assert.ok(lease.seats.includes(seat("s-live")), "无辜席位必须继续租约");
  await streamReady();
});

test("PostToolUse hook: fail-open, zero stdout, exit 0; whitelist + auto bind", async () => {
  sess.status.set("sess-new", "idle");
  sess.errors.delete("sess-new");
  const before = leaseCount();
  const r = await runHook({
    session_id: "sess-hook",
    tool_name: "mcp__mqtt-agent__bus_brief",
    tool_input: { agent: "s-live" },
    tool_response: { content: [{ type: "text", text: "x".repeat(1000) }] },
  });
  assert.equal(r.code, 0);
  assert.equal(r.out, "");
  await waitFor(() => configSeats()[seat("s-live")].sessionId === "sess-hook");
  assert.equal(leaseCount(), before, "活跃租约内 hook 切绑应 0 云请求");
  const beforeCfg = JSON.stringify(configSeats());
  const beforeBindRequests = cloud.st.requests
    .filter((req) => req.method === "POST" && req.path === "/cloud/bind").length;
  for (const payload of [
    { session_id: "sess-x", tool_name: "mcp__mqtt-agent__bus_doctor", tool_input: { agent: "s-live" } },
    { session_id: "sess-x", tool_name: "mcp__mqtt-agent__bus_brief", tool_input: {} },
    { session_id: "", tool_name: "mcp__mqtt-agent__bus_brief", tool_input: { agent: "s-live" } },
    { session_id: "sess-x", tool_name: "mcp__mqtt-agent__other", tool_input: { agent: "s-live" } },
  ]) {
    const rr = await runHook(payload);
    assert.equal(rr.code, 0);
    assert.equal(rr.out, "");
  }
  const afterBindRequests = cloud.st.requests
    .filter((req) => req.method === "POST" && req.path === "/cloud/bind").length;
  assert.equal(afterBindRequests, beforeBindRequests, "白名单外/缺参不得发起 /cloud/bind 请求");
  assert.equal(JSON.stringify(configSeats()), beforeCfg, "白名单外/缺参不得触发切绑");
  const missingBridge = await runHook({ session_id: "sess-x",
    tool_name: "mcp__mqtt-agent__bus_send", tool_input: { agent: "s-live" } },
  path.join(work, "empty-home"));
  assert.equal(missingBridge.code, 0);
  assert.equal(missingBridge.out, "");
});

test.after(async () => {
  try { await deactivate(); } catch { /* ignore */ }
  await cloud.close();
  try { fs.rmSync(work, { recursive: true, force: true }); } catch { /* ignore */ }
});
