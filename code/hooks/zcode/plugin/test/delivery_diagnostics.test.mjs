// 批52 T2 补充：宿主拒收/异常短码结构化 + 连续失败计数 deliverFailStreak。
import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { scheduleBacklogRetry, syncBacklog } from "../lib/backlog.js";
import { CloudClient } from "../lib/cloud_sse.js";
import { buildCloudStatus } from "../lib/cloud_status.js";
import { validateCloudConfig, writeCloudConfigAtomic } from "../lib/config.js";
import { createDeliver } from "../lib/deliver.js";
import { SeatGate } from "../lib/idle_gate.js";
import { WakeDiag, scrubDeliverError } from "../lib/wake_health.js";

const PLUGIN_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const CODE_DIR = path.resolve(PLUGIN_DIR, "../../..");
const PYTHON = process.env.PYTHON || (/^win/i.test(process.platform) ? "python" : "python3");
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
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
function runCli(args, env) {
  return new Promise((resolve, reject) => {
    const child = spawn(PYTHON, args, { cwd: CODE_DIR, env });
    let out = "";
    let err = "";
    child.stdout.on("data", (d) => { out += d; });
    child.stderr.on("data", (d) => { err += d; });
    const timer = setTimeout(() => {
      try { child.kill(); } catch { /* ignore */ }
      reject(new Error("CLI timeout"));
    }, 15000);
    child.on("error", (error) => { clearTimeout(timer); reject(error); });
    child.on("close", (code) => { clearTimeout(timer); resolve({ code, out, err }); });
  });
}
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

test("deliver 结构化短错误码（≤64、脱敏、零正文）与迟到拒收", async () => {
  const seat = "s1@kns";
  const events = [];
  const acks = [];
  const bumps = [];
  const cloud = {
    config: { seats: { [seat]: { sessionId: "conv-1" } } },
    options: { sendTimeoutMs: 30 },
    diag: { bump: (k) => bumps.push(k) },
    diagEvent: (type, fields) => events.push({ type, ...fields }),
    logLine: () => {},
    ack: async (...args) => acks.push(args),
    gates: new Map(),
  };
  let handler;
  const ctx = { sessions: { sendToSession: (input) => handler(input) } };
  const deliverer = createDeliver({
    getCtx: () => ctx, getCloud: () => cloud, options: { sendTimeoutMs: 30 },
  });
  try {
    handler = () => Promise.resolve({ admission: "rejected", delivery: "none",
      reason: "prose secret prompt", reason_code: "busy_now" });
    const r1 = await deliverer.deliver(seat, [
      { msg_id: "1".repeat(32), prompt: "SECRET-BODY" },
    ]);
    assert.equal(r1.ok, false);
    assert.equal(r1.error, "not-accepted:rejected/none/busy_now");
    const ev1 = events.find((e) => e.type === "send_unaccepted");
    assert.equal(ev1.code, r1.error);
    assert.equal(ev1.msg_id_prefix, "1".repeat(8));
    assert.equal(JSON.stringify({ r1, ev1 }).includes("SECRET-BODY"), false);
    assert.equal(JSON.stringify(ev1).includes("prose"), false);

    handler = () => Promise.resolve({ admission: "accepted", delivery: "scheduled",
      reason: "SECRET-PROMPT-BODY" });
    events.length = 0;
    const r2 = await deliverer.deliver(seat, [
      { msg_id: "2".repeat(32), prompt: "SECRET-PROMPT-BODY" },
    ]);
    assert.equal(r2.error, "not-accepted:accepted/scheduled/none");
    assert.equal(JSON.stringify(events).includes("SECRET-PROMPT-BODY"), false);

    handler = () => {
      const error = new Error("host leak SECRET-BODY");
      error.code = `bad_${"a".repeat(64)}_tail\nmore`;
      throw error;
    };
    events.length = 0;
    const r3 = await deliverer.deliver(seat, [
      { msg_id: "3".repeat(32), prompt: "SECRET-BODY" },
    ]);
    assert.equal(r3.ok, false);
    assert.ok(r3.error.length <= 64);
    assert.equal(r3.error.includes("a".repeat(64)), false);
    assert.equal(r3.error.includes("SECRET"), false);
    assert.match(r3.error, /^[A-Za-z0-9._:\/@-]+$/);
    assert.equal(events.find((e) => e.type === "send_failed").code, r3.error);

    handler = () => new Promise((resolve) => { handler.resolve = resolve; });
    const r4 = await deliverer.deliver(seat, [
      { msg_id: "4".repeat(32), prompt: "SECRET-BODY" },
    ]);
    assert.equal(r4.error, "send_timeout");
    events.length = 0;
    handler.resolve({ admission: "accepted", delivery: "later",
      reason: "still_not_ready" });
    await waitFor(() => events.some((e) => e.type === "send_late_err"), 1000, 5, "send_late_err emitted");
    const late = events.find((e) => e.type === "send_late_err");
    assert.equal(late.code, "not-accepted:accepted/later/still_not_ready");
    assert.equal(acks.length, 0);
  } finally {
    deliverer.dispose();
  }
});

test("IdleGate deliverFailStreak 连续失败递增、成功归零并透出 status", async () => {
  const seat = "s@ns";
  let attempts = 0;
  const gate = new SeatGate({
    seat,
    probe: async () => ({ state: "idle" }),
    dispatch: async () => {
      attempts += 1;
      if (attempts === 1) {
        return { ok: false, error: "not-accepted:rejected/none/flow_control" };
      }
      if (attempts === 2) return { ok: false, error: `${"f".repeat(64)}_tail` };
      return { ok: true, mode: "direct" };
    },
    timings: { pollIntervalMs: 5, idleSettleMs: 1, postPushCooldownMs: 0,
      queuedCooldownMs: 0, errorCooldownMs: 50, logIntervalMs: 1000,
      waitIdleTimeoutMs: 1000 },
    log: () => {},
  });
  try {
    gate.enqueue({ msg_id: "m1", prompt: "x" });
    await waitFor(() => gate.deliverFailStreak === 1);
    assert.equal(gate.lastDeliverError, "not-accepted:rejected/none/flow_control");
    assert.equal(gate.status().deliverFailStreak, 1);
    await waitFor(() => gate.deliverFailStreak === 2);
    assert.equal(gate.lastDeliverError, "redacted__tail");
    assert.ok(gate.lastDeliverError.length <= 64);
    const cloud = {
      config: { seats: { [seat]: { sessionId: "conv-1", waitIdle: true } } },
      gates: new Map([[seat, gate]]),
      seatsState: new Map([[seat, "active"]]),
      staleReason: () => null,
      diag: new WakeDiag(),
      state: "connected", lease: null, lastError: null, redact: (x) => x,
      monoNow: () => 0, lastStreamDataAt: null, streamConnectedAt: null,
      streamReconnects: 0,
    };
    const st = buildCloudStatus(cloud);
    assert.equal(st.seats[seat].deliverFailStreak, 2);
    assert.equal(st.seats[seat].last_deliver_error, "redacted__tail");
    await waitFor(() => gate.deliverFailStreak === 0 && gate.pending.length === 0);
    assert.equal(gate.lastDeliverError, null);
    assert.equal(gate.status().deliverFailStreak, 0);
  } finally {
    gate.dispose();
  }
});

test("backlog 并发双触发/重试定时器撞 in-flight 串行补跑，401 保留 needBacklog 并重连", async () => {
  let hits = 0;
  let active = 0;
  let maxActive = 0;
  const server = http.createServer((req, res) => {
    if (req.url.startsWith("/mcp/wake/backlog")) {
      hits += 1;
      active += 1;
      maxActive = Math.max(maxActive, active);
      setTimeout(() => {
        active -= 1;
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true, v: 1, epoch: "e1",
          last_event_id: "e1-1", items: [] }));
      }, 80);
      return;
    }
    res.writeHead(404, { "Content-Type": "application/json" });
    res.end("{}");
  });
  const port = await listen(server);
  const client = {
    disposed: false, stopped: false,
    config: { url: `http://127.0.0.1:${port}`, seats: {} },
    lease: { leaseId: "a".repeat(32) },
    options: {
      backlogSinceMinMs: 600000, backlogSinceMaxMs: 86400000, backlogLimit: 50,
      backlogRetryBaseMs: 10, backlogRetryMaxMs: 20, requestTimeoutMs: 1000,
      reconnectMaxMs: 777,
    },
    now: () => 1700000000000, lastSyncAt: null, backlogInFlight: false,
    backlogPendingAgain: false, needBacklog: true, backlogRetries: 0,
    backlogRetryTimer: null, state: "connected", reconnects: [],
    endpoint(p) { return this.config.url + p; },
    headers() { return {}; },
    onWakeEvent() {}, diag: { bump() {} }, diagEvent() {}, setError() {},
    scheduleReconnect(d) { this.reconnects.push(d); },
  };
  try {
    scheduleBacklogRetry(client);
    const p1 = syncBacklog(client);
    const p2 = syncBacklog(client);
    await Promise.all([p1, p2]);
    await waitFor(() => hits === 2 && !client.backlogInFlight
      && client.needBacklog === false, 2000, 5);
    assert.equal(hits, 2, "并发/定时器撞 in-flight 必须串行补跑第二次请求");
    assert.equal(maxActive, 1, "补跑请求不得并发重叠");
    assert.equal(client.backlogRetries, 0);
  } finally {
    if (client.backlogRetryTimer) clearTimeout(client.backlogRetryTimer);
    await closeServer(server);
  }

  const s401 = http.createServer((req, res) => {
    res.writeHead(401, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: false, error: "unauthorized" }));
  });
  const p401 = await listen(s401);
  const c401 = {
    ...client, config: { url: `http://127.0.0.1:${p401}`, seats: {} },
    needBacklog: false, reconnects: [], state: "connected",
    endpoint(p) { return this.config.url + p; },
    scheduleReconnect(d) { this.reconnects.push(d); },
  };
  try {
    await syncBacklog(c401);
    assert.equal(c401.state, "auth_error");
    assert.equal(c401.needBacklog, true, "401 必须保留 needBacklog");
    assert.deepEqual(c401.reconnects, [777], "401 必须按 reconnectMaxMs 重连");
  } finally { await closeServer(s401); }
});

test("生产接线：WakeDiag 强制脱敏 + CloudClient/IdleGate/cloud/status/CLI 零 URL/64hex 泄漏", async () => {
  const CLOUD_TOKEN = "7".repeat(64);
  const BRIDGE_TOKEN = "8".repeat(64);
  const HOST_HEX = "c".repeat(64);
  const hostCode = `http://evil.example/secret/${HOST_HEX}?token=${CLOUD_TOKEN}`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "zcode-prod-redact-"));
  let server = null;
  let client = null;
  let deliverer = null;
  try {
    const diagOnly = new WakeDiag({ cap: 64,
      redact: (text) => String(text).split(CLOUD_TOKEN).join("[REDACTED]") });
    const ev = diagOnly.push({ type: "send_failed", seat: "s1@kns", code: hostCode });
    const logEv = diagOnly.pushLogLine(
      `send_failed seat=s1 code=http://evil.example/p/${HOST_HEX}?t=${CLOUD_TOKEN}`);
    for (const blob of [JSON.stringify(ev), JSON.stringify(logEv)]) {
      assert.equal(blob.includes("evil.example"), false);
      assert.equal(blob.includes("http://"), false);
      assert.equal(blob.includes(HOST_HEX), false);
      assert.equal(blob.includes(CLOUD_TOKEN), false);
    }
    assert.equal(scrubDeliverError(hostCode), "redacted_url");
    assert.equal(scrubDeliverError(`${"f".repeat(64)}_tail`), "redacted__tail");
    assert.equal(scrubDeliverError("not-accepted:rejected/none/flow_control"),
      "not-accepted:rejected/none/flow_control");

    const cloudFile = path.join(dir, "cloud.json");
    const raw = { version: 1, url: "http://127.0.0.1:1", token: CLOUD_TOKEN,
      machine: "m1", seats: { "s1@kns": { sessionId: "conv-1", waitIdle: true,
        waitIdleTimeoutS: 300 } } };
    writeCloudConfigAtomic(cloudFile, raw);
    const checked = validateCloudConfig(raw);
    assert.equal(checked.ok, true);
    const hostError = new Error("host rejected");
    hostError.code = hostCode;
    const ctx = { sessions: { sendToSession: () => { throw hostError; } } };
    let prodDiag = null;
    const getCloud = () => client;
    deliverer = createDeliver({ getCtx: () => ctx, getCloud,
      options: { sendTimeoutMs: 30 } });
    prodDiag = new WakeDiag({ cap: 64, redact: (text) => {
      const masked = String(text).split(BRIDGE_TOKEN).join("[REDACTED]");
      return getCloud()?.redact ? getCloud().redact(masked) : masked;
    } });
    client = new CloudClient({
      ctx, bridgeToken: BRIDGE_TOKEN, cloudConfigFile: cloudFile,
      options: { requestTimeoutMs: 200, pollIntervalMs: 5, idleSettleMs: 1,
        postPushCooldownMs: 0, queuedCooldownMs: 0, errorCooldownMs: 50,
        logIntervalMs: 1000, waitIdleTimeoutMs: 1000 },
      probe: async () => ({ state: "idle" }),
      log: (line) => prodDiag.pushLogLine(line),
      deliver: deliverer.deliver, diag: prodDiag,
    });
    client.useConfig(checked.config);
    client.state = "connected";
    client.lease = { leaseId: "a".repeat(32), epoch: "e1", lastEventId: null,
      ttlMs: 5000, heartbeatMs: 1000, lastRenewAt: Date.now(),
      seatKeys: new Set(["s1@kns"]) };
    client.seatsState.set("s1@kns", "active");
    client.onWakeEvent({ v: 1, kind: "message", ns: "kns", seat: "s1",
      msg_id: "1".repeat(32), prompt: "SECRET" }, "message");
    const gate = client.gates.get("s1@kns");
    await waitFor(() => gate.lastDeliverError !== null
      && gate.deliverFailStreak >= 1, 2000, 5);
    const st = buildCloudStatus(client);
    const blob = JSON.stringify(st);
    assert.equal(blob.includes("evil.example"), false);
    assert.equal(blob.includes(HOST_HEX), false);
    assert.equal(blob.includes(CLOUD_TOKEN), false);
    assert.equal(/[0-9a-fA-F]{64}/.test(blob), false);
    assert.ok(st.seats["s1@kns"].last_deliver_error.length <= 64);
    assert.equal(st.seats["s1@kns"].last_deliver_error.includes("://"), false);
    assert.ok(st.diag.recent_events.some((e) => e.type === "send_failed"));
    assert.equal(JSON.stringify(st.diag).includes("evil.example"), false);

    server = http.createServer((req, res) => {
      if (req.method === "GET" && req.url === "/cloud/status") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify(st));
        return;
      }
      res.writeHead(404, { "Content-Type": "application/json" });
      res.end("{}");
    });
    const port = await listen(server);
    const statusRes = await fetch(`http://127.0.0.1:${port}/cloud/status`);
    const statusText = await statusRes.text();
    for (const bad of ["evil.example", HOST_HEX, CLOUD_TOKEN, "http://evil"]) {
      assert.equal(statusText.includes(bad), false);
    }
    const home = path.join(dir, "home");
    fs.mkdirSync(path.join(home, ".mqtt-agent"), { recursive: true });
    fs.writeFileSync(path.join(home, ".mqtt-agent", "zcode-wake-bridge.json"),
      JSON.stringify({ port, token: BRIDGE_TOKEN, pid: process.pid, api_version: 1 }));
    const childEnv = { ...process.env, HOME: home, USERPROFILE: home,
      PYTHONDONTWRITEBYTECODE: "1" };
    delete childEnv.ANTIGRAVITY_WAKE_HOME;
    for (const extra of [["--json"], []]) {
      const r = await runCli([path.join(CODE_DIR, "agentc.py"), "wake", "status", ...extra],
        childEnv);
      assert.equal(r.code, 0, `CLI 失败：${r.stderr}`);
      const out = `${r.out}${r.err}`;
      for (const bad of ["evil.example", HOST_HEX, CLOUD_TOKEN, "http://evil"]) {
        assert.equal(out.includes(bad), false);
      }
    }
  } finally {
    try { deliverer?.dispose(); } catch { /* ignore */ }
    try { client?.close(); } catch { /* ignore */ }
    if (server) await closeServer(server);
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
