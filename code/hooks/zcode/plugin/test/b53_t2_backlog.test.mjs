// 批 53 T2：backlog 代际/run-token/退避死锁 + WakeDiag 连续同错折叠。
import test, { after } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";

import { CloudClient } from "../lib/cloud_sse.js";
import { syncBacklog } from "../lib/backlog.js";
import { WakeDiag, redactDiagText } from "../lib/wake_health.js";

const TOKEN = "e".repeat(64);
const seat = (id) => `${id}@b53ns`;
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const TMP_DIRS = [];
after(() => {
  for (const dir of TMP_DIRS) {
    try { fs.rmSync(dir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
});
function mkTmp(prefix) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  TMP_DIRS.push(dir);
  return dir;
}
async function waitFor(fn, timeoutMs = 3000, step = 5, label = "") {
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

function heldBacklogServer() {
  const pending = [];
  let hits = 0;
  const server = http.createServer((req, res) => {
    if (!req.url.startsWith("/mcp/wake/backlog")) {
      res.writeHead(404, { "Content-Type": "application/json" });
      res.end("{}");
      return;
    }
    hits += 1;
    const u = new URL(req.url, "http://127.0.0.1");
    pending.push({ leaseId: u.searchParams.get("lease_id"), res });
  });
  return {
    get hits() { return hits; },
    pending,
    listen: () => new Promise((resolve) => server.listen(0, "127.0.0.1",
      () => resolve(server.address().port))),
    close: () => new Promise((resolve) => {
      try { server.closeAllConnections(); } catch { /* ignore */ }
      server.close(() => resolve());
    }),
    waitPending: (n = 1) => waitFor(() => pending.length >= n, 3000, 5),
    releaseLease(leaseId, status, body) {
      const i = pending.findIndex((p) => p.leaseId === leaseId);
      if (i < 0) throw new Error(`no pending request for ${leaseId}`);
      const job = pending.splice(i, 1)[0];
      job.res.writeHead(status, { "Content-Type": "application/json" });
      job.res.end(JSON.stringify(body));
    },
  };
}

function makeBacklogClient(base, options = {}) {
  const dir = mkTmp("zcode-b53-backlog-");
  const client = new CloudClient({
    ctx: {}, bridgeToken: "bridge-token-12345678",
    cloudConfigFile: path.join(dir, "cloud.json"),
    options: {
      requestTimeoutMs: 1000, backlogSinceMinMs: 600000, backlogSinceMaxMs: 86400000,
      backlogLimit: 50, backlogRetryBaseMs: 50, backlogRetryMaxMs: 100,
      reconnectBaseMs: 5000, reconnectMaxMs: 10000, reconnectJitter: 0,
      ...options,
    },
    probe: async () => ({ state: "idle" }),
    deliver: async () => ({ ok: true, mode: "direct" }),
    log: () => {},
  });
  client.useConfig({ version: 1, url: base, token: TOKEN, machine: "m1", seats: {} });
  return client;
}

test("V-2-1 ZCode: old backlog response cannot touch new lease or new in-flight state", async () => {
  const server = heldBacklogServer();
  const port = await server.listen();
  const client = makeBacklogClient(`http://127.0.0.1:${port}`);
  const l1 = "a".repeat(32);
  const l2 = "b".repeat(32);
  try {
    client.lease = { leaseId: l1, epoch: "e1", lastEventId: "e1-0" };
    const pA = syncBacklog(client);
    await server.waitPending(1);
    client.teardownNetwork();
    client.lease = { leaseId: l2, epoch: "e2", lastEventId: "e2-0" };
    const pB = syncBacklog(client);
    await server.waitPending(2);
    client.backlogPendingAgain = true;
    const dummy = setTimeout(() => {}, 1000);
    if (typeof dummy.unref === "function") dummy.unref();
    client.backlogRetryTimer = dummy;
    server.releaseLease(l1, 200, { ok: true, v: 1, epoch: "e-old",
      last_event_id: "e-old-9", items: [] });
    await pA;
    assert.equal(client.backlogInFlight, true, "A 的 finally 不得清掉 B 的 in-flight");
    assert.equal(client.backlogPendingAgain, true, "A 的 finally 不得清掉 B 的 pendingAgain");
    assert.equal(client.backlogRetryTimer, dummy, "A 不得误清 B 的 retry timer");
    assert.equal(client.lease.leaseId, l2);
    assert.equal(client.lease.epoch, "e2", "旧响应不得覆盖新租约 epoch");
    assert.equal(client.lease.lastEventId, "e2-0", "旧响应不得覆盖新租约 lastEventId");
    client.backlogPendingAgain = false;
    server.releaseLease(l2, 200, { ok: true, v: 1, epoch: "e2b",
      last_event_id: "e2-1", items: [] });
    await pB;
    assert.equal(client.backlogInFlight, false);
    assert.equal(client.lease.epoch, "e2b");
    assert.equal(client.lease.lastEventId, "e2-1");
    assert.equal(client.backlogRetryTimer, null);
  } finally {
    if (client.backlogRetryTimer) clearTimeout(client.backlogRetryTimer);
    client.close();
    await server.close();
  }
});

test("V-2-1 ZCode: old 401/500 response is dropped before any branch", async () => {
  for (const status of [401, 500]) {
    const server = heldBacklogServer();
    const port = await server.listen();
    const client = makeBacklogClient(`http://127.0.0.1:${port}`);
    const l1 = "c".repeat(32);
    const l2 = "d".repeat(32);
    try {
      client.lease = { leaseId: l1, epoch: "e1", lastEventId: "e1-0" };
      client.state = "connected";
      client.lastError = null;
      client.needBacklog = false;
      const pA = syncBacklog(client);
      await server.waitPending(1);
      client.teardownNetwork();
      client.state = "connected";
      client.lastError = null;
      client.needBacklog = false;
      client.lease = { leaseId: l2, epoch: "e2", lastEventId: "e2-0" };
      server.releaseLease(l1, status, { ok: false, error: status === 401 ? "unauthorized" : "boom" });
      await pA;
      assert.equal(client.state, "connected", `old ${status} 不得改 state`);
      assert.equal(client.lastError, null, `old ${status} 不得写 lastError`);
      assert.equal(client.needBacklog, false, `old ${status} 不得改 needBacklog`);
      assert.equal(client.backlogRetryTimer, null, `old ${status} 不得排退避`);
      assert.equal(client.reconnectTimer, null, `old ${status} 不得排重连`);
      assert.equal(client.lease.epoch, "e2");
      assert.equal(client.lease.lastEventId, "e2-0");
    } finally {
      if (client.backlogRetryTimer) clearTimeout(client.backlogRetryTimer);
      client.close();
      await server.close();
    }
  }
});

test("V-2-2 ZCode: failure + pendingAgain waits for retry timer, 401 does not recurse", async () => {
  const server = heldBacklogServer();
  const port = await server.listen();
  const client = makeBacklogClient(`http://127.0.0.1:${port}`,
    { backlogRetryBaseMs: 60, backlogRetryMaxMs: 60 });
  const l1 = "e".repeat(32);
  try {
    client.lease = { leaseId: l1, epoch: "e1", lastEventId: "e1-0" };
    const p1 = syncBacklog(client);
    await server.waitPending(1);
    await syncBacklog(client);
    assert.equal(client.backlogPendingAgain, true);
    server.releaseLease(l1, 500, { ok: false, error: "boom" });
    await p1;
    assert.equal(server.hits, 1, "失败 + pendingAgain 不得立即重跑");
    assert.ok(client.backlogRetryTimer, "失败后必须保留退避定时器");
    assert.equal(client.backlogInFlight, false);
    assert.equal(client.needBacklog, true);
    await server.waitPending(1);
    server.releaseLease(l1, 200, { ok: true, v: 1, epoch: "e1",
      last_event_id: "e1-1", items: [] });
    await waitFor(() => !client.backlogInFlight && client.needBacklog === false);
    assert.equal(server.hits, 2);
  } finally {
    if (client.backlogRetryTimer) clearTimeout(client.backlogRetryTimer);
    client.close();
    await server.close();
  }

  const s401 = heldBacklogServer();
  const p401 = await s401.listen();
  const c401 = makeBacklogClient(`http://127.0.0.1:${p401}`, { reconnectMaxMs: 777 });
  const l401 = "f".repeat(32);
  const reconnects = [];
  try {
    const orig = c401.scheduleReconnect.bind(c401);
    c401.scheduleReconnect = (delay) => { reconnects.push(delay); return orig(delay); };
    c401.lease = { leaseId: l401, epoch: "e1", lastEventId: "e1-0" };
    const p1 = syncBacklog(c401);
    await s401.waitPending(1);
    await syncBacklog(c401);
    s401.releaseLease(l401, 401, { ok: false, error: "unauthorized" });
    await p1;
    assert.equal(s401.hits, 1);
    assert.equal(c401.state, "auth_error");
    assert.equal(c401.needBacklog, true);
    assert.deepEqual(reconnects, [777]);
    assert.equal(c401.backlogRetryTimer, null);
    await wait(80); // negative settle window: assert no immediate backlog retry after 401
    assert.equal(s401.hits, 1, "401 后不得立即重跑 backlog");
  } finally {
    c401.close();
    await s401.close();
  }
});

test("V-2-2 ZCode: failure exception with pendingAgain still arms retry in finally", async () => {
  const server = heldBacklogServer();
  const port = await server.listen();
  const client = makeBacklogClient(`http://127.0.0.1:${port}`,
    { backlogRetryBaseMs: 40, backlogRetryMaxMs: 40 });
  const l1 = "1".repeat(32);
  try {
    client.lease = { leaseId: l1, epoch: "e1", lastEventId: "e1-0" };
    const originalSetError = client.setError.bind(client);
    client.setError = () => { throw new Error("setError boom"); };
    const p1 = syncBacklog(client);
    await server.waitPending(1);
    await syncBacklog(client);
    server.releaseLease(l1, 500, { ok: false, error: "boom" });
    await assert.rejects(p1, /setError boom/);
    assert.ok(client.backlogRetryTimer, "异常路径 finally 必须补排退避");
    await server.waitPending(1);
    server.releaseLease(l1, 200, { ok: true, v: 1, epoch: "e1",
      last_event_id: "e1-1", items: [] });
    await waitFor(() => !client.backlogInFlight && client.needBacklog === false);
    assert.equal(server.hits, 2);
    client.setError = originalSetError;
  } finally {
    if (client.backlogRetryTimer) clearTimeout(client.backlogRetryTimer);
    client.close();
    await server.close();
  }
});

test("V-2-4 ZCode WakeDiag: consecutive identical faults fold to one count/last_ts", () => {
  const diag = new WakeDiag({ cap: 64, redact: (t) => redactDiagText(t, [TOKEN]) });
  for (let i = 0; i < 50; i += 1) {
    diag.push({ type: "send_unaccepted", seat: seat("s1"),
      code: "not-accepted:rejected/none/none",
      ts: `2026-12-22T00:00:${String(i).padStart(2, "0")}Z` });
  }
  let events = diag.snapshot();
  assert.equal(events.length, 1);
  assert.equal(events[0].count, 50);
  assert.equal(events[0].ts, "2026-12-22T00:00:00Z");
  assert.equal(events[0].last_ts, "2026-12-22T00:00:49Z");
  for (let i = 0; i < 50; i += 1) {
    diag.pushLogLine(`gate-dispatch-failed seat=${seat("s1")} error=not-accepted:rejected/none/none`);
  }
  events = diag.snapshot();
  assert.equal(events.length, 2);
  assert.equal(events[1].type, "gate-dispatch-failed");
  assert.equal(events[1].code, "not-accepted:rejected/none/none");
  assert.equal(events[1].count, 50);
  for (let i = 0; i < 50; i += 1) {
    diag.push({ type: "lease_404", seat: seat("s1"), code: "unknown_seat" });
  }
  events = diag.snapshot();
  assert.equal(events.length, 3);
  assert.equal(events[2].count, 50);
  assert.equal(JSON.stringify(events).includes(TOKEN), false);
});

test("V-1-2 ZCode: failure exception without pendingAgain arms retry and sets needBacklog", async () => {
  const server = heldBacklogServer();
  const port = await server.listen();
  const client = makeBacklogClient(`http://127.0.0.1:${port}`,
    { backlogRetryBaseMs: 40, backlogRetryMaxMs: 40 });
  const l1 = "2".repeat(32);
  try {
    client.lease = { leaseId: l1, epoch: "e1", lastEventId: "e1-0" };
    client.needBacklog = false;
    const originalSetError = client.setError.bind(client);
    client.setError = () => { throw new Error("setError boom"); };
    const p1 = syncBacklog(client);
    await server.waitPending(1);
    server.releaseLease(l1, 500, { ok: false, error: "boom" });
    await assert.rejects(p1, /setError boom/);
    assert.equal(client.needBacklog, true);
    assert.equal(client.backlogRetries, 1);
    assert.ok(client.backlogRetryTimer, "异常路径 finally 必须补排退避");
    client.setError = originalSetError;
    await server.waitPending(1);
    server.releaseLease(l1, 200, { ok: true, v: 1, epoch: "e1",
      last_event_id: "e1-1", items: [] });
    await waitFor(() => !client.backlogInFlight && client.needBacklog === false);
    assert.equal(server.hits, 2);
    assert.equal(client.backlogRetries, 0);
  } finally {
    if (client.backlogRetryTimer) clearTimeout(client.backlogRetryTimer);
    client.close();
    await server.close();
  }
});

test("V-1-2 ZCode: existing retry timer is kept and non-live exception never arms", async () => {
  for (const mode of ["timer", "epoch", "stopped"]) {
    const server = heldBacklogServer();
    const port = await server.listen();
    const client = makeBacklogClient(`http://127.0.0.1:${port}`,
      { backlogRetryBaseMs: 40, backlogRetryMaxMs: 40 });
    const l1 = "3".repeat(32);
    const dummy = mode === "timer" ? setTimeout(() => {}, 1000) : null;
    if (dummy && typeof dummy.unref === "function") dummy.unref();
    try {
      client.lease = { leaseId: l1, epoch: "e1", lastEventId: "e1-0" };
      client.needBacklog = false;
      if (dummy) client.backlogRetryTimer = dummy;
      const originalSetError = client.setError.bind(client);
      client.setError = () => {
        if (mode === "epoch") client.networkEpoch += 1;
        if (mode === "stopped") client.stopped = true;
        throw new Error("setError boom");
      };
      const p1 = syncBacklog(client);
      await server.waitPending(1);
      server.releaseLease(l1, 500, { ok: false, error: "boom" });
      await assert.rejects(p1, /setError boom/);
      if (mode === "timer") {
        assert.equal(client.backlogRetryTimer, dummy);
        assert.equal(client.backlogRetries, 0);
        assert.equal(client.needBacklog, true);
      } else {
        assert.equal(client.backlogRetryTimer, null);
        assert.equal(client.backlogRetries, 0);
        assert.equal(client.needBacklog, false);
      }
      client.setError = originalSetError;
    } finally {
      if (dummy) clearTimeout(dummy);
      if (client.backlogRetryTimer && client.backlogRetryTimer !== dummy) {
        clearTimeout(client.backlogRetryTimer);
      }
      client.close();
      await server.close();
    }
  }
});
