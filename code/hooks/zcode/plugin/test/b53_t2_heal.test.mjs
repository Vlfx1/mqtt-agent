// 批 53 T2：ZCode H5 stale 四步自愈 + H9 unknown_seat 全路径。
import test, { after } from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";

import { CloudClient } from "../lib/cloud_sse.js";
import { writeCloudConfigAtomic } from "../lib/config.js";
import { activate, deactivate } from "../index.js";

const NS = "b53ns";
const TOKEN = "e".repeat(64);
const seat = (id) => `${id}@${NS}`;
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

function makeCloudStub() {
  const st = {
    epoch: "e5300001", seq: 0, leaseId: null, leases: [], streams: [],
    backlogHits: 0, offlines: [], unknownSeat: false, unknownSeatFor: null,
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
      const json = (code, obj) => {
        if (res.writableEnded) return;
        res.writeHead(code, { "Content-Type": "application/json", "Cache-Control": "no-store" });
        res.end(JSON.stringify(obj));
      };
      if (req.method === "POST" && u.pathname === "/mcp/wake/lease") {
        st.leases.push(body || {});
        const seats = Array.isArray(body?.seats) ? body.seats : [];
        if (st.unknownSeat || (st.unknownSeatFor && seats.includes(st.unknownSeatFor))) {
          const badSeat = st.unknownSeatFor || "ghost@b53ns";
          json(404, { ok: false, error: "unknown_seat", seat: badSeat });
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
          }), warnings: [], caps: ["ack", "group"],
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
        const stream = { res, leaseId };
        st.streams.push(stream);
        res.write(`event: ready\ndata: ${JSON.stringify({ v: 1, epoch: st.epoch,
          lease_id: leaseId, resync_required: false, seats: [] })}\n\n`);
        req.on("close", () => {
          const i = st.streams.indexOf(stream);
          if (i >= 0) st.streams.splice(i, 1);
        });
        return;
      }
      if (req.method === "GET" && u.pathname === "/mcp/wake/backlog") {
        st.backlogHits += 1;
        json(200, { ok: true, v: 1, epoch: st.epoch,
          last_event_id: `${st.epoch}-0`, items: [] });
        return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/ack") {
        json(200, { ok: true, v: 1, acked: true, duplicate: false }); return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/offline") {
        st.offlines.push(body || {});
        json(200, { ok: true, v: 1, released: [] }); return;
      }
      json(404, { ok: false, error: "not_found" });
    });
  });
  return {
    st, server,
    listen: () => listen(server),
    close: () => closeServer(server),
  };
}

function writeCloudFile(dir, base, seats) {
  const file = path.join(dir, "cloud.json");
  writeCloudConfigAtomic(file, {
    version: 1, url: base, token: TOKEN, machine: "m1", seats,
  });
  return file;
}

const BASE_OPTS = {
  requestTimeoutMs: 1000, reconnectBaseMs: 5000, reconnectMaxMs: 10000,
  reconnectJitter: 0, sseIdleTimeoutMs: 5000, heartbeatFallbackMs: 10000,
  conflictProbeIntervalMs: 5000, verifyRetries: 0, verifyRetryMs: 5,
  pollIntervalMs: 5, idleSettleMs: 1, postPushCooldownMs: 0, queuedCooldownMs: 0,
  waitIdleTimeoutMs: 100, errorCooldownMs: 5,
  staleHealBaseMs: 15, staleHealMaxMs: 30,
  backlogSinceMinMs: 600000, backlogSinceMaxMs: 86400000, backlogLimit: 50,
  backlogRetryBaseMs: 50, backlogRetryMaxMs: 100,
};

function mkClient(cloudFile, probe, deliver = async () => ({ ok: true, mode: "direct" })) {
  return new CloudClient({
    ctx: {}, bridgeToken: "bridge-token-12345678", cloudConfigFile: cloudFile,
    options: { ...BASE_OPTS }, probe, deliver, log: () => {},
  });
}

test("V-2-3 ZCode H5: all-stale startup heals into lease/gate/backlog; teardown keeps timer", async () => {
  const stub = makeCloudStub();
  const port = await stub.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = mkTmp("zcode-b53-h5-all-");
  const cloudFile = writeCloudFile(dir, base, {
    [seat("s1")]: { sessionId: "sess1", waitIdle: false, waitIdleTimeoutS: 300 },
  });
  let probeState = "missing";
  const client = mkClient(cloudFile, async () => ({ state: probeState, reason: probeState }));
  try {
    client.start();
    await waitFor(() => client.staleReasons.has(seat("s1")));
    assert.equal(client.lease, null);
    assert.ok(client.staleHealTimer, "stale 后必须挂起单定时器");
    client.restart();
    assert.ok(client.staleHealTimer, "teardownNetwork/restart 不得误杀 stale 定时器");
    probeState = "idle";
    await waitFor(() => client.state === "connected" && client.lease?.leaseId
      && stub.st.backlogHits >= 1, 3000);
    assert.equal(client.staleReasons.has(seat("s1")), false);
    assert.equal(client.gates.has(seat("s1")), true, "恢复必须重建 SeatGate");
    assert.ok(client.lease.seatKeys.includes(seat("s1")), "恢复必须重入租约");
    assert.equal(client.seatsState.get(seat("s1")), "active");
  } finally {
    client.close();
    assert.equal(client.staleHealTimer, null, "close 必须取消 stale 定时器");
    await stub.close();
  }
});

test("V-2-3 ZCode H5: single stale seat rebuilds gate and receives delivery", async () => {
  const stub = makeCloudStub();
  const port = await stub.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = mkTmp("zcode-b53-h5-one-");
  const cloudFile = writeCloudFile(dir, base, {
    [seat("s1")]: { sessionId: "sess1", waitIdle: false, waitIdleTimeoutS: 300 },
    [seat("s2")]: { sessionId: "sess2", waitIdle: false, waitIdleTimeoutS: 300 },
  });
  const status = { sess1: "idle", sess2: "missing" };
  const delivered = [];
  const client = mkClient(cloudFile,
    async (sid) => ({ state: status[sid], reason: status[sid] }),
    async (key, batch) => { delivered.push({ key, batch }); return { ok: true, mode: "direct" }; });
  try {
    client.start();
    await waitFor(() => client.state === "connected"
      && client.seatsState.get(seat("s1")) === "active"
      && client.staleReasons.has(seat("s2")), 3000);
    status.sess2 = "idle";
    await waitFor(() => !client.staleReasons.has(seat("s2"))
      && client.gates.has(seat("s2"))
      && client.seatsState.get(seat("s2")) === "active", 3000);
    assert.ok(client.lease.seatKeys.includes(seat("s2")));
    client.onWakeEvent({ v: 1, kind: "message", ns: NS, seat: "s2",
      msg_id: "a".repeat(32), prompt: "hello" }, "message");
    await waitFor(() => delivered.length === 1, 2000);
    assert.equal(delivered[0].key, seat("s2"));
  } finally {
    client.close();
    await stub.close();
  }
});

test("V-2-3 ZCode H5: unknown/timeout stays stale; config epoch race is discarded", async () => {
  const stub = makeCloudStub();
  const port = await stub.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = mkTmp("zcode-b53-h5-race-");
  const cloudFile = writeCloudFile(dir, base, {
    [seat("s1")]: { sessionId: "sess1", waitIdle: false, waitIdleTimeoutS: 300 },
    [seat("s2")]: { sessionId: "sess2", waitIdle: false, waitIdleTimeoutS: 300 },
  });
  let s1Mode = "missing";
  let release = null;
  let probeStarted = false;
  const s1Probe = async () => {
    if (s1Mode === "deferred") {
      probeStarted = true;
      await new Promise((resolve) => { release = resolve; });
      return { state: "idle", reason: "idle" };
    }
    return { state: s1Mode, reason: s1Mode };
  };
  const client = mkClient(cloudFile, async (sid) =>
    (sid === "sess1" ? s1Probe() : ({ state: "idle", reason: "idle" })));
  try {
    client.start();
    await waitFor(() => client.staleReasons.has(seat("s1")));
    s1Mode = "unknown";
    await wait(70); // negative settle window: unknown probe must never clear stale
    assert.equal(client.staleReasons.has(seat("s1")), true, "unknown/timeout 必须保持 stale");
    assert.equal(client.gates.has(seat("s1")), false);
    assert.equal(Boolean(client.lease?.seatKeys?.includes(seat("s1"))), false);
    s1Mode = "deferred";
    await waitFor(() => probeStarted, 1500);
    const next = JSON.parse(JSON.stringify(client.config));
    next.seats[seat("s2")].sessionId = "sess2-changed";
    client.useConfig(next);
    release();
    await waitFor(() => !client.staleHealBusy, 1000);
    assert.equal(client.staleReasons.has(seat("s1")), true, "旧 configEpoch probe 不得误清 stale");
    s1Mode = "idle";
    await waitFor(() => !client.staleReasons.has(seat("s1"))
      && client.gates.has(seat("s1")), 3000);
  } finally {
    client.close();
    await stub.close();
  }
});

test("V-2-3 ZCode H9: unknown_seat connect/renew/conflict_probe preserve reusable and back off", async () => {
  const stub = makeCloudStub();
  const port = await stub.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = mkTmp("zcode-b53-h9-");
  const cloudFile = writeCloudFile(dir, base, {
    [seat("s1")]: { sessionId: "sess1", waitIdle: false, waitIdleTimeoutS: 300 },
  });
  const oldId = "9".repeat(32);
  const client = mkClient(cloudFile, async () => ({ state: "idle", reason: "idle" }));
  try {
    client.reusableLeaseId = oldId;
    stub.st.unknownSeatFor = seat("s1");
    client.start();
    await waitFor(() => client.lastError === "unknown_seat" && client.reconnectTimer, 2000);
    assert.equal(client.reusableLeaseId, oldId, "unknown_seat 不得清 reusableLeaseId");
    assert.ok(client.diag.snapshot().some((e) => e.type === "lease_404"
      && e.code === "unknown_seat" && e.seat === seat("s1")));
    const before = client.diag.snapshot().length;
    client.handleLeaseFailure({ status: 404, json: { ok: false,
      error: "unknown_seat", seat: seat("s1") } });
    assert.equal(client.diag.snapshot().length, before, "连续同错不得重复写 WakeDiag");
    client.close();

    const c2 = mkClient(cloudFile, async () => ({ state: "idle", reason: "idle" }));
    try {
      stub.st.unknownSeatFor = null;
      c2.start();
      await waitFor(() => c2.state === "connected" && c2.lease?.leaseId, 3000);
      c2.seatsState.set(seat("s1"), "conflict");
      stub.st.unknownSeatFor = seat("s1");
      await c2.probeOneConflict(seat("s1"));
      assert.equal(c2.lastError, "unknown_seat");
      assert.equal(c2.lease, null);
      assert.ok(c2.reconnectTimer, "conflict_probe unknown_seat 不得半死");
      assert.equal(c2.streamAbort, null, "清 lease 后不得留半死 stream");
      assert.ok(c2.reusableLeaseId, "conflict_probe unknown_seat 不得清 reusable");
      c2.seatsState.set(seat("s1"), "active");
      stub.st.unknownSeatFor = null;
      await c2.connect();
      await waitFor(() => c2.state === "connected" && c2.lease?.leaseId, 3000);
      stub.st.unknownSeatFor = seat("s1");
      await c2.renewLease();
      assert.equal(c2.lastError, "unknown_seat");
      assert.equal(c2.lease, null);
      assert.equal(c2.state, "reconnecting");
      assert.ok(c2.reconnectTimer, "renew unknown_seat 必须正常退避重连");
      assert.equal(c2.streamAbort, null, "renew 清 lease 后不得留半死 stream");
      assert.ok(c2.reusableLeaseId, "renew unknown_seat 不得清 reusable");
    } finally {
      c2.close();
    }
  } finally {
    await stub.close();
  }
});

test("V-2-3 ZCode H9: handleCloudBind records unknown_seat diagnostics without dirty write", async () => {
  const stub = makeCloudStub();
  const port = await stub.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = mkTmp("zcode-b53-h9-bind-");
  const cloudFile = writeCloudFile(dir, base, {
    [seat("s1")]: { sessionId: "sess1", waitIdle: false, waitIdleTimeoutS: 300 },
  });
  const bridgeFile = path.join(dir, "bridge.json");
  const ctx = {
    extension: { id: "zcode-mqtt-wake", version: "0.6.6", path: dir, dataPath: dir },
    sessions: {
      async readSession() { return { view: "summary", summary: { status: "idle" } }; },
      async sendToSession() { return { admission: "accepted", delivery: "start_now" }; },
    },
  };
  try {
    await activate(ctx, { bridgeFile, cloudConfigFile: cloudFile,
      cloudOptions: { ...BASE_OPTS } });
    const info = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
    const headers = { Authorization: `Bearer ${info.token}`, "Content-Type": "application/json" };
    await waitFor(async () => {
      const r = await fetch(`http://127.0.0.1:${info.port}/cloud/status`, { headers });
      return r.ok && (await r.json()).connected;
    }, 3000);
    stub.st.unknownSeatFor = seat("s2");
    const res = await fetch(`http://127.0.0.1:${info.port}/cloud/bind`, {
      method: "POST", headers,
      body: JSON.stringify({ seat: seat("s2"), sessionId: "sess2" }),
    });
    assert.equal(res.status, 404);
    const body = await res.json();
    assert.equal(body.error, "unknown_seat");
    const st = await (await fetch(`http://127.0.0.1:${info.port}/cloud/status`, { headers })).json();
    assert.equal(st.last_error, "unknown_seat");
    assert.ok(st.diag.recent_events.some((e) => e.type === "lease_404"
      && e.code === "unknown_seat" && e.seat === seat("s2")));
    const disk = JSON.parse(fs.readFileSync(cloudFile, "utf8"));
    assert.equal(Object.hasOwn(disk.seats, seat("s2")), false, "unknown_seat bind 不得脏写配置");
  } finally {
    await deactivate();
    await stub.close();
  }
});

test("V-2-3 ZCode H9: processAutoBind unknown_seat records diagnostics without dirty write", async () => {
  const stub = makeCloudStub();
  const port = await stub.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = mkTmp("zcode-b53-h9-auto-");
  const cloudFile = writeCloudFile(dir, base, {
    [seat("s1")]: { sessionId: "sess1", waitIdle: false, waitIdleTimeoutS: 300 },
  });
  const client = mkClient(cloudFile, async () => ({ state: "idle", reason: "idle" }));
  try {
    client.start();
    await waitFor(() => client.state === "connected" && client.lease?.leaseId, 3000);
    const next = JSON.parse(JSON.stringify(client.config));
    next.seats[seat("s2")] = { sessionId: "sess2-old", waitIdle: false, waitIdleTimeoutS: 300 };
    client.useConfig(next);
    stub.st.unknownSeatFor = seat("s2");
    await client.processAutoBind({ seatKey: seat("s2"), sessionId: "sess2-new",
      configEpoch: client.configEpoch });
    assert.equal(client.lastError, "unknown_seat");
    assert.ok(client.diag.snapshot().some((e) => e.type === "lease_404"
      && e.code === "unknown_seat" && e.seat === seat("s2")));
    const disk = JSON.parse(fs.readFileSync(cloudFile, "utf8"));
    assert.equal(Object.hasOwn(disk.seats, seat("s2")), false,
      "processAutoBind unknown_seat 不得脏写配置");
  } finally {
    client.close();
    await stub.close();
  }
});
