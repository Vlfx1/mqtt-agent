// 批 53 T2：AGY H9 unknown_seat 全路径（connect/renew/conflict_probe/bind/auto_bind）。
import test, { after } from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";

import { CloudClient } from "../lib/cloud_sse.mjs";
import { probeOneConflict } from "../lib/conflict_probe.mjs";
import { writeCloudConfigAtomic } from "../lib/config.mjs";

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
    epoch: "e5300001", leaseId: null, leases: [], streams: [],
    backlogHits: 0, offlines: [], unknownSeatFor: null,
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
        if (st.unknownSeatFor && seats.includes(st.unknownSeatFor)) {
          json(404, { ok: false, error: "unknown_seat", seat: st.unknownSeatFor });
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
  const file = path.join(dir, "antigravity-wake-cloud.json");
  writeCloudConfigAtomic(file, {
    version: 1, url: base, token: TOKEN, machine: "m1", seats,
  });
  return file;
}

const agentapi = {
  buildSpawnEnv: (credentials, baseEnv = {}) => ({ ...baseEnv }),
  resolveBaseArgv: () => ["agentapi"],
  sendMessage: async () => ({ ok: true, mode: "direct", ackItems: [] }),
  getConversationMetadata: async () => ({ state: "ok", detail: "" }),
};

const BASE_OPTS = {
  requestTimeoutMs: 1000, reconnectBaseMs: 5000, reconnectMaxMs: 10000,
  reconnectJitter: 0, sseIdleTimeoutMs: 5000, heartbeatFallbackMs: 10000,
  conflictProbeIntervalMs: 5000,
  pollIntervalMs: 5, idleSettleMs: 1, postPushCooldownMs: 0, queuedCooldownMs: 0,
  waitIdleTimeoutMs: 100, errorCooldownMs: 5,
  backlogSinceMinMs: 600000, backlogSinceMaxMs: 86400000, backlogLimit: 50,
  backlogRetryBaseMs: 50, backlogRetryMaxMs: 100,
};

function mkClient(cloudFile) {
  return new CloudClient({
    cloudConfigFile: cloudFile, env: {}, agentapi,
    options: { ...BASE_OPTS }, log: () => {},
  });
}

test("V-2-3 AGY H9: unknown_seat connect/renew/conflict_probe preserve reusable and back off", async () => {
  const stub = makeCloudStub();
  const port = await stub.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = mkTmp("agy-b53-h9-");
  const cloudFile = writeCloudFile(dir, base, {
    [seat("s1")]: { conversationId: "c1", waitIdle: false, waitIdleTimeoutS: 300 },
  });
  const oldId = "9".repeat(32);
  const client = mkClient(cloudFile);
  try {
    client.reusableLeaseId = oldId;
    stub.st.unknownSeatFor = seat("s1");
    client.start();
    await waitFor(() => client.lastError === "unknown_seat" && client.reconnectTimer, 2000);
    assert.equal(client.staleHealTimer, undefined, "AGY 不加 H5 stale 定时器");
    assert.equal(client.reusableLeaseId, oldId, "unknown_seat 不得清 reusableLeaseId");
    assert.ok(client.diag.snapshot().some((e) => e.type === "lease_404"
      && e.code === "unknown_seat" && e.seat === seat("s1")));
    const before = client.diag.snapshot().length;
    client.handleLeaseFailure({ status: 404, json: { ok: false,
      error: "unknown_seat", seat: seat("s1") } });
    assert.equal(client.diag.snapshot().length, before, "连续同错不得重复写 WakeDiag");
    client.close();

    const c2 = mkClient(cloudFile);
    try {
      stub.st.unknownSeatFor = null;
      c2.start();
      await waitFor(() => c2.state === "connected" && c2.lease?.leaseId, 3000);
      c2.seatsState.set(seat("s1"), "conflict");
      stub.st.unknownSeatFor = seat("s1");
      await probeOneConflict(c2, seat("s1"));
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

test("V-2-3 AGY H9: bindManual/runAutoBind unknown_seat record diagnostics without dirty write", async () => {
  const stub = makeCloudStub();
  const port = await stub.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = mkTmp("agy-b53-h9-bind-");
  const cloudFile = writeCloudFile(dir, base, {
    [seat("s1")]: { conversationId: "c1", waitIdle: false, waitIdleTimeoutS: 300 },
  });
  try {
    for (const mode of ["bindManual", "runAutoBind"]) {
      const client = mkClient(cloudFile);
      try {
        stub.st.unknownSeatFor = null;
        client.start();
        await waitFor(() => client.state === "connected" && client.lease?.leaseId, 3000);
        const next = JSON.parse(JSON.stringify(client.config));
        next.seats[seat("s2")] = { conversationId: "c2-old", waitIdle: false, waitIdleTimeoutS: 300 };
        client.useConfig(next);
        stub.st.unknownSeatFor = seat("s2");
        if (mode === "bindManual") {
          const out = await client.bindManual({ seat: seat("s2"), conversationId: "c2-new" });
          assert.equal(out.status, 404);
        } else {
          await client.runAutoBind({ seatKey: seat("s2"), conversationId: "c2-new",
            configEpoch: client.configEpoch });
        }
        assert.equal(client.lastError, "unknown_seat");
        assert.ok(client.diag.snapshot().some((e) => e.type === "lease_404"
          && e.code === "unknown_seat" && e.seat === seat("s2")));
        const disk = JSON.parse(fs.readFileSync(cloudFile, "utf8"));
        assert.equal(Object.hasOwn(disk.seats, seat("s2")), false,
          `${mode} unknown_seat 不得脏写配置`);
      } finally {
        client.close();
      }
    }
  } finally {
    await stub.close();
  }
});
