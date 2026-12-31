// 批51 T2（V-2-2 / D-3=A）：在途 lease + deactivate 10 轮并发竞态（0 假在线）
// 与 404 lease_offline 立即清持久 lease 换新 ID 自愈（含 unknown_seat 不误清）。
import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";

import { activate, deactivate } from "../index.js";
import { CloudClient } from "../lib/cloud_sse.js";
import { writeCloudConfigAtomic, tokenId } from "../lib/config.js";

const NS = "b51ns";
const TOKEN = "d".repeat(64);
const seat = (id) => `${id}@${NS}`;
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 4000, step = 10, label = "") {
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

function mkCloud() {
  const st = {
    epoch: "e5100001", leases: [], live: new Set(), streams: [], tombstones: new Set(),
    offlines: [], leaseReqs: 0, leaseDelayMs: 0, heartbeatS: 10, unknownSeat: false,
  };
  const server = http.createServer((req, res) => {
    const u = new URL(req.url, "http://127.0.0.1");
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", async () => {
      let body = null;
      if (chunks.length) { try { body = JSON.parse(Buffer.concat(chunks).toString("utf8")); } catch { body = null; } }
      const json = (code, obj) => {
        if (res.writableEnded) return;
        res.writeHead(code, { "Content-Type": "application/json", "Cache-Control": "no-store" });
        res.end(JSON.stringify(obj));
      };
      if (req.headers.authorization !== `Bearer ${TOKEN}`) {
        json(401, { ok: false, error: "unauthorized" }); return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/lease") {
        st.leaseReqs += 1; st.leases.push(body || {});
        if (st.leaseDelayMs > 0) await wait(st.leaseDelayMs);
        const copy = body || {};
        if (copy.lease_id && st.tombstones.has(copy.lease_id)) {
          json(404, { ok: false, error: "lease_offline" }); return;
        }
        if (st.unknownSeat) {
          json(404, { ok: false, error: "unknown_seat", seat: `ghost@${NS}` }); return;
        }
        const leaseId = copy.lease_id || crypto.randomBytes(16).toString("hex");
        st.live.add(leaseId);
        const seats = Array.isArray(copy.seats) ? copy.seats : [];
        json(200, { ok: true, v: 1, lease_id: leaseId, holder: `cloud-${leaseId.slice(0, 8)}`,
          machine: copy.machine || "m1", ttl_s: 5, heartbeat_s: st.heartbeatS, epoch: st.epoch,
          last_event_id: `${st.epoch}-0`,
          seats: seats.map((key) => {
            const at = key.indexOf("@");
            return { id: key.slice(0, at), ns: key.slice(at + 1), state: "active" };
          }), warnings: [], caps: ["ack", "group"] });
        return;
      }
      if (req.method === "GET" && u.pathname === "/mcp/wake/stream") {
        const leaseId = u.searchParams.get("lease_id");
        if (!st.live.has(leaseId)) { json(404, { ok: false, error: "unknown_lease" }); return; }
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
        json(200, { ok: true, v: 1, epoch: st.epoch,
          last_event_id: `${st.epoch}-0`, items: [] }); return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/ack") {
        json(200, { ok: true, v: 1, acked: true, duplicate: false }); return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/offline") {
        st.offlines.push(body || {});
        const lid = body && body.lease_id;
        if (lid) { st.live.delete(lid); st.tombstones.add(lid); }
        json(200, { ok: true, v: 1, released: [] }); return;
      }
      json(404, { ok: false, error: "not_found" });
    });
  });
  return {
    st,
    listen: () => new Promise((r) => server.listen(0, "127.0.0.1", () => r(server.address().port))),
    close: () => new Promise((r) => {
      for (const s of st.streams) { try { s.res.destroy(); } catch { /* ignore */ } }
      try { server.closeAllConnections(); } catch { /* ignore */ }
      server.close(() => r());
    }),
  };
}

const FAST = {
  reconnectBaseMs: 10, reconnectMaxMs: 40, reconnectJitter: 0, requestTimeoutMs: 1000,
  heartbeatFallbackMs: 10000, sseIdleTimeoutMs: 2000, conflictProbeIntervalMs: 30,
};

function mkClient(cloudFile, opts = {}) {
  return new CloudClient({
    ctx: {}, bridgeToken: "bridge-token-12345678", cloudConfigFile: cloudFile,
    options: { ...FAST, ...opts },
    probe: async () => ({ state: "idle" }),
    deliver: async () => ({ ok: true, mode: "direct" }),
    log: () => {},
  });
}

function writeCfg(file, base, seats) {
  writeCloudConfigAtomic(file, { version: 1, url: base, token: TOKEN, machine: "m1", seats });
}
const seatEntry = { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 300 };
function readLease(file) {
  try { return JSON.parse(fs.readFileSync(file, "utf8")); } catch { return null; }
}

test("V-2-2 ZCode: 10 rounds in-flight lease + deactivate => bounded wait + zero live lease", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  cloud.st.leaseDelayMs = 80;
  const ctx = {
    extension: { id: "zcode-mqtt-wake", version: "0.6.6", path: "/tmp", dataPath: "/tmp" },
    sessions: {
      async readSession() { return { view: "summary", summary: { status: "idle" } }; },
      async sendToSession() { return { admission: "accepted", delivery: "start_now" }; },
    },
  };
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "zcode-b51-race-"));
  try {
    for (let i = 0; i < 10; i += 1) {
      const round = path.join(dir, `r${i}`);
      fs.mkdirSync(round);
      const cloudFile = path.join(round, "cloud.json");
      const bridgeFile = path.join(round, "bridge.json");
      writeCfg(cloudFile, base, { [seat("s1")]: seatEntry });
      const before = cloud.st.leaseReqs;
      await activate(ctx, { bridgeFile, cloudConfigFile: cloudFile,
        cloudOptions: { ...FAST, pollIntervalMs: 5, idleSettleMs: 5 } });
      await waitFor(() => cloud.st.leaseReqs > before, 2500);
      const t0 = performance.now();
      await deactivate();
      const elapsed = performance.now() - t0;
      assert.ok(elapsed < 600, `round ${i}: deactivate blocked ${elapsed}ms`);
      await waitFor(() => cloud.st.live.size === 0, 1500);
      assert.equal(cloud.st.live.size, 0, `round ${i} left a live lease (fake online)`);
      assert.equal(cloud.st.streams.length, 0, `round ${i} left stream open`);
    }
    assert.ok(cloud.st.offlines.length >= 10, `offlines=${cloud.st.offlines.length}`);
    for (const o of cloud.st.offlines) {
      assert.match(String(o.lease_id || ""), /^[0-9a-f]{32}$/);
    }
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("V-2-2 ZCode: lease_offline 404 clears persisted id and re-leases new id immediately", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "zcode-b51-offline-"));
  const cloudFile = path.join(dir, "cloud.json");
  const leaseFile = path.join(dir, "zcode-wake-lease.json");
  const oldId = "a".repeat(32);
  writeCfg(cloudFile, base, { [seat("s1")]: seatEntry });
  fs.writeFileSync(leaseFile, JSON.stringify({
    v: 1, lease_id: oldId, url: base, token_id: tokenId(TOKEN), pid: 99999999,
  }));
  cloud.st.tombstones.add(oldId);
  const client = mkClient(cloudFile);
  try {
    const t0 = performance.now();
    client.start();
    await waitFor(() => client.state === "connected" && client.lease?.leaseId, 2500);
    const elapsed = performance.now() - t0;
    assert.equal(cloud.st.leases[0].lease_id, oldId, "first attempt must carry persisted id");
    assert.equal(cloud.st.leases.length, 2, `expected exactly one retry, got ${cloud.st.leases.length}`);
    assert.ok(!("lease_id" in cloud.st.leases[1]), "retry must drop old lease_id");
    assert.notEqual(client.lease.leaseId, oldId);
    assert.equal(readLease(leaseFile).lease_id, client.lease.leaseId);
    assert.equal(client.reusableLeaseId, client.lease.leaseId);
    assert.ok(elapsed < 1500, `self-heal took ${elapsed}ms`);
  } finally {
    client.close(); await cloud.close(); fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("V-2-2 ZCode: unknown_seat 404 never clears reusable/persisted lease", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "zcode-b51-unknown-"));
  const cloudFile = path.join(dir, "cloud.json");
  const leaseFile = path.join(dir, "zcode-wake-lease.json");
  const oldId = "b".repeat(32);
  writeCfg(cloudFile, base, { [seat("s1")]: seatEntry });
  fs.writeFileSync(leaseFile, JSON.stringify({
    v: 1, lease_id: oldId, url: base, token_id: tokenId(TOKEN), pid: 99999999,
  }));
  cloud.st.unknownSeat = true;
  const client = mkClient(cloudFile);
  try {
    client.start();
    await waitFor(() => cloud.st.leases.length >= 1, 2000);
    await wait(40); // negative settle window: unknown_seat must not drop persisted lease
    assert.equal(cloud.st.leases[0].lease_id, oldId);
    assert.equal(client.reusableLeaseId, oldId, "unknown_seat must not drop reusableLeaseId");
    assert.equal(readLease(leaseFile).lease_id, oldId, "unknown_seat must not delete persisted lease");
  } finally {
    client.close(); await cloud.close(); fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("V-2-2 ZCode: renewLease / probe 404 lease_offline drops old id and re-leases new id", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "zcode-b51-renew-"));
  const cloudFile = path.join(dir, "cloud.json");
  const leaseFile = path.join(dir, "zcode-wake-lease.json");
  writeCfg(cloudFile, base, { [seat("s1")]: seatEntry });
  cloud.st.heartbeatS = 0.05;
  const client = mkClient(cloudFile, { heartbeatFallbackMs: 50 });
  try {
    client.start();
    await waitFor(() => client.state === "connected" && client.lease?.leaseId, 2500);
    const id1 = client.lease.leaseId;
    cloud.st.tombstones.add(id1);
    await waitFor(() => client.lease?.leaseId && client.lease.leaseId !== id1
      && client.state === "connected", 2500);
    const id2 = client.lease.leaseId;
    assert.notEqual(id2, id1);
    assert.equal(client.reusableLeaseId, id2);
    assert.equal(readLease(leaseFile).lease_id, id2);
    const retry = cloud.st.leases.find((b) => b.lease_id === id1);
    const fresh = cloud.st.leases.filter((b) => !b.lease_id);
    assert.ok(retry && fresh.length >= 1, "lease_offline must lead to a fresh lease without old id");
    // probe 分支同样收敛
    cloud.st.tombstones.add(id2);
    await client.probeOneConflict(seat("s1"));
    await waitFor(() => client.lease?.leaseId && client.lease.leaseId !== id2
      && client.state === "connected", 2500);
    assert.notEqual(client.lease.leaseId, id2);
    assert.equal(readLease(leaseFile).lease_id, client.lease.leaseId);
  } finally {
    client.close(); await cloud.close(); fs.rmSync(dir, { recursive: true, force: true });
  }
});
