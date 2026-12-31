// 批51 T2（V-2-2 / D-3=A）：Antigravity 在途 lease + fireOffline 10 轮并发竞态（0 假在线）
// 与 404 lease_offline 立即清持久 lease 换新 ID 自愈（renew / probe / bind，unknown_seat 不误清）。
import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { CloudClient } from "../lib/cloud_sse.mjs";
import { writeCloudConfigAtomic, tokenId } from "../lib/config.mjs";
import { probeConflicts } from "../lib/conflict_probe.mjs";
import { bindManual } from "../lib/auto_bind.mjs";

const PLUGIN_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

const NS = "b51ns";
const TOKEN = "e".repeat(64);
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

const fakeAgentapi = {
  buildSpawnEnv: () => ({}),
  sendMessage: async () => ({ ok: true, mode: "direct" }),
  getConversationMetadata: async () => ({ state: "ok" }),
};

function mkCloud() {
  const st = {
    epoch: "e5200001", leases: [], live: new Set(), streams: [], tombstones: new Set(),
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
    cloudConfigFile: cloudFile, dataDir: path.dirname(cloudFile), env: {},
    agentapi: fakeAgentapi, options: { ...FAST, ...opts }, log: () => {},
  });
}

function writeCfg(file, base, seats) {
  writeCloudConfigAtomic(file, { version: 1, url: base, token: TOKEN, machine: "m1", seats });
}
const seatEntry = { conversationId: "conv1", waitIdle: true, waitIdleTimeoutS: 300 };
const leaseFileOf = (cloudFile) => path.join(path.dirname(cloudFile), "antigravity-wake-lease.json");
function readLease(file) {
  try { return JSON.parse(fs.readFileSync(file, "utf8")); } catch { return null; }
}

test("V-2-2 AGY: 10 rounds in-flight lease + fireOffline => bounded wait + zero live lease", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  cloud.st.leaseDelayMs = 80;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "agy-b51-race-"));
  try {
    for (let i = 0; i < 10; i += 1) {
      const round = path.join(dir, `r${i}`);
      fs.mkdirSync(round);
      const cloudFile = path.join(round, "cloud.json");
      writeCfg(cloudFile, base, { [seat("s1")]: seatEntry });
      const before = cloud.st.leaseReqs;
      const client = mkClient(cloudFile);
      client.start();
      await waitFor(() => cloud.st.leaseReqs > before, 2500);
      const t0 = performance.now();
      await Promise.race([client.fireOffline(), wait(300)]);
      const elapsed = performance.now() - t0;
      client.close();
      assert.ok(elapsed < 600, `round ${i}: fireOffline blocked ${elapsed}ms`);
      await waitFor(() => cloud.st.live.size === 0, 1500);
      assert.equal(cloud.st.live.size, 0, `round ${i} left a live lease (fake online)`);
      assert.equal(cloud.st.streams.length, 0, `round ${i} left stream open`);
    }
    assert.ok(cloud.st.offlines.length >= 10, `offlines=${cloud.st.offlines.length}`);
    for (const o of cloud.st.offlines) assert.match(String(o.lease_id || ""), /^[0-9a-f]{32}$/);
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("V-2-2 AGY: lease_offline 404 clears persisted id and re-leases new id immediately", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "agy-b51-offline-"));
  const cloudFile = path.join(dir, "cloud.json");
  const leaseFile = leaseFileOf(cloudFile);
  const oldId = "a".repeat(32);
  writeCfg(cloudFile, base, { [seat("s1")]: seatEntry });
  fs.writeFileSync(leaseFile, JSON.stringify({
    v: 1, lease_id: oldId, url: base, token_id: tokenId(TOKEN), pid: 99999999,
  }));
  cloud.st.tombstones.add(oldId);
  const client = mkClient(cloudFile);
  try {
    client.start();
    await waitFor(() => client.state === "connected" && client.lease?.leaseId, 2500);
    assert.equal(cloud.st.leases[0].lease_id, oldId);
    assert.equal(cloud.st.leases.length, 2, `expected one retry, got ${cloud.st.leases.length}`);
    assert.ok(!("lease_id" in cloud.st.leases[1]), "retry must drop old lease_id");
    assert.notEqual(client.lease.leaseId, oldId);
    assert.equal(readLease(leaseFile).lease_id, client.lease.leaseId);
    assert.equal(client.reusableLeaseId, client.lease.leaseId);
  } finally {
    client.close(); await cloud.close(); fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("V-2-2 AGY: unknown_seat 404 never clears reusable/persisted lease", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "agy-b51-unknown-"));
  const cloudFile = path.join(dir, "cloud.json");
  const leaseFile = leaseFileOf(cloudFile);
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
    assert.equal(client.reusableLeaseId, oldId);
    assert.equal(readLease(leaseFile).lease_id, oldId);
  } finally {
    client.close(); await cloud.close(); fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("V-2-2 AGY: renewLease / conflict probe / bindManual 404 lease_offline drop old id + re-lease", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "agy-b51-renew-"));
  const cloudFile = path.join(dir, "cloud.json");
  const leaseFile = leaseFileOf(cloudFile);
  writeCfg(cloudFile, base, { [seat("s1")]: seatEntry, [seat("s2")]: { ...seatEntry, conversationId: "conv2" } });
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
    assert.equal(client.reusableLeaseId, id2);
    assert.equal(readLease(leaseFile).lease_id, id2);
    assert.ok(cloud.st.leases.some((b) => b.lease_id === id1));
    assert.ok(cloud.st.leases.some((b) => !b.lease_id));
    // conflict probe 分支：s1 标 conflict，探针带旧 id 撞 lease_offline → 清旧换新
    client.seatsState.set(seat("s1"), "conflict");
    cloud.st.tombstones.add(id2);
    await probeConflicts(client);
    await waitFor(() => client.lease?.leaseId && client.lease.leaseId !== id2
      && client.state === "connected", 2500);
    const id3 = client.lease.leaseId;
    assert.equal(readLease(leaseFile).lease_id, id3);
    // bindManual 分支：手动绑定带旧 id 撞 lease_offline → 清旧换新
    client.seatsState.set(seat("s1"), "active");
    cloud.st.tombstones.add(id3);
    const bound = await bindManual(client, { seat: seat("s1"), sessionId: "sess-new" });
    assert.equal(bound.status, 404);
    await waitFor(() => client.lease?.leaseId && client.lease.leaseId !== id3
      && client.state === "connected", 2500);
    assert.equal(readLease(leaseFile).lease_id, client.lease.leaseId);
  } finally {
    client.close(); await cloud.close(); fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("V-2-2 AGY: real bin/server.mjs stdin-end compensates late 240ms lease with offline", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  cloud.st.leaseDelayMs = 240;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "agy-b51-server-"));
  const cloudFile = path.join(dir, "cloud.json");
  const bridgeFile = path.join(dir, "bridge.json");
  writeCfg(cloudFile, base, { [seat("s1")]: seatEntry });
  const env = { ...process.env, ANTIGRAVITY_WAKE_DEBUG: "0" };
  delete env.ANTIGRAVITY_WAKE_OPTIONS;
  const before = cloud.st.leaseReqs;
  const child = spawn(process.execPath, [
    path.join(PLUGIN_DIR, "bin", "server.mjs"),
    "--cloud-config", cloudFile,
    "--bridge-file", bridgeFile,
    "--data-dir", dir,
    "--options", JSON.stringify(FAST),
  ], { cwd: PLUGIN_DIR, stdio: ["pipe", "pipe", "pipe"], env });
  let stderr = "";
  child.stderr.on("data", (chunk) => { stderr += chunk.toString("utf8"); });
  let timer = null;
  const exited = new Promise((resolve, reject) => {
    timer = setTimeout(() => {
      try { child.kill(); } catch { /* ignore */ }
      reject(new Error(`server.mjs exit timeout; stderr=${stderr}`));
    }, 4000);
    child.once("exit", (code, signal) => { clearTimeout(timer); resolve({ code, signal }); });
    child.once("error", (err) => { clearTimeout(timer); reject(err); });
  });
  try {
    await waitFor(() => cloud.st.leaseReqs > before && fs.existsSync(bridgeFile), 2500);
    const t0 = performance.now();
    child.stdin.end();
    const { code } = await exited;
    assert.equal(code, 0, `server.mjs should exit 0; stderr=${stderr}`);
    const elapsed = performance.now() - t0;
    assert.ok(elapsed >= 200 && elapsed < 2000, `exit window ${elapsed}ms out of bounds`);
    assert.ok(cloud.st.leases.length > before, "late lease request/response missing");
    assert.equal(cloud.st.live.size, 0, "server.mjs exit left a live lease (fake online)");
    const off = cloud.st.offlines[cloud.st.offlines.length - 1];
    assert.ok(off, "no /mcp/wake/offline after late lease");
    assert.match(String(off.lease_id || ""), /^[0-9a-f]{32}$/);
    assert.ok(cloud.st.tombstones.has(off.lease_id), "late lease id not offline/tombstoned");
  } finally {
    try { child.kill(); } catch { /* ignore */ }
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("V-2-2 AGY: real bin/server.mjs stdin-end waits cold 800ms lease then offlines", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  cloud.st.leaseDelayMs = 800;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "agy-b51-server-cold-"));
  const cloudFile = path.join(dir, "cloud.json");
  const bridgeFile = path.join(dir, "bridge.json");
  writeCfg(cloudFile, base, { [seat("s1")]: seatEntry });
  const env = { ...process.env, ANTIGRAVITY_WAKE_DEBUG: "0" };
  delete env.ANTIGRAVITY_WAKE_OPTIONS;
  const before = cloud.st.leaseReqs;
  const child = spawn(process.execPath, [
    path.join(PLUGIN_DIR, "bin", "server.mjs"),
    "--cloud-config", cloudFile,
    "--bridge-file", bridgeFile,
    "--data-dir", dir,
    "--options", JSON.stringify(FAST),
  ], { cwd: PLUGIN_DIR, stdio: ["pipe", "pipe", "pipe"], env });
  let stderr = "";
  child.stderr.on("data", (chunk) => { stderr += chunk.toString("utf8"); });
  let timer = null;
  const exited = new Promise((resolve, reject) => {
    timer = setTimeout(() => {
      try { child.kill(); } catch { /* ignore */ }
      reject(new Error(`server.mjs cold exit timeout; stderr=${stderr}`));
    }, 6000);
    child.once("exit", (code, signal) => { clearTimeout(timer); resolve({ code, signal }); });
    child.once("error", (err) => { clearTimeout(timer); reject(err); });
  });
  try {
    await waitFor(() => cloud.st.leaseReqs > before && fs.existsSync(bridgeFile), 2500);
    const t0 = performance.now();
    child.stdin.end();
    const { code } = await exited;
    assert.equal(code, 0, `server.mjs should exit 0; stderr=${stderr}`);
    const elapsed = performance.now() - t0;
    assert.ok(elapsed >= 700 && elapsed < 3000, `cold 800ms exit window ${elapsed}ms out of bounds`);
    assert.ok(cloud.st.leases.length > before, "late cold lease request/response missing");
    assert.equal(cloud.st.live.size, 0, "server.mjs exit left a cold live lease (fake online)");
    const off = cloud.st.offlines[cloud.st.offlines.length - 1];
    assert.ok(off, "no /mcp/wake/offline after cold late lease");
    assert.match(String(off.lease_id || ""), /^[0-9a-f]{32}$/);
    assert.ok(cloud.st.tombstones.has(off.lease_id), "cold late lease id not offline/tombstoned");
  } finally {
    try { child.kill(); } catch { /* ignore */ }
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("V-2-2 AGY: zero in-flight fireOffline skips wait and offlines known lease fast", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "agy-b51-fast-"));
  const cloudFile = path.join(dir, "cloud.json");
  writeCfg(cloudFile, base, { [seat("s1")]: seatEntry });
  const client = mkClient(cloudFile);
  try {
    client.start();
    await waitFor(() => client.state === "connected" && client.lease?.leaseId
      && client.inflightLeases.size === 0, 2500);
    const before = cloud.st.offlines.length;
    const t0 = performance.now();
    await client.fireOffline();
    const elapsed = performance.now() - t0;
    assert.ok(elapsed < 120, `zero-inflight fireOffline blocked ${elapsed}ms`);
    assert.equal(cloud.st.live.size, 0, "known lease not offlined on fast path");
    assert.ok(cloud.st.offlines.length > before, "no offline on zero-inflight fast path");
  } finally {
    client.close(); await cloud.close(); fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("V-2-2 AGY: known lease + slow in-flight renew uses waitMs then tombstones old id", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "agy-b51-known-"));
  const cloudFile = path.join(dir, "cloud.json");
  writeCfg(cloudFile, base, { [seat("s1")]: seatEntry });
  const client = mkClient(cloudFile);
  try {
    client.start();
    await waitFor(() => client.state === "connected" && client.lease?.leaseId
      && client.inflightLeases.size === 0, 2500);
    const oldId = client.lease.leaseId;
    cloud.st.leaseDelayMs = 800;
    const beforeReq = cloud.st.leaseReqs;
    const renew = client.renewLease().catch(() => {});
    await waitFor(() => cloud.st.leaseReqs > beforeReq, 1500);
    const t0 = performance.now();
    await client.fireOffline();
    const elapsed = performance.now() - t0;
    assert.ok(elapsed < 500, `known-lease shutdown waited ${elapsed}ms`);
    assert.equal(cloud.st.live.size, 0, "known lease not offlined");
    assert.ok(cloud.st.tombstones.has(oldId), "known lease id not tombstoned");
    client.close();
    await renew;                       // 等迟到 renew 的 800ms 服务端延迟自然返回
    assert.equal(cloud.st.live.size, 0, "late renew resurrected a live lease");
  } finally {
    client.close(); await cloud.close(); fs.rmSync(dir, { recursive: true, force: true });
  }
});
