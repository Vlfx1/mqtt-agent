// 批48 T3：持久化 lease_id（D-4=B）+ 60s 非 force conflict 探针 + replaced/expired
// 统一状态机 + stale 守卫/贯通 + configEpoch 竞态闭合（Antigravity 1.9.0）。
import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";

import * as C from "../lib/config.mjs";
import { CloudClient } from "../lib/cloud_sse.mjs";
import { probeConflicts } from "../lib/conflict_probe.mjs";

const TOKEN = "d".repeat(64);
const NS = "b48agy";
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
function tmpWork() {
  return fs.mkdtempSync(path.join(os.tmpdir(), "agy-b48-"));
}
function fakeAgentapi(overrides = {}) {
  return {
    buildSpawnEnv: (credentials, baseEnv = {}) => ({ ...baseEnv }),
    resolveBaseArgv: () => ["agentapi"],
    sendMessage: async () => ({ ok: true, mode: "direct" }),
    getConversationMetadata: async () => ({ state: "ok", detail: "" }),
    ...overrides,
  };
}

function mkCloud() {
  const st = {
    epoch: "e4800002", leaseId: null, leases: [], streams: [], requests: [],
    heldSeats: new Set(), forbiddenLeaseIds: new Set(), auth401: false,
    malformedLease: false, leaseDelayMs: 0, seq: 0,
  };
  const server = http.createServer((req, res) => {
    const u = new URL(req.url, "http://127.0.0.1");
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", async () => {
      let body = null;
      if (chunks.length) {
        try { body = JSON.parse(Buffer.concat(chunks).toString("utf8")); } catch { body = null; }
      }
      st.requests.push({ method: req.method, path: u.pathname, body });
      const json = (code, obj) => {
        if (res.writableEnded) return;
        res.writeHead(code, { "Content-Type": "application/json", "Cache-Control": "no-store" });
        res.end(JSON.stringify(obj));
      };
      if (st.auth401 || req.headers.authorization !== `Bearer ${TOKEN}`) {
        json(401, { ok: false, error: "unauthorized" }); return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/lease") {
        const copy = body ? { ...body } : {};
        st.leases.push(copy);
        if (st.leaseDelayMs > 0) await wait(st.leaseDelayMs);
        if (copy.lease_id && st.forbiddenLeaseIds.has(copy.lease_id)) {
          json(403, { ok: false, error: "lease_forbidden" }); return;
        }
        const seats = Array.isArray(copy.seats) ? copy.seats : [];
        if (st.malformedLease) {
          json(200, { ok: true, v: 1, lease_id: "short", seats: [] }); return;
        }
        const conflict = copy.force !== true && seats.find((k) => st.heldSeats.has(k));
        if (conflict) {
          json(409, { ok: false, error: "lease_conflict", seat: conflict,
            holder: "cloud-deadbeef", machine: "other", heartbeat_age_s: 3 }); return;
        }
        const leaseId = copy.lease_id || crypto.randomBytes(16).toString("hex");
        st.leaseId = leaseId;
        json(200, {
          ok: true, v: 1, lease_id: leaseId, holder: `cloud-${leaseId.slice(0, 8)}`,
          machine: copy.machine || "m1", ttl_s: 5, heartbeat_s: 10, epoch: st.epoch,
          last_event_id: `${st.epoch}-${st.seq}`,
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
        res.on("close", () => {
          const i = st.streams.indexOf(stream);
          if (i >= 0) st.streams.splice(i, 1);
        });
        return;
      }
      if (req.method === "GET" && u.pathname === "/mcp/wake/backlog") {
        json(200, { ok: true, v: 1, epoch: st.epoch,
          last_event_id: `${st.epoch}-${st.seq}`, items: [] }); return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/ack") {
        json(200, { ok: true, v: 1, acked: true, duplicate: false }); return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/offline") {
        json(200, { ok: true, v: 1, released: body?.seats || [] }); return;
      }
      json(404, { ok: false, error: "not_found" });
    });
  });
  const emit = (event, data) => {
    st.seq += 1;
    const line = `id: ${st.epoch}-${st.seq}\nevent: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
    for (const s of [...st.streams]) { try { s.res.write(line); } catch { /* closed */ } }
  };
  return {
    st, server, emit,
    listen: () => new Promise((r) => server.listen(0, "127.0.0.1", () => r(server.address().port))),
    close: () => new Promise((r) => {
      for (const s of st.streams) { try { s.res.destroy(); } catch { /* ignore */ } }
      server.close(() => r());
    }),
  };
}

function writeConfig(file, base, seats) {
  C.writeCloudConfigAtomic(file, {
    version: 1, url: base, token: TOKEN, machine: "m1",
    seats: Object.fromEntries(Object.entries(seats).map(([k, conv]) =>
      [k, { conversationId: conv, waitIdle: true, waitIdleTimeoutS: 300 }])),
  });
}
function mkClient(cloudFile, opts = {}) {
  return new CloudClient({
    cloudConfigFile: cloudFile, dataDir: path.dirname(cloudFile), env: {},
    agentapi: opts.agentapi || fakeAgentapi(), options: {
      pollIntervalMs: 5, idleSettleMs: 5, postPushCooldownMs: 5, queuedCooldownMs: 5,
      waitIdleTimeoutMs: 100, errorCooldownMs: 5, reconnectBaseMs: 5, reconnectMaxMs: 20,
      reconnectJitter: 0, sseIdleTimeoutMs: 400, requestTimeoutMs: 1000,
      heartbeatFallbackMs: 10000, activityTtlMs: 5000,
      conflictProbeIntervalMs: 30, ...(opts.options || {}),
    },
    log: () => {},
  });
}
function readLease(file) {
  try { return JSON.parse(fs.readFileSync(file, "utf8")); } catch { return null; }
}

test("persisted lease_id: dead pid reuse; live pid blocked; url/token mismatch cleared", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "antigravity-wake-cloud.json");
  const leaseFile = path.join(dir, "antigravity-wake-lease.json");
  writeConfig(cloudFile, base, { [seat("s1")]: "c1" });
  try {
    const c1 = mkClient(cloudFile);
    c1.start();
    await waitFor(() => c1.state === "connected");
    const first = readLease(leaseFile);
    assert.ok(first && /^[0-9a-f]{32}$/.test(first.lease_id));
    assert.equal(first.url, base);
    assert.equal(first.v, 1);
    assert.equal(first.pid, process.pid);
    const oldId = first.lease_id;
    c1.close();

    fs.writeFileSync(leaseFile, JSON.stringify({ ...first, pid: 99999999 }));
    cloud.st.leases.length = 0;
    const c2 = mkClient(cloudFile);
    c2.start();
    await waitFor(() => c2.state === "connected");
    assert.equal(cloud.st.leases[0].lease_id, oldId, "须带入持久 lease_id");
    assert.equal(readLease(leaseFile).pid, process.pid);
    c2.close();

    const liveId = "e".repeat(32);
    fs.writeFileSync(leaseFile, JSON.stringify({
      v: 1, lease_id: liveId, url: base, token_id: first.token_id,
      pid: process.ppid, updated_at: new Date().toISOString(),
    }));
    cloud.st.leases.length = 0;
    const c3 = mkClient(cloudFile);
    c3.start();
    await waitFor(() => c3.state === "connected");
    assert.notEqual(cloud.st.leases[0].lease_id, liveId, "旧 pid 存活不得复用 lease_id");
    c3.close();

    fs.writeFileSync(leaseFile, JSON.stringify({
      v: 1, lease_id: liveId, url: "https://old.example/x", token_id: "00000000",
      pid: 99999999,
    }));
    const c4 = mkClient(cloudFile);
    c4.useConfig({ version: 1, url: base, token: TOKEN, machine: "m1",
      seats: { [seat("s1")]: { conversationId: "c1", waitIdle: true, waitIdleTimeoutS: 300 } } });
    assert.equal(c4.reusableLeaseId, null);
    assert.equal(fs.existsSync(leaseFile), false, "url/token_id 变更须清持久 lease 文件");
    c4.close();
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("403 lease_forbidden clears persisted lease_id and retries without lease_id", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "antigravity-wake-cloud.json");
  const leaseFile = path.join(dir, "antigravity-wake-lease.json");
  const oldId = "f".repeat(32);
  writeConfig(cloudFile, base, { [seat("s1")]: "c1" });
  fs.writeFileSync(leaseFile, JSON.stringify({
    v: 1, lease_id: oldId, url: base, token_id: C.tokenId(TOKEN), pid: 99999999,
  }));
  cloud.st.forbiddenLeaseIds.add(oldId);
  try {
    const client = mkClient(cloudFile);
    client.start();
    await waitFor(() => client.state === "connected");
    assert.equal(cloud.st.leases[0].lease_id, oldId);
    assert.ok(cloud.st.leases.some((b) => !b.lease_id), "403 后须无 lease_id 重试");
    assert.notEqual(readLease(leaseFile).lease_id, oldId);
    client.close();
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("replaced: all conflict, persisted cleared only on match; probe recovers without old lease_id", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "antigravity-wake-cloud.json");
  const leaseFile = path.join(dir, "antigravity-wake-lease.json");
  writeConfig(cloudFile, base, { [seat("s1")]: "c1", [seat("s2")]: "c2" });
  try {
    const client = mkClient(cloudFile);
    client.start();
    await waitFor(() => client.state === "connected"
      && client.seatsState.get(seat("s1")) === "active");
    const oldId = client.lease.leaseId;
    assert.equal(readLease(leaseFile).lease_id, oldId);
    cloud.st.heldSeats = new Set([seat("s1"), seat("s2")]);
    cloud.emit("lease_lost", { v: 1, reason: "replaced", seat: "*" });
    await waitFor(() => client.seatsState.get(seat("s1")) === "conflict"
      && client.seatsState.get(seat("s2")) === "conflict");
    assert.equal(fs.existsSync(leaseFile), false);
    assert.equal(client.reusableLeaseId, null);
    const before = cloud.st.leases.length;
    await waitFor(() => cloud.st.leases.length > before, 2000);
    const probes = cloud.st.leases.slice(before);
    assert.ok(probes.every((b) => !("force" in b) && b.force !== true));
    assert.ok(probes.every((b) => b.lease_id !== oldId));
    cloud.st.heldSeats.clear();
    await waitFor(() => client.state === "connected"
      && client.seatsState.get(seat("s1")) === "active"
      && client.seatsState.get(seat("s2")) === "active", 4000);
    client.close();

    // 磁盘 lease_id 不匹配（新进程写入）不得误删
    const otherDir = tmpWork();
    const otherFile = path.join(otherDir, "antigravity-wake-cloud.json");
    const otherLease = path.join(otherDir, "antigravity-wake-lease.json");
    writeConfig(otherFile, base, { [seat("s1")]: "c1" });
    const c2 = mkClient(otherFile);
    c2.useConfig({ version: 1, url: base, token: TOKEN, machine: "m1",
      seats: { [seat("s1")]: { conversationId: "c1", waitIdle: true, waitIdleTimeoutS: 300 } } });
    c2.lease = { leaseId: "1".repeat(32), seats: new Set([seat("s1")]) };
    const keep = { v: 1, lease_id: "2".repeat(32), url: base, token_id: "abcdabcd", pid: 123 };
    fs.writeFileSync(otherLease, JSON.stringify(keep));
    c2.onLeaseLost({ reason: "replaced", seat: "*" });
    assert.deepEqual(JSON.parse(fs.readFileSync(otherLease, "utf8")), keep);
    c2.close();
    fs.rmSync(otherDir, { recursive: true, force: true });
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("conflict probe partial: active seats + target, no force; stale guard; 401 stops", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "antigravity-wake-cloud.json");
  writeConfig(cloudFile, base, {
    [seat("s1")]: "c1", [seat("s2")]: "c2", [seat("s3")]: "c3",
    [seat("s-stale")]: "c-stale",
  });
  try {
    const client = mkClient(cloudFile);
    client.start();
    await waitFor(() => client.state === "connected"
      && client.seatsState.get(seat("s1")) === "active", 4000);
    client.markStale(seat("s-stale"), "session_not_found");
    assert.equal(client.seatsState.get(seat("s-stale")), "stale");
    assert.equal(client.status().seats[seat("s-stale")].staleReason, "session_not_found");

    cloud.st.heldSeats = new Set([seat("s2")]);
    cloud.emit("lease_lost", { v: 1, reason: "holder_overwritten", seat: seat("s2") });
    await waitFor(() => client.seatsState.get(seat("s2")) === "conflict");
    const before = cloud.st.leases.length;
    await waitFor(() => cloud.st.leases.length > before, 2000);
    const probes = cloud.st.leases.slice(before);
    const last = probes[probes.length - 1];
    assert.deepEqual([...last.seats].sort(),
      [seat("s1"), seat("s2"), seat("s3")].sort(), "探针必带全活跃席 + 目标 conflict 席");
    assert.ok(!last.seats.includes(seat("s-stale")), "stale 席绝不纳入探针");
    assert.ok(probes.every((b) => !("force" in b) && b.force !== true), "探针不得带 force");
    cloud.st.heldSeats.clear();
    await waitFor(() => client.seatsState.get(seat("s2")) === "active", 3000);
    assert.ok([...client.lease.seats].includes(seat("s2")));
    assert.ok(![...client.lease.seats].includes(seat("s-stale")));

    // applyLease 不得复活 stale 席（即使服务端响应列出）
    const forged = { status: 200, json: { ok: true, lease_id: client.lease.leaseId,
      seats: [seat("s1"), seat("s-stale")] } };
    assert.equal(client.applyLease(forged, "probe"), true);
    assert.equal(client.seatsState.get(seat("s-stale")), "stale");

    cloud.st.auth401 = true;
    cloud.emit("lease_lost", { v: 1, reason: "holder_overwritten", seat: seat("s3") });
    await waitFor(() => client.state === "auth_error", 2000);
    const settled = cloud.st.leases.length;
    await wait(160); // negative settle window: 401 must stop conflict probes
    assert.equal(cloud.st.leases.length, settled, "401 后必须停探");
    client.close();
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("full conflict (no active lease): probe recovers; no force", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "antigravity-wake-cloud.json");
  writeConfig(cloudFile, base, { [seat("s1")]: "c1", [seat("s2")]: "c2" });
  cloud.st.heldSeats = new Set([seat("s1"), seat("s2")]);
  try {
    const client = mkClient(cloudFile);
    client.start();
    await waitFor(() => client.seatsState.get(seat("s1")) === "conflict"
      && client.seatsState.get(seat("s2")) === "conflict", 4000);
    assert.equal(client.lease, null);
    const before = cloud.st.leases.length;
    await waitFor(() => cloud.st.leases.length >= before + 2, 3000);
    const probes = cloud.st.leases.slice(before);
    assert.ok(probes.every((b) => !("force" in b) && b.force !== true));
    assert.ok(probes.every((b) => !b.lease_id));
    cloud.st.heldSeats.clear();
    await waitFor(() => client.state === "connected"
      && client.seatsState.get(seat("s1")) === "active"
      && client.seatsState.get(seat("s2")) === "active", 4000);
    client.close();
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("stale clear paths: useConfig entry change clears; bindManual rebind clears; malformed no dirty write", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "antigravity-wake-cloud.json");
  writeConfig(cloudFile, base, { [seat("s1")]: "c1", [seat("s2")]: "c2" });
  try {
    const client = mkClient(cloudFile);
    client.start();
    await waitFor(() => client.state === "connected");
    client.markStale(seat("s2"), "session_not_found");
    assert.equal(client.eligibleSeats().includes(seat("s2")), false);
    // 变更会话（entry 变化）⇒ 清 stale 重建 gate
    const next = JSON.parse(JSON.stringify(client.config));
    next.seats[seat("s2")].conversationId = "c2-new";
    client.useConfig(next);
    assert.equal(client.staleReasons.has(seat("s2")), false, "useConfig 变更会话须清 stale");
    assert.notEqual(client.seatsState.get(seat("s2")), "stale");
    assert.equal(client.gates.has(seat("s2")), true);

    // stale 席位显式 rebind 成功须清 stale 并 active
    client.markStale(seat("s2"), "session_not_found");
    const bound = await client.bindManual({ seat: seat("s2"), conversationId: "c2-rebind" });
    assert.equal(bound.status, 200, JSON.stringify(bound));
    assert.equal(client.staleReasons.has(seat("s2")), false);
    assert.equal(client.seatsState.get(seat("s2")), "active");
    assert.equal(JSON.parse(fs.readFileSync(cloudFile, "utf8"))
      .seats[seat("s2")].conversationId, "c2-rebind");

    // 坏 200（非 32hex lease_id）先验 applyLease 再写盘：不脏写
    cloud.st.malformedLease = true;
    const bad = await client.bindManual({ seat: seat("s3"), conversationId: "c3" });
    assert.equal(bad.status, 503);
    assert.equal(bad.json.error, "lease_invalid");
    assert.equal(Object.hasOwn(JSON.parse(fs.readFileSync(cloudFile, "utf8")).seats, seat("s3")), false);
    cloud.st.malformedLease = false;
    client.close();
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("configEpoch: unbind during in-flight lease/probe never resurrects seat", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "antigravity-wake-cloud.json");
  writeConfig(cloudFile, base, { [seat("s1")]: "c1", [seat("s-race")]: "c-old" });
  try {
    cloud.st.leaseDelayMs = 80;
    const client = mkClient(cloudFile, {
      agentapi: fakeAgentapi({ getConversationMetadata: async () => ({ state: "ok" }) }),
    });
    client.useConfig(C.loadCloudConfig(cloudFile).config);
    const epoch = client.configEpoch;
    const beforeAutoLease = cloud.st.leases.length;
    const task = client.runAutoBind({ seatKey: seat("s-race"),
      conversationId: "c-new", configEpoch: epoch });
    await waitFor(() => cloud.st.leases.length > beforeAutoLease, 1500, 5,
      "auto-bind lease request in flight");
    const nextCfg = JSON.parse(JSON.stringify(client.config));
    delete nextCfg.seats[seat("s-race")];
    C.writeCloudConfigAtomic(cloudFile, nextCfg);
    client.useConfig(nextCfg);
    cloud.st.leaseDelayMs = 0;
    await task;
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(Object.hasOwn(client.config.seats, seat("s-race")), false);
    assert.equal(Object.hasOwn(JSON.parse(fs.readFileSync(cloudFile, "utf8")).seats,
      seat("s-race")), false, "await 期间 unbind 不得被回写复活");

    // bindManual 请求在途期间配置变化 ⇒ 409 config_changed 且不写盘
    cloud.st.leaseDelayMs = 60;
    const beforeManualLease = cloud.st.leases.length;
    const p = client.bindManual({ seat: seat("s-new"), conversationId: "c-new2" });
    await waitFor(() => cloud.st.leases.length > beforeManualLease, 1500, 5,
      "bindManual lease request in flight");
    const changed = JSON.parse(JSON.stringify(client.config));
    changed.seats[seat("s1")].conversationId = "c1-other";
    client.useConfig(changed);
    cloud.st.leaseDelayMs = 0;
    const res = await p;
    assert.equal(res.status, 409);
    assert.equal(res.json.error, "config_changed");
    assert.equal(Object.hasOwn(JSON.parse(fs.readFileSync(cloudFile, "utf8")).seats,
      seat("s-new")), false);
    client.close();
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("bindManual/runAutoBind: 403 lease_forbidden clears lease/file, 409 arms conflictTimer", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dirs = [];
  const newClient = (seats) => {
    const dir = tmpWork();
    dirs.push(dir);
    const cloudFile = path.join(dir, "antigravity-wake-cloud.json");
    writeConfig(cloudFile, base, seats);
    return { dir, cloudFile, leaseFile: path.join(dir, "antigravity-wake-lease.json") };
  };
  try {
    // bindManual 409：conflictTimer 必须排起
    {
      const w = newClient({ [seat("s1")]: "c1", [seat("s2")]: "c2" });
      const c = mkClient(w.cloudFile);
      c.start();
      await waitFor(() => c.state === "connected"
        && c.seatsState.get(seat("s2")) === "active");
      cloud.st.heldSeats = new Set([seat("s2")]);
      const r = await c.bindManual({ seat: seat("s2"), conversationId: "c2-new" });
      assert.equal(r.status, 409);
      assert.equal(c.seatsState.get(seat("s2")), "conflict");
      assert.ok(c.conflictTimer, "409 后必须排起 conflictTimer");
      cloud.st.heldSeats.clear();
      c.close();
    }
    // bindManual 403 lease_forbidden：清 lease + 持久文件，无异常
    {
      const w = newClient({ [seat("s1")]: "c1" });
      const c = mkClient(w.cloudFile);
      c.start();
      await waitFor(() => c.state === "connected" && fs.existsSync(w.leaseFile));
      const lid = readLease(w.leaseFile).lease_id;
      cloud.st.forbiddenLeaseIds.add(lid);
      const r = await c.bindManual({ seat: seat("s1"), conversationId: "c1-new" });
      assert.equal(r.status, 403);
      assert.equal(r.json.error, "lease_forbidden");
      assert.equal(c.lease, null);
      assert.equal(fs.existsSync(w.leaseFile), false);
      assert.equal(c.lastError, "lease_forbidden");
      cloud.st.forbiddenLeaseIds.clear();
      c.close();
    }
    // runAutoBind 409：conflictTimer 排起
    {
      const w = newClient({ [seat("s1")]: "c1" });
      const c = mkClient(w.cloudFile, {
        agentapi: fakeAgentapi({ getConversationMetadata: async () => ({ state: "ok" }) }),
      });
      c.start();
      await waitFor(() => c.state === "connected");
      c.seatsState.set(seat("s1"), "pending");
      cloud.st.heldSeats = new Set([seat("s1")]);
      await c.runAutoBind({ seatKey: seat("s1"), conversationId: "c1-new",
        configEpoch: c.configEpoch });
      assert.equal(c.seatsState.get(seat("s1")), "conflict");
      assert.ok(c.conflictTimer, "runAutoBind 409 后必须排起 conflictTimer");
      cloud.st.heldSeats.clear();
      c.close();
    }
    // runAutoBind 403：清 lease + 持久文件，无异常
    {
      const w = newClient({ [seat("s1")]: "c1" });
      const c = mkClient(w.cloudFile, {
        agentapi: fakeAgentapi({ getConversationMetadata: async () => ({ state: "ok" }) }),
      });
      c.start();
      await waitFor(() => c.state === "connected" && fs.existsSync(w.leaseFile));
      c.seatsState.set(seat("s1"), "pending");
      cloud.st.forbiddenLeaseIds.add(readLease(w.leaseFile).lease_id);
      await c.runAutoBind({ seatKey: seat("s1"), conversationId: "c1-new",
        configEpoch: c.configEpoch });
      assert.equal(c.lease, null);
      assert.equal(fs.existsSync(w.leaseFile), false);
      assert.equal(c.lastError, "lease_forbidden");
      cloud.st.forbiddenLeaseIds.clear();
      c.close();
    }
  } finally {
    await cloud.close();
    for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
  }
});

test("probeSeatList: lease=null 仍带 config 活跃席；手动 bind 迟到 200 不复活 lease/文件", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const d1 = tmpWork();
  const f1 = path.join(d1, "antigravity-wake-cloud.json");
  writeConfig(f1, base, { [seat("s1")]: "c1", [seat("s2")]: "c2", [seat("s3")]: "c3" });
  const c1 = mkClient(f1);
  try {
    c1.useConfig(C.loadCloudConfig(f1).config);
    c1.lease = null;
    c1.markStale(seat("s3"), "session_not_found");
    c1.seatsState.set(seat("s1"), "active");
    c1.seatsState.set(seat("s2"), "conflict");
    const before = cloud.st.leases.length;
    await probeConflicts(c1);
    assert.ok(cloud.st.leases.length > before);
    const reqBody = cloud.st.leases[cloud.st.leases.length - 1];
    assert.deepEqual([...reqBody.seats].sort(), [seat("s1"), seat("s2")].sort(),
      "lease=null 时探针仍须带 config 中活跃非 stale 席 + 目标 conflict 席");
    assert.ok(!reqBody.seats.includes(seat("s3")));
    assert.ok(!("force" in reqBody) && reqBody.force !== true);
    c1.close();

    // P2-2：手动 bind 在途期间 unbind 到 0 席（epoch++ / lease=null / 文件清理）后迟到 200 不得复活
    const d2 = tmpWork();
    const f2 = path.join(d2, "antigravity-wake-cloud.json");
    const lf2 = path.join(d2, "antigravity-wake-lease.json");
    writeConfig(f2, base, { [seat("s1")]: "c1" });
    const c2 = mkClient(f2);
    try {
      c2.start();
      await waitFor(() => c2.state === "connected" && fs.existsSync(lf2));
      cloud.st.leaseDelayMs = 120;
      const beforeLateLease = cloud.st.leases.length;
      const pending = c2.bindManual({ seat: seat("s1"), conversationId: "c-late" });
      await waitFor(() => cloud.st.leases.length > beforeLateLease, 1500, 5,
        "late bindManual lease request in flight");
      const ub = await c2.unbind({ seat: seat("s1") });
      assert.equal(ub.ok, true);
      cloud.st.leaseDelayMs = 0;
      const res = await pending;
      assert.equal(res.status, 409);
      assert.equal(res.json.error, "config_changed");
      assert.equal(c2.lease, null, "迟到 200 不得把 lease 写回内存");
      assert.equal(fs.existsSync(lf2), false, "迟到 200 不得写回持久 lease 文件");
    } finally {
      c2.close();
      fs.rmSync(d2, { recursive: true, force: true });
    }
  } finally {
    await cloud.close();
    fs.rmSync(d1, { recursive: true, force: true });
  }
});
