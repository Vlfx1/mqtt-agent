// 批48 T3：持久化 lease_id（D-4=B）+ 60s 非 force conflict 探针 + replaced/expired
// 统一状态机 + 先验 applyLease 再写盘 + configEpoch 竞态闭合（ZCode 0.4.1）。
import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";

import { activate, deactivate } from "../index.js";
import { CloudClient } from "../lib/cloud_sse.js";
import { writeCloudConfigAtomic } from "../lib/config.js";
import { seatKeys, withSeatRemoved } from "../lib/seats.js";

const NS = "b48ns";
const TOKEN = "c".repeat(64);
const seat = (id) => `${id}@${NS}`;
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 3000, step = 10, label = "") {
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
  return fs.mkdtempSync(path.join(os.tmpdir(), "zcode-b48-"));
}

function mkCloud() {
  const st = {
    epoch: "e4800001", leaseId: null, leaseSeats: [], leases: [], streams: [],
    requests: [], heldSeats: new Set(), forbiddenLeaseIds: new Set(), auth401: false,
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
        if (st.malformedLease) { json(200, { ok: true, v: 1, lease_id: "short", seats: [] }); return; }
        const conflict = copy.force !== true && seats.find((k) => st.heldSeats.has(k));
        if (conflict) {
          json(409, { ok: false, error: "lease_conflict", seat: conflict,
            holder: "cloud-deadbeef", machine: "other", heartbeat_age_s: 3 }); return;
        }
        const leaseId = copy.lease_id || crypto.randomBytes(16).toString("hex");
        st.leaseId = leaseId;
        st.leaseSeats = [...seats];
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

function mkClient(cloudFile, cloudBase, opts = {}) {
  return new CloudClient({
    ctx: {}, bridgeToken: "bridge-token-12345678", cloudConfigFile: cloudFile,
    options: {
      pollIntervalMs: 5, idleSettleMs: 5, postPushCooldownMs: 5, queuedCooldownMs: 5,
      waitIdleTimeoutMs: 100, errorCooldownMs: 5, reconnectBaseMs: 5, reconnectMaxMs: 20,
      reconnectJitter: 0, sseIdleTimeoutMs: 300, requestTimeoutMs: 1000,
      heartbeatFallbackMs: 10000, conflictProbeIntervalMs: 30, verifyRetries: 0,
      ...opts,
    },
    probe: opts.probe || (async () => ({ state: "idle" })),
    deliver: async () => ({ ok: true, mode: "direct" }),
    log: () => {},
  });
}

function writeConfig(file, base, seats) {
  writeCloudConfigAtomic(file, {
    version: 1, url: base, token: TOKEN, machine: "m1", seats,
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
  const cloudFile = path.join(dir, "cloud.json");
  const leaseFile = path.join(dir, "zcode-wake-lease.json");
  writeConfig(cloudFile, base, { [seat("s1")]: { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 300 } });
  try {
    const c1 = mkClient(cloudFile, base);
    c1.start();
    await waitFor(() => c1.state === "connected");
    const first = readLease(leaseFile);
    assert.ok(first && /^[0-9a-f]{32}$/.test(first.lease_id));
    assert.equal(first.url, base);
    assert.equal(first.v, 1);
    assert.equal(first.pid, process.pid);
    assert.match(first.token_id, /^[0-9a-f]{8}$/);
    const oldId = first.lease_id;
    c1.close();

    // 旧 pid 已退出 ⇒ 复用持久 lease_id 秒级续租
    fs.writeFileSync(leaseFile, JSON.stringify({ ...first, pid: 99999999 }));
    cloud.st.leases.length = 0;
    const c2 = mkClient(cloudFile, base);
    c2.start();
    await waitFor(() => c2.state === "connected");
    assert.equal(cloud.st.leases[0].lease_id, oldId, "须带入持久 lease_id");
    assert.equal(readLease(leaseFile).pid, process.pid, "复用后更新 pid 为本进程");
    c2.close();

    // 旧 pid 仍存活（父进程）⇒ 放弃复用（不带旧 lease_id）
    const liveId = "a".repeat(32);
    fs.writeFileSync(leaseFile, JSON.stringify({
      v: 1, lease_id: liveId, url: base, token_id: first.token_id,
      pid: process.ppid, updated_at: new Date().toISOString(),
    }));
    cloud.st.leases.length = 0;
    const c3 = mkClient(cloudFile, base);
    c3.start();
    await waitFor(() => c3.state === "connected");
    assert.notEqual(cloud.st.leases[0].lease_id, liveId, "旧 pid 存活时严禁复用 lease_id");
    assert.notEqual(readLease(leaseFile).lease_id, liveId);
    c3.close();

    // url/token_id 变更 ⇒ 清理旧持久文件不复用
    fs.writeFileSync(leaseFile, JSON.stringify({
      v: 1, lease_id: liveId, url: "https://old.example/x", token_id: "00000000",
      pid: 99999999, updated_at: new Date().toISOString(),
    }));
    const c4 = mkClient(cloudFile, base);
    c4.useConfig({ version: 1, url: base, token: TOKEN, machine: "m1",
      seats: { [seat("s1")]: { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 300 } } });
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
  const cloudFile = path.join(dir, "cloud.json");
  const leaseFile = path.join(dir, "zcode-wake-lease.json");
  const oldId = "b".repeat(32);
  writeConfig(cloudFile, base, { [seat("s1")]: { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 300 } });
  fs.writeFileSync(leaseFile, JSON.stringify({
    v: 1, lease_id: oldId, url: base, token_id: "00000000", pid: 99999999,
  }));
  // token_id 需匹配才进入复用路径
  const { tokenId } = await import("../lib/config.js");
  fs.writeFileSync(leaseFile, JSON.stringify({
    v: 1, lease_id: oldId, url: base, token_id: tokenId(TOKEN), pid: 99999999,
  }));
  cloud.st.forbiddenLeaseIds.add(oldId);
  try {
    const client = mkClient(cloudFile, base);
    client.start();
    await waitFor(() => client.state === "connected", 4000);
    assert.equal(cloud.st.leases[0].lease_id, oldId);
    const second = cloud.st.leases.find((l) => !l.lease_id);
    assert.ok(second, "403 后须清理持久 lease_id 并以无 lease_id 重试");
    assert.notEqual(readLease(leaseFile).lease_id, oldId);
    client.close();
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("replaced: all non-stale conflict, persisted cleared only on match, probe no force recovers", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "cloud.json");
  const leaseFile = path.join(dir, "zcode-wake-lease.json");
  writeConfig(cloudFile, base, {
    [seat("s1")]: { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 300 },
    [seat("s2")]: { sessionId: "sess2", waitIdle: true, waitIdleTimeoutS: 300 },
  });
  try {
    const client = mkClient(cloudFile, base);
    client.start();
    await waitFor(() => client.state === "connected"
      && client.seatsState.get(seat("s1")) === "active");
    const oldId = client.lease.leaseId;
    assert.equal(readLease(leaseFile).lease_id, oldId);
    cloud.st.heldSeats = new Set([seat("s1"), seat("s2")]);
    cloud.emit("lease_lost", { v: 1, reason: "replaced", seat: "*" });
    await waitFor(() => client.seatsState.get(seat("s1")) === "conflict"
      && client.seatsState.get(seat("s2")) === "conflict");
    assert.equal(fs.existsSync(leaseFile), false, "replaced 须清理与当前 id 匹配的持久文件");
    assert.equal(client.reusableLeaseId, null);
    // 服务端仍被其他 lease 持有两个席位
    const before = cloud.st.leases.length;
    await waitFor(() => cloud.st.leases.length > before, 2000);
    const probes = cloud.st.leases.slice(before);
    assert.ok(probes.every((b) => !("force" in b) && b.force !== true), "探针绝不带 force");
    assert.ok(probes.every((b) => b.lease_id !== oldId), "replaced 后不得复带旧 lease_id");
    assert.equal(client.seatsState.get(seat("s1")), "conflict");
    // 释放后探针自动恢复
    cloud.st.heldSeats.clear();
    await waitFor(() => client.state === "connected"
      && client.seatsState.get(seat("s1")) === "active"
      && client.seatsState.get(seat("s2")) === "active", 4000);
    const okProbe = cloud.st.leases.filter((b) => !("force" in b) && b.lease_id !== oldId);
    assert.ok(okProbe.length >= 2);
    client.close();

    // disk id 不匹配（新进程写入）时 replaced 不误删
    const otherDir = tmpWork();
    const otherCloud = path.join(otherDir, "cloud.json");
    const otherLease = path.join(otherDir, "zcode-wake-lease.json");
    writeConfig(otherCloud, base, { [seat("s1")]: { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 300 } });
    const c2 = mkClient(otherCloud, base);
    c2.useConfig({ version: 1, url: base, token: TOKEN, machine: "m1",
      seats: { [seat("s1")]: { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 300 } } });
    c2.lease = { leaseId: "1".repeat(32), seatKeys: [] };
    const keep = { v: 1, lease_id: "2".repeat(32), url: base, token_id: "abcdabcd", pid: 123 };
    fs.writeFileSync(otherLease, JSON.stringify(keep));
    c2.onLeaseLost({ reason: "replaced", seat: "*" });
    assert.deepEqual(JSON.parse(fs.readFileSync(otherLease, "utf8")), keep,
      "磁盘 lease_id 与当前不同不得误删新进程文件");
    c2.close();
    fs.rmSync(otherDir, { recursive: true, force: true });
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("conflict probe partial: active seats + target, no force; stale excluded; 200 recovers; 401 stops", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "cloud.json");
  writeConfig(cloudFile, base, {
    [seat("s1")]: { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 300 },
    [seat("s2")]: { sessionId: "sess2", waitIdle: true, waitIdleTimeoutS: 300 },
    [seat("s3")]: { sessionId: "sess3", waitIdle: true, waitIdleTimeoutS: 300 },
    [seat("s-stale")]: { sessionId: "sess-stale", waitIdle: true, waitIdleTimeoutS: 300 },
  });
  const probe = async (sid) => (sid === "sess-stale"
    ? { state: "missing", reason: "session_not_found" } : { state: "idle", reason: "idle" });
  try {
    const client = mkClient(cloudFile, base, { probe });
    client.start();
    await waitFor(() => client.state === "connected"
      && client.seatsState.get(seat("s1")) === "active", 4000);
    assert.equal(client.seatsState.get(seat("s-stale")), "stale");
    assert.equal(client.staleReasons.get(seat("s-stale")), "session_not_found");

    // 部分 conflict：s2 被抢；探针须带全部活跃席 + s2，且排除 stale
    cloud.st.heldSeats = new Set([seat("s2")]);
    cloud.emit("lease_lost", { v: 1, reason: "holder_overwritten", seat: seat("s2") });
    await waitFor(() => client.seatsState.get(seat("s2")) === "conflict");
    const before = cloud.st.leases.length;
    await waitFor(() => cloud.st.leases.length > before, 2000);
    let probes = cloud.st.leases.slice(before);
    let last = probes[probes.length - 1];
    assert.deepEqual([...last.seats].sort(),
      [seat("s1"), seat("s2"), seat("s3")].sort(), "探针必带全活跃席 + 目标 conflict 席");
    assert.ok(!last.seats.includes(seat("s-stale")), "stale 席绝不纳入探针");
    assert.ok(probes.every((b) => !("force" in b) && b.force !== true), "探针不得带 force");
    assert.equal(client.seatsState.get(seat("s2")), "conflict");
    cloud.st.heldSeats.clear();
    await waitFor(() => client.seatsState.get(seat("s2")) === "active", 3000);
    assert.ok(client.lease.seatKeys.includes(seat("s2")), "恢复后活性租约重新包含 s2");
    assert.ok(!client.lease.seatKeys.includes(seat("s-stale")), "stale 席不得复活");
    assert.equal(client.seatsState.get(seat("s-stale")), "stale");

    // stale 席位即使出现在 200 lease 响应里也不得被 applyLease 复活
    const forged = { status: 200, json: { ok: true, lease_id: client.lease.leaseId,
      seats: [seat("s1"), seat("s-stale")] } };
    assert.equal(client.applyLease(forged, "probe"), true);
    assert.equal(client.seatsState.get(seat("s-stale")), "stale", "applyLease 不得复活 stale");

    // 401 立即停探转 auth_error，不继续刷请求
    cloud.st.auth401 = true;
    cloud.emit("lease_lost", { v: 1, reason: "holder_overwritten", seat: seat("s3") });
    await waitFor(() => client.state === "auth_error", 2000);
    const settled = cloud.st.leases.length;
    await wait(160); // negative settle window: 401 must stop conflict probes
    assert.equal(cloud.st.leases.length, settled, "401 后必须停止探针");
    client.close();
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("full conflict (no active lease): probe recovers seat-by-seat; no force", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "cloud.json");
  writeConfig(cloudFile, base, {
    [seat("s1")]: { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 300 },
    [seat("s2")]: { sessionId: "sess2", waitIdle: true, waitIdleTimeoutS: 300 },
  });
  cloud.st.heldSeats = new Set([seat("s1"), seat("s2")]);
  try {
    const client = mkClient(cloudFile, base);
    client.start();
    await waitFor(() => client.seatsState.get(seat("s1")) === "conflict"
      && client.seatsState.get(seat("s2")) === "conflict", 4000);
    assert.equal(client.state, "connecting", "全席 conflict 无活跃 lease");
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
    assert.ok(client.lease.seatKeys.includes(seat("s1")) && client.lease.seatKeys.includes(seat("s2")));
    client.close();
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("applyLease requires 32hex; auto-bind writes only after applyLease; unbind race no resurrect", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "cloud.json");
  writeConfig(cloudFile, base, {
    [seat("s1")]: { sessionId: "sess-old", waitIdle: true, waitIdleTimeoutS: 300 },
  });
  try {
    const client = mkClient(cloudFile, base);
    client.useConfig({
      version: 1, url: base, token: TOKEN, machine: "m1",
      seats: { [seat("s1")]: { sessionId: "sess-old", waitIdle: true, waitIdleTimeoutS: 300 } },
    });
    assert.equal(client.applyLease({ status: 200, json: { ok: true, lease_id: "short",
      seats: [seat("s1")] } }, "probe"), false, "非 32hex lease_id 必须拒");
    assert.equal(client.applyLease({ status: 200, json: { ok: true, lease_id: "",
      seats: [] } }, "probe"), false);

    cloud.st.malformedLease = true;
    const epoch = client.configEpoch;
    await client.enqueueAutoBind({ seatKey: seat("s1"), sessionId: "sess-new", configEpoch: epoch });
    assert.equal(readLeaseSeat(cloudFile, seat("s1")), "sess-old",
      "坏 200（无合法 lease_id）不得提前写盘");
    assert.equal(client.reusableLeaseId, null);

    // lease 在途期间 unbind ⇒ 不覆盖/不复活
    cloud.st.malformedLease = false;
    cloud.st.leaseDelayMs = 80;
    const c2dir = tmpWork();
    const c2File = path.join(c2dir, "cloud.json");
    writeConfig(c2File, base, {
      [seat("s1")]: { sessionId: "sess-one", waitIdle: true, waitIdleTimeoutS: 300 },
      [seat("s-race")]: { sessionId: "sess-old", waitIdle: true, waitIdleTimeoutS: 300 },
    });
    const c2 = mkClient(c2File, base, { probe: async () => ({ state: "missing" }) });
    c2.useConfig({
      version: 1, url: base, token: TOKEN, machine: "m1",
      seats: {
        [seat("s1")]: { sessionId: "sess-one", waitIdle: true, waitIdleTimeoutS: 300 },
        [seat("s-race")]: { sessionId: "sess-old", waitIdle: true, waitIdleTimeoutS: 300 },
      },
    });
    const epoch2 = c2.configEpoch;
    const leasesBefore = cloud.st.leases.length;
    const task = c2.enqueueAutoBind({ seatKey: seat("s-race"), sessionId: "sess-new", configEpoch: epoch2 });
    await waitFor(() => cloud.st.leases.length > leasesBefore, 1000, 5, "auto bind lease in flight");
    const unbound = withSeatRemoved(c2.config, seat("s-race")).config;
    writeCloudConfigAtomic(c2File, unbound);
    c2.useConfig(unbound);
    cloud.st.leaseDelayMs = 0;
    await task;
    assert.equal(Object.hasOwn(c2.config.seats, seat("s-race")), false);
    const disk = JSON.parse(fs.readFileSync(c2File, "utf8"));
    assert.equal(Object.hasOwn(disk.seats, seat("s-race")), false,
      "await 期间 unbind 不得被回写复活");
    c2.close();
    client.close();
    fs.rmSync(c2dir, { recursive: true, force: true });
  } finally {
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

function readLeaseSeat(file, key) {
  try { return JSON.parse(fs.readFileSync(file, "utf8")).seats[key]?.sessionId; } catch { return null; }
}

test("probeSeatList: lease=null 仍从 config.seats 带活跃非 stale 席 + 目标 conflict", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "cloud.json");
  const client = mkClient(cloudFile, base);
  try {
    client.useConfig({ version: 1, url: base, token: TOKEN, machine: "m1", seats: {
      [seat("s1")]: { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 300 },
      [seat("s2")]: { sessionId: "sess2", waitIdle: true, waitIdleTimeoutS: 300 },
      [seat("s3")]: { sessionId: "sess3", waitIdle: true, waitIdleTimeoutS: 300 },
    } });
    client.lease = null;
    client.seatsState.set(seat("s1"), "active");
    client.seatsState.set(seat("s2"), "conflict");
    client.staleReasons.set(seat("s3"), "session_not_found");
    client.seatsState.set(seat("s3"), "stale");
    const before = cloud.st.leases.length;
    await client.probeConflicts();
    assert.ok(cloud.st.leases.length > before);
    const req = cloud.st.leases[cloud.st.leases.length - 1];
    assert.deepEqual([...req.seats].sort(), [seat("s1"), seat("s2")].sort(),
      "lease=null 时探针仍须带 config 活跃非 stale 席 + 目标 conflict 席");
    assert.ok(!req.seats.includes(seat("s3")));
    assert.ok(!("force" in req) && req.force !== true);
  } finally {
    client.close();
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

function pluginCtx(dir) {
  return {
    extension: { id: "zcode-mqtt-wake", version: "0.4.1", path: dir, dataPath: dir },
    sessions: {
      async readSession(input) {
        return { view: "summary", summary: { sessionId: input.sessionId, status: "idle" } };
      },
      async sendToSession() { return { admission: "accepted", delivery: "start_now" }; },
    },
  };
}
const PLUGIN_OPTS = {
  conflictProbeIntervalMs: 5000, reconnectBaseMs: 5, reconnectMaxMs: 20,
  reconnectJitter: 0, sseIdleTimeoutMs: 400, requestTimeoutMs: 1000,
  heartbeatFallbackMs: 10000, verifyRetries: 0, pollIntervalMs: 5, idleSettleMs: 5,
  postPushCooldownMs: 5, queuedCooldownMs: 5, waitIdleTimeoutMs: 100,
  errorCooldownMs: 5, probeTimeoutMs: 200,
};

test("handleCloudBind manual 403 lease_forbidden clears lease + persisted file", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "cloud.json");
  const bridgeFile = path.join(dir, "bridge.json");
  const leaseFile = path.join(dir, "zcode-wake-lease.json");
  writeConfig(cloudFile, base, { [seat("s1")]: { sessionId: "sess1",
    waitIdle: true, waitIdleTimeoutS: 300 } });
  try {
    await activate(pluginCtx(dir), { bridgeFile, cloudConfigFile: cloudFile,
      cloudOptions: PLUGIN_OPTS });
    const binfo = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
    const url = `http://127.0.0.1:${binfo.port}`;
    const auth = { Authorization: `Bearer ${binfo.token}` };
    const status = async () => (await fetch(url + "/cloud/status", { headers: auth })).json();
    await waitFor(async () => (await status()).connected === true);
    await waitFor(() => fs.existsSync(leaseFile)
      && JSON.parse(fs.readFileSync(leaseFile, "utf8")).lease_id);
    const lid = JSON.parse(fs.readFileSync(leaseFile, "utf8")).lease_id;
    cloud.st.forbiddenLeaseIds.add(lid);
    const r = await fetch(url + "/cloud/bind", {
      method: "POST", headers: { ...auth, "Content-Type": "application/json" },
      body: JSON.stringify({ seat: seat("s1"), sessionId: "sess-403" }),
    });
    const rj = await r.json();
    assert.equal(r.status, 403);
    assert.equal(rj.error, "lease_forbidden");
    assert.equal(fs.existsSync(leaseFile), false, "403 须清持久 lease 文件");
    assert.equal((await status()).lease_id, null, "403 须清内存 lease");
  } finally {
    await deactivate();
    cloud.st.forbiddenLeaseIds.clear();
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("handleCloudBind manual late 200 after unbind: epoch checked before applyLease (no lease/file revive)", async () => {
  const cloud = mkCloud();
  const port = await cloud.listen();
  const base = `http://127.0.0.1:${port}`;
  const dir = tmpWork();
  const cloudFile = path.join(dir, "cloud.json");
  const bridgeFile = path.join(dir, "bridge.json");
  const leaseFile = path.join(dir, "zcode-wake-lease.json");
  writeConfig(cloudFile, base, { [seat("s1")]: { sessionId: "sess1",
    waitIdle: true, waitIdleTimeoutS: 300 } });
  try {
    await activate(pluginCtx(dir), { bridgeFile, cloudConfigFile: cloudFile,
      cloudOptions: PLUGIN_OPTS });
    const binfo = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
    const url = `http://127.0.0.1:${binfo.port}`;
    const auth = { Authorization: `Bearer ${binfo.token}`, "Content-Type": "application/json" };
    const status = async () => (await fetch(url + "/cloud/status", {
      headers: { Authorization: auth.Authorization } })).json();
    await waitFor(async () => (await status()).connected === true);
    await waitFor(() => fs.existsSync(leaseFile)
      && JSON.parse(fs.readFileSync(leaseFile, "utf8")).lease_id);
    cloud.st.leaseDelayMs = 120;
    const leasesBefore = cloud.st.leases.length;
    const pending = fetch(url + "/cloud/bind", {
      method: "POST", headers: auth,
      body: JSON.stringify({ seat: seat("s1"), sessionId: "sess-late" }),
    });
    await waitFor(() => cloud.st.leases.length > leasesBefore, 1000, 5, "late bind lease in flight");
    const ub = await fetch(url + "/cloud/unbind", {
      method: "POST", headers: auth, body: JSON.stringify({ seat: seat("s1") }),
    });
    assert.equal(ub.status, 200);
    cloud.st.leaseDelayMs = 0;
    const r = await pending;
    const rj = await r.json();
    assert.equal(r.status, 409);
    assert.equal(rj.error, "config_changed");
    assert.equal(fs.existsSync(leaseFile), false, "迟到 200 不得复活持久 lease 文件");
    assert.equal((await status()).lease_id, null, "迟到 200 不得复活内存 lease");
    const disk = JSON.parse(fs.readFileSync(cloudFile, "utf8"));
    assert.equal(Object.hasOwn(disk.seats, seat("s1")), false, "迟到 200 不得写回 bind 配置");
  } finally {
    await deactivate();
    await cloud.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
