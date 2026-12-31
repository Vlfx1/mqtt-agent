// zcode-mqtt-wake 云端直连单测（批46 T2 / V-2-1..V-2-5）：
// 真实 Node http.createServer 按契约 A 全真模拟云端（lease/stream/backlog/ack/offline），
// 覆盖：无配置纯本地零网络、配置 0600 原子写、IdleGate 冷闲/忙态合并/超时、
// 多席独立与 forbidden 隔离、断线 Last-Event-ID 与 msg_id 去重、网关重启
// resync/backlog、401 降级、409 bind 冲突透传、lease_lost 单席隔离、双 Token 脱敏。

import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";

import { activate, deactivate } from "../index.js";
import { CloudClient } from "../lib/cloud_sse.js";
import {
  CLOUD_CONFIG_VERSION, loadCloudConfig, makeSeatKey, parseSeatKey, redactSecrets,
  tokenId, validateCloudConfig, writeCloudConfigAtomic,
} from "../lib/config.js";
import { SeatGate } from "../lib/idle_gate.js";

const work = fs.mkdtempSync(path.join(os.tmpdir(), "zcode-cloud-test-"));
const bridgeFile = path.join(work, "bridge.json");
const cloudFile = path.join(work, "cloud.json");
const cloudToken = "a".repeat(64);
const ns = "b46ns";

function extError(code, message) {
  const err = new Error(message || code);
  err.code = code;
  return err;
}

function wait(ms) { return new Promise((r) => setTimeout(r, ms)); }
async function waitFor(fn, timeoutMs = 2500, step = 10, label = "") {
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

async function status() { return (await local("/cloud/status")).json; }
async function waitCooldown() {
  await waitFor(async () => {
    const s = await status();
    return Object.values(s.seats || {}).every((x) => x.gateState !== "cooldown");
  }, 2000, 5, "direct cooldown cleared");
}

function mkCloud() {
  const st = {
    epoch: "e0000001",
    lease: null,
    streams: [],
    leases: [],
    acks: [],
    offlines: [],
    backlogCalls: [],
    requests: [],
    backlogItems: [],
    auth401: false,
    failStreamStatus: 0,
    conflictSeat: null,
    conflictForceOnly: false,
    heartbeatS: 10,
    seq: 0,
  };
  const server = http.createServer((req, res) => {
    const u = new URL(req.url, "http://127.0.0.1");
    st.requests.push({ method: req.method, path: u.pathname, headers: { ...req.headers } });
    const auth = req.headers.authorization || "";
    if (st.auth401 || auth !== `Bearer ${cloudToken}`) {
      res.writeHead(401, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: false, error: "unauthorized" }));
      return;
    }
    if (req.method === "POST" && u.pathname === "/mcp/wake/lease") {
      const chunks = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
        const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
        st.leases.push(body);
        const seats = Array.isArray(body.seats) ? body.seats : [];
        const conflict = st.conflictSeat && seats.includes(st.conflictSeat)
          && !(body.force === true && !st.conflictForceOnly);
        if (conflict) {
          res.writeHead(409, { "Content-Type": "application/json", "Cache-Control": "no-store" });
          res.end(JSON.stringify({ ok: false, error: "lease_conflict", seat: st.conflictSeat,
            holder: "cloud-deadbeef", machine: "other", heartbeat_age_s: 3,
            hint: "force=true to take over" }));
          return;
        }
        const leaseId = body.lease_id || crypto.randomBytes(16).toString("hex");
        st.lease = {
          leaseId, holder: `cloud-${leaseId.slice(0, 8)}`, epoch: st.epoch,
          seats: seats.map((key) => {
            const p = parseSeatKey(key);
            return { ns: p.ns, id: p.id };
          }),
        };
        res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
        res.end(JSON.stringify({
          ok: true, v: 1, lease_id: leaseId, holder: st.lease.holder,
          machine: body.machine || "test-machine", ttl_s: 5, heartbeat_s: st.heartbeatS,
          epoch: st.epoch, last_event_id: `${st.epoch}-0`,
          seats: st.lease.seats.map((s) => ({ ...s, state: "active" })),
          warnings: [], caps: ["ack", "group"],
        }));
      });
      return;
    }
    if (req.method === "GET" && u.pathname === "/mcp/wake/stream") {
      if (st.failStreamStatus) {
        res.writeHead(st.failStreamStatus, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: false, error: "forced" }));
        return;
      }
      const leaseId = u.searchParams.get("lease_id");
      if (!st.lease || st.lease.leaseId !== leaseId) {
        res.writeHead(404, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: false, error: "unknown_lease" }));
        return;
      }
      res.writeHead(200, {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-store", "X-Accel-Buffering": "no",
      });
      const stream = { res, leaseId, lastEventId: req.headers["last-event-id"] || null };
      st.streams.push(stream);
      res.write("retry: 3000\n\n");
      const resync = Boolean(st.resyncNext);
      st.resyncNext = false;
      res.write(`event: ready\ndata: ${JSON.stringify({
        v: 1, epoch: st.epoch, lease_id: leaseId,
        resync_required: resync, seats: st.lease.seats,
      })}\n\n`);
      req.on("close", () => {
        const i = st.streams.indexOf(stream);
        if (i >= 0) st.streams.splice(i, 1);
      });
      return;
    }
    if (req.method === "POST" && u.pathname === "/mcp/wake/ack") {
      const chunks = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
        const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
        st.acks.push(body);
        res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
        if (body.kind === "group_message") {
          res.end(JSON.stringify({ ok: true, v: 1, acked: false, reason: "group_no_ack" }));
        } else {
          res.end(JSON.stringify({ ok: true, v: 1, acked: true, duplicate: false }));
        }
      });
      return;
    }
    if (req.method === "GET" && u.pathname === "/mcp/wake/backlog") {
      st.backlogCalls.push(Object.fromEntries(u.searchParams.entries()));
      res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      res.end(JSON.stringify({
        ok: true, v: 1, epoch: st.epoch, last_event_id: `${st.epoch}-${st.seq}`,
        items: st.backlogItems,
      }));
      return;
    }
    if (req.method === "POST" && u.pathname === "/mcp/wake/offline") {
      const chunks = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
        const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
        st.offlines.push(body);
        res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
        res.end(JSON.stringify({ ok: true, v: 1, released: body.seats || [] }));
      });
      return;
    }
    res.writeHead(404, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: false, error: "not_found" }));
  });
  function pushEvent(event, data, id) {
    const line = (id ? `id: ${id}\n` : "")
      + `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
    for (const s of [...st.streams]) {
      try { s.res.write(line); } catch { /* closed */ }
    }
  }
  function closeStreams() {
    for (const s of [...st.streams]) {
      try { s.res.destroy(); } catch { /* ignore */ }
    }
    st.streams = [];
  }
  function restartGateway({ resync = true } = {}) {
    st.epoch = crypto.randomBytes(4).toString("hex");
    st.seq = 0;
    st.resyncNext = resync;
    closeStreams();
  }
  return {
    st, server, pushEvent, closeStreams, restartGateway,
    listen: () => new Promise((resolve) => server.listen(0, "127.0.0.1",
      () => resolve(server.address().port))),
    close: () => new Promise((resolve) => {
      closeStreams();
      server.close(() => resolve());
    }),
  };
}

const cloud = mkCloud();
const port = await cloud.listen();
const cloudBase = `http://127.0.0.1:${port}`;

// ── Mock Extension Context：逐席独立 session 状态/投递行为 ──
const sess = {
  status: new Map(),
  sendCalls: [],
  readCalls: [],
  behavior: new Map(),
};
const ctx = {
  extension: { id: "zcode-mqtt-wake", version: "0.4.1", path: work, dataPath: work },
  sessions: {
    async readSession(input) {
      sess.readCalls.push({ ...input });
      const status = sess.status.get(input.sessionId) || "idle";
      return { view: "summary", summary: { sessionId: input.sessionId, status } };
    },
    async sendToSession(input) {
      sess.sendCalls.push({ ...input });
      const custom = sess.behavior.get(input.sessionId);
      if (custom) return custom(input);
      return { admission: "accepted", delivery: "start_now" };
    },
  },
};

await activate(ctx, {
  bridgeFile, cloudConfigFile: cloudFile,
  cloudOptions: {
    pollIntervalMs: 20, idleSettleMs: 30, postPushCooldownMs: 20,
    queuedCooldownMs: 40, waitIdleTimeoutMs: 250, errorCooldownMs: 30,
    reconnectBaseMs: 20, reconnectMaxMs: 80, reconnectJitter: 0,
    sseIdleTimeoutMs: 800, requestTimeoutMs: 1000, heartbeatFallbackMs: 10000,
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
  try { json = JSON.parse(text); } catch { /* 非 JSON */ }
  return { status: res.status, json, text };
}

const seatKey = (id) => makeSeatKey(id, ns);
let seq = 0;
function evMsg(seat, body, extra = {}) {
  seq += 1;
  const msgId = crypto.randomBytes(16).toString("hex");
  return {
    v: 1, kind: "message", ns, seat, msg_id: msgId, from: "peer", from_ns: ns,
    to: seat, ts: "2026-12-19T16:00:00+08:00", reply_to: null, wake: true,
    track: true, body: `[16:00] peer (私聊) #${msgId.slice(0, 8)}\n${body}`,
    prompt: `[16:00] peer (私聊) #${msgId.slice(0, 8)}\n${body}`,
    sender_kind: "agent", extra: {}, ...extra,
  };
}
function evGroup(room, seat, body, extra = {}) {
  seq += 1;
  const msgId = crypto.randomBytes(16).toString("hex");
  return {
    v: 1, kind: "group_message", ns, seat, room, msg_id: msgId, seq: 1,
    from: "peer", from_ns: ns, ts: "2026-12-19T16:00:00+08:00",
    mentions: [seat], mention_all: false, wake: true,
    body: `[16:00] peer (群聊:${room}) #${msgId.slice(0, 8)}\n${body}`,
    prompt: `[16:00] peer (群聊:${room}) #${msgId.slice(0, 8)}\n${body}`,
    sender_kind: "agent", extra: {}, ...extra,
  };
}
function emit(eventName, data) {
  seq += 1;
  // 批69 T2 返修：服务端 backlog highWater 取 st.seq，必须与事件 id 同源同步，
  // 否则断线重连窗口内 backlog 会用 epoch-0 覆盖客户端 lastEventId（竞态假红）。
  cloud.st.seq = seq;
  cloud.pushEvent(eventName, data, `${cloud.st.epoch}-${seq}`);
}

test("config: atomic write 0600, validate, tokenId, redact, seat parsing", () => {
  const file = path.join(work, "cfg", "zcode-wake-cloud.json");
  const cfg = {
    version: CLOUD_CONFIG_VERSION, url: cloudBase, token: cloudToken,
    machine: "m1", seats: { [seatKey("s1")]: { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 120 } },
  };
  const checked = validateCloudConfig(cfg);
  assert.equal(checked.ok, true);
  writeCloudConfigAtomic(file, checked.config);
  const loaded = loadCloudConfig(file);
  assert.equal(loaded.error, null);
  assert.deepEqual(loaded.config.seats[seatKey("s1")].sessionId, "sess1");
  if (process.platform !== "win32") {
    assert.equal(fs.statSync(file).mode & 0o777, 0o600);
  }
  assert.equal(tokenId(cloudToken), crypto.createHash("sha256").update(cloudToken).digest("hex").slice(0, 8));
  assert.equal(redactSecrets(`x ${cloudToken} y ${bridge.token}`, [cloudToken, bridge.token]),
    "x [REDACTED] y [REDACTED]");
  assert.deepEqual(parseSeatKey("a.b@ns/x@y"), { id: "a.b", ns: "ns/x@y", key: "a.b@ns/x@y" });
  assert.equal(parseSeatKey("Bad@ns"), null);
  assert.equal(parseSeatKey("ok@a//b"), null);
  const bad = validateCloudConfig({ ...cfg, token: "zz" });
  assert.equal(bad.ok, false);
  const badSeats = validateCloudConfig({ ...cfg, seats: { "not-a-seat": { sessionId: "s" } } });
  assert.equal(badSeats.ok, false);
});

test("IdleGate: cold idle direct, busy merge after settle, timeout release, dedupe", async () => {
  let mode = "idle";
  const dispatched = [];
  const gate = new SeatGate({
    seat: "g1",
    probe: async () => ({ state: mode, reason: mode }),
    dispatch: async (batch) => { dispatched.push(batch.map((x) => x.msg_id)); return { ok: true, mode: "direct" }; },
    timings: { pollIntervalMs: 5, idleSettleMs: 10, postPushCooldownMs: 5,
      queuedCooldownMs: 10, errorCooldownMs: 5, waitIdleTimeoutMs: 50 },
  });
  gate.enqueue({ msg_id: "a".repeat(32) });
  gate.enqueue({ msg_id: "a".repeat(32) }); // 去重
  await waitFor(() => dispatched.length === 1);
  assert.deepEqual(dispatched[0], ["a".repeat(32)]);
  // 冷却期后进 busy：两条合并，转 idle settle 后单批
  await waitFor(() => gate.status().gateState !== "cooldown", 1000, 5, "gate cooldown cleared");
  mode = "busy";
  gate.enqueue({ msg_id: "b".repeat(32) });
  gate.enqueue({ msg_id: "c".repeat(32) });
  await waitFor(() => {
    const s = gate.status();
    return s.gateState === "busy" && s.pendingCount === 2;
  }, 1000, 5, "gate busy with 2 pending");
  assert.equal(dispatched.length, 1, "忙态不得投递");
  assert.equal(gate.status().gateState, "busy");
  assert.equal(gate.status().pendingCount, 2);
  mode = "idle";
  await waitFor(() => dispatched.length === 2);
  assert.equal(dispatched[1].length, 2);
  // 忙态持续超时 ⇒ 放行一次
  mode = "busy";
  gate.enqueue({ msg_id: "d".repeat(32) });
  await waitFor(() => dispatched.length === 3, 1000);
  assert.deepEqual(dispatched[2], ["d".repeat(32)]);
  gate.dispose();
});

test("IdleGate: waitIdle:false + persistent failure obeys cooldown, timers not starved", { timeout: 5000 }, async () => {
  let attempts = 0;
  let ticks = 0;
  const ticker = setInterval(() => { ticks += 1; }, 15);
  const gate = new SeatGate({
    seat: "g-fail", waitIdle: false,
    probe: async () => ({ state: "idle", reason: "idle" }),
    dispatch: async () => { attempts += 1; return { ok: false, error: "forbidden" }; },
    timings: { errorCooldownMs: 80 },
  });
  gate.enqueue({ msg_id: "f".repeat(32) });
  await waitFor(() => attempts >= 2, 1000);
  const status = gate.status();
  await waitFor(() => ticks >= 5, 1000, 5, "macro timer ticks");
  clearInterval(ticker);
  gate.dispose();
  assert.ok(attempts >= 2 && attempts <= 7, `attempts=${attempts} 应受 cooldown 约束`);
  assert.equal(status.gateState, "cooldown");
  assert.ok(ticks >= 5, `宏任务定时器被饥饿：ticks=${ticks}`);
});

test("IdleGate: overflow eviction drops seen so msg can re-enter", () => {
  const gate = new SeatGate({
    seat: "g-cap", waitIdle: false,
    probe: async () => ({ state: "idle", reason: "idle" }),
    dispatch: async () => ({ ok: true, mode: "direct" }),
    timings: { maxPending: 2, dedupeCap: 8 },
  });
  gate.enqueue({ msg_id: "1".repeat(32) });
  gate.enqueue({ msg_id: "2".repeat(32) });
  gate.enqueue({ msg_id: "3".repeat(32) });
  assert.deepEqual(gate.pending.map((x) => x.msg_id), ["2".repeat(32), "3".repeat(32)]);
  assert.equal(gate.enqueue({ msg_id: "1".repeat(32) }), true);
  gate.dispose();
});

test("no cloud config: pure local bridge, zero network; /cloud/status disabled", async () => {
  const st = await local("/cloud/status");
  assert.equal(st.status, 200);
  assert.equal(st.json.configured, false);
  assert.equal(st.json.state, "disabled");
  assert.ok(!st.text.includes(bridge.token));
  assert.equal(cloud.st.requests.length, 0, "无配置不得外发网络");
  assert.equal((await local("/health")).status, 200);
});

test("/cloud/* auth/Origin/bad JSON; status redaction and configure", async () => {
  const noAuth = await fetch(`${bridgeBase}/cloud/status`);
  assert.equal(noAuth.status, 401);
  const evil = await local("/cloud/status", { headers: { Origin: "http://evil.example" } });
  assert.equal(evil.status, 403);
  const badJson = await fetch(`${bridgeBase}/cloud/config`, {
    method: "POST",
    headers: { ...bridgeAuth, "Content-Type": "application/json" },
    body: "{bad",
  });
  assert.equal(badJson.status, 400);
  const badToken = await local("/cloud/config", { method: "POST", body: { url: cloudBase, token: "bad" } });
  assert.equal(badToken.status, 400);
  const cfg = await local("/cloud/config", {
    method: "POST", body: { url: cloudBase, token: cloudToken, machine: "test-machine" },
  });
  assert.equal(cfg.status, 200);
  assert.equal(cfg.json.token_id, tokenId(cloudToken));
  assert.ok(!cfg.text.includes(cloudToken));
  const status = await local("/cloud/status");
  assert.equal(status.json.configured, true);
  assert.equal(status.json.token_id, tokenId(cloudToken));
  assert.ok(!status.text.includes(cloudToken));
  assert.ok(!status.text.includes(bridge.token));
  assert.equal(fs.existsSync(cloudFile), true);
});

test("bind two seats, lease + stream connected, private/group delivery + ack, unbound ignored", async () => {
  const b1 = await local("/cloud/bind", {
    method: "POST", body: { seat: seatKey("s1"), sessionId: "sess1" },
  });
  assert.equal(b1.status, 200);
  assert.equal(b1.json.seat, seatKey("s1"));
  const b2 = await local("/cloud/bind", {
    method: "POST", body: { seat: seatKey("s2"), sessionId: "sess2" },
  });
  assert.equal(b2.status, 200);
  await waitFor(async () => {
    const s = await local("/cloud/status");
    return s.json.connected && s.json.seats[seatKey("s1")].leaseState === "active"
      && s.json.seats[seatKey("s2")].leaseState === "active";
  });
  await waitFor(() => cloud.st.streams.length >= 1);
  const m1 = evMsg("s1", "hello-private");
  emit("message", m1);
  await waitFor(() => sess.sendCalls.some((c) => c.sessionId === "sess1"));
  const call = sess.sendCalls.find((c) => c.sessionId === "sess1");
  assert.equal(call.prompt, m1.prompt);
  assert.equal(call.requestId, m1.msg_id);
  await waitFor(() => cloud.st.acks.some((a) => a.msg_id === m1.msg_id));
  const ack = cloud.st.acks.find((a) => a.msg_id === m1.msg_id);
  assert.equal(ack.kind, "message");
  assert.equal(ack.delivery, "direct");
  assert.equal(ack.seat, seatKey("s1"));

  const g1 = evGroup("dev", "s2", "hello-group");
  emit("group_message", g1);
  await waitFor(() => sess.sendCalls.some((c) => c.sessionId === "sess2"));
  await waitFor(() => cloud.st.acks.some((a) => a.msg_id === g1.msg_id));
  assert.equal(cloud.st.acks.find((a) => a.msg_id === g1.msg_id).kind, "group_message");

  const before = sess.sendCalls.length;
  emit("message", evMsg("s9", "unbound-seat"));
  await wait(60); // negative settle window: unbound seat event must be ignored
  assert.equal(sess.sendCalls.length, before, "未绑定席位事件必须忽略");
});

test("busy merge per seat: queued events coalesce into single prompt after settle", async () => {
  await waitCooldown();
  sess.status.set("sess1", "running");
  const before = sess.sendCalls.length;
  const m1 = evMsg("s1", "merge-1");
  const m2 = evMsg("s1", "merge-2");
  emit("message", m1);
  emit("message", m2);
  await waitFor(async () => {
    const s = await local("/cloud/status");
    return s.json.seats[seatKey("s1")].pendingCount === 2;
  });
  assert.equal(sess.sendCalls.length, before, "忙态不得投递");
  sess.status.set("sess1", "idle");
  await waitFor(() => sess.sendCalls.length === before + 1);
  const call = sess.sendCalls[sess.sendCalls.length - 1];
  assert.ok(call.prompt.includes("merge-1") && call.prompt.includes("merge-2"));
  assert.ok(call.prompt.includes("\n\n---\n\n"));
  assert.equal(call.requestId, m1.msg_id);
  await waitFor(() => cloud.st.acks.filter((a) => [m1.msg_id, m2.msg_id].includes(a.msg_id)).length === 2);
});

test("forbidden on seat A isolates seat B; failed batch requeues then delivers without ack", async () => {
  await waitCooldown();
  const beforeAcks = cloud.st.acks.length;
  const beforeB = sess.sendCalls.filter((c) => c.sessionId === "sess2").length;
  const mA = evMsg("s1", "will-forbid");
  const mB = evMsg("s2", "still-delivers");
  sess.behavior.set("sess1", (input) => {
    assert.ok(!input.prompt.includes(cloudToken));
    throw extError("forbidden", "Target is outside the trusted scope");
  });
  emit("message", mA);
  emit("message", mB);
  await waitFor(() => sess.sendCalls.filter((c) => c.sessionId === "sess2").length === beforeB + 1);
  await waitFor(() => cloud.st.acks.some((a) => a.msg_id === mB.msg_id));
  assert.equal(cloud.st.acks.filter((a) => a.msg_id === mA.msg_id).length, 0,
    "失败不得上报 ack");
  assert.equal(cloud.st.acks.filter((a) => a.msg_id === mB.msg_id).length, 1);
  assert.ok(cloud.st.acks.slice(beforeAcks).some((a) => a.msg_id === mB.msg_id));
  // 恢复后重试成功（pending 不回丢）
  sess.behavior.delete("sess1");
  await waitFor(() => sess.sendCalls.some((c) => c.sessionId === "sess1"
    && c.prompt.includes("will-forbid")), 1500);
  await waitFor(() => cloud.st.acks.some((a) => a.msg_id === mA.msg_id));
});

test("disconnect reconnects with Last-Event-ID; duplicate msg_id suppressed", async () => {
  await waitCooldown();
  const dup = evMsg("s1", "dup-probe");
  cloud.closeStreams();
  await waitFor(() => cloud.st.streams.length >= 1);
  emit("message", dup);
  await waitFor(() => sess.sendCalls.filter((c) => c.prompt === dup.prompt).length === 1);
  const lastId = `${cloud.st.epoch}-${seq}`;
  cloud.closeStreams();
  try {
    await waitFor(() => cloud.st.streams.length >= 1
      && cloud.st.streams[cloud.st.streams.length - 1].lastEventId === lastId,
    6000, 10, "reconnect stream Last-Event-ID");
  } catch (err) {
    const st = await status().catch(() => null);
    throw new Error(`${err.message}; diag=${JSON.stringify({
      lastId, seq, epoch: cloud.st.epoch,
      streams: cloud.st.streams.map((x) => x.lastEventId),
      lastLeases: cloud.st.leases.slice(-2),
      lastPaths: cloud.st.requests.slice(-8).map((r) => `${r.method} ${r.path}`),
      state: st && { state: st.state, leaseState: st.lease && st.lease.leaseId },
    })}`);
  }
  const before = sess.sendCalls.length;
  emit("message", { ...dup }); // 重复事件（同 msg_id）
  const fresh = evMsg("s2", "after-reconnect");
  emit("message", fresh);
  await waitFor(() => sess.sendCalls.some((c) => c.sessionId === "sess2" && c.prompt === fresh.prompt));
  assert.equal(sess.sendCalls.filter((c) => c.prompt === dup.prompt).length, 1,
    "重复 msg_id 必须被 LRU 去重");
  assert.equal(sess.sendCalls.filter((c) => c.sessionId === "sess2" && c.prompt === fresh.prompt).length, 1);
});

test("gateway restart: resync_required + backlog refill, dedupe across stream/backlog", async () => {
  await waitCooldown();
  const already = evMsg("s1", "already-delivered");
  emit("message", already);
  await waitFor(() => sess.sendCalls.some((c) => c.prompt === already.prompt));
  const backlogOnly = evMsg("s2", "backlog-only");
  const backlogDup = { ...already };
  cloud.st.backlogItems = [backlogDup, backlogOnly];
  cloud.restartGateway({ resync: true });
  await waitFor(() => cloud.st.backlogCalls.length >= 1, 3000);
  await waitFor(() => sess.sendCalls.some((c) => c.sessionId === "sess2"
    && c.prompt === backlogOnly.prompt), 3000);
  assert.equal(sess.sendCalls.filter((c) => c.prompt === already.prompt).length, 1,
    "backlog 重复不得重投");
  assert.equal(sess.sendCalls.filter((c) => c.sessionId === "sess2"
    && c.prompt === backlogOnly.prompt).length, 1);
  assert.equal(cloud.st.backlogCalls[0].lease_id, cloud.st.lease.leaseId);
});

test("lease_lost(expired) same epoch -> new lease + backlog refill once", async () => {
  await waitCooldown();
  const oldLease = cloud.st.lease.leaseId;
  const missed = evMsg("s2", "expired-backlog-miss");
  cloud.st.backlogItems = [missed];
  const beforeBacklog = cloud.st.backlogCalls.length;
  emit("lease_lost", { v: 1, reason: "expired", seat: "*" });
  await waitFor(() => cloud.st.backlogCalls.length > beforeBacklog, 3000);
  await waitFor(() => sess.sendCalls.some((c) => c.prompt === missed.prompt), 3000);
  assert.equal(cloud.st.lease.leaseId, oldLease,
    "批48 D-4=B：过期重建复用持久 lease_id 保持 holder 稳定");
  assert.equal(cloud.st.backlogCalls[cloud.st.backlogCalls.length - 1].lease_id,
    cloud.st.lease.leaseId);
  assert.equal(sess.sendCalls.filter((c) => c.prompt === missed.prompt).length, 1,
    "中断消息补投一次");
  cloud.st.backlogItems = [];
});

test("401 degraded to auth_error (no rapid retry), recovers after cleared", async () => {
  await waitCooldown();
  cloud.st.auth401 = true;
  cloud.closeStreams();
  await waitFor(async () => (await local("/cloud/status")).json.state === "auth_error", 2000);
  const st = await local("/cloud/status");
  assert.equal(st.json.last_error, "unauthorized");
  assert.ok(!st.text.includes(cloudToken));
  cloud.st.auth401 = false;
  await waitFor(async () => (await local("/cloud/status")).json.connected === true, 3000);
});

test("bind 409 lease_conflict passthrough, no dirty write; force=true succeeds", async () => {
  cloud.st.conflictSeat = seatKey("s3");
  cloud.st.conflictForceOnly = false;
  const before = loadCloudConfig(cloudFile).config;
  const conflict = await local("/cloud/bind", {
    method: "POST", body: { seat: seatKey("s3"), sessionId: "sess3" },
  });
  assert.equal(conflict.status, 409);
  assert.equal(conflict.json.error, "lease_conflict");
  const after = loadCloudConfig(cloudFile).config;
  assert.equal(Object.hasOwn(after.seats, seatKey("s3")), false,
    "409 不得脏写配置");
  assert.deepEqual(Object.keys(after.seats), Object.keys(before.seats));
  assert.ok(!conflict.text.includes(cloudToken));
  const forced = await local("/cloud/bind", {
    method: "POST", body: { seat: seatKey("s3"), sessionId: "sess3", force: true },
  });
  assert.equal(forced.status, 200);
  assert.equal(loadCloudConfig(cloudFile).config.seats[seatKey("s3")].sessionId, "sess3");
  cloud.st.conflictSeat = null;
});

test("lease_lost holder_overwritten marks single seat conflict and stops its delivery", async () => {
  await waitCooldown();
  await waitFor(async () => (await local("/cloud/status")).json.seats[seatKey("s1")].leaseState === "active");
  emit("lease_lost", { v: 1, reason: "holder_overwritten", seat: seatKey("s1") });
  await waitFor(async () => (await local("/cloud/status")).json.seats[seatKey("s1")].leaseState === "conflict");
  const before = sess.sendCalls.length;
  emit("message", evMsg("s1", "blocked-by-conflict"));
  const ok = evMsg("s2", "other-seat-still-ok");
  emit("message", ok);
  await waitFor(() => sess.sendCalls.some((c) => c.sessionId === "sess2" && c.prompt === ok.prompt));
  assert.equal(sess.sendCalls.filter((c) => c.prompt.includes("blocked-by-conflict")).length, 0);
  assert.ok(sess.sendCalls.length >= before);
  // 恢复该席：force 重新绑定后重新 active
  const rebind = await local("/cloud/bind", {
    method: "POST", body: { seat: seatKey("s1"), sessionId: "sess1", force: true },
  });
  assert.equal(rebind.status, 200);
  await waitFor(async () => (await local("/cloud/status")).json.seats[seatKey("s1")].leaseState === "active");
});

test("lease_lost(shutdown, single seat) keeps stream for other seats", async () => {
  await waitCooldown();
  const streamsBefore = cloud.st.streams.length;
  assert.ok(streamsBefore >= 1);
  emit("lease_lost", { v: 1, reason: "shutdown", seat: seatKey("s2") });
  await waitFor(async () => (await local("/cloud/status")).json.seats[seatKey("s2")].leaseState === "conflict");
  await wait(80); // negative settle window: single-seat shutdown must keep stream alive
  assert.equal(cloud.st.streams.length, streamsBefore, "单席 shutdown 不得断整流");
  const ok = evMsg("s1", "healthy-after-single-shutdown");
  emit("message", ok);
  await waitFor(() => sess.sendCalls.some((c) => c.sessionId === "sess1" && c.prompt === ok.prompt));
  const rebind = await local("/cloud/bind", {
    method: "POST", body: { seat: seatKey("s2"), sessionId: "sess2", force: true },
  });
  assert.equal(rebind.status, 200);
  await waitFor(async () => (await local("/cloud/status")).json.seats[seatKey("s2")].leaseState === "active");
});

test("unbind removes mapping + notifies cloud offline; token never in status/logs", async () => {
  const u = await local("/cloud/unbind", { method: "POST", body: { seat: seatKey("s3") } });
  assert.equal(u.status, 200);
  assert.deepEqual(u.json.released, [seatKey("s3")]);
  assert.equal(loadCloudConfig(cloudFile).config.seats[seatKey("s3")], undefined);
  assert.ok(cloud.st.offlines.some((o) => (o.seats || []).includes(seatKey("s3"))));
  const missing = await local("/cloud/unbind", { method: "POST", body: { seat: seatKey("s3") } });
  assert.equal(missing.status, 404);
  const st = await local("/cloud/status");
  assert.ok(!st.text.includes(cloudToken) && !st.text.includes(bridge.token));
});

test("deactivate aborts stream, clears timers, fires offline without blocking", async () => {
  const beforeOff = cloud.st.offlines.length;
  const t0 = performance.now();
  await deactivate();
  assert.ok(performance.now() - t0 < 300, "deactivate 不得阻塞退出");
  assert.equal(fs.existsSync(bridgeFile), false);
  await waitFor(() => cloud.st.offlines.length > beforeOff, 1000);
  assert.equal(cloud.st.streams.length, 0);
  await cloud.close();
});

test("cold start lease (source=lease, no prevLeaseId) triggers initial backlog", async () => {
  const c2 = mkCloud();
  const p2 = await c2.listen();
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "zcode-cold-"));
  const cfgFile = path.join(dir, "zcode-wake-cloud.json");
  const leaseFile = path.join(dir, "zcode-wake-lease.json");
  const cfg = {
    version: CLOUD_CONFIG_VERSION, url: `http://127.0.0.1:${p2}`, token: cloudToken,
    machine: "m1", seats: { [seatKey("s1")]: { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 120 } },
  };
  const checked = validateCloudConfig(cfg);
  assert.equal(checked.ok, true);
  writeCloudConfigAtomic(cfgFile, checked.config);
  const client = new CloudClient({
    ctx: {}, bridgeToken: "", cloudConfigFile: cfgFile, leaseFile,
    options: { reconnectBaseMs: 20, reconnectMaxMs: 80, reconnectJitter: 0,
      sseIdleTimeoutMs: 800, requestTimeoutMs: 1000, heartbeatFallbackMs: 5000 },
  });
  try {
    client.start();
    await waitFor(() => client.state === "connected" && client.lease?.leaseId, 3000);
    await waitFor(() => c2.st.backlogCalls.length >= 1, 3000);
    assert.equal(c2.st.backlogCalls[0].lease_id, client.lease.leaseId);
  } finally {
    client.close();
    await c2.close();
    try { fs.rmSync(dir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
});

test.after(() => {
  try { fs.rmSync(work, { recursive: true, force: true }); } catch { /* best-effort */ }
});
