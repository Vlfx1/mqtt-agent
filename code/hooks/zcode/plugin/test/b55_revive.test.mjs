// 批 55 T1：ZCode 后台会话自动拉活（V-1-1..V-1-4）全注入假时钟零真睡单测。
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createDeliver } from "../lib/deliver.js";
import { createReviver, isAutoReviveEnabled, REVIVE_DEFAULTS, shouldReviveOnResult } from "../lib/revive.js";
import { WakeDiag, scrubDeliverError } from "../lib/wake_health.js";
import { buildCloudStatus, disabledCloudStatus } from "../lib/cloud_status.js";

const PLUGIN_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const REJECT = { admission: "rejected", delivery: "none" };
const ACCEPT = { admission: "accepted", delivery: "start_now" };
const ACCEPT_QUEUED = { admission: "accepted", delivery: "queued" };

function makeClock(start = 1000) {
  let current = start;
  let seq = 0;
  const timers = new Map();
  return {
    now: () => current,
    setTimer(fn, ms) { const id = ++seq; timers.set(id, { at: current + Math.max(0, Number(ms) || 0), fn }); return id; },
    clearTimer(id) { timers.delete(id); },
    advance(ms) {
      current += Math.max(0, Number(ms) || 0);
      for (let progressed = true; progressed;) {
        progressed = false;
        for (const [id, timer] of [...timers]) {
          if (timer.at <= current) { timers.delete(id); progressed = true; timer.fn(); }
        }
      }
    },
    pending: () => timers.size,
  };
}

async function flush() {
  for (let i = 0; i < 40; i += 1) await Promise.resolve();
}

function deferred() {
  let resolve, reject;
  const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

function makeCloud({ token = "", epoch = 1, seats = {} } = {}) {
  const events = [], logs = [], bumps = [], acks = [];
  return {
    configEpoch: epoch, disposed: false, stopped: false, gates: new Map(),
    config: { token, seats }, redactTokens: () => (token ? [token] : []),
    diagEvent: (type, fields) => events.push({ type, ...fields }),
    logLine: (line) => logs.push(line),
    diag: { bump: (key, n = 1) => bumps.push([key, n]) },
    ack: async (...args) => { acks.push(args); },
    events, logs, bumps, acks,
  };
}

function makeCtx({ openSession, sendToSession } = {}) {
  const calls = { send: [], open: [] };
  const sessions = {
    sendToSession(input) {
      calls.send.push({ ...input });
      return sendToSession ? sendToSession(input, calls.send.length) : Promise.resolve(ACCEPT);
    },
  };
  if (openSession) sessions.openSession = (input) => {
    calls.open.push({ ...input }); return openSession(input, calls.open.length); };
  return { ctx: { sessions }, calls };
}

function clockOptions(clock) {
  return { now: clock.now, setTimer: clock.setTimer, clearTimer: clock.clearTimer };
}

test("V-1-1 原始谓词与动态开关 isAutoReviveEnabled 优先级/动态 env/非法回退", () => {
  const d = REVIVE_DEFAULTS;
  assert.deepEqual([d.openTimeoutMs, d.settleMs, d.lockWaitMs, d.successCooldownMs],
    [5000, 1500, 10000, 5000]);
  assert.deepEqual(d.failBackoffMs, [60000, 120000, 240000, 300000]);
  for (const reason of [undefined, null, "", "  ", "none", "NONE", " None ", "proto.sessionNotFound", "proto.sessionNotResident", "  proto.sessionNotFound  ", " proto.sessionNotResident "]) {
    assert.equal(shouldReviveOnResult({ ...REJECT, reason }), true);
    assert.equal(shouldReviveOnResult({ ...REJECT, reason_code: reason }), true);
  }
  for (const reason of ["busy-now", "busy_now", "BUSY", "idle_reclaimed", "flow_control", "archived", "guard.stopTargetChanged", "modelUnavailable"]) {
    assert.equal(shouldReviveOnResult({ ...REJECT, reason }), false);
    assert.equal(shouldReviveOnResult({ ...REJECT, reason_code: reason }), false);
  }
  for (const bad of [null, { admission: "accepted", delivery: "start_now" },
    { admission: "unknown", delivery: "none" }, { admission: "rejected", delivery: "start_now" }]) {
    assert.equal(shouldReviveOnResult(bad), false);
  }
  const env = (raw) => ({ env: { MQTT_AGENT_ZCODE_AUTO_REVIVE: raw } });
  assert.equal(isAutoReviveEnabled({}, {}), true);
  for (const raw of ["1", "true", "ON", "yes", "", "  "]) assert.equal(isAutoReviveEnabled(env(raw)), true);
  for (const raw of ["0", "false", "OFF", "no"]) assert.equal(isAutoReviveEnabled(env(raw)), false);
  assert.equal(isAutoReviveEnabled({ autoRevive: false, ...env("1") }), false);
  assert.equal(isAutoReviveEnabled({ autoRevive: true, ...env("0") }), true);
  const opts = env("0");
  assert.equal(isAutoReviveEnabled(opts), false);
  opts.env.MQTT_AGENT_ZCODE_AUTO_REVIVE = "1";
  assert.equal(isAutoReviveEnabled(opts), true);
  let invalid = 0;
  assert.equal(isAutoReviveEnabled(env("maybe"), null, () => { invalid += 1; }), true);
  assert.equal(invalid, 1);
  assert.equal(isAutoReviveEnabled({}, { MQTT_AGENT_ZCODE_AUTO_REVIVE: "off" }), false);
});

test("V-1-1 accepted 零 openSession；精确拒收拉活 1 次并按原 requestId 重投", async () => {
  const clock = makeClock();
  const cloud = makeCloud({ epoch: 7, seats: {
    "s1@ns": { sessionId: "sess-1" }, "s2@ns": { sessionId: "sess-2" } } });
  let s1Sends = 0;
  const { ctx, calls } = makeCtx({
    openSession: async () => ({ status: "opened" }),
    sendToSession: (input) => {
      if (input.sessionId === "sess-2") return Promise.resolve(ACCEPT);
      s1Sends += 1;
      return Promise.resolve(s1Sends === 1 ? { admission: "rejected", delivery: "none", reason: "proto.sessionNotFound" } : ACCEPT_QUEUED);
    },
  });
  const deliverer = createDeliver({ getCtx: () => ctx, getCloud: () => cloud,
    options: { ...clockOptions(clock), reviveSettleMs: 1500 } });
  try {
    const nItem = { msg_id: "b".repeat(32), prompt: "n" };
    assert.deepEqual(await deliverer.deliver("s2@ns", [nItem]),
      { ok: true, mode: "direct", ackItems: [nItem] });
    assert.equal(calls.open.length, 0, "常规 accepted 不得调用 openSession");
    const item = { msg_id: "a".repeat(32), prompt: "hello" };
    const pending = deliverer.deliver("s1@ns", [item]);
    await flush();
    assert.equal(calls.open.length, 1);
    assert.deepEqual(calls.open[0], { sessionId: "sess-1" });
    const s1 = () => calls.send.filter((x) => x.sessionId === "sess-1");
    assert.equal(s1().length, 1);
    clock.advance(1499); await flush();
    assert.equal(s1().length, 1, "settle 未满不得提前重投");
    clock.advance(1); await flush();
    assert.deepEqual(await pending, { ok: true, mode: "queued", ackItems: [item] });
    assert.equal(s1().length, 2);
    assert.deepEqual(s1()[1], s1()[0]);
    assert.equal(s1()[1].requestId, item.msg_id);
    assert.ok(cloud.events.some((e) => e.type === "revive_ok"
      && e.seat === "s1@ns" && e.code === "opened" && e.msg_id_prefix === "a".repeat(8)));
    assert.ok(cloud.bumps.some(([k]) => k === "reviveAttempts"));
    assert.ok(cloud.bumps.filter(([k]) => k === "reviveOk").length >= 1, "diag.revive.ok >= 1");
    assert.ok(cloud.events.some((e) => e.type === "send_unaccepted" && e.code === "not-accepted:rejected/none/proto.sessionNotFound"));
    assert.ok(cloud.logs.some((line) => line.includes("revive_ok") && line.includes("code=opened")));
    assert.equal(cloud.events.filter((e) => e.type === "revive_ok").length, 1);
    assert.equal(cloud.logs.filter((line) => line.includes("revive_ok")).length, 1);
    const cloudNo = makeCloud({ epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
    const noCtx = makeCtx({ sendToSession: async () => ({ admission: "rejected", delivery: "none", reason: "proto.sessionNotFound" }) });
    const dNo = createDeliver({ getCtx: () => noCtx.ctx, getCloud: () => cloudNo, options: { ...clockOptions(clock), reviveSettleMs: 0 } });
    try { assert.deepEqual(await dNo.deliver("s1@ns", [{ msg_id: "c".repeat(32), prompt: "z" }]), { ok: false, error: "not-accepted:rejected/none/proto.sessionNotFound" }); } finally { dNo.dispose(); }
  } finally { deliverer.dispose(); }
});

test("V-1-2 FIFO 串行互斥：第 2 席 openSession 必在第 1 席重投结束后启动", async () => {
  const clock = makeClock();
  const cloud = makeCloud({ epoch: 1, seats: {
    "s1@ns": { sessionId: "sess-1" }, "s2@ns": { sessionId: "sess-2" } } });
  const open1 = deferred(), open2 = deferred();
  const order = [], seen = new Set();
  const { ctx, calls } = makeCtx({
    openSession: (input) => {
      order.push(`open:${input.sessionId}`);
      return input.sessionId === "sess-1" ? open1.promise : open2.promise;
    },
    sendToSession: (input) => {
      if (!seen.has(input.requestId)) {
        seen.add(input.requestId); order.push(`reject:${input.sessionId}`);
        return Promise.resolve(REJECT);
      }
      order.push(`retry:${input.sessionId}`);
      return Promise.resolve(ACCEPT);
    },
  });
  const deliverer = createDeliver({ getCtx: () => ctx, getCloud: () => cloud,
    options: { ...clockOptions(clock), reviveSettleMs: 1500, reviveLockWaitMs: 10000 } });
  try {
    const p1 = deliverer.deliver("s1@ns", [{ msg_id: "1".repeat(32), prompt: "one" }]);
    await flush();
    const p2 = deliverer.deliver("s2@ns", [{ msg_id: "2".repeat(32), prompt: "two" }]);
    await flush();
    assert.equal(calls.open.length, 1);
    assert.deepEqual(calls.open[0], { sessionId: "sess-1" });
    open1.resolve({ status: "opened" }); await flush();
    assert.equal(order.includes("retry:sess-1"), false, "settle 前不得重投");
    clock.advance(1500); await flush();
    assert.equal((await p1).ok, true); await flush();
    assert.equal(calls.open.length, 2);
    assert.deepEqual(calls.open[1], { sessionId: "sess-2" });
    assert.ok(order.indexOf("open:sess-2") > order.indexOf("retry:sess-1"), `串行顺序错误：${order}`);
    open2.resolve({ status: "opened" }); await flush();
    clock.advance(1500); await flush();
    assert.equal((await p2).ok, true);
  } finally { deliverer.dispose(); }
});

test("V-1-2 等锁 10s 有界：lock_timeout 不占后续队列且不计 failStreak", async () => {
  const clock = makeClock();
  const cloud = makeCloud({ epoch: 1, seats: {
    "s1@ns": { sessionId: "sess-1" }, "s2@ns": { sessionId: "sess-2" }, "s3@ns": { sessionId: "sess-3" } } });
  const open1 = deferred(), seen = new Set();
  const { ctx, calls } = makeCtx({
    openSession: (input) => (input.sessionId === "sess-1"
      ? open1.promise : Promise.resolve({ status: "opened" })),
    sendToSession: (input) => {
      if (!seen.has(input.requestId)) { seen.add(input.requestId); return Promise.resolve(REJECT); }
      return Promise.resolve(ACCEPT);
    },
  });
  const deliverer = createDeliver({ getCtx: () => ctx, getCloud: () => cloud,
    options: { ...clockOptions(clock), reviveSettleMs: 0, reviveLockWaitMs: 100 } });
  try {
    const p1 = deliverer.deliver("s1@ns", [{ msg_id: "1".repeat(32), prompt: "one" }]);
    await flush();
    const p2 = deliverer.deliver("s2@ns", [{ msg_id: "2".repeat(32), prompt: "two" }]);
    await flush();
    clock.advance(100); await flush();
    assert.deepEqual(await p2, { ok: false, error: "revive-lock-timeout" });
    assert.ok(cloud.events.some((e) => e.type === "revive_skip" && e.code === "lock_timeout"));
    assert.equal(cloud.bumps.some(([k]) => k === "reviveFail"), false);
    assert.equal(calls.open.length, 1);
    open1.resolve({ status: "opened" }); await flush();
    assert.equal((await p1).ok, true);
    const p3 = deliverer.deliver("s3@ns", [{ msg_id: "3".repeat(32), prompt: "three" }]);
    await flush();
    assert.equal((await p3).ok, true);
    assert.equal(calls.open.length, 2);
    assert.deepEqual(calls.open[1], { sessionId: "sess-3" });
  } finally { deliverer.dispose(); }
});

test("V-1-2 失败退避 60s→120s→240s→300s、成功 5s 防抖与常规成功清零", async () => {
  const clock = makeClock(1000);
  const cloud = makeCloud({
    epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } },
  });
  let openMode = "unavailable";
  let openCalls = 0;
  const { ctx } = makeCtx({
    openSession: async () => {
      openCalls += 1;
      return openMode === "opened"
        ? { status: "opened" } : { status: "unavailable", reason: "host-disposed" };
    },
  });
  const retry = async () => ({ kind: "accepted", mode: "direct", ackItems: [] });
  const reviver = createReviver({
    getCtx: () => ctx, getCloud: () => cloud,
    options: {
      ...clockOptions(clock), reviveSettleMs: 0,
      reviveFailBackoffMs: [60000, 120000, 240000, 300000],
      reviveSuccessCooldownMs: 5000,
    },
  });
  const call = (sessionId = "sess-1") => reviver.reviveAndRetry({
    seatKey: "s1@ns", sessionId,
    rejectCode: "not-accepted:rejected/none/none", msgIdPrefix: "p", retry,
  });
  try {
    const backoffs = [60000, 120000, 240000, 300000, 300000];
    for (let i = 0; i < backoffs.length; i += 1) {
      const r = await call();
      assert.deepEqual(r, { ok: false, error: "not-accepted:rejected/none/none" });
      const state = reviver.peekState("s1@ns", "sess-1");
      assert.equal(state.failStreak, i + 1);
      assert.equal(state.untilMs, clock.now() + backoffs[i]);
      const skip = await call();
      assert.deepEqual(skip, { attempted: false, reason: "cooldown" });
      assert.equal(openCalls, i + 1);
      clock.advance(backoffs[i] - 1);
      assert.deepEqual(await call(), { attempted: false, reason: "cooldown" });
      clock.advance(1);
    }
    assert.equal(openCalls, 5);
    assert.equal(cloud.events.filter((e) => e.type === "revive_fail").length, 5);
    assert.equal(cloud.events.filter((e) => e.type === "revive_fail")[0].code, "host-disposed");
    assert.equal(cloud.bumps.filter(([k]) => k === "reviveFail").length, 5);
    assert.equal(cloud.bumps.filter(([k]) => k === "reviveCooldownSkip").length, 10);

    openMode = "opened";
    const ok = await call();
    assert.deepEqual(ok, { ok: true, mode: "direct", ackItems: [] });
    assert.equal(openCalls, 6);
    assert.deepEqual(reviver.peekState("s1@ns", "sess-1"),
      { sessionId: "sess-1", untilMs: clock.now() + 5000, failStreak: 0 });
    assert.deepEqual(await call(), { attempted: false, reason: "cooldown" });
    clock.advance(4999);
    assert.deepEqual(await call(), { attempted: false, reason: "cooldown" });
    clock.advance(1);
    assert.equal((await call()).ok, true);
    assert.equal(openCalls, 7);
    reviver.noteDelivered("s1@ns", "sess-1");
    assert.deepEqual(reviver.peekState("s1@ns", "sess-1"),
      { sessionId: "sess-1", untilMs: 0, failStreak: 0 });
    assert.equal((await call()).ok, true);
    assert.equal(openCalls, 8);
    cloud.config.seats["s1@ns"].sessionId = "sess-new";
    assert.equal(reviver.peekState("s1@ns", "sess-new"), null);
    assert.equal((await call("sess-new")).ok, true);
    assert.equal(openCalls, 9);
    assert.equal(reviver.peekState("s1@ns", "sess-1"), null);
  } finally {
    reviver.dispose();
  }
});

test("V-1-3 降级：无 openSession/超时/抛错/重投失败全路径释放锁", async () => {
  const clock = makeClock();
  const baseOpts = { ...clockOptions(clock), reviveSettleMs: 0 };
  const run = async ({ openSession }) => {
    const cloud = makeCloud({ epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
    const pair = makeCtx({ openSession, sendToSession: () => Promise.resolve(REJECT) });
    const deliverer = createDeliver({ getCtx: () => pair.ctx, getCloud: () => cloud, options: baseOpts });
    try {
      const r = await deliverer.deliver("s1@ns", [{ msg_id: "a".repeat(32), prompt: "x" }]);
      return { r, cloud, calls: pair.calls };
    } finally { deliverer.dispose(); }
  };
  const noApi = await run({ openSession: undefined });
  assert.deepEqual(noApi.r, { ok: false, error: "not-accepted:rejected/none/none" });
  assert.ok(noApi.cloud.events.some((e) => e.type === "revive_skip" && e.code === "no_api"));
  const timeoutOpen = deferred();
  const cloudT = makeCloud({ epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
  const ctxT = makeCtx({ openSession: () => timeoutOpen.promise,
    sendToSession: () => Promise.resolve(REJECT) });
  const dT = createDeliver({ getCtx: () => ctxT.ctx, getCloud: () => cloudT,
    options: { ...baseOpts, reviveOpenTimeoutMs: 5000 } });
  try {
    const p = dT.deliver("s1@ns", [{ msg_id: "b".repeat(32), prompt: "x" }]);
    await flush(); clock.advance(5000); await flush();
    assert.deepEqual(await p, { ok: false, error: "not-accepted:rejected/none/none" });
    assert.ok(cloudT.events.some((e) => e.type === "revive_fail" && e.code === "timeout"));
    timeoutOpen.resolve({ status: "opened" }); await flush();
    assert.equal(ctxT.calls.send.length, 1, "openSession 超时后不得重投");
  } finally { dT.dispose(); }
  const thrown = await run({ openSession: () => { throw new Error("host crash"); } });
  assert.equal(thrown.r.ok, false);
  assert.ok(thrown.cloud.events.some((e) => e.type === "revive_fail" && e.code === "error"));
  assert.equal(thrown.calls.send.length, 1);
  const retryCloud = makeCloud({ epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
  const retryCtx = makeCtx({ openSession: async () => ({ status: "opened" }) });
  const retryReviver = createReviver({ getCtx: () => retryCtx.ctx, getCloud: () => retryCloud,
    options: { ...baseOpts, reviveFailBackoffMs: [0] } });
  try {
    const base = { seatKey: "s1@ns", sessionId: "sess-1",
      rejectCode: "not-accepted:rejected/none/none", msgIdPrefix: "p" };
    assert.deepEqual(await retryReviver.reviveAndRetry({ ...base,
      retry: async () => ({ kind: "unaccepted", code: "not-accepted:rejected/none/none" }) }),
      { ok: false, error: "not-accepted:rejected/none/none" });
    assert.ok(retryCloud.events.some((e) => e.type === "revive_fail" && e.code === "retry_rejected"));
    assert.deepEqual(await retryReviver.reviveAndRetry({ ...base,
      retry: async () => ({ kind: "timeout", code: "send_timeout" }) }),
      { ok: false, error: "send_timeout" });
    assert.deepEqual(await retryReviver.reviveAndRetry({ ...base,
      retry: async () => { throw Object.assign(new Error("x"), { code: "boom" }); } }),
      { ok: false, error: "boom" });
  } finally { retryReviver.dispose(); }
});

test("V-1-3 send_timeout 不确定态绝不触发 openSession；重投超时挂 attachLate", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const clock = makeClock();
  const cloud = makeCloud({ epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
  const never = new Promise(() => {});
  const timeoutCtx = makeCtx({
    openSession: async () => ({ status: "opened" }),
    sendToSession: () => never,
  });
  const dTimeout = createDeliver({
    getCtx: () => timeoutCtx.ctx, getCloud: () => cloud,
    options: { ...clockOptions(clock), sendTimeoutMs: 20, reviveSettleMs: 0 },
  });
  try {
    const p = dTimeout.deliver("s1@ns", [{ msg_id: "1".repeat(32), prompt: "x" }]);
    await flush();
    t.mock.timers.tick(20);
    assert.deepEqual(await p, { ok: false, error: "send_timeout" });
    assert.equal(timeoutCtx.calls.open.length, 0);
  } finally {
    dTimeout.dispose();
  }

  const retryPending = deferred();
  const retryCloud = makeCloud({ epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
  const retryCtx = makeCtx({
    openSession: async () => ({ status: "opened" }),
    sendToSession: (input, n) => (n === 1 ? Promise.resolve(REJECT) : retryPending.promise),
  });
  const dRetry = createDeliver({ getCtx: () => retryCtx.ctx, getCloud: () => retryCloud,
    options: { ...clockOptions(clock), sendTimeoutMs: 20, reviveSettleMs: 0 } });
  try {
    const p = dRetry.deliver("s1@ns", [{ msg_id: "2".repeat(32), prompt: "x" }]);
    await flush();
    t.mock.timers.tick(20);
    assert.deepEqual(await p, { ok: false, error: "send_timeout" });
    assert.equal(dRetry.uncertain.size, 1);
    assert.ok(retryCloud.events.some((e) => e.type === "revive_fail"
      && e.code === "timeout"));
    retryPending.resolve(ACCEPT);
    await flush();
    assert.equal(retryCloud.acks.length, 1);
    assert.equal(dRetry.uncertain.size, 0);
    assert.equal(retryCtx.calls.open.length, 1);
  } finally {
    dRetry.dispose();
    t.mock.timers.reset();
  }
});

test("V-1-3 4 阶段代际闸门：改绑/epoch/closing/stale/conflict/leaseId/stopped/换 cloud 均中止", async () => {
  const clock = makeClock();
  const mk = () => {
    const cloud = makeCloud({ epoch: 1, seats: {
      "s1@ns": { sessionId: "sess-1" }, "s2@ns": { sessionId: "sess-2" } } });
    cloud.lease = { leaseId: "lease-a" };
    cloud.currentLeaseId = function currentLeaseId() { return this.lease?.leaseId ?? null; };
    let currentCloud = cloud;
    const open = deferred();
    const calls = { open: 0, retry: 0 };
    const { ctx } = makeCtx({ openSession: () => { calls.open += 1; return open.promise; } });
    const reviver = createReviver({
      getCtx: () => ctx, getCloud: () => currentCloud,
      options: { ...clockOptions(clock), reviveSettleMs: 1500, reviveFailBackoffMs: [0] },
    });
    return { cloud, open, calls, reviver,
      swapCloud: () => { currentCloud = makeCloud({ epoch: 2, seats: { "s2@ns": { sessionId: "sess-2" } } }); } };
  };
  const call = (r) => r.reviver.reviveAndRetry({
    seatKey: "s1@ns", sessionId: "sess-1",
    rejectCode: "not-accepted:rejected/none/none", msgIdPrefix: "p",
    retry: async () => { r.calls.retry += 1; return { kind: "accepted", mode: "direct", ackItems: [] }; },
  });
  const scenarios = [
    (r) => { r.cloud.config.seats["s1@ns"].sessionId = "sess-rebound"; },
    (r) => { r.cloud.configEpoch += 1; },
    (r) => { r.cloud.closing = true; },
    (r) => { r.cloud.staleReasons = new Set(["s1@ns"]); },
    (r) => { r.cloud.seatsState = new Map([["s1@ns", "stale"]]); },
    (r) => { r.cloud.seatsState = new Map([["s1@ns", "conflict"]]); },
    (r) => { r.cloud.lease.leaseId = "lease-b"; },
    (r) => { r.cloud.lease = null; },
    (r) => { r.cloud.stopped = true; },
    (r) => { r.swapCloud(); },
  ];
  for (const mutate of scenarios) {
    const r = mk();
    try {
      const p = call(r);
      await flush();
      mutate(r);
      r.open.resolve({ status: "opened" });
      await flush();
      clock.advance(1500);
      await flush();
      assert.deepEqual(await p, { ok: false, error: "revive-stale" });
      assert.equal(r.calls.retry, 0);
      assert.ok(r.cloud.events.some((e) => e.type === "revive_skip" && e.code === "stale"));
      r.cloud.closing = false; r.cloud.stopped = false;
      const probe = r.reviver.reviveAndRetry({ seatKey: "s2@ns", sessionId: "sess-2",
        rejectCode: "neg", msgIdPrefix: "p",
        retry: async () => ({ kind: "accepted", mode: "direct", ackItems: [] }) });
      await flush(); clock.advance(1500); await flush();
      assert.equal((await probe).ok, true, "stale 后必须释放锁");
    } finally { r.reviver.dispose(); }
  }
  const c = mk();
  try {
    const p = call(c);
    await flush();
    c.open.resolve({ status: "opened" });
    await flush();
    c.cloud.configEpoch += 1;
    clock.advance(1500);
    await flush();
    assert.deepEqual(await p, { ok: false, error: "revive-stale" });
    assert.equal(c.calls.retry, 0);
  } finally { c.reviver.dispose(); }
  const d = mk();
  try {
    const p = d.reviver.reviveAndRetry({
      seatKey: "s1@ns", sessionId: "sess-1",
      rejectCode: "not-accepted:rejected/none/none", msgIdPrefix: "p",
      retry: async () => {
        d.calls.retry += 1;
        d.cloud.configEpoch += 1;
        return { kind: "accepted", mode: "direct", ackItems: [] };
      },
    });
    await flush();
    d.open.resolve({ status: "opened" });
    await flush();
    clock.advance(1500);
    await flush();
    assert.deepEqual(await p, { ok: false, error: "revive-stale" });
    assert.equal(d.calls.retry, 1);
    assert.equal(d.cloud.events.some((e) => e.type === "revive_ok"), false);
  } finally { d.reviver.dispose(); }
});

test("V-1-3 拿锁后、调 openSession 前已 stale 必中止且不调用 openSession", async () => {
  const clock = makeClock();
  const cloud = makeCloud({ epoch: 1, seats: {
    "s1@ns": { sessionId: "sess-1" }, "s2@ns": { sessionId: "sess-2" } } });
  const open = deferred();
  const calls = { open: 0 };
  const { ctx } = makeCtx({ openSession: (input) => {
    calls.open += 1;
    return input.sessionId === "sess-1" ? open.promise : Promise.resolve({ status: "opened" });
  } });
  const reviver = createReviver({ getCtx: () => ctx, getCloud: () => cloud,
    options: { ...clockOptions(clock), reviveSettleMs: 0 } });
  const invoke = (seat, sessionId) => reviver.reviveAndRetry({
    seatKey: seat, sessionId, rejectCode: "not-accepted:rejected/none/none",
    msgIdPrefix: "p", retry: async () => ({ kind: "accepted", mode: "direct", ackItems: [] }),
  });
  try {
    const p1 = invoke("s1@ns", "sess-1");
    await flush();
    const p2 = invoke("s2@ns", "sess-2");
    await flush();
    cloud.staleReasons = new Set(["s2@ns"]);
    open.resolve({ status: "opened" });
    await flush();
    assert.equal((await p1).ok, true);
    await flush();
    assert.deepEqual(await p2, { ok: false, error: "revive-stale" });
    assert.equal(calls.open, 1, "s2 stale 后不得调用 openSession");
  } finally { reviver.dispose(); }
});

test("L3 重投闭包重读 getCtx：热重载缺 sendToSession 返回 seat_unbound", async () => {
  const clock = makeClock();
  const cloud = makeCloud({ epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
  const open = deferred();
  const first = makeCtx({ openSession: () => open.promise,
    sendToSession: () => Promise.resolve(REJECT) });
  let currentCtx = first.ctx;
  const deliverer = createDeliver({ getCtx: () => currentCtx, getCloud: () => cloud,
    options: { ...clockOptions(clock), reviveSettleMs: 0 } });
  try {
    const p = deliverer.deliver("s1@ns", [{ msg_id: "1".repeat(32), prompt: "x" }]);
    await flush();
    currentCtx = { sessions: {} };
    open.resolve({ status: "opened" });
    await flush();
    assert.deepEqual(await p, { ok: false, error: "seat_unbound" });
    assert.ok(cloud.events.some((e) => e.type === "revive_fail" && e.code === "error"));
  } finally { deliverer.dispose(); }
});

test("V-1-2/V-1-3 dispose 中止排队与在途等待，零 timer 残留/零未处理拒绝", async () => {
  const clock = makeClock();
  const cloud = makeCloud({
    epoch: 1,
    seats: { "s1@ns": { sessionId: "sess-1" }, "s2@ns": { sessionId: "sess-2" } },
  });
  const open = deferred();
  const calls = { open: 0 };
  const { ctx } = makeCtx({
    openSession: () => { calls.open += 1; return open.promise; },
  });
  const reviver = createReviver({
    getCtx: () => ctx, getCloud: () => cloud,
    options: { ...clockOptions(clock), reviveSettleMs: 1500, reviveLockWaitMs: 10000 },
  });
  const invoke = (seat, sessionId) => reviver.reviveAndRetry({
    seatKey: seat, sessionId,
    rejectCode: "not-accepted:rejected/none/none", msgIdPrefix: "p",
    retry: async () => ({ kind: "accepted", mode: "direct", ackItems: [] }),
  });
  try {
    const p1 = invoke("s1@ns", "sess-1");
    await flush();
    const p2 = invoke("s2@ns", "sess-2");
    await flush();
    assert.equal(calls.open, 1);
    reviver.dispose();
    assert.deepEqual(await p1, { ok: false, error: "revive-stale" });
    assert.deepEqual(await p2, { ok: false, error: "revive-stale" });
    assert.equal(clock.pending(), 0);
    open.reject(new Error("late reject"));
    await flush();
  } finally {
    reviver.dispose();
  }

  const settleCloud = makeCloud({ epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
  const settleCtx = makeCtx({ openSession: async () => ({ status: "opened" }) });
  const settleReviver = createReviver({
    getCtx: () => settleCtx.ctx, getCloud: () => settleCloud,
    options: { ...clockOptions(clock), reviveSettleMs: 1500 },
  });
  try {
    const p = settleReviver.reviveAndRetry({
      seatKey: "s1@ns", sessionId: "sess-1",
      rejectCode: "not-accepted:rejected/none/none", msgIdPrefix: "p",
      retry: async () => ({ kind: "accepted", mode: "direct", ackItems: [] }),
    });
    await flush();
    assert.equal(clock.pending(), 1);
    settleReviver.dispose();
    assert.deepEqual(await p, { ok: false, error: "revive-stale" });
    assert.equal(clock.pending(), 0);
  } finally {
    settleReviver.dispose();
  }
});

test("V-1-4 脱敏：白名单短码/未知自由文本收敛 unavailable，事件/日志/status 零泄露", async () => {
  const clock = makeClock();
  const TOKEN = "tok_1234567890abcdef";
  const diag = new WakeDiag({ cap: 64 });
  const cloud = makeCloud({ token: TOKEN, epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
  cloud.diag = { bump: (k, n = 1) => diag.bump(k, n) };
  cloud.diagEvent = (type, fields) => { cloud.events.push({ type, ...fields }); diag.push({ type, ...fields }); };
  cloud.logLine = (line) => { cloud.logs.push(line); diag.pushLogLine(line); };
  Object.assign(cloud, { gates: new Map(), seatsState: new Map(), lease: null, state: "connected", lastError: null, redact: (x) => x, monoNow: () => 0,
    lastStreamDataAt: null, streamConnectedAt: null, streamReconnects: 0, staleReason: () => null });
  let reason = "unavailable";
  const { ctx } = makeCtx({
    openSession: async () => ({ status: "unavailable", reason }),
    sendToSession: () => Promise.resolve(REJECT),
  });
  const reviver = createReviver({
    getCtx: () => ctx, getCloud: () => cloud,
    options: { ...clockOptions(clock), reviveSettleMs: 0, reviveFailBackoffMs: [0] },
  });
  const call = () => reviver.reviveAndRetry({
    seatKey: "s1@ns", sessionId: "sess-1",
    rejectCode: "not-accepted:rejected/none/none", msgIdPrefix: "p",
    retry: async () => ({ kind: "accepted", mode: "direct", ackItems: [] }),
  });
  const lastFail = () => cloud.events.filter((e) => e.type === "revive_fail").at(-1);
  try {
    for (const code of ["navigation_unavailable", "host-disposed", "cancelled",
      "stale-connection", "transport-unavailable", "renderer-unavailable", "ui-target-unavailable",
      "duplicate-request", "window-closed", "unavailable", "timeout", "none"]) {
      reason = ` ${code} `;
      assert.equal((await call()).error, "not-accepted:rejected/none/none");
      assert.equal(lastFail().code, code);
    }
    for (const raw of [`https://user:pass@host/${TOKEN}`, "SECRET-BODY", TOKEN, "secret body",
      "secret-body", "secret_body", "unknown reason"]) {
      reason = raw;
      assert.equal((await call()).error, "not-accepted:rejected/none/none");
      assert.equal(lastFail().code, "unavailable", `reason=${raw}`);
    }
    const blob = JSON.stringify({ events: cloud.events, logs: cloud.logs, diag: diag.stats(), status: buildCloudStatus(cloud) });
    for (const bad of [TOKEN, "user:pass", "http://", "https://", "SECRET-BODY", "secret body",
      "secret-body", "secret_body", "unknown reason"]) {
      assert.equal(blob.includes(bad), false, `泄露 ${bad}`);
    }
  } finally { reviver.dispose(); }
  const errCloud = makeCloud({ token: TOKEN, epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
  const errCtx = makeCtx({ sendToSession: () => {
    throw Object.assign(new Error("x"), { code: `bad_${TOKEN}_tail` });
  } });
  const dErr = createDeliver({ getCtx: () => errCtx.ctx, getCloud: () => errCloud,
    options: { ...clockOptions(clock), reviveSettleMs: 0 } });
  try {
    const r = await dErr.deliver("s1@ns", [{ msg_id: "1".repeat(32), prompt: "x" }]);
    assert.equal(r.error.includes(TOKEN), false);
    assert.equal(r.error.includes("bad__redacted__tail"), true);
  } finally { dErr.dispose(); }
});
test("V-1-4 WakeDiag/cloud_status revive 四计数兼容增量与单事件", async () => {
  const diag = new WakeDiag({ cap: 64 });
  diag.bump("reviveAttempts");
  diag.bump("reviveOk");
  diag.bump("reviveFail", 2);
  diag.bump("reviveCooldownSkip");
  diag.bump("notAKey");
  const stats = diag.stats();
  const wantRevive = { attempts: 1, ok: 1, fail: 2, cooldown_skip: 1 };
  assert.deepEqual(stats.revive, wantRevive);
  assert.equal(stats.clock_jumps, 0);
  assert.equal(stats.backlog_retries, 0);
  assert.equal(stats.send_timeouts, 0);
  assert.ok(Array.isArray(stats.recent_events));
  assert.deepEqual(JSON.parse(JSON.stringify(stats)).revive, wantRevive);
  assert.equal(diag.pushLogLine("revive_ok seat=s1 code=opened"), null);
  const dis = disabledCloudStatus();
  const zero = { attempts: 0, ok: 0, fail: 0, cooldown_skip: 0 };
  assert.deepEqual(dis.diag.revive, zero);
  assert.deepEqual(JSON.parse(JSON.stringify(dis)).diag.revive, zero);
  const fakeCloud = {
    config: { url: "https://wake.example", token: "c".repeat(64), machine: "m",
      seats: { "s1@ns": { sessionId: "sess-1", waitIdle: true } } },
    gates: new Map(), seatsState: new Map(), diag, lease: null, state: "connected", lastError: null,
    redactTokens: () => [], redact: (x) => x, monoNow: () => 0, lastStreamDataAt: null,
    streamConnectedAt: null, streamReconnects: 0, staleReason: () => null,
  };
  const status = buildCloudStatus(fakeCloud);
  assert.deepEqual(status.diag.revive, wantRevive);
  assert.deepEqual(JSON.parse(JSON.stringify(status)).diag.revive, wantRevive);

  const clock = makeClock();
  const wired = new WakeDiag({ cap: 64 });
  const cloud = makeCloud({ epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
  Object.assign(cloud, { diag: { bump: (k, n) => wired.bump(k, n) },
    diagEvent: (type, fields) => wired.push({ type, ...fields }),
    logLine: (line) => wired.pushLogLine(line) });
  const { ctx } = makeCtx({
    openSession: async () => ({ status: "opened" }),
    sendToSession: (input, n) => Promise.resolve(n === 1 ? REJECT : ACCEPT),
  });
  const deliverer = createDeliver({
    getCtx: () => ctx, getCloud: () => cloud,
    options: { ...clockOptions(clock), reviveSettleMs: 0 },
  });
  try {
    const r = await deliverer.deliver("s1@ns", [{ msg_id: "d".repeat(32), prompt: "x" }]);
    assert.equal(r.ok, true);
    const reviveEvents = wired.stats().recent_events.filter((e) => e.type.startsWith("revive_"));
    assert.equal(reviveEvents.length, 1);
    assert.equal(reviveEvents[0].type, "revive_ok");
    assert.equal(reviveEvents[0].code, "opened");
    assert.equal(reviveEvents[0].count, undefined);
    assert.deepEqual(wired.stats().revive, { attempts: 1, ok: 1, fail: 0, cooldown_skip: 0 });
  } finally {
    deliverer.dispose();
  }
});

test("V-1-1 动态开关端到端：env 热切/autoRevive 覆盖/非法值诊断脱敏", async () => {
  const clock = makeClock();
  const cloud = makeCloud({ epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
  const seen = new Set();
  const { ctx, calls } = makeCtx({
    openSession: async () => ({ status: "opened" }),
    sendToSession: (input) => {
      if (seen.has(input.requestId)) return Promise.resolve(ACCEPT);
      seen.add(input.requestId);
      return Promise.resolve(REJECT);
    },
  });
  const env = { MQTT_AGENT_ZCODE_AUTO_REVIVE: "0" };
  const options = { ...clockOptions(clock), env, reviveSettleMs: 0, reviveSuccessCooldownMs: 0 };
  const deliverer = createDeliver({ getCtx: () => ctx, getCloud: () => cloud, options });
  const send = (ch) => deliverer.deliver("s1@ns", [{ msg_id: ch.repeat(32), prompt: ch }]);
  try {
    assert.deepEqual(await send("1"), { ok: false, error: "not-accepted:rejected/none/none" });
    assert.equal(calls.open.length, 0);
    assert.ok(cloud.events.some((e) => e.type === "revive_skip" && e.code === "disabled"));
    env.MQTT_AGENT_ZCODE_AUTO_REVIVE = "1";
    assert.equal((await send("2")).ok, true);
    assert.equal(calls.open.length, 1);
    options.autoRevive = false;
    assert.equal((await send("3")).ok, false);
    assert.equal(calls.open.length, 1);
    options.autoRevive = true;
    env.MQTT_AGENT_ZCODE_AUTO_REVIVE = "0";
    assert.equal((await send("4")).ok, true);
    assert.equal(calls.open.length, 2);
    delete options.autoRevive;
    env.MQTT_AGENT_ZCODE_AUTO_REVIVE = "maybe";
    assert.equal((await send("5")).ok, true);
    assert.equal(calls.open.length, 3);
    assert.ok(cloud.events.some((e) => e.type === "revive_skip" && e.code === "invalid_env"));
    assert.equal(JSON.stringify(cloud.events).includes("maybe"), false);
    assert.equal(JSON.stringify(cloud.logs).includes("maybe"), false);
  } finally { deliverer.dispose(); }
});

test("B55-W2 secret_body 拒收：白名单零泄露且不误触发拉活", async () => {
  const clock = makeClock(), diag = new WakeDiag({ cap: 64 });
  const cloud = makeCloud({ epoch: 1, seats: { "s1@ns": { sessionId: "sess-1" } } });
  cloud.diag = { bump: (k, n = 1) => diag.bump(k, n) };
  cloud.diagEvent = (type, fields) => { cloud.events.push({ type, ...fields }); diag.push({ type, ...fields }); };
  cloud.logLine = (line) => { cloud.logs.push(line); diag.pushLogLine(line); };
  Object.assign(cloud, { seatsState: new Map(), lease: null, state: "connected", lastError: null, redact: (x) => x, monoNow: () => 0, lastStreamDataAt: null, streamConnectedAt: null, streamReconnects: 0, staleReason: () => null });
  const { ctx, calls } = makeCtx({ openSession: async () => ({ status: "opened" }), sendToSession: () => Promise.resolve({ admission: "rejected", delivery: "none", reason: "secret_body" }) });
  const d = createDeliver({ getCtx: () => ctx, getCloud: () => cloud,
    options: { ...clockOptions(clock), reviveSettleMs: 0 } });
  try {
    const r = await d.deliver("s1@ns", [{ msg_id: "e".repeat(32), prompt: "x" }]);
    assert.deepEqual(r, { ok: false, error: "not-accepted:rejected/none/none" });
    assert.equal(calls.open.length, 0, "诊断收敛 none 不得误触发 openSession");
    const blob = JSON.stringify({ r, events: cloud.events, logs: cloud.logs, diag: diag.stats(), status: buildCloudStatus(cloud) });
    assert.equal(blob.includes("secret_body"), false);
  } finally { d.dispose(); }
});

test("V-1-4 plugin.json 契约：grants 仅 sessions.write 且 extension 键不变", () => {
  const manifest = JSON.parse(fs.readFileSync(path.join(PLUGIN_DIR, ".zcode-plugin", "plugin.json"), "utf8"));
  assert.deepEqual(manifest.extension.grants, ["sessions.write"]);
  assert.deepEqual(manifest.extension.protocols, { sessions: 1 });
  assert.deepEqual(Object.keys(manifest.extension).sort(), ["activationEvents", "engines", "grants", "main", "protocols"]);
  assert.equal(manifest.mcpServers, "./.mcp.json");
  assert.equal(scrubDeliverError("not-accepted:rejected/none/none"), "not-accepted:rejected/none/none");
});
