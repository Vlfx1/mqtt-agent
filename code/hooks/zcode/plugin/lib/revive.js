// 批 55 T1：ZCode 后台闲置会话自动拉活（openSession → settle → 原 requestId 重投）。
// 纯 Node stdlib；不反向 import deliver.js（attemptSend 由调用方注入）。
import { defaultMonoNow, scrubDeliverError } from "./wake_health.js";

export const REVIVE_DEFAULTS = Object.freeze({
  openTimeoutMs: 5000,
  settleMs: 1500,
  lockWaitMs: 10000,
  successCooldownMs: 5000,
  failBackoffMs: Object.freeze([60000, 120000, 240000, 300000]),
});

const OFF_VALUES = new Set(["0", "false", "off", "no"]);
const ON_VALUES = new Set(["1", "true", "on", "yes"]);
const SAFE_REASON_CODES = new Set([
  "navigation_unavailable", "host-disposed", "cancelled", "stale-connection",
  "transport-unavailable", "renderer-unavailable", "ui-target-unavailable",
  "duplicate-request", "window-closed", "unavailable", "timeout", "none",
]);

const REVIVE_TRIGGER_REASONS = new Set([
  "proto.sessionNotFound", "proto.sessionNotResident",
]);

/** 仅匹配 ZCode 空闲回收的原始响应签名（不反解析格式化错误串）。 */
export function shouldReviveOnResult(result) {
  if (!result || result.admission !== "rejected" || result.delivery !== "none") {
    return false;
  }
  const raw = result.reason_code ?? result.reason;
  if (raw === undefined || raw === null) return true;
  if (typeof raw !== "string") return false;
  const text = raw.trim();
  return text === "" || text.toLowerCase() === "none"
    || REVIVE_TRIGGER_REASONS.has(text);
}

export function readCloudLeaseId(cloud) {
  if (!cloud) return null;
  if (typeof cloud.currentLeaseId === "function") {
    const id = cloud.currentLeaseId();
    return (id !== undefined && id !== null && id !== "") ? id : null;
  }
  if (cloud.lease && typeof cloud.lease === "object") {
    return cloud.lease.leaseId ?? null;
  }
  return cloud.leaseId ?? null;
}

/** 动态开关：options.autoRevive(boolean) > env.MQTT_AGENT_ZCODE_AUTO_REVIVE > true。 */
export function isAutoReviveEnabled(options = {}, env = null, onInvalidEnv = null) {
  const opt = options && typeof options === "object" ? options : {};
  if (typeof opt.autoRevive === "boolean") return opt.autoRevive;
  const source = env != null ? env : (opt.env != null ? opt.env : process.env);
  const raw = source ? source.MQTT_AGENT_ZCODE_AUTO_REVIVE : undefined;
  if (raw === undefined || raw === null) return true;
  const text = String(raw).trim();
  if (text === "") return true;
  const norm = text.toLowerCase();
  if (OFF_VALUES.has(norm)) return false;
  if (ON_VALUES.has(norm)) return true;
  if (typeof onInvalidEnv === "function") {
    try { onInvalidEnv(); } catch { /* ignore */ }
  }
  return true;
}

function pickMs(value, fallback, allowZero = true) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  if (allowZero ? n < 0 : n <= 0) return fallback;
  return n;
}

function resolveBackoff(value) {
  if (!Array.isArray(value) || value.length === 0) {
    return REVIVE_DEFAULTS.failBackoffMs.slice();
  }
  const out = value.map((v) => Number(v)).filter((v) => Number.isFinite(v) && v >= 0);
  return out.length ? out : REVIVE_DEFAULTS.failBackoffMs.slice();
}

function tokensFor(cloud) {
  if (cloud && typeof cloud.redactTokens === "function") {
    try { return cloud.redactTokens() || []; } catch { /* ignore */ }
  }
  const out = [];
  if (cloud && typeof cloud.bridgeToken === "string" && cloud.bridgeToken) {
    out.push(cloud.bridgeToken);
  }
  if (cloud && cloud.config && typeof cloud.config.token === "string"
      && cloud.config.token) {
    out.push(cloud.config.token);
  }
  return out;
}

function shortCode(value, fallback, tokens) {
  return scrubDeliverError(value, tokens, fallback, 64);
}

function reasonShortCode(raw) {
  if (raw === undefined || raw === null) return "unavailable";
  const text = String(raw).trim();
  return SAFE_REASON_CODES.has(text) ? text : "unavailable";
}

function markDiag(cloud, type, fields) {
  try { cloud?.diagEvent?.(type, fields); } catch { /* ignore */ }
}

function logLine(cloud, line) {
  try { cloud?.logLine?.(line); } catch { /* ignore */ }
}

function bump(cloud, key, n = 1) {
  try { cloud?.diag?.bump?.(key, n); } catch { /* ignore */ }
}

export function createReviver({ getCloud, getCtx, options = {} } = {}) {
  const opts = options && typeof options === "object" ? options : {};
  const now = typeof opts.now === "function" ? opts.now : defaultMonoNow;
  const defaultSetTimer = (fn, ms) => {
    const handle = setTimeout(fn, ms);
    if (handle && typeof handle.unref === "function") handle.unref();
    return handle;
  };
  const setTimer = typeof opts.setTimer === "function" ? opts.setTimer : defaultSetTimer;
  const clearTimer = typeof opts.clearTimer === "function"
    ? opts.clearTimer : ((handle) => clearTimeout(handle));
  const injectedSleep = typeof opts.sleep === "function" ? opts.sleep : null;
  const openTimeoutMs = pickMs(opts.reviveOpenTimeoutMs, REVIVE_DEFAULTS.openTimeoutMs, false);
  const settleMs = pickMs(opts.reviveSettleMs, REVIVE_DEFAULTS.settleMs, true);
  const lockWaitMs = pickMs(opts.reviveLockWaitMs, REVIVE_DEFAULTS.lockWaitMs, false);
  const successCooldownMs = pickMs(opts.reviveSuccessCooldownMs,
    REVIVE_DEFAULTS.successCooldownMs, true);
  const failBackoffMs = resolveBackoff(opts.reviveFailBackoffMs);

  const states = new Map();
  const queue = [];
  const activeTimers = new Set();
  const abortWaiters = new Set();
  let disposed = false;
  let locked = false;

  function scheduleTimer(fn, ms) {
    const entry = {
      handle: null, done: false,
      cancel() {
        if (entry.done) return;
        entry.done = true;
        activeTimers.delete(entry);
        if (entry.handle !== null && entry.handle !== undefined) {
          try { clearTimer(entry.handle); } catch { /* ignore */ }
        }
      },
    };
    const fire = () => {
      if (entry.done) return;
      entry.done = true;
      activeTimers.delete(entry);
      fn();
    };
    entry.handle = setTimer(fire, ms);
    if (!entry.done) activeTimers.add(entry);
    return entry;
  }

  function waitPromise(promise, timeoutMs) {
    return new Promise((resolve) => {
      let settled = false;
      let timerEntry = null;
      const abort = () => finish({ status: "disposed" });
      function finish(result) {
        if (settled) return;
        settled = true;
        abortWaiters.delete(abort);
        if (timerEntry) timerEntry.cancel();
        resolve(result);
      }
      if (disposed) { finish({ status: "disposed" }); return; }
      abortWaiters.add(abort);
      if (timeoutMs > 0) {
        timerEntry = scheduleTimer(() => finish({ status: "timeout" }), timeoutMs);
      }
      let observed;
      try { observed = Promise.resolve(promise); }
      catch (error) { finish({ status: "rejected", error }); return; }
      observed.then(
        (value) => finish({ status: "fulfilled", value }),
        (error) => finish({ status: "rejected", error }),
      );
      observed.catch(() => {});
    });
  }

  function waitSettle(ms) {
    if (!(ms > 0)) return Promise.resolve({ status: "fulfilled" });
    if (injectedSleep) {
      let pending;
      try { pending = Promise.resolve(injectedSleep(ms)); }
      catch (error) { pending = Promise.reject(error); }
      return waitPromise(pending, 0);
    }
    return new Promise((resolve) => {
      let settled = false;
      let timerEntry = null;
      const abort = () => finish({ status: "disposed" });
      function finish(result) {
        if (settled) return;
        settled = true;
        abortWaiters.delete(abort);
        if (timerEntry) timerEntry.cancel();
        resolve(result);
      }
      if (disposed) { finish({ status: "disposed" }); return; }
      abortWaiters.add(abort);
      timerEntry = scheduleTimer(() => finish({ status: "fulfilled" }), ms);
    });
  }

  function acquireLock() {
    if (disposed) return Promise.resolve({ ok: false, reason: "disposed" });
    if (!locked) {
      locked = true;
      return Promise.resolve({ ok: true });
    }
    return new Promise((resolve) => {
      const waiter = { settled: false, timer: null, finish: null };
      const finish = (result) => {
        if (waiter.settled) return;
        waiter.settled = true;
        if (waiter.timer) { waiter.timer.cancel(); waiter.timer = null; }
        resolve(result);
      };
      waiter.finish = finish;
      waiter.timer = scheduleTimer(() => {
        const idx = queue.indexOf(waiter);
        if (idx >= 0) queue.splice(idx, 1);
        finish({ ok: false, reason: "lock_timeout" });
      }, lockWaitMs);
      queue.push(waiter);
    });
  }

  function releaseLock() {
    while (queue.length > 0) {
      const waiter = queue.shift();
      if (waiter.settled) continue;
      waiter.finish({ ok: true });
      return;
    }
    locked = false;
  }

  function currentState(seatKey, sessionId) {
    const state = states.get(seatKey);
    if (!state) return null;
    if (state.sessionId !== sessionId) {
      states.delete(seatKey);
      return null;
    }
    return state;
  }

  function isCoolingDown(seatKey, sessionId) {
    const state = currentState(seatKey, sessionId);
    return Boolean(state && now() < state.untilMs);
  }

  function noteDelivered(seatKey, sessionId) {
    const state = currentState(seatKey, sessionId);
    if (!state) return;
    state.failStreak = 0;
    state.untilMs = 0;
  }

  function peekState(seatKey, sessionId) {
    const state = currentState(seatKey, sessionId);
    return state ? { ...state } : null;
  }

  function isAlive(snap) {
    if (disposed) return false;
    let cur;
    try { cur = typeof getCloud === "function" ? getCloud() : null; }
    catch { return false; }
    if (!cur || cur !== snap.cloud) return false;
    if (cur.disposed || cur.stopped || cur.closing) return false;
    if (cur.configEpoch !== snap.configEpoch) return false;
    if (cur.staleReasons && typeof cur.staleReasons.has === "function"
        && cur.staleReasons.has(snap.seatKey)) return false;
    if (cur.seatsState && typeof cur.seatsState.get === "function") {
      const state = cur.seatsState.get(snap.seatKey);
      if (state === "stale" || state === "conflict") return false;
    }
    if (snap.leaseId != null && readCloudLeaseId(cur) !== snap.leaseId) {
      return false;
    }
    const entry = cur.config?.seats?.[snap.seatKey];
    return Boolean(entry && entry.sessionId === snap.sessionId);
  }

  function emit(snap, type, code) {
    const fields = { seat: snap.seatKey, msg_id_prefix: snap.msgIdPrefix, code };
    markDiag(snap.cloud, type, fields);
    logLine(snap.cloud,
      `${type} seat=${snap.seatKey} msg_id_prefix=${snap.msgIdPrefix} code=${code}`);
  }

  function recordFailure(snap, code) {
    const prev = currentState(snap.seatKey, snap.sessionId);
    const failStreak = (prev && prev.failStreak ? prev.failStreak : 0) + 1;
    const backoff = failBackoffMs[Math.min(failStreak - 1, failBackoffMs.length - 1)];
    states.set(snap.seatKey, {
      sessionId: snap.sessionId,
      untilMs: now() + backoff,
      failStreak,
    });
    bump(snap.cloud, "reviveFail");
    emit(snap, "revive_fail", code);
  }

  function recordSuccess(snap) {
    states.set(snap.seatKey, {
      sessionId: snap.sessionId,
      untilMs: now() + successCooldownMs,
      failStreak: 0,
    });
    bump(snap.cloud, "reviveOk");
    emit(snap, "revive_ok", "opened");
  }

  async function reviveAndRetry({
    seatKey, sessionId, rejectCode = "not-accepted", msgIdPrefix = "", retry,
    snapshot = null,
  } = {}) {
    const cloud0 = snapshot ? snapshot.cloud : (typeof getCloud === "function" ? getCloud() : null);
    const snap = {
      cloud: cloud0, seatKey, sessionId, msgIdPrefix,
      configEpoch: snapshot ? snapshot.configEpoch
        : (cloud0 ? cloud0.configEpoch : undefined),
      leaseId: snapshot ? (snapshot.leaseId ?? null) : readCloudLeaseId(cloud0),
    };
    if (disposed) return { ok: false, error: "revive-stale" };
    if (!cloud0 || typeof seatKey !== "string" || !seatKey
        || typeof sessionId !== "string" || !sessionId
        || typeof retry !== "function") {
      return { ok: false, error: "revive-stale" };
    }
    if (!isAutoReviveEnabled(opts, null, () => emit(snap, "revive_skip", "invalid_env"))) {
      emit(snap, "revive_skip", "disabled");
      return { attempted: false, reason: "disabled" };
    }
    if (isCoolingDown(seatKey, sessionId)) {
      bump(snap.cloud, "reviveCooldownSkip");
      emit(snap, "revive_skip", "cooldown");
      return { attempted: false, reason: "cooldown" };
    }
    const ctx0 = typeof getCtx === "function" ? getCtx() : null;
    if (!ctx0 || !ctx0.sessions || typeof ctx0.sessions.openSession !== "function") {
      emit(snap, "revive_skip", "no_api");
      return { attempted: false, reason: "no_api" };
    }
    const lock = await acquireLock();
    if (!lock.ok) {
      if (lock.reason === "disposed") {
        emit(snap, "revive_skip", "stale");
        return { ok: false, error: "revive-stale" };
      }
      emit(snap, "revive_skip", "lock_timeout");
      return { ok: false, error: "revive-lock-timeout" };
    }
    try {
      if (!isAlive(snap)) {
        emit(snap, "revive_skip", "stale");
        return { ok: false, error: "revive-stale" };
      }
      if (isCoolingDown(seatKey, sessionId)) {
        bump(snap.cloud, "reviveCooldownSkip");
        emit(snap, "revive_skip", "cooldown");
        return { attempted: false, reason: "cooldown" };
      }
      const ctx = typeof getCtx === "function" ? getCtx() : null;
      if (!ctx || !ctx.sessions || typeof ctx.sessions.openSession !== "function") {
        emit(snap, "revive_skip", "no_api");
        return { attempted: false, reason: "no_api" };
      }
      if (!isAlive(snap)) {
        emit(snap, "revive_skip", "stale");
        return { ok: false, error: "revive-stale" };
      }
      const tokens = tokensFor(snap.cloud);
      bump(snap.cloud, "reviveAttempts");
      let openPromise;
      try {
        openPromise = Promise.resolve(ctx.sessions.openSession({ sessionId: snap.sessionId }));
      } catch (error) {
        openPromise = Promise.reject(error);
      }
      openPromise.catch(() => {});
      const opened = await waitPromise(openPromise, openTimeoutMs);
      if (disposed || opened.status === "disposed") {
        emit(snap, "revive_skip", "stale");
        return { ok: false, error: "revive-stale" };
      }
      if (!isAlive(snap)) {
        emit(snap, "revive_skip", "stale");
        return { ok: false, error: "revive-stale" };
      }
      if (opened.status === "timeout") {
        recordFailure(snap, "timeout");
        return { ok: false, error: rejectCode };
      }
      if (opened.status === "rejected") {
        recordFailure(snap, "error");
        return { ok: false, error: rejectCode };
      }
      const openResult = opened.value;
      if (!openResult || openResult.status !== "opened") {
        let failCode = "error";
        if (openResult && openResult.status === "unavailable") {
          failCode = reasonShortCode(openResult.reason);
        } else if (openResult && openResult.reason !== undefined) {
          failCode = reasonShortCode(openResult.reason);
        }
        recordFailure(snap, failCode);
        return { ok: false, error: rejectCode };
      }
      if (settleMs > 0) {
        const settled = await waitSettle(settleMs);
        if (disposed || settled.status === "disposed"
            || settled.status === "rejected") {
          emit(snap, "revive_skip", "stale");
          return { ok: false, error: "revive-stale" };
        }
      }
      if (!isAlive(snap)) {
        emit(snap, "revive_skip", "stale");
        return { ok: false, error: "revive-stale" };
      }
      let retryOutcome;
      try {
        retryOutcome = await retry(snap.sessionId);
      } catch (error) {
        retryOutcome = {
          kind: "error",
          code: shortCode(error && error.code, "send-error", tokens),
        };
      }
      if (!isAlive(snap)) {
        emit(snap, "revive_skip", "stale");
        return { ok: false, error: "revive-stale" };
      }
      if (retryOutcome && retryOutcome.kind === "accepted") {
        recordSuccess(snap);
        return { ok: true, mode: retryOutcome.mode, ackItems: retryOutcome.ackItems };
      }
      if (retryOutcome && retryOutcome.kind === "timeout") {
        recordFailure(snap, "timeout");
        return { ok: false, error: "send_timeout" };
      }
      if (retryOutcome && retryOutcome.kind === "unaccepted") {
        recordFailure(snap, "retry_rejected");
        return { ok: false, error: retryOutcome.code };
      }
      const errorCode = shortCode(retryOutcome && retryOutcome.code,
        "send-error", tokens);
      recordFailure(snap, "error");
      return { ok: false, error: errorCode };
    } finally {
      releaseLock();
    }
  }

  function dispose() {
    if (disposed) return;
    disposed = true;
    for (const entry of [...activeTimers]) entry.cancel();
    for (const fn of [...abortWaiters]) fn();
    while (queue.length > 0) {
      const waiter = queue.shift();
      if (!waiter.settled) waiter.finish({ ok: false, reason: "disposed" });
    }
  }

  return {
    reviveAndRetry, noteDelivered, peekState, dispose,
    get disposed() { return disposed; },
  };
}
