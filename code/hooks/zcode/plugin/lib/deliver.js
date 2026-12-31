// 批 52 T2：ZCode 云端批次投递（requestId 固化 + sendTimeoutMs + 迟到 resolve 观察器）。
// 批 55 T1：拒收签名命中空闲回收时经 revive.js 拉活并复用同一 requestId 重投。
// 超时释放 SeatGate.inflight 后由 CloudClient 退避重试；迟到成功按幂等 msg_id 补 ack 并清 pending。
import crypto from "node:crypto";
import { scrubDeliverError } from "./wake_health.js";
import { ackBatch, dedupKeyOf } from "./ack_delivery.js";
import { createReviver, readCloudLeaseId, shouldReviveOnResult } from "./revive.js";

const MSG_ID_RE = /^[0-9a-f]{32}$/;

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

function shortCode(value, fallback = "unknown", cloud = null) {
  return scrubDeliverError(value, tokensFor(cloud), fallback, 64);
}

const SAFE_SEND_REASON_CODES = new Set(["none", "busy_now", "still_not_ready",
  "flow_control", "idle_reclaimed", "archived", "unavailable", "forbidden",
  "conflict", "cancelled", "timeout", "invalid_input", "invalid_output", "stale",
  "session_closed", "permission_denied", "rate_limited", "queue_full",
  "proto.sessionNotFound", "proto.sessionNotResident"]);

function reasonCode(result) {
  const raw = result && (result.reason_code ?? result.reason);
  if (typeof raw !== "string") return "none";
  const trimmed = raw.trim();
  return SAFE_SEND_REASON_CODES.has(trimmed) ? trimmed : "none";
}

function notAcceptedCode(result, cloud = null) {
  const admission = shortCode(result && result.admission, "unknown", cloud);
  const delivery = shortCode(result && result.delivery, "unknown", cloud);
  return shortCode(
    `not-accepted:${admission}/${delivery}/${reasonCode(result)}`,
    "not-accepted", cloud,
  );
}

export function withTimeout(promise, timeoutMs) {
  const ms = Number(timeoutMs);
  if (!Number.isFinite(ms) || ms <= 0) {
    return Promise.resolve(promise).then(
      (value) => ({ timedOut: false, value }),
      (error) => ({ timedOut: false, error }),
    );
  }
  return new Promise((resolve) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      resolve({ timedOut: true });
    }, ms);
    if (typeof timer.unref === "function") timer.unref();
    Promise.resolve(promise).then(
      (value) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve({ timedOut: false, value });
      },
      (error) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve({ timedOut: false, error });
      },
    );
  });
}

function firstValidId(items) {
  for (const item of items) {
    if (item && typeof item.msg_id === "string" && MSG_ID_RE.test(item.msg_id)) {
      return item.msg_id;
    }
  }
  return null;
}

function remember(map, key) {
  if (!key) return;
  map.set(key, true);
  while (map.size > 2048) map.delete(map.keys().next().value);
}

function keyFor(cloud, item) {
  if (cloud && typeof cloud.dedupKeyFor === "function") return cloud.dedupKeyFor(item);
  return dedupKeyOf(item);
}

export function createDeliver({ getCtx, getCloud, options = {} } = {}) {
  const generatedIds = new WeakMap();
  const lateAcked = new Map();
  const delivered = new Map();
  const uncertain = new Map();
  const reviver = createReviver({ getCloud, getCtx, options });
  let disposed = false;

  function requestIdFor(items) {
    const valid = firstValidId(items);
    if (valid) return valid;
    const anchor = items[0];
    if (anchor && typeof anchor === "object") {
      let id = generatedIds.get(anchor);
      if (!id) {
        id = crypto.randomBytes(16).toString("hex");
        generatedIds.set(anchor, id);
      }
      return id;
    }
    return crypto.randomBytes(16).toString("hex");
  }

  function markDiag(cloud, type, fields) {
    try { cloud?.diagEvent?.(type, fields); } catch { /* ignore */ }
  }

  function removeFromPending(cloud, seatKey, ids) {
    const gate = cloud?.gates?.get(seatKey);
    if (gate && typeof gate.removePending === "function") gate.removePending(ids);
  }

  function attachLate(cloud, seatKey, requestId, promise, items, prompt) {
    const entry = { promise, items: items.slice(), prompt, seatKey, settled: false };
    uncertain.set(requestId, entry);
    const prefix = requestId.slice(0, 8);
    promise.then(async (result) => {
      entry.settled = true;
      if (uncertain.get(requestId) === entry) uncertain.delete(requestId);
      if (disposed) return;
      const admission = result && result.admission;
      const delivery = result && result.delivery;
      if (admission !== "accepted"
          || (delivery !== "start_now" && delivery !== "queued")) {
        const code = notAcceptedCode(result, cloud);
        markDiag(cloud, "send_late_err", { seat: seatKey, msg_id_prefix: prefix,
          code });
        return;
      }
      const mode = delivery === "start_now" ? "direct" : "queued";
      markDiag(cloud, "send_late_ok", { seat: seatKey, msg_id_prefix: prefix, code: mode });
      const keys = items.map((item) => keyFor(cloud, item)).filter(Boolean);
      if (keys.length && keys.every((key) => delivered.has(key))) return;
      const keysToRemove = new Set(keys);
      if (keysToRemove.size) removeFromPending(cloud, seatKey, keysToRemove);
      const toAck = [];
      for (const item of items) {
        const key = keyFor(cloud, item);
        if (!key || lateAcked.has(key)) continue;
        remember(lateAcked, key);
        remember(delivered, key);
        toAck.push(item);
      }
      if (toAck.length) {
        const gate = cloud?.gates?.get?.(seatKey);
        const { failed } = await ackBatch(cloud, seatKey, toAck, mode, gate,
          (it) => keyFor(cloud, it));
        const failedKeys = new Set(failed.map((item) => keyFor(cloud, item)));
        for (const item of toAck) {
          const key = keyFor(cloud, item);
          if (!key || !failedKeys.has(key)) continue;
          lateAcked.delete(key);
          try { cloud?.deliveredLedger?.remember?.(key); } catch { /* ignore */ }
        }
      }
    }).catch((error) => {
      entry.settled = true;
      if (uncertain.get(requestId) === entry) uncertain.delete(requestId);
      if (disposed) return;
      const code = shortCode(error && error.code, "send-error", cloud);
      markDiag(cloud, "send_late_err", { seat: seatKey, msg_id_prefix: prefix, code });
    });
  }

  async function attemptSend(cloud, ctx, seatKey, sessionId, items, prompt,
    requestId, timeoutMs) {
    const prefix = requestId.slice(0, 8);
    let pending;
    try {
      pending = Promise.resolve(ctx.sessions.sendToSession({
        sessionId, prompt, requestId,
      }));
    } catch (error) {
      const code = shortCode(error && error.code, "send-error", cloud);
      try { cloud?.logLine?.(`send_failed seat=${seatKey} code=${code}`); } catch { /* ignore */ }
      markDiag(cloud, "send_failed", { seat: seatKey, msg_id_prefix: prefix, code });
      return { kind: "error", code };
    }
    const raced = await withTimeout(pending, timeoutMs);
    if (raced.timedOut) {
      try { cloud?.diag?.bump?.("sendTimeouts"); } catch { /* ignore */ }
      markDiag(cloud, "send_timeout", { seat: seatKey, msg_id_prefix: prefix,
        code: "send_timeout", elapsed_ms: timeoutMs });
      try { cloud?.logLine?.(`send_timeout seat=${seatKey} ms=${timeoutMs}`); } catch { /* ignore */ }
      attachLate(cloud, seatKey, requestId, pending, items, prompt);
      return { kind: "timeout", code: "send_timeout" };
    }
    if (raced.error) {
      const code = shortCode(raced.error && raced.error.code, "send-error", cloud);
      try { cloud?.logLine?.(`send_failed seat=${seatKey} code=${code}`); } catch { /* ignore */ }
      markDiag(cloud, "send_failed", { seat: seatKey, msg_id_prefix: prefix, code });
      return { kind: "error", code };
    }
    const result = raced.value;
    const admission = result && result.admission;
    const delivery = result && result.delivery;
    if (admission === "accepted" && (delivery === "start_now" || delivery === "queued")) {
      const mode = delivery === "start_now" ? "direct" : "queued";
      for (const item of items) {
        const key = keyFor(cloud, item);
        if (key) remember(delivered, key);
      }
      const ackItems = items.filter((item) => {
        const key = keyFor(cloud, item);
        return !(key && lateAcked.has(key));
      });
      return { kind: "accepted", mode, ackItems };
    }
    const code = notAcceptedCode(result, cloud);
    try { cloud?.logLine?.(`send_unaccepted seat=${seatKey} code=${code}`); } catch { /* ignore */ }
    markDiag(cloud, "send_unaccepted", { seat: seatKey, msg_id_prefix: prefix, code });
    return { kind: "unaccepted", code, result };
  }

  async function deliver(seatKey, batch) {
    const cloud = getCloud();
    const ctx = getCtx();
    const entry = cloud?.config?.seats?.[seatKey];
    if (!entry || !ctx?.sessions?.sendToSession) {
      return { ok: false, error: "seat_unbound" };
    }
    const items = Array.isArray(batch) ? batch.slice() : [];
    if (!items.length) return { ok: false, error: "empty-batch" };
    const prompts = items.map((item) => String(item.prompt || item.body || ""));
    const prompt = prompts.length === 1 ? prompts[0] : prompts.join("\n\n---\n\n");
    const requestId = requestIdFor(items);
    const timeoutMs = Number(options.sendTimeoutMs ?? cloud?.options?.sendTimeoutMs ?? 15000);
    const sessionId = entry.sessionId;
    const snapshot = { cloud, configEpoch: cloud ? cloud.configEpoch : undefined,
      leaseId: cloud ? readCloudLeaseId(cloud) : null };
    const outcome = await attemptSend(cloud, ctx, seatKey, sessionId, items,
      prompt, requestId, timeoutMs);
    if (outcome.kind === "accepted") {
      reviver.noteDelivered(seatKey, sessionId);
      return { ok: true, mode: outcome.mode, ackItems: outcome.ackItems };
    }
    if (outcome.kind !== "unaccepted") {
      return { ok: false, error: outcome.code };
    }
    if (!shouldReviveOnResult(outcome.result)) {
      return { ok: false, error: outcome.code };
    }
    let revived;
    try {
      revived = await reviver.reviveAndRetry({
        seatKey, sessionId, rejectCode: outcome.code,
        msgIdPrefix: requestId.slice(0, 8), requestId, snapshot,
        retry: (retrySessionId) => {
          const retryCtx = getCtx();
          if (!retryCtx?.sessions?.sendToSession) {
            return { kind: "error", code: "seat_unbound" };
          }
          return attemptSend(cloud, retryCtx, seatKey, retrySessionId, items,
            prompt, requestId, timeoutMs);
        },
      });
    } catch (error) {
      const code = shortCode(error && error.code, "revive-error", cloud);
      return { ok: false, error: code };
    }
    if (!revived || revived.attempted === false) {
      return { ok: false, error: outcome.code };
    }
    return revived;
  }

  function dispose() {
    disposed = true;
    try { reviver.dispose(); } catch { /* ignore */ }
    uncertain.clear();
  }

  return { deliver, dispose, uncertain };
}
