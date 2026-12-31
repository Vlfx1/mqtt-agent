// 批61 T3: Wake v2 跨端 Conformance Node 参考校验器（与 code/v2_wake_conformance.py 同源 JSON）。
// 路径基于 import.meta.url，不依赖 process.cwd()。
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import crypto from "node:crypto";
import { fileURLToPath } from "node:url";

const DEFAULT_PATH = fileURLToPath(new URL("./wake_v2_vectors.json", import.meta.url));
const VECTORS_PATH = process.env.WAKE_V2_VECTORS_PATH || DEFAULT_PATH;
const GROUP_IDS = [
  "lease_acquire_and_response", "lease_persist_restart", "lease_renew_and_ttl",
  "lease_conflict_and_probe", "http_error_classification",
  "sse_frame_cursor_and_envelope", "sse_idle_and_clock_jump", "oversize_handling",
  "dedup_and_ack", "credentials_and_host_readiness", "lease_lost_and_offline",
  "multi_seat_config_and_security",
];
const LEASE_RE = /^[0-9a-f]{32}$/;
const EVENT_ID_RE = /^[0-9a-f]{8}-\d+$/;
const TOKEN_RE = /^[0-9a-f]{64}$/;
const INSTANCE_RE = /^[a-z0-9][a-z0-9-]{1,62}$/;
const NS_SEG_RE = /^[a-z0-9][a-z0-9._-]{0,62}$/;
const SEAT_ID_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;
const MACHINE_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const SECRET_64_RE = /[0-9a-fA-F]{64}/;
const RESERVED_SEATS = new Set(["webui-gateway", "human-user", "humanuser", "all", "self"]);
const UTF16_SUFFIX = "\n…（正文截断）";
const ACK_NEVER = new Set([
  "credentials_not_ready", "window_unavailable", "chat_not_found",
  "conversation_switched", "platform_unsupported", "payload_too_large",
]);
const OPS = new Set([
  "lease_response", "lease_persist", "lease_renew", "probe_policy", "probe_request",
  "probe_result", "http_error", "sse_frame", "clock_jump", "stream_stale", "sse_idle",
  "oversize", "truncate_utf16", "wake_pointer", "dedup_key", "ack_policy",
  "credentials_ready", "host_error", "secret_leak", "lease_lost", "offline",
  "wake_config", "seat_isolation", "lease_seat_item",
]);

function leaseResponse(inp) {
  const base = { ok: false, code: null, lease_id: null, ttl_s: 0, heartbeat_s: 0,
    last_event_id: "", actions: [] };
  if (!inp || typeof inp !== "object") return { ...base, code: "invalid_lease_response" };
  const status = inp.status;
  const body = inp.body;
  if (status !== 200) return { ...base, code: `http_${status ?? 0}` };
  if (!body || typeof body !== "object" || Array.isArray(body) || body.ok !== true) {
    return { ...base, code: "invalid_lease_response" };
  }
  const lid = body.lease_id;
  if (typeof lid !== "string" || !LEASE_RE.test(lid)) {
    return { ...base, code: "invalid_lease_response" };
  }
  if (inp.requested_lease_id != null && lid !== inp.requested_lease_id) {
    return { ...base, code: "lease_id_mismatch" };
  }
  let hb = body.heartbeat_s;
  let ttl = body.ttl_s;
  if (typeof hb !== "number" || !Number.isFinite(hb) || hb <= 0) hb = 30;
  if (typeof ttl !== "number" || !Number.isFinite(ttl) || ttl <= 0) ttl = 120;
  let last = String(inp.local_cursor || "");
  const raw = body.last_event_id;
  if (!last && typeof raw === "string" && EVENT_ID_RE.test(raw)) last = raw;
  return { ok: true, code: null, lease_id: lid, ttl_s: ttl, heartbeat_s: hb,
    last_event_id: last,
    actions: ["persist_lease_0600", "schedule_heartbeat", "open_stream"] };
}

function leasePersist(inp) {
  const ok = { reuse: true, clear: false, mode: "0600" };
  const no = { reuse: false, clear: false, mode: "0600" };
  if (inp.endpoint_changed === true || inp.no_seats === true) return { ...no, clear: true };
  const rec = inp.record;
  if (rec == null) return no;
  const cfg = inp.config || {};
  const bad = typeof rec !== "object" || rec.v !== 1 || typeof rec.lease_id !== "string"
    || !LEASE_RE.test(rec.lease_id);
  if (bad || rec.url !== cfg.url || rec.token_id !== cfg.token_id) return { ...no, clear: true };
  if (rec.pid !== (inp.current_pid ?? 0) && inp.other_pid_alive === true) return no;
  return ok;
}

function leaseRenew(inp) {
  const status = inp.status;
  const body = inp.body;
  const elapsed = Number(inp.elapsed_ms || 0);
  const ttl = Number(inp.ttl_ms || 120000);
  const hb = Number(inp.heartbeat_ms || 30000);
  const fails = Number(inp.renew_fails || 0);
  const err = inp.error || `lease_http_${status ?? 0}`;
  if (status === 401) return { action: "auth_error", keep_lease: false, need_backlog: false,
    next_renew_ms: 0, error: "unauthorized" };
  const valid = status === 200 && body && typeof body === "object" && body.ok === true
    && typeof body.lease_id === "string" && LEASE_RE.test(body.lease_id);
  if (valid && (inp.requested_lease_id == null || inp.requested_lease_id === body.lease_id)) {
    const nxt = Math.max(1, Math.floor(Math.min(hb, Math.floor(ttl * 0.4))));
    const rebuild = inp.epoch_changed === true || inp.stream_stale === true;
    return { action: rebuild ? "rebuild_stream" : "renew_ok", keep_lease: true,
      need_backlog: rebuild, next_renew_ms: nxt, error: null };
  }
  if (status === 200) return { action: "renew_invalid", keep_lease: true, need_backlog: false,
    next_renew_ms: Math.floor(hb), error: "lease_renew_invalid" };
  if (elapsed >= ttl) return { action: "expire_reconnect", keep_lease: false, need_backlog: true,
    next_renew_ms: 0, error: err };
  const remaining = Math.max(1, Math.floor(ttl - elapsed));
  return { action: "keep_lease_backoff", keep_lease: true, need_backlog: false,
    next_renew_ms: Math.floor(Math.min(500 * (2 ** Math.min(fails, 5)), remaining)), error: err };
}

function probePolicy(inp) {
  const source = inp.source;
  const force = inp.force === true;
  const allowed = source === "manual_bind";
  if (force && !allowed) return { ok: false, code: "invalid_args", actions: ["reject_force"], force_allowed: false };
  if (inp.auth_state === "auth_error") return { ok: false, code: "auth_error", actions: ["stop_probe"], force_allowed: allowed };
  if (source === "conflict_probe") {
    return { ok: true, code: null, force_allowed: false,
      actions: inp.has_conflict === false ? ["noop"] : ["lease_request", "schedule_next_probe_60s"] };
  }
  if (source === "auto_bind") return { ok: true, code: null, actions: ["lease_request"], force_allowed: false };
  if (source === "manual_bind") return { ok: true, code: null, force_allowed: true,
    actions: [force ? "lease_request_force" : "lease_request"] };
  return { ok: false, code: "invalid_source", actions: [], force_allowed: false };
}

function probeRequest(inp) {
  const states = inp.states || {};
  const stale = new Set(inp.stale || []);
  const target = inp.target || "";
  if (stale.has(target) || states[target] === "stale"
      || (target && !(target in states))) {
    return { seat_list: [], force: false, error: "stale_target", includes_stale: false };
  }
  const chosen = new Set();
  for (const [k, v] of Object.entries(states)) {
    if (!stale.has(k) && v !== "conflict" && v !== "stale") chosen.add(k);
  }
  if (target) chosen.add(target);
  const seat_list = [...chosen].sort();
  return { seat_list, force: false, error: null, includes_stale: seat_list.some((s) => stale.has(s)) };
}

function probeResult(inp) {
  const status = inp.status;
  const seat = inp.seat || "";
  if (status === 200 && (inp.ok ?? true) === true) {
    const actions = [];
    if (inp.lease_changed || inp.epoch_changed || inp.stream_healthy === false) actions.push("rebuild_stream");
    actions.push("sync_backlog");
    const has_conflict = Boolean(inp.has_conflict);
    if (has_conflict) actions.push("schedule_next_probe_60s");
    return { actions, need_backlog: true, probe_scheduled: has_conflict, marked_conflict: [] };
  }
  if (status === 401) return { actions: ["stop_probe", "auth_error"], need_backlog: false, probe_scheduled: false, marked_conflict: [] };
  if (status === 409) return { actions: ["mark_conflict", "schedule_next_probe_60s"], need_backlog: false,
    probe_scheduled: true, marked_conflict: seat ? [seat] : [] };
  if (status === 404 && inp.error === "lease_offline") return { actions: ["drop_persisted_lease", "reconnect_now"],
    need_backlog: true, probe_scheduled: false, marked_conflict: [] };
  if (status === 403 && inp.error === "lease_forbidden") return { actions: ["drop_reusable_lease", "clear_lease", "reconnect"],
    need_backlog: false, probe_scheduled: false, marked_conflict: [] };
  return { actions: ["backoff"], need_backlog: false, probe_scheduled: false, marked_conflict: [] };
}

function classifyHttpError(status, error, context = "lease") {
  const err = String(error || "");
  const row = (cls, code, retryable, action) => ({ class: cls, code, retryable, action, context });
  if (status === 401) return row("auth_error", "unauthorized", false, "set_auth_error_no_tight_retry");
  if (status === 403 && err === "lease_forbidden") return row("lease_forbidden", "lease_forbidden", true, "drop_lease_reusable_reconnect");
  if (status === 403 && ["reserved_seat", "seat_archived", "hidden_namespace"].includes(err)) return row("seat_rejected", err, false, "disable_seat_fail_closed");
  if (status === 404 && ["lease_offline", "unknown_seat", "unknown_lease"].includes(err)) {
    const table = {
      lease_offline: ["lease_offline", true, "drop_persisted_reconnect_now"],
      unknown_seat: ["unknown_seat", false, "disable_seat_keep_others"],
      unknown_lease: ["unknown_lease", true, "clear_lease_reconnect_backoff"],
    };
    const [cls, retry, act] = table[err];
    return row(cls, err, retry, act);
  }
  if (status === 409 && (err === "lease_conflict" || err === "")) return row("lease_conflict", "lease_conflict", true, "mark_conflict_probe_60s_no_force");
  if (status === 429) return row("rate_limited", err || "rate_limited", true, "backoff_retry");
  if (status === 503) return row("broker_unavailable", err || "broker_unavailable", true, "retry_keep_lease_backoff");
  if (status === 400) return row("bad_request", err || "bad_request", false, "no_retry");
  if (Number.isInteger(status) && status >= 500) return row("internal_error", err || `http_${status}`, true, "backoff_retry");
  return row("http_error", err || `http_${status}`, false, "no_retry");
}

function sseFrame(inp) {
  const event = inp.event || "message";
  const data = inp.data;
  let candidate = inp.frame_id || (data && typeof data === "object" && !Array.isArray(data) ? data.event_id : "");
  if (typeof candidate !== "string") candidate = "";
  const candOk = EVENT_ID_RE.test(candidate);
  const out = { valid: false, advance: false, deliver: false, code: null, candidate, blocking: false };
  if (typeof data === "string") return { ...out, code: "bad_json" };
  if (event === "renamed") {
    const hasSeatId = data && typeof data === "object" && Object.prototype.hasOwnProperty.call(data, "seat_id");
    const hasSeatName = data && typeof data === "object" && Object.prototype.hasOwnProperty.call(data, "seat_name");
    if (!data || typeof data !== "object" || Array.isArray(data)
        || String(inp.frame_id == null ? "" : inp.frame_id).trim() !== ""
        || typeof data.space_id !== "string" || !data.space_id.trim()
        || typeof data.space_name !== "string" || !data.space_name.trim()
        || Object.prototype.hasOwnProperty.call(data, "id")
        || Object.prototype.hasOwnProperty.call(data, "event_id")
        || Object.prototype.hasOwnProperty.call(data, "kind")
        || hasSeatId !== hasSeatName
        || (hasSeatId && (typeof data.seat_id !== "string" || !data.seat_id.trim()))
        || (hasSeatName && (typeof data.seat_name !== "string" || !data.seat_name.trim()))) {
      return { ...out, valid: false, deliver: false, advance: false, code: "invalid_renamed", blocking: false };
    }
    return { ...out, valid: true, deliver: false, advance: false, code: null, blocking: false };
  }
  if (event === "message" || event === "group_message") {
    if (!data || typeof data !== "object" || Array.isArray(data)) return { ...out, code: "missing_data" };
    for (const k of ["ns", "seat", "msg_id"]) {
      if (typeof data[k] !== "string" || !data[k]) return { ...out, code: "missing_field" };
    }
    if (!LEASE_RE.test(data.msg_id)) return { ...out, code: "bad_msg_id" };
    return { ...out, valid: true, deliver: true, advance: candOk, code: candOk ? null : "invalid_event_id" };
  }
  if (event === "read_sync") {
    if (!data || typeof data !== "object" || Array.isArray(data)
        || typeof data.ns !== "string" || !data.ns
        || typeof data.seat !== "string" || !data.seat
        || !Array.isArray(data.items)) {
      return { ...out, valid: false, deliver: false, advance: false, code: "invalid_read_sync", blocking: false };
    }
    return { ...out, valid: true, deliver: false, advance: false, code: null, blocking: false,
      readSync: { ns: data.ns, seat: data.seat, items: data.items } };
  }
  if (event === "ready" || event === "lease_lost") {
    if (data != null && (typeof data !== "object" || Array.isArray(data))) return { ...out, code: "bad_json" };
    if (event === "lease_lost" && (!data || typeof data !== "object" || Array.isArray(data))) return { ...out, code: "missing_field" };
    return { ...out, valid: true, deliver: false, advance: candOk,
      code: candOk ? null : (candidate ? "invalid_event_id" : "missing_event_id") };
  }
  return { ...out, code: "unknown_event" };
}

function clockJump(inp) {
  const jump = Math.abs(Number(inp.wall_delta_ms) - Number(inp.mono_delta_ms)) > Number(inp.threshold_ms ?? 5000);
  return { jump, actions: jump ? ["need_backlog", "abort_stream", "reopen_stream"] : [] };
}

function streamStale(inp) {
  const idle = Number(inp.sse_idle_timeout_ms || 45000);
  const explicit = Number(inp.stream_stale_ms || 0);
  const limit = explicit > 0 ? Math.trunc(explicit) : Math.trunc(Math.max(idle, 45000));
  const stale = inp.state !== "connected" || !inp.has_abort || Number(inp.idle_elapsed_ms || 0) > limit;
  return { stale: Boolean(stale), limit_ms: limit };
}

function sseIdle(inp) {
  const rc = Number(inp.last_activity_age_ms || 0) > Number(inp.sse_idle_timeout_ms || 45000);
  return { reconnect: rc, code: rc ? "idle_timeout" : null };
}

function oversize(inp) {
  const size = Number(inp.frame_bytes || 0);
  const limit = Number(inp.limit_bytes || 2 * 1024 * 1024);
  const salvage = inp.salvage_event_id;
  const consecutive = Number(inp.consecutive || 0);
  if (size <= limit) return { accept: true, advance_cursor: false, ack: false, action: "accept", code: null, loop_guard: false };
  if (typeof salvage === "string" && EVENT_ID_RE.test(salvage)) return { accept: false, advance_cursor: true, ack: false, action: "oversized_skip_advance", code: "oversized_skip", loop_guard: false };
  if (consecutive >= 3) return { accept: false, advance_cursor: false, ack: false, action: "circuit_open", code: "oversize_loop", loop_guard: true };
  return { accept: false, advance_cursor: false, ack: false, action: "reconnect_backoff", code: "sse-buffer-too-large", loop_guard: false };
}

function truncatedOut(inp) {
  const text = String(inp.unit_char || "a").repeat(Number(inp.count || 0));
  const limit = Number(inp.limit_units || 30000);
  if (text.length <= limit) return { truncated: false, out_units: text.length, suffix: false };
  const suffixUnits = UTF16_SUFFIX.length;
  const budget = Math.max(0, limit - suffixUnits);
  let used = 0;
  let out = "";
  for (const ch of text) {
    const u = ch.length;
    if (used + u > budget) break;
    out += ch;
    used += u;
  }
  const suffix = limit >= suffixUnits ? UTF16_SUFFIX : "";
  return { truncated: true, out_units: out.length + suffix.length, suffix: Boolean(suffix) };
}

function wakePointer(inp) {
  if (inp.mode === "fits") {
    const text = String(inp.unit_char || "a").repeat(Number(inp.count || 0));
    return { fits: text.length <= 512 };
  }
  const body = Number(inp.body_units || 0);
  if (body > 28000) return { pointer: true };
  if (inp.prompt_units == null) return { pointer: false };
  return { pointer: Number(inp.prompt_units || 0) > 30000 };
}

function dedupKey(inp) {
  const oi = String(inp.origin_instance || "");
  const mid = String(inp.msg_id || "");
  return oi && LEASE_RE.test(mid) ? { valid: true, key: `${oi}:${mid}` } : { valid: false, key: "" };
}

function ackPolicy(inp) {
  const kind = inp.kind || "message";
  const ackStatus = inp.ack_status;
  const body = inp.ack_body && typeof inp.ack_body === "object" ? inp.ack_body : {};
  const base = { deliver: false, ack: false, action: "fail_closed", dedup_remember: false, clear_lease: false, release_seen: false };
  if (inp.dedup_hit === true) return { ...base, ack: kind === "message", action: "dedup_skip_ack_only", dedup_remember: true };
  if (inp.delivered !== true) {
    const resultCode = String(inp.result_code || "");
    const acts = {
      window_unavailable: "recovery_schedule", chat_not_found: "recovery_schedule",
      credentials_not_ready: "wait_credentials_retry",
      conversation_switched: "hold_fail_closed_resync", deliver_failed: "deliver_backoff",
    };
    return { ...base, action: acts[resultCode] || "fail_closed", release_seen: true };
  }
  if (kind === "group_message") return { ...base, deliver: true, ack: false, action: "no_ack_group", dedup_remember: true };
  if (ackStatus === 404) {
    const err = body.error && typeof body.error === "object" ? body.error : {};
    const drop = err.code === "message_not_found";
    return { ...base, deliver: true, ack: true, dedup_remember: true,
      action: drop ? "ack_404_drop_pending" : "ack_404_clear_lease", clear_lease: !drop };
  }
  if (ackStatus === 401) return { ...base, deliver: true, ack: true, action: "ack_auth_error", dedup_remember: true };
  if (ackStatus === 200 && body.ok === true
      && (body.acked === true || ["duplicate", "group_no_ack"].includes(body.reason))) {
    return { ...base, deliver: true, ack: true, action: "ack_ok", dedup_remember: true };
  }
  return { ...base, deliver: true, ack: true, action: "ack_retry_only", dedup_remember: true };
}

function hostError(inp) {
  const table = {
    window_unavailable: [true, "recovery_schedule"], chat_not_found: [true, "recovery_schedule"],
    credentials_not_ready: [true, "wait_credentials_retry"],
    conversation_switched: [true, "hold_fail_closed_resync"],
    deliver_failed: [true, "deliver_backoff"], platform_unsupported: [false, "fail_closed"],
  };
  const [retryable, action] = table[String(inp.code || "")] || [false, "fail_closed"];
  return { ack: false, retryable, action };
}

function secretLeaks(text, secrets = []) {
  const body = String(text || "");
  const leaks = SECRET_64_RE.test(body) ? ["64hex"] : [];
  if ((secrets || []).some((s) => typeof s === "string" && s.length >= 8 && body.includes(s))) leaks.push("secret");
  return leaks;
}

function leaseLost(inp) {
  const states = { ...(inp.current_states || {}) };
  const reason = String(inp.reason || "lease_lost");
  const seat = inp.seat || "*";
  const nonStale = Object.keys(states).filter((k) => states[k] !== "stale");
  const out = { clear_lease: false, clear_persisted: false, seat_states: states,
    need_backlog: false, abort_stream: false, probe: false, reconnect: false, error: `lease_lost:${reason}` };
  if (reason === "replaced") {
    nonStale.forEach((k) => { states[k] = "conflict"; });
    return { ...out, clear_lease: true, clear_persisted: true, need_backlog: true, abort_stream: true, probe: true };
  }
  if (reason === "expired" || (["shutdown", "hidden_namespace"].includes(reason) && seat === "*")) {
    nonStale.forEach((k) => { states[k] = "pending"; });
    return { ...out, clear_lease: true, clear_persisted: true, need_backlog: true, abort_stream: true, reconnect: true };
  }
  if (seat in states && states[seat] !== "stale") {
    states[seat] = "conflict";
    return { ...out, probe: true };
  }
  return out;
}

function offline(inp) {
  const out = { offline_ids: [], dedupe: true, idempotent: true, bounded: true };
  if (inp.closed !== true) return out;
  const ids = new Set();
  for (const k of ["known_lease_id", "inflight_lease_id"]) {
    if (typeof inp[k] === "string" && LEASE_RE.test(inp[k])) ids.add(inp[k]);
  }
  for (const v of inp.inflight_lease_ids || []) if (typeof v === "string" && LEASE_RE.test(v)) ids.add(v);
  return { ...out, offline_ids: [...ids].sort() };
}

function validV2Seat(raw) {
  const seat = String(raw || "");
  if (!seat || [...seat].some((ch) => /\s/.test(ch) || ch.codePointAt(0) < 0x20)
      || seat.includes("@") || seat.includes("://")) return [false, "invalid_seat"];
  let rest = seat;
  if (seat.includes(":")) {
    const idx = seat.indexOf(":");
    const inst = seat.slice(0, idx);
    rest = seat.slice(idx + 1);
    if (!INSTANCE_RE.test(inst) || rest.includes(":")) return [false, "invalid_seat"];
  }
  const parts = rest.split("/");
  if (parts.length < 2 || parts.length - 1 > 8) return [false, "invalid_seat"];
  const nsParts = parts.slice(0, -1);
  const seatId = parts[parts.length - 1];
  if (nsParts.reduce((n, p) => n + p.length, 0) + nsParts.length - 1 > 128) return [false, "invalid_seat"];
  if (nsParts.some((seg) => !NS_SEG_RE.test(seg) || seg === "." || seg === "..")) return [false, "invalid_seat"];
  if (/^[0-9]+$/.test(nsParts[0])) return [false, "invalid_seat"];
  if (!SEAT_ID_RE.test(seatId)) return [false, "invalid_seat"];
  return RESERVED_SEATS.has(seatId) ? [false, "reserved_seat"] : [true, null];
}

function wakeConfig(inp) {
  const url = String(inp.url || "");
  let u;
  try { u = new URL(url); } catch { return { ok: false, code: "invalid_url" }; }
  const badUrl = !["http:", "https:"].includes(u.protocol) || !u.hostname || u.username || u.password
    || u.search || u.hash || /[\s\x00-\x1f]/.test(url);
  if (badUrl) return { ok: false, code: "invalid_url" };
  if (!TOKEN_RE.test(String(inp.token || ""))) return { ok: false, code: "invalid_token" };
  if (String(inp.machine || "") && !MACHINE_RE.test(String(inp.machine))) return { ok: false, code: "invalid_machine" };
  const [ok, code] = validV2Seat(inp.seat);
  return ok ? { ok: true, code: null } : { ok: false, code };
}

function leaseSeatItem(inp) {
  if (!inp || typeof inp !== "object" || Array.isArray(inp)) {
    return { ok: false, code: "invalid_lease_seat", seat: null };
  }
  for (const k of ["id", "ns", "seat_name", "space_name", "state"]) {
    if (typeof inp[k] !== "string" || !inp[k].trim()) {
      return { ok: false, code: "invalid_lease_seat", seat: null };
    }
  }
  return { ok: true, code: null, seat: {
    id: inp.id, ns: inp.ns, seat_name: inp.seat_name,
    space_name: inp.space_name, state: inp.state,
  } };
}

function seatIsolation(inp) {
  const states = inp.states || {};
  const stale = new Set(Object.keys(states).filter((k) => states[k] === "stale"));
  for (const s of inp.stale || []) stale.add(s);
  const eligible = Object.keys(states).filter((k) => !stale.has(k) && states[k] !== "conflict").sort();
  const conflict = Object.keys(states).filter((k) => !stale.has(k) && states[k] === "conflict").sort();
  return { eligible, conflict, stale: [...stale].sort() };
}

function dispatch(op, inp) {
  const table = {
    lease_response: leaseResponse, lease_persist: leasePersist, lease_renew: leaseRenew,
    probe_policy: probePolicy, probe_request: probeRequest, probe_result: probeResult,
    http_error: (x) => classifyHttpError(x.status, x.error), sse_frame: sseFrame,
    clock_jump: clockJump, stream_stale: streamStale, sse_idle: sseIdle, oversize,
    truncate_utf16: truncatedOut, wake_pointer: wakePointer, dedup_key: dedupKey, ack_policy: ackPolicy,
    credentials_ready: (x) => ({ ready: x.has_ls === true && x.has_csrf === true && x.exe_resolvable === true }),
    host_error: hostError, secret_leak: (x) => ({ leaks: secretLeaks(x.text, x.secrets) }),
    lease_lost: leaseLost, offline, wake_config: wakeConfig, seat_isolation: seatIsolation,
    lease_seat_item: leaseSeatItem,
  };
  return table[op] ? table[op](inp) : { _unknown_op: op };
}

function validateStructure(data) {
  const fails = [];
  if (!data || typeof data !== "object") return ["顶层必须是 JSON object"];
  if (data.schema_version !== 1) fails.push("schema_version 必须为 1");
  if (data.contract !== "wake-v2-conformance") fails.push("contract 必须为 wake-v2-conformance");
  if (!Array.isArray(data.groups)) return [...fails, "groups 必须是数组"];
  if (JSON.stringify(data.groups.map((g) => g && g.group_id)) !== JSON.stringify(GROUP_IDS)) {
    fails.push("group_id 必须精确覆盖 12 组且顺序固定");
  }
  const seen = new Set();
  for (const g of data.groups) {
    if (!g || typeof g !== "object" || typeof g.rule !== "string" || g.rule.trim().length < 8) fails.push(`${g && g.group_id}: rule 缺失/过短`);
    if (!Array.isArray(g.cases) || !g.cases.length) { fails.push(`${g && g.group_id}: cases 必须非空数组`); continue; }
    const kinds = new Set();
    for (const c of g.cases) {
      if (!c || typeof c !== "object") { fails.push(`${g.group_id}: case 非对象`); continue; }
      if (typeof c.id !== "string" || !c.id) fails.push(`${g.group_id}: 缺 id`);
      else if (seen.has(c.id)) fails.push(`重复 case id：${c.id}`);
      else seen.add(c.id);
      if (!["positive", "negative"].includes(c.kind)) fails.push(`${c.id}: kind 非法`);
      else kinds.add(c.kind);
      if (!OPS.has(c.op)) fails.push(`${c.id}: op 非法 ${c.op}`);
      if (!c.input || typeof c.input !== "object" || Array.isArray(c.input)) fails.push(`${c.id}: input 必须为对象`);
      if (!c.expect || typeof c.expect !== "object" || !Object.keys(c.expect).length) fails.push(`${c.id}: expect 必须为非空对象`);
    }
    if (!kinds.has("positive") || !kinds.has("negative")) fails.push(`${g.group_id}: 必须同时含 positive 与 negative 用例`);
  }
  return fails;
}

function runConformance(data, fn = dispatch) {
  const structureFailures = validateStructure(data);
  const failures = [...structureFailures];
  let passed = 0;
  let total = 0;
  if (!structureFailures.length) {
    for (const group of data.groups) {
      for (const c of group.cases) {
        total += 1;
        const actual = fn(c.op, c.input);
        let bad = false;
        for (const [key, want] of Object.entries(c.expect)) {
          try {
            assert.deepStrictEqual(actual[key], want);
          } catch {
            failures.push(`${c.id}: ${key} 期望 ${JSON.stringify(want)} 实得 ${JSON.stringify(actual[key])}`);
            bad = true;
          }
        }
        if (!bad) passed += 1;
      }
    }
  }
  return { passed, total, failures };
}

function loadVectors() {
  return JSON.parse(fs.readFileSync(VECTORS_PATH, "utf8"));
}

test("wake v2 vectors: 12 groups + positive/negative structure", () => {
  const data = loadVectors();
  assert.deepStrictEqual(data.groups.map((g) => g.group_id), GROUP_IDS);
  assert.strictEqual(data.groups.length, 12);
  for (const g of data.groups) {
    assert.ok(g.cases.some((c) => c.kind === "positive"), `${g.group_id} 缺 positive`);
    assert.ok(g.cases.some((c) => c.kind === "negative"), `${g.group_id} 缺 negative`);
  }
});

test("wake v2 vectors: Node reference state machine passes all cases", () => {
  const data = loadVectors();
  const result = runConformance(data);
  assert.deepStrictEqual(result.failures, []);
  assert.strictEqual(result.passed, result.total);
  assert.ok(result.total >= 100, `向量用例数异常：${result.total}`);
});

test("wake v2 vectors: mutations are red (force / cursor / ack / missing group)", () => {
  const base = loadVectors();
  const mutate = (fn) => {
    const data = JSON.parse(JSON.stringify(base));
    fn(data);
    return runConformance(data);
  };
  const byId = (data, id) => data.groups.flatMap((g) => g.cases).find((c) => c.id === id);
  assert.ok(mutate((d) => { byId(d, "g04_probe_force_forbidden").expect.ok = true; }).failures.length > 0, "force 变异未红");
  assert.ok(mutate((d) => { byId(d, "g06_message_bad_frame_id_still_deliver").expect.advance = true; }).failures.length > 0, "游标变异未红");
  assert.ok(mutate((d) => { byId(d, "g09_credentials_not_ready_no_ack").expect.ack = true; }).failures.length > 0, "未投递先 ack 变异未红");
  assert.ok(mutate((d) => { byId(d, "g06_read_sync_valid_no_cursor").expect.advance = true; }).failures.length > 0, "read_sync 游标变异未红");
  assert.ok(mutate((d) => { byId(d, "g06_read_sync_bad_items_not_array").expect.code = null; }).failures.length > 0, "read_sync 畸形码变异未红");
  assert.ok(mutate((d) => { byId(d, "g06_renamed_valid_space_only").expect.advance = true; }).failures.length > 0, "renamed 游标变异未红");
  assert.ok(mutate((d) => { byId(d, "g06_renamed_missing_space_name").expect.code = null; }).failures.length > 0, "renamed 畸形码变异未红");
  assert.ok(mutate((d) => { byId(d, "g01_seat_item_exact_five_keys").expect.seat.seat_name = "WRONG"; }).failures.length > 0, "lease_seat_item 名称翻译变异未红");
  assert.ok(mutate((d) => { byId(d, "g01_seat_item_missing_space_name").expect.code = null; }).failures.length > 0, "lease_seat_item 畸形码变异未红");
  assert.ok(mutate((d) => { d.groups.pop(); }).failures.length > 0, "缺组变异未红");
});

// 批 64 T1：真实 vendored wake_core 与三端入口静态接线 / LF-SHA256 只读门禁。
const WAKE_CORES = [
  "../../../code/hooks/zcode/plugin/lib/wake_core.mjs",
  "../../../code/hooks/antigravity/plugin/lib/wake_core.mjs",
  "../../../code/hooks/gemini/plugin/lib/wake_core.mjs",
];
const ENTRY_FILES = [
  "../../../code/hooks/zcode/plugin/lib/cloud_sse.js",
  "../../../code/hooks/antigravity/plugin/lib/cloud_sse.mjs",
  "../../../code/hooks/gemini/plugin/lib/cloud.mjs",
];
function wakeCorePath(rel) { return fileURLToPath(new URL(rel, import.meta.url)); }
function lfSha(rel) {
  const raw = fs.readFileSync(wakeCorePath(rel), "utf8").replace(/\r\n/g, "\n").replace(/\r/g, "\n");
  return crypto.createHash("sha256").update(raw, "utf8").digest("hex");
}

test("wake v2 vendor: LF-normalized SHA-256 identical and zero relative import", () => {
  const hashes = WAKE_CORES.map(lfSha);
  assert.ok(hashes.every((h) => h === hashes[0]), `wake_core SHA 漂移：${hashes}`);
  for (const rel of WAKE_CORES) {
    const src = fs.readFileSync(wakeCorePath(rel), "utf8");
    assert.ok(!/^\s*import\s.+from\s+["']\./m.test(src), `${rel} 含相对 import`);
    assert.ok(!/require\s*\(/.test(src), `${rel} 含 require`);
  }
});

test("wake v2 vendor: three real state-machine entries statically import wake_core", () => {
  for (const rel of ENTRY_FILES) {
    const src = fs.readFileSync(wakeCorePath(rel), "utf8");
    assert.ok(/import\s+\{[^}]*\}\s+from\s+["']\.\/wake_core\.mjs["']/.test(src),
      `${rel} 未静态 import ./wake_core.mjs`);
  }
});

test("wake v2 vendor: real dispatch passes all vectors", async () => {
  const data = loadVectors();
  const SERVER_ONLY_OPS = new Set(["wake_pointer", "lease_seat_item"]);
  for (const rel of WAKE_CORES) {
    const mod = await import(new URL(rel, import.meta.url).href);
    assert.equal(typeof mod.dispatch, "function", `${rel} 缺 dispatch`);
    const result = runConformance(data, (op, inp) =>
      SERVER_ONLY_OPS.has(op) ? dispatch(op, inp) : mod.dispatch(op, inp));
    assert.deepStrictEqual(result.failures, [], `${rel} 向量失败：${result.failures.slice(0, 3)}`);
    assert.equal(result.passed, result.total);
  }
});

test("wake v2 vendor: normalize/ack404/dedup/config planner exports", async () => {
  const mod = await import(new URL(WAKE_CORES[0], import.meta.url).href);
  const flat = mod.normalizeWakeError(409, { ok: false, error: "lease_conflict", seat: "s@n" }, {});
  assert.equal(flat.code, "lease_conflict");
  assert.equal(flat.retryable, true);
  assert.equal(flat.details.seat, "s@n");
  const nested = mod.normalizeWakeError(429,
    { ok: false, error: { code: "too_many_streams", message: "x", retryable: true, hint: "h", details: { retry_after_ms: 7000 } } },
    { "Retry-After": "2" });
  assert.equal(nested.code, "too_many_streams");
  assert.equal(nested.retryAfterMs, 7000);
  assert.equal(nested.details.retry_after_ms, 7000);
  const html = mod.normalizeWakeError(502, "<html>bad gateway</html>", {});
  assert.equal(html.status, 502);
  assert.equal(html.retryable, true);
  assert.equal(mod.normalizeWakeError(429, { ok: false, error: "rate_limited" },
    { "Retry-After": "999" }).retryAfterMs, 60000);
  assert.equal(mod.ack404Decision({ status: 404, body: { ok: false, error: { code: "message_not_found" } } }).clear_lease, false);
  assert.equal(mod.ack404Decision({ status: 404, body: { ok: false, error: { code: "unknown_lease" } } }).clear_lease, true);
  const bare = mod.ack404Decision(mod.normalizeWakeError(404, "", {}));
  assert.equal(bare.clear_lease, false);
  assert.equal(bare.warn, true);
  const mid = "0123456789abcdef0123456789abcdef";
  assert.deepStrictEqual(mod.dedupKey("", mid, "local"), { valid: true, key: `local:${mid}` });
  assert.deepStrictEqual(mod.dedupKey("", mid, ""), { valid: false, key: "" });
  const plan = mod.planConfigMigration({ version: 1, seats: { "a@ns": {} }, chatTitle: "t" },
    { now: "2026-12-28T00:00:00+08:00", selfInstanceId: "inst-a" });
  assert.equal(plan.action, "migrate");
  assert.equal(plan.config.config_schema_version, 2);
  assert.equal(plan.config.migrated_at, "2026-12-28T00:00:00+08:00");
  assert.equal(plan.config.self_instance_id, "inst-a");
  assert.equal(plan.config.chatTitle, "t");
  assert.equal(mod.planConfigMigration(plan.config).action, "noop");
  assert.equal(mod.planConfigMigration({ seats: { "a@Org/Team": {} } }).ok, false);
  assert.equal(mod.planConfigMigration({ config_schema_version: 3 }).ok, false);
});
