// 批 64 T1：Wake v2 跨端共享纯 ESM 核心（权威单源，零相对 import / 零平台依赖）。
// 覆盖 wake_v2_vectors.json 全 22 op，并导出错误归一化、ack404 三态、复合去重与配置迁移 planner。
// 注意：三端 lib/wake_core.mjs 必须经 LF 规范化后与本文件字节一致（SHA-256 门禁）。
const LEASE_RE = /^[0-9a-f]{32}$/;
const EVENT_ID_RE = /^[0-9a-f]{8}-\d+$/;
const TOKEN_RE = /^[0-9a-f]{64}$/;
const INSTANCE_RE = /^[a-z0-9][a-z0-9-]{1,62}$/;
const NS_SEG_RE = /^[a-z0-9][a-z0-9._-]{0,62}$/;
function validateInstanceId(value) { return typeof value === "string" && INSTANCE_RE.test(value); }
const SEAT_ID_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;
const MACHINE_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const SECRET_64_RE = /[0-9a-fA-F]{64}/;
const RESERVED_SEATS = new Set(["webui-gateway", "human-user", "humanuser", "all", "self"]);
const UTF16_SUFFIX = "\n…（正文截断）";
const ACK_NEVER = new Set([
  "credentials_not_ready", "window_unavailable", "chat_not_found",
  "conversation_switched", "platform_unsupported", "payload_too_large",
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
  let err = error;
  if (err && typeof err === "object" && !Array.isArray(err)) {
    try { err = normalizeWakeError(status, { ok: false, error: err }, {}).code || ""; }
    catch { err = ""; }
  }
  err = String(err || "");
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
  if (event === "message" || event === "group_message") {
    if (!data || typeof data !== "object" || Array.isArray(data)) return { ...out, code: "missing_data" };
    for (const k of ["ns", "seat", "msg_id"]) {
      if (typeof data[k] !== "string" || !data[k]) return { ...out, code: "missing_field" };
    }
    if (!LEASE_RE.test(data.msg_id)) return { ...out, code: "bad_msg_id" };
    return { ...out, valid: true, deliver: true, advance: candOk, code: candOk ? null : "invalid_event_id" };
  }
  if (event === "ready" || event === "lease_lost") {
    if (data != null && (typeof data !== "object" || Array.isArray(data))) return { ...out, code: "bad_json" };
    if (event === "lease_lost" && (!data || typeof data !== "object" || Array.isArray(data))) return { ...out, code: "missing_field" };
    return { ...out, valid: true, deliver: false, advance: candOk,
      code: candOk ? null : (candidate ? "invalid_event_id" : "missing_event_id") };
  }
  if (event === "read_sync") {
    if (!data || typeof data !== "object" || Array.isArray(data)
        || typeof data.ns !== "string" || !data.ns
        || typeof data.seat !== "string" || !data.seat
        || !Array.isArray(data.items)) {
      return { ...out, code: "invalid_read_sync" };
    }
    return { ...out, valid: true, deliver: false, advance: false, code: null, blocking: false,
      readSync: { ns: data.ns, seat: data.seat, items: data.items } };
  }
  if (event === "renamed") {
    const frameId = inp.frame_id == null ? "" : String(inp.frame_id);
    const hasSeatId = Object.prototype.hasOwnProperty.call(data || {}, "seat_id");
    const hasSeatName = Object.prototype.hasOwnProperty.call(data || {}, "seat_name");
    if (!data || typeof data !== "object" || Array.isArray(data)
        || frameId !== ""
        || typeof data.space_id !== "string" || !data.space_id.trim()
        || typeof data.space_name !== "string" || !data.space_name.trim()
        || Object.prototype.hasOwnProperty.call(data, "event_id")
        || Object.prototype.hasOwnProperty.call(data, "kind")
        || Object.prototype.hasOwnProperty.call(data, "id")
        || hasSeatId !== hasSeatName
        || (hasSeatId && (typeof data.seat_id !== "string" || !data.seat_id.trim()))
        || (hasSeatName && (typeof data.seat_name !== "string" || !data.seat_name.trim()))) {
      return { ...out, code: "invalid_renamed" };
    }
    const renamed = { space_id: data.space_id, space_name: data.space_name };
    if (hasSeatId) { renamed.seat_id = data.seat_id; renamed.seat_name = data.seat_name; }
    return { ...out, valid: true, deliver: false, advance: false, code: null, blocking: false,
      renamed };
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

function dedupKeyVector(inp) {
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
    const rawErr = body.error;
    const code = rawErr && typeof rawErr === "object" ? String(rawErr.code || "")
      : (typeof rawErr === "string" ? rawErr : "");
    const drop = code === "message_not_found";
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
    truncate_utf16: truncatedOut, dedup_key: dedupKeyVector, ack_policy: ackPolicy,
    credentials_ready: (x) => ({ ready: x.has_ls === true && x.has_csrf === true && x.exe_resolvable === true }),
    host_error: hostError, secret_leak: (x) => ({ leaks: secretLeaks(x.text, x.secrets) }),
    lease_lost: leaseLost, offline, wake_config: wakeConfig, seat_isolation: seatIsolation,
  };
  return table[op] ? table[op](inp) : { _unknown_op: op };
}



// ═════════════════════════════ 批64 新增：错误归一化 / ack 404 / 去重 / 迁移 planner
const _RETRYABLE_CODES = new Set([
  "lease_forbidden", "lease_offline", "unknown_lease", "lease_conflict",
  "rate_limited", "too_many_streams", "broker_unavailable", "wake_unavailable",
]);
const _NON_RETRYABLE = new Set([
  "bad_json", "bad_version", "bad_seats", "bad_lease_id", "bad_caps", "bad_machine",
  "bad_seat", "bad_msg_id", "bad_kind", "bad_delivery", "bad_since", "bad_limit",
  "bad_cursor", "unauthorized", "forbidden_origin", "reserved_seat", "hidden_namespace",
  "seat_archived", "seat_not_in_lease", "seat_not_active", "unknown_seat", "not_found",
  "message_not_found", "method_not_allowed", "payload_too_large",
]);

function _headerValue(headers, name) {
  if (!headers || typeof headers !== "object") return "";
  if (typeof headers.get === "function") {
    try { const v = headers.get(name); if (v != null) return String(v); } catch { /* ignore */ }
  }
  const want = String(name).toLowerCase();
  for (const [k, v] of Object.entries(headers)) {
    if (String(k).toLowerCase() === want && v != null) return String(v);
  }
  return "";
}

function _parseRetryAfter(raw) {
  const text = String(raw || "").trim();
  if (!text) return 0;
  if (/^\d+(?:\.\d+)?$/.test(text)) return Math.max(0, Math.round(Number(text) * 1000));
  const when = Date.parse(text);
  if (!Number.isNaN(when)) return Math.max(0, when - Date.now());
  return 0;
}

function _retryableFor(status, code, explicit) {
  if (typeof explicit === "boolean") return explicit;
  if (_RETRYABLE_CODES.has(code)) return true;
  if (_NON_RETRYABLE.has(code)) return false;
  if (status === 429 || status === 503 || status >= 500) return true;
  return false;
}

/**
 * 平铺/嵌套/非 JSON 统一错误归一化；绝不因 502 HTML/空体抛 TypeError。
 * 返回 {status, code, message, retryable, hint, retryAfterMs, details}。
 */
export function normalizeWakeError(status, rawBody, headers = {}, options = {}) {
  const st = Number(status) || 0;
  let body = null;
  if (rawBody && typeof rawBody === "object" && !Array.isArray(rawBody)) {
    body = rawBody;
  } else if (typeof rawBody === "string" && rawBody.trim()) {
    try { const p = JSON.parse(rawBody); if (p && typeof p === "object" && !Array.isArray(p)) body = p; } catch { /* non-json */ }
  }
  let code = null, message = "", retryable = undefined, hint = "", details = {};
  if (body && body.error && typeof body.error === "object" && !Array.isArray(body.error)) {
    const e = body.error;
    code = typeof e.code === "string" && e.code ? e.code : null;
    message = typeof e.message === "string" ? e.message : "";
    retryable = typeof e.retryable === "boolean" ? e.retryable : undefined;
    hint = typeof e.hint === "string" ? e.hint : "";
    if (e.details && typeof e.details === "object" && !Array.isArray(e.details)) details = { ...e.details };
  } else if (body && typeof body.error === "string" && body.error) {
    code = body.error;
    message = typeof body.message === "string" ? body.message : body.error;
    hint = typeof body.hint === "string" ? body.hint : "";
    if (body.seat && !details.seat) details.seat = body.seat;
  } else if (body && typeof body.code === "string" && body.code) {
    code = body.code;
    message = typeof body.message === "string" ? body.message : "";
  }
  if (body && typeof body.seat === "string" && body.seat && !details.seat) details.seat = body.seat;
  if (body && typeof body.retry_after_ms === "number" && Number.isFinite(body.retry_after_ms)) {
    details.retry_after_ms = Math.max(0, Math.trunc(body.retry_after_ms));
  }
  const hdrMs = _parseRetryAfter(_headerValue(headers, "Retry-After"));
  const detMs = Number.isFinite(Number(details.retry_after_ms))
    ? Math.max(0, Math.trunc(Number(details.retry_after_ms))) : 0;
  const retryAfterMs = Math.min(60000, Math.max(hdrMs, detMs));
  if (!message) message = code ? code : (st ? `HTTP ${st}` : "network error");
  return {
    status: st, code, message, retryable: _retryableFor(st, code, retryable),
    hint, retryAfterMs, details,
  };
}

/** ack 404 三态（真实客户端用）：message_not_found 保 lease；unknown_lease 清；裸 404 警告不盲清。 */
export function ack404Decision(input) {
  const norm = input && typeof input === "object" && "status" in input && "code" in input
    ? input : normalizeWakeError(input?.status, input?.body ?? input, input?.headers || {});
  if (Number(norm.status) !== 404) return null;
  const code = norm.code || "";
  if (code === "message_not_found") {
    return { action: "ack_404_drop_pending", clear_lease: false, drop_pending: true, warn: false };
  }
  if (code === "unknown_lease" || code === "lease_offline") {
    return { action: "ack_404_clear_lease", clear_lease: true, drop_pending: false, warn: false };
  }
  return { action: "ack_404_warn_keep_lease", clear_lease: false, drop_pending: false, warn: true };
}

/** 复合去重键：缺 origin 时由宿主补本地 instance_id；仍为空则拒绝，绝不退化为裸 msg_id。 */
export function dedupKey(originOrInput, msgId, localInstance = "") {
  if (originOrInput && typeof originOrInput === "object" && !Array.isArray(originOrInput)) {
    const ev = originOrInput;
    const origin = String(ev.origin_instance ?? ev.originInstance ?? "");
    const mid = String(ev.msg_id ?? ev.msgId ?? "");
    const argLocal = typeof msgId === "string" ? msgId
      : (msgId && typeof msgId === "object"
        ? String(msgId.localInstanceId ?? msgId.local_instance_id ?? "") : "");
    const local = String(localInstance || argLocal
      || ev.local_instance_id || ev.localInstanceId || "");
    const oi = origin || local;
    if (!oi || !mid) return { valid: false, key: "" };
    return { valid: true, key: `${oi}:${mid}` };
  }
  const oi = String(originOrInput || localInstance || "");
  const mid = String(msgId || "");
  if (!oi || !mid) return { valid: false, key: "" };
  return { valid: true, key: `${oi}:${mid}` };
}

/** 429/退避等待：可被 AbortSignal 中断（返回 Promise，abort 时 reject）。 */
export function sleep(ms, signal) {
  const wait = Math.max(0, Number(ms) || 0);
  if (signal && signal.aborted) return Promise.reject(Object.assign(new Error("aborted"), { name: "AbortError" }));
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => { if (signal) signal.removeEventListener("abort", onAbort); resolve(); }, wait);
    function onAbort() { clearTimeout(timer); reject(Object.assign(new Error("aborted"), { name: "AbortError" })); }
    if (signal) signal.addEventListener("abort", onAbort, { once: true });
  });
}

function validateNs(ns) {
  if (typeof ns !== "string" || !ns || ns.length > 128) return false;
  if (typeof Buffer !== "undefined" && Buffer.byteLength(ns, "utf8") > 128) return false;
  if (ns.includes("@") || ns.includes(":") || ns.includes("%") || ns.includes("$")
      || ns.includes("+") || ns.includes("#") || /[A-Z]/.test(ns) || /\s/.test(ns)) return false;
  const segs = ns.split("/");
  if (!segs.length || segs.length > 8) return false;
  if (segs.some((s) => !NS_SEG_RE.test(s) || s === "." || s === "..")) return false;
  if (/^[0-9]+$/.test(segs[0])) return false;
  return true;
}
function validateSeatKey(key) {
  if (typeof key !== "string") return { ok: false, ns: "" };
  const at = key.indexOf("@");
  if (at <= 0 || at === key.length - 1) return { ok: false, ns: "" };
  const seat = key.slice(0, at), ns = key.slice(at + 1);
  if (!/^[a-z0-9][a-z0-9._-]{0,63}$/.test(seat) || !validateNs(ns)) return { ok: false, ns };
  return { ok: true, ns };
}

/**
 * 纯函数配置迁移 planner（文件 I/O 由宿主做）：
 * v1/缺版本 -> migrate；v2 -> noop；其他/损坏/非法 ns -> fail-closed。
 * 保留全部原字段（含 seats 线格式 seat@ns 与平台专属字段），仅追加 v2 元数据。
 */
export function planConfigMigration(raw, options = {}) {
  const now = typeof options.now === "string" ? options.now : new Date().toISOString();
  const selfInstance = typeof options.selfInstanceId === "string" ? options.selfInstanceId : "";
  if (selfInstance && !validateInstanceId(selfInstance)) {
    return { ok: false, action: "fail", code: "config_invalid",
      hint: "self_instance_id 非法（须匹配 INSTANCE_ID_RE）", config: null };
  }
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    return { ok: false, action: "fail", code: "config_invalid", hint: "配置不是 JSON 对象", config: null };
  }
  const schema = raw.config_schema_version;
  if (schema !== undefined && schema !== 1 && schema !== 2) {
    return { ok: false, action: "fail", code: "config_invalid",
      hint: "不支持的 config_schema_version（仅接受 1/2）；请恢复 .v1.bak 或修复配置", config: null };
  }
  const seats = raw.seats && typeof raw.seats === "object" && !Array.isArray(raw.seats) ? raw.seats : {};
  for (const key of Object.keys(seats)) {
    const check = validateSeatKey(key);
    if (!check.ok) {
      return { ok: false, action: "fail", code: "config_invalid",
        invalidNs: check.ns || key,
        hint: `namespace 非法：${JSON.stringify(check.ns || key)}；请按 NS_SEG_RE 重命名（小写字母/数字开头、仅 a-z0-9._-、≤8 段/128B、首段禁纯数字）`,
        config: null };
    }
  }
  if (typeof raw.seat === "string" && raw.seat) {
    const check = validateSeatKey(raw.seat);
    if (!check.ok) {
      return { ok: false, action: "fail", code: "config_invalid",
        invalidNs: check.ns || raw.seat,
        hint: `seat/namespace 非法：${JSON.stringify(check.ns || raw.seat)}；请按 NS_SEG_RE 重命名`, config: null };
    }
  }
  const next = JSON.parse(JSON.stringify(raw));
  if (schema === 2) return { ok: true, action: "noop", config: next, backup: false };
  next.config_schema_version = 2;
  next.migrated_at = now;
  if (selfInstance) next.self_instance_id = selfInstance;
  return { ok: true, action: "migrate", config: next, backup: true, backupSuffix: ".v1.bak" };
}

export { validateNs, validateSeatKey, validateInstanceId, leaseResponse, leasePersist, leaseRenew, probePolicy,
  probeRequest, probeResult, classifyHttpError, sseFrame, clockJump, streamStale, sseIdle,
  oversize, truncatedOut, dedupKeyVector, ackPolicy, hostError, secretLeaks, leaseLost,
  offline, wakeConfig, seatIsolation, dispatch };
