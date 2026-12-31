// mqtt-agent Antigravity 插件 —— 云端 SSE 客户端（批47 T1 / 契约 A）：
// 独立 antigravity-wake-cloud.json + 独立 lease_id；lease → stream → backlog
// 补收 → 逐席 IdleGate → agentapi 投递/ack；自动切绑异步串行队列；
// 忙闲表（D-2=A+，180s 衰减）；凭据内存态（D-1=A）。纯 Node stdlib。
import * as defaultAgentapi from "./agentapi.mjs";
import {
  CLOUD_DEFAULTS, ConfigError, LEASE_RE, clearLeaseRecord, cloneConfig,
  defaultLeaseFile, loadCloudConfig, loadLeaseRecord, openSse, pidAlive, redactAll,
  requestJson, resolveStateDir, validCachedName, validConversationId, writeLeaseRecordAtomic,
} from "./config.mjs";
import { SeatGate } from "./idle_gate.mjs";
import { applyRenamedToConfig, applySeatNameUpdates, parseLeaseSeatItems, resolveLeaseSeat, updateNamesFromFrame } from "./seat_names.mjs";
import { scheduleConflictProbe, probeConflicts } from "./conflict_probe.mjs";
import { scheduleBacklogRetry, syncBacklog } from "./backlog.mjs";
import { ackBatch, ackDuplicates, createDeliveredLedger, splitDelivered } from "./ack_delivery.mjs";
import { parseSseEvent } from "./sse_event.mjs";
import { buildStatus } from "./cloud_status.mjs";
import { WakeDiag, defaultMonoNow, makeClockChecker,
  scrubDeliverError, streamStaleLimit } from "./wake_health.mjs";
import {
  clearPersistedLease, dropReusableLease, loadPersistedLeaseId, persistLease,
} from "./lease_store.mjs";
import { bindManual as doBindManual, runAutoBind as doRunAutoBind,
  autoBindJob, enqueueAutoJob } from "./auto_bind.mjs";
import { lease404, trackLease, waitInflightAndOffline } from "./lease_guard.mjs";
import { renewLeaseImpl, onLeaseLostImpl } from "./lease_runner.mjs";
import { configureCloud, writeCloudConfig, unbindCloud } from "./cloud_ops.mjs";
import { seatKeys } from "./seats.mjs";
import { ack404Decision, dedupKey, normalizeWakeError, sleep } from "./wake_core.mjs";
export class CloudClient {
  constructor({
    cloudConfigFile, leaseFile, dataDir, options = {}, env = process.env,
    now = Date.now, monoNow = defaultMonoNow, log = () => {},
    agentapi = defaultAgentapi, diag = null,
  }) {
    this.configFile = cloudConfigFile; this.dataDir = dataDir || resolveStateDir();
    this.leaseFile = defaultLeaseFile(this.configFile, leaseFile);
    this.reusableLeaseId = null; this.leasePersistFp = null;
    this.configEpoch = 0; this.conflictTimer = null;
    this.options = { ...CLOUD_DEFAULTS, ...options }; this.env = env; this.now = now;
    this.monoNow = typeof monoNow === "function" ? monoNow : defaultMonoNow;
    this.rawLog = typeof log === "function" ? log : () => {};
    this.log = this.rawLog; this.agentapi = agentapi;
    this.config = null; this.state = "disabled"; this.lastError = null; this.lease = null;
    this.gates = new Map(); this.gateMeta = new Map(); this.seatsState = new Map();
    this.staleReasons = new Map(); this.knownTokens = new Set();
    this.disposed = false; this.stopped = false; this.reconnectAttempt = 0;
    this.reconnectTimer = null; this.heartbeatTimer = null; this.streamAbort = null;
    this.streamEpoch = null; this.reconnectAt = 0; this.needBacklog = false;
    this.leaseLost = false; this.autoQueues = new Map(); this.activity = new Map();
    this.inflightLeases = new Set(); this.offlineSent = new Map(); this.closing = false;
    this.networkEpoch = 0; this._backlogFlightSeq = 0; this._backlogFlightId = 0;
    this.skipLogAt = new Map();
    this.credentials = { lsAddress: "", csrfToken: "", agentapiExe: "", source: "none" };
    this.initCredentialsFromEnv();
    this.diag = diag || new WakeDiag({ cap: 64, redact: (text) => this.redact(String(text)) });
    this.log = (line) => {
      try { this.diag.pushLogLine(line); } catch { /* ignore */ }
      try { this.rawLog(line); } catch { /* ignore */ }
    };
    this.clockCheck = makeClockChecker({ now: this.now, monoNow: this.monoNow,
      thresholdMs: this.options.clockJumpThresholdMs });
    this.streamOpenedAt = null;
    this.streamConnectedAt = null;
    this.lastStreamDataAt = null;
    this.streamReconnects = 0;
    this.lastSyncAt = null;
    this.backlogInFlight = false;
    this.backlogPendingAgain = false;
    this.backlogRetryTimer = null;
    this.backlogRetries = 0;
    this.deliveredLedger = createDeliveredLedger();
  }
  initCredentialsFromEnv() {
    const ls = String(this.env.ANTIGRAVITY_LS_ADDRESS || "").trim();
    const csrf = String(this.env.ANTIGRAVITY_CSRF_TOKEN || "").trim();
    const exe = String(this.env.ANTIGRAVITY_AGENTAPI_EXE || "").trim();
    if (ls && csrf) {
      this.credentials = { lsAddress: ls, csrfToken: csrf, agentapiExe: exe, source: "env" };
    }
  }
  agentapiEnv() {
    return this.agentapi.buildSpawnEnv(this.credentials, this.env);
  }
  credentialsReady() {
    const c = this.credentials;
    if (!c.lsAddress || !c.csrfToken) return false;
    try {
      this.agentapi.resolveBaseArgv(this.agentapiEnv());
      return true;
    } catch {
      return false;
    }
  }
  credentialsSource() {
    return this.credentialsReady() ? (this.credentials.source || "none") : "none";
  }
  setCredentials(body) {
    if (!body || typeof body !== "object" || Array.isArray(body)) {
      throw new ConfigError("invalid-input", "credentials body must be an object");
    }
    const ls = typeof body.lsAddress === "string" ? body.lsAddress.trim() : "";
    const csrf = typeof body.csrfToken === "string" ? body.csrfToken.trim() : "";
    const exe = typeof body.agentapiExe === "string" ? body.agentapiExe.trim() : "";
    for (const [name, val] of [["lsAddress", ls], ["csrfToken", csrf], ["agentapiExe", exe]]) {
      if (val && (/[\u0000-\u001f\u007f]/.test(val) || val.length > 1024)) {
        throw new ConfigError("invalid-input", `${name} invalid`);
      }
    }
    if (!ls || !csrf) throw new ConfigError("invalid-input", "lsAddress and csrfToken are required");
    const source = body.source === "sync" ? "sync" : "hook";
    const keepExe = exe || this.credentials.agentapiExe
      || String(this.env.ANTIGRAVITY_AGENTAPI_EXE || "").trim();
    const cur = this.credentials;
    if (cur.lsAddress === ls && cur.csrfToken === csrf && cur.agentapiExe === keepExe
        && this.credentialsReady()) {
      return { ok: true, credentialsReady: true,
        credentialsSource: this.credentialsSource(), unchanged: true };
    }
    this.credentials = { lsAddress: ls, csrfToken: csrf, agentapiExe: keepExe, source };
    this.kickGates();
    return { ok: true, credentialsReady: this.credentialsReady(),
      credentialsSource: this.credentialsSource() };
  }
  setActivity(body) {
    if (!body || typeof body !== "object" || Array.isArray(body)) {
      throw new ConfigError("invalid-input", "activity body must be an object");
    }
    const conv = body.conversationId;
    if (!validConversationId(conv)) throw new ConfigError("invalid-input", "conversationId is required");
    if (body.state !== "running" && body.state !== "idle") {
      throw new ConfigError("invalid-input", "state must be running|idle");
    }
    this.activity.set(conv, { state: body.state, at: this.now() });
    if (this.activity.size > 4096) this.activity.delete(this.activity.keys().next().value);
    if (body.state === "idle") this.kickGates();
    return { ok: true };
  }
  isRunningActivity(conv) {
    const entry = this.activity.get(conv);
    return Boolean(entry) && this.now() - entry.at <= this.options.activityTtlMs
      && entry.state === "running";
  }
  kickGates() {
    for (const gate of this.gates.values()) if (gate.status().pendingCount > 0) gate.kick();
  }
  redactTokens() {
    return [this.config && this.config.token, this.credentials.csrfToken,
      this.credentials.lsAddress, ...this.knownTokens].filter(Boolean);
  }
  redact(text) { return redactAll(typeof text === "string" ? text : String(text ?? ""), this.redactTokens()); }
  logLine(message) { try { this.log(this.redact(String(message))); } catch { /* ignore */ } }
  diagEvent(type, fields = {}) {
    try { this.diag.push({ type, ...fields }); } catch { /* ignore */ }
  }
  noteAutoSkip(seatKey, reason) {
    const key = `${seatKey}:${reason}`;
    const last = this.skipLogAt.get(key) || 0;
    if (this.now() - last < 60000) return;
    this.skipLogAt.set(key, this.now());
    this.logLine(`auto_bind_skip seat=${seatKey} reason=${reason}`);
  }
  setError(message) { this.lastError = message ? this.redact(String(message)).slice(0, 300) : null; }
  headers(extra = {}) { return { Authorization: `Bearer ${this.config?.token || ""}`, ...extra }; }
  endpoint(pathname) { return `${this.config.url}${pathname}`; }
  localInstanceId() {
    const cfg = this.config || {};
    const envId = (this.env && this.env.MQTT_AGENT_INSTANCE_ID)
      || (typeof process !== "undefined" && process.env
        ? process.env.MQTT_AGENT_INSTANCE_ID : "");
    return String(cfg.self_instance_id || envId || "local");
  }
  dedupKeyFor(event) {
    if (!event || typeof event !== "object") return "";
    if (typeof event._dedup_key === "string" && event._dedup_key) return event._dedup_key;
    const key = dedupKey(event.origin_instance, event.msg_id || event.id,
      this.localInstanceId());
    return key.valid ? key.key : "";
  }
  persistConfig() {
    if (!this.config || !this.configFile) return;
    try { this.writeConfig(this.config); }
    catch { this.logLine("config_persist_failed"); }
  }
  applySeatNamesFromItems(items) {
    const changed = applySeatNameUpdates(this.config, items);
    if (changed) this.persistConfig();
    return changed;
  }
  onRenamedEvent(ev) {
    const changed = applyRenamedToConfig(this.config, ev);
    if (changed) this.persistConfig();
    return changed;
  }
  markSeatState(key, state) { if (state === null) this.seatsState.delete(key); else this.seatsState.set(key, state); }
  eligibleSeats(config = this.config) {
    return seatKeys(config).filter((key) =>
      !["conflict", "stale"].includes(this.seatsState.get(key)) && !this.staleReasons.has(key));
  }
  currentLeaseId() { return this.lease?.leaseId || this.reusableLeaseId || null; }
  hasConflictSeats() {
    return Boolean(this.config?.seats) && Object.keys(this.config.seats).some((key) =>
      !this.staleReasons.has(key) && this.seatsState.get(key) === "conflict");
  }
  markStale(key, reason) {
    this.staleReasons.set(key, reason || "session_not_found");
    this.seatsState.set(key, "stale");
    const gate = this.gates.get(key);
    if (gate) { gate.dispose(); this.gates.delete(key); this.gateMeta.delete(key); }
    this.logLine(`seat_stale seat=${key} reason=${this.staleReasons.get(key)}`);
  }
  clearStale(key) {
    if (this.staleReasons.has(key)) this.staleReasons.delete(key);
    if (this.seatsState.get(key) === "stale") this.seatsState.set(key, "pending");
  }
  staleReason(key) { return this.staleReasons.get(key) || null; }
  start() {
    this.disposed = false;
    this.stopped = false;
    const loaded = loadCloudConfig(this.configFile);
    if (!loaded.config) {
      this.config = null;
      this.state = "disabled";
      this.setError(loaded.error || null);
      this.teardownNetwork();
      return;
    }
    this.useConfig(loaded.config);
    this.setError(null);
    if (seatKeys(this.config).length > 0) this.restart();
    else this.state = "connecting";
  }
  useConfig(config) {
    if (config?.token) this.knownTokens.add(config.token);
    const prev = this.config;
    const endpointChanged = Boolean(prev
      && (prev.url !== config.url || prev.token !== config.token));
    if (endpointChanged) {
      this.staleReasons.clear();
      this.reusableLeaseId = null;
      clearPersistedLease(this);
      this.leasePersistFp = null;
    }
    this.config = cloneConfig(config);
    this.configEpoch += 1;
    if (!prev || endpointChanged) {
      this.reusableLeaseId = this.reusableLeaseId || loadPersistedLeaseId(this);
    }
    const keys = new Set(seatKeys(this.config));
    for (const key of [...this.gates.keys()]) {
      if (keys.has(key)) continue;
      this.gates.get(key).dispose();
      this.gates.delete(key);
      this.gateMeta.delete(key);
      this.seatsState.delete(key);
      this.staleReasons.delete(key);
    }
    for (const key of [...this.staleReasons.keys()]) {
      if (!keys.has(key)) this.staleReasons.delete(key);
    }
    for (const key of keys) {
      const entry = this.config.seats[key];
      const prevEntry = prev?.seats?.[key];
      if (!prevEntry || JSON.stringify(prevEntry) !== JSON.stringify(entry)) {
        this.staleReasons.delete(key);
        if (this.seatsState.get(key) === "stale") this.seatsState.delete(key);
      }
      if (this.staleReasons.has(key)) {
        if (this.gates.has(key)) {
          this.gates.get(key).dispose();
          this.gates.delete(key);
          this.gateMeta.delete(key);
        }
        this.seatsState.set(key, "stale");
        continue;
      }
      const meta = JSON.stringify(entry) + "|" + this.localInstanceId();
      if (this.gateMeta.get(key) === meta && this.gates.has(key)) continue;
      if (this.gates.has(key)) this.gates.get(key).dispose();
      this.gates.set(key, new SeatGate({
        seat: key,
        probe: () => this.probeConversation(entry.conversationId),
        dispatch: (batch) => this.deliver(key, batch),
        waitIdle: entry.waitIdle,
        waitIdleTimeoutS: entry.waitIdleTimeoutS,
        timings: this.options,
        now: this.now,
        monoNow: this.monoNow,
        localInstanceId: this.localInstanceId(),
        log: (m) => this.logLine(m),
      }));
      this.gateMeta.set(key, meta);
      if (!this.seatsState.has(key)) this.seatsState.set(key, "pending");
    }
    if (this.hasConflictSeats()) scheduleConflictProbe(this);
  }
  probeConversation(conversationId) {
    if (this.isRunningActivity(conversationId)) {
      return Promise.resolve({ state: "busy", reason: "activity_running" });
    }
    return Promise.resolve({ state: "idle", reason: "activity_idle" });
  }
  teardownNetwork() {
    this.clearReconnectTimer();
    if (this.heartbeatTimer) { clearTimeout(this.heartbeatTimer); this.heartbeatTimer = null; }
    if (this.backlogRetryTimer) { clearTimeout(this.backlogRetryTimer); this.backlogRetryTimer = null; }
    this.abortStream();
    this.lease = null;
    this.reconnectAt = 0;
    this.streamEpoch = null;
    this.streamOpenedAt = null; this.streamConnectedAt = null; this.lastStreamDataAt = null;
    this.needBacklog = false;
    this.leaseLost = false;
    this.backlogInFlight = false;
    this.backlogPendingAgain = false; this.networkEpoch += 1; this._backlogFlightId = 0;
  }
  restart() {
    this.teardownNetwork();
    this.reconnectAttempt = 0;
    this.seatsState = new Map(seatKeys(this.config).map((k) =>
      [k, this.staleReasons.has(k) ? "stale" : "pending"]));
    this.state = "connecting";
    void this.connect();
  }
  async connect() {
    if (this.disposed || this.stopped || this.closing || !this.config) return;
    if (seatKeys(this.config).length === 0) { this.state = "connecting"; return; }
    const seats = this.eligibleSeats();
    if (seats.length === 0) {
      this.state = "connecting";
      if (this.hasConflictSeats()) scheduleConflictProbe(this);
      return;
    }
    this.clearReconnectTimer();
    this.state = "connecting";
    const res = await this.leaseRequest({ seats });
    if (this.disposed || this.closing) return;
    if (!this.applyLease(res, "lease", seats)) { this.handleLeaseFailure(res); return; }
    this.openStream();
  }
  async leaseRequest({ seats, force = false, leaseId, timeoutMs } = {}) {
    if (!this.config) return { status: 0, error: "not-configured" };
    if (this.closing) return { status: 0, error: "closing" };
    const list = seats || this.eligibleSeats();
    const body = { v: 1, seats: list, caps: ["ack", "group"] };
    if (leaseId !== undefined) body.lease_id = leaseId;
    else if (this.lease?.leaseId) body.lease_id = this.lease.leaseId;
    else if (this.reusableLeaseId) body.lease_id = this.reusableLeaseId;
    if (force) body.force = true;
    if (this.config.machine) body.machine = this.config.machine;
    return trackLease(this, requestJson(this.endpoint("/mcp/wake/lease"), {
      method: "POST", headers: this.headers(), body,
      timeoutMs: timeoutMs ?? this.options.requestTimeoutMs,
    }));
  }
  applyLease(res, source, requestedSeats) {
    if (!res || res.status !== 200 || !res.json || res.json.ok !== true) return false;
    const j = res.json;
    if (typeof j.lease_id !== "string" || !LEASE_RE.test(j.lease_id)) return false;
    const heartbeatS = typeof j.heartbeat_s === "number" && j.heartbeat_s > 0
      ? j.heartbeat_s : this.options.heartbeatFallbackMs / 1000;
    const ttlS = typeof j.ttl_s === "number" && j.ttl_s > 0 ? j.ttl_s : 120;
    const prevLease = this.lease;
    const prevLeaseId = prevLease?.leaseId || null;
    if (prevLease && this.now() - prevLease.lastRenewAt > prevLease.ttlMs) this.needBacklog = true;
    const prevLastEventId = this.lease?.lastEventId || null;
    const seatInfo = parseLeaseSeatItems(j.seats);
    const listed = seatInfo.length ? seatInfo.map((s) => s.key) : seatKeys(this.config);
    this.lease = {
      leaseId: j.lease_id,
      holder: typeof j.holder === "string" ? j.holder : null,
      epoch: typeof j.epoch === "string" ? j.epoch : (this.lease?.epoch || null),
      machine: typeof j.machine === "string" ? j.machine : this.config.machine,
      lastEventId: prevLastEventId,
      ttlMs: ttlS * 1000, heartbeatMs: Math.max(50, heartbeatS * 1000),
      lastRenewAt: this.now(),
      seats: new Set(listed), seatInfo,
      requestedSeats: Array.isArray(requestedSeats) ? requestedSeats : null,
    };
    if (typeof j.last_event_id === "string" && j.last_event_id && !this.lease.lastEventId) {
      this.lease.lastEventId = j.last_event_id;
    }
    if (this.leaseLost || (prevLeaseId && prevLeaseId !== j.lease_id)
        || (source === "lease" && !prevLeaseId)) this.needBacklog = true;
    this.leaseLost = false;
    this.applySeatNamesFromItems(seatInfo);
    for (const key of Object.keys(this.config.seats)) {
      if (listed.includes(key) && !this.staleReasons.has(key)) {
        this.seatsState.set(key, "active");
      }
    }
    persistLease(this, j.lease_id);
    if (source === "bind" || source === "auto") this.reconnectAttempt = 0;
    this.setError(null);
    this.scheduleHeartbeat();
    return true;
  }
  handleLeaseFailure(res) {
    const status = res && res.status ? res.status : 0;
    const norm = normalizeWakeError(status, (res && (res.json ?? res.text)) || "", (res && res.headers) || {});
    const code = norm.code || "";
    if (status === 401) {
      this.state = "auth_error"; this.setError("unauthorized");
      this.scheduleReconnect(this.options.reconnectMaxMs); return;
    }
    if (status === 403 && code === "lease_forbidden") {
      const bad = this.lease?.leaseId || this.reusableLeaseId || undefined;
      this.lease = null; dropReusableLease(this, bad);
      this.state = "reconnecting"; this.setError("lease_forbidden");
      this.scheduleReconnect(); return;
    }
    if (status === 409) {
      const seat = norm.details?.seat || (res.json && typeof res.json.seat === "string" ? res.json.seat : null);
      if (seat && this.config?.seats[seat]) this.seatsState.set(seat, "conflict");
      this.setError("lease_conflict"); scheduleConflictProbe(this);
      this.scheduleReconnect(); return;
    }
    if (status === 404) { lease404(this, res); return; }
    this.state = "reconnecting";
    this.setError(code && code !== "http_error" ? code : (status === 503 ? "broker_unavailable" : (res?.error || `lease_http_${status || 0}`)));
    this.scheduleReconnect(status === 429 && norm.retryAfterMs ? norm.retryAfterMs : undefined);
  }
  clearReconnectTimer() {
    const timer = this.reconnectTimer;
    this.reconnectTimer = null;
    if (!timer) return;
    if (typeof timer.abort === "function") timer.abort();
    else clearTimeout(timer);
  }
  scheduleReconnect(delayOverride) {
    if (this.disposed || this.stopped || !this.config) return;
    if (seatKeys(this.config).length === 0) return;
    const base = this.options.reconnectBaseMs;
    const cap = this.options.reconnectMaxMs;
    const attempt = Math.min(this.reconnectAttempt, 8);
    this.reconnectAttempt += 1;
    const backoff = Math.min(cap, base * (2 ** attempt));
    const jitter = backoff * this.options.reconnectJitter * Math.random();
    const delay = delayOverride !== undefined ? delayOverride : Math.min(cap, backoff + jitter);
    this.clearReconnectTimer();
    this.reconnectAt = this.now() + delay;
    const ctl = new AbortController();
    const handle = { unref() {}, abort: () => ctl.abort() };
    this.reconnectTimer = handle;
    sleep(delay, ctl.signal).then(() => {
      if (this.reconnectTimer !== handle) return;
      this.reconnectTimer = null; this.reconnectAt = 0;
      if (this.disposed || this.stopped || !this.config) return;
      void this.connect();
    }).catch(() => {});
  }
  openStream() {
    if (this.disposed || this.stopped || !this.config || !this.lease) return;
    if (this.streamOpenedAt !== null || this.streamConnectedAt !== null) this.streamReconnects += 1;
    this.abortStream();
    const abort = new AbortController();
    this.streamAbort = abort;
    const headers = this.headers();
    if (this.lease.lastEventId) headers["Last-Event-ID"] = this.lease.lastEventId;
    const url = this.endpoint(`/mcp/wake/stream?lease_id=${encodeURIComponent(this.lease.leaseId)}`);
    this.streamEpoch = this.lease.epoch || null;
    const openedMono = this.monoNow();
    this.streamOpenedAt = openedMono;
    this.lastStreamDataAt = openedMono;
    this.streamConnectedAt = null;
    const p = openSse(url, {
      headers, signal: abort.signal, idleTimeoutMs: this.options.sseIdleTimeoutMs,
      connectTimeoutMs: this.options.connectTimeoutMs,
      onActivity: () => { this.lastStreamDataAt = this.monoNow(); },
      onOpen: () => {
        if (this.streamAbort !== abort || this.disposed) return;
        this.state = "connected"; this.reconnectAttempt = 0;
        this.streamConnectedAt = new Date(this.now()).toISOString();
        this.lastStreamDataAt = this.monoNow();
      },
      onEvent: (ev) => {
        if (this.streamAbort !== abort || this.disposed) return;
        this.onSseEvent(ev);
      },
    });
    void p.then((result) => {
      if (this.streamAbort !== abort) return;
      this.streamAbort = null;
      if (this.disposed || this.stopped) return;
      this.onStreamEnd(result);
    }).catch((err) => {
      if (this.streamAbort !== abort) return;
      this.streamAbort = null;
      if (this.disposed || this.stopped) return;
      this.onStreamEnd({ status: 0, error: err && err.message ? err.message : "stream-error" });
    });
  }
  onStreamEnd(result) {
    const status = result?.status || 0;
    if (result?.endedBy === "abort" || result?.endedBy === "replaced") return;
    this.needBacklog = true;
    this.streamConnectedAt = null;
    const norm = normalizeWakeError(status, result?.text || result?.body || "", result?.headers || {});
    const code = norm.code || "";
    this.diagEvent("stream_end", { code: result?.endedBy || `http_${status}` });
    if (status === 401) {
      this.state = "auth_error"; this.setError("unauthorized");
      this.scheduleReconnect(this.options.reconnectMaxMs); return;
    }
    if (status === 404) {
      this.lease = null; this.leaseLost = true; this.state = "reconnecting";
      this.setError(code || "unknown_lease"); this.scheduleReconnect(); return;
    }
    if (status === 429) {
      this.state = "reconnecting"; this.setError(code || "too_many_streams");
      this.scheduleReconnect(norm.retryAfterMs || undefined); return;
    }
    this.state = this.state === "auth_error" ? "auth_error" : "reconnecting";
    this.setError(code && code !== "http_error" ? code : (result?.error || `stream_http_${status}`));
    this.scheduleReconnect();
  }
  abortStream() {
    if (!this.streamAbort) return;
    const abort = this.streamAbort;
    this.streamAbort = null;
    try { abort.abort(); } catch { /* ignore */ }
  }
  onSseEvent(block) {
    const parsed = parseSseEvent(block); if (!parsed) return;
    const { event, data, candidate } = parsed;
    if (event === "ready") {
      if (data && typeof data === "object") {
        if (typeof data.epoch === "string") { if (this.lease) this.lease.epoch = data.epoch; this.streamEpoch = data.epoch; }
        if (Array.isArray(data.seats)) {
          const items = parseLeaseSeatItems(data.seats);
          this.applySeatNamesFromItems(items);
          if (this.lease && items.length) this.lease.seatInfo = items;
        }
        if (data.resync_required === true || this.needBacklog) void this.syncBacklog();
      }
      if (candidate && this.lease) this.lease.lastEventId = candidate;
      return;
    }
    if (event === "lease_lost") {
      this.onLeaseLost(data || {});
      if (candidate && this.lease) this.lease.lastEventId = candidate;
      return;
    }
    if (event === "renamed") {
      const frameId = block && block.id != null ? String(block.id) : "";
      if (frameId === "") this.onRenamedEvent(data);
      return;
    }
    if ((event === "message" || event === "group_message") && data && typeof data === "object") {
      if (updateNamesFromFrame(this.config, data)) this.persistConfig();
      this.onWakeEvent(data, event);
    }
    if (event === "read_sync") { this.onReadSyncEvent(data); return; }
    if (candidate && this.lease) this.lease.lastEventId = candidate;
  }
  onReadSyncEvent(ev) {
    if (!ev || typeof ev !== "object" || Array.isArray(ev)) return;
    if (typeof ev.ns !== "string" || !ev.ns || typeof ev.seat !== "string" || !ev.seat) return;
    if (!Array.isArray(ev.items)) return;
    const gate = this.gates.get(`${ev.seat}@${ev.ns}`);
    if (!gate || typeof gate.markReadKeys !== "function") return;
    const local = this.localInstanceId();
    const keys = [];
    for (const item of ev.items) {
      if (!item || typeof item !== "object") continue;
      if (typeof item.msg_id !== "string" || !item.msg_id) continue;
      const dk = dedupKey(item.origin_instance, item.msg_id, local);
      if (dk.valid && dk.key) keys.push(dk.key);
    }
    if (keys.length) gate.markReadKeys(keys);
  }
  onLeaseLost(data) { return onLeaseLostImpl(this, data); }
  onWakeEvent(ev, eventName) {
    const kind = typeof ev.kind === "string" && ev.kind ? ev.kind : eventName;
    if (typeof ev.ns !== "string" || typeof ev.seat !== "string") return;
    if (!ev.ns || !ev.seat) return;
    const seatKey = `${ev.seat}@${ev.ns}`;
    if (!this.config?.seats?.[seatKey]) return;
    const state = this.seatsState.get(seatKey);
    if (state === "conflict" || state === "stale") return;
    if (typeof ev.msg_id !== "string" || !ev.msg_id) return;
    const dedup = this.dedupKeyFor(ev);
    if (!dedup) return;
    const gate = this.gates.get(seatKey);
    if (gate) gate.enqueue({ ...ev, kind, _dedup_key: dedup });
  }
  async syncBacklog() { return syncBacklog(this); }
  scheduleBacklogRetry() { return scheduleBacklogRetry(this); }
  checkClockJump() {
    if (!this.clockCheck()) return false;
    try { this.diag.bump("clockJumps"); } catch { /* ignore */ }
    this.diagEvent("clock_jump", { elapsed_ms: this.options.clockJumpThresholdMs });
    return true;
  }
  streamIsStale() {
    if (!this.lease) return false;
    if (this.state !== "connected" || !this.streamAbort) return true;
    const base = this.lastStreamDataAt ?? this.streamOpenedAt;
    if (base === null || base === undefined) return false;
    return this.monoNow() - base > streamStaleLimit(this.options);
  }
  scheduleHeartbeat() {
    if (this.heartbeatTimer) { clearTimeout(this.heartbeatTimer); this.heartbeatTimer = null; }
    if (this.disposed || this.stopped || !this.lease) return;
    const delay = this.lease.heartbeatMs || this.options.heartbeatFallbackMs;
    this.heartbeatTimer = setTimeout(() => {
      this.heartbeatTimer = null; void this.renewLease();
    }, delay);
    if (typeof this.heartbeatTimer.unref === "function") this.heartbeatTimer.unref();
  }
  async renewLease() { return renewLeaseImpl(this); }
  leaseSeatsFor(config, targetKey) {
    return seatKeys(config).filter((key) => key === targetKey
      || (!this.staleReasons.has(key)
          && !["conflict", "stale"].includes(this.seatsState.get(key))));
  }
  async deliver(seatKey, batch) {
    if (this.seatsState.get(seatKey) === "conflict" || this.seatsState.get(seatKey) === "stale") {
      return { ok: false, error: "lease_conflict" };
    }
    const entry = this.config?.seats?.[seatKey];
    if (!entry) return { ok: false, error: "seat_unbound" };
    if (!this.credentialsReady()) return { ok: false, error: "credentials_not_ready" };
    const gate = this.gates.get(seatKey);
    const keyOf = (item) => this.dedupKeyFor(item);
    const { fresh, dupes } = splitDelivered(this.deliveredLedger, batch, keyOf);
    await ackDuplicates(this, seatKey, dupes, gate, this.deliveredLedger, keyOf);
    if (!fresh.length) return { ok: true, mode: "direct", ackItems: [] };
    const prompts = fresh.map((item) => String(item.prompt || item.body || ""));
    const prompt = prompts.length === 1 ? prompts[0] : prompts.join("\n\n---\n\n");
    const keyAt = seatKey.indexOf("@");
    const keySeat = keyAt > 0 ? seatKey.slice(0, keyAt) : "";
    const keyNs = keyAt > 0 ? seatKey.slice(keyAt + 1) : "";
    const items = fresh.map((item) => {
      const ns = typeof item.ns === "string" && item.ns ? item.ns : keyNs;
      const seat = typeof item.seat === "string" && item.seat ? item.seat : keySeat;
      const spaceName = validCachedName(item.space_name);
      const seatName = validCachedName(item.seat_name);
      const agent = spaceName && seatName
        ? `${spaceName}/${seatName}`
        : (seat.includes("/") ? seat : (ns && seat ? `${ns}/${seat}` : ""));
      return {
        msgId: typeof item.msg_id === "string" ? item.msg_id : "",
        kind: item.kind === "group_message" ? "group_message" : "message",
        room: typeof item.room === "string" && item.room
          ? item.room
          : (item.extra && typeof item.extra.room === "string" ? item.extra.room : ""),
        ns,
        seat,
        agent,
      };
    });
    let result;
    try {
      result = await this.agentapi.sendMessage({
        conversationId: entry.conversationId,
        text: prompt,
        credentials: this.credentials,
        dataDir: this.dataDir,
        timeoutMs: this.options.deliveryTimeoutMs,
        msgId: items.length === 1 ? items[0].msgId : "",
        kind: items.length === 1 ? items[0].kind : "message",
        room: items.length === 1 ? items[0].room : "",
        ns: items.length === 1 ? items[0].ns : "",
        seat: items.length === 1 ? items[0].seat : "",
        agent: items.length === 1 ? items[0].agent : "",
        items,
      });
    } catch (error) {
      const code = scrubDeliverError(error && error.code ? String(error.code) : "send-error",
        [], "send-error", 64);
      this.logLine(`send_failed seat=${seatKey} code=${code}`);
      return { ok: false, error: code };
    }
    if (!result || !result.ok) return { ok: false, error: "send-error" };
    const res = await ackBatch(this, seatKey, result.ackItems || fresh, result.mode, gate, keyOf);
    for (const item of res.failed) this.deliveredLedger.remember(keyOf(item));
    return result;
  }
  async ack(seatKey, item, delivery) {
    if (!this.config || !this.lease?.leaseId) return false;
    if (typeof item.msg_id !== "string" || !item.msg_id) return false;
    const res = await requestJson(this.endpoint("/mcp/wake/ack"), {
      method: "POST", headers: this.headers(),
      body: { v: 1, lease_id: this.lease.leaseId, seat: seatKey, msg_id: item.msg_id,
        kind: item.kind === "group_message" ? "group_message" : "message",
        delivery: delivery === "queued" ? "queued" : "direct" },
      timeoutMs: this.options.requestTimeoutMs,
    });
    const norm = normalizeWakeError(res.status, res.json ?? res.text ?? "", res.headers || {});
    if (res.status === 401) { this.state = "auth_error"; this.setError("unauthorized"); }
    if (res.status === 404) {
      const decision = ack404Decision(norm);
      if (decision && decision.clear_lease) {
        const bad = this.lease?.leaseId || this.reusableLeaseId || undefined;
        this.lease = null; this.leaseLost = true; this.needBacklog = true;
        dropReusableLease(this, bad); this.abortStream();
        this.setError("unknown_lease"); return false;
      }
      if (decision && decision.drop_pending) { this.setError(null); return true; }
      if (decision && decision.warn && typeof this.logLine === "function") {
        this.logLine(`ack_404_bare_keep_lease msg_id=${item.msg_id}`);
      }
      return false;
    }
    return res.status === 200 && Boolean(res.json && typeof res.json === "object"
      && !Array.isArray(res.json) && res.json.ok !== false);
  }
  status() { return buildStatus(this); }
  configure(body) { return configureCloud(this, body); }
  writeConfig(config) { writeCloudConfig(this, config); }
  async bindManual(body) { return doBindManual(this, body); }
  autoBind(body) { return autoBindJob(this, body); }
  enqueueAuto(seatKey, job) { return enqueueAutoJob(this, seatKey, job); }
  async runAutoBind(job) { return doRunAutoBind(this, job); }
  async unbind(body) { return unbindCloud(this, body); }
  fireOffline(options = {}) {
    return waitInflightAndOffline(this, options);
  }
  close() {
    if (this.disposed) return;
    this.disposed = true;
    this.stopped = true;
    this.closing = true;
    if (this.conflictTimer) { clearTimeout(this.conflictTimer); this.conflictTimer = null; }
    if (this.backlogRetryTimer) { clearTimeout(this.backlogRetryTimer); this.backlogRetryTimer = null; }
    this.autoQueues.clear();
    this.teardownNetwork();
    for (const gate of this.gates.values()) gate.dispose();
    this.gates.clear();
    this.gateMeta.clear();
    this.seatsState.clear();
    this.staleReasons.clear();
    this.state = "disabled";
  }
}
export function createCloudClient(opts = {}) {
  return new CloudClient(opts);
}
