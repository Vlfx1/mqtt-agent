// zcode-mqtt-wake 云端 SSE 客户端（批46 T2 / 契约 A）：lease → stream → backlog 补收
// → 逐席 IdleGate → 投递/ack；指数退避+抖动；401 降级不刷屏；lease_lost 单席隔离；
// close 立即 abort + 清 timer。纯 Node stdlib（传输原语在 config.js；管理在 index.js）。
import { CLOUD_DEFAULTS, LEASE_RE, cloneConfig, defaultLeaseFile,
  loadCloudConfig, openSse, redactSecrets, requestJson,
  resolveCloudConfigFile, validCachedName, writeCloudConfigAtomic } from "./config.js";
import { SeatGate } from "./idle_gate.js";
import { applyRenamedToConfig, applySeatNameUpdates, parseLeaseSeatItems, resolveLeaseSeat, updateNamesFromFrame } from "./seat_names.js";
import { seatKeys, withSeatBound } from "./seats.js";
import { isLeaseOffline, isLeaseUnknownSeat, lease404, noteLeaseError, trackLease } from "./lease_guard.js";
import { loadPersistedLeaseIdImpl, persistLeaseImpl, clearPersistedLeaseImpl,
  dropReusableLeaseImpl } from "./lease_persist.js";
import { verifyConfiguredSeatsImpl, probeWithRetryImpl, safeProbeImpl } from "./probe_verify.js";
import { renewLeaseImpl, onLeaseLostImpl } from "./lease_runner.js";
import { WakeDiag, defaultMonoNow, makeClockChecker,
  scrubDeliverError, streamStaleLimit } from "./wake_health.js";
import { scheduleConflictProbe, probeConflicts, probeOneConflict } from "./conflict_probe.js";
import { scheduleBacklogRetry, syncBacklog } from "./backlog.js";
import { ackBatch, ackDuplicates, createDeliveredLedger, splitDelivered } from "./ack_delivery.js";
import { parseSseEvent } from "./sse_event.js";
import { cancelStaleHeal, maybeScheduleStaleHeal } from "./stale_heal.js";
import { ack404Decision, dedupKey, normalizeWakeError, sleep } from "./wake_core.mjs";
export class CloudClient {
  constructor({ ctx, bridgeToken, cloudConfigFile, leaseFile, options = {},
    now = Date.now, monoNow = defaultMonoNow, log = () => {}, probe = null,
    deliver = null, diag = null }) {
    this.ctx = ctx;
    this.bridgeToken = bridgeToken || "";
    this.configFile = cloudConfigFile || resolveCloudConfigFile();
    this.leaseFile = defaultLeaseFile(this.configFile, leaseFile);
    this.options = { ...CLOUD_DEFAULTS, ...options };
    this.now = now;
    this.monoNow = typeof monoNow === "function" ? monoNow : defaultMonoNow;
    this.log = log;
    this.probeFn = probe;
    this.deliverFn = deliver;
    this.config = null;
    this.state = "disabled";
    this.lastError = null;
    this.lease = null;
    this.reusableLeaseId = null;
    this.leasePersistFp = null;
    this.configEpoch = 0;
    this.conflictTimer = null;
    this.gates = new Map();
    this.gateMeta = new Map();
    this.seatsState = new Map();
    this.staleReasons = new Map();
    this.verifying = false;
    this.autoQueues = new Map();
    this.knownTokens = new Set(this.bridgeToken ? [this.bridgeToken] : []);
    this.disposed = false;
    this.stopped = false;
    this.reconnectAttempt = 0;
    this.reconnectTimer = null;
    this.heartbeatTimer = null;
    this.streamAbort = null;
    this.streamEpoch = null;
    this.reconnectAt = 0;
    this.needBacklog = false;
    this.leaseLost = false;
    this.inflightLeases = new Set(); this.offlineSent = new Map(); this.closing = false;
    this.diag = diag || new WakeDiag({ cap: 64, redact: (text) => this.redact(String(text)) });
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
    this.networkEpoch = 0;
    this._backlogFlightSeq = 0;
    this._backlogFlightId = 0;
    this.deliveredLedger = createDeliveredLedger();
  }
  redactTokens() { return [this.bridgeToken, ...this.knownTokens].filter(Boolean); }
  redact(text) {
    return redactSecrets(typeof text === "string" ? text : String(text ?? ""), this.redactTokens());
  }
  logLine(message) { try { this.log(this.redact(String(message))); } catch { /* ignore */ } }
  diagEvent(type, fields = {}) {
    try { this.diag.push({ type, ...fields }); } catch { /* ignore */ }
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
    try { writeCloudConfigAtomic(this.configFile, this.config); }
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
  markSeatState(key, state) {
    if (state === null) {
      this.seatsState.delete(key);
      this.staleReasons.delete(key);
    } else {
      this.seatsState.set(key, state);
      if (state !== "stale") this.staleReasons.delete(key);
    }
  }
  start() {
    this.disposed = false;
    this.stopped = false;
    const loaded = loadCloudConfig(this.configFile);
    if (!loaded.config) {
      this.config = null; this.state = "disabled";
      this.setError(loaded.error || null);
      this.teardownNetwork();
      return;
    }
    this.useConfig(loaded.config);
    this.setError(null);
    if (seatKeys(this.config).length > 0) {
      this.state = "connecting";
      void this.startVerified();
    } else this.state = "connecting";
  }
  async startVerified() {
    this.verifying = true;
    try {
      await this.verifyConfiguredSeats();
    } finally {
      this.verifying = false;
    }
    if (this.disposed || this.stopped || !this.config) return;
    if (seatKeys(this.config).length > 0) this.restart();
    else this.state = "connecting";
  }
  async verifyConfiguredSeats() { return verifyConfiguredSeatsImpl(this); }
  async probeWithRetry(sessionId) { return probeWithRetryImpl(this, sessionId); }
  async safeProbe(sessionId) { return safeProbeImpl(this, sessionId); }
  markStale(key, reason) {
    this.staleReasons.set(key, reason || "session_not_found");
    this.seatsState.set(key, "stale");
    const gate = this.gates.get(key);
    if (gate) {
      gate.dispose();
      this.gates.delete(key);
      this.gateMeta.delete(key);
    }
    this.logLine(`seat_stale seat=${key} reason=${this.staleReasons.get(key)}`);
    maybeScheduleStaleHeal(this);
  }
  clearStale(key) {
    if (!this.staleReasons.has(key)) return;
    this.staleReasons.delete(key);
    if (this.seatsState.get(key) === "stale") this.seatsState.set(key, "pending");
    maybeScheduleStaleHeal(this);
  }
  staleReason(key) { return this.staleReasons.get(key) || null; }
  activeSeatKeys() {
    return seatKeys(this.config).filter((key) => !this.staleReasons.has(key)
      && this.seatsState.get(key) !== "conflict");
  }
  bindSeatKeys(seatKey) {
    const seats = new Set(this.activeSeatKeys());
    if (seatKey) seats.add(seatKey);
    return [...seats].sort();
  }
  seatInActiveLease(seatKey) {
    return Boolean(this.lease?.leaseId) && !this.staleReasons.has(seatKey)
      && this.seatsState.get(seatKey) === "active";
  }
  currentLeaseId() {
    return this.lease?.leaseId || this.reusableLeaseId || null;
  }
  hasConflictSeats() {
    if (!this.config?.seats) return false;
    return Object.keys(this.config.seats).some((key) =>
      !this.staleReasons.has(key) && this.seatsState.get(key) === "conflict");
  }
  loadPersistedLeaseId() { return loadPersistedLeaseIdImpl(this); }
  persistLease(leaseId) { return persistLeaseImpl(this, leaseId); }
  clearPersistedLease(expectedLeaseId) { return clearPersistedLeaseImpl(this, expectedLeaseId); }
  dropReusableLease(expectedLeaseId) { return dropReusableLeaseImpl(this, expectedLeaseId); }
  useConfig(config) {
    if (config?.token) this.knownTokens.add(config.token);
    const prev = this.config;
    const endpointChanged = Boolean(prev
      && (prev.url !== config.url || prev.token !== config.token));
    if (endpointChanged) {
      this.staleReasons.clear();
      this.reusableLeaseId = null;
      this.clearPersistedLease();
      this.leasePersistFp = null;
    }
    this.config = cloneConfig(config);
    this.configEpoch += 1;
    if (!prev || endpointChanged) { this.reusableLeaseId = this.reusableLeaseId || this.loadPersistedLeaseId(); }
    const keys = new Set(seatKeys(this.config));
    for (const key of [...this.gates.keys()]) {
      if (keys.has(key)) continue;
      this.gates.get(key).dispose();
      this.gates.delete(key); this.gateMeta.delete(key); this.seatsState.delete(key);
    }
    for (const key of keys) {
      const prevEntry = prev?.seats?.[key];
      const entry = this.config.seats[key];
      if (!prevEntry || JSON.stringify(prevEntry) !== JSON.stringify(entry)) { this.staleReasons.delete(key); }
      if (this.staleReasons.has(key)) {
        if (this.gates.has(key)) {
          this.gates.get(key).dispose();
          this.gates.delete(key); this.gateMeta.delete(key);
        }
        this.seatsState.set(key, "stale");
        continue;
      }
      const meta = JSON.stringify(entry) + "|" + this.localInstanceId();
      if (this.gateMeta.get(key) === meta && this.gates.has(key)) continue;
      if (this.gates.has(key)) this.gates.get(key).dispose();
      this.gates.set(key, new SeatGate({
        seat: key,
        probe: () => this.probeFn ? this.probeFn(entry.sessionId)
          : Promise.resolve({ state: "unknown", reason: "no-session-api" }),
        dispatch: (batch) => this.deliver(key, batch),
        waitIdle: entry.waitIdle, waitIdleTimeoutS: entry.waitIdleTimeoutS,
        timings: this.options, now: this.now, monoNow: this.monoNow,
        localInstanceId: this.localInstanceId(),
        log: (m) => this.logLine(m),
      }));
      this.gateMeta.set(key, meta);
      if (!this.seatsState.has(key)) this.seatsState.set(key, "pending");
    }
    for (const key of [...this.staleReasons.keys()]) {
      if (!keys.has(key)) this.staleReasons.delete(key);
    }
    if (this.hasConflictSeats()) this.scheduleConflictProbe();
    maybeScheduleStaleHeal(this);
  }
  teardownNetwork() {
    this.clearReconnectTimer();
    if (this.heartbeatTimer) { clearTimeout(this.heartbeatTimer); this.heartbeatTimer = null; }
    if (this.backlogRetryTimer) { clearTimeout(this.backlogRetryTimer); this.backlogRetryTimer = null; }
    this.abortStream();
    this.lease = null; this.reconnectAt = 0; this.streamEpoch = null;
    this.streamOpenedAt = null; this.streamConnectedAt = null; this.lastStreamDataAt = null;
    this.needBacklog = false; this.leaseLost = false; this.backlogInFlight = false;
    this.backlogPendingAgain = false;
    this.networkEpoch += 1; this._backlogFlightId = 0;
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
    const seats = this.activeSeatKeys();
    if (seats.length === 0) {
      this.state = "connecting";
      if (this.hasConflictSeats()) this.scheduleConflictProbe();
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
    const body = { v: 1, seats: seats || seatKeys(this.config), caps: ["ack", "group"] };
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
    const seatInfo = parseLeaseSeatItems(j.seats);
    const listed = seatInfo.length ? seatInfo.map((s) => s.key) : seatKeys(this.config);
    this.lease = {
      leaseId: j.lease_id,
      holder: typeof j.holder === "string" ? j.holder : null,
      epoch: typeof j.epoch === "string" ? j.epoch : (this.lease?.epoch || null),
      machine: typeof j.machine === "string" ? j.machine : this.config.machine,
      lastEventId: this.lease?.lastEventId || null,
      ttlMs: ttlS * 1000, heartbeatMs: Math.max(50, heartbeatS * 1000),
      lastRenewAt: this.now(), seatKeys: listed, seatInfo,
      requestedSeats: Array.isArray(requestedSeats) ? requestedSeats : null,
    };
    if (typeof j.last_event_id === "string" && j.last_event_id
        && !this.lease.lastEventId) this.lease.lastEventId = j.last_event_id;
    if (this.leaseLost || (prevLeaseId && prevLeaseId !== j.lease_id)
        || (source === "lease" && !prevLeaseId)) this.needBacklog = true;
    this.leaseLost = false;
    this.applySeatNamesFromItems(seatInfo);
    for (const key of Object.keys(this.config.seats)) {
      if (listed.includes(key) && !this.staleReasons.has(key)) { this.seatsState.set(key, "active"); }
    }
    this.persistLease(j.lease_id);
    if (source === "bind") this.reconnectAttempt = 0;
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
      this.lease = null;
      this.dropReusableLease(bad);
      this.state = "reconnecting"; this.setError("lease_forbidden");
      this.scheduleReconnect(); return;
    }
    if (status === 409) {
      const seat = norm.details?.seat || (res.json && typeof res.json.seat === "string" ? res.json.seat : null);
      if (seat && this.config?.seats[seat]) this.seatsState.set(seat, "conflict");
      this.setError("lease_conflict"); this.scheduleConflictProbe();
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
    if (this.staleReasons.has(seatKey)) return;
    if (this.seatsState.get(seatKey) === "conflict") return;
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
  scheduleConflictProbe() { return scheduleConflictProbe(this); }
  async probeConflicts() { return probeConflicts(this); }
  async probeOneConflict(target) { return probeOneConflict(this, target); }
  async deliver(seatKey, batch) {
    if (this.seatsState.get(seatKey) === "conflict") return { ok: false, error: "lease_conflict" };
    if (!this.deliverFn) return { ok: false, error: "no-delivery" };
    const gate = this.gates.get(seatKey);
    const keyOf = (item) => this.dedupKeyFor(item);
    const { fresh, dupes } = splitDelivered(this.deliveredLedger, batch, keyOf);
    await ackDuplicates(this, seatKey, dupes, gate, this.deliveredLedger, keyOf);
    if (!fresh.length) return { ok: true, mode: "direct", ackItems: [] };
    let result;
    try { result = await this.deliverFn(seatKey, fresh); } catch (error) {
      const code = scrubDeliverError(error && error.code ? error.code : "send-error",
        [], "send-error", 64);
      this.logLine(`send_failed seat=${seatKey} code=${code}`);
      return { ok: false, error: code };
    }
    if (result && result.ok) {
      const res = await ackBatch(this, seatKey, result.ackItems || fresh, result.mode, gate, keyOf);
      for (const item of res.failed) this.deliveredLedger.remember(keyOf(item));
    }
    return result || { ok: false, error: "send-error" };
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
        this.dropReusableLease(bad); this.abortStream();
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
  enqueueAutoBind(input) {
    const key = input.seatKey;
    const prev = this.autoQueues.get(key) || Promise.resolve();
    const task = prev.catch(() => {}).then(() => this.processAutoBind(input))
      .catch((error) => {
        const code = error && typeof error.code === "string" ? error.code : "error";
        this.logLine(`auto_bind_failed seat=${key} code=${code}`);
      });
    this.autoQueues.set(key, task);
    task.finally(() => {
      if (this.autoQueues.get(key) === task) this.autoQueues.delete(key);
    });
    return task;
  }
  async processAutoBind(input) {
    if (this.disposed || !this.config?.seats) return;
    const { seatKey, sessionId } = input;
    const epoch = input.configEpoch !== undefined ? input.configEpoch : this.configEpoch;
    if (epoch !== this.configEpoch) {
      this.logLine(`auto_bind_skip seat=${seatKey} reason=config_changed`);
      return;
    }
    const oldEntry = this.config.seats[seatKey];
    const oldState = this.seatsState.get(seatKey);
    if (oldEntry && oldEntry.sessionId === sessionId
        && !this.staleReasons.has(seatKey)
        && oldState !== "stale" && oldState !== "conflict") return;
    if (oldEntry && oldEntry.sessionId !== sessionId) {
      const probe = await this.probeWithRetry(oldEntry.sessionId);
      if (this.disposed) return;
      if (this.configEpoch !== epoch) {
        this.logLine(`auto_bind_skip seat=${seatKey} reason=config_changed`);
        return;
      }
      if (!probe || (probe.state !== "missing" && probe.state !== "idle")) {
        this.logLine(`auto_bind_skip seat=${seatKey} old=${probe && probe.state || "unknown"}`);
        return;
      }
    }
    if (this.disposed || !this.config?.seats) return;
    if (this.configEpoch !== epoch) {
      this.logLine(`auto_bind_skip seat=${seatKey} reason=config_changed`);
      return;
    }
    const current = this.config.seats[seatKey];
    if (oldEntry && !current) {
      this.logLine(`auto_bind_skip seat=${seatKey} reason=unbound`);
      return;
    }
    if (current && current.sessionId === sessionId
        && !this.staleReasons.has(seatKey)
        && this.seatsState.get(seatKey) !== "stale"
        && this.seatsState.get(seatKey) !== "conflict") return;
    const entry = current ? { ...current, sessionId }
      : { sessionId, waitIdle: true, waitIdleTimeoutS: 300 };
    const proposed = withSeatBound(this.config, { seatKey, entry });
    if (this.seatInActiveLease(seatKey)) {
      writeCloudConfigAtomic(this.configFile, proposed);
      this.clearStale(seatKey);
      this.useConfig(proposed);
      this.markSeatState(seatKey, "active");
      this.needBacklog = true;
      void this.syncBacklog();
      this.logLine(`auto_bind_local seat=${seatKey} session=${sessionId} tool=${input.tool || ""}`);
      return;
    }
    const seats = this.bindSeatKeys(seatKey);
    const beforeKeys = new Set(Object.keys(this.config.seats));
    const result = await this.leaseRequest({ seats, force: false });
    if (this.disposed || this.closing) return;
    if (this.configEpoch !== epoch) {
      this.logLine(`auto_bind_skip seat=${seatKey} reason=config_changed`);
      return;
    }
    const norm = normalizeWakeError(result.status, result.json ?? result.text ?? "", result.headers || {});
    if (result.status === 401) { this.state = "auth_error"; this.setError("unauthorized"); return; }
    if (result.status === 403 && norm.code === "lease_forbidden") {
      this.dropReusableLease(this.currentLeaseId() || undefined);
      this.lease = null; this.setError("lease_forbidden"); return;
    }
    if (result.status === 409) {
      const seat = norm.details?.seat || (result.json && typeof result.json.seat === "string"
        ? result.json.seat : seatKey);
      if (this.config.seats[seat] || seat === seatKey) { this.seatsState.set(seat, "conflict"); }
      this.setError("lease_conflict");
      this.logLine(`auto_bind_conflict seat=${seatKey}`);
      this.scheduleConflictProbe();
      return;
    }
    if (result.status !== 200 || !result.json || result.json.ok !== true
        || typeof result.json.lease_id !== "string" || !result.json.lease_id) {
      if (isLeaseOffline(result)) lease404(this, result, { schedule: "offline" });
      else if (isLeaseUnknownSeat(result)) noteLeaseError(this, result);
      this.logLine(`auto_bind_lease_failed seat=${seatKey} status=${result.status || 0}`);
      return;
    }
    if (!this.applyLease(result, "bind", seats)) {
      this.logLine(`auto_bind_lease_invalid seat=${seatKey}`);
      return;
    }
    const resolved = resolveLeaseSeat(this.config, this.lease, seatKey, beforeKeys);
    const targetKey = resolved?.key || seatKey;
    const currentTarget = this.config.seats[targetKey] || current;
    if (resolved && targetKey !== seatKey && currentTarget
        && currentTarget.sessionId !== sessionId) {
      const probe = await this.probeWithRetry(currentTarget.sessionId);
      if (this.disposed) return;
      if (this.configEpoch !== epoch) {
        this.logLine(`auto_bind_skip seat=${targetKey} reason=config_changed`);
        return;
      }
      if (!probe || (probe.state !== "missing" && probe.state !== "idle")) {
        this.logLine(`auto_bind_skip seat=${targetKey} old=${probe && probe.state || "unknown"}`);
        return;
      }
    }
    const finalEntry = currentTarget ? { ...currentTarget, sessionId } : { ...entry };
    if (resolved && resolved.space_name) finalEntry.space_name = resolved.space_name;
    if (resolved && resolved.seat_name) finalEntry.seat_name = resolved.seat_name;
    const finalProposed = withSeatBound(this.config, { seatKey: targetKey, entry: finalEntry });
    if (targetKey !== seatKey && Object.hasOwn(finalProposed.seats, seatKey)
        && !Object.hasOwn(this.config.seats, seatKey)) {
      delete finalProposed.seats[seatKey];
    }
    writeCloudConfigAtomic(this.configFile, finalProposed);
    this.clearStale(targetKey);
    this.useConfig(finalProposed);
    this.markSeatState(targetKey, "active");
    this.needBacklog = true;
    void this.syncBacklog();
    if (!this.streamAbort || this.state !== "connected") {
      this.abortStream();
      this.openStream();
    }
    this.logLine(`auto_bind_done seat=${targetKey} session=${sessionId} tool=${input.tool || ""}`);
  }
  close() {
    if (this.disposed) return;
    this.disposed = true;
    this.stopped = true;
    this.closing = true;
    if (this.conflictTimer) { clearTimeout(this.conflictTimer); this.conflictTimer = null; }
    if (this.backlogRetryTimer) { clearTimeout(this.backlogRetryTimer); this.backlogRetryTimer = null; }
    cancelStaleHeal(this);
    this.autoQueues.clear();
    this.teardownNetwork();
    for (const gate of this.gates.values()) gate.dispose();
    this.gates.clear(); this.gateMeta.clear(); this.seatsState.clear();
    this.staleReasons.clear();
    this.state = "disabled";
  }
}
export function createCloudClient(opts = {}) {
  return new CloudClient(opts);
}
