// mqtt-agent Gemini 桌面端伴生插件 —— 云端唤醒客户端（批57 T1 / 契约 A/B）。
// 周期 /lease 续租（严格 < ttl/2）→ 原始流 SSE（StringDecoder 增量游标）→
// ready.resync_required 补拉 /backlog → UIA 确认发出后才 ack direct + dedup 持久化去重；
// 每次重启新 32hex lease_id；409 默认 force=false 抖动退避；404 重建；席位错停租报错；
// 瞬时续租失败保留 lease_id 在 TTL 安全窗内重试；退出 ≤2s 发 /offline（600ms 硬超时）。
import path from "node:path";
import {
  ConfigError, clearLeaseRecord, endpoint, openSse, redactSecrets, requestJson,
  resolveDedupFile, resolveLeaseFile, tokenId,
} from "./config.mjs";
import { DedupStore } from "./dedup.mjs";
import { buildEnvelope } from "./envelope.mjs";
import { clearBacklogRetry, syncCloudBacklog } from "./backlog_pager.mjs";
import { RecoveryScheduler } from "./recovery_scheduler.mjs";
import { consumeSse } from "./sse_consumer.mjs";
import { withTimeout } from "./singleton.mjs";
import { leaseUntilOkImpl, leaseOnceImpl, renewTickImpl,
  applyLeaseSeatNames, applyRenamedEvent } from "./cloud_lease.mjs";
import { ack404Decision, clockJump, dedupKey, normalizeWakeError, sleep, sseFrame } from "./wake_core.mjs";
export { FATAL_SEAT_CODES } from "./cloud_lease.mjs";

const OK_ACK_REASONS = new Set(["duplicate", "group_no_ack"]);
const RETRY_LATER_CODES = new Set(["window_unavailable", "chat_not_found"]);

function num(value, fallback) {
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

function defaultMonoNow() {
  return Number(process.hrtime.bigint() / 1000000n);
}

/** 云端唤醒客户端（单实例内唯一）。 */
export class CloudClient {
  constructor({
    config, dataDir, cloudConfigFile = null, leaseFile = null, dedupFile = null,
    deliverer = null, transport = null, now = Date.now, log = () => {},
    options = {},
  } = {}) {
    if (!config || typeof config !== "object" || !config.url || !config.seat) {
      throw new ConfigError("bad_config", "config 需含 url/seat");
    }
    this.config = config;
    this.dataDir = dataDir;
    this.configFile = cloudConfigFile;
    this.leaseFile = leaseFile || resolveLeaseFile({ dataDir });
    this.dedup = new DedupStore(dedupFile || resolveDedupFile({ dataDir }), { log });
    this.deliverer = deliverer;
    this.http = transport || { requestJson, openSse };
    this.now = now;
    this.rawLog = log;
    this.options = {
      leaseBackoffBaseMs: 500, leaseBackoffMaxMs: 30000,
      streamBackoffBaseMs: 800, streamBackoffMaxMs: 20000,
      ackRetries: 3, ackBackoffMs: 200,
      deliverRetries: 3, deliverBackoffMs: 800,
      requestTimeoutMs: 10000, offlineTimeoutMs: 600,
      renewBackoffMaxMs: 5000, backlogGapMs: 100,
      sseConnectTimeoutMs: 15000, sseIdleTimeoutMs: 45000,
      clockJumpThresholdMs: 5000, streamStaleMs: 0,
      recoveryRetryMs: 5000, recoveryRetryMaxMs: 60000,
      stopTimeoutMs: 1000,
      ...options,
    };
    this.state = "idle";
    this.stopped = false;
    this.fatal = "";
    this.runPromise = null;
    this.leaseId = "";
    this.lease = null;
    this.leaseAt = 0;
    this.generation = 0;          // 单调代次：热重载/停机作废在途租约结果
    this.epoch = "";
    this.cursor = "";
    this.abort = null;
    this.renewTimer = null;
    this.renewFails = 0;
    this.leaseFails = 0;
    this.reconnectAttempt = 0;
    this.lastError = "";
    this.lastDeliverAt = "";
    this.lastDeliverError = "";
    this.deliverFailStreak = 0;
    this.delivered = 0;
    this.streamState = "idle";
    this.streamConnectedAt = "";
    this.streamReconnects = 0;
    this.streamLastDataAt = null;
    this.streamLastMono = null;
    this.pendingResync = false;
    this.monoNow = typeof this.options.monoNow === "function"
      ? this.options.monoNow : defaultMonoNow;
    this.clockWallAt = this.now();
    this.clockMonoAt = this.monoNow();
    this.geminiPid = 0;
    this.a11yEnabled = false;
    this.exeRoot = typeof config.geminiExe === "string" && config.geminiExe
      ? path.dirname(config.geminiExe) : "";
    this.diag = [];
    this.queue = Promise.resolve();
    this._sleepers = new Set();
    this.stopCtl = new AbortController();   // stop 时打断在途 lease/backlog/ack
    this.secrets = [config.token].filter((s) => typeof s === "string" && s);
    this.log = (event, detail = "") => this._diag(event, detail);
    this.recovery = new RecoveryScheduler({
      baseMs: this.options.recoveryRetryMs,
      maxMs: this.options.recoveryRetryMaxMs,
      log: (event, detail) => this.log(event, detail),
      stopped: () => this.stopped,
      enqueue: (task) => this._enqueue(task),
      onDue: (event, nextAttempt) => this._handleEvent(event,
        { recoveryAttempt: nextAttempt }),
    });
  }

  // ---------------------------------------------------------------- 生命周期

  /** 启动云端循环（幂等）；返回的 Promise 持续到 stop/fatal。 */
  start() {
    if (this.runPromise) return this.runPromise;
    this.stopped = false;
    this.stopCtl = new AbortController();   // 每次启动全新信号（stop 后不得复用已 abort 的）
    this.generation += 1;
    this.state = "starting";
    this.runPromise = this._run().catch((error) => {
      this.state = "error";
      this.lastError = `run:${(error && error.code) || "exception"}`;
      this.log("run_error", this.lastError);
    }).finally(() => {
      this.runPromise = null;
      this._clearRenew();
      this.streamState = "closed";
    });
    return this.runPromise;
  }

  /** 停：abort 流 + 清定时器 + 等主循环退出（1500ms 兜底，不发 offline）。 */
  async stop() {
    this.stopped = true;
    this.generation += 1;
    this.state = "stopped";
    this._clearRenew();
    this.recovery.clearAll();
    clearBacklogRetry(this);
    this._wakeSleepers();
    try { this.stopCtl.abort(); } catch { /* ignore */ }
    if (this.abort) {
      try { this.abort.abort(); } catch { /* ignore */ }
    }
    const run = this.runPromise;
    if (run) {
      const stopMs = Math.max(100, num(this.options.stopTimeoutMs, 1000));
      try {
        await withTimeout(run.catch(() => {}), stopMs);
      } catch {
        this.log("stop_timeout", `主循环 ${stopMs}ms 未退出，强制收尾`);
      }
    }
    this.streamState = "stopped";
    this.state = "stopped";
  }

  /** 停并 best-effort offline（600ms 硬超时），随后清租约快照。 */
  async stopAndOffline() {
    const leaseId = this.leaseId;
    const cfg = { ...this.config };     // 旧租约必须用旧 url/token/seat 释放（快照）
    await this.stop();
    if (leaseId) {
      await this._postOffline(leaseId, cfg);
      clearLeaseRecord(this.leaseFile, leaseId);
    }
    this.leaseId = "";
  }

  /** 热重载配置：清错误态、作废在途结果，旧租约 best-effort offline 后重建。 */
  async applyConfig(nextConfig) {
    if (!nextConfig || !nextConfig.url || !nextConfig.seat) {
      throw new ConfigError("bad_config", "配置非法");
    }
    const oldLease = this.leaseId;
    const oldCfg = { ...this.config }; // 快照：旧租约必须用旧 url/token/seat 释放
    // 原地合并：deliverer 持有同一 config 引用，热重载后立即看到新值。
    Object.assign(this.config, nextConfig);
    this.config.geminiExe = this.config.geminiExe || oldCfg.geminiExe || "";
    this.config.geminiPid = this.geminiPid;
    if (this.config.geminiExe) this.exeRoot = path.dirname(this.config.geminiExe);
    if (nextConfig.token) this.secrets.push(nextConfig.token);
    this.generation += 1;
    this.recovery.clearAll();
    clearBacklogRetry(this);
    this.fatal = "";
    this.lastError = "";
    this.state = "starting";
    this.leaseId = "";
    this.lease = null;
    this.leaseAt = 0;
    this.epoch = "";
    this.cursor = "";
    this.pendingResync = false;
    this.leaseFails = 0;
    this.renewFails = 0;
    this.reconnectAttempt = 0;
    if (this.abort) {
      try { this.abort.abort(); } catch { /* ignore */ }
    }
    this._wakeSleepers();
    if (oldLease) await this._postOffline(oldLease, oldCfg);
    clearLeaseRecord(this.leaseFile, oldLease);
    // 401/席位错等已让主循环退出：热重载后自动重启（等待人工修配置的路径不自杀进程）
    if (!this.stopped && !this.runPromise) this.start();
    return { ok: true, lease_id: this.leaseId };
  }

  setRuntime({ geminiPid, a11yEnabled } = {}) {
    if (Number.isInteger(geminiPid) && geminiPid > 0) {
      this.geminiPid = geminiPid;
      this.config.geminiPid = geminiPid;   // 共享 config 回填，T2 deliverer 读得到
    }
    if (typeof a11yEnabled === "boolean") this.a11yEnabled = a11yEnabled;
  }

  // ---------------------------------------------------------------- 主循环

  async _run() {
    while (!this.stopped) {
      if (this.fatal) return;
      if (!this.leaseId) {
        const leased = await this._leaseUntilOk();
        if (leased === "fatal") return;
        if (!this.leaseId) continue;
        // 每次新租约建立成功后主动补投离线未读；失败仅记日志，靠流内 resync 兜底。
        await this._syncBacklog();
        continue;
      }
      if (this.pendingResync) {
        this.pendingResync = false;
        await this._syncBacklog();
        if (this.stopped) return;
      }
      const outcome = await this._openStreamOnce();
      if (this.stopped) return;
      if (outcome === "fatal") return;
      if (outcome === "rebuild") {
        this.leaseId = "";
        continue;
      }
      if (outcome === "backlog") {
        this.reconnectAttempt = 0;
        continue;                      // 补拉成功：立即重连（自身已留 ≥100ms 间隔）
      }
      // "reconnect" / "backlog_failed"：统一正常指数抖动退避，严禁免退避狂刷。
      this.streamReconnects += 1;
      this.reconnectAttempt += 1;
      this.streamState = "reconnecting";
      await this._sleep(this._backoff(
        this.reconnectAttempt, this.options.streamBackoffBaseMs,
        this.options.streamBackoffMaxMs));
    }
  }

  /** 租约直到成功；返回 "ok" | "fatal"（"stale" 视为 ok，交回 _run 重新判断）。 */
  async _leaseUntilOk() { return leaseUntilOkImpl(this); }

  async _leaseOnce() { return leaseOnceImpl(this); }

  /** 续租间隔严格 < ttl/2：min(heartbeat_s, floor(ttl_s*0.4))，1ms 下界防 0。 */
  _scheduleRenew(ttlS, heartbeatS) {
    const ttlMs = Math.max(1000, Math.round(ttlS * 1000));
    const hbMs = Math.max(200, Math.round(num(heartbeatS, 30) * 1000));
    const delay = Math.max(1, Math.min(hbMs, Math.floor(ttlMs * 0.4)));
    this._scheduleRenewAt(delay);
  }

  _scheduleRenewAt(delayMs) {
    this._clearRenew();
    this.renewTimer = setTimeout(() => {
      this.renewTimer = null;
      this._renewTick().catch(() => {});
    }, Math.max(1, Math.round(delayMs)));
    if (typeof this.renewTimer.unref === "function") this.renewTimer.unref();
  }

  async _renewTick() { return renewTickImpl(this); }

  _clearRenew() {
    if (this.renewTimer) {
      clearTimeout(this.renewTimer);
      this.renewTimer = null;
    }
  }

  /** 墙钟/单调钟跳变检测（wake_core.clockJump 单一真源；跳变后主动重建流并补拉）。 */
  checkClockJump() {
    const wall = this.now();
    const mono = this.monoNow();
    const dw = wall - this.clockWallAt;
    const dm = mono - this.clockMonoAt;
    this.clockWallAt = wall;
    this.clockMonoAt = mono;
    const limit = Math.max(1000, num(this.options.clockJumpThresholdMs, 5000));
    const result = clockJump({
      wall_delta_ms: dw, mono_delta_ms: dm, threshold_ms: limit,
    });
    if (result.jump) {
      this.log("clock_jump", `wall=${Math.round(dw)} mono=${Math.round(dm)}`);
      return true;
    }
    return false;
  }

  streamIsStale() {
    if (!this.lease) return false;
    if (this.streamState !== "connected" || !this.abort) return true;
    if (this.streamLastMono === null) return false;
    const configured = num(this.options.streamStaleMs, 0);
    const idle = Math.max(1000, num(this.options.sseIdleTimeoutMs, 45000));
    const limit = configured > 0 ? configured : Math.max(idle * 2, 60000);
    return this.monoNow() - this.streamLastMono > limit;
  }

  _localInstanceId() {
    const cfg = this.config || {};
    const envId = (typeof process !== "undefined" && process.env)
      ? process.env.MQTT_AGENT_INSTANCE_ID : "";
    return String(cfg.self_instance_id || envId || "local");
  }

  _dedupId(event, msgId) {
    const key = dedupKey(event && event.origin_instance, msgId, this._localInstanceId());
    return key.valid ? key.key : "";
  }

  async _readResponseText(res, limit = 65536, timeoutMs = 1000) {
    if (!res || typeof res[Symbol.asyncIterator] !== "function") return "";
    const chunks = [];
    let size = 0;
    const read = (async () => {
      try {
        for await (const chunk of res) {
          const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk));
          if (size >= limit) break;
          const take = Math.min(buf.length, limit - size);
          chunks.push(buf.subarray(0, take));
          size += take;
          if (size >= limit) break;
        }
      } catch { /* ignore */ }
      return Buffer.concat(chunks).toString("utf8");
    })();
    try { return await withTimeout(read, timeoutMs); } catch { return ""; }
  }

  abortStream() {
    const abort = this.abort;
    this.abort = null;
    if (abort) { try { abort.abort(); } catch { /* ignore */ } }
  }

  /** 单次流连接；返回 "reconnect" | "rebuild" | "backlog" | "backlog_failed" | "fatal"。 */
  async _openStreamOnce() {
    const url = endpoint(this.config.url,
      `/mcp/wake/stream?lease_id=${encodeURIComponent(this.leaseId)}`);
    this.abort = new AbortController();
    let opened;
    try {
      opened = await withTimeout(this.http.openSse(url, {
        token: this.config.token,
        lastEventId: this.cursor || "",
        signal: this.abort.signal,
      }), Math.max(100, num(this.options.sseConnectTimeoutMs, 15000)));
    } catch (error) {
      try { this.abort.abort(); } catch { /* ignore */ }
      this.log((error && error.code === "timeout") ? "stream_connect_timeout"
        : "stream_open_error", (error && error.code) || "io");
      return "reconnect";
    }
    const status = Number(opened && opened.status) || 0;
    if (status !== 200) {
      const errText = status === 429
        ? await this._readResponseText(opened.res) : "";
      try { opened.res.resume(); } catch { /* ignore */ }
      this.log("stream_status", String(status));
      if (status === 404) return "rebuild";
      if (status === 401) {
        this.fatal = "unauthorized";
        this.state = "error";
        return "fatal";
      }
      if (status === 429) {
        const norm = normalizeWakeError(status, errText,
          (opened && opened.headers) || {});
        await this._sleep(norm.retryAfterMs || 1500);
        return "reconnect";
      }
      return "reconnect";
    }
    this.streamState = "connected";
    this.streamConnectedAt = new Date(this.now()).toISOString();
    this.streamLastDataAt = this.now();
    this.streamLastMono = this.monoNow();
    const idleMs = num(this.options.sseIdleTimeoutMs, 45000);
    const outcome = await consumeSse({
      res: opened.res,
      idleMs,
      log: (event, detail) => this.log(event, detail),
      onActivity: () => {
        this.streamLastDataAt = this.now();
        this.streamLastMono = this.monoNow();
      },
      onFrame: (frame, ctx) => this._onFrame(frame, ctx),
    });
    if (outcome === "backlog") {
      this.streamState = "resync";
      const synced = await this._syncBacklog();
      return synced ? "backlog" : "backlog_failed";
    }
    if (this.stopped) return "reconnect";
    this.streamState = "disconnected";
    return outcome;
  }

  /** 处理单帧；返回 true 表示该帧要求 backlog 补拉。 */
  _onFrame(frame, { finish }) {
    if (!frame) return false;
    const name = frame.event;
    if (name === "ready") {
      let data = {};
      try { data = JSON.parse(frame.data || "{}"); } catch { data = {}; }
      if (data && Array.isArray(data.seats)) applyLeaseSeatNames(this, data.seats);
      return Boolean(data && data.resync_required === true);
    }
    if (name === "lease_lost") {
      this.log("lease_lost", String(frame.data || "").slice(0, 120));
      this.leaseId = "";
      finish("rebuild");
      return false;
    }
    if (name === "renamed") {
      let data;
      try { data = JSON.parse(frame.data || ""); } catch {
        this.log("renamed_bad_json");
        return false;
      }
      const checked = sseFrame({ event: "renamed", data, frame_id: frame.id || "" });
      if (!checked.valid || !checked.renamed) {
        this.log("renamed_invalid", checked.code || "invalid");
        return false;
      }
      applyRenamedEvent(this, checked.renamed);
      return false;
    }
    if (name !== "message" && name !== "group_message") return false;
    let event;
    try {
      event = JSON.parse(frame.data || "");
    } catch {
      this.log("event_bad_json", name);
      return false;
    }
    if (!event || typeof event !== "object") return false;
    const eid = (typeof event.event_id === "string" && event.event_id)
      || (typeof frame.id === "string" ? frame.id : "");
    if (eid) this.cursor = eid;
    this._enqueue(() => this._handleEvent(event));
    return false;
  }

  _enqueue(task) {
    const run = this.queue.then(() => task());
    const guarded = run.catch((error) => {
      this.log("event_task_error", (error && error.code) || "exception");
      return false;
    });
    this.queue = guarded.then(() => undefined);
    return guarded;
  }

  /** 补拉离线未读；全页成功才推游标，失败由受控 backlog 重试定时器续跑。 */
  async _syncBacklog() {
    return syncCloudBacklog(this);
  }

  // ---------------------------------------------------------------- 投递/回执

  async _handleEvent(event, { recoveryAttempt = 0 } = {}) {
    if (this.stopped) return false;
    const inline = Number(this.config.maxInlineChars);
    const envelope = buildEnvelope(event,
      Number.isFinite(inline) && inline > 0 ? { maxInline: inline } : {});
    if (!envelope.ok) {
      this.log("envelope_reject", envelope.error);
      return true;                     // 永久非法事件：不阻塞后续游标推进
    }
    const dedupId = this._dedupId(event, envelope.msgId);
    if (this.dedup.has(dedupId)) {
      // 已确认投递过：绝不重复注入；私信仍补一次 ack 结算（防 backlog 永久滞留）。
      this.log("dedup_skip", dedupId);
      this.recovery.clear(envelope.msgId);
      if (envelope.kind === "message" && !this.stopped) await this._ack(event);
      return true;
    }
    if (!this.deliverer || typeof this.deliverer.deliver !== "function") {
      this._recordDeliverFail("platform_unsupported");
      return false;
    }
    const params = {
      msgId: envelope.msgId,
      kind: envelope.kind,
      text: envelope.text,
      chatTitle: this.config.chatTitle || "",
      fallbackToCurrentChat: this.config.fallbackToCurrentChat === true,
      strictBackground: this.config.strictBackground === true,
      waitIdle: this.config.waitIdle !== false,
      waitIdleTimeoutMs: Math.round(num(this.config.waitIdleTimeoutS, 180) * 1000),
      pid: this.geminiPid,               // 与 T2 createUiaDeliverer 双保险对齐
      exeRoot: this.exeRoot,
    };
    for (let attempt = 0; attempt <= this.options.deliverRetries; attempt += 1) {
      if (this.stopped) return false;
      let result;
      try {
        result = await this.deliverer.deliver(params);
      } catch {
        result = { ok: false, code: "deliver_failed", retryable: true };
      }
      if (result && result.ok === true) {
        this.delivered += 1;
        this.lastDeliverAt = new Date(this.now()).toISOString();
        this.lastDeliverError = "";
        this.deliverFailStreak = 0;
        this.dedup.add(dedupId);
        this.recovery.clear(envelope.msgId);
        this.log("deliver_ok", `${envelope.msgId} ${result.mode || "uia_silent"}`);
        if (envelope.kind === "message") await this._ack(event);
        return true;
      }
      const code = String((result && result.code) || "deliver_failed");
      const retryable = Boolean(result && result.retryable);
      this.log("deliver_fail", `${envelope.msgId} ${code} attempt=${attempt}`);
      if (!retryable || attempt >= this.options.deliverRetries) {
        this._recordDeliverFail(code);
        // 窗口暂不可用/会话未找到：绝不 ack，启动延迟恢复重试定时器等待窗口恢复。
        if (RETRY_LATER_CODES.has(code)) {
          this.recovery.schedule(event, code, recoveryAttempt);
        }
        return false;
      }
      await this._sleep(this.options.deliverBackoffMs * (attempt + 1));
    }
    return false;
  }

  _recordDeliverFail(code) {
    this.deliverFailStreak += 1;
    this.lastDeliverError = redactSecrets(code, this.secrets);
    this.log("deliver_error_recorded", this.lastDeliverError);
  }

  async _ack(event) {
    const url = endpoint(this.config.url, "/mcp/wake/ack");
    const evSeat = typeof event.seat === "string" ? event.seat : "";
    const evNs = typeof event.ns === "string" ? event.ns : "";
    // 服务端事件 seat 是席位 id（不含 @ns）；单席位租约下以配置 ref 为准，兼容事件自带 ref。
    const seat = evSeat.includes("@") ? evSeat
      : (evSeat && evNs ? `${evSeat}@${evNs}` : this.config.seat);
    const body = {
      v: 1,
      lease_id: this.leaseId,
      seat,
      msg_id: String(event.msg_id || ""),
      kind: String(event.kind || "message"),
      delivery: "direct",
    };
    for (let attempt = 0; attempt < this.options.ackRetries; attempt += 1) {
      if (this.stopped) return false;
      let retryAfterMs = 0;
      try {
        const resp = await this.http.requestJson(url, {
          method: "POST", token: this.config.token, body,
          timeoutMs: this.options.requestTimeoutMs, signal: this.stopCtl.signal,
        });
        const status = Number(resp && resp.status) || 0;
        const data = (resp && resp.body) || {};
        if (status === 200 && data.ok === true
            && (data.acked === true || OK_ACK_REASONS.has(String(data.reason || "")))) {
          this.log("ack_ok", body.msg_id);
          return true;
        }
        const norm = normalizeWakeError(status, (resp && (resp.body ?? resp.text)) ?? data,
                                        (resp && resp.headers) || {});
        if (status === 404) {
          const decision = ack404Decision(norm);
          if (decision && decision.clear_lease) {
            this.log("ack_404_clear_lease", body.msg_id);
            const oldLease = this.leaseId;
            this.leaseId = "";
            this.pendingResync = true;
            this.abortStream();
            if (oldLease) {
              try { clearLeaseRecord(this.leaseFile, oldLease); } catch { /* ignore */ }
            }
            return false;
          }
          if (decision && decision.drop_pending) {
            this.log("ack_404_drop_pending", body.msg_id);
            return true;
          }
          this.log("ack_404_bare_keep_lease", body.msg_id);
          return false;
        }
        retryAfterMs = Number(norm.retryAfterMs) || 0;
        this.log("ack_reject", `${status} ${String(data.error || data.reason || "")}`);
      } catch (error) {
        this.log("ack_net_error", (error && error.code) || "io");
      }
      await this._sleep(retryAfterMs || this.options.ackBackoffMs * (attempt + 1));
    }
    return false;
  }

  async _postOffline(leaseId, cfg = null) {
    const conf = cfg || this.config;   // 热重载/退场时旧租约必须用旧 url/token/seat
    const url = endpoint(conf.url, "/mcp/wake/offline");
    const body = { v: 1, lease_id: leaseId, seats: [conf.seat] };
    const send = this.http.requestJson(url, {
      method: "POST", token: conf.token, body,
      timeoutMs: this.options.offlineTimeoutMs,
    }).then((resp) => {
      const status = Number(resp && resp.status) || 0;
      this.log("offline_sent", `${status}`);
      return status;
    }).catch(() => null);
    try {
      return await withTimeout(send, this.options.offlineTimeoutMs);
    } catch {
      this.log("offline_timeout", leaseId.slice(0, 8));
      return null;
    }
  }

  // ---------------------------------------------------------------- 状态/工具

  status() {
    const now = this.now();
    return {
      ok: true,
      target: "gemini",
      configured: true,
      connected: this.state === "streaming" && this.streamState === "connected",
      state: this.fatal ? `error:${this.fatal}` : this.state,
      url: this.config.url,
      token_id: tokenId(this.config.token),
      machine: this.config.machine || "",
      seat: this.config.seat,
      space_name: this.config.space_name || "",
      seat_name: this.config.seat_name || "",
      lease_id: this.leaseId,
      epoch: this.epoch,
      last_error: this.lastError,
      last_deliver_at: this.lastDeliverAt,
      last_deliver_error: this.lastDeliverError,
      deliver_fail_streak: this.deliverFailStreak,
      delivered: this.delivered,
      pending_retries: this.recovery.size,
      gemini_pid: this.geminiPid,
      a11y_enabled: this.a11yEnabled,
      stream: {
        state: this.streamState,
        connected_at: this.streamConnectedAt,
        last_data_age_s: this.streamLastDataAt === null
          ? null : Math.round((now - this.streamLastDataAt) / 100) / 10,
        reconnect_attempts: this.streamReconnects,
      },
      diag: { recent_events: this.diag.slice() },
    };
  }

  _diag(event, detail) {
    const line = {
      ts: new Date(this.now()).toISOString(),
      event: String(event || ""),
      detail: redactSecrets(String(detail == null ? "" : detail), this.secrets).slice(0, 200),
    };
    this.diag.unshift(line);
    if (this.diag.length > 40) this.diag.length = 40;
    try { this.rawLog(`${line.event} ${line.detail}`.trim()); } catch { /* ignore */ }
  }

  _backoff(attempt, baseMs, maxMs) {
    const exp = Math.min(Math.max(0, attempt - 1), 8);
    const raw = Math.min(maxMs, baseMs * (2 ** exp));
    return Math.max(1, Math.round(raw * (0.5 + Math.random() * 0.5)));
  }

  /** 可唤醒退避睡眠：经 wake_core.sleep + AbortSignal，stop/热重载立即打断。 */
  _sleep(ms) {
    const ctl = new AbortController();
    const done = () => { try { ctl.abort(); } catch { /* ignore */ } };
    this._sleepers.add(done);
    return sleep(Math.max(1, Number(ms) || 1), ctl.signal)
      .catch(() => {})
      .finally(() => { this._sleepers.delete(done); });
  }

  _wakeSleepers() {
    for (const done of [...this._sleepers]) done();
  }
}
