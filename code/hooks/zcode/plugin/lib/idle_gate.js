// zcode-mqtt-wake 逐席 IdleGate（批46 T2）：复刻 code/hooks/idle_gate.py 状态机。
// 每席位独立实例：2s poll / 2s settle / direct 2s / queued 30s / 300s timeout /
// unknown 连续 2 次降级直推；逐席有界合并队列 + msg_id LRU 去重（512）。
// 纯 Node stdlib；timings 可由测试/cloudOptions 注入短周期（默认真实值）。
// 批 52 T2（H3）：内部计时默认单调时钟 + 墙钟回拨复位；inflight 期间禁 0ms 自旋。
import { defaultMonoNow, scrubDeliverError } from "./wake_health.js";
import { dedupKey } from "./wake_core.mjs";

export const DEFAULTS = Object.freeze({
  pollIntervalMs: 2000,
  idleSettleMs: 2000,
  postPushCooldownMs: 2000,
  queuedCooldownMs: 30000,
  waitIdleTimeoutS: 300,
  errorCooldownMs: 5000,
  dedupeCap: 512,
  maxPending: 256,
  logIntervalMs: 60000,
});

export class SeatGate {
  constructor({
    seat, probe, dispatch, waitIdle = true, waitIdleTimeoutS,
    timings = {}, now = Date.now, monoNow = null, log = () => {},
    localInstanceId = "local",
  }) {
    this.seat = seat;
    this.localInstanceId = localInstanceId;
    this.probe = probe;
    this.dispatch = dispatch;
    this.now = now;
    this.monoNow = typeof monoNow === "function" ? monoNow : null;
    this._defaultWall = now === Date.now;
    this._lastClock = null;
    this.log = log;
    this.enabled = waitIdle !== false;
    this.pollIntervalMs = timings.pollIntervalMs ?? DEFAULTS.pollIntervalMs;
    this.idleSettleMs = timings.idleSettleMs ?? DEFAULTS.idleSettleMs;
    this.postPushCooldownMs = timings.postPushCooldownMs ?? DEFAULTS.postPushCooldownMs;
    this.queuedCooldownMs = timings.queuedCooldownMs ?? DEFAULTS.queuedCooldownMs;
    this.errorCooldownMs = timings.errorCooldownMs ?? DEFAULTS.errorCooldownMs;
    this.dedupeCap = timings.dedupeCap ?? DEFAULTS.dedupeCap;
    this.maxPending = timings.maxPending ?? DEFAULTS.maxPending;
    this.logIntervalMs = timings.logIntervalMs ?? DEFAULTS.logIntervalMs;
    const timeoutS = Number.isFinite(waitIdleTimeoutS)
      ? waitIdleTimeoutS : DEFAULTS.waitIdleTimeoutS;
    this.waitIdleTimeoutMs = timings.waitIdleTimeoutMs !== undefined
      ? timings.waitIdleTimeoutMs : timeoutS * 1000;

    this.pending = [];
    this.seen = new Map();
    this.readTombstones = new Map();
    this.readTombstoneCap = timings.readTombstoneCap ?? 2048;
    this.readTombstoneTtlMs = timings.readTombstoneTtlMs ?? 30 * 60 * 1000;
    this.busySince = null;
    this.idleFirstAt = null;
    this.unknownStreak = 0;
    this.lastProbeAt = null;
    this.lastLogAt = null;
    this.cooldownUntil = 0;
    this.passThrough = false;
    this.inflight = false;
    this.pumping = false;
    this.disposed = false;
    this.timer = null;
    this.timerAt = 0;
    this.lastDeliverAt = null;
    this.lastDeliverError = null;
    this.deliverFailStreak = 0;
  }

  _clock() {
    let t;
    if (this.monoNow) t = Number(this.monoNow());
    else if (this._defaultWall) t = Number(defaultMonoNow());
    else t = Number(this.now());
    if (!Number.isFinite(t)) t = 0;
    if (this._lastClock !== null && t < this._lastClock) {
      this.lastProbeAt = null;
      this.cooldownUntil = 0;
      this.busySince = null;
      this.idleFirstAt = null;
      this.lastLogAt = null;
    }
    this._lastClock = t;
    return t;
  }

  _localInstance() {
    const raw = typeof this.localInstanceId === "function"
      ? this.localInstanceId() : this.localInstanceId;
    return String(raw || "local");
  }

  dedupKeyFor(event) {
    if (!event || typeof event !== "object") return "";
    if (typeof event._dedup_key === "string" && event._dedup_key) return event._dedup_key;
    const key = dedupKey(event.origin_instance, event.msg_id || event.id,
      this._localInstance());
    return key.valid ? key.key : "";
  }

  _isReadTombstoned(key) {
    if (!key) return false;
    const s = String(key);
    const at = this.readTombstones.get(s);
    if (at === undefined) return false;
    if (this._clock() - at >= this.readTombstoneTtlMs) {
      this.readTombstones.delete(s);
      return false;
    }
    return true;
  }

  isReadTombstoned(key) { return this._isReadTombstoned(key); }

  _rememberReadTombstone(key, at) {
    const s = String(key);
    this.readTombstones.delete(s);
    this.readTombstones.set(s, at);
    const cap = Math.max(1, Number(this.readTombstoneCap) || 2048);
    while (this.readTombstones.size > cap) {
      this.readTombstones.delete(this.readTombstones.keys().next().value);
    }
  }

  markReadKeys(keys) {
    if (!keys) return 0;
    const list = keys instanceof Set ? [...keys] : (Array.isArray(keys) ? keys : []);
    const at = this._clock();
    const marked = new Set();
    for (const raw of list) {
      const key = String(raw || "");
      if (!key) continue;
      marked.add(key);
      this.seen.set(key, 1);
      while (this.seen.size > this.dedupeCap) {
        this.seen.delete(this.seen.keys().next().value);
      }
      this._rememberReadTombstone(key, at);
    }
    if (!marked.size) return 0;
    const before = this.pending.length;
    this.pending = this.pending.filter((item) => !marked.has(this.dedupKeyFor(item)));
    return before - this.pending.length;
  }

  enqueue(event) {
    if (this.disposed || !event || typeof event !== "object") return false;
    const key = this.dedupKeyFor(event);
    if (key) {
      if (this._isReadTombstoned(key)) return false;
      if (this.seen.has(key)) return false;
      this.seen.set(key, 1);
      if (this.seen.size > this.dedupeCap) {
        this.seen.delete(this.seen.keys().next().value);
      }
    }
    const item = key && event._dedup_key !== key ? { ...event, _dedup_key: key } : event;
    this.pending.push(item);
    if (this.pending.length > this.maxPending) {
      const droppedItems = this.pending.splice(0,
        this.pending.length - this.maxPending);
      for (const dropped of droppedItems) {
        const dm = this.dedupKeyFor(dropped);
        if (dm) this.seen.delete(dm);
      }
      this.log(`pending-overflow seat=${this.seat} dropped=${droppedItems.length}`);
    }
    this.kick();
    return true;
  }

  releaseSeen(ids) {
    if (!ids || !ids.size) return 0;
    let removed = 0;
    for (const id of ids) {
      const key = String(id);
      if (this._isReadTombstoned(key)) continue;
      if (this.seen.delete(key)) removed += 1;
    }
    return removed;
  }

  removePending(ids) {
    if (!ids || !ids.size) return 0;
    const before = this.pending.length;
    this.pending = this.pending.filter((item) =>
      !ids.has(this.dedupKeyFor(item)));
    return before - this.pending.length;
  }

  kick() {
    if (this.disposed || this.inflight || this.timer !== null) return;
    this.timer = setTimeout(() => {
      this.timer = null;
      this.timerAt = 0;
      void this.pump();
    }, 0);
    if (typeof this.timer.unref === "function") this.timer.unref();
  }

  scheduleAt(at) {
    if (this.disposed || this.inflight) return;
    if (this.timer !== null && this.timerAt <= at) return;
    if (this.timer !== null) clearTimeout(this.timer);
    this.timerAt = at;
    const delay = Math.max(0, at - this._clock());
    this.timer = setTimeout(() => {
      this.timer = null;
      this.timerAt = 0;
      void this.pump();
    }, delay);
    if (typeof this.timer.unref === "function") this.timer.unref();
  }

  resetBusy() {
    this.busySince = null;
    this.idleFirstAt = null;
    this.unknownStreak = 0;
    this.lastLogAt = null;
  }

  async pump() {
    if (this.disposed || this.pumping) return;
    this.pumping = true;
    try {
      while (!this.disposed && this.pending.length > 0) {
        const again = await this.step();
        if (!again) break;
      }
    } finally {
      this.pumping = false;
      if (!this.disposed && !this.inflight && this.pending.length > 0
          && this.timer === null) {
        this.scheduleAt(this._clock());
      }
    }
  }

  async step() {
    if (this.disposed || this.pending.length === 0) {
      if (this.pending.length === 0) this.resetBusy();
      return false;
    }
    if (this.inflight) return false;
    const now = this._clock();
    if (now < this.cooldownUntil) {
      this.scheduleAt(this.cooldownUntil);
      return false;
    }
    if (!this.enabled || this.passThrough) {
      await this.dispatchNow();
      return this.pending.length > 0 && this._clock() >= this.cooldownUntil;
    }
    if (this.lastProbeAt !== null
        && now - this.lastProbeAt < this.pollIntervalMs) {
      this.scheduleAt(this.lastProbeAt + this.pollIntervalMs);
      return false;
    }
    this.lastProbeAt = now;
    let result;
    try {
      result = await this.probe();
    } catch {
      result = { state: "unknown", reason: "probe-error" };
    }
    if (this.disposed) return false;
    if (this.pending.length === 0) {
      this.resetBusy();
      return false;
    }
    const t = this._clock();
    if (t < this.cooldownUntil) {
      this.scheduleAt(this.cooldownUntil);
      return false;
    }
    const state = result && typeof result === "object" ? result.state : "";
    const reason = result && result.reason ? String(result.reason).slice(0, 120) : "";
    if (state === "ready") {
      this.passThrough = true;
      this.log(`gate-passthrough seat=${this.seat} reason=${reason}`);
      await this.dispatchNow();
      return this.pending.length > 0 && this._clock() >= this.cooldownUntil;
    }
    if (state === "idle") return this.onIdle(t);
    if (state === "busy") return this.onBusy(t, reason);
    return this.onUnknown(t, reason);
  }

  async onIdle(t) {
    if (this.busySince === null) {
      this.idleFirstAt = null;
      await this.dispatchNow();
      return true;
    }
    if (this.idleFirstAt === null) {
      this.idleFirstAt = t;
      this.scheduleAt(t + this.idleSettleMs);
      return false;
    }
    if (t - this.idleFirstAt >= this.idleSettleMs) {
      this.log(`idle-settled seat=${this.seat} waited_ms=${t - this.busySince}`);
      this.resetBusy();
      await this.dispatchNow();
      return true;
    }
    this.scheduleAt(this.idleFirstAt + this.idleSettleMs);
    return false;
  }

  async onBusy(t, reason) {
    this.idleFirstAt = null;
    this.unknownStreak = 0;
    if (this.busySince === null) {
      this.busySince = t;
      this.lastLogAt = t;
      this.log(`gate-busy seat=${this.seat} status=${reason}`);
    }
    if (this.waitIdleTimeoutMs > 0
        && t - this.busySince >= this.waitIdleTimeoutMs) {
      this.log(`wait-idle-timeout seat=${this.seat} ms=${this.waitIdleTimeoutMs}`);
      this.busySince = null;
      this.lastLogAt = null;
      await this.dispatchNow();
      return true;
    }
    if (this.lastLogAt === null || t - this.lastLogAt >= this.logIntervalMs) {
      this.lastLogAt = t;
      this.log(`gate-waiting seat=${this.seat} status=${reason}`);
    }
    this.scheduleAt(this.lastProbeAt + this.pollIntervalMs);
    return false;
  }

  async onUnknown(t, reason) {
    if (this.busySince === null) {
      this.log(`gate-unknown-degrade seat=${this.seat} reason=${reason}`);
      this.idleFirstAt = null;
      this.unknownStreak = 0;
      await this.dispatchNow();
      return true;
    }
    this.idleFirstAt = null;
    this.unknownStreak += 1;
    if (this.unknownStreak >= 2) {
      this.log(`gate-unknown-streak seat=${this.seat} reason=${reason}`);
      this.resetBusy();
      await this.dispatchNow();
      return true;
    }
    this.scheduleAt(this.lastProbeAt + this.pollIntervalMs);
    return false;
  }

  async dispatchNow() {
    if (this.disposed || this.inflight || this.pending.length === 0) return;
    this.inflight = true;
    const batch = this.pending.splice(0, this.pending.length);
    let result;
    try {
      result = await this.dispatch(batch);
    } catch (error) {
      result = { ok: false, error: String(error && error.code || "dispatch-error") };
    }
    if (this.disposed) {
      this.inflight = false;
      return;
    }
    const now = this._clock();
    this.lastDeliverAt = new Date(this.now()).toISOString();
    if (result && result.ok) {
      this.lastDeliverError = null;
      this.deliverFailStreak = 0;
      this.noteDispatched(result.mode || "direct", now);
    } else {
      this.deliverFailStreak += 1;
      const errorCode = scrubDeliverError(result && result.error);
      this.lastDeliverError = errorCode;
      const keptBatch = batch.filter((item) => !this._isReadTombstoned(this.dedupKeyFor(item)));
      const keptPending = this.pending.filter((item) => !this._isReadTombstoned(this.dedupKeyFor(item)));
      this.pending = keptBatch.concat(keptPending).slice(0, this.maxPending);
      this.cooldownUntil = Math.max(this.cooldownUntil, now + this.errorCooldownMs);
      this.log(`gate-dispatch-failed seat=${this.seat} error=${errorCode}`);
      this.scheduleAt(this.cooldownUntil);
    }
    this.inflight = false;
    if (this.pending.length > 0 && this.timer === null) {
      if (this._clock() < this.cooldownUntil) this.scheduleAt(this.cooldownUntil);
      else this.kick();
    }
  }

  noteDispatched(mode, now) {
    if (!this.enabled || this.passThrough) return;
    let delay = 0;
    if (mode === "direct") delay = this.postPushCooldownMs;
    else if (mode === "queued") delay = this.queuedCooldownMs;
    if (delay > 0) {
      this.cooldownUntil = Math.max(this.cooldownUntil, now + delay);
    }
  }

  status() {
    const now = this._clock();
    let gateState = "idle";
    if (now < this.cooldownUntil) gateState = "cooldown";
    else if (this.busySince !== null) gateState = "busy";
    return {
      gateState,
      pendingCount: this.pending.length,
      inflight: this.inflight,
      lastDeliverAt: this.lastDeliverAt,
      lastDeliverError: this.lastDeliverError,
      deliverFailStreak: this.deliverFailStreak,
    };
  }

  dispose() {
    this.disposed = true;
    this.inflight = false;
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
      this.timerAt = 0;
    }
    this.pending = [];
    this.readTombstones.clear();
  }
}
