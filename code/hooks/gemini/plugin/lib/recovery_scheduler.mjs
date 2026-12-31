// mqtt-agent Gemini 桌面端伴生插件 —— 延迟恢复重试调度（批59 T3）。
// 窗口暂不可用/会话未找到时不 ack、不永久丢弃；按指数退避定时重投直至成功或 stop。
export class RecoveryScheduler {
  constructor({
    baseMs = 5000, maxMs = 60000, enqueue, onDue, stopped = () => false,
    log = () => {},
  } = {}) {
    this.baseMs = Math.max(1, Number(baseMs) || 5000);
    this.maxMs = Math.max(this.baseMs, Number(maxMs) || 60000);
    this.enqueue = typeof enqueue === "function" ? enqueue : (task) => task();
    this.onDue = typeof onDue === "function" ? onDue : () => {};
    this.stopped = stopped;
    this.log = log;
    this.pending = new Map();
  }

  get size() {
    return this.pending.size;
  }

  schedule(event, code, attempt = 0) {
    const msgId = String((event && event.msg_id) || "");
    if (!msgId || this.stopped() || this.pending.has(msgId)) return false;
    const delay = Math.min(this.maxMs,
      Math.round(this.baseMs * (2 ** Math.min(Math.max(0, attempt), 4))));
    const timer = setTimeout(() => {
      this.pending.delete(msgId);
      if (this.stopped()) return;
      this.enqueue(() => this.onDue(event, attempt + 1));
    }, delay);
    if (typeof timer.unref === "function") timer.unref();
    this.pending.set(msgId, { timer, attempts: attempt + 1, code });
    this.log("recovery_retry_scheduled",
      `${msgId} ${code} in=${delay}ms attempt=${attempt + 1}`);
    return true;
  }

  clear(msgId) {
    const entry = this.pending.get(String(msgId || ""));
    if (!entry) return false;
    clearTimeout(entry.timer);
    this.pending.delete(String(msgId || ""));
    return true;
  }

  clearAll() {
    for (const entry of this.pending.values()) clearTimeout(entry.timer);
    this.pending.clear();
  }
}
