// sse.js —— EventSource 封装：命名事件分发 + 连接状态 + Last-Event-ID 由浏览器自动携带
// 事件名与 payload 见 spec §二-5 / §六接口对齐点。

import { apiUrl, api } from './api.js';

const EVENT_NAMES = [
  'message', 'seat', 'pending', 'log', 'read', 'group_message', 'resync',
  'space_rename', 'seat_rename',
];
const AUTH_PROBE_COOLDOWN_MS = 8000;

export class SseClient {
  /**
   * @param {object} handlers
   * @param {(data:any)=>void} [handlers.message]
   * @param {(data:any)=>void} [handlers.seat]
   * @param {(data:any)=>void} [handlers.pending]
   * @param {(data:any)=>void} [handlers.log]
   * @param {(data:any)=>void} [handlers.read]  v0.2.1 R7：{ns, marked_at}
   * @param {(data:any)=>void} [handlers.group_message] 批51：群聊 SSE（原始 {ns,room,msg}，不经 normalizeSseMessage）
   * @param {(data:any)=>void} [handlers.space_rename] 批68：Space 改名
   * @param {(data:any)=>void} [handlers.seat_rename] 批68：席位改名
   * @param {(state:'connecting'|'connected'|'disconnected', detail?:any)=>void} [handlers.status]
   */
  constructor(handlers = {}) {
    this.handlers = handlers;
    this.source = null;
    this.state = 'idle';
    this.lastEventAt = null;
    this._retryTimer = null;
    this._probeInFlight = false;
    this._probeCooldownUntil = 0;
  }

  start() {
    if (this.source) return;
    this._setState('connecting');
    const source = new EventSource(apiUrl('api/events/stream'));
    this.source = source;

    source.onopen = () => {
      this._setState('connected');
    };

    source.onerror = () => {
      const wasConnected = this.state === 'connected';
      // EventSource 会自动重连；这里只上报状态，避免重复建连。
      // 批60：SSE 401 时 EventSource 拿不到 status（只有 error）；仅在
      // connected→disconnected 首次断连时带守卫单次探活，401 ⇒ 停止重连。
      this._setState('disconnected');
      if (wasConnected) this._probeAuth(source);
    };

    for (const name of EVENT_NAMES) {
      source.addEventListener(name, (ev) => {
        this.lastEventAt = new Date();
        let data = null;
        try {
          data = ev.data ? JSON.parse(ev.data) : null;
        } catch {
          data = null;
        }
        if (name === 'resync') {
          // 批59 T2：同 epoch ring 淘汰后服务端发 resync，触发全量重拉。
          const fn = this.handlers.resync;
          if (typeof fn === 'function') {
            try { fn(data); } catch (err) { console.error('[sse] resync handler error', err); }
          } else if (typeof window !== 'undefined') {
            try {
              if (typeof window.dispatchEvent === 'function' && typeof CustomEvent !== 'undefined') {
                window.dispatchEvent(new CustomEvent('sse:resync', { detail: data }));
              }
            } catch { /* ignore */ }
            if (window.location && typeof window.location.reload === 'function') {
              window.location.reload();
            }
          }
          return;
        }
        if (data == null) return;
        const fn = this.handlers[name];
        if (typeof fn === 'function') {
          try { fn(data); } catch (err) { console.error(`[sse] ${name} handler error`, err); }
        }
      });
    }
  }

  _probeAuth(source) {
    if (this._probeInFlight) return;
    const now = Date.now();
    if (now < this._probeCooldownUntil) return;
    this._probeInFlight = true;
    this._probeCooldownUntil = now + AUTH_PROBE_COOLDOWN_MS;
    Promise.resolve()
      .then(() => api.getOverview())
      .catch((err) => {
        if (err && err.status === 401 && this.source === source) this.stop();
      })
      .finally(() => {
        this._probeInFlight = false;
      });
  }

  stop() {
    if (this._retryTimer) {
      clearTimeout(this._retryTimer);
      this._retryTimer = null;
    }
    if (this.source) {
      this.source.close();
      this.source = null;
    }
    this._setState('disconnected');
  }

  _setState(state) {
    if (this.state === state) return;
    this.state = state;
    const fn = this.handlers.status;
    if (typeof fn === 'function') fn(state);
  }
}

export default SseClient;
