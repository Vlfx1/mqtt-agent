// mqtt-agent Gemini 桌面端伴生插件 —— 已投递消息持久化去重台账（批57 T1 / 契约 B）。
// 有界 LRU：上限 512 条 msg_id + 时间戳，原子写 0600；损坏文件按空台账处理（不炸）。
// 目的：SSE 重放 / backlog 补拉 / 重连后不得把同一条信重复注入 Gemini。
import fs from "node:fs";
import { writeJsonAtomic } from "./config.mjs";

export const DEDUP_CAP = 512;
export const DEDUP_TTL_MS = 7 * 86400 * 1000;

export class DedupStore {
  constructor(file, { cap = DEDUP_CAP, ttlMs = DEDUP_TTL_MS, now = Date.now, log = () => {} } = {}) {
    this.file = file;
    this.cap = Math.max(1, Number(cap) || DEDUP_CAP);
    this.ttlMs = Math.max(0, Number(ttlMs) || 0);
    this.now = now;
    this.log = log;
    this.items = new Map();          // msg_id → 毫秒时间戳（Map 顺序即插入序）
    this._load();
  }

  has(msgId) {
    this._prune();
    return this.items.has(String(msgId || ""));
  }

  add(msgId) {
    const id = String(msgId || "");
    if (!id) return false;
    this.items.set(id, this.now());
    this._prune();
    this.flush();
    return true;
  }

  size() {
    return this.items.size;
  }

  flush() {
    try {
      writeJsonAtomic(this.file, {
        version: 1,
        items: [...this.items].map(([id, ts]) => ({
          id, ts: new Date(ts).toISOString(),
        })),
      });
      return true;
    } catch (error) {
      try { this.log(`dedup 写盘失败：${(error && error.code) || "io"}`); } catch { /* ignore */ }
      return false;
    }
  }

  _prune() {
    const now = this.now();
    if (this.ttlMs > 0) {
      for (const [id, ts] of this.items) {
        if (now - ts <= this.ttlMs) break;   // 插入序即时间序，早停
        this.items.delete(id);
      }
    }
    while (this.items.size > this.cap) {
      const oldest = this.items.keys().next();
      if (oldest.done) break;
      this.items.delete(oldest.value);
    }
  }

  _load() {
    let raw;
    try {
      raw = JSON.parse(fs.readFileSync(this.file, "utf8"));
    } catch {
      return;                                  // 不存在/损坏 ⇒ 空台账
    }
    if (!raw || typeof raw !== "object" || raw.version !== 1
        || !Array.isArray(raw.items)) return;
    for (const item of raw.items) {
      if (!item || typeof item.id !== "string" || !item.id) continue;
      const ts = Date.parse(String(item.ts || ""));
      this.items.set(item.id, Number.isFinite(ts) ? ts : this.now());
    }
    this._prune();
  }
}
