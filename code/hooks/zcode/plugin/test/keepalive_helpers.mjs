// zcode-mqtt-wake 保活单测共享夹具（批60 T3 从 keepalive.test.mjs 拆出，控 ≤700L）。
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { validateCloudConfig, writeCloudConfigAtomic } from "../lib/config.js";
import { CloudClient } from "../lib/cloud_sse.js";

export const NS = "kns";
export const TOKEN = "d".repeat(64);
export const TOK64 = "e".repeat(64);
export const ID1 = "a".repeat(32);
export const wait = (ms) => new Promise((r) => setTimeout(r, ms));
export async function waitFor(fn, timeoutMs = 2500, step = 10, label = "") {
  const started = performance.now();
  let lastError = null;
  for (;;) {
    try {
      const v = await fn();
      if (v) return v;
      lastError = null;
    } catch (error) {
      lastError = error;
    }
    const elapsed = performance.now() - started;
    if (elapsed >= timeoutMs) {
      const who = label || String(fn).replace(/\s+/g, " ").slice(0, 140);
      throw new Error(`waitFor timeout after ${elapsed.toFixed(0)}ms (limit ${timeoutMs}ms): ${who}`
        + (lastError ? `; last error: ${lastError.message}` : ""));
    }
    await wait(step);
  }
}
export const TMP_DIRS = [];
export function cleanupTmpDirs() {
  for (const dir of TMP_DIRS) {
    try { fs.rmSync(dir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
}
export function tmpDir(prefix = "zcode-ka-") {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  TMP_DIRS.push(dir);
  return dir;
}
export function listen(server) {
  return new Promise((resolve) => server.listen(0, "127.0.0.1",
    () => resolve(server.address().port)));
}
export function closeServer(server) {
  return new Promise((resolve) => {
    try { server.closeAllConnections(); } catch { /* ignore */ }
    server.close(() => resolve());
  });
}
export function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
  });
}
export function setupClient(base, { options = {}, now = Date.now, monoNow,
  seats = { [`s1@${NS}`]: { sessionId: "conv-1", waitIdle: true, waitIdleTimeoutS: 300 } },
  probe = async () => ({ state: "idle" }) } = {}) {
  const dir = tmpDir();
  const cloudFile = path.join(dir, "cloud.json");
  writeCloudConfigAtomic(cloudFile, {
    version: 1, url: base, token: TOKEN, machine: "m1", seats,
  });
  const checked = validateCloudConfig({ version: 1, url: base, token: TOKEN,
    machine: "m1", seats });
  const client = new CloudClient({
    ctx: {}, bridgeToken: "b".repeat(32), cloudConfigFile: cloudFile,
    options: {
      requestTimeoutMs: 500, sseIdleTimeoutMs: 5000, connectTimeoutMs: 1000,
      reconnectBaseMs: 10, reconnectMaxMs: 30, reconnectJitter: 0,
      heartbeatFallbackMs: 1000, backlogRetryBaseMs: 10, backlogRetryMaxMs: 20,
      ...options,
    },
    now, monoNow, probe, log: () => {},
    deliver: async () => ({ ok: true, mode: "direct" }),
  });
  client.useConfig(checked.config);
  client.state = "connected";
  client.lease = { leaseId: ID1, epoch: "e1", lastEventId: null, ttlMs: 5000,
    heartbeatMs: 1000, lastRenewAt: now(), seats: new Set(Object.keys(seats)) };
  for (const key of Object.keys(seats)) client.seatsState.set(key, "active");
  return { client, dir, cloudFile };
}

