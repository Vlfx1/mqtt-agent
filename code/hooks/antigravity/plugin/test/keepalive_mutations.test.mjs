// 批52 T2 验收工具自检：AGY openSse 挂起超时 / H1 同 ID 过期漏信 / H3 0ms 自旋
// 各 ≥1 组真红变异（源码副本精确替换后子进程必红）。
import test, { after } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const PLUGIN_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

const CHILD = String.raw`
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
const [pluginDir, kind] = process.argv.slice(2);
const mod = (rel) => import(pathToFileURL(path.join(pluginDir, rel)).href);
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 1500, step = 5, label = "") {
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
      throw new Error("waitFor timeout after " + elapsed.toFixed(0) + "ms (limit " + timeoutMs + "ms): " + who
        + (lastError ? "; last error: " + lastError.message : ""));
    }
    await wait(step);
  }
}
try {
  if (kind === "openSse") {
    const { openSse } = await mod("lib/config.mjs");
    const sockets = [];
    const server = net.createServer((s) => sockets.push(s));
    await new Promise((r) => server.listen(0, "127.0.0.1", r));
    const url = "http://127.0.0.1:" + server.address().port + "/stream";
    const r = await Promise.race([
      openSse(url, { connectTimeoutMs: 60, idleTimeoutMs: 1000 }),
      wait(600).then(() => ({ endedBy: "outer_timeout" })),
    ]);
    for (const s of sockets) s.destroy();
    server.close();
    if (r.endedBy !== "connect_timeout") {
      throw new Error("expected connect_timeout got " + JSON.stringify(r));
    }
  } else if (kind === "h1") {
    const { CloudClient } = await mod("lib/cloud_sse.mjs");
    const { validateCloudConfig, writeCloudConfigAtomic } = await mod("lib/config.mjs");
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "agy-h1-"));
    let client = null;
    try {
    const file = path.join(dir, "cloud.json");
    const raw = { version: 1, url: "http://127.0.0.1:1", token: "a".repeat(64),
      machine: "m1", seats: { "s1@ns": { conversationId: "conv-1", waitIdle: true,
        waitIdleTimeoutS: 300 } } };
    writeCloudConfigAtomic(file, raw);
    const checked = validateCloudConfig(raw);
    client = new CloudClient({
      cloudConfigFile: file, dataDir: dir, options: {}, log: () => {},
    });
    client.useConfig(checked.config);
    client.scheduleHeartbeat = () => {};
    client.now = () => 5000;
    client.lease = { leaseId: "a".repeat(32), epoch: "e1", lastEventId: null,
      ttlMs: 1000, heartbeatMs: 1000, lastRenewAt: 0, seats: new Set(["s1@ns"]) };
    client.needBacklog = false;
    const ok = client.applyLease({ status: 200, json: { ok: true, v: 1,
      lease_id: "a".repeat(32), ttl_s: 5, heartbeat_s: 1, epoch: "e1",
      seats: [{ id: "s1", ns: "ns", state: "active" }] } }, "renew");
    const backlog = client.needBacklog;
    if (!ok || backlog !== true) {
      throw new Error("expired same lease id did not set needBacklog");
    }
    } finally {
      if (client) try { client.close(); } catch { /* ignore */ }
      fs.rmSync(dir, { recursive: true, force: true });
    }
  } else if (kind === "h3") {
    const { SeatGate } = await mod("lib/idle_gate.mjs");
    let calls = 0;
    const gate = new SeatGate({
      seat: "s", probe: async () => ({ state: "idle" }),
      dispatch: () => {
        calls += 1;
        if (calls === 1) return new Promise(() => {});
        return Promise.resolve({ ok: true, mode: "direct" });
      },
      timings: { pollIntervalMs: 1, idleSettleMs: 1, postPushCooldownMs: 0,
        queuedCooldownMs: 0, errorCooldownMs: 1, logIntervalMs: 1000,
        waitIdleTimeoutMs: 1000 },
      log: () => {},
    });
    gate.enqueue({ msg_id: "m1" });
    await waitFor(() => calls === 1);
    const orig = globalThis.setTimeout;
    let zero = 0;
    globalThis.setTimeout = (fn, ms, ...args) => {
      if ((Number(ms) || 0) === 0) zero += 1;
      return orig(fn, ms, ...args);
    };
    for (let i = 0; i < 20; i += 1) gate.enqueue({ msg_id: "p" + i });
    await new Promise((r) => orig(r, 30));
    globalThis.setTimeout = orig;
    gate.dispose();
    if (zero !== 0) throw new Error("inflight 0ms timers=" + zero);
  } else {
    throw new Error("unknown kind " + kind);
  }
  process.exit(0);
} catch (error) {
  process.stderr.write(String(error && error.stack || error) + "\n");
  process.exit(1);
}
`;

const TMP_DIRS = [];
after(() => { for (const dir of TMP_DIRS) {
  try { fs.rmSync(dir, { recursive: true, force: true }); } catch { /* ignore */ }
} });
function tmpDir(prefix) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  TMP_DIRS.push(dir);
  return dir;
}
function runChild(pluginDir, kind) {
  const dir = tmpDir("agy-mut-run-");
  const script = path.join(dir, "child.mjs");
  fs.writeFileSync(script, CHILD, "utf8");
  return spawnSync(process.execPath, [script, pluginDir, kind], {
    encoding: "utf8", timeout: 8000, cwd: dir,
  });
}
function mutateCopy(rel, oldText, newText) {
  const dir = tmpDir("agy-mut-copy-");
  const dest = path.join(dir, "plugin");
  fs.cpSync(PLUGIN_DIR, dest, { recursive: true });
  const target = path.join(dest, rel);
  const text = fs.readFileSync(target, "utf8");
  assert.ok(text.includes(oldText), `变异锚点缺失 ${rel}: ${oldText}`);
  fs.writeFileSync(target, text.replace(oldText, newText), "utf8");
  return dest;
}

test("V-2 变异自检：AGY openSse/H1/H3 基线绿且各真红变异必红", () => {
  for (const kind of ["openSse", "h1", "h3"]) {
    const base = runChild(PLUGIN_DIR, kind);
    assert.equal(base.status, 0, `基线失败 ${kind}: ${base.stderr}`);
  }
  const mutations = [
    ["openSse", "lib/config.mjs",
      "if (Number.isFinite(connectMs) && connectMs > 0) {", "if (false) {"],
    ["h1", "lib/cloud_sse.mjs",
      "if (prevLease && this.now() - prevLease.lastRenewAt > prevLease.ttlMs) this.needBacklog = true;",
      "if (false) this.needBacklog = true;"],
    ["h3", "lib/idle_gate.mjs",
      "if (this.disposed || this.inflight || this.timer !== null) return;",
      "if (this.disposed || this.timer !== null) return;"],
  ];
  for (const [kind, rel, oldText, newText] of mutations) {
    const mutated = mutateCopy(rel, oldText, newText);
    const r = runChild(mutated, kind);
    assert.notEqual(r.status, 0, `真红变异未翻红: ${kind} (${rel})`);
  }
});
