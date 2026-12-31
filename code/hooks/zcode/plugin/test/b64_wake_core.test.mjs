import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import {
  ack404Decision, dedupKey, normalizeWakeError, planConfigMigration, sleep,
} from "../lib/wake_core.mjs";
import {
  cloneConfig, loadCloudConfig, requestJson, validateCloudConfig,
} from "../lib/config.js";
import { CloudClient } from "../lib/cloud_sse.js";
import { makeClockChecker } from "../lib/wake_health.js";

const TOKEN = "a".repeat(64);
const MID = "0123456789abcdef0123456789abcdef";

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 3000, step = 10, label = "") {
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

test("b64 wake_core: normalize flat/nested/non-json + 429 clamp", () => {
  const flat = normalizeWakeError(409, { ok: false, error: "lease_conflict", seat: "s@n" }, {});
  assert.equal(flat.code, "lease_conflict");
  assert.equal(flat.retryable, true);
  assert.equal(flat.details.seat, "s@n");
  const nested = normalizeWakeError(429,
    { ok: false, error: { code: "too_many_streams", message: "x", retryable: true,
      hint: "h", details: { retry_after_ms: 7000 } } }, { "Retry-After": "2" });
  assert.equal(nested.code, "too_many_streams");
  assert.equal(nested.retryAfterMs, 7000);
  assert.equal(nested.details.retry_after_ms, 7000);
  const html = normalizeWakeError(502, "<html>bad gateway</html>", {});
  assert.equal(html.status, 502);
  assert.equal(html.retryable, true);
  assert.equal(normalizeWakeError(429, { ok: false, error: "rate_limited" },
    { "Retry-After": "999" }).retryAfterMs, 60000);
});

test("b64 wake_core: ack404 tri-state and composite dedup", () => {
  assert.equal(ack404Decision({ status: 404,
    body: { ok: false, error: { code: "message_not_found" } } }).clear_lease, false);
  assert.equal(ack404Decision({ status: 404,
    body: { ok: false, error: { code: "unknown_lease" } } }).clear_lease, true);
  const bare = ack404Decision(normalizeWakeError(404, "", {}));
  assert.equal(bare.clear_lease, false);
  assert.equal(bare.warn, true);
  assert.deepEqual(dedupKey("", MID, "local"), { valid: true, key: `local:${MID}` });
  assert.deepEqual(dedupKey("", MID, ""), { valid: false, key: "" });
  assert.equal(planConfigMigration({ seats: { "a@Org/Team": {} } }).ok, false);
  assert.equal(planConfigMigration({ config_schema_version: 3 }).ok, false);
});

test("b64 wake_core: config v1 -> v2 backup/atomic/idempotent + round-trip", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b64-zcode-cfg-"));
  try {
    const file = path.join(dir, "zcode-wake-cloud.json");
    const v1 = { version: 1, url: "https://h.example", token: TOKEN, machine: "m1",
      seats: { "s1@ns": { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 120 } },
      custom_keep: { a: 1 } };
    const raw = JSON.stringify(v1, null, 2);
    fs.writeFileSync(file, raw, "utf8");
    const loaded = loadCloudConfig(file);
    assert.equal(loaded.error, null);
    assert.equal(loaded.config.config_schema_version, 2);
    assert.equal(loaded.config.machine, "m1");
    assert.equal(loaded.config.seats["s1@ns"].sessionId, "sess1");
    assert.equal(loaded.config.custom_keep.a, 1);
    assert.equal(fs.readFileSync(`${file}.v1.bak`, "utf8"), raw);
    if (process.platform !== "win32") {
      assert.equal(fs.statSync(file).mode & 0o777, 0o600);
      assert.equal(fs.statSync(`${file}.v1.bak`).mode & 0o777, 0o600);
    }
    const migrated = JSON.parse(fs.readFileSync(file, "utf8"));
    assert.equal(migrated.config_schema_version, 2);
    assert.ok(Date.parse(migrated.migrated_at));
    assert.equal(migrated.custom_keep.a, 1);
    const again = loadCloudConfig(file);
    assert.equal(again.error, null);
    assert.equal(fs.readFileSync(`${file}.v1.bak`, "utf8"), raw);
    const cloned = cloneConfig(again.config);
    assert.equal(cloned.config_schema_version, 2);
    assert.equal(cloned.custom_keep.a, 1);
    assert.equal(validateCloudConfig(cloned).ok, true);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b64 wake_core: corrupt v2 and invalid ns fail-closed without token leak", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b64-zcode-bad-"));
  try {
    const file = path.join(dir, "zcode-wake-cloud.json");
    fs.writeFileSync(file, "{bad json", "utf8");
    assert.equal(loadCloudConfig(file).error, "config-bad-json");
    fs.writeFileSync(file, JSON.stringify({ version: 1, config_schema_version: 2,
      url: "https://h.example", token: TOKEN,
      seats: { "s1@Org/Team": { sessionId: "s" } } }), "utf8");
    const r = loadCloudConfig(file);
    assert.equal(r.error, "config-invalid");
    assert.match(r.hint, /Org\/Team/);
    assert.equal(JSON.stringify(r).includes(TOKEN), false);
    assert.equal(fs.existsSync(`${file}.v1.bak`), false);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b64 wake_core: object dedup local fallback + abortable sleep + clockJump checker", async () => {
  assert.deepEqual(dedupKey({ msg_id: MID }, "local"), { valid: true, key: `local:${MID}` });
  assert.deepEqual(dedupKey({ msg_id: MID }, { localInstanceId: "host-a" }),
    { valid: true, key: `host-a:${MID}` });
  assert.deepEqual(dedupKey({ origin_instance: "inst-a", msg_id: MID }),
    { valid: true, key: `inst-a:${MID}` });
  assert.equal(dedupKey({}, "local").valid, false);
  const ctl = new AbortController();
  const pending = sleep(30000, ctl.signal).then(() => "ok", (err) => err.name);
  ctl.abort();
  assert.equal(await pending, "AbortError");
  let wall = 1000; let mono = 100;
  const check = makeClockChecker({ now: () => wall, monoNow: () => mono, thresholdMs: 1000 });
  wall += 100; mono += 100;
  assert.equal(check(), false);
  wall += 5000; mono += 10;
  assert.equal(check(), true);
});

test("b64 ZCode: real entry composite dedup (same msg_id diff origin + local fallback)", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b64-zcode-dedup-"));
  try {
    const delivered = [];
    const client = new CloudClient({
      ctx: {}, bridgeToken: "", cloudConfigFile: path.join(dir, "c.json"),
      options: { pollIntervalMs: 5, idleSettleMs: 5, postPushCooldownMs: 0,
        queuedCooldownMs: 0, errorCooldownMs: 5 },
      probe: async () => ({ state: "idle" }), log: () => {},
    });
    client.useConfig({
      version: 1, config_schema_version: 2, url: "http://127.0.0.1:1",
      token: TOKEN, machine: "m1", self_instance_id: "host-zcode",
      seats: { "s1@ns": { sessionId: "conv-1", waitIdle: false } },
    });
    client.deliver = async (seatKey, batch) => {
      delivered.push(...batch.map((it) => it._dedup_key));
      return { ok: true, mode: "direct", ackItems: [] };
    };
    const base = { ns: "ns", seat: "s1", kind: "message", prompt: "x" };
    client.onWakeEvent({ ...base, msg_id: MID, origin_instance: "inst-a" }, "message");
    client.onWakeEvent({ ...base, msg_id: MID, origin_instance: "inst-b" }, "message");
    client.onWakeEvent({ ...base, msg_id: MID }, "message");
    client.onWakeEvent({ ...base, msg_id: MID }, "message");
    await waitFor(() => delivered.length >= 3, 2000, 10, "composite dedup delivered");
    assert.deepEqual(delivered.sort(), [`host-zcode:${MID}`, `inst-a:${MID}`, `inst-b:${MID}`].sort());
    const gate = client.gates.get("s1@ns");
    assert.ok(gate.seen.has(`inst-a:${MID}`) && gate.seen.has(`inst-b:${MID}`));
    assert.ok(gate.seen.has(`host-zcode:${MID}`));
    client.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b64 ZCode: requestJson returns headers for flat 429 Retry-After", async () => {
  const server = http.createServer((req, res) => {
    res.writeHead(429, { "Content-Type": "application/json", "Retry-After": "5" });
    res.end(JSON.stringify({ ok: false, error: "rate_limited" }));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  try {
    const res = await requestJson(`http://127.0.0.1:${server.address().port}/x`, {
      method: "POST", headers: {}, body: {},
    });
    assert.equal(res.headers["retry-after"], "5");
    const norm = normalizeWakeError(res.status, res.json ?? res.text, res.headers);
    assert.equal(norm.code, "rate_limited");
    assert.equal(norm.retryAfterMs, 5000);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});
