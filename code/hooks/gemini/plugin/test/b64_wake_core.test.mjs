import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { Readable } from "node:stream";
import {
  ack404Decision, dedupKey, normalizeWakeError, planConfigMigration, sleep, sseFrame,
} from "../lib/wake_core.mjs";
import { loadCloudConfig, requestJson, validateCloudConfig } from "../lib/config.mjs";
import { CloudClient } from "../lib/cloud.mjs";

const TOKEN = "c".repeat(64);
const MID = "00112233445566778899aabbccddeeff";

test("b64 wake_core: normalize flat/nested/non-json + 429 clamp", () => {
  const flat = normalizeWakeError(403, { ok: false, error: "lease_forbidden" }, {});
  assert.equal(flat.code, "lease_forbidden");
  assert.equal(flat.retryable, true);
  const nested = normalizeWakeError(429,
    { ok: false, error: { code: "too_many_streams", message: "x", retryable: true,
      hint: "h", details: { retry_after_ms: 7000 } } }, { "Retry-After": "2" });
  assert.equal(nested.retryAfterMs, 7000);
  assert.equal(normalizeWakeError(502, "<html>bad gateway</html>", {}).retryable, true);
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

test("b64 wake_core: Gemini v1 -> v2 keeps platform fields and backup", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b64-gemini-cfg-"));
  try {
    const file = path.join(dir, "gemini-wake-cloud.json");
    const exe = path.join(dir, "Gemini.exe");
    const v1 = { version: 1, url: "https://h.example", token: TOKEN, seat: "gemini-app@mqtt-agent",
      geminiExe: exe, chatTitle: "Chat T", fallbackToCurrentChat: true,
      strictBackground: true, waitIdle: false, waitIdleTimeoutS: 180, custom_keep: { b: 3 } };
    const raw = JSON.stringify(v1, null, 2);
    fs.writeFileSync(file, raw, "utf8");
    const loaded = loadCloudConfig(file);
    assert.equal(loaded.error, null);
    assert.equal(loaded.config.config_schema_version, 2);
    assert.equal(loaded.config.chatTitle, "Chat T");
    assert.equal(loaded.config.geminiExe, exe);
    assert.equal(loaded.config.fallbackToCurrentChat, true);
    assert.equal(loaded.config.strictBackground, true);
    assert.equal(loaded.config.waitIdle, false);
    assert.equal(loaded.config.custom_keep.b, 3);
    assert.equal(fs.readFileSync(`${file}.v1.bak`, "utf8"), raw);
    if (process.platform !== "win32") {
      assert.equal(fs.statSync(file).mode & 0o777, 0o600);
      assert.equal(fs.statSync(`${file}.v1.bak`).mode & 0o777, 0o600);
    }
    const migrated = JSON.parse(fs.readFileSync(file, "utf8"));
    assert.equal(migrated.config_schema_version, 2);
    assert.ok(Date.parse(migrated.migrated_at));
    assert.equal(migrated.chatTitle, "Chat T");
    const again = loadCloudConfig(file);
    assert.equal(again.error, null);
    assert.equal(fs.readFileSync(`${file}.v1.bak`, "utf8"), raw);
    assert.equal(validateCloudConfig(again.config).ok, true);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b64 wake_core: Gemini corrupt v2 and invalid ns fail-closed", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b64-gemini-bad-"));
  try {
    const file = path.join(dir, "gemini-wake-cloud.json");
    fs.writeFileSync(file, "{bad json", "utf8");
    assert.equal(loadCloudConfig(file).error, "config-bad-json");
    fs.writeFileSync(file, JSON.stringify({ version: 1, config_schema_version: 2,
      url: "https://h.example", token: TOKEN, seat: "gemini-app@Org/Team" }), "utf8");
    const r = loadCloudConfig(file);
    assert.equal(r.error, "config-invalid");
    assert.match(r.hint, /Org\/Team/);
    assert.equal(JSON.stringify(r).includes(TOKEN), false);
    assert.equal(fs.existsSync(`${file}.v1.bak`), false);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b64 wake_core: object dedup local fallback + abortable sleep", async () => {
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
});

test("b64 Gemini: real entry composite dedup (same msg_id diff origin + local fallback)", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b64-gemini-dedup-"));
  try {
    const delivered = [];
    const client = new CloudClient({
      config: { url: "https://h.example", token: TOKEN, machine: "m1",
        seat: "gemini-app@mqtt-agent", self_instance_id: "host-gemini" },
      dataDir: dir,
      deliverer: { async deliver(params) {
        delivered.push(params.msgId); return { ok: true, mode: "uia_silent" };
      } },
      transport: {
        async requestJson() {
          return { status: 200, body: { ok: true, acked: true }, headers: {} };
        },
        async openSse() { throw new Error("unused"); },
      },
      options: { deliverRetries: 0, ackRetries: 1 },
    });
    const base = { v: 1, kind: "message", ns: "mqtt-agent", seat: "gemini-app",
      from: "peer", from_ns: "mqtt-agent", body: "x", prompt: "p" };
    const ev = (extra) => ({ ...base, msg_id: MID, ...extra });
    assert.equal(await client._handleEvent(ev({ origin_instance: "inst-a" })), true);
    assert.equal(await client._handleEvent(ev({ origin_instance: "inst-b" })), true);
    assert.equal(await client._handleEvent(ev({})), true);
    assert.equal(delivered.length, 3);
    assert.equal(client._dedupId({ origin_instance: "inst-a", v: 2 }, MID), `inst-a:${MID}`);
    assert.equal(client._dedupId({ v: 1 }, MID), `host-gemini:${MID}`);
    assert.equal(await client._handleEvent(ev({})), true);
    assert.equal(await client._handleEvent(ev({ origin_instance: "inst-a" })), true);
    assert.equal(delivered.length, 3, "duplicate origin/local must not re-deliver");
    assert.ok(client.dedup.has(`host-gemini:${MID}`));
    await client.stop();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b64 Gemini: SSE 429 reads body details.retry_after_ms and maxes with Retry-After", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b64-gemini-429-"));
  try {
    let body = JSON.stringify({ ok: false, error: { code: "rate_limited",
      message: "x", retryable: true, hint: "h", details: { retry_after_ms: 120 } } });
    let headers = { "Retry-After": "5" };
    const sleeps = [];
    const client = new CloudClient({
      config: { url: "https://h.example", token: TOKEN, seat: "gemini-app@mqtt-agent" },
      dataDir: dir,
      transport: {
        async requestJson() { return { status: 200, body: {}, headers: {} }; },
        async openSse() {
          return { status: 429, headers, req: null, res: Readable.from([body]) };
        },
      },
      options: {},
    });
    client.leaseId = "a".repeat(32);
    client._sleep = async (ms) => { sleeps.push(ms); };
    assert.equal(await client._openStreamOnce(), "reconnect");
    assert.deepEqual(sleeps, [5000]);
    headers = {};
    assert.equal(await client._openStreamOnce(), "reconnect");
    assert.deepEqual(sleeps, [5000, 120]);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b64 Gemini: ack 404 tri-state (unknown_lease clears, message_not_found keeps)", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b64-gemini-ack404-"));
  try {
    const make = (code) => {
      const client = new CloudClient({
        config: { url: "https://h.example", token: TOKEN, seat: "gemini-app@mqtt-agent" },
        dataDir: dir,
        transport: {
          async requestJson() {
            return { status: 404, headers: {},
              body: { ok: false, error: { code, message: "x", retryable: false, hint: "h" } } };
          },
          async openSse() { throw new Error("unused"); },
        },
        options: { ackRetries: 1, ackBackoffMs: 5 },
      });
      client.leaseId = "a".repeat(32);
      return client;
    };
    const leaseFile = path.join(dir, "gemini-wake-lease.json");
    fs.writeFileSync(leaseFile, JSON.stringify({ v: 1, lease_id: "a".repeat(32) }));
    const clearClient = make("unknown_lease");
    const aborter = new AbortController();
    clearClient.abort = aborter;
    const ev = { msg_id: MID, kind: "message", seat: "gemini-app", ns: "mqtt-agent" };
    assert.equal(await clearClient._ack(ev), false);
    assert.equal(clearClient.leaseId, "");
    assert.equal(clearClient.pendingResync, true);
    assert.equal(aborter.signal.aborted, true);
    assert.equal(fs.existsSync(leaseFile), false);
    const keepClient = make("message_not_found");
    const keepAbort = new AbortController();
    keepClient.abort = keepAbort;
    assert.equal(await keepClient._ack(ev), true);
    assert.equal(keepClient.leaseId, "a".repeat(32));
    assert.equal(keepAbort.signal.aborted, false);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b64 Gemini: ack retry backoff prefers normalized retryAfterMs", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "b64-gemini-ackwait-"));
  try {
    let calls = 0;
    const sleeps = [];
    const client = new CloudClient({
      config: { url: "https://h.example", token: TOKEN, seat: "gemini-app@mqtt-agent" },
      dataDir: dir,
      transport: {
        async requestJson() {
          calls += 1;
          if (calls === 1) {
            return { status: 429, headers: {},
              body: { ok: false, error: { code: "rate_limited", message: "x",
                retryable: true, hint: "h", details: { retry_after_ms: 120 } } } };
          }
          return { status: 200, headers: {}, body: { ok: true, acked: true } };
        },
        async openSse() { throw new Error("unused"); },
      },
      options: { ackRetries: 3, ackBackoffMs: 5 },
    });
    client.leaseId = "a".repeat(32);
    client._sleep = async (ms) => { sleeps.push(ms); };
    const ev = { msg_id: MID, kind: "message", seat: "gemini-app", ns: "mqtt-agent" };
    assert.equal(await client._ack(ev), true);
    assert.deepEqual(sleeps, [120]);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b64 Gemini: requestJson returns headers for flat 429 Retry-After", async () => {
  const server = http.createServer((req, res) => {
    res.writeHead(429, { "Content-Type": "application/json", "Retry-After": "5" });
    res.end(JSON.stringify({ ok: false, error: "rate_limited" }));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  try {
    const res = await requestJson(`http://127.0.0.1:${server.address().port}/x`, {
      method: "POST", body: {},
    });
    assert.equal(res.headers["retry-after"], "5");
    const norm = normalizeWakeError(res.status, res.body ?? res.text, res.headers);
    assert.equal(norm.code, "rate_limited");
    assert.equal(norm.retryAfterMs, 5000);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});


test("b67 Gemini wake_core sseFrame: read_sync 合法/畸形均不投递不推进", () => {
  const ok = sseFrame({ event: "read_sync", frame_id: "e1-9",
    data: { ns: "mqtt-agent", seat: "gemini-app",
      items: [{ msg_id: MID, origin_instance: "inst-a" }] } });
  assert.equal(ok.valid, true);
  assert.equal(ok.deliver, false);
  assert.equal(ok.advance, false);
  assert.equal(ok.code, null);
  assert.equal(ok.blocking, false);
  assert.deepEqual(ok.readSync, { ns: "mqtt-agent", seat: "gemini-app",
    items: [{ msg_id: MID, origin_instance: "inst-a" }] });
  for (const data of [null, { ns: "mqtt-agent", seat: "gemini-app" },
    { ns: "", seat: "gemini-app", items: [] }]) {
    const bad = sseFrame({ event: "read_sync", data });
    assert.equal(bad.valid, false);
    assert.equal(bad.deliver, false);
    assert.equal(bad.advance, false);
    assert.equal(bad.code, "invalid_read_sync");
  }
});
