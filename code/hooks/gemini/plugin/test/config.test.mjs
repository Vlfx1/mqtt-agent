// b57 T1：config.mjs 单测（路径解析/配置校验/原子写/脱敏/租约快照）。
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  CLOUD_CONFIG_FILE, ConfigError, clearLeaseRecord, endpoint, loadCloudConfig,
  loadLeaseRecord, normalizeBaseUrl, parseSeat, pidAlive, redactObject,
  redactSecrets, resolveCloudConfigFile, resolveStateDir, tokenId,
  validateCloudConfig, writeJsonAtomic, writeLeaseRecordAtomic,
} from "../lib/config.mjs";

const TOKEN = "0123456789abcdef".repeat(4);

function tmpdir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), "b57-config-"));
}

test("normalizeBaseUrl：http(s)/去尾斜杠/拒绝非法形态", () => {
  assert.equal(normalizeBaseUrl("https://h.example/mqtt-agent/"), "https://h.example/mqtt-agent");
  assert.equal(normalizeBaseUrl("http://127.0.0.1:8080"), "http://127.0.0.1:8080");
  for (const bad of ["ftp://h", "h.example", "https://u:p@h/x",
    "https://h/x?y=1", "https://h/x#f", ""]) {
    assert.throws(() => normalizeBaseUrl(bad), (e) => e instanceof ConfigError, bad);
  }
});

test("parseSeat：<id>@<ns> 合法性与非法形态", () => {
  assert.deepEqual(parseSeat("gemini-app@mqtt-agent"),
    { id: "gemini-app", ns: "mqtt-agent", ref: "gemini-app@mqtt-agent" });
  assert.equal(parseSeat("a.b@x/y").ns, "x/y");
  assert.equal(parseSeat("a@b@c").ns, "b@c", "按首个 @ 切分（与云端 _parse_seat 一致）");
  const bad = ["", "noat", "@ns", "id@", "ID@ns", "id@a b", "id@+",
    "id@a//b", "id@/x", "id@x/", "id@a/../b"];
  for (const value of bad) {
    assert.throws(() => parseSeat(value), (e) => e instanceof ConfigError, value);
  }
});

test("validateCloudConfig：默认值与 seat/seats 双形态兼容", () => {
  const base = { url: "https://h.example/mqtt-agent", token: TOKEN, seat: "gemini-app@mqtt-agent" };
  const ok = validateCloudConfig({ ...base });
  assert.equal(ok.ok, true);
  assert.equal(ok.config.waitIdle, true);
  assert.equal(ok.config.fallbackToCurrentChat, false);
  assert.equal(ok.config.strictBackground, false);
  assert.equal(ok.config.waitIdleTimeoutS, 180);
  assert.equal(ok.config.seatId, "gemini-app");
  assert.equal(ok.config.namespace, "mqtt-agent");
  const seatsForm = validateCloudConfig({ url: base.url, token: TOKEN, seats: { "x1@ns1": {} } });
  assert.equal(seatsForm.ok, true);
  assert.equal(seatsForm.config.seat, "x1@ns1");
});

test("validateCloudConfig：非法字段逐项拒绝且错误码稳定", () => {
  const base = { url: "https://h.example", token: TOKEN, seat: "a@b" };
  const cases = [
    [{ ...base, version: 2 }, "config-version"],
    [{ ...base, token: "zz" }, "config-token"],
    [{ ...base, machine: "bad machine" }, "config-machine"],
    [{ ...base, seat: "" }, "invalid-seat"],
    [{ ...base, geminiExe: "relative/x.exe" }, "config-exe"],
    [{ ...base, chatTitle: "x".repeat(201) }, "config-chat"],
    [{ ...base, waitIdleTimeoutS: 4 }, "config-wait"],
    [{ ...base, waitIdleTimeoutS: 9999 }, "config-wait"],
  ];
  for (const [obj, code] of cases) {
    const r = validateCloudConfig(obj);
    assert.equal(r.ok, false, code);
    assert.equal(r.error, code);
  }
  const abs = path.resolve("Gemini", "Gemini.exe");
  const withExe = validateCloudConfig({ ...base, geminiExe: abs });
  assert.equal(withExe.ok, true);
  assert.equal(withExe.config.geminiExe, abs);
});

test("writeJsonAtomic/loadCloudConfig：原子写落单文件与损坏识别", () => {
  const dir = tmpdir();
  try {
    const file = path.join(dir, "nested", CLOUD_CONFIG_FILE);
    assert.equal(loadCloudConfig(file).exists, false);
    writeJsonAtomic(file, { version: 1, config_schema_version: 2, url: "https://h.example", token: TOKEN, seat: "a@b" });
    const loaded = loadCloudConfig(file);
    assert.equal(loaded.error, null);
    assert.equal(loaded.config.seat, "a@b");
    assert.deepEqual(fs.readdirSync(path.dirname(file)), [CLOUD_CONFIG_FILE]);
    fs.writeFileSync(file, "{bad json");
    assert.equal(loadCloudConfig(file).error, "config-bad-json");
    fs.writeFileSync(file, JSON.stringify({ url: "ftp://x", token: TOKEN, seat: "a@b" }));
    assert.equal(loadCloudConfig(file).error, "invalid-url");
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("resolveStateDir/resolveCloudConfigFile：覆盖优先级", () => {
  const dir = path.resolve("state-x");
  assert.equal(resolveStateDir({ dataDir: dir }), dir);
  assert.equal(resolveStateDir({ env: { GEMINI_WAKE_HOME: dir } }), dir);
  const home = path.resolve("home-y");
  assert.equal(resolveStateDir({ env: { USERPROFILE: home } }),
    path.join(home, ".mqtt-agent"));
  assert.equal(resolveCloudConfigFile({ dataDir: dir }),
    path.join(dir, CLOUD_CONFIG_FILE));
});

test("pidAlive/redactSecrets/redactObject/tokenId", () => {
  assert.equal(pidAlive(process.pid), true);
  assert.equal(pidAlive(0), false);
  assert.equal(pidAlive(-1), false);
  assert.equal(pidAlive(1.5), false);
  const other = "f".repeat(64);
  const out = redactSecrets(`token=${TOKEN} other=${other}`, [TOKEN]);
  assert.ok(!out.includes(TOKEN));
  assert.ok(!out.includes(other));
  assert.ok(out.includes("[redacted]"));
  const nested = redactObject({ a: [TOKEN], b: { c: TOKEN } }, [TOKEN]);
  assert.ok(!JSON.stringify(nested).includes(TOKEN));
  assert.match(tokenId(TOKEN), /^[0-9a-f]{8}$/);
});

test("租约快照：形状校验与按 lease_id 条件清理", () => {
  const dir = tmpdir();
  try {
    const file = path.join(dir, "gemini-wake-lease.json");
    const leaseId = "a".repeat(32);
    assert.equal(loadLeaseRecord(file), null);
    writeLeaseRecordAtomic(file, {
      lease_id: leaseId, url: "https://h", token_id: "0123abcd",
      pid: process.pid, updated_at: "t",
    });
    assert.equal(loadLeaseRecord(file).lease_id, leaseId);
    fs.writeFileSync(file, JSON.stringify({
      v: 1, lease_id: "short", url: "https://h", token_id: "0123abcd", pid: 1,
    }));
    assert.equal(loadLeaseRecord(file), null);
    writeLeaseRecordAtomic(file, {
      lease_id: leaseId, url: "https://h", token_id: "0123abcd", pid: process.pid,
    });
    assert.equal(clearLeaseRecord(file, "b".repeat(32)), false);
    assert.ok(fs.existsSync(file));
    assert.equal(clearLeaseRecord(file, leaseId), true);
    assert.equal(fs.existsSync(file), false);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("endpoint：基址去尾斜杠后拼接", () => {
  assert.equal(endpoint("https://h/base/", "/mcp/wake/lease"), "https://h/base/mcp/wake/lease");
  assert.equal(endpoint("https://h/base", "mcp/wake/lease"), "https://h/base/mcp/wake/lease");
});
