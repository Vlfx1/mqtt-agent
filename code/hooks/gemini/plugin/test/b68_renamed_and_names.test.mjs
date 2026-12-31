// 批68 T2：Gemini 插件 renamed/四元组/缓存名回归（独立测试，不改老测试文件）。
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { sseFrame } from "../lib/wake_core.mjs";
import {
  loadCloudConfig, validateCloudConfig, writeJsonAtomic,
} from "../lib/config.mjs";
import { CloudClient } from "../lib/cloud.mjs";

const TOKEN = "a".repeat(64);
const LEASE = "d".repeat(32);
const SEAT = "ag_1111@sp_2222";

function tmpDir(prefix) {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function rawConfig() {
  return {
    version: 1, config_schema_version: 2,
    url: "http://127.0.0.1:1", token: TOKEN, machine: "gemini-desktop",
    seat: SEAT,
    space_name: "旧空间", seat_name: "旧席",
    custom_top: { keep: true },
    waitIdle: true, waitIdleTimeoutS: 180,
  };
}

function newClient(dir, cfg) {
  return new CloudClient({
    config: cfg,
    dataDir: dir,
    cloudConfigFile: path.join(dir, "gemini-wake-cloud.json"),
    options: {
      requestTimeoutMs: 200, leaseBackoffBaseMs: 5, leaseBackoffMaxMs: 20,
      streamBackoffBaseMs: 5, streamBackoffMaxMs: 20,
    },
  });
}

test("b68 Gemini wake_core sseFrame: renamed 正/负向量", () => {
  const ok = sseFrame({ event: "renamed", data: {
    space_id: "sp_2222", space_name: "新空间", seat_id: "ag_1111", seat_name: "新席",
  }, frame_id: "" });
  assert.equal(ok.valid, true);
  assert.equal(ok.deliver, false);
  assert.equal(ok.advance, false);
  assert.equal(ok.renamed.space_id, "sp_2222");
  assert.equal(ok.renamed.seat_name, "新席");
  for (const bad of [
    { space_id: "sp_2222", space_name: "新空间", seat_id: "ag_1111" },
    { space_id: "sp_2222", space_name: "新空间", seat_name: "新席" },
    { space_id: "sp_2222", space_name: "新空间", id: "x" },
  ]) {
    assert.equal(sseFrame({ event: "renamed", data: bad, frame_id: "" }).code, "invalid_renamed");
  }
  assert.equal(sseFrame({ event: "renamed", data: {
    space_id: "sp_2222", space_name: "新空间", event_id: "e1-1",
  } }).code, "invalid_renamed");
  assert.equal(sseFrame({ event: "renamed", data: {
    space_id: "sp_2222", space_name: "新空间",
  }, frame_id: "e1-9" }).code, "invalid_renamed");
  assert.equal(sseFrame({ event: "renamed", data: "x" }).code, "bad_json");
});

test("b68 Gemini config: 保留 space_name/seat_name 与未知键", () => {
  const dir = tmpDir("b68-gemini-cfg-");
  try {
    const file = path.join(dir, "gemini-wake-cloud.json");
    const raw = rawConfig();
    raw.space_name = "中文空间";
    raw.seat_name = "中文席位";
    const checked = validateCloudConfig(raw);
    assert.equal(checked.ok, true);
    assert.equal(checked.config.seat, SEAT);
    assert.equal(checked.config.space_name, "中文空间");
    assert.equal(checked.config.seat_name, "中文席位");
    writeJsonAtomic(file, raw);
    const loaded = loadCloudConfig(file);
    assert.equal(loaded.error, null);
    assert.equal(loaded.config.space_name, "中文空间");
    assert.equal(loaded.config.seat_name, "中文席位");
    assert.deepEqual(loaded.config.custom_top, { keep: true });
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b68 Gemini lease 四元组: 刷新缓存名并原子回写（保留未知键/key 不变）", async () => {
  const dir = tmpDir("b68-gemini-lease-");
  try {
    const file = path.join(dir, "gemini-wake-cloud.json");
    const raw = rawConfig();
    writeJsonAtomic(file, raw);
    const cfg = validateCloudConfig(raw).config;
    const client = newClient(dir, cfg);
    client.http = {
      requestJson: async () => ({
        status: 200,
        headers: {},
        body: {
          ok: true, lease_id: LEASE, ttl_s: 120, heartbeat_s: 30,
          last_event_id: "e1-0",
          seats: [{ id: "ag_1111", ns: "sp_2222", seat_name: "租约席", space_name: "租约空间", state: "active" }],
        },
      }),
      openSse: async () => ({ status: 200, headers: {}, res: {} }),
    };
    const result = await client._leaseOnce();
    assert.equal(result, "ok");
    assert.equal(client.config.seat, SEAT, "不可变 seat key 不变");
    assert.equal(client.config.space_name, "租约空间");
    assert.equal(client.config.seat_name, "租约席");
    const disk = JSON.parse(fs.readFileSync(file, "utf8"));
    assert.equal(disk.seat, SEAT);
    assert.equal(disk.space_name, "租约空间");
    assert.equal(disk.seat_name, "租约席");
    assert.deepEqual(disk.custom_top, { keep: true });
    client._clearRenew();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b68 Gemini ready/renamed: 刷新缓存名、不推进游标、畸形忽略", () => {
  const dir = tmpDir("b68-gemini-renamed-");
  try {
    const file = path.join(dir, "gemini-wake-cloud.json");
    const raw = rawConfig();
    writeJsonAtomic(file, raw);
    const client = newClient(dir, validateCloudConfig(raw).config);
    client.cursor = "e1-5";
    const readyRes = client._onFrame({
      event: "ready",
      data: JSON.stringify({
        epoch: "e1", resync_required: false,
        seats: [{ id: "ag_1111", ns: "sp_2222", seat_name: "就绪席", space_name: "就绪空间", state: "active" }],
      }),
      id: "",
    }, { finish: () => {} });
    assert.equal(readyRes, false);
    assert.equal(client.config.seat_name, "就绪席");
    assert.equal(client.config.space_name, "就绪空间");
    assert.equal(client.cursor, "e1-5");

    client._onFrame({
      event: "renamed",
      data: JSON.stringify({
        space_id: "sp_2222", space_name: "改名空间", seat_id: "ag_1111", seat_name: "改名席",
      }),
      id: "",
    }, { finish: () => {} });
    assert.equal(client.config.space_name, "改名空间");
    assert.equal(client.config.seat_name, "改名席");
    assert.equal(client.cursor, "e1-5", "cursorless renamed 不推进游标");
    const disk = JSON.parse(fs.readFileSync(file, "utf8"));
    assert.equal(disk.seat_name, "改名席");
    assert.equal(disk.space_name, "改名空间");
    assert.deepEqual(disk.custom_top, { keep: true });

    client._onFrame({
      event: "renamed",
      data: JSON.stringify({ space_id: "sp_2222", space_name: "毒丸", kind: "message" }),
      id: "e1-9",
    }, { finish: () => {} });
    assert.equal(client.config.space_name, "改名空间");
    assert.equal(client.cursor, "e1-5");
    client._onFrame({
      event: "renamed",
      data: JSON.stringify({ space_id: "sp_2222", space_name: "带id行", seat_id: "ag_1111", seat_name: "带id席" }),
      id: "e1-9",
    }, { finish: () => {} });
    assert.equal(client.config.space_name, "改名空间", "带 SSE id 行的 renamed 忽略");
    assert.equal(client.config.seat_name, "改名席");
    client._clearRenew();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
