// 批68 T2：AGY 插件 renamed/四元组/缓存名/自动切绑名称回归（独立测试，不改 800L 老文件）。
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { sseFrame } from "../lib/wake_core.mjs";
import {
  loadCloudConfig, normalizeSeatEntry, validateCloudConfig, writeCloudConfigAtomic,
} from "../lib/config.mjs";
import { CloudClient } from "../lib/cloud_sse.mjs";
import { resolveAutoBindInput } from "../lib/seats.mjs";
import { runAutoBind } from "../lib/auto_bind.mjs";

const TOKEN = "a".repeat(64);
const LEASE = "c".repeat(32);
const KEY = "ag_1111@sp_2222";

function tmpDir(prefix) {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function makeConfig(extraSeats = {}) {
  return {
    version: 1, config_schema_version: 2,
    url: "http://127.0.0.1:1", token: TOKEN, machine: "m1",
    custom_top: { keep: true },
    seats: {
      [KEY]: {
        conversationId: "conv-1", waitIdle: true, waitIdleTimeoutS: 300,
        custom_entry: { keep: 1 },
      },
      ...extraSeats,
    },
  };
}

function newClient(file, cfg) {
  const client = new CloudClient({
    cloudConfigFile: file,
    dataDir: path.dirname(file),
    options: {
      heartbeatFallbackMs: 30000, reconnectBaseMs: 5, reconnectMaxMs: 20,
      sseIdleTimeoutMs: 100, requestTimeoutMs: 200,
    },
  });
  client.useConfig(validateCloudConfig(cfg).config);
  client.syncBacklog = async () => {};
  client.openStream = () => {};
  client.state = "connected";
  client.streamAbort = {};
  return client;
}

test("b68 AGY wake_core sseFrame: renamed 正/负向量", () => {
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
  for (const data of [
    { space_id: "sp_2222", space_name: "新空间", kind: "message" },
    { space_id: "sp_2222", space_name: "新空间", event_id: "e1-1" },
    { space_id: "sp_2222", space_name: "新空间", seat_id: "   " },
  ]) {
    assert.equal(sseFrame({ event: "renamed", data }).code, "invalid_renamed");
  }
  assert.equal(sseFrame({ event: "renamed", data: {
    space_id: "sp_2222", space_name: "新空间",
  }, frame_id: "e1-9" }).code, "invalid_renamed");
  assert.equal(sseFrame({ event: "renamed", data: "x" }).code, "bad_json");
});

test("b68 AGY config: 保留缓存名与未知键（含 load 往返）", () => {
  const dir = tmpDir("b68-agy-cfg-");
  try {
    const file = path.join(dir, "antigravity-wake-cloud.json");
    const raw = makeConfig();
    raw.seats[KEY].space_name = "中文空间";
    raw.seats[KEY].seat_name = "中文席位";
    const norm = normalizeSeatEntry(raw.seats[KEY]);
    assert.equal(norm.conversationId, "conv-1");
    assert.equal(norm.space_name, "中文空间");
    assert.equal(norm.seat_name, "中文席位");
    assert.deepEqual(norm.custom_entry, { keep: 1 });
    const checked = validateCloudConfig(raw);
    assert.equal(checked.ok, true);
    assert.equal(checked.config.seats[KEY].space_name, "中文空间");
    assert.equal(checked.config.seats[KEY].seat_name, "中文席位");
    writeCloudConfigAtomic(file, checked.config);
    const loaded = loadCloudConfig(file);
    assert.equal(loaded.error, null);
    assert.equal(loaded.config.seats[KEY].seat_name, "中文席位");
    assert.deepEqual(loaded.config.custom_top, { keep: true });
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b68 AGY lease/ready/renamed: 刷新缓存名、不推进游标/不重建门", () => {
  const dir = tmpDir("b68-agy-names-");
  try {
    const file = path.join(dir, "antigravity-wake-cloud.json");
    const client = newClient(file, makeConfig());
    const gateBefore = client.gates.get(KEY);
    const epochBefore = client.configEpoch;
    assert.equal(client.applyLease({
      status: 200,
      json: {
        ok: true, lease_id: LEASE, ttl_s: 120, heartbeat_s: 30,
        seats: [{ id: "ag_1111", ns: "sp_2222", seat_name: "租约席", space_name: "租约空间", state: "active" }],
      },
    }, "renew", [KEY]), true);
    assert.equal(client.config.seats[KEY].seat_name, "租约席");
    assert.equal(client.config.seats[KEY].space_name, "租约空间");

    client.onSseEvent({ event: "ready", data: JSON.stringify({
      epoch: "e1", resync_required: false,
      seats: [{ id: "ag_1111", ns: "sp_2222", seat_name: "就绪席", space_name: "就绪空间", state: "active" }],
    }) });
    assert.equal(client.config.seats[KEY].seat_name, "就绪席");

    client.lease.lastEventId = "e1-5";
    client.onSseEvent({ event: "renamed", data: JSON.stringify({
      space_id: "sp_2222", space_name: "改名空间", seat_id: "ag_1111", seat_name: "改名席",
    }) });
    assert.equal(client.config.seats[KEY].space_name, "改名空间");
    assert.equal(client.config.seats[KEY].seat_name, "改名席");
    assert.equal(client.lease.lastEventId, "e1-5");
    assert.equal(client.gates.get(KEY), gateBefore);
    assert.equal(client.configEpoch, epochBefore);
    const disk = JSON.parse(fs.readFileSync(file, "utf8"));
    assert.equal(disk.seats[KEY].seat_name, "改名席");
    assert.deepEqual(disk.seats[KEY].custom_entry, { keep: 1 });

    client.onSseEvent({ event: "renamed", data: JSON.stringify({
      space_id: "sp_2222", space_name: "毒丸", kind: "message",
    }) });
    assert.equal(client.config.seats[KEY].space_name, "改名空间");
    client.onSseEvent({ event: "renamed", id: "e1-9", data: JSON.stringify({
      space_id: "sp_2222", space_name: "带id行", seat_id: "ag_1111", seat_name: "带id席",
    }) });
    assert.equal(client.config.seats[KEY].space_name, "改名空间", "带 SSE id 行的 renamed 忽略");
    assert.equal(client.config.seats[KEY].seat_name, "改名席");
    client.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b68 AGY auto-bind: <space>/<seat> 经服务端归一为不可变 id 并暗存", async () => {
  const dir = tmpDir("b68-agy-bind-");
  try {
    const file = path.join(dir, "antigravity-wake-cloud.json");
    const cfg = makeConfig();
    delete cfg.seats[KEY];
    const client = newClient(file, cfg);
    const resolvedKey = "ag_3333@sp_4444";
    client.leaseRequest = async ({ seats }) => {
      assert.ok(seats.includes("新席@新空间"));
      return {
        status: 200,
        json: {
          ok: true, lease_id: LEASE, ttl_s: 120, heartbeat_s: 30,
          seats: [{ id: "ag_3333", ns: "sp_4444", seat_name: "新席", space_name: "新空间", state: "active" }],
        },
      };
    };
    const resolved = resolveAutoBindInput(client.config, {
      agent: "新空间/新席", conversationId: "conv-new",
    });
    assert.equal(resolved.ok, true);
    assert.equal(resolved.seatKey, "新席@新空间");
    await runAutoBind(client, {
      seatKey: resolved.seatKey, conversationId: resolved.conversationId,
      configEpoch: client.configEpoch,
    });
    assert.equal(client.config.seats[resolvedKey].conversationId, "conv-new");
    assert.equal(client.config.seats[resolvedKey].space_name, "新空间");
    assert.equal(client.config.seats[resolvedKey].seat_name, "新席");
    assert.equal(Object.hasOwn(client.config.seats, "新席@新空间"), false);
    const disk = JSON.parse(fs.readFileSync(file, "utf8"));
    assert.equal(disk.seats[resolvedKey].seat_name, "新席");

    const cfg2 = makeConfig({
      "ag_5555@sp_6666": {
        conversationId: "conv-old", waitIdle: true, waitIdleTimeoutS: 300,
        space_name: "缓存空间", seat_name: "缓存席",
      },
    });
    const local = resolveAutoBindInput(cfg2, { agent: "缓存空间/缓存席", conversationId: "conv-x" });
    assert.equal(local.seatKey, "ag_5555@sp_6666");
    client.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
