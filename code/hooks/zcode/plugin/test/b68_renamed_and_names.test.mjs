// 批68 T2：ZCode 插件 renamed/四元组/缓存名/自动切绑名称回归（独立测试，不改 796L/800L 老文件）。
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { sseFrame } from "../lib/wake_core.mjs";
import {
  cloneConfig, loadCloudConfig, normalizeSeatEntry, validateCloudConfig,
  writeCloudConfigAtomic,
} from "../lib/config.js";
import { CloudClient } from "../lib/cloud_sse.js";
import { normalizeAutoBindInput, resolveAutoSeatKey } from "../lib/seats.js";

const TOKEN = "a".repeat(64);
const LEASE = "b".repeat(32);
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
        sessionId: "sess-1", waitIdle: true, waitIdleTimeoutS: 300,
        custom_entry: { keep: 1 },
      },
      ...extraSeats,
    },
  };
}

function newClient(file, cfg) {
  const client = new CloudClient({
    cloudConfigFile: file,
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

test("b68 ZCode wake_core sseFrame: renamed 正/负向量与 bad_json 顺序", () => {
  const space = sseFrame({ event: "renamed", data: {
    space_id: "sp_2222", space_name: "新空间",
  }, frame_id: "" });
  assert.equal(space.valid, true);
  assert.equal(space.deliver, false);
  assert.equal(space.advance, false);
  assert.equal(space.code, null);
  assert.equal(space.renamed.space_id, "sp_2222");
  assert.equal(space.renamed.space_name, "新空间");

  const seat = sseFrame({ event: "renamed", data: {
    space_id: "sp_2222", space_name: "新空间", seat_id: "ag_1111", seat_name: "新席",
  }, frame_id: "" });
  assert.equal(seat.valid, true);
  assert.equal(seat.advance, false, "renamed 绝不推进游标");
  assert.equal(seat.renamed.seat_id, "ag_1111");
  assert.equal(seat.renamed.seat_name, "新席");

  for (const data of [
    null, { space_id: "sp_2222" }, { space_name: "新空间" },
    { space_id: "   ", space_name: "新空间" },
    { space_id: "sp_2222", space_name: "新空间", event_id: "e1-1" },
    { space_id: "sp_2222", space_name: "新空间", kind: "message" },
    { space_id: "sp_2222", space_name: "新空间", id: "x" },
    { space_id: "sp_2222", space_name: "新空间", seat_id: "ag_1111" },
    { space_id: "sp_2222", space_name: "新空间", seat_name: "新席" },
    { space_id: "sp_2222", space_name: "新空间", seat_id: "   ", seat_name: "新席" },
    { space_id: "sp_2222", space_name: "新空间", seat_id: "ag_1111", seat_name: 123 },
  ]) {
    const r = sseFrame({ event: "renamed", data, frame_id: "" });
    assert.equal(r.valid, false);
    assert.equal(r.deliver, false);
    assert.equal(r.advance, false);
    assert.equal(r.code, "invalid_renamed");
  }
  const framed = sseFrame({ event: "renamed", data: {
    space_id: "sp_2222", space_name: "新空间",
  }, frame_id: "e1-9" });
  assert.equal(framed.valid, false);
  assert.equal(framed.code, "invalid_renamed");
  assert.equal(sseFrame({ event: "renamed", data: "str" }).code, "bad_json");
});

test("b68 ZCode config: 保留 space_name/seat_name 与未知键（含 load 往返）", () => {
  const dir = tmpDir("b68-zcode-cfg-");
  try {
    const file = path.join(dir, "zcode-wake-cloud.json");
    const raw = makeConfig();
    raw.seats[KEY].space_name = "中文空间";
    raw.seats[KEY].seat_name = "中文席位";
    const norm = normalizeSeatEntry(raw.seats[KEY]);
    assert.equal(norm.space_name, "中文空间");
    assert.equal(norm.seat_name, "中文席位");
    assert.deepEqual(norm.custom_entry, { keep: 1 });
    const checked = validateCloudConfig(raw);
    assert.equal(checked.ok, true);
    assert.equal(checked.config.seats[KEY].space_name, "中文空间");
    assert.equal(checked.config.seats[KEY].seat_name, "中文席位");
    assert.deepEqual(checked.config.custom_top, { keep: true });
    writeCloudConfigAtomic(file, checked.config);
    const loaded = loadCloudConfig(file);
    assert.equal(loaded.error, null);
    assert.equal(loaded.config.seats[KEY].space_name, "中文空间");
    assert.equal(loaded.config.seats[KEY].seat_name, "中文席位");
    assert.deepEqual(loaded.config.seats[KEY].custom_entry, { keep: 1 });
    assert.deepEqual(loaded.config.custom_top, { keep: true });
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("b68 ZCode lease/ready/renamed: 刷新缓存名、持久化、不推进游标/不重置门", () => {
  const dir = tmpDir("b68-zcode-names-");
  try {
    const file = path.join(dir, "zcode-wake-cloud.json");
    const client = newClient(file, makeConfig());
    const gateBefore = client.gates.get(KEY);
    const epochBefore = client.configEpoch;
    const lease = {
      status: 200,
      json: {
        ok: true, lease_id: LEASE, ttl_s: 120, heartbeat_s: 30,
        seats: [{ id: "ag_1111", ns: "sp_2222", seat_name: "租约席", space_name: "租约空间", state: "active" }],
      },
    };
    assert.equal(client.applyLease(lease, "renew", [KEY]), true);
    assert.equal(client.config.seats[KEY].seat_name, "租约席");
    assert.equal(client.config.seats[KEY].space_name, "租约空间");
    let disk = JSON.parse(fs.readFileSync(file, "utf8"));
    assert.equal(disk.seats[KEY].seat_name, "租约席");
    assert.deepEqual(disk.seats[KEY].custom_entry, { keep: 1 });
    assert.deepEqual(disk.custom_top, { keep: true });

    client.onSseEvent({ event: "ready", data: JSON.stringify({
      epoch: "e1", resync_required: false,
      seats: [{ id: "ag_1111", ns: "sp_2222", seat_name: "就绪席", space_name: "就绪空间", state: "active" }],
    }) });
    assert.equal(client.config.seats[KEY].seat_name, "就绪席");
    assert.equal(client.config.seats[KEY].space_name, "就绪空间");

    client.lease.lastEventId = "e1-5";
    client.onSseEvent({ event: "renamed", data: JSON.stringify({
      space_id: "sp_2222", space_name: "改名空间", seat_id: "ag_1111", seat_name: "改名席",
    }) });
    assert.equal(client.config.seats[KEY].space_name, "改名空间");
    assert.equal(client.config.seats[KEY].seat_name, "改名席");
    assert.equal(client.lease.lastEventId, "e1-5", "cursorless renamed 不推进游标");
    assert.equal(client.gates.get(KEY), gateBefore, "renamed 不重建 SeatGate");
    assert.equal(client.configEpoch, epochBefore, "renamed 不触发 useConfig/configEpoch");
    assert.equal(client.seatsState.get(KEY), "active");
    disk = JSON.parse(fs.readFileSync(file, "utf8"));
    assert.equal(disk.seats[KEY].seat_name, "改名席");

    client.onSseEvent({ event: "renamed", data: JSON.stringify({
      space_id: "sp_2222", space_name: "毒丸", event_id: "e1-9",
    }) });
    assert.equal(client.config.seats[KEY].space_name, "改名空间", "带 event_id 的畸形 renamed 忽略");
    assert.equal(client.lease.lastEventId, "e1-5");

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

test("b68 ZCode auto-bind: <space>/<seat> 经服务端归一为不可变 id 并暗存", async () => {
  const dir = tmpDir("b68-zcode-bind-");
  try {
    const file = path.join(dir, "zcode-wake-cloud.json");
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
    const input = normalizeAutoBindInput({ agent: "新空间/新席", sessionId: "sess-new" }, client.config);
    assert.equal(input.skipped, false);
    assert.equal(input.provisional, true);
    assert.equal(input.seatKey, "新席@新空间");
    await client.processAutoBind({ ...input, configEpoch: client.configEpoch });
    assert.equal(client.config.seats[resolvedKey].sessionId, "sess-new");
    assert.equal(client.config.seats[resolvedKey].space_name, "新空间");
    assert.equal(client.config.seats[resolvedKey].seat_name, "新席");
    assert.equal(Object.hasOwn(client.config.seats, "新席@新空间"), false);
    const disk = JSON.parse(fs.readFileSync(file, "utf8"));
    assert.equal(disk.seats[resolvedKey].seat_name, "新席");
    assert.equal(disk.seats[resolvedKey].space_name, "新空间");

    const cfg2 = makeConfig({
      "ag_5555@sp_6666": {
        sessionId: "sess-old", waitIdle: true, waitIdleTimeoutS: 300,
        space_name: "缓存空间", seat_name: "缓存席",
      },
    });
    const local = resolveAutoSeatKey(cfg2, { agent: "缓存空间/缓存席" });
    assert.equal(local, "ag_5555@sp_6666", "命中缓存名直接复用不可变 key");
    assert.equal(resolveAutoSeatKey(cfg2, { seat: "缓存空间/缓存席" }), "ag_5555@sp_6666",
      "seat 入参同样支持 <space>/<seat> 名称切绑");
    const cfgSeat = makeConfig();
    delete cfgSeat.seats[KEY];
    const bySeat = normalizeAutoBindInput({ seat: "新空间/新席", sessionId: "sess-seat" }, cfgSeat);
    assert.equal(bySeat.skipped, false);
    assert.equal(bySeat.provisional, true);
    assert.equal(bySeat.seatKey, "新席@新空间");
    client.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
