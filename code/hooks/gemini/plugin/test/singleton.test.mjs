// b57 T1：singleton.mjs 单测（命名管道单实例/stub rc=2 容忍/路径证据/更新接力/硬超时）。
import { test } from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import path from "node:path";
import { EventEmitter } from "node:events";
import {
  A11Y_FLAG, EMPTY_CONFIRM_MS, FAST_POLL_INTERVAL_MS, SingleInstanceLock,
  findMainPids, parseCimJson, pipeNameFor, pipePathFor, runCompanion, withTimeout,
} from "../lib/singleton.mjs";

function fakeSpawn(records) {
  return (cmd, args, opts) => {
    records.push({ cmd, args, opts });
    const child = new EventEmitter();
    setImmediate(() => child.emit("exit", 2, null));
    return child;
  };
}

test("pipeNameFor/pipePathFor：稳定哈希与平台路径", () => {
  const name = pipeNameFor("salt-key");
  assert.match(name, /^mqtt-agent-gemini-wake-[0-9a-f]{12}$/);
  assert.equal(pipeNameFor("salt-key"), name);
  assert.notEqual(pipeNameFor("other"), name);
  const p = pipePathFor("salt-key");
  if (process.platform === "win32") {
    assert.ok(p.startsWith("\\\\.\\pipe\\"));
    assert.ok(p.endsWith(name));
  } else {
    assert.ok(p.endsWith(`${name}.sock`));
  }
});

test("SingleInstanceLock：第二实例被拒，释放后可再取", async () => {
  const key = `it-${crypto.randomBytes(6).toString("hex")}`;
  const a = new SingleInstanceLock(key);
  const b = new SingleInstanceLock(key);
  try {
    assert.equal(await a.acquire(), true);
    assert.equal(await a.acquire(), true);
    assert.equal(await b.acquire(), false);
    await a.release();
    assert.equal(await b.acquire(), true);
    await b.release();
    assert.equal(await a.acquire(), true);
  } finally {
    await a.release();
    await b.release();
  }
});

test("findMainPids：必须有路径证据；排除 --type=/自身/stub/异根/空证据", () => {
  const root = path.resolve("Google", "Gemini");
  const stub = path.join(root, "Gemini.exe");
  const main = path.join(root, "app-1.29.3", "Gemini.exe");
  const rows = [
    { pid: 101, commandLine: stub },
    { pid: 102, commandLine: main },
    { pid: 103, commandLine: `${main} --type=renderer` },
    { pid: process.pid, commandLine: main },
    { pid: 104, commandLine: "" },
    { ProcessId: 105, CommandLine: path.join(path.resolve("other"), "app-2", "Gemini.exe") },
    { pid: 106, executablePath: path.join(root, "app-9.9", "Gemini.exe") },
  ];
  assert.deepEqual(findMainPids(rows, { exeRoot: root }), [102, 106]);
  assert.deepEqual(findMainPids(rows, { exeRoot: root, requireAppPath: false }),
    [101, 102, 106]);
});

test("parseCimJson：BOM/单对象/数组/空与坏 JSON/ExecutablePath", () => {
  assert.deepEqual(parseCimJson("\uFEFF{\"ProcessId\":7,\"CommandLine\":\"x\"}"),
    [{ pid: 7, commandLine: "x", executablePath: "" }]);
  assert.deepEqual(parseCimJson(JSON.stringify([
    { ProcessId: 1, CommandLine: "a", ExecutablePath: "C:/a.exe" },
    { ProcessId: 2, CommandLine: "b" },
  ])), [
    { pid: 1, commandLine: "a", executablePath: "C:/a.exe" },
    { pid: 2, commandLine: "b", executablePath: "" },
  ]);
  assert.deepEqual(parseCimJson(""), []);
  assert.deepEqual(parseCimJson("not-json"), []);
  assert.deepEqual(parseCimJson(JSON.stringify({ ProcessId: "x" })), []);
});

test("runCompanion：容忍 stub rc=2，更新接力触发 onPidChange，真退出上报", async () => {
  const clock = { t: 0 };
  const spawns = [];
  const exePath = path.resolve("Google", "Gemini", "Gemini.exe");
  const root = path.dirname(exePath);
  const row = (pid, dirName) => ({ pid, commandLine: path.join(root, dirName, "Gemini.exe") });
  const sequence = [
    [], [row(2101, "")], [row(2102, "app-1.0.0")], [row(2102, "app-1.0.0")],
    [], [], [row(2200, "app-1.0.1")], [row(2200, "app-1.0.1")],
    [], [], [], [], [], [], [], [], [], [], [], [], [], [],
  ];
  let index = 0;
  const events = [];
  const result = await runCompanion({
    exePath,
    spawnImpl: fakeSpawn(spawns),
    listProcesses: async () => sequence[Math.min(index++, sequence.length - 1)],
    pollIntervalMs: 20,
    fastPollIntervalMs: 10,
    emptyConfirmMs: 120,
    launchTimeoutMs: 5000,
    offlineTimeoutMs: 300,
    now: () => clock.t,
    sleep: async (ms) => { clock.t += ms; },
    onReady: async (pids) => events.push({ type: "ready", pids }),
    onPidChange: async (pids) => events.push({ type: "pidchange", pids }),
    onExit: async (info) => events.push({ type: "exit", ...info }),
    log: () => {},
  });
  assert.equal(spawns.length, 1);
  assert.equal(spawns[0].args[0], A11Y_FLAG);
  assert.equal(spawns[0].opts.windowsHide, true);
  assert.equal(result.reason, "gemini_exit");
  const ready = events.filter((item) => item.type === "ready");
  assert.equal(ready.length, 1, "onReady 只应首次触发");
  assert.deepEqual(ready[0].pids, [2102], "顶层 stub 不计入主进程");
  const changed = events.filter((item) => item.type === "pidchange");
  assert.equal(changed.length, 1, "Squirrel 更新接力必须触发一次 onPidChange");
  assert.deepEqual(changed[0].pids, [2200]);
  const exits = events.filter((item) => item.type === "exit");
  assert.equal(exits.length, 1);
  assert.equal(exits[0].reason, "gemini_exit");
  assert.ok(exits[0].mainPids.includes(2200), "更新接力后必须跟踪新主进程");
});

test("runCompanion：abort 立即退场并触发 onExit(companion_stop)", async () => {
  const exePath = path.resolve("Google", "Gemini", "Gemini.exe");
  const root = path.dirname(exePath);
  const controller = new AbortController();
  const exits = [];
  const spawns = [];
  const result = await runCompanion({
    exePath,
    spawnImpl: fakeSpawn(spawns),
    listProcesses: async () => [{ pid: 2301,
      commandLine: path.join(root, "app-2.0.0", "Gemini.exe") }],
    pollIntervalMs: 5,
    offlineTimeoutMs: 300,
    now: () => Date.now(),
    sleep: (ms) => new Promise((resolve) => setTimeout(resolve, Math.min(ms, 5))),
    onReady: async () => { controller.abort(); },
    onExit: async (info) => exits.push(info),
    signal: controller.signal,
    log: () => {},
  });
  assert.equal(result.reason, "companion_stop");
  assert.equal(exits.length, 1);
  assert.equal(exits[0].reason, "companion_stop");
});

test("runCompanion：等待主进程超时抛 launch_timeout", async () => {
  const clock = { t: 0 };
  await assert.rejects(runCompanion({
    exePath: path.resolve("Google", "Gemini", "Gemini.exe"),
    spawnImpl: fakeSpawn([]),
    listProcesses: async () => [],
    launchTimeoutMs: 500,
    offlineTimeoutMs: 100,
    now: () => clock.t,
    sleep: async (ms) => { clock.t += ms; },
    log: () => {},
  }), (error) => error && error.code === "launch_timeout");
});

test("runCompanion：相对路径 exe 拒绝启动", async () => {
  await assert.rejects(runCompanion({
    exePath: "Gemini.exe", listProcesses: async () => [],
  }), (error) => error && error.code === "bad_exe");
});

test("onExit 抛错不阻断退场（offline 失败不挂死）", async () => {
  const clock = { t: 0 };
  const exePath = path.resolve("Google", "Gemini", "Gemini.exe");
  const root = path.dirname(exePath);
  let calls = 0;
  const result = await runCompanion({
    exePath,
    spawnImpl: fakeSpawn([]),
    listProcesses: async () => (calls++ < 2
      ? [{ pid: 2401, commandLine: path.join(root, "app-3", "Gemini.exe") }] : []),
    pollIntervalMs: 10,
    emptyConfirmMs: 60,
    offlineTimeoutMs: 100,
    now: () => clock.t,
    sleep: async (ms) => { clock.t += ms; },
    onExit: async () => { throw new Error("offline boom"); },
    log: () => {},
  });
  assert.equal(result.reason, "gemini_exit");
});

test("withTimeout：正常透传/超时/异常传播", async () => {
  assert.equal(await withTimeout(Promise.resolve("ok"), 100), "ok");
  await assert.rejects(withTimeout(new Promise(() => {}), 30),
    (error) => error && error.code === "timeout");
  const boom = new Error("boom");
  await assert.rejects(withTimeout(Promise.reject(boom), 100), (error) => error === boom);
});

test("常量口径：空窗 1200ms + 快速轮询 100ms 仍留 ≤2s 退场预算", () => {
  assert.ok(EMPTY_CONFIRM_MS >= 1000 && EMPTY_CONFIRM_MS <= 1500);
  assert.ok(FAST_POLL_INTERVAL_MS <= 150);
  assert.ok(FAST_POLL_INTERVAL_MS < EMPTY_CONFIRM_MS);
});
