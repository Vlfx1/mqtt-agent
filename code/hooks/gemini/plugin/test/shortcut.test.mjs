// b57 T1：shortcut.mjs + CLI 契约单测（逐字节备份/幂等/还原/force/forget/穿越防线/
// VBS 参数契约/parseArgs 布尔旗标/cmdLaunch 注入 mock listProcesses）。
import { test } from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import { EventEmitter } from "node:events";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  LAUNCH_SWITCHES, MANIFEST_NAME, ShortcutManager, buildLaunchArguments,
  createShortcutIo, installedGeminiExe, parseArgvString,
} from "../lib/shortcut.mjs";
import { cmdLaunch, cmdProbe, parseArgs } from "../bin/gemini-wake.mjs";

const TOKEN = "0123456789abcdef".repeat(4);
const sha256 = (buf) => crypto.createHash("sha256").update(buf).digest("hex");

function tmpdir(label) {
  return fs.mkdtempSync(path.join(os.tmpdir(), `b57-${label}-`));
}

function makeIo(originalBytes, originalProps) {
  const state = { installed: null, writes: 0, reads: 0 };
  const io = {
    state,
    async read({ path: file }) {
      state.reads += 1;
      const bytes = fs.readFileSync(file);
      if (bytes.equals(originalBytes)) return { ...originalProps };
      if (!state.installed) throw new Error("no installed props");
      return { ...state.installed };
    },
    async write(payload) {
      state.writes += 1;
      state.installed = {
        targetPath: payload.targetPath,
        arguments: payload.arguments,
        iconLocation: payload.iconLocation,
        workingDirectory: payload.workingDirectory,
      };
      fs.writeFileSync(payload.path, Buffer.from(`LNK-INSTALLED:${payload.targetPath}`, "utf8"));
      return { ok: true };
    },
    async specialFolders() {
      return { desktop: path.dirname(originalProps.targetPath), startMenu: "" };
    },
  };
  return io;
}

function setup(label = "lnk") {
  const dir = tmpdir(label);
  const lnk = path.join(dir, "Gemini.lnk");
  const originalBytes = Buffer.concat([
    Buffer.from("ORIGINAL-LNK-BYTES"), Buffer.from([0, 1, 2, 255]),
  ]);
  fs.writeFileSync(lnk, originalBytes);
  const originalProps = {
    targetPath: path.join(dir, "Google", "Gemini", "Gemini.exe"),
    arguments: "--original-flag",
    iconLocation: `${path.join(dir, "Google", "Gemini", "Gemini.exe")},0`,
    workingDirectory: path.join(dir, "Google", "Gemini"),
  };
  const io = makeIo(originalBytes, originalProps);
  const manager = new ShortcutManager({ dataDir: dir, io });
  const args = {
    nodeExe: path.resolve("node.exe"),
    wakeMjs: path.resolve("bin", "gemini-wake.mjs"),
    vbsPath: path.resolve("bin", "gemini-launch.vbs"),
  };
  return { dir, lnk, originalBytes, originalProps, io, manager, args };
}

function expectedArgs(args) {
  return `${LAUNCH_SWITCHES} "${args.vbsPath}" "${args.nodeExe}" "${args.wakeMjs}"`;
}

// ---------------------------------------------------------------- 参数契约

test("buildLaunchArguments/parseArgvString：//B //Nologo + 三段路径且绝不含 launch", () => {
  const args = {
    vbsPath: path.resolve("a b", "gemini-launch.vbs"),
    nodeExe: path.resolve("n", "node.exe"),
    wakeMjs: path.resolve("w", "gemini-wake.mjs"),
  };
  const text = buildLaunchArguments(args);
  assert.equal(text, expectedArgs(args));
  assert.ok(text.startsWith("//B //Nologo "));
  assert.ok(!text.includes("launch "), "Arguments 不得含 launch 尾缀（VBS 自行追加）");
  assert.deepEqual(parseArgvString(text), [
    "//B", "//Nologo", args.vbsPath, args.nodeExe, args.wakeMjs,
  ]);
  assert.throws(() => buildLaunchArguments({ ...args, vbsPath: "relative.vbs" }),
    (error) => error && error.code === "bad_path");
  assert.throws(() => buildLaunchArguments({ ...args, wakeMjs: "a\"b" }),
    (error) => error && error.code === "bad_path");
});

// ---------------------------------------------------------------- 挂接/还原

test("install：逐字节备份/改写参数/manifest/status/幂等", async () => {
  const ctx = setup("install");
  try {
    const first = await ctx.manager.install(ctx.lnk, ctx.args);
    assert.equal(first.ok, true);
    assert.equal(first.already, false);
    assert.equal(first.forced, false);
    const backupPath = path.join(ctx.dir, "gemini-shortcut-backup", first.backup);
    assert.ok(fs.existsSync(backupPath), "缺备份文件");
    assert.ok(fs.readFileSync(backupPath).equals(ctx.originalBytes), "备份必须逐字节一致");
    const manifest = JSON.parse(
      fs.readFileSync(path.join(ctx.dir, "gemini-shortcut-backup", MANIFEST_NAME), "utf8"));
    const entry = Object.values(manifest.entries)[0];
    assert.equal(entry.original_sha256, sha256(ctx.originalBytes),
      "备份 SHA 必须按备份文件字节计算");
    assert.equal(entry.original.targetPath, ctx.originalProps.targetPath);
    const installed = ctx.io.state.installed;
    assert.match(installed.targetPath, /wscript\.exe$/i);
    assert.equal(installed.arguments, expectedArgs(ctx.args));
    assert.equal(installed.iconLocation, ctx.originalProps.iconLocation);
    assert.equal(installedGeminiExe(ctx.dir), ctx.originalProps.targetPath);
    const second = await ctx.manager.install(ctx.lnk, ctx.args);
    assert.equal(second.already, true, "重复挂接必须幂等");
    assert.equal(ctx.io.state.writes, 1, "幂等不得重复写 .lnk");
  } finally {
    fs.rmSync(ctx.dir, { recursive: true, force: true });
  }
});

test("uninstall：核验后逐字节还原并清理 manifest/备份", async () => {
  const ctx = setup("uninstall");
  try {
    const first = await ctx.manager.install(ctx.lnk, ctx.args);
    const backupPath = path.join(ctx.dir, "gemini-shortcut-backup", first.backup);
    const restored = await ctx.manager.uninstall(ctx.lnk);
    assert.equal(restored.ok, true);
    assert.ok(fs.readFileSync(ctx.lnk).equals(ctx.originalBytes), "还原必须逐字节一致");
    assert.equal(sha256(fs.readFileSync(ctx.lnk)), sha256(ctx.originalBytes));
    assert.equal(ctx.manager.status().installed.length, 0);
    assert.equal(fs.existsSync(backupPath), false, "备份应清理");
  } finally {
    fs.rmSync(ctx.dir, { recursive: true, force: true });
  }
});

test("uninstall：外部篡改目标后拒绝覆盖（shortcut_changed）", async () => {
  const ctx = setup("tamper");
  try {
    await ctx.manager.install(ctx.lnk, ctx.args);
    ctx.io.state.installed = {
      ...ctx.io.state.installed, targetPath: path.join(ctx.dir, "evil.exe"),
    };
    const before = fs.readFileSync(ctx.lnk);
    await assert.rejects(ctx.manager.uninstall(ctx.lnk),
      (error) => error && error.code === "shortcut_changed");
    assert.ok(fs.readFileSync(ctx.lnk).equals(before), "拒绝时不得改写 .lnk");
  } finally {
    fs.rmSync(ctx.dir, { recursive: true, force: true });
  }
});

test("install：外部改动默认拒绝；--force 重挂另存新唯一备份", async () => {
  const ctx = setup("force");
  try {
    const first = await ctx.manager.install(ctx.lnk, ctx.args);
    ctx.io.state.installed = {
      ...ctx.io.state.installed, targetPath: path.join(ctx.dir, "updated.exe"),
    };
    fs.writeFileSync(ctx.lnk, "EXTERNALLY-UPDATED-LNK");
    await assert.rejects(ctx.manager.install(ctx.lnk, ctx.args),
      (error) => error && error.code === "shortcut_changed");
    const forced = await ctx.manager.install(ctx.lnk, { ...ctx.args, force: true });
    assert.equal(forced.ok, true);
    assert.equal(forced.forced, true);
    assert.notEqual(forced.backup, first.backup, "--force 必须另存新唯一备份");
    const backupDir = path.join(ctx.dir, "gemini-shortcut-backup");
    assert.ok(fs.existsSync(path.join(backupDir, first.backup)));
    assert.ok(fs.existsSync(path.join(backupDir, forced.backup)));
    assert.equal(fs.readFileSync(path.join(backupDir, forced.backup), "utf8"),
      "EXTERNALLY-UPDATED-LNK");
    const manifest = JSON.parse(
      fs.readFileSync(path.join(backupDir, MANIFEST_NAME), "utf8"));
    const entry = Object.values(manifest.entries)[0];
    assert.equal(entry.previous_backup, first.backup);
    assert.equal(entry.original.targetPath, path.join(ctx.dir, "updated.exe"));
  } finally {
    fs.rmSync(ctx.dir, { recursive: true, force: true });
  }
});

test("uninstall --forget：仅清挂接记录，绝不覆盖外部 .lnk", async () => {
  const ctx = setup("forget");
  try {
    await ctx.manager.install(ctx.lnk, ctx.args);
    fs.writeFileSync(ctx.lnk, "EXTERNAL-AFTER-UPDATE");
    const result = await ctx.manager.uninstall(ctx.lnk, { forget: true });
    assert.equal(result.ok, true);
    assert.equal(result.forgotten, true);
    assert.equal(fs.readFileSync(ctx.lnk, "utf8"), "EXTERNAL-AFTER-UPDATE",
      "--forget 不得改写外部 .lnk");
    assert.equal(ctx.manager.status().installed.length, 0);
  } finally {
    fs.rmSync(ctx.dir, { recursive: true, force: true });
  }
});

test("uninstall：备份缺失/损坏/路径穿越均拒绝还原", async () => {
  const ctx = setup("backup");
  try {
    const first = await ctx.manager.install(ctx.lnk, ctx.args);
    const backupPath = path.join(ctx.dir, "gemini-shortcut-backup", first.backup);
    fs.rmSync(backupPath);
    await assert.rejects(ctx.manager.uninstall(ctx.lnk),
      (error) => error && error.code === "backup_missing");
  } finally {
    fs.rmSync(ctx.dir, { recursive: true, force: true });
  }
  const ctx2 = setup("backup2");
  try {
    const again = await ctx2.manager.install(ctx2.lnk, ctx2.args);
    const bp2 = path.join(ctx2.dir, "gemini-shortcut-backup", again.backup);
    fs.writeFileSync(bp2, "tampered-bytes");
    await assert.rejects(ctx2.manager.uninstall(ctx2.lnk),
      (error) => error && error.code === "backup_corrupt");
  } finally {
    fs.rmSync(ctx2.dir, { recursive: true, force: true });
  }
  const ctx3 = setup("traversal");
  try {
    await ctx3.manager.install(ctx3.lnk, ctx3.args);
    const manifestPath = path.join(ctx3.dir, "gemini-shortcut-backup", MANIFEST_NAME);
    const manifest = JSON.parse(fs.readFileSync(manifestPath, "utf8"));
    const key = Object.keys(manifest.entries)[0];
    manifest.entries[key].backup = "../outside.lnk";
    fs.writeFileSync(manifestPath, JSON.stringify(manifest));
    await assert.rejects(ctx3.manager.uninstall(ctx3.lnk),
      (error) => error && error.code === "backup_invalid");
  } finally {
    fs.rmSync(ctx3.dir, { recursive: true, force: true });
  }
});

test("install：缺 .lnk / 相对路径参数拒绝", async () => {
  const ctx = setup("badargs");
  try {
    await assert.rejects(ctx.manager.install(path.join(ctx.dir, "missing.lnk"), ctx.args),
      (error) => error && error.code === "lnk_not_found");
    await assert.rejects(ctx.manager.install(ctx.lnk, { ...ctx.args, nodeExe: "node.exe" }),
      (error) => error && error.code === "bad_path");
    await assert.rejects(
      ctx.manager.uninstall(path.join(ctx.dir, "other.lnk")),
      (error) => error && error.code === "not_installed");
  } finally {
    fs.rmSync(ctx.dir, { recursive: true, force: true });
  }
});

test("discover：桌面/开始菜单定位 Gemini 快捷方式，未找到报 lnk_not_found", async () => {
  const dir = tmpdir("discover");
  try {
    const desktop = path.join(dir, "Desktop");
    const startMenu = path.join(dir, "StartMenu");
    fs.mkdirSync(desktop, { recursive: true });
    fs.mkdirSync(startMenu, { recursive: true });
    const gem = path.join(desktop, "Gemini.lnk");
    const other = path.join(startMenu, "Other.lnk");
    fs.writeFileSync(gem, "gem");
    fs.writeFileSync(other, "other");
    const io = {
      async specialFolders() { return { desktop, startMenu }; },
      async read({ path: file }) {
        return {
          targetPath: file === gem
            ? path.join(dir, "Google", "Gemini", "Gemini.exe")
            : path.join(dir, "Other", "App.exe"),
          arguments: "", iconLocation: "", workingDirectory: "",
        };
      },
      async write() { throw new Error("discover 不应写"); },
    };
    const manager = new ShortcutManager({ dataDir: dir, io });
    assert.equal(await manager.discover(), gem);
    const empty = {
      async specialFolders() { return { desktop: path.join(dir, "none"), startMenu: "" }; },
      async read() { throw new Error("不应读"); },
      async write() { throw new Error("不应写"); },
    };
    await assert.rejects(new ShortcutManager({ dataDir: dir, io: empty }).discover(),
      (error) => error && error.code === "lnk_not_found");
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

function fakeChild(stdoutText) {
  const child = new EventEmitter();
  child.stdout = new EventEmitter();
  child.stderr = new EventEmitter();
  child.stdin = { on() {}, write() {}, end() {} };
  child.kill = () => {};
  setImmediate(() => {
    child.stdout.emit("data", stdoutText);
    child.emit("exit", 0);
  });
  return child;
}

test("createShortcutIo：缺 ps1 明确报错；失败码兼容 resp.code（对齐 T2）", async () => {
  const dir = tmpdir("com");
  try {
    const io = createShortcutIo({ pluginRoot: dir });
    await assert.rejects(io.read({ path: path.join(dir, "x.lnk") }),
      (error) => error && error.code === "shortcut_io_missing");
    const winDir = path.join(dir, "win");
    fs.mkdirSync(winDir, { recursive: true });
    fs.writeFileSync(path.join(winDir, "shortcut_io.ps1"), "# stub\n");
    const fake = createShortcutIo({
      pluginRoot: dir,
      spawnImpl: () => fakeChild(JSON.stringify({ ok: false, code: "bad_lnk" }) + "\n"),
    });
    await assert.rejects(fake.read({ path: path.join(dir, "x.lnk") }),
      (error) => error && error.code === "bad_lnk");
    const okIo = createShortcutIo({
      pluginRoot: dir,
      spawnImpl: () => fakeChild(JSON.stringify({
        ok: true, targetPath: "C:/x/Gemini.exe", arguments: "--a",
        iconLocation: "i", workingDirectory: "C:/x",
      }) + "\n"),
    });
    const props = await okIo.read({ path: path.join(dir, "x.lnk") });
    assert.equal(props.targetPath, "C:/x/Gemini.exe");
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

// ---------------------------------------------------------------- CLI 接线

test("parseArgs：布尔旗标不吞位置参数，未知命令/多余参数拒绝", () => {
  const a = parseArgs(["--json", "launch"]);
  assert.equal(a.cmd, "launch", "--json 不得吞掉 launch");
  assert.equal(a.flags.json, true);
  const b = parseArgs(["install-shortcut", "--force", "--lnk", "x.lnk"]);
  assert.equal(b.cmd, "install-shortcut");
  assert.equal(b.flags.force, true);
  assert.equal(b.flags.lnk, "x.lnk");
  const c = parseArgs(["uninstall-shortcut", "--forget"]);
  assert.equal(c.flags.forget, true);
  const d = parseArgs(["status", "--data-dir=/tmp/x"]);
  assert.equal(d.flags["data-dir"], "/tmp/x");
  assert.throws(() => parseArgs(["bogus"]),
    (error) => error && error.code === "bad_command");
  assert.throws(() => parseArgs(["status", "extra"]),
    (error) => error && error.code === "bad_args");
});

function writeCloudConfig(dir, exePath) {
  fs.writeFileSync(path.join(dir, "gemini-wake-cloud.json"), JSON.stringify({
    version: 1, url: "http://127.0.0.1:1", token: TOKEN,
    machine: "gemini-desktop", seat: "gemini-app@mqtt-agent",
    geminiExe: exePath,
  }));
}

function makeExe(dir) {
  const exe = path.join(dir, "Google", "Gemini", "Gemini.exe");
  fs.mkdirSync(path.dirname(exe), { recursive: true });
  fs.writeFileSync(exe, "stub");
  return exe;
}

function fakeLock() {
  return {
    acquired: 0,
    async acquire() { this.acquired += 1; return true; },
    async release() {},
  };
}

function fakeSpawn(records) {
  return (cmd, args, opts) => {
    records.push({ cmd, args, opts });
    const child = new EventEmitter();
    setImmediate(() => child.emit("exit", 2, null));
    return child;
  };
}

test("cmdLaunch：非 Windows/缺配置/无投递器分别硬拒", async () => {
  assert.equal(await cmdLaunch({}, { platform: "linux" }), 2);
  const dir = tmpdir("cli-a");
  try {
    assert.equal(await cmdLaunch({ "data-dir": dir },
      { platform: "win32", deliverer: { deliver: async () => ({ ok: true }) } }), 2);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
  const dir2 = tmpdir("cli-b");
  try {
    writeCloudConfig(dir2, makeExe(dir2));
    // 显式 deliverer: null 注入：合流 T2 后真实 uia_deliver.mjs 存在也不引入不确定性。
    assert.equal(await cmdLaunch({ "data-dir": dir2 },
      { platform: "win32", deliverer: null }), 3,
      "无 deliverer 必须硬拒（绝不建租约冒充在线）");
  } finally {
    fs.rmSync(dir2, { recursive: true, force: true });
  }
});

test("cmdLaunch：真 parseArgs(lunch) + 注入 mock listProcesses 直达 runCompanion（无 bad_args/bad_lister）", async () => {
  const parsed = parseArgs(["launch"]);
  assert.equal(parsed.cmd, "launch");
  const dir = tmpdir("cli-c");
  try {
    const exe = makeExe(dir);
    writeCloudConfig(dir, exe);
    const lock = fakeLock();
    const spawns = [];
    const deps = {
      platform: "win32",
      deliverer: { deliver: async () => ({ ok: true }), close: async () => {} },
      listProcesses: async () => [],
      spawnImpl: fakeSpawn(spawns),
      lock,
      pollIntervalMs: 10,
      launchTimeoutMs: 40,
    };
    await assert.rejects(cmdLaunch({ "data-dir": dir }, deps), (error) => {
      assert.notEqual(error && error.code, "bad_lister", "漏传 listProcesses 即本断言失败");
      assert.notEqual(error && error.code, "bad_args");
      return error && error.code === "launch_timeout";
    });
    assert.equal(spawns.length, 1, "必须真的走到 runCompanion 的 stub 拉起");
    assert.ok(spawns[0].args.includes("--force-renderer-accessibility"));
    assert.equal(lock.acquired, 1);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("真机回归：cmdProbe 结束后必调 deliverer.close()（防常驻 worker 吊死 CLI 退出）", async () => {
  const dir = tmpdir("cli-probe");
  try {
    writeCloudConfig(dir, makeExe(dir));
    let closed = 0;
    const rc = await cmdProbe({ "data-dir": dir, json: true }, {
      platform: "win32",
      listProcesses: async () => [],
      deliverer: {
        probe: async () => ({ ok: true, mainPid: 0, a11yEnabled: false }),
        close: async () => { closed += 1; },
      },
    });
    assert.equal(rc, 0);
    assert.equal(closed, 1, "cmdProbe 必须在 finally 关闭 deliverer");
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
