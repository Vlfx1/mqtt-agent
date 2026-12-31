// 批60 T3 R-2c：hook-handler 三钩子凭据捕获 + bridge.pid 节流戳绕过单测。
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const PLUGIN_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const TMP_DIRS = [];
test.after(() => { for (const d of TMP_DIRS) {
  try { fs.rmSync(d, { recursive: true, force: true }); } catch { /* ignore */ }
} });

function tmpDir(prefix) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  TMP_DIRS.push(dir);
  return dir;
}
function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
  });
}
function startServer(handler) {
  return new Promise((resolve) => {
    const srv = http.createServer(handler);
    srv.listen(0, "127.0.0.1", () => resolve(srv));
  });
}

test("hook-handler: all three hooks capture env creds; bridge.pid stamp bypasses throttle", async () => {
  const dir = tmpDir("agy-hook-pid-");
  const home = path.join(dir, "state");
  fs.mkdirSync(home);
  const bridgeFile = path.join(dir, "bridge.json");
  const got = [];
  const srv = await startServer(async (req, res) => {
    const body = JSON.parse(await readBody(req) || "{}");
    got.push({ path: req.url, body });
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
  });
  const writeBridge = (pid) => fs.writeFileSync(bridgeFile, JSON.stringify({
    port: srv.address().port, token: "t".repeat(32), pid,
  }));
  writeBridge(process.pid);
  const creds = { ANTIGRAVITY_LS_ADDRESS: "127.0.0.1:5387",
    ANTIGRAVITY_CSRF_TOKEN: "PID-CSRF-SECRET", ANTIGRAVITY_AGENTAPI_EXE: "/x/agentapi.exe" };
  function runHook(mode, payload, extraEnv = {}) {
    return new Promise((resolve) => {
      const env = { ...process.env, ANTIGRAVITY_WAKE_HOME: home,
        ANTIGRAVITY_WAKE_BRIDGE_FILE: bridgeFile, ...extraEnv };
      for (const key of ["ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN",
        "ANTIGRAVITY_AGENTAPI_EXE"]) {
        if (!(key in extraEnv)) delete env[key];
      }
      const child = spawn(process.execPath,
        [path.join(PLUGIN_DIR, "hooks", "hook-handler.mjs"), mode],
        { cwd: PLUGIN_DIR, env, stdio: ["pipe", "pipe", "pipe"] });
      let out = "";
      child.stdout.on("data", (c) => { out += c.toString("utf8"); });
      child.on("close", (code) => resolve({ code, out }));
      child.stdin.end(JSON.stringify(payload));
    });
  }
  try {
    const r1 = await runHook("post-tool", {}, creds);
    assert.equal(r1.code, 0);
    assert.equal(r1.out, "{}");
    assert.equal(got.filter((x) => x.path === "/cloud/credentials").length, 1,
      "post-tool 未机会式同步 env 凭据");
    const r2 = await runHook("pre-invocation", { conversationId: "c1" }, creds);
    assert.equal(r2.out, "{}");
    assert.equal(got.filter((x) => x.path === "/cloud/credentials").length, 1,
      "同 PID 节流期内重复同步凭据");
    writeBridge(process.pid + 1);
    const r3 = await runHook("stop", { conversationId: "c1" }, creds);
    assert.equal(r3.out, "{}");
    assert.equal(got.filter((x) => x.path === "/cloud/credentials").length, 2,
      "bridge.pid 变更后应立即放行凭据同步");
    assert.ok(got.some((x) => x.path === "/cloud/activity" && x.body.state === "idle"),
      "stop 未上报 idle");
    const stamp = JSON.parse(fs.readFileSync(
      path.join(home, ".antigravity-hook-credentials.stamp"), "utf8"));
    assert.equal(stamp.pid, process.pid + 1);
  } finally {
    await new Promise((resolve) => srv.close(resolve));
  }
});

test("hook-handler: stamp 原子写（tmp+rename，0600，无裸 writeFileSync）", () => {
  const src = fs.readFileSync(path.join(PLUGIN_DIR, "hooks", "hook-handler.mjs"), "utf8");
  assert.match(src, /function writeStampAtomic\(/);
  assert.match(src, /fs\.renameSync\(tmp, file\)/);
  assert.match(src, /mode: 0o600/);
  assert.doesNotMatch(src, /fs\.writeFileSync\(stamp\b/);
});

test("hook-handler: stamp 运行期原子替换无 .tmp 残留；目标不可写时 fail-open 零半写", async () => {
  const dir = tmpDir("agy-hook-stamp-");
  const home = path.join(dir, "state");
  fs.mkdirSync(home);
  const bridgeFile = path.join(dir, "bridge.json");
  const got = [];
  const srv = await startServer(async (req, res) => {
    const body = JSON.parse(await readBody(req) || "{}");
    got.push({ path: req.url, body });
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
  });
  fs.writeFileSync(bridgeFile, JSON.stringify({
    port: srv.address().port, token: "t".repeat(32), pid: process.pid,
  }));
  const creds = { ANTIGRAVITY_LS_ADDRESS: "127.0.0.1:5387",
    ANTIGRAVITY_CSRF_TOKEN: "STAMP-CSRF", ANTIGRAVITY_AGENTAPI_EXE: "/x/agentapi.exe" };
  const runHook = (mode, payload) => new Promise((resolve) => {
    const env = { ...process.env, ANTIGRAVITY_WAKE_HOME: home,
      ANTIGRAVITY_WAKE_BRIDGE_FILE: bridgeFile, ...creds };
    const child = spawn(process.execPath,
      [path.join(PLUGIN_DIR, "hooks", "hook-handler.mjs"), mode],
      { cwd: PLUGIN_DIR, env, stdio: ["pipe", "pipe", "pipe"] });
    let out = "";
    child.stdout.on("data", (c) => { out += c.toString("utf8"); });
    child.on("close", (code) => resolve({ code, out }));
    child.stdin.end(JSON.stringify(payload));
  });
  try {
    const stampPath = path.join(home, ".antigravity-hook-credentials.stamp");
    fs.writeFileSync(stampPath, JSON.stringify({ pid: 1, fp: "old", at: 1 }) + "\n");
    const r = await runHook("post-tool", {});
    assert.equal(r.code, 0);
    assert.equal(r.out, "{}");
    const updated = JSON.parse(fs.readFileSync(stampPath, "utf8"));
    assert.equal(updated.pid, process.pid, "stamp 应原子替换为新 pid");
    assert.deepEqual(fs.readdirSync(home).filter((n) => n.endsWith(".tmp")), [],
      "原子写后不得残留 .tmp");
    if (process.platform !== "win32") {
      assert.equal(fs.statSync(stampPath).mode & 0o777, 0o600, "stamp 权限须 0600");
    }
    // 目标不可写（stamp 路径变目录）→ writeStampAtomic 抛错但 hook fail-open，
    // 且清理临时文件，不留下半写目标。
    fs.rmSync(stampPath, { force: true });
    fs.mkdirSync(stampPath);
    const before = got.filter((x) => x.path === "/cloud/credentials").length;
    const r2 = await runHook("pre-invocation", { conversationId: "c1" });
    assert.equal(r2.code, 0);
    assert.equal(r2.out, "{}");
    assert.equal(got.filter((x) => x.path === "/cloud/credentials").length, before + 1,
      "stamp 失败不得阻断凭据同步");
    assert.deepEqual(fs.readdirSync(home).filter((n) => n.endsWith(".tmp")), [],
      "异常路径不得残留 .tmp");
    assert.equal(fs.statSync(stampPath).isDirectory(), true, "目标未被半写替换");
  } finally {
    await new Promise((resolve) => srv.close(resolve));
  }
});
