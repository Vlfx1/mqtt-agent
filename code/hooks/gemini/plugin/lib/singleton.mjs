// mqtt-agent Gemini 桌面端伴生插件 —— 单实例锁与主进程生命周期（批57 T1 / 契约 A P-4）。
// 命名管道单实例（\\.\pipe\mqtt-agent-gemini-wake-<hash>）；顶层 stub 退出码 2 视为正常；
// 轮询 `app-*\Gemini.exe`（必须有路径证据且命令行不含 --type=）集合，连续 1200ms 为空
// 才判真退出（放宽 Squirrel 自动更新接力空窗），空窗内切 100ms 快速轮询；
// 真退出→offline（600ms 硬超时）仍稳在 ≤2s。
// 严禁在事件循环用 spawnSync/execSync 跑 CIM/UIA —— 本模块一律异步 spawn。
import crypto from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { spawn as defaultSpawn } from "node:child_process";
import { ConfigError } from "./config.mjs";

export const A11Y_FLAG = "--force-renderer-accessibility";
export const STUB_EXIT_CODE = 2;
export const POLL_INTERVAL_MS = 300;
// 空确认窗口 1200ms（Squirrel 更新空窗容忍）；进入空窗后切 100ms 快速轮询。
export const EMPTY_CONFIRM_MS = 1200;
export const FAST_POLL_INTERVAL_MS = 100;
export const LAUNCH_TIMEOUT_MS = 60000;
export const STUB_TIMEOUT_MS = 15000;
// 退场整体预算（≤2s 红线）：stopAndOffline 内部 stop≤1000ms + offline 600ms ≤1600ms。
export const OFFLINE_TIMEOUT_MS = 1800;
const PIPE_PREFIX = "mqtt-agent-gemini-wake-";
const EXE_NAME_RE = /^[A-Za-z0-9._-]+$/;

/** 单实例锁名（按 seat/machine 哈希，避免非法字符进管道名）。 */
export function pipeNameFor(key) {
  const digest = crypto.createHash("sha256").update(String(key || ""))
    .digest("hex").slice(0, 12);
  return `${PIPE_PREFIX}${digest}`;
}

export function pipePathFor(key) {
  const name = pipeNameFor(key);
  if (process.platform === "win32") return `\\\\.\\pipe\\${name}`;
  return path.join(os.tmpdir(), `${name}.sock`);
}

/** 单实例锁：监听命名管道；占用即第二实例（返回 false，不报错）。 */
export class SingleInstanceLock {
  constructor(key, { pipePath } = {}) {
    this.key = key;
    this.pipePath = pipePath || pipePathFor(key);
    this.server = null;
  }

  async acquire() {
    if (this.server) return true;
    // 先探活：已有服务端在听 ⇒ 真第二实例（Windows/POSIX 同一判据，先于 listen）。
    if ((await this._probe()) === "alive") return false;
    try {
      await this._listen();
      return true;
    } catch (error) {
      const code = error && error.code;
      if (code === "EADDRINUSE" || code === "EACCES" || code === "EPERM") {
        if ((await this._probe()) === "alive") return false;
        // 残留：POSIX 清 socket 文件；Windows 管道名随进程退出释放，直接重试一次。
        if (process.platform !== "win32") {
          try { fs.unlinkSync(this.pipePath); } catch { /* ignore */ }
        }
        try {
          await this._listen();
          return true;
        } catch (retry) {
          const retryCode = retry && retry.code;
          if (retryCode === "EADDRINUSE" || retryCode === "EACCES") return false;
          throw retry;
        }
      }
      throw error;
    }
  }

  /** 连接探活：300ms 内能连上 ⇒ alive（有活服务端）；连不上/超时 ⇒ stale。 */
  _probe() {
    return new Promise((resolve) => {
      let settled = false;
      let socket = null;
      const finish = (state) => {
        if (settled) return;
        settled = true;
        try { if (socket) socket.destroy(); } catch { /* ignore */ }
        resolve(state);
      };
      try {
        socket = net.connect(this.pipePath);
      } catch {
        finish("stale");
        return;
      }
      socket.once("connect", () => finish("alive"));
      socket.once("error", () => finish("stale"));
      const timer = setTimeout(() => finish("stale"), 300);
      if (typeof timer.unref === "function") timer.unref();
    });
  }

  _listen() {
    return new Promise((resolve, reject) => {
      const server = net.createServer((socket) => {
        socket.on("error", () => {});
        socket.end("busy\n");
      });
      const onError = (error) => {
        server.removeListener("listening", onListening);
        try { server.close(); } catch { /* ignore */ }
        reject(error);
      };
      const onListening = () => {
        server.removeListener("error", onError);
        server.on("error", () => {});
        this.server = server;
        resolve();
      };
      server.once("error", onError);
      server.once("listening", onListening);
      server.listen(this.pipePath);
    });
  }

  async release() {
    const server = this.server;
    this.server = null;
    if (server) {
      await new Promise((resolve) => {
        try { server.close(() => resolve()); } catch { resolve(); }
      });
    }
    if (process.platform !== "win32") {
      try { fs.unlinkSync(this.pipePath); } catch { /* ignore */ }
    }
  }

  address() {
    return this.pipePath;
  }
}

// 仅认 `app-<数字版本>\Gemini.exe`（Squirrel 版本目录），避免把 `app-home` 之类
// 普通目录误判为主进程。
export const APP_EXE_RE = /app-\d[^\\/]*[\\/]gemini\.exe/i;

/**
 * 从进程枚举结果筛主进程：必须有路径证据（executablePath 或可读命令行路径段），
 * 且匹配 exeRoot + `app-<ver>\Gemini.exe`；命令行可读时另排除 `(^|\s)--type=`。
 * commandLine 与 executablePath 均空 ⇒ 无法证明身份，一律不计入。
 */
export function findMainPids(processes, {
  exeRoot = "", selfPid = process.pid, requireAppPath = true,
} = {}) {
  const out = new Set();
  const root = String(exeRoot || "").replace(/\\/g, "/").toLowerCase();
  for (const item of Array.isArray(processes) ? processes : []) {
    if (!item || typeof item !== "object") continue;
    const pid = Number.isInteger(item.pid) ? item.pid : Number(item.ProcessId);
    if (!Number.isInteger(pid) || pid <= 0 || pid === selfPid) continue;
    const cmd = String(item.commandLine ?? item.CommandLine ?? "");
    const exe = String(item.executablePath ?? item.ExecutablePath ?? "");
    if (!exe && !cmd) continue;                        // 无路径证据 ⇒ 不计入
    if (cmd && /(^|\s)--type=/i.test(cmd)) continue;    // 渲染器/辅助进程（可读才可信）
    const evidence = exe || cmd;
    const norm = evidence.replace(/\\/g, "/").toLowerCase();
    if (root && !norm.includes(root)) continue;
    // 顶层 stub（Gemini.exe，无 app-<ver> 目录）以 rc=2 自退，不是常驻主进程。
    if (requireAppPath && !APP_EXE_RE.test(evidence)) continue;
    out.add(pid);
  }
  return [...out].sort((a, b) => a - b);
}

/** PowerShell CIM 查询（异步、有超时、可注入）——绝不 spawnSync。 */
export function defaultListProcesses({
  spawnImpl = defaultSpawn, exeName = "Gemini.exe", timeoutMs = 8000,
  env = process.env,
} = {}) {
  if (process.platform !== "win32") return Promise.resolve([]);
  if (!EXE_NAME_RE.test(exeName)) {
    return Promise.reject(new ConfigError("bad_exe_name", "进程名非法"));
  }
  const systemRoot = env.SystemRoot || "C:\\Windows";
  const ps = path.join(systemRoot, "System32", "WindowsPowerShell", "v1.0",
    "powershell.exe");
  const script = "Get-CimInstance Win32_Process -Filter \"Name='" + exeName
    + "'\" | Select-Object ProcessId,CommandLine,ExecutablePath"
    + " | ConvertTo-Json -Compress";
  return new Promise((resolve) => {
    let child;
    try {
      child = spawnImpl(ps, ["-NoProfile", "-NonInteractive", "-ExecutionPolicy",
        "Bypass", "-Command", script],
      { stdio: ["ignore", "pipe", "ignore"], windowsHide: true });
    } catch {
      resolve([]);
      return;
    }
    let out = "";
    let done = false;
    const finish = (rows) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      resolve(rows);
    };
    const timer = setTimeout(() => {
      try { child.kill(); } catch { /* ignore */ }
      finish([]);
    }, Math.max(100, timeoutMs));
    if (child.stdout && typeof child.stdout.on === "function") {
      child.stdout.on("data", (chunk) => {
        if (out.length < 4 * 1024 * 1024) out += chunk;
      });
    }
    child.once("error", () => finish([]));
    child.once("exit", () => finish(parseCimJson(out)));
  });
}

/** CIM ConvertTo-Json 输出 → [{pid, commandLine, executablePath}]（形态兼容）。 */
export function parseCimJson(text) {
  const raw = String(text || "").replace(/^\uFEFF/, "").trim();
  if (!raw) return [];
  let data;
  try { data = JSON.parse(raw); } catch { return []; }
  const rows = Array.isArray(data) ? data : [data];
  return rows
    .filter((row) => row && Number.isInteger(Number(row.ProcessId)))
    .map((row) => ({
      pid: Number(row.ProcessId),
      commandLine: String(row.CommandLine || ""),
      executablePath: String(row.ExecutablePath || ""),
    }));
}

/** Promise 硬超时包装（offline 600ms 红线用）。 */
export function withTimeout(promise, ms) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new ConfigError("timeout", "操作超时"));
    }, Math.max(1, ms));
    if (typeof timer.unref === "function") timer.unref();
    Promise.resolve(promise).then(
      (value) => { clearTimeout(timer); resolve(value); },
      (error) => { clearTimeout(timer); reject(error); },
    );
  });
}

function waitChildExit(child, timeoutMs = STUB_TIMEOUT_MS) {
  return new Promise((resolve) => {
    let done = false;
    let timer = null;
    const finish = (result) => {
      if (done) return;
      done = true;
      if (timer) clearTimeout(timer);
      resolve(result);
    };
    if (child && typeof child.once === "function") {
      child.once("error", (error) => finish({ error }));
      child.once("exit", (code, signal) => finish({ code, signal, error: null }));
    } else {
      finish({ code: 0, signal: null, error: null });
    }
    const ms = Number(timeoutMs);
    if (Number.isFinite(ms) && ms > 0) {
      timer = setTimeout(() => {
        try { if (child && typeof child.kill === "function") child.kill(); } catch { /* ignore */ }
        finish({ timeout: true, code: null, signal: null, error: null });
      }, ms);
      if (typeof timer.unref === "function") timer.unref();
    }
  });
}

function sleepAbortable(ms, signal, sleep) {
  if (signal && signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    let done = false;
    const onAbort = () => {
      if (done) return;
      done = true;
      if (signal) signal.removeEventListener("abort", onAbort);
      resolve();
    };
    if (signal) signal.addEventListener("abort", onAbort, { once: true });
    Promise.resolve(sleep(ms)).then(() => {
      if (done) return;
      done = true;
      if (signal) signal.removeEventListener("abort", onAbort);
      resolve();
    }, () => {
      if (done) return;
      done = true;
      if (signal) signal.removeEventListener("abort", onAbort);
      resolve();
    });
  });
}

/**
 * 伴生生命周期主循环：spawn 顶层 stub → 等其自退（容忍 rc=2）→ 轮询主进程集合。
 * 返回 { reason: "gemini_exit" | "companion_stop", mainPids }。
 * onReady 仅首次；onPidChange 在主进程 PID 变化（Squirrel 更新接力）时触发；
 * onExit 在退出/停止时调用一次，整体受 offlineTimeoutMs 硬超时约束。
 */
export async function runCompanion({
  exePath,
  extraArgs = [],
  spawnImpl = defaultSpawn,
  listProcesses,
  onReady = async () => {},
  onPidChange = async () => {},
  onExit = async () => {},
  pollIntervalMs = POLL_INTERVAL_MS,
  fastPollIntervalMs = FAST_POLL_INTERVAL_MS,
  emptyConfirmMs = EMPTY_CONFIRM_MS,
  launchTimeoutMs = LAUNCH_TIMEOUT_MS,
  stubTimeoutMs = STUB_TIMEOUT_MS,
  offlineTimeoutMs = OFFLINE_TIMEOUT_MS,
  exeRoot = "",
  signal = null,
  log = () => {},
  now = Date.now,
  sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
} = {}) {
  if (!exePath || typeof exePath !== "string" || !path.isAbsolute(exePath)) {
    throw new ConfigError("bad_exe", "geminiExe 须为绝对路径");
  }
  if (typeof listProcesses !== "function") {
    throw new ConfigError("bad_lister", "listProcesses 必填");
  }
  let child;
  try {
    child = spawnImpl(exePath, [A11Y_FLAG, ...extraArgs], {
      stdio: "ignore",
      windowsHide: true,
    });
  } catch (error) {
    throw new ConfigError("launch_failed",
      `Gemini 启动失败：${(error && error.message) || error}`);
  }
  const stub = await waitChildExit(child, stubTimeoutMs);
  if (stub.error) {
    throw new ConfigError("launch_failed",
      `Gemini 启动失败：${(stub.error && stub.error.message) || stub.error}`);
  }
  if (stub.timeout) {
    throw new ConfigError("launch_timeout", "等待 Gemini stub 退出超时");
  }
  if (stub.code !== STUB_EXIT_CODE) {
    log(`stub 退出码 ${stub.code == null ? `signal:${stub.signal}` : stub.code}`
      + "（预期 2，继续轮询主进程）");
  }
  const startedAt = now();
  let seen = false;
  let lastPids = [];
  let emptySince = null;
  let listErrors = 0;

  const fireExit = async (reason) => {
    const mainPids = [...lastPids];
    try {
      await withTimeout(Promise.resolve().then(() => onExit({ reason, mainPids })),
        offlineTimeoutMs);
    } catch (error) {
      log(`offline 兜底失败/超时（${reason}）：${(error && error.code) || "timeout"}`);
    }
  };

  for (;;) {
    if (signal && signal.aborted) {
      await fireExit("companion_stop");
      return { reason: "companion_stop", mainPids: [...lastPids] };
    }
    let rows = [];
    try {
      rows = await listProcesses();
      listErrors = 0;
    } catch (error) {
      listErrors += 1;
      log(`进程枚举失败（${listErrors}）：${(error && error.code) || "io"}`);
      // 单次瞬错容忍：不把瞬时枚举失败当成空窗；连续 2 次才按空窗处理。
      if (listErrors <= 1) {
        await sleepAbortable(Math.min(pollIntervalMs, fastPollIntervalMs), signal, sleep);
        continue;
      }
      rows = [];
    }
    const pids = findMainPids(rows, { exeRoot });
    if (pids.length > 0) {
      const prevMain = lastPids.length ? lastPids[0] : null;
      emptySince = null;
      lastPids = pids;
      if (!seen) {
        seen = true;
        try {
          await onReady(pids);
        } catch (error) {
          log(`onReady 失败：${(error && error.code) || "io"}`);
        }
      } else if (prevMain !== null && prevMain !== pids[0]) {
        try {
          await onPidChange(pids);
        } catch (error) {
          log(`onPidChange 失败：${(error && error.code) || "io"}`);
        }
      }
    } else if (seen) {
      if (emptySince === null) {
        emptySince = now();
      } else if (now() - emptySince >= emptyConfirmMs) {
        await fireExit("gemini_exit");
        return { reason: "gemini_exit", mainPids: [...lastPids] };
      }
    } else if (now() - startedAt >= launchTimeoutMs) {
      throw new ConfigError("launch_timeout", "等待 Gemini 主进程超时");
    }
    const inEmptyWindow = seen && emptySince !== null;
    const interval = inEmptyWindow
      ? Math.min(pollIntervalMs, fastPollIntervalMs) : pollIntervalMs;
    await sleepAbortable(interval, signal, sleep);
  }
}
