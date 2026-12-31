#!/usr/bin/env node
// mqtt-agent Gemini 桌面端伴生插件 —— CLI 入口（批57 T1 / 契约 A/B）。
// 命令：launch | install-shortcut | uninstall-shortcut | status | probe
// 零第三方依赖；凭据只经 0600 文件与内存；所有输出一律脱敏（绝不打印 64hex）。
// 全部依赖（进程枚举/投递器/锁/时钟）均可经 deps 注入，供矩阵与单测零真机验证。
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  PLUGIN_VERSION, TARGET, ConfigError, loadCloudConfig, loadLeaseRecord, pidAlive,
  redactObject, redactSecrets, requestJson, resolveBridgeFile, resolveCloudConfigFile,
  resolveDedupFile, resolveLeaseFile, resolveStateDir, tokenId,
} from "../lib/config.mjs";
import { LocalBridge, bridgeToken, readBridgeFile } from "../lib/bridge.mjs";
import { CloudClient } from "../lib/cloud.mjs";
import { DedupStore } from "../lib/dedup.mjs";
import {
  ShortcutManager, createShortcutIo, installedGeminiExe, pluginRootDir,
} from "../lib/shortcut.mjs";
import {
  defaultListProcesses, findMainPids, runCompanion, SingleInstanceLock, withTimeout,
} from "../lib/singleton.mjs";

const COMMANDS = new Set([
  "launch", "install-shortcut", "uninstall-shortcut", "status", "probe",
]);
// 布尔旗标绝不吞掉下一个位置参数（否则 `status --json x` 会把 x 当值）。
const BOOLEAN_FLAGS = new Set(["json", "help", "force", "forget", "verbose"]);
const USAGE = [
  "用法：gemini-wake.mjs <command> [--key value]",
  "  launch               寄生伴生启动 Gemini（需云端配置 + UIA 投递器）",
  "  install-shortcut     备份并改写桌面 .lnk 为无黑窗伴生入口（--force 外部改动后重挂）",
  "  uninstall-shortcut   逐字节还原原 .lnk（--forget 仅清挂接记录）",
  "  status               读取本地桥实时状态；桥离线则读盘脱敏快照",
  "  probe                枚举 Gemini 主进程并（若 UIA 可用）探测窗口",
  "通用：--data-dir <dir>  --config <file>  --json",
].join("\n");

/** 极简参数解析：命令 + `--key value` / `--flag` / `--key=value`（布尔旗标不吞值）。 */
export function parseArgs(argv) {
  let cmd = "";
  const flags = {};
  for (let i = 0; i < argv.length; i += 1) {
    const arg = String(argv[i]);
    if (!arg.startsWith("--")) {
      if (cmd) throw new ConfigError("bad_args", `多余参数：${arg}`);
      if (!COMMANDS.has(arg)) throw new ConfigError("bad_command", `未知命令：${arg}`);
      cmd = arg;
      continue;
    }
    const body = arg.slice(2);
    if (!body) throw new ConfigError("bad_args", "空旗标");
    const eq = body.indexOf("=");
    if (eq >= 0) {
      const key = body.slice(0, eq);
      const value = body.slice(eq + 1);
      flags[key] = value === "true" ? true : value;
      continue;
    }
    if (BOOLEAN_FLAGS.has(body)) {
      flags[body] = true;
      continue;
    }
    const next = argv[i + 1];
    if (next !== undefined && !String(next).startsWith("--")) {
      flags[body] = String(next);
      i += 1;
    } else {
      flags[body] = true;
    }
  }
  return { cmd: cmd || "help", flags };
}

function dataOpts(flags) {
  const opts = {};
  if (typeof flags["data-dir"] === "string" && flags["data-dir"]) {
    opts.dataDir = flags["data-dir"];
  }
  return opts;
}

function configOpts(flags) {
  const opts = dataOpts(flags);
  if (typeof flags.config === "string" && flags.config) opts.file = flags.config;
  return opts;
}

function emit(payload, flags, humanLines) {
  if (flags.json) {
    console.log(JSON.stringify(payload, null, 2));
    return;
  }
  for (const line of humanLines) console.log(line);
}

function logLine(secrets) {
  return (line) => {
    try {
      console.error(`[gemini-wake] ${redactSecrets(String(line), secrets)}`);
    } catch { /* ignore */ }
  };
}

/** 投递器加载：T2 的 lib/uia_deliver.mjs 缺失/加载失败一律 null（调用方必须硬拒上线）。 */
export async function loadDeliverer(config) {
  if (!config) return null;
  const url = new URL("../lib/uia_deliver.mjs", import.meta.url);
  try {
    const mod = await import(url.href);
    if (mod && typeof mod.createUiaDeliverer === "function") {
      return mod.createUiaDeliverer({
        pluginRoot: pluginRootDir(),
        config,
        log: () => {},
      });
    }
  } catch { /* 缺 T2 模块 ⇒ null，由 cmdLaunch 明确报错退出 */ }
  return null;
}

async function resolveGeminiExe(flags, config, dataDir) {
  const explicit = typeof flags.exe === "string" ? flags.exe : "";
  const candidate = explicit || (config && config.geminiExe) || installedGeminiExe(dataDir);
  if (!candidate) {
    throw new ConfigError("gemini_exe_unknown",
      "未配置 geminiExe 且无挂接记录；请先 install-shortcut 或在 gemini-wake-cloud.json 设 geminiExe");
  }
  if (!path.isAbsolute(candidate)) {
    throw new ConfigError("bad_exe", `geminiExe 须为绝对路径：${candidate}`);
  }
  if (!fs.existsSync(candidate)) {
    throw new ConfigError("exe_not_found", `Gemini 可执行文件不存在：${candidate}`);
  }
  return candidate;
}

// ---------------------------------------------------------------- 命令实现

async function cmdStatus(flags) {
  const opts = dataOpts(flags);
  const loaded = loadCloudConfig(resolveCloudConfigFile(configOpts(flags)));
  const secrets = loaded.config ? [loaded.config.token] : [];
  const bridge = readBridgeFile(resolveBridgeFile(opts));
  let via = "offline";
  let status = null;
  if (bridge && pidAlive(bridge.pid)) {
    try {
      const resp = await requestJson(
        `http://127.0.0.1:${bridge.port}/cloud/status`,
        { token: bridge.token, timeoutMs: 3000 });
      if (resp.status === 200 && resp.body && typeof resp.body === "object") {
        status = resp.body;
        via = "bridge";
      }
    } catch { /* 降级读盘 */ }
  }
  const lease = loadLeaseRecord(resolveLeaseFile(opts));
  let dedupEntries = 0;
  try {
    dedupEntries = new DedupStore(resolveDedupFile(opts)).size();
  } catch { /* 台账可缺 */ }
  const payload = redactObject({
    ok: true,
    target: TARGET,
    plugin_version: PLUGIN_VERSION,
    via,
    configured: Boolean(loaded.config),
    config_error: loaded.error || null,
    seat: loaded.config ? loaded.config.seat : "",
    space_name: loaded.config ? (loaded.config.space_name || "") : "",
    seat_name: loaded.config ? (loaded.config.seat_name || "") : "",
    machine: loaded.config ? loaded.config.machine : "",
    token_id: loaded.config ? tokenId(loaded.config.token) : "",
    bridge_pid: bridge ? bridge.pid : 0,
    lease_id: lease ? lease.lease_id : "",
    dedup_entries: dedupEntries,
    status,
  }, secrets);
  const human = [
    `target=${TARGET} plugin=${PLUGIN_VERSION} via=${via}`,
    `configured=${payload.configured} seat=${payload.seat || "-"} machine=${payload.machine || "-"}`
      + (payload.token_id ? ` token_id=${payload.token_id}` : ""),
    payload.config_error ? `config_error=${payload.config_error}` : "",
    payload.lease_id ? `lease_id=${payload.lease_id}` : "",
    status
      ? `state=${status.state} connected=${status.connected} stream=${(status.stream || {}).state}`
        + ` delivered=${status.delivered} last_deliver_error=${status.last_deliver_error || "-"}`
      : "本地桥离线：仅显示磁盘脱敏快照（launch 后可见实时状态）",
  ].filter(Boolean);
  emit(payload, flags, human);
  return 0;
}

export async function cmdProbe(flags, deps = {}) {
  const opts = dataOpts(flags);
  const platform = deps.platform || process.platform;
  const loaded = loadCloudConfig(resolveCloudConfigFile(configOpts(flags)));
  const secrets = loaded.config ? [loaded.config.token] : [];
  if (platform !== "win32") {
    const payload = redactObject({
      ok: false,
      target: TARGET,
      error: "platform_unsupported",
      detail: "Gemini 桌面端伴生唤醒仅支持 Windows Electron 桌面端",
    }, secrets);
    emit(payload, flags, ["platform_unsupported：仅支持 Windows Electron 桌面端"]);
    return 2;
  }
  let exe = "";
  try {
    exe = await resolveGeminiExe(flags, loaded.config, resolveStateDir(opts));
  } catch (error) {
    exe = "";
    if (!flags.json) {
      console.error(`[gemini-wake] ${(error && error.message) || error}`);
    }
  }
  const exeRoot = typeof flags["exe-root"] === "string" && flags["exe-root"]
    ? flags["exe-root"] : (exe ? path.dirname(exe) : "");
  const listProcesses = deps.listProcesses || defaultListProcesses;
  let rows = [];
  try { rows = await listProcesses(); } catch { rows = []; }
  const pids = findMainPids(rows, { exeRoot });
  const deliverer = deps.deliverer !== undefined
    ? deps.deliverer : await loadDeliverer(loaded.config);
  let uia = null;
  if (deliverer && typeof deliverer.probe === "function") {
    try {
      uia = await deliverer.probe({
        pid: pids.length ? pids[0] : 0,
        exeRoot,
        chatTitle: loaded.config ? loaded.config.chatTitle : "",
      });
    } catch (error) {
      uia = { ok: false, errorCode: String((error && error.code) || "probe_failed") };
    } finally {
      if (typeof deliverer.close === "function") {
        await deliverer.close().catch(() => {});
      }
    }
  }
  const payload = redactObject({
    ok: true,
    target: TARGET,
    plugin_version: PLUGIN_VERSION,
    platform,
    config_error: loaded.error || null,
    exe,
    exe_root: exeRoot,
    main_pids: pids,
    process_count: rows.length,
    uia_available: Boolean(deliverer),
    uia,
  }, secrets);
  const human = [
    `target=${TARGET} exe=${exe || "-"} exe_root=${exeRoot || "-"}`,
    `主进程 pid=${pids.length ? pids.join(",") : "（未发现）"}（枚举 ${rows.length} 个同名进程）`,
    uia
      ? `UIA：ok=${uia.ok} a11y=${uia.a11yEnabled} mainWindow=${uia.mainWindowFound}`
        + ` busy=${uia.isBusy} error=${uia.errorCode || "-"}`
      : "UIA：不可用（lib/uia_deliver.mjs 未合流或加载失败）",
  ];
  emit(payload, flags, human);
  return 0;
}

async function cmdInstallShortcut(flags, deps = {}) {
  const opts = dataOpts(flags);
  const platform = deps.platform || process.platform;
  if (platform !== "win32") {
    console.error("platform_unsupported：快捷方式挂接仅支持 Windows");
    return 2;
  }
  const dataDir = resolveStateDir(opts);
  const pluginRoot = pluginRootDir();
  const vbsPath = typeof flags.vbs === "string" && flags.vbs
    ? flags.vbs : path.join(pluginRoot, "bin", "gemini-launch.vbs");
  if (!fs.existsSync(vbsPath)) {
    console.error("缺少 bin/gemini-launch.vbs（需 T2 合流后才能挂接，避免写入坏快捷方式）");
    return 2;
  }
  const manager = new ShortcutManager({
    dataDir,
    io: deps.io || createShortcutIo({ pluginRoot }),
    log: logLine([]),
  });
  const lnkPath = typeof flags.lnk === "string" && flags.lnk
    ? flags.lnk : await manager.discover();
  const nodeExe = typeof flags.node === "string" && flags.node ? flags.node : process.execPath;
  const wakeMjs = fileURLToPath(import.meta.url);
  const result = await manager.install(lnkPath, {
    nodeExe, wakeMjs, vbsPath, force: flags.force === true,
  });
  const payload = {
    ok: true,
    target: TARGET,
    lnk: path.resolve(lnkPath),
    already: Boolean(result.already),
    forced: Boolean(result.forced),
    backup: result.backup,
  };
  emit(payload, flags, [
    result.already
      ? `已挂接（幂等）：${payload.lnk}`
      : `已挂接${payload.forced ? "（--force 重挂，已另存新备份）" : ""}：${payload.lnk}`
        + `（备份 ${result.backup}，uninstall-shortcut 可逐字节还原）`,
  ]);
  return 0;
}

async function cmdUninstallShortcut(flags, deps = {}) {
  const opts = dataOpts(flags);
  const platform = deps.platform || process.platform;
  if (platform !== "win32") {
    console.error("platform_unsupported：快捷方式还原仅支持 Windows");
    return 2;
  }
  const dataDir = resolveStateDir(opts);
  const manager = new ShortcutManager({
    dataDir,
    io: deps.io || createShortcutIo({ pluginRoot: pluginRootDir() }),
    log: logLine([]),
  });
  const forget = flags.forget === true;
  const targets = typeof flags.lnk === "string" && flags.lnk
    ? [flags.lnk]
    : manager.status().installed.map((entry) => entry.lnk);
  if (!targets.length) {
    emit({ ok: true, target: TARGET, restored: [] }, flags, ["（未挂接：无需还原）"]);
    return 0;
  }
  const restored = [];
  const forgotten = [];
  const failures = [];
  for (const lnk of targets) {
    try {
      const result = await manager.uninstall(lnk, { forget });
      if (result && result.forgotten) forgotten.push(path.resolve(lnk));
      else restored.push(path.resolve(lnk));
    } catch (error) {
      failures.push({
        lnk: path.resolve(lnk),
        error: String((error && error.code) || "uninstall_failed"),
        detail: redactSecrets(String((error && error.message) || error), []),
      });
    }
  }
  const payload = { ok: failures.length === 0, target: TARGET, restored, forgotten, failures };
  emit(payload, flags, [
    ...restored.map((lnk) => `已逐字节还原：${lnk}`),
    ...forgotten.map((lnk) => `已清除挂接记录（未改动 .lnk）：${lnk}`),
    ...failures.map((item) => `还原失败：${item.lnk}（${item.error}）`),
  ]);
  return failures.length ? 2 : 0;
}

/**
 * 伴生启动：解析 exe → 硬拒无投递器 → 单实例锁 → runCompanion（stub rc=2 容忍）。
 * deps：{ platform, listProcesses, spawnImpl, deliverer, lock, sleep, 以及 runCompanion 超时项 }
 */
export async function cmdLaunch(flags, deps = {}) {
  const platform = deps.platform || process.platform;
  if (platform !== "win32") {
    console.error("platform_unsupported：Gemini 伴生唤醒仅支持 Windows Electron 桌面端");
    return 2;
  }
  const opts = dataOpts(flags);
  const dataDir = resolveStateDir(opts);
  const configFile = resolveCloudConfigFile(configOpts(flags));
  const loaded = loadCloudConfig(configFile);
  if (!loaded.config) {
    console.error(`云端配置不可用：${loaded.error || "missing"}（先 agentc wake setup --target gemini`
      + " 或手工写 gemini-wake-cloud.json）");
    return 2;
  }
  const config = loaded.config;
  const secrets = [config.token];
  const log = logLine(secrets);
  let exePath;
  try {
    exePath = await resolveGeminiExe(flags, config, dataDir);
  } catch (error) {
    console.error(`[gemini-wake] ${(error && error.message) || error}`);
    return 2;
  }
  // P1-2：共享 config 回填 exe/pid，T2 deliverer 持有同一引用即可读到。
  config.geminiExe = exePath;
  config.geminiPid = Number.isInteger(config.geminiPid) ? config.geminiPid : 0;
  const exeRoot = path.dirname(exePath);
  const deliverer = deps.deliverer !== undefined
    ? deps.deliverer : await loadDeliverer(config);
  if (!deliverer || typeof deliverer.deliver !== "function") {
    // P2-3：无投递器时绝不建租约冒充在线（会变成收信黑洞）。
    console.error("deliverer_unavailable：缺少 lib/uia_deliver.mjs（T2 未合流）或加载失败；"
      + "拒绝无投递器上线（先把 UIA 投递模块装齐）");
    return 3;
  }
  const lock = deps.lock
    || new SingleInstanceLock(`${config.url}|${config.machine}|${config.seat}`);
  let locked = false;
  try {
    locked = await lock.acquire();
  } catch (error) {
    console.error(`单实例锁异常：${(error && error.code) || "io"}`);
    return 2;
  }
  if (!locked) {
    emit({ ok: true, target: TARGET, already: true }, flags,
      ["已在运行（单实例锁被占用），本次不重复拉起"]);
    return 0;
  }
  const controller = new AbortController();
  const onSignal = () => controller.abort();
  process.once("SIGINT", onSignal);
  process.once("SIGTERM", onSignal);
  const client = new CloudClient({
    config, dataDir, cloudConfigFile: configFile, deliverer, log,
  });
  const bridge = new LocalBridge({
    file: resolveBridgeFile({ dataDir }),
    token: bridgeToken(),
    getStatus: () => client.status(),
    onConfigReload: async () => {
      const next = loadCloudConfig(configFile);
      if (!next.config) {
        throw new ConfigError(next.error || "config_unavailable", "配置不可用");
      }
      return client.applyConfig(next.config);
    },
    log,
  });
  let bridgeStarted = false;
  let delivererClosed = false;
  const closeDeliverer = async () => {
    // P2-2：常驻 STA worker 必须显式收尾，防 PowerShell 子进程吊住退出。
    if (delivererClosed || typeof deliverer.close !== "function") return;
    delivererClosed = true;
    try {
      await withTimeout(Promise.resolve().then(() => deliverer.close()), 800);
    } catch (error) {
      log(`投递器收尾超时/失败：${(error && error.code) || "io"}`);
    }
  };
  const probeA11y = (pids) => {
    if (!deliverer || typeof deliverer.probe !== "function") return;
    Promise.resolve()
      .then(() => deliverer.probe({ pid: pids[0], exeRoot,
        chatTitle: config.chatTitle || "" }))
      .then((info) => {
        if (info && typeof info.a11yEnabled === "boolean") {
          client.setRuntime({ a11yEnabled: info.a11yEnabled });
        }
      })
      .catch(() => {});
  };
  try {
    const result = await runCompanion({
      exePath,
      exeRoot,
      spawnImpl: deps.spawnImpl,
      listProcesses: deps.listProcesses || defaultListProcesses,
      signal: controller.signal,
      log,
      sleep: deps.sleep,
      pollIntervalMs: deps.pollIntervalMs,
      fastPollIntervalMs: deps.fastPollIntervalMs,
      emptyConfirmMs: deps.emptyConfirmMs,
      launchTimeoutMs: deps.launchTimeoutMs,
      offlineTimeoutMs: deps.offlineTimeoutMs,
      onReady: async (pids) => {
        client.setRuntime({ geminiPid: pids[0] });   // a11y 由探针决定，不硬写 true
        try {
          await bridge.start();
          bridgeStarted = true;
        } catch (error) {
          log(`本地桥启动失败：${(error && error.code) || "io"}`);
        }
        client.start();
        probeA11y(pids);
        emit({
          ok: true,
          target: TARGET,
          gemini_pid: pids[0],
          seat: config.seat,
          bridge: bridgeStarted ? bridge.address() : "",
        }, flags, [
          `Gemini 伴生已上线：pid=${pids[0]} seat=${config.seat}`
            + (bridgeStarted ? ` bridge=${bridge.address()}` : "（本地桥未起）"),
        ]);
      },
      onPidChange: async (pids) => {
        // Squirrel 自动更新接力：主进程换了，投递器 pid 必须跟着换。
        client.setRuntime({ geminiPid: pids[0] });
        log(`Gemini 主进程已切换：pid=${pids[0]}`);
      },
      onExit: async () => {
        await client.stopAndOffline();
        if (bridgeStarted) {
          bridgeStarted = false;
          await bridge.stop();
        }
        await closeDeliverer();
      },
    });
    log(`伴生退出：${result.reason}`);
    return 0;
  } finally {
    process.removeListener("SIGINT", onSignal);
    process.removeListener("SIGTERM", onSignal);
    await closeDeliverer();
    await lock.release();
  }
}

async function main(argv, deps = {}) {
  let parsed;
  try {
    parsed = parseArgs(argv);
  } catch (error) {
    console.error(`[gemini-wake] ${(error && error.message) || error}`);
    console.error(USAGE);
    return 2;
  }
  const { cmd, flags } = parsed;
  if (cmd === "help" || flags.help) {
    console.log(USAGE);
    return 0;
  }
  try {
    if (cmd === "launch") return await cmdLaunch(flags, deps);
    if (cmd === "install-shortcut") return await cmdInstallShortcut(flags, deps);
    if (cmd === "uninstall-shortcut") return await cmdUninstallShortcut(flags, deps);
    if (cmd === "status") return await cmdStatus(flags);
    if (cmd === "probe") return await cmdProbe(flags, deps);
    console.error(USAGE);
    return 2;
  } catch (error) {
    const code = (error && error.code) || "failed";
    console.error(`[gemini-wake] ${code}：${redactSecrets(String((error && error.message) || error), [])}`);
    return 2;
  }
}

const invokedDirectly = (() => {
  try {
    return process.argv[1]
      && path.resolve(process.argv[1]) === path.resolve(fileURLToPath(import.meta.url));
  } catch {
    return false;
  }
})();

if (invokedDirectly) {
  main(process.argv.slice(2)).then((code) => {
    process.exitCode = code;
  });
}

export { main };
