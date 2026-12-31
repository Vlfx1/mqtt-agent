// mqtt-agent Gemini 桌面端伴生插件 —— 快捷方式寄生挂接与无损还原（批57 T1 / 契约 A3）。
// 原 .lnk 一律 fs.copyFileSync 逐字节二进制备份（复制后再读回算 SHA-256）；manifest
// 记录原属性与 SHA；卸载前核验 Target/Arguments 未被篡改，还原后复验逐字节一致；
// 重复安装幂等；--force 支持 Squirrel 更新后重挂（另存新唯一备份），--forget 仅清
// 挂接记录绝不覆盖外部 .lnk；备份名一律 path.basename 防路径穿越。
// Arguments 契约（对齐 T2 gemini-launch.vbs）：`//B //Nologo "<vbs>" "<node>" "<wake>"`；
// VBS 自行追加 " launch"，本模块绝不再写 launch（防双参数 bad_args）。
import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { spawn as defaultSpawn } from "node:child_process";
import { BACKUP_DIR_NAME, ConfigError, writeJsonAtomic } from "./config.mjs";

export const MANIFEST_NAME = "manifest.json";
export const LAUNCH_SWITCHES = "//B //Nologo";
const CONTROL_RE = /[\u0000-\u001f\u007f]/;

export function pluginRootDir() {
  return path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
}

/** 仅读 manifest：已挂接条目里指向 Gemini.exe 的原始目标（launch 未配 geminiExe 时兜底）。 */
export function installedGeminiExe(dataDir) {
  const file = path.join(dataDir, BACKUP_DIR_NAME, MANIFEST_NAME);
  try {
    const raw = JSON.parse(fs.readFileSync(file, "utf8"));
    if (!raw || raw.version !== 1 || !raw.entries || typeof raw.entries !== "object") {
      return "";
    }
    for (const entry of Object.values(raw.entries)) {
      const target = entry && entry.original && entry.original.targetPath;
      if (typeof target === "string" && /[\\/]Gemini\.exe$/i.test(target)) return target;
    }
  } catch { /* 缺 manifest 视为未挂接 */ }
  return "";
}

function quoteArg(value, label) {
  const text = String(value || "");
  if (!text || CONTROL_RE.test(text) || text.includes("\"")) {
    throw new ConfigError("bad_path", `${label} 非法（含控制符/引号或为空）`);
  }
  return `"${text}"`;
}

function sha256(buf) {
  return crypto.createHash("sha256").update(buf).digest("hex");
}

/** wscript Arguments 模板展开（//B //Nologo + 三段绝对路径；launch 由 VBS 拼）。 */
export function buildLaunchArguments({ vbsPath, nodeExe, wakeMjs } = {}) {
  const parts = [vbsPath, nodeExe, wakeMjs].map((item, index) => {
    const label = ["vbsPath", "nodeExe", "wakeMjs"][index];
    if (!item || !path.isAbsolute(String(item))) {
      throw new ConfigError("bad_path", `${label} 须为绝对路径`);
    }
    return quoteArg(item, label);
  });
  return `${LAUNCH_SWITCHES} ${parts.join(" ")}`;
}

/** .lnk Arguments 字符串 → 参数数组（引号分组；供测试/自检还原 wscript argv）。 */
export function parseArgvString(text) {
  const out = [];
  const re = /"([^"]*)"|(\S+)/g;
  let match;
  while ((match = re.exec(String(text || ""))) !== null) {
    out.push(match[1] !== undefined ? match[1] : match[2]);
  }
  return out;
}

/** 默认 COM 后端：spawn powershell.exe 执行 T2 的 win/shortcut_io.ps1。 */
export function createShortcutIo({
  pluginRoot = pluginRootDir(), spawnImpl = defaultSpawn, env = process.env,
  timeoutMs = 15000,
} = {}) {
  const ps1 = path.join(pluginRoot, "win", "shortcut_io.ps1");
  const systemRoot = env.SystemRoot || "C:\\Windows";
  const powershell = path.join(systemRoot, "System32", "WindowsPowerShell", "v1.0",
    "powershell.exe");

  function invoke(op, payload) {
    if (!fs.existsSync(ps1)) {
      return Promise.reject(new ConfigError("shortcut_io_missing",
        "缺少 win/shortcut_io.ps1（需 T2 合流）"));
    }
    return new Promise((resolve, reject) => {
      let child;
      try {
        child = spawnImpl(powershell, ["-NoProfile", "-STA", "-ExecutionPolicy",
          "Bypass", "-File", ps1], { stdio: ["pipe", "pipe", "pipe"], windowsHide: true });
      } catch (error) {
        reject(new ConfigError("io_spawn_failed", String((error && error.message) || error)));
        return;
      }
      let out = "";
      let errText = "";
      let done = false;
      const finish = (fn, value) => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        fn(value);
      };
      const timer = setTimeout(() => {
        try { child.kill(); } catch { /* ignore */ }
        finish(reject, new ConfigError("io_timeout", "shortcut_io.ps1 超时"));
      }, Math.max(1000, timeoutMs));
      if (child.stdout && typeof child.stdout.on === "function") {
        if (typeof child.stdout.setEncoding === "function") child.stdout.setEncoding("utf8");
        child.stdout.on("data", (chunk) => {
          if (out.length < 1024 * 1024) out += chunk;
        });
      }
      if (child.stderr && typeof child.stderr.on === "function") {
        if (typeof child.stderr.setEncoding === "function") child.stderr.setEncoding("utf8");
        child.stderr.on("data", (chunk) => {
          if (errText.length < 8192) errText += chunk;
        });
      }
      child.once("error", (error) => {
        finish(reject, new ConfigError("io_spawn_failed",
          String((error && error.message) || error)));
      });
      child.once("exit", () => {
        const lines = out.split(/\r?\n/).map((s) => s.trim()).filter(Boolean);
        const last = lines.length ? lines[lines.length - 1] : "";
        try {
          const parsed = JSON.parse(last);
          finish(resolve, parsed);
        } catch {
          finish(reject, new ConfigError("io_bad_response",
            `shortcut_io.ps1 响应非法：${errText.slice(0, 200)}`));
        }
      });
      try {
        if (child.stdin && typeof child.stdin.on === "function") {
          child.stdin.on("error", () => {});   // 子进程早退时 EPIPE 不炸主路
        }
        child.stdin.write(`${JSON.stringify({ op, ...payload })}\n`);
        child.stdin.end();
      } catch {
        finish(reject, new ConfigError("io_write_failed", "stdin 写入失败"));
      }
    });
  }

  function failCode(resp, fallback) {
    return (resp && (resp.error || resp.code)) || fallback;
  }

  return {
    isReal: true,
    path: ps1,
    async read({ path: lnkPath }) {
      const resp = await invoke("read", { path: lnkPath });
      if (!resp || resp.ok !== true) {
        throw new ConfigError(failCode(resp, "io_read_failed"), "读取快捷方式失败");
      }
      return {
        targetPath: String(resp.targetPath || ""),
        arguments: String(resp.arguments || ""),
        iconLocation: String(resp.iconLocation || ""),
        workingDirectory: String(resp.workingDirectory || ""),
      };
    },
    async write({ path: lnkPath, targetPath, arguments: args, iconLocation, workingDirectory }) {
      const resp = await invoke("write", {
        path: lnkPath, targetPath, arguments: args, iconLocation, workingDirectory,
      });
      if (!resp || resp.ok !== true) {
        throw new ConfigError(failCode(resp, "io_write_failed"), "写入快捷方式失败");
      }
      return { ok: true };
    },
    async specialFolders() {
      const resp = await invoke("special_folders", {});
      if (!resp || resp.ok !== true) {
        throw new ConfigError(failCode(resp, "io_folders_failed"), "解析特殊文件夹失败");
      }
      return { desktop: String(resp.desktop || ""), startMenu: String(resp.startMenu || "") };
    },
  };
}

/** 快捷方式挂接/还原管理器；io 可注入 mock。 */
export class ShortcutManager {
  constructor({
    dataDir, io, env = process.env, now = Date.now, log = () => {},
  }) {
    if (!dataDir) throw new ConfigError("bad_data_dir", "dataDir 必填");
    if (!io || typeof io.read !== "function" || typeof io.write !== "function") {
      throw new ConfigError("bad_io", "io 需实现 read/write");
    }
    this.dataDir = dataDir;
    this.io = io;
    this.env = env;
    this.now = now;
    this.log = log;
    this.backupDir = path.join(dataDir, BACKUP_DIR_NAME);
    this.manifestFile = path.join(this.backupDir, MANIFEST_NAME);
  }

  _key(lnkPath) {
    const abs = path.resolve(lnkPath);
    return process.platform === "win32" ? abs.toLowerCase() : abs;
  }

  _loadManifest() {
    try {
      const raw = JSON.parse(fs.readFileSync(this.manifestFile, "utf8"));
      if (!raw || raw.version !== 1 || !raw.entries || typeof raw.entries !== "object") {
        return { version: 1, entries: {} };
      }
      return { version: 1, entries: raw.entries };
    } catch {
      return { version: 1, entries: {} };
    }
  }

  _saveManifest(manifest) {
    writeJsonAtomic(this.manifestFile, manifest);
  }

  /** 备份文件名：按 lnk 哈希确定性命名；已存在则追加随机后缀保证「每次新唯一」。 */
  _backupName(key) {
    const digest = sha256(key).slice(0, 12);
    const base = `backup-${digest}.lnk`;
    if (!fs.existsSync(path.join(this.backupDir, base))) return base;
    return `backup-${digest}-${crypto.randomBytes(4).toString("hex")}.lnk`;
  }

  entryFor(lnkPath) {
    return this._loadManifest().entries[this._key(lnkPath)] || null;
  }

  /** 已挂接条目里的原始 Gemini.exe（launch 未显式配置 geminiExe 时兜底）。 */
  originalExe() {
    return installedGeminiExe(this.dataDir);
  }

  /** 桌面/开始菜单顶层扫描指向 Gemini.exe 的快捷方式；找不到抛 lnk_not_found。 */
  async discover() {
    let folders;
    try {
      folders = await this.io.specialFolders();
    } catch (error) {
      throw new ConfigError("lnk_not_found",
        `无法解析特殊文件夹：${(error && error.code) || "io"}`);
    }
    const candidates = [];
    for (const dir of [folders.desktop, folders.startMenu]) {
      if (!dir || !fs.existsSync(dir)) continue;
      let names = [];
      try { names = fs.readdirSync(dir); } catch { continue; }
      for (const name of names) {
        if (/\.lnk$/i.test(name)) candidates.push(path.join(dir, name));
      }
    }
    for (const lnk of candidates.slice(0, 100)) {
      try {
        const props = await this.io.read({ path: lnk });
        if (/[\\/]Gemini\.exe$/i.test(String(props.targetPath || ""))) return lnk;
      } catch { /* 跳过不可读项 */ }
    }
    throw new ConfigError("lnk_not_found", "未找到指向 Gemini.exe 的桌面快捷方式");
  }

  /**
   * 挂接：备份原 .lnk → 改写为 wscript.exe 无黑窗伴生入口；重复调用幂等。
   * 外部改写后重挂须显式 force（另存新唯一备份，以当前文件为新原件）。
   * 返回 { ok, already, backup, installed, forced }。
   */
  async install(lnkPath, { nodeExe, wakeMjs, vbsPath, wscriptPath, force = false } = {}) {
    if (!lnkPath || typeof lnkPath !== "string") {
      throw new ConfigError("bad_path", "缺少 .lnk 路径");
    }
    const lnk = path.resolve(lnkPath);
    if (!fs.existsSync(lnk) || !fs.statSync(lnk).isFile()) {
      throw new ConfigError("lnk_not_found", `快捷方式不存在：${lnk}`);
    }
    for (const [label, value] of [["nodeExe", nodeExe], ["wakeMjs", wakeMjs], ["vbsPath", vbsPath]]) {
      if (!value || !path.isAbsolute(String(value))) {
        throw new ConfigError("bad_path", `${label} 须为绝对路径`);
      }
    }
    const systemRoot = this.env.SystemRoot || "C:\\Windows";
    const wscript = wscriptPath || path.join(systemRoot, "System32", "wscript.exe");
    const argsText = buildLaunchArguments({ vbsPath, nodeExe, wakeMjs });
    const manifest = this._loadManifest();
    const key = this._key(lnk);
    const existing = manifest.entries[key];
    let current;
    try { current = await this.io.read({ path: lnk }); } catch (error) {
      throw new ConfigError((error && error.code) || "io_read_failed", "读取快捷方式失败");
    }
    if (existing && this._sameInstall(current, existing.installed)) {
      return { ok: true, already: true, backup: existing.backup,
        installed: existing.installed, forced: false };
    }
    if (existing && !force) {
      throw new ConfigError("shortcut_changed",
        "快捷方式已被外部修改（Target/Arguments 与挂接记录不符），拒绝覆盖；"
        + "确认无误后可用 --force 重挂（会另存新备份）");
    }
    const backupName = this._backupName(key);
    const backupPath = path.join(this.backupDir, backupName);
    try {
      fs.mkdirSync(this.backupDir, { recursive: true, mode: 0o700 });
      fs.copyFileSync(lnk, backupPath);
    } catch (error) {
      throw new ConfigError("backup_failed",
        `备份 .lnk 失败：${(error && error.code) || "io"}`);
    }
    // 复制完成后按「备份文件字节」计算 SHA（而非备份前的内存快照）。
    const backupBytes = fs.readFileSync(backupPath);
    const installed = {
      targetPath: wscript,
      arguments: argsText,
      iconLocation: String(current.iconLocation || ""),
      workingDirectory: String(current.workingDirectory || ""),
    };
    try {
      await this.io.write({ path: lnk, ...installed });
      const verified = await this.io.read({ path: lnk });
      if (!this._sameInstall(verified, installed)) {
        throw new ConfigError("write_verify_failed", "改写后回读 Target/Arguments 不一致");
      }
    } catch (error) {
      // 改写/回读失败时原 .lnk 可能已被覆盖：备份是唯一还原副本，绝不删除。
      this.log(`快捷方式改写失败，保留备份 ${backupName}`);
      throw error instanceof ConfigError ? error
        : new ConfigError("io_write_failed",
          `改写快捷方式失败：${(error && error.message) || error}`);
    }
    manifest.entries[key] = {
      lnk,
      backup: backupName,
      original_sha256: sha256(backupBytes),
      original: {
        targetPath: String(current.targetPath || ""),
        arguments: String(current.arguments || ""),
        iconLocation: String(current.iconLocation || ""),
        workingDirectory: String(current.workingDirectory || ""),
      },
      installed,
      installed_at: new Date(this.now()).toISOString(),
      ...(existing ? { reinstalled: true, previous_backup: String(existing.backup || "") } : {}),
    };
    this._saveManifest(manifest);
    return { ok: true, already: false, backup: backupName,
      installed, forced: Boolean(existing) };
  }

  /**
   * 卸载：核验当前 .lnk 仍是我们的挂接 → 逐字节还原备份 → 复验属性与 SHA-256。
   * forget=true 仅清挂接记录，绝不触碰/覆盖外部 .lnk。
   */
  async uninstall(lnkPath, { forget = false } = {}) {
    const lnk = path.resolve(String(lnkPath || ""));
    const manifest = this._loadManifest();
    const key = this._key(lnk);
    const entry = manifest.entries[key];
    if (!entry) throw new ConfigError("not_installed", "该快捷方式未挂接（无备份记录）");
    if (forget) {
      // 仅清挂接记录：绝不读/写外部 .lnk（Squirrel 改动后的逃生口）。
      delete manifest.entries[key];
      this._saveManifest(manifest);
      return { ok: true, forgotten: true, lnk };
    }
    const rawBackup = String(entry.backup || "");
    const backupName = path.basename(rawBackup);
    if (!backupName || backupName !== rawBackup
        || backupName === "." || backupName === "..") {
      throw new ConfigError("backup_invalid",
        "挂接记录中的备份名非法（疑似路径穿越），拒绝还原");
    }
    const backupPath = path.join(this.backupDir, backupName);
    let current;
    try { current = await this.io.read({ path: lnk }); } catch (error) {
      throw new ConfigError((error && error.code) || "io_read_failed", "读取快捷方式失败");
    }
    if (!this._sameInstall(current, entry.installed)) {
      throw new ConfigError("shortcut_changed",
        "快捷方式已被外部修改（非本插件挂接形态），拒绝覆盖；请人工确认后处理");
    }
    if (!fs.existsSync(backupPath)) {
      throw new ConfigError("backup_missing", "原快捷方式备份缺失，拒绝盲写");
    }
    const bytes = fs.readFileSync(backupPath);
    if (sha256(bytes) !== entry.original_sha256) {
      throw new ConfigError("backup_corrupt", "原快捷方式备份 SHA-256 不符，拒绝还原");
    }
    const tmp = `${lnk}.restore-${crypto.randomBytes(4).toString("hex")}.tmp`;
    try {
      fs.writeFileSync(tmp, bytes);
      fs.renameSync(tmp, lnk);
    } catch (error) {
      try { fs.unlinkSync(tmp); } catch { /* ignore */ }
      throw new ConfigError("io_write_failed",
        `还原快捷方式失败：${(error && error.code) || "io"}`);
    }
    const restoredBytes = fs.readFileSync(lnk);
    if (sha256(restoredBytes) !== entry.original_sha256) {
      throw new ConfigError("restore_verify_failed", "还原后逐字节校验不一致");
    }
    let restored;
    try { restored = await this.io.read({ path: lnk }); } catch {
      throw new ConfigError("io_read_failed", "还原后回读快捷方式失败");
    }
    if (!this._sameProps(restored, entry.original)) {
      throw new ConfigError("restore_verify_failed", "还原后 Target/Arguments/Icon 不一致");
    }
    delete manifest.entries[key];
    this._saveManifest(manifest);
    try { fs.unlinkSync(backupPath); } catch { /* best-effort */ }
    return { ok: true, restored: true, lnk };
  }

  status() {
    const entries = this._loadManifest().entries;
    return {
      ok: true,
      installed: Object.values(entries).map((entry) => ({
        lnk: entry.lnk,
        backup: entry.backup,
        installed_at: entry.installed_at || "",
        original_target: entry.original ? entry.original.targetPath : "",
        reinstalled: Boolean(entry.reinstalled),
      })),
    };
  }

  _sameInstall(current, installed) {
    if (!current || !installed) return false;
    return this._samePath(current.targetPath, installed.targetPath)
      && String(current.arguments || "") === String(installed.arguments || "");
  }

  _sameProps(current, original) {
    if (!current || !original) return false;
    return this._samePath(current.targetPath, original.targetPath)
      && String(current.arguments || "") === String(original.arguments || "")
      && String(current.iconLocation || "") === String(original.iconLocation || "")
      && this._samePath(current.workingDirectory, original.workingDirectory);
  }

  _samePath(left, right) {
    const a = String(left || "");
    const b = String(right || "");
    if (process.platform === "win32") return a.toLowerCase() === b.toLowerCase();
    return a === b;
  }
}
