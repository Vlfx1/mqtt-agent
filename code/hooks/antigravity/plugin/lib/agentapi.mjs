// mqtt-agent Antigravity 插件 —— agentapi 投递（批47 T1 / 契约 A + 批25 适配器口径）。
// Windows 直接 spawn(exe, ["agentapi", ...])，绝不走 agentapi.bat（cmd 展开 %VAR%
// 破坏字节保真）。自带 Windows UTF-16 30000 单元 list2cmdline 等价 argv 预算；
// 超线时不 spawn 超长命令行，改发极简安全指针（msg_id + bus_query 指引，不落盘）。

import fs from "node:fs";
import path from "node:path";
import { spawn } from "node:child_process";
import { redactAll } from "./config.mjs";

export const SAFE_LINE_UNITS = 30000;
export const METADATA_TIMEOUT_MS = 10000;
export const DEFAULT_TITLE = "mqtt-agent";
const OUTPUT_CAP = 64 * 1024;
const MSG_ID_32_RE = /^[0-9a-f]{32}$/i;
const GENERIC_POINTER = "【mqtt-agent 长消息指针】消息正文超长，未注入正文。请调用 bus_query 按接收席位与 msg_id 读取完整消息。";

export class AgentapiError extends Error {
  constructor(code, message) {
    super(message || code);
    this.code = code;
  }
}

function secretsOf(credentials) {
  const out = [];
  for (const key of ["csrfToken", "lsAddress"]) {
    const val = credentials && credentials[key];
    if (typeof val === "string" && val.trim()) out.push(val.trim());
  }
  return out;
}

function redact(text, credentials) {
  return redactAll(text, secretsOf(credentials));
}

/** 构造 agentapi 基础 argv（与 adapter.py:73-102 同口径；禁用 .bat/.cmd）。 */
export function resolveBaseArgv(env = process.env) {
  const exe = String(env.ANTIGRAVITY_AGENTAPI_EXE || "").trim();
  if (exe) {
    const lower = exe.toLowerCase();
    if (lower.endsWith(".bat") || lower.endsWith(".cmd")) {
      throw new AgentapiError("exec_failed",
        "ANTIGRAVITY_AGENTAPI_EXE 不得指向 .bat/.cmd（会破坏字节保真；请指向 language_server.exe）");
    }
    if ((exe.includes("/") || exe.includes("\\")) && !fs.existsSync(exe)) {
      throw new AgentapiError("exec_failed",
        `ANTIGRAVITY_AGENTAPI_EXE 指向的文件不存在：${exe}`);
    }
    const base = path.basename(exe);
    const stem = base.replace(/\.[^.]+$/, "").toLowerCase();
    if (stem === "agentapi") return [exe];
    return [exe, "agentapi"];
  }
  const pathVar = env.PATH || env.Path || "";
  const names = process.platform === "win32"
    ? ["agentapi.exe", "agentapi"]
    : ["agentapi"];
  for (const dir of String(pathVar).split(path.delimiter)) {
    if (!dir) continue;
    for (const name of names) {
      const candidate = path.join(dir, name);
      try {
        const st = fs.statSync(candidate);
        if (!st.isFile()) continue;
        if (process.platform !== "win32") fs.accessSync(candidate, fs.constants.X_OK);
        return [candidate];
      } catch {
        /* 不存在或无执行权限 */
      }
    }
  }
  throw new AgentapiError("missing_env",
    "未找到 agentapi：请设置 ANTIGRAVITY_AGENTAPI_EXE（通常为 Antigravity 的 language_server.exe）");
}

/** CPython subprocess.list2cmdline 的逐行等价实现（MS C runtime 转义规则）。 */
export function list2cmdline(seq) {
  const result = [];
  for (const rawArg of seq) {
    const arg = String(rawArg);
    const bsBuf = [];
    if (result.length) result.push(" ");
    const needquote = arg.includes(" ") || arg.includes("\t") || arg.length === 0;
    if (needquote) result.push("\"");
    for (const c of arg) {
      if (c === "\\") {
        bsBuf.push(c);
      } else if (c === "\"") {
        result.push("\\".repeat(bsBuf.length * 2));
        bsBuf.length = 0;
        result.push("\\\"");
      } else {
        if (bsBuf.length) {
          result.push(...bsBuf);
          bsBuf.length = 0;
        }
        result.push(c);
      }
    }
    if (bsBuf.length) result.push(...bsBuf);
    if (needquote) {
      result.push(...bsBuf);
      result.push("\"");
    }
  }
  return result.join("");
}

export function lineUnits(argv) {
  return Buffer.byteLength(list2cmdline(argv), "utf16le") / 2;
}

function sanitizeRoom(raw) {
  const text = String(raw == null ? "" : raw)
    .replace(/[\u0000-\u001f\u007f]/g, " ")
    .replace(/\s+/g, " ")
    .trim();
  return (text || "default").slice(0, 64);
}

function sanitizeAgent(raw) {
  const text = String(raw == null ? "" : raw)
    .replace(/[\u0000-\u001f\u007f]/g, "")
    .trim();
  if (!text) return "";
  if (text.includes("/")) return text;
  const at = text.indexOf("@");
  if (at > 0 && at < text.length - 1) {
    return `${text.slice(at + 1)}/${text.slice(0, at)}`;
  }
  return "";
}

function agentOf(item = {}) {
  const explicit = sanitizeAgent(item.agent);
  if (explicit) return explicit;
  const ns = typeof item.ns === "string" ? item.ns.trim() : "";
  const seat = typeof item.seat === "string" ? item.seat.trim() : "";
  if (!seat) return "";
  if (seat.includes("/") || seat.includes("@")) return sanitizeAgent(seat);
  return ns ? sanitizeAgent(`${ns}/${seat}`) : "";
}

function pointerGuidance(item) {
  const rawId = item.msgId || item.msg_id || "";
  const msgId = typeof rawId === "string" ? rawId.trim() : "";
  if (!MSG_ID_32_RE.test(msgId)) return "";
  const agent = agentOf(item);
  if (!agent) return "";
  if (item.kind === "group_message") {
    return `bus_query(agent=${JSON.stringify(agent)}, scope="group", room=${JSON.stringify(sanitizeRoom(item.room))}, msg_id="${msgId}")`;
  }
  return `bus_query(agent=${JSON.stringify(agent)}, scope="messages", msg_id="${msgId}")`;
}

function normalizePointerItems(meta = {}) {
  const m = typeof meta === "string" ? { msgId: meta } : (meta || {});
  const norm = (item) => ({
    msgId: (item && (item.msgId || item.msg_id)) || "",
    kind: (item && item.kind) || "message",
    room: (item && item.room) || "",
    ns: (item && item.ns) || "",
    seat: (item && item.seat) || "",
    agent: (item && item.agent) || "",
  });
  if (Array.isArray(m.items) && m.items.length) return m.items.map(norm);
  const msgId = m.msgId || m.msg_id || "";
  if (msgId) {
    return [norm({
      msgId, kind: m.kind, room: m.room, ns: m.ns, seat: m.seat, agent: m.agent,
    })];
  }
  return [];
}

/** 构造极简安全指针提示（仅含 32hex msg_id 与 bus_query 指引，绝不含正文）。 */
export function buildPointerPrompt(meta = {}, { maxItems = Infinity } = {}) {
  const items = normalizePointerItems(meta);
  const limit = Number.isFinite(maxItems) ? Math.max(0, Math.floor(maxItems)) : Infinity;
  if (limit <= 0) return GENERIC_POINTER;
  const guidances = [];
  for (const item of items) {
    const guidance = pointerGuidance(item || {});
    if (guidance) guidances.push(guidance);
    if (guidances.length >= limit) break;
  }
  if (!guidances.length) return GENERIC_POINTER;
  if (guidances.length === 1) {
    return `【mqtt-agent 长消息指针】消息正文超长，未注入正文。请调用 ${guidances[0]} 读取完整消息。`;
  }
  const lines = guidances.map((guidance, index) => `${index + 1}) ${guidance}`);
  const extra = items.length > guidances.length
    ? `（仅列前 ${guidances.length} 条，共 ${items.length} 条）` : "";
  return `【mqtt-agent 长消息指针】${items.length} 条消息正文超长，未注入正文${extra}。请逐条调用：\n${lines.join("\n")}`;
}

export function buildSendArgv(base, { conversationId, title = DEFAULT_TITLE, content }) {
  return [...base, "send-message", `--title=${title}`, conversationId, content];
}

/** 计算最终 argv；超 SAFE_LINE_UNITS 时改发极简安全指针，返回 {argv, pointer}。 */
export function prepareSendArgv(base, conversationId, text, dataDir, title = DEFAULT_TITLE, meta = {}) {
  let resolvedTitle = title;
  let resolvedMeta = meta;
  if (resolvedTitle && typeof resolvedTitle === "object") {
    resolvedMeta = resolvedTitle;
    resolvedTitle = DEFAULT_TITLE;
  }
  const argv = buildSendArgv(base, { conversationId, title: resolvedTitle, content: text });
  if (lineUnits(argv) <= SAFE_LINE_UNITS) return { argv, pointer: false };
  const items = normalizePointerItems(resolvedMeta);
  let maxItems = items.length || 1;
  let content = buildPointerPrompt(resolvedMeta, { maxItems });
  let pointerArgv = buildSendArgv(base, { conversationId, title: resolvedTitle, content });
  while (lineUnits(pointerArgv) > SAFE_LINE_UNITS && maxItems > 1) {
    maxItems = Math.max(1, Math.floor(maxItems / 2));
    content = buildPointerPrompt(resolvedMeta, { maxItems });
    pointerArgv = buildSendArgv(base, { conversationId, title: resolvedTitle, content });
  }
  if (lineUnits(pointerArgv) > SAFE_LINE_UNITS) {
    content = buildPointerPrompt(resolvedMeta, { maxItems: 0 });
    pointerArgv = buildSendArgv(base, { conversationId, title: resolvedTitle, content });
  }
  if (lineUnits(pointerArgv) > SAFE_LINE_UNITS) {
    throw new AgentapiError("exec_failed",
      `安全指针仍超命令行安全线（${SAFE_LINE_UNITS} UTF-16 单元），拒绝 spawn`);
  }
  return { argv: pointerArgv, pointer: true };
}

export function buildSpawnEnv(credentials, baseEnv = process.env) {
  const env = { ...baseEnv };
  if (credentials && credentials.lsAddress) env.ANTIGRAVITY_LS_ADDRESS = credentials.lsAddress;
  if (credentials && credentials.csrfToken) env.ANTIGRAVITY_CSRF_TOKEN = credentials.csrfToken;
  if (credentials && credentials.agentapiExe) env.ANTIGRAVITY_AGENTAPI_EXE = credentials.agentapiExe;
  return env;
}

function spawnCwd(env) {
  const cwd = String(env.ANTIGRAVITY_AGENTAPI_CWD || "").trim();
  return cwd || undefined;
}

/** 运行 agentapi 子进程（shell=false；stdout/stderr 有界采集；超时 kill）。 */
export function runAgentapi(argv, { env, timeoutMs = 60000 } = {}) {
  return new Promise((resolve) => {
    let settled = false;
    let child;
    const outChunks = [];
    const errChunks = [];
    let outLen = 0;
    let errLen = 0;
    let timer = null;
    const finish = (result) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      resolve(result);
    };
    try {
      child = spawn(argv[0], argv.slice(1), {
        shell: false, env, cwd: spawnCwd(env || {}),
        windowsHide: true, stdio: ["ignore", "pipe", "pipe"],
      });
    } catch (error) {
      finish({ code: -1, stdout: "", stderr: "", timedOut: false,
        error: error && error.code ? String(error.code) : "spawn-error" });
      return;
    }
    child.stdout.on("data", (chunk) => {
      if (outLen < OUTPUT_CAP) { outChunks.push(chunk); outLen += chunk.length; }
    });
    child.stderr.on("data", (chunk) => {
      if (errLen < OUTPUT_CAP) { errChunks.push(chunk); errLen += chunk.length; }
    });
    child.on("error", (error) => finish({
      code: -1, stdout: "", stderr: "", timedOut: false,
      error: error && error.code ? String(error.code) : "spawn-error",
    }));
    child.on("close", (code) => finish({
      code: code === null ? -1 : code,
      stdout: Buffer.concat(outChunks).toString("utf8"),
      stderr: Buffer.concat(errChunks).toString("utf8"),
      timedOut: false,
    }));
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        try { child.kill(); } catch { /* ignore */ }
        finish({
          code: -1,
          stdout: Buffer.concat(outChunks).toString("utf8"),
          stderr: Buffer.concat(errChunks).toString("utf8"),
          timedOut: true,
        });
      }, timeoutMs);
      if (typeof timer.unref === "function") timer.unref();
    }
  });
}

export async function sendMessage({
  conversationId, text, credentials, dataDir, title = DEFAULT_TITLE,
  timeoutMs = 60000, msgId = "", kind = "message", room = "",
  ns = "", seat = "", agent = "", items = null,
}) {
  const env = buildSpawnEnv(credentials);
  let base;
  try {
    base = resolveBaseArgv(env);
  } catch (error) {
    throw new AgentapiError(error.code || "missing_env",
      redact(error.message, credentials));
  }
  const { argv, pointer } = prepareSendArgv(
    base, conversationId, text, dataDir, title,
    { msgId, kind, room, ns, seat, agent, items });
  const r = await runAgentapi(argv, { env, timeoutMs });
  if (r.timedOut) {
    throw new AgentapiError("timeout",
      redact(`agentapi send-message 超时（${timeoutMs}ms）`, credentials));
  }
  if (r.error) {
    throw new AgentapiError("exec_failed",
      redact(`agentapi 启动失败：${r.error}`, credentials));
  }
  if (r.code !== 0) {
    const out = `${r.stdout || ""}${r.stderr || ""}`.trim();
    throw new AgentapiError("exec_failed",
      redact(`agentapi send-message 失败（rc=${r.code}）：${out.slice(0, 300)}`,
        credentials));
  }
  return { ok: true, mode: "direct", pointer };
}

export function classifyNotFound(output) {
  const low = String(output || "").toLowerCase();
  return ["notfound", "not_found", "not-found", "not found"].some((tok) => low.includes(tok));
}

/** 目标会话验活：{state: "ok"|"not_found"|"unreachable"|"missing_env"}。 */
export async function getConversationMetadata(conversationId, {
  credentials, timeoutMs = METADATA_TIMEOUT_MS,
} = {}) {
  const env = buildSpawnEnv(credentials);
  let base;
  try {
    base = resolveBaseArgv(env);
  } catch (error) {
    return { state: "missing_env", detail: redact(error.message, credentials) };
  }
  const argv = [...base, "get-conversation-metadata", conversationId];
  const r = await runAgentapi(argv, { env, timeoutMs });
  if (r.timedOut) return { state: "unreachable", detail: "timeout" };
  if (r.error) return { state: "unreachable", detail: redact(r.error, credentials) };
  if (r.code !== 0) {
    const out = `${r.stdout || ""}${r.stderr || ""}`.trim();
    const kind = classifyNotFound(out) ? "not_found" : "unreachable";
    return { state: kind, detail: redact(out.slice(0, 200), credentials) };
  }
  return { state: "ok", detail: "" };
}
