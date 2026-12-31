/** 批57 T2：Gemini 桌面端 Windows UIA 投递适配器（契约 A）。
 *
 * - 常驻 STA Windows PowerShell 5.1 worker（JSON 行协议）；正文只走 stdin，绝不进 argv；
 * - 硬超时（requestTimeoutMs，默认 8000）杀 worker，下次请求自动重建；
 * - 超长正文由 envelope.mjs 在信封内替换为短指针（无落盘），本适配器原样注入 text；
 * - close()：关闭 stdin，500ms 内未退出即强杀，确保 0 残留 PowerShell；
 * - 串行契约：单一常驻 worker，probe 与 deliver 同队列串行互斥；T1 桥状态查询走缓存
 *   快照，不因一次长 deliver 被阻塞；
 * - deliver 支持逐次覆盖 pid/exeRoot（p.pid / p.exeRoot 优先于 config），
 *   且 waitIdle=false 的投递设操作预算下限（默认 15000ms，可注入 minDeliverBudgetMs）；
 * - 错误码严格限定契约 A 的 13 个 <ErrCode>；detail 零正文、64hex 一律脱敏。
 */
import { spawn as nodeSpawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

export const ERR_CODES = Object.freeze([
  'window_unavailable',
  'window_ambiguous',
  'a11y_flag_missing',
  'input_missing',
  'input_draft_present',
  'busy_timeout',
  'chat_not_found',
  'clipboard_non_text',
  'focus_verify_failed',
  'send_unconfirmed',
  'deliver_failed',
  'worker_timeout',
  'platform_unsupported',
]);

const CLOSE_GRACE_MS = 500;
const HEX64_RE = /[0-9a-fA-F]{64}/g;
const WORKER_STDERR_MAX = 160;

function mkError(code, detail, retryable) {
  const err = new Error(detail || code);
  err.code = code;
  err.detail = detail || code;
  err.retryable = retryable !== false;
  return err;
}

function normalizeCode(code) {
  const raw = String(code == null ? '' : code);
  return ERR_CODES.includes(raw) ? raw : 'deliver_failed';
}

function sanitizeDetail(detail, secrets = []) {
  let out = String(detail == null ? '' : detail);
  for (const secret of secrets) {
    if (typeof secret === 'string' && secret.length >= 8) out = out.split(secret).join('[REDACTED]');
  }
  out = out.replace(HEX64_RE, '[REDACTED]');
  return out.replace(/\s+/g, ' ').trim().slice(0, 120);
}

function failure(code, detail, retryable) {
  return {
    ok: false,
    code: normalizeCode(code),
    detail: String(detail || code || 'deliver_failed').slice(0, 160),
    retryable: retryable !== false,
  };
}

function pickBool(explicit, fallback, dflt) {
  if (typeof explicit === 'boolean') return explicit;
  if (typeof fallback === 'boolean') return fallback;
  return dflt;
}

function clampIdleMs(value) {
  return Math.min(600000, Math.max(1000, Math.floor(value)));
}

function waitIdleMs(params, config) {
  const raw = Number(params.waitIdleTimeoutMs);
  if (Number.isFinite(raw) && raw > 0) return clampIdleMs(raw);
  const secs = Number(config.waitIdleTimeoutS);
  if (Number.isFinite(secs) && secs > 0) return clampIdleMs(secs * 1000);
  return 180000;
}

/**
 * 契约 A：createUiaDeliverer({ pluginRoot, config, spawnImpl, log, requestTimeoutMs })
 * 返回 { deliver, probe, close }。spawnImpl 用于依赖注入 mock（测试）。
 */
export function createUiaDeliverer(options = {}) {
  const opts = options || {};
  const pluginRoot = opts.pluginRoot
    ? path.resolve(String(opts.pluginRoot))
    : path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
  const config = opts.config && typeof opts.config === 'object' ? opts.config : {};
  const spawnImpl = typeof opts.spawnImpl === 'function' ? opts.spawnImpl : nodeSpawn;
  const log = typeof opts.log === 'function' ? opts.log : () => {};
  const platform = typeof opts.platform === 'string' ? opts.platform : process.platform;
  const timeoutMs = Number.isFinite(opts.requestTimeoutMs) && opts.requestTimeoutMs > 0
    ? Math.floor(opts.requestTimeoutMs)
    : 8000;
  // P1-3：忙等操作余量（生产恒 15000ms；仅供单测注入更小值做快速回归）
  const idleMargin = Number.isFinite(opts.idleMarginMs) && opts.idleMarginMs >= 0
    ? Math.floor(opts.idleMarginMs)
    : 15000;
  // P2-3：waitIdle=false 的投递操作预算下限（生产 15000ms；单测可注入更小值）
  const minDeliverBudget = Number.isFinite(opts.minDeliverBudgetMs) && opts.minDeliverBudgetMs > 0
    ? Math.floor(opts.minDeliverBudgetMs)
    : 15000;
  const workerPath = path.join(pluginRoot, 'win', 'uia_worker.ps1');

  let child = null;
  let reader = null;
  let seq = 0;
  let closed = false;
  let chain = Promise.resolve();
  const pending = new Map();

  function enqueue(task) {
    const run = chain.then(() => task());
    chain = run.then(() => undefined, () => undefined);
    return run;
  }

  function failAll(code) {
    for (const entry of pending.values()) {
      clearTimeout(entry.timer);
      entry.reject(mkError(code, 'worker_closed', true));
    }
    pending.clear();
  }

  function spawnWorker() {
    const sysRoot = process.env.SystemRoot || 'C:\\Windows';
    const psExe = path.join(sysRoot, 'System32', 'WindowsPowerShell', 'v1.0', 'powershell.exe');
    const args = ['-NoProfile', '-STA', '-ExecutionPolicy', 'Bypass', '-File', workerPath];
    const proc = spawnImpl(psExe, args, { stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true, shell: false });
    if (!proc || !proc.stdin || !proc.stdout) throw mkError('deliver_failed', 'worker_spawn_failed', true);
    if (typeof proc.stdout.setEncoding === 'function') proc.stdout.setEncoding('utf8');
    reader = createInterface({ input: proc.stdout });
    reader.on('line', (line) => {
      const text = String(line == null ? '' : line).trim();
      if (!text) return;
      let msg = null;
      try {
        msg = JSON.parse(text);
      } catch {
        log('worker 输出非 JSON 行（已丢弃）');
        return;
      }
      // P1-1：worker 以 [string]$req.id 回显 ⇒ 双端统一字符串键
      const key = msg && msg.id != null ? String(msg.id) : '';
      const entry = pending.get(key);
      if (!entry) return;
      pending.delete(key);
      clearTimeout(entry.timer);
      entry.resolve(msg);
    });
    if (proc.stderr && typeof proc.stderr.on === 'function') {
      proc.stderr.on('data', (buf) => {
        const brief = sanitizeDetail(String(buf), []);
        if (brief) log(`worker stderr: ${brief.slice(0, WORKER_STDERR_MAX)}`);
      });
    }
    // P2-7：自然退出/错误时同步清 child，下次请求自动重建；stdin 断裂不得冒泡
    const clearChild = () => {
      if (child === proc) {
        child = null;
        if (reader) {
          try { reader.close(); } catch { /* ignore */ }
          reader = null;
        }
      }
      failAll('worker_timeout');
    };
    if (typeof proc.on === 'function') {
      proc.on('error', clearChild);
      proc.on('exit', clearChild);
    }
    if (proc.stdin && typeof proc.stdin.on === 'function') proc.stdin.on('error', () => {});
    child = proc;
    return proc;
  }

  function ensureWorker() {
    if (child) return child;
    return spawnWorker();
  }

  function hardKill(proc) {
    if (!proc) return;
    if (proc.exitCode == null && proc.killed !== true) {
      try { proc.kill(); } catch { /* ignore */ }
    }
    if (platform !== 'win32') return;
    const pid = Number(proc.pid);
    if (!Number.isFinite(pid) || pid <= 0) return;
    // P2-2：系统 taskkill.exe 兜底整棵 PS 子进程树；error 吞掉 + unref 不持事件循环
    const sysRoot = process.env.SystemRoot || 'C:\\Windows';
    try {
      const killer = spawnImpl(path.join(sysRoot, 'System32', 'taskkill.exe'),
        ['/PID', String(pid), '/T', '/F'], { windowsHide: true, stdio: 'ignore' });
      if (killer && typeof killer.on === 'function') killer.on('error', () => {});
      if (killer && typeof killer.unref === 'function') killer.unref();
    } catch { /* ignore */ }
  }

  function killWorker() {
    const proc = child;
    child = null;
    if (reader) {
      try { reader.close(); } catch { /* ignore */ }
      reader = null;
    }
    failAll('worker_timeout');
    hardKill(proc);
  }

  function request(op, payload, timeoutOverride) {
    return enqueue(() => {
      if (platform !== 'win32') {
        return Promise.reject(mkError('platform_unsupported', `platform=${platform}`, false));
      }
      if (closed) return Promise.reject(mkError('deliver_failed', 'deliverer_closed', false));
      let proc = null;
      try {
        proc = ensureWorker();
      } catch (err) {
        return Promise.reject(err);
      }
      // P1-1：单端数字键 + 对端字符串回显 = 恒 miss 假 worker_timeout，必须统一 String
      const id = String(++seq);
      const budget = Number.isFinite(timeoutOverride) && timeoutOverride > 0
        ? Math.floor(timeoutOverride)
        : timeoutMs;
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          if (pending.has(id)) {
            pending.delete(id);
            reject(mkError('worker_timeout', `op=${op}`, true));
          }
          killWorker();
        }, budget);
        pending.set(id, { resolve, reject, timer });
        try {
          proc.stdin.write(`${JSON.stringify({ id, op, payload })}\n`);
        } catch {
          clearTimeout(timer);
          pending.delete(id);
          reject(mkError('deliver_failed', 'worker_write_failed', true));
          killWorker();
        }
      });
    });
  }

  async function deliver(params) {
    const p = params && typeof params === 'object' ? params : {};
    const original = typeof p.text === 'string' ? p.text : '';
    if (!original.trim()) return failure('deliver_failed', 'empty_text', false);
    // P3-8：平台检查前置——非 Windows 直接拒绝，不启动 worker
    if (platform !== 'win32') return failure('platform_unsupported', `platform=${platform}`, false);
    const text = original;
    const payload = {
      text,
      // P2-3：逐次覆盖优先（p.pid / p.exeRoot），缺省回落 config
      pid: Number.isFinite(Number(p.pid)) && Number(p.pid) > 0
        ? Math.floor(Number(p.pid))
        : (Number(config.geminiPid) > 0 ? Math.floor(Number(config.geminiPid)) : 0),
      exeRoot: typeof p.exeRoot === 'string' && p.exeRoot
        ? p.exeRoot
        : String(config.geminiExe || ''),
      chatTitle: typeof p.chatTitle === 'string' ? p.chatTitle : String(config.chatTitle || ''),
      fallbackToCurrentChat: pickBool(p.fallbackToCurrentChat, config.fallbackToCurrentChat, false),
      strictBackground: pickBool(p.strictBackground, config.strictBackground, false),
      waitIdle: pickBool(p.waitIdle, config.waitIdle, true),
      waitIdleTimeoutMs: waitIdleMs(p, config),
    };
    // P2-3：忙等预算 = max(requestTimeoutMs, idle + 操作余量)；waitIdle=false 也保留
    // 操作预算下限（覆盖激活/粘贴/确认整链），可注入 minDeliverBudgetMs 加速单测
    const budget = payload.waitIdle
      ? Math.max(timeoutMs, payload.waitIdleTimeoutMs + idleMargin)
      : Math.max(timeoutMs, minDeliverBudget);
    try {
      const resp = await request('deliver', payload, budget);
      if (resp && resp.ok === true) {
        const mode = resp.mode === 'fallback_paste' ? 'fallback_paste' : 'uia_silent';
        return {
          ok: true,
          mode,
          usedFallback: resp.usedFallback === true || mode === 'fallback_paste',
        };
      }
      const detail = sanitizeDetail(resp && resp.detail, [original, text]);
      return failure(resp && resp.code, detail || 'worker_error', !(resp && resp.retryable === false));
    } catch (err) {
      const detail = sanitizeDetail(err && err.detail, [original, text]);
      return failure(err && err.code, detail || 'worker_error', !(err && err.retryable === false));
    }
  }

  async function probe(params) {
    const p = params && typeof params === 'object' ? params : {};
    const payload = {
      pid: Number.isFinite(Number(p.pid)) ? Math.floor(Number(p.pid)) : 0,
      exeRoot: typeof p.exeRoot === 'string' && p.exeRoot ? p.exeRoot : String(config.geminiExe || ''),
      chatTitle: typeof p.chatTitle === 'string' ? p.chatTitle : String(config.chatTitle || ''),
    };
    const empty = {
      ok: false,
      mainPid: 0,
      a11yEnabled: false,
      mainWindowFound: false,
      windowCount: 0,
      hasEdit: false,
      isBusy: false,
      inputHasDraft: false,
      chatTitleFound: false,
      errorCode: 'window_unavailable',
    };
    try {
      const resp = await request('probe', payload);
      const body = resp && resp.probe && typeof resp.probe === 'object' ? resp.probe : null;
      if (!body) return { ...empty, errorCode: normalizeCode(resp && resp.code) };
      return {
        ok: body.ok === true,
        mainPid: Number(body.mainPid) || 0,
        a11yEnabled: body.a11yEnabled === true,
        mainWindowFound: body.mainWindowFound === true,
        windowCount: Number(body.windowCount) || 0,
        hasEdit: body.hasEdit === true,
        isBusy: body.isBusy === true,
        inputHasDraft: body.inputHasDraft === true,
        chatTitleFound: body.chatTitleFound === true,
        errorCode: body.errorCode ? normalizeCode(body.errorCode) : null,
      };
    } catch (err) {
      return { ...empty, errorCode: normalizeCode(err && err.code) };
    }
  }

  async function close() {
    closed = true;
    const proc = child;
    child = null;
    if (reader) {
      try { reader.close(); } catch { /* ignore */ }
      reader = null;
    }
    failAll('worker_timeout');
    if (!proc) return;
    try { proc.stdin.end(); } catch { /* ignore */ }
    await new Promise((resolve) => {
      let settled = false;
      let timer = null;
      const finish = () => {
        if (settled) return;
        settled = true;
        if (timer) clearTimeout(timer);
        resolve();
      };
      if (typeof proc.once === 'function') {
        try { proc.once('exit', finish); } catch { /* ignore */ }
      }
      timer = setTimeout(() => {
        // P2-2：仅在进程仍活时强杀（提前退出不二次 kill）
        if (proc.exitCode == null && proc.killed !== true) hardKill(proc);
        finish();
      }, CLOSE_GRACE_MS);
    });
    log('UIA worker 已关闭');
  }

  return { deliver, probe, close, workerPath };
}
