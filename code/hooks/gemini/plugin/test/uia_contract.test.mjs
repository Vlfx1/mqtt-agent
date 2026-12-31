/** 批57 T2：契约 A 单测（mock spawn 模拟常驻 STA worker 行协议）。
 * 覆盖：13 错误码导出、纯 UIA 成功且正文只走 stdin、参数覆盖与缺省合并、
 * 超长正文不落盘（原样注入）、错误码透传/未知码归一、超时杀 worker、非 Windows
 * 平台优雅拒绝、probe 形状、close 500ms 强清零、stderr 与 detail 脱敏；
 * L3 返工回归：字符串 id 回显、忙等预算不被 requestTimeoutMs 误杀、
 * worker 意外退出后自动重建、VBS 反斜杠转义与 cscript 语法门禁；
 * S2 返工回归：粘贴前序列号/粘贴后内容双核验、Find-Send 黑名单隔离实跑、
 * taskkill 抛错与 close 早退健壮性、pid/exeRoot 逐次覆盖、waitIdle=false 预算下限、
 * 全量临时目录登记并在 after 断言 %TEMP% 净增 = 0。
 */
import { after, test } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { PassThrough } from 'node:stream';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createUiaDeliverer, ERR_CODES } from '../lib/uia_deliver.mjs';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const PLUGIN_ROOT = path.resolve(HERE, '..');

// S2 卫生（批69 T2）：只登记本进程创建的临时目录，after 逐个销毁断言——
// 不再扫共享 os.tmpdir() 前缀（并发跑多份 node --test 时会误把他人目录判残留）。
const TEMP_DIRS = [];
function tmpDir(prefix) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  TEMP_DIRS.push(dir);
  return dir;
}

after(() => {
  for (const dir of TEMP_DIRS) {
    try {
      fs.rmSync(dir, { recursive: true, force: true });
    } catch {
      /* 占用中不阻断清理断言 */
    }
  }
  const alive = TEMP_DIRS.filter((dir) => fs.existsSync(dir));
  assert.deepEqual(alive, [], `测试临时目录未清理：${alive.join(', ')}`);
});

function makeMock(options = {}) {
  const handler = typeof options.handler === 'function' ? options.handler : () => null;
  const exitOnStdinEnd = options.exitOnStdinEnd !== false;
  const state = { spawns: [], requests: [], children: [] };
  function spawnImpl(file, args, opts) {
    if (options.throwOnTaskkill && String(file).toLowerCase().includes('taskkill')) {
      throw new Error('mock taskkill spawn failure');
    }
    const child = new EventEmitter();
    child.stdout = new PassThrough();
    child.stderr = new PassThrough();
    child.killed = false;
    if (Number.isFinite(options.childPid)) child.pid = options.childPid;
    child.stdinEnded = false;
    child.stdin = {
      write(chunk) {
        const line = String(chunk).trim();
        let req = null;
        try {
          req = JSON.parse(line);
        } catch {
          return true;
        }
        state.requests.push({ req, file, args, opts });
        const reply = handler(req, child);
        const emit = (body) => {
          try {
            child.stdout.write(`${JSON.stringify(body)}\n`);
          } catch {
            /* 已关闭 */
          }
        };
        if (reply && typeof reply.delayMs === 'number' && reply.body) {
          setTimeout(() => emit(reply.body), reply.delayMs);
        } else if (reply) {
          queueMicrotask(() => emit(reply));
        }
        return true;
      },
      end() {
        child.stdinEnded = true;
        if (exitOnStdinEnd) queueMicrotask(() => child.emit('exit', 0, null));
      },
    };
    child.kill = () => {
      child.killed = true;
      queueMicrotask(() => child.emit('exit', null, 'SIGKILL'));
      return true;
    };
    state.spawns.push({ file, args, opts });
    state.children.push(child);
    return child;
  }
  return { spawnImpl, state };
}

function newDeliverer(extra = {}) {
  const logs = [];
  const mock = makeMock(extra.mock);
  const deliverer = createUiaDeliverer({
    pluginRoot: PLUGIN_ROOT,
    config: extra.config || {},
    spawnImpl: mock.spawnImpl,
    log: (line) => logs.push(String(line)),
    requestTimeoutMs: extra.requestTimeoutMs || 500,
    idleMarginMs: extra.idleMarginMs,
    // 测试给较小操作预算下限，避免 waitIdle=false 用例等满生产 15s
    minDeliverBudgetMs: extra.minDeliverBudgetMs ?? 150,
    platform: extra.platform,
  });
  return { deliverer, mock, logs };
}

test('契约导出：13 个错误码与契约 A 完全一致', () => {
  const expected = [
    'window_unavailable', 'window_ambiguous', 'a11y_flag_missing',
    'input_missing', 'input_draft_present', 'busy_timeout',
    'chat_not_found', 'clipboard_non_text', 'focus_verify_failed',
    'send_unconfirmed', 'deliver_failed', 'worker_timeout',
    'platform_unsupported',
  ];
  assert.equal(ERR_CODES.length, 13);
  assert.deepEqual([...ERR_CODES].sort(), expected.sort());
});

test('投递：纯 UIA 成功且正文只走 stdin（不进 argv）', async () => {
  const body = 'S3CR3T-正文-' + 'x'.repeat(40);
  const { deliverer, mock } = newDeliverer({
    mock: {
      handler: (req) => (req.op === 'deliver'
        ? { id: req.id, ok: true, mode: 'uia_silent', usedFallback: false }
        : { id: req.id, ok: true }),
    },
    config: { chatTitle: '工作台', waitIdleTimeoutS: 180, geminiExe: 'C:\\mock\\gemini' },
  });
  const res = await deliverer.deliver({ msgId: 'abc12345', text: body });
  assert.deepEqual(res, { ok: true, mode: 'uia_silent', usedFallback: false });
  const sent = mock.state.requests[0];
  assert.equal(sent.req.op, 'deliver');
  assert.equal(sent.req.payload.text, body);
  assert.equal(sent.req.payload.chatTitle, '工作台');
  assert.equal(sent.req.payload.strictBackground, false);
  assert.equal(sent.req.payload.waitIdleTimeoutMs, 180000);
  assert.equal(sent.req.payload.exeRoot, 'C:\\mock\\gemini');
  const argv = mock.state.spawns[0].args.join(' ');
  assert.equal(argv.includes('S3CR3T'), false);
  assert.equal(mock.state.spawns[0].opts.shell, false);
  assert.ok(mock.state.spawns[0].args.includes('-STA'));
  assert.ok(mock.state.spawns[0].file.toLowerCase().endsWith('powershell.exe'));
  await deliverer.close();
});

test('参数覆盖与缺省合并：strictBackground/waitIdle/chatTitle/超时', async () => {
  const { deliverer, mock } = newDeliverer({
    mock: {
      handler: (req) => ({ id: req.id, ok: false, code: 'input_draft_present', detail: 'composer_not_empty', retryable: false }),
    },
    config: { chatTitle: '默认标题', strictBackground: false, waitIdle: false, waitIdleTimeoutS: 30 },
  });
  const res = await deliverer.deliver({
    msgId: 'm1',
    text: 'hello',
    chatTitle: '',
    strictBackground: true,
    waitIdle: true,
    fallbackToCurrentChat: true,
    waitIdleTimeoutMs: 5000,
  });
  const payload = mock.state.requests[0].req.payload;
  assert.equal(payload.chatTitle, '');
  assert.equal(payload.strictBackground, true);
  assert.equal(payload.waitIdle, true);
  assert.equal(payload.fallbackToCurrentChat, true);
  assert.equal(payload.waitIdleTimeoutMs, 5000);
  assert.equal(res.ok, false);
  assert.equal(res.code, 'input_draft_present');
  assert.equal(res.retryable, false);
  await deliverer.close();
});

test('超长正文不再落盘：原样注入且无 oversize 残留', async () => {
  const body = 'A'.repeat(4500);
  const { deliverer, mock } = newDeliverer({
    mock: { handler: (req) => ({ id: req.id, ok: true, mode: 'uia_silent' }) },
  });
  assert.equal(deliverer.oversizeDir, undefined, '不得暴露 oversizeDir');
  const res = await deliverer.deliver({ msgId: 'deadbeef99', text: body });
  assert.equal(res.ok, true);
  assert.equal(Object.hasOwn(res, 'oversizePath'), false, '不得返回 oversizePath');
  const injected = mock.state.requests[0].req.payload.text;
  assert.equal(injected, body, '超长文本原样交 envelope 层处理，不在此落盘改写');
  const src = fs.readFileSync(path.join(PLUGIN_ROOT, 'lib', 'uia_deliver.mjs'), 'utf8');
  for (const marker of ['gemini-oversize', 'writeOversize', 'pruneOversize', 'diskText', 'oversizePath']) {
    assert.equal(src.includes(marker), false, `uia_deliver 仍残留落盘逻辑：${marker}`);
  }
  await deliverer.close();
});

test('worker 错误码透传、未知码归一与正文/64hex 脱敏', async () => {
  const body = 'S3CR3T-LEAK-' + 'y'.repeat(30);
  const hex = 'a'.repeat(64);
  const { deliverer } = newDeliverer({
    mock: {
      handler: (req) => (String(req.id) === '1'
        ? { id: String(req.id), ok: false, code: 'input_draft_present', detail: `composer_not_empty ${body} ${hex}`, retryable: false }
        : { id: String(req.id), ok: false, code: 'not_a_real_code', detail: 'x', retryable: true }),
    },
  });
  const first = await deliverer.deliver({ msgId: 'm1', text: body });
  assert.equal(first.ok, false);
  assert.equal(first.code, 'input_draft_present');
  assert.equal(first.retryable, false);
  assert.equal(first.detail.includes('S3CR3T'), false);
  assert.ok(first.detail.includes('[REDACTED]'));
  const second = await deliverer.deliver({ msgId: 'm2', text: 'ok' });
  assert.equal(second.code, 'deliver_failed');
  await deliverer.close();
});

test('worker 超时：返回 worker_timeout 并强杀重建', async () => {
  const { deliverer, mock } = newDeliverer({
    requestTimeoutMs: 120,
    mock: { handler: () => null },
  });
  const started = performance.now();
  const res = await deliverer.deliver({ msgId: 't1', text: 'timeout-body', waitIdle: false });
  const elapsed = performance.now() - started;
  assert.equal(res.ok, false);
  assert.equal(res.code, 'worker_timeout');
  assert.equal(res.retryable, true);
  assert.ok(elapsed >= 100, `elapsed=${elapsed}`);
  assert.equal(mock.state.children[0].killed, true);
  await deliverer.close();
});

test('非 Windows 平台优雅拒绝平台不支持', async () => {
  const { deliverer, mock } = newDeliverer({ platform: 'linux' });
  const res = await deliverer.deliver({ msgId: 'p1', text: 'hi' });
  assert.equal(res.ok, false);
  assert.equal(res.code, 'platform_unsupported');
  assert.equal(res.retryable, false);
  const probeRes = await deliverer.probe({});
  assert.equal(probeRes.ok, false);
  assert.equal(probeRes.errorCode, 'platform_unsupported');
  assert.equal(mock.state.spawns.length, 0);
  await deliverer.close();
});

test('probe 形状对齐契约 A 且错误码归一', async () => {
  const probeBody = {
    ok: true, mainPid: 4321, a11yEnabled: true, mainWindowFound: true,
    windowCount: 1, hasEdit: true, isBusy: false, inputHasDraft: false,
    chatTitleFound: true, errorCode: null,
  };
  const { deliverer } = newDeliverer({
    mock: {
      handler: (req) => (String(req.id) === '1'
        ? { id: String(req.id), ok: true, probe: probeBody }
        : { id: String(req.id), ok: false, code: 'window_ambiguous' }),
    },
  });
  const okRes = await deliverer.probe({ chatTitle: '工作台' });
  assert.deepEqual(okRes, probeBody);
  const badRes = await deliverer.probe({});
  assert.equal(badRes.ok, false);
  assert.equal(badRes.errorCode, 'window_ambiguous');
  assert.equal(badRes.mainWindowFound, false);
  await deliverer.close();
});

test('close 500ms 强清零：stdin EOF 后强杀残留 worker', async () => {
  const { deliverer, mock } = newDeliverer({
    mock: {
      exitOnStdinEnd: false,
      handler: (req) => ({ id: req.id, ok: true, mode: 'uia_silent' }),
    },
  });
  await deliverer.deliver({ msgId: 'c1', text: 'close-body' });
  const child = mock.state.children[0];
  const started = performance.now();
  await deliverer.close();
  const elapsed = performance.now() - started;
  assert.equal(child.stdinEnded, true);
  assert.equal(child.killed, true);
  assert.ok(elapsed >= 450, `elapsed=${elapsed}`);
  assert.ok(elapsed < 3000, `elapsed=${elapsed}`);
});

test('stderr 与日志脱敏：64hex 不落明文', async () => {
  const hex = 'b'.repeat(64);
  const { deliverer, logs, mock } = newDeliverer({
    mock: { handler: (req) => ({ id: req.id, ok: true, mode: 'uia_silent' }) },
  });
  await deliverer.deliver({ msgId: 's1', text: 'stderr-body' });
  mock.state.children[0].stderr.write(`token=${hex}\n`);
  await new Promise((resolve) => setTimeout(resolve, 30)); // tiny settle: stderr chunk flush
  const joined = logs.join('\n');
  assert.equal(joined.includes(hex), false);
  assert.ok(joined.includes('[REDACTED]'));
  await deliverer.close();
});

const PS_AST_SCRIPT = [
  '[Console]::OutputEncoding=[System.Text.Encoding]::UTF8',
  '$errs=$null; $t=$null',
  '$ast=[System.Management.Automation.Language.Parser]::ParseFile($env:MQTT_PS_FILE,[ref]$t,[ref]$errs)',
  '$funcs=@($ast.FindAll({param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst]},$true) | ForEach-Object { $_.Name })',
  '$cmds=@($ast.FindAll({param($n) $n -is [System.Management.Automation.Language.CommandAst]},$true) | ForEach-Object { $_.GetCommandName() } | Where-Object { $_ })',
  '$strs=@($ast.FindAll({param($n) $n -is [System.Management.Automation.Language.StringConstantExpressionAst]},$true) | ForEach-Object { $_.Value })',
  '$vars=@($ast.FindAll({param($n) $n -is [System.Management.Automation.Language.VariableExpressionAst]},$true) | ForEach-Object { $_.VariablePath.UserPath } | Sort-Object -Unique)',
  '$members=@(@($ast.FindAll({param($n) $n -is [System.Management.Automation.Language.InvokeMemberExpressionAst]},$true) | ForEach-Object { $_.Member.Value }) + @($ast.FindAll({param($n) $n -is [System.Management.Automation.Language.MemberExpressionAst]},$true) | ForEach-Object { $_.Member.Value }) | Where-Object { $_ })',
  '$memberAccess=@($ast.FindAll({param($n) $n -is [System.Management.Automation.Language.MemberExpressionAst]},$true) | ForEach-Object { $_.Member.Value } | Where-Object { $_ })',
  '$assignVars=@($ast.FindAll({param($n) $n -is [System.Management.Automation.Language.AssignmentStatementAst]},$true) | ForEach-Object { $_.Left.Extent.Text } | Where-Object { $_ })',
  '@{ errors=$errs.Count; funcs=$funcs; cmds=$cmds; strs=$strs; vars=$vars; members=$members; memberAccess=$memberAccess; assignVars=$assignVars } | ConvertTo-Json -Compress -Depth 5',
].join('\n');
function psAst(file) {
  const psExe = path.join(process.env.SystemRoot || 'C:\\Windows', 'System32',
    'WindowsPowerShell', 'v1.0', 'powershell.exe');
  if (!fs.existsSync(psExe)) return null;
  const run = spawnSync(psExe, ['-NoProfile', '-Command', PS_AST_SCRIPT],
    { encoding: 'utf8', timeout: 30000, env: { ...process.env, MQTT_PS_FILE: file } });
  assert.equal(run.status, 0,
    `WinPS AST 解析失败（${path.basename(file)}）：${(run.stderr || '').slice(0, 300)}`);
  return JSON.parse((run.stdout || '').trim());
}
const EXACT_AST_KEYS = new Set(['funcs', 'cmds', 'vars', 'members', 'memberAccess', 'assignVars']);
function hasToken(list, needle, exact) {
  return (list || []).some((x) => (exact ? String(x) === needle : String(x).includes(needle)));
}
function requireAstTokens(ast, file, spec) {
  for (const key of ['funcs', 'cmds', 'strs', 'vars', 'members', 'memberAccess', 'assignVars']) {
    const exact = EXACT_AST_KEYS.has(key);
    for (const token of spec[key] || []) {
      assert.ok(hasToken(ast[key], token, exact),
        `${file} PS AST 缺 ${key} 项：${token}（精确=${exact}）`);
    }
  }
}

test('worker 源码契约：行协议/stdin 正文/五道护栏（PS AST 结构断言 + 禁危险命令红线）', () => {
  const workerPath = path.join(PLUGIN_ROOT, 'win', 'uia_worker.ps1');
  const probePath = path.join(PLUGIN_ROOT, 'win', 'uia_probe.ps1');
  const shortcutPath = path.join(PLUGIN_ROOT, 'win', 'shortcut_io.ps1');
  const vbsPath = path.join(PLUGIN_ROOT, 'bin', 'gemini-launch.vbs');
  const workerBytes = fs.readFileSync(workerPath);
  assert.deepEqual([...workerBytes.subarray(0, 3)], [0xef, 0xbb, 0xbf], 'worker 必须 UTF-8 BOM');
  const worker = fs.readFileSync(workerPath, 'utf8');
  const probe = fs.readFileSync(probePath, 'utf8');
  const shortcut = fs.readFileSync(shortcutPath, 'utf8');
  const vbs = fs.readFileSync(vbsPath, 'utf8');
  // .ps1 自限 ≤400 行（README/评审口径）
  assert.ok(worker.split('\n').length <= 401, `worker 行数 ${worker.split('\n').length} > 400`);
  // A 类红线：禁动态命令执行面（正文只走 stdin 行协议）
  assert.equal(worker.includes('Invoke-Expression'), false);
  assert.equal(worker.includes('-Command'), false);
  // 结构断言：PS AST 函数/命令/字符串/变量/成员调用（不再逐条锁源码标记串）
  const wAst = psAst(workerPath);
  if (wAst) {
    assert.equal(wAst.errors, 0, 'worker PS AST 语法错误');
    requireAstTokens(wAst, 'uia_worker.ps1', {
      funcs: ['Invoke-Deliver', 'Invoke-Probe', 'Read-Input', 'Test-DocTitle',
        'Find-Send', 'Get-Sidebar', 'In-Sidebar', 'Test-Selected', 'Wait-Pasted',
        'Test-SendLike', 'Test-Focus'],
      cmds: ['ConvertFrom-Json', 'ConvertTo-Json', 'New-Object', 'Get-CimInstance'],
      strs: ['CanIncludeInClipboardHistory', 'CanUploadToCloudClipboard',
        '--force-renderer-accessibility',
        'strictBackground', 'chat_not_found', 'fallbackToCurrentChat',
        'input_draft_present', 'residual_not_cleared', 'post_switch_',
        'clipboard_changed_pre_paste', 'paste_not_confirmed',
        'fg_or_focus_lost_before_enter', '(^|\\s)--type='],
      vars: ['SEND_DENY', 'hwnd'],
      members: ['OpenStandardInput', 'ReadLine', 'GetClipboardSequenceNumber',
        'GetForegroundWindow', 'Clear', 'SetData', 'FocusedElement'],
      memberAccess: ['FocusedElement', 'hwnd'],
    });
    const hwndAssigns = (wAst.assignVars || [])
      .filter((x) => String(x).trim() === '$hwnd').length;
    assert.ok(hwndAssigns >= 3,
      `worker 侧栏/切换路径 $hwnd 赋值不足 3 次（仅 ${hwndAssigns} 次）`);
  } else {
    for (const marker of ['OpenStandardInput', 'ReadLine', 'ConvertFrom-Json',
      'CanIncludeInClipboardHistory', 'CanUploadToCloudClipboard',
      '--force-renderer-accessibility', 'Test-Focus', 'FocusedElement',
      '$hwnd = [IntPtr]$rw2.hwnd',
      'strictBackground', 'chat_not_found', 'fallbackToCurrentChat',
      'input_draft_present', 'residual_not_cleared', 'post_switch_',
      'clipboard_changed_pre_paste', 'paste_not_confirmed',
      'fg_or_focus_lost_before_enter', '(^|\\s)--type=']) {
      assert.ok(worker.includes(marker), `worker 缺护栏结构：${marker}`);
    }
  }
  const sAst = psAst(shortcutPath);
  if (sAst) {
    assert.equal(sAst.errors, 0, 'shortcut_io PS AST 语法错误');
    requireAstTokens(sAst, 'shortcut_io.ps1', {
      funcs: ['Out-Json', 'Fail'],
      strs: ['special_folders', 'WScript.Shell', 'arguments_not_string'],
      members: ['CreateShortcut', 'ReleaseComObject'],
    });
  } else {
    for (const marker of ['special_folders', 'WScript.Shell', 'CreateShortcut',
      'arguments_not_string', 'ReleaseComObject']) {
      assert.ok(shortcut.includes(marker), `shortcut_io 缺结构：${marker}`);
    }
  }
  const pAst = psAst(probePath);
  if (pAst) {
    assert.equal(pAst.errors, 0, 'uia_probe PS AST 语法错误');
    requireAstTokens(pAst, 'uia_probe.ps1', {
      funcs: ['Emit-Fail'],
      strs: ['uia_worker.ps1', 'OutputEncoding'],
      members: ['ReadLineAsync', 'ReadToEndAsync'],
    });
  } else {
    for (const marker of ['uia_worker.ps1', 'ReadLineAsync', 'OutputEncoding',
      'ReadToEndAsync', 'Emit-Fail']) {
      assert.ok(probe.includes(marker), `uia_probe 缺结构：${marker}`);
    }
  }
  // VBS 无 PS 解析器：保留静默启动与引号转义安全结构锚
  assert.ok(vbs.includes('WScript.Shell'));
  assert.ok(vbs.includes('Run cmd, 0, False'), 'vbs 必须 window style 0 静默启动');
  assert.ok(vbs.includes('String(bl * 2 + 1, Chr(92))'), 'vbs 缺引号前反斜杠转义');
  assert.ok(vbs.includes('String(bl * 2, Chr(92))'), 'vbs 缺结尾连续反斜杠转义');
  // deliverer 的 taskkill / pid / exeRoot / 预算下限由行为测试覆盖（超时、
  // taskkill 抛错、逐次覆盖 pid/exeRoot、waitIdle 预算），不再锁源码标记串。
});

test('P2-3：uia_worker.ps1 ≤370L + WinPS Parser::ParseFile 0 error + Test-DocTitle FindAll 收紧', (t) => {
  const workerPath = path.join(PLUGIN_ROOT, 'win', 'uia_worker.ps1');
  const raw = fs.readFileSync(workerPath, 'utf8');
  const lines = raw.endsWith('\n') ? raw.split('\n').length - 1 : raw.split('\n').length;
  assert.ok(lines <= 370, `uia_worker.ps1 行数 ${lines} > 370`);
  assert.match(raw, /function\s+Test-DocTitle[\s\S]*?ControlType\]::Document[\s\S]*?FindAll\(/,
    'Test-DocTitle 必须用 FindAll 遍历全部 Document');
  assert.equal(raw.includes('$dn.Contains($want)'), false, '短标题 Contains 匹配未收紧');
  assert.ok(raw.includes("$want.Length -ge 4 -and $wn.StartsWith($want + ' - ')"),
    '窗口名分支缺短标题守卫');
  assert.ok(raw.includes('doc=$byDoc sidebar=$side'), 'Invoke-Probe 缺诊断信息');
  const psExe = path.join(process.env.SystemRoot || 'C:\\Windows', 'System32',
    'WindowsPowerShell', 'v1.0', 'powershell.exe');
  if (!fs.existsSync(psExe)) {
    t.skip('WinPS 不可用（非 Windows）');
    return;
  }
  const script = "$errs=$null; $t=$null; [void][System.Management.Automation.Language.Parser]::ParseFile($env:MQTT_UIA_WORKER, [ref]$t, [ref]$errs); Write-Output ('AST_ERRORS=' + $errs.Count)";
  const run = spawnSync(psExe, ['-NoProfile', '-Command', script],
    { encoding: 'utf8', timeout: 30000, env: { ...process.env, MQTT_UIA_WORKER: workerPath } });
  assert.equal(run.status, 0, `WinPS AST 解析执行失败：${(run.stderr || '').slice(0, 300)}`);
  const out = (run.stdout || '').trim();
  assert.match(out, /AST_ERRORS=0/, `uia_worker.ps1 WinPS AST 存在语法错误：${out}`);
});

test('P1-2/S2：Find-Send 隔离实跑——Send 禁用时不得选中邻近 mic/attach，submit-feedback 亦不得选中', (t) => {
  const psExe = path.join(process.env.SystemRoot || 'C:\\Windows', 'System32',
    'WindowsPowerShell', 'v1.0', 'powershell.exe');
  if (!fs.existsSync(psExe)) {
    t.skip('WinPS 不可用（非 Windows）');
    return;
  }
  const workerPath = path.join(PLUGIN_ROOT, 'win', 'uia_worker.ps1');
  const dir = tmpDir('gemini-findsend-');
  const scriptPath = path.join(dir, 'find-send.test.ps1');
  const lines = [
    "$ErrorActionPreference = 'Stop'",
    `$src = [System.IO.File]::ReadAllText('${workerPath.replace(/\\/g, '/')}')`,
    "$s = $src.IndexOf('# >>> send-select-test-begin')",
    "$e = $src.IndexOf('# <<< send-select-test-end')",
    "if ($s -lt 0 -or $e -le $s) { throw 'marker missing' }",
    '. ([scriptblock]::Create($src.Substring($s, $e - $s)))',
    'function New-Rect($l, $t, $w, $h) { [pscustomobject]@{ Left = $l; Top = $t; Width = $w; Height = $h; Right = ($l + $w); Bottom = ($t + $h) } }',
    'function New-Btn($name, $autoId, $enabled, $rect) { [pscustomobject]@{ Name = $name; AutoId = $autoId; Enabled = $enabled; Rect = $rect } }',
    '$ir = New-Rect 100 500 800 120',
    '$input = [pscustomobject]@{ Current = [pscustomobject]@{ BoundingRectangle = $ir } }',
    '$btnsA = @((New-Btn \'microphone\' \'microphone\' $true (New-Rect 880 540 24 24)), (New-Btn \'send\' \'send-button\' $false (New-Rect 880 580 24 24)))',
    '$btnsB = @((New-Btn \'submit-feedback\' \'submit-feedback\' $true (New-Rect 880 560 24 24)))',
    '$btnsC = @((New-Btn \'send\' \'send-button\' $true (New-Rect 880 580 24 24)))',
    '$rA = Find-Send $btnsA $input',
    '$rB = Find-Send $btnsB $input',
    '$rC = Find-Send $btnsC $input',
    '@{ a = ($null -eq $rA); b = ($null -eq $rB); autoId = $(if ($rC) { $rC.AutoId } else { \'\' }) } | ConvertTo-Json -Compress',
  ];
  fs.writeFileSync(scriptPath, lines.join('\n'), 'utf8');
  const run = spawnSync(psExe, ['-NoProfile', '-STA', '-ExecutionPolicy', 'Bypass', '-File', scriptPath],
    { encoding: 'utf8', timeout: 60000 });
  assert.equal(run.status, 0, `PS 实跑失败：rc=${run.status} ${(run.stderr || '').slice(0, 400)}`);
  const raw = (run.stdout || '').trim().split(/\r?\n/).pop();
  const out = JSON.parse(raw);
  assert.equal(out.a, true, 'Send 禁用时邻近 microphone 被选中（黑名单失效）');
  assert.equal(out.b, true, 'submit-feedback 被误选为发送键');
  assert.equal(out.autoId, 'send-button', '正常 Send 按钮未被选中');
});

test('P2-2：taskkill spawn 抛错不崩宿主（超时仍返回 worker_timeout）', async () => {
  const { deliverer } = newDeliverer({
    requestTimeoutMs: 120,
    minDeliverBudgetMs: 120,
    mock: { throwOnTaskkill: true, childPid: 4321, handler: () => null },
  });
  const res = await deliverer.deliver({ msgId: 'tk1', text: 'tk-body', waitIdle: false });
  assert.equal(res.ok, false);
  assert.equal(res.code, 'worker_timeout');
  await deliverer.close();
});

test('P2-2：close() 在 worker 已自然退出时提前返回且不二次强杀', async () => {
  const { deliverer, mock } = newDeliverer({
    mock: { handler: (req) => ({ id: String(req.id), ok: true, mode: 'uia_silent' }) },
  });
  await deliverer.deliver({ msgId: 'ce1', text: 'close-early', waitIdle: false });
  const child = mock.state.children[0];
  const started = performance.now();
  await deliverer.close();
  const elapsed = performance.now() - started;
  assert.equal(child.stdinEnded, true);
  assert.equal(child.killed, false, '自然退出后不应二次强杀');
  assert.ok(elapsed < 400, `close 未提前返回：${elapsed}ms`);
});

test('P1-1 回归：worker 字符串 id 回显命中 pending（不得假 worker_timeout）', async () => {
  const { deliverer, mock } = newDeliverer({
    mock: {
      handler: (req) => ({ id: String(req.id), ok: true, mode: 'uia_silent', usedFallback: false }),
    },
  });
  const res = await deliverer.deliver({ msgId: 'idstr1', text: 'id-body', waitIdle: false });
  assert.equal(res.ok, true);
  assert.equal(res.mode, 'uia_silent');
  const sent = mock.state.requests[0].req;
  assert.equal(typeof sent.id, 'string');
  await deliverer.close();
});

test('P1-1 回归：worker 以数字 id 回显也能命中（String 键双向归一）', async () => {
  const { deliverer } = newDeliverer({
    mock: { handler: (req) => ({ id: Number(req.id), ok: true, mode: 'uia_silent' }) },
  });
  const res = await deliverer.deliver({ msgId: 'idnum1', text: 'id-body', waitIdle: false });
  assert.equal(res.ok, true);
  await deliverer.close();
});

test('P1-3 回归：waitIdle 长等待按 idle+余量放大预算，不被 requestTimeoutMs 误杀', async () => {
  const { deliverer } = newDeliverer({
    requestTimeoutMs: 120,
    idleMarginMs: 100,
    mock: {
      handler: (req) => ({
        delayMs: 250,
        body: { id: String(req.id), ok: true, mode: 'uia_silent', usedFallback: false },
      }),
    },
  });
  const res = await deliverer.deliver({
    msgId: 'idle1', text: 'idle-body', waitIdle: true, waitIdleTimeoutMs: 300,
  });
  assert.equal(res.ok, true);
  assert.equal(res.mode, 'uia_silent');
  await deliverer.close();
});

test('P2-3：waitIdle=false 受操作预算下限保护，不被 requestTimeoutMs 硬杀', async () => {
  const { deliverer } = newDeliverer({
    requestTimeoutMs: 120,
    minDeliverBudgetMs: 400,
    mock: {
      handler: (req) => ({
        delayMs: 260,
        body: { id: String(req.id), ok: true, mode: 'uia_silent' },
      }),
    },
  });
  const res = await deliverer.deliver({ msgId: 'floor1', text: 'floor-body', waitIdle: false });
  assert.equal(res.ok, true, `预算下限未生效：${JSON.stringify(res)}`);
  await deliverer.close();
});

test('P2-3 反锚：操作耗时超出预算下限仍翻 worker_timeout', async () => {
  const { deliverer } = newDeliverer({
    requestTimeoutMs: 120,
    minDeliverBudgetMs: 200,
    mock: {
      handler: (req) => ({
        delayMs: 600,
        body: { id: String(req.id), ok: true, mode: 'uia_silent' },
      }),
    },
  });
  const res = await deliverer.deliver({ msgId: 'floor2', text: 'floor-body', waitIdle: false });
  assert.equal(res.ok, false);
  assert.equal(res.code, 'worker_timeout');
  await deliverer.close();
});

test('P2-3：deliver 逐次覆盖 pid/exeRoot 优先于 config', async () => {
  const { deliverer, mock } = newDeliverer({
    config: { geminiPid: 111, geminiExe: 'C:\\cfg\\gemini' },
    mock: { handler: (req) => ({ id: String(req.id), ok: true, mode: 'uia_silent' }) },
  });
  await deliverer.deliver({ msgId: 'ov1', text: 'x', pid: 222, exeRoot: 'D:\\mock\\gemini', waitIdle: false });
  const first = mock.state.requests[0].req.payload;
  assert.equal(first.pid, 222);
  assert.equal(first.exeRoot, 'D:\\mock\\gemini');
  await deliverer.deliver({ msgId: 'ov2', text: 'x', waitIdle: false });
  const second = mock.state.requests[1].req.payload;
  assert.equal(second.pid, 111);
  assert.equal(second.exeRoot, 'C:\\cfg\\gemini');
  await deliverer.close();
});

test('P2-7 回归：worker 意外退出后下次请求自动重建（child 置空）', async () => {
  let calls = 0;
  const { deliverer, mock } = newDeliverer({
    requestTimeoutMs: 400,
    mock: {
      handler: (req, child) => {
        calls += 1;
        if (calls === 1) {
          queueMicrotask(() => child.emit('exit', 1, null));
          return null;
        }
        return { id: String(req.id), ok: true, mode: 'uia_silent', usedFallback: false };
      },
    },
  });
  const first = await deliverer.deliver({ msgId: 'crash1', text: 'crash-body', waitIdle: false });
  assert.equal(first.ok, false);
  assert.equal(first.code, 'worker_timeout');
  const second = await deliverer.deliver({ msgId: 'crash2', text: 'crash-body', waitIdle: false });
  assert.equal(second.ok, true);
  assert.equal(mock.state.spawns.length, 2);
  await deliverer.close();
});

test('P2-6/语法门禁：VBS 纯 ASCII + cscript 编译可通过（无参即退出码 87）', (t) => {
  const vbsPath = path.join(PLUGIN_ROOT, 'bin', 'gemini-launch.vbs');
  const bytes = fs.readFileSync(vbsPath);
  assert.equal(bytes.some((b) => b > 0x7f), false, 'VBS 必须纯 ASCII');
  const cscript = path.join(process.env.SystemRoot || 'C:\\Windows', 'System32', 'cscript.exe');
  const run = spawnSync(cscript, ['//Nologo', vbsPath], { encoding: 'utf8', timeout: 15000 });
  if (run.error && run.error.code === 'ENOENT') {
    t.skip('cscript 不可用（非 Windows）');
    return;
  }
  const out = `${run.stdout || ''}${run.stderr || ''}`;
  assert.equal(/compilation error|语法错误/i.test(out), false, `VBS 编译失败：${out.slice(0, 300)}`);
  assert.equal(run.status, 87, `VBS 无参应 rc=87，实际 ${run.status}`);
});

test('真机回归：uia_worker.ps1 Read-Input 识别 Quill ql-blank 空态（防占位符误报草稿）', () => {
  const src = fs.readFileSync(path.join(PLUGIN_ROOT, 'win', 'uia_worker.ps1'), 'utf8');
  assert.match(src, /function\s+Read-Input[\s\S]{0,220}ql-blank/, 'Read-Input 必须对 ql-blank 类名返回空串');
});
