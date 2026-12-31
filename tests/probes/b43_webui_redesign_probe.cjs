#!/usr/bin/env node
/**
 * b43_webui_redesign_probe.cjs —— 批43 T1 WebUI 方案 A 视觉重塑 CDP 探针（V-1-1..V-1-3）。
 *
 * 覆盖：
 *   · V-1-1：去 .space__head；filterbar + seatchip + seats-toggle 全在 44px .group-panel__head
 *     单行（中心 Y 差 ≤4px、toggle 靠右无重叠）；无 .group-status DOM，.group-panel 挂
 *     data-sse-state（connected/connecting/disconnected）；1440×900 与 390×844 零横向溢出；
 *   · V-1-2（D-1=B）：桌面首访默认收起满宽无遮罩 → 点 toggle 展开 44px 双头底边齐平 ≤1px →
 *     刷新保持记忆（webui.seats.open）→ 再点 toggle / .seats__close 收回；390 移动抽屉初始关闭、
 *     点 toggle 滑出、Esc / 遮罩可关；
 *   · V-1-3：4 主题块 --shell-* parity + 系统/手动交叉；WCAG AA 对比度自动计算；
 *     .group-msg--self 无左蓝条弯钩且 V-4-8-left ≤0.5px；group.css 死类清零（行预算归 b27）；
 *   · --out dir 导出 4 张 2× 截屏：desktop-light / desktop-dark / mobile-light / mobile-dark。
 *
 * 变异红锚（--mutate）：
 *   no-collapse ：桌面首访强制展开 ⇒ B43-V1-2-desktop-default-collapsed 必红；
 *   head-misalign：.seats__head 抬高 8px ⇒ B43-V1-2-expand-heads-align 必红。
 *
 * 用法：
 *   node b43_webui_redesign_probe.cjs --post [--out dir] [tree]
 *   node b43_webui_redesign_probe.cjs --mutate no-collapse|head-misalign [tree]
 * 末行固定：__B43_REDESIGN_RESULT__={json}；exit 0 全绿 / 1 断言红或变异证红档 / 3 环境不可用。
 */
'use strict';
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const H = require('./b28_cdp_harness.cjs');
const { startServer } = require('./b28_mock_server.cjs');
const { openBrowserPool } = require('./b28_cdp_session.cjs');
const {
  SCREENSHOT_NAMES, SHELL_LIGHT, SHELL_DARK, TOKEN_NAMES,
  add, hexToRgb, rgbStr, luminance, contrast, evalJs, capture,
  cssBlock, cssVars, readTokens, normColor, prepareMutation, makeFixture,
  setViewport, setTheme, waitSpace, freshPage, readThemeSnapshot,
  checkThemeSnapshot, contrastSummary,
} = require('./b43_redesign_helpers.cjs');
const PROBE = 'b43_webui_redesign_probe';
const MUTATIONS = ['no-collapse', 'head-misalign'];
function parseArgs(argv) {
  const out = { mode: 'post', mutate: null, dir: null, outDir: null, help: false, error: null };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--help' || a === '-h') { out.help = true; continue; }
    if (a === '--post') { out.mode = 'post'; continue; }
    if (a === '--batch') { out.mode = 'batch'; continue; }
    if (a === '--mutate') {
      out.mode = 'mutate';
      out.mutate = argv[i + 1] || null;
      i += 1;
      if (!MUTATIONS.includes(out.mutate)) {
        out.error = `--mutate 只支持 ${MUTATIONS.join('|')}（收到 ${out.mutate}）`;
      }
      continue;
    }
    if (a === '--out') { out.outDir = argv[i + 1] || null; i += 1; continue; }
    if (a.startsWith('-')) { out.error = `未知参数：${a}`; continue; }
    if (out.dir) { out.error = `多余参数：${a}`; continue; }
    out.dir = a;
  }
  return out;
}
async function runPost(pool, serveRoot, outDir, assertions, opts = {}) {
  const { screenshot = true } = opts;
  const fx = makeFixture();
  const started = await startServer(serveRoot, { handle: fx.handle });
  const screenshots = [];
  try {
    const base = `http://127.0.0.1:${started.port}/index.html`;
    await pool.runLeg(`${base}#/space/demo`, {
      width: 1440, height: 900, mobile: false,
    }, async (cdp) => {
    const tokens = readTokens(serveRoot);
    await waitSpace(cdp, 'desktop');
    await setTheme(cdp, 'light', null);
    const headInfo = await evalJs(cdp, `(() => {
      const head = document.querySelector('.group-panel__head');
      const fb = document.querySelector('.stream-filterbar');
      const chip = document.querySelector('.stream-seatchip');
      const toggle = document.querySelector('.seats-toggle');
      const panel = document.querySelector('.group-panel');
      if (!head || !fb || !toggle || !chip || !panel) return null;
      const hr = head.getBoundingClientRect();
      const fr = fb.getBoundingClientRect();
      const tr = toggle.getBoundingClientRect();
      return {
        noSpaceHead: !document.querySelector('.space__head'),
        inHead: head.contains(fb) && head.contains(chip) && head.contains(toggle),
        cyDiff: Math.abs((fr.top + fr.height / 2) - (tr.top + tr.height / 2)),
        toggleRightGap: hr.right - tr.right,
        toggleOverlap: Math.max(0, Math.min(fr.right, tr.right) - Math.max(fr.left, tr.left)),
        toggleText: toggle.textContent.trim(),
        ariaExpanded: toggle.getAttribute('aria-expanded'),
        noStatusDom: !document.querySelector('.group-status')
          && !document.querySelector('.group-status__dot'),
        headText: head.textContent || '',
        sseState: panel.dataset.sseState || null,
        headH: hr.height,
        overflow: document.documentElement.scrollWidth - window.innerWidth,
      };
    })()`);
    add(assertions, 'B43-V1-1-no-space-head',
      Boolean(headInfo && headInfo.noSpaceHead),
      `noSpaceHead=${headInfo && headInfo.noSpaceHead}`);
    add(assertions, 'B43-V1-1-head-controls',
      Boolean(headInfo) && headInfo.inHead && headInfo.cyDiff <= 4
      && headInfo.toggleOverlap === 0 && headInfo.toggleRightGap >= 0
      && headInfo.toggleRightGap <= 24 && headInfo.toggleText.includes('席位')
      && ['true', 'false'].includes(String(headInfo.ariaExpanded))
      && !headInfo.headText.includes('实时'),
      `head=${JSON.stringify(headInfo)}`);
    add(assertions, 'B43-V1-1-no-group-status',
      Boolean(headInfo) && headInfo.noStatusDom && headInfo.sseState === 'connected',
      `noStatusDom=${headInfo && headInfo.noStatusDom} sseState=${headInfo && headInfo.sseState}`);
    add(assertions, 'B43-V1-1-no-overflow-1440',
      Boolean(headInfo) && headInfo.overflow <= 1,
      `scrollWidth-innerWidth=${headInfo && headInfo.overflow}`);
    const desktopState = () => evalJs(cdp, `(() => {
      const body = document.querySelector('.space__body');
      const seats = document.querySelector('.seats');
      const bd = document.querySelector('.seats-backdrop');
      const main = document.querySelector('.space__main');
      const bodyR = body.getBoundingClientRect();
      const mainR = main.getBoundingClientRect();
      const seatsR = seats.getBoundingClientRect();
      const cs = getComputedStyle(seats);
      const head = document.querySelector('.group-panel__head');
      const sh = document.querySelector('.seats__head');
      const toggle = document.querySelector('.seats-toggle');
      return {
        collapsed: body.classList.contains('is-seats-collapsed'),
        seatsVisible: cs.display !== 'none' && seatsR.width > 0 && seatsR.height > 0,
        backdropHidden: bd.hidden,
        seatsIsOpen: seats.classList.contains('is-open'),
        mainFull: Math.abs(mainR.width - bodyR.width) <= 1,
        mainWidth: mainR.width, bodyWidth: bodyR.width,
        headH: head ? head.getBoundingClientRect().height : null,
        seatsHeadH: sh ? sh.getBoundingClientRect().height : null,
        bottomDiff: head && sh
          ? Math.abs(head.getBoundingClientRect().bottom - sh.getBoundingClientRect().bottom) : 999,
        ariaExpanded: toggle.getAttribute('aria-expanded'),
        pref: (() => { try { return localStorage.getItem('webui.seats.open'); } catch { return null; } })(),
      };
    })()`);
    const d0 = await desktopState();
    add(assertions, 'B43-V1-2-desktop-default-collapsed',
      d0.collapsed && !d0.seatsVisible && d0.backdropHidden && !d0.seatsIsOpen && d0.mainFull,
      `default=${JSON.stringify(d0)}`);
    await evalJs(cdp, "document.querySelector('.seats-toggle').click(); true");
    await H.sleep(280);
    const d1 = await desktopState();
    add(assertions, 'B43-V1-2-expand-heads-align',
      !d1.collapsed && d1.seatsVisible && d1.backdropHidden && !d1.seatsIsOpen
      && Math.abs(d1.headH - 44) <= 0.5 && Math.abs(d1.seatsHeadH - 44) <= 0.5
      && d1.bottomDiff <= 1 && d1.ariaExpanded === 'true',
      `expanded=${JSON.stringify(d1)}`);
    await cdp.send('Page.reload', { ignoreCache: true });
    await waitSpace(cdp, 'desktop reload');
    await setTheme(cdp, 'light', null);
    const d2 = await desktopState();
    add(assertions, 'B43-V1-2-reload-persist',
      !d2.collapsed && d2.seatsVisible && d2.backdropHidden && d2.pref === '1'
      && d2.bottomDiff <= 1 && d2.ariaExpanded === 'true',
      `afterReload=${JSON.stringify(d2)}`);
    await evalJs(cdp, "document.querySelector('.seats__close').click(); true");
    await H.sleep(240);
    const d3 = await desktopState();
    await cdp.send('Page.reload', { ignoreCache: true });
    await waitSpace(cdp, 'desktop reload collapsed');
    const d4 = await desktopState();
    add(assertions, 'B43-V1-2-close-collapse',
      d3.collapsed && !d3.seatsVisible && d3.backdropHidden && d3.pref === '0'
      && d4.collapsed && !d4.seatsVisible && d4.mainFull && d4.pref === '0',
      `afterClose=${JSON.stringify(d3)} afterReload=${JSON.stringify(d4)}`);
    // ══════════ 3. V-1-3 自消息无左弯钩 + group.css 死类 ══════════
    const selfInfo = await evalJs(cdp, `(() => {
      const row = document.querySelector('.group-msg--self');
      const av = row && row.querySelector('.group-avatar');
      const normal = [...document.querySelectorAll('.group-msg:not(.group-msg--self)')]
        .find((r) => r.querySelector('.group-avatar'));
      const nav = normal && normal.querySelector('.group-avatar');
      return {
        exists: Boolean(row && av && nav),
        boxShadow: row ? getComputedStyle(row).boxShadow : '',
        leftDiff: av && nav
          ? Math.abs(av.getBoundingClientRect().left - nav.getBoundingClientRect().left) : null,
      };
    })()`);
    const groupCss = fs.readFileSync(path.join(serveRoot, 'css', 'group.css'), 'utf8');
    const deadGone = !groupCss.includes('.space-view-switch')
      && !groupCss.includes('.group-room-tag') && !groupCss.includes('.group-status')
      && !groupCss.includes('inset 3px 0 0');
    add(assertions, 'B43-V1-3-self-no-hook',
      Boolean(selfInfo && selfInfo.exists) && !selfInfo.boxShadow.includes('3px 0px 0px')
      && selfInfo.boxShadow.includes('inset') && selfInfo.leftDiff !== null
      && selfInfo.leftDiff <= 0.5,
      `self=${JSON.stringify(selfInfo)}`);
    add(assertions, 'B43-V1-3-groupcss-clean', deadGone, `deadGone=${deadGone}`);
    // ══════════ 4. V-1-3 4 主题块 parity + 系统/手动交叉 + WCAG AA ══════════
    const combos = [
      ['light', null, SHELL_LIGHT, true, 'normal'],
      ['dark', null, SHELL_DARK, false, 'normal'],
      ['light', 'light', SHELL_LIGHT, true, 'normal'],
      ['dark', 'dark', SHELL_DARK, false, 'normal'],
      ['dark', 'light', SHELL_LIGHT, true, 'cross'],
      ['light', 'dark', SHELL_DARK, false, 'cross'],
    ];
    const themeBad = { normal: [], cross: [] };
    const contrastBad = [];
    const contrastMin = { light: Infinity, dark: Infinity };
    for (const [scheme, manual, expected, light, kind] of combos) {
      await setTheme(cdp, scheme, manual);
      const snap = await readThemeSnapshot(cdp);
      const bad = checkThemeSnapshot(snap, expected, light, light ? tokens.light : tokens.themeDark);
      if (bad.length) themeBad[kind].push(`[${scheme}/${manual || 'sys'}] ${bad.join(',')}`);
      if (kind === 'normal') {
        const cs = contrastSummary(snap);
        if (light) contrastMin.light = Math.min(contrastMin.light, cs.min);
        else contrastMin.dark = Math.min(contrastMin.dark, cs.min);
        if (cs.fails.length) contrastBad.push(`[${scheme}/${manual || 'sys'}] ${cs.fails.join(',')}`);
      }
    }
    add(assertions, 'B43-V1-3-theme-blocks',
      themeBad.normal.length === 0,
      themeBad.normal.length ? themeBad.normal.join(' | ') : '4 主题块 shell 变量与壳层背景色全匹配');
    add(assertions, 'B43-V1-3-theme-cross',
      themeBad.cross.length === 0,
      themeBad.cross.length ? themeBad.cross.join(' | ') : '系统暗+手动浅 / 系统浅+手动暗 无半明半暗混合');
    add(assertions, 'B43-V1-3-contrast-aa',
      contrastBad.length === 0 && contrastMin.light >= 4.5 && contrastMin.dark >= 4.5,
      `min light=${contrastMin.light.toFixed(2)} dark=${contrastMin.dark.toFixed(2)}`
      + ` fails=${JSON.stringify(contrastBad)}`);
    // ══════════ 4b. L-89 双暗块 parity / 中性 / 全表面 WCAG AA ══════════
    const tkD = tokens.mediaDark;
    const parityBad = [];
    const allKeys = new Set([...Object.keys(tkD), ...Object.keys(tokens.themeDark)]);
    for (const k of allKeys) {
      if (tkD[k] !== tokens.themeDark[k]) parityBad.push(`${k}:${tkD[k]}≠${tokens.themeDark[k]}`);
    }
    if (tokens.light['--bg-soft'] !== '#f6f8fa' || tokens.light['--text'] !== '#1b1f24'
      || tokens.themeLight['--bg-soft'] !== '#f6f8fa' || tokens.themeLight['--text'] !== '#1b1f24') {
      parityBad.push('浅色 --bg-soft/--text 漂移');
    }
    if (tokens.light['--scrim'] !== 'rgba(10, 14, 20, 0.45)'
      || tokens.themeLight['--scrim'] !== 'rgba(10, 14, 20, 0.45)') parityBad.push('浅色 --scrim 漂移');
    add(assertions, 'B43-L89-dark-parity', parityBad.length === 0 && allKeys.size > 20,
      parityBad.length ? parityBad.join(', ') : `双暗块 ${allKeys.size} 项逐值一致；浅色原值未漂移`);
    const surfaces = ['--bg', '--bg-elevated', '--bg-subtle', '--bg-soft', '--bg-hover',
      '--bg-active', '--border', '--border-strong', '--accent-weak', '--group-self-bg',
      '--group-self-border', '--group-date-line'];
    const oldBlue = new Set(['#0f1216', '#171b21', '#1e242c', '#232a33', '#2a323d',
      '#2a3038', '#3a424d', '#252b38', '#333c4f', '#1c2a44']);
    const neutralBad = [];
    for (const n of surfaces) {
      const rgb = hexToRgb(tkD[n]);
      if (!rgb) neutralBad.push(`${n}=${tkD[n]}`);
      else if (Math.max(...rgb) - Math.min(...rgb) > 4 || oldBlue.has(tkD[n])) neutralBad.push(`${n}=${tkD[n]}`);
    }
    add(assertions, 'B43-L89-neutral-surfaces', neutralBad.length === 0,
      neutralBad.length ? neutralBad.join(', ') : `${surfaces.length} 暗色表面 spread≤4 且无旧冷蓝`);
    const texts = ['--text', '--text-2', '--text-3', '--accent-text', '--status-fresh',
      '--status-stale', '--status-legacy', '--status-neutral', '--danger'];
    const tSurfaces = ['--bg', '--bg-elevated', '--bg-subtle', '--bg-soft', '--bg-hover',
      '--bg-active', '--accent-weak', '--group-self-bg'];
    const aaBad = [];
    let aaMin = Infinity;
    for (const t of texts) {
      for (const s of tSurfaces) {
        const r = contrast(tkD[t], tkD[s]);
        if (!Number.isFinite(r) || r < 4.5) aaBad.push(`${t}/${s}=${r.toFixed(2)}`);
        if (r < aaMin) aaMin = r;
      }
    }
    if (contrast(tkD['--text-inverse'], tkD['--accent']) < 4.5) aaBad.push('text-inverse/accent');
    add(assertions, 'B43-L89-wcag-aa', aaBad.length === 0 && Number.isFinite(aaMin),
      `min=${Number.isFinite(aaMin) ? aaMin.toFixed(2) : 'NaN'} fails=${JSON.stringify(aaBad)}`);
    // ══════════ 5. 桌面截屏（展开态证 44px 齐平）══════════
    if (screenshot && outDir) {
      await setViewport(cdp, 1280, 800, false, 2);
      await setTheme(cdp, 'light', null);
      const collapsedNow = await evalJs(cdp,
        "document.querySelector('.space__body').classList.contains('is-seats-collapsed')");
      if (collapsedNow) {
        await evalJs(cdp, "document.querySelector('.seats-toggle').click(); true");
        await H.sleep(260);
      }
      await evalJs(cdp, "document.activeElement && document.activeElement.blur && document.activeElement.blur(); true");
      await H.sleep(180);
      const shotL = path.join(outDir, SCREENSHOT_NAMES[0]);
      await capture(cdp, shotL);
      screenshots.push(shotL);
      await setTheme(cdp, 'dark', null);
      await H.sleep(150);
      const shotD = path.join(outDir, SCREENSHOT_NAMES[1]);
      await capture(cdp, shotD);
      screenshots.push(shotD);
    }
    // ══════════ 6. V-1-2 移动 390 抽屉（永远初始关闭）══════════
    await setViewport(cdp, 390, 844, true, 2);
    await cdp.send('Page.reload', { ignoreCache: true });
    await waitSpace(cdp, 'mobile');
    await setTheme(cdp, 'light', null);
    const mobileState = () => evalJs(cdp, `(() => {
      const seats = document.querySelector('.seats');
      const bd = document.querySelector('.seats-backdrop');
      const toggle = document.querySelector('.seats-toggle');
      const r = seats.getBoundingClientRect();
      return {
        isOpen: seats.classList.contains('is-open'),
        backdropHidden: bd.hidden,
        seatsOnScreen: r.left < window.innerWidth - 1 && r.width > 0,
        ariaExpanded: toggle.getAttribute('aria-expanded'),
        overflow: document.documentElement.scrollWidth - window.innerWidth,
      };
    })()`);
    const m0 = await mobileState();
    await evalJs(cdp, "document.querySelector('.seats-toggle').click(); true");
    await H.sleep(260);
    const m1 = await mobileState();
    await cdp.send('Input.dispatchKeyEvent', {
      type: 'keyDown', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27,
    });
    await cdp.send('Input.dispatchKeyEvent', {
      type: 'keyUp', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27,
    });
    await H.sleep(260);
    const m2 = await mobileState();
    await evalJs(cdp, "document.querySelector('.seats-toggle').click(); true");
    await H.sleep(260);
    await evalJs(cdp, "document.querySelector('.seats-backdrop').click(); true");
    await H.sleep(260);
    const m3 = await mobileState();
    add(assertions, 'B43-V1-2-mobile-drawer',
      !m0.isOpen && m0.backdropHidden && m0.ariaExpanded === 'false'
      && m1.isOpen && !m1.backdropHidden && m1.seatsOnScreen && m1.ariaExpanded === 'true'
      && !m2.isOpen && m2.backdropHidden && !m3.isOpen && m3.backdropHidden,
      `closed=${JSON.stringify(m0)} open=${JSON.stringify(m1)} esc=${JSON.stringify(m2)} bd=${JSON.stringify(m3)}`);
    add(assertions, 'B43-V1-1-no-overflow-390',
      m0.overflow <= 1,
      `scrollWidth-innerWidth=${m0.overflow}`);
    // ══════════ 7. 移动截屏（浅 / 深）══════════
    if (screenshot && outDir) {
      await evalJs(cdp, "document.activeElement && document.activeElement.blur && document.activeElement.blur(); true");
      await setTheme(cdp, 'light', null);
      await H.sleep(180);
      const shotML = path.join(outDir, SCREENSHOT_NAMES[2]);
      await capture(cdp, shotML);
      screenshots.push(shotML);
      await setTheme(cdp, 'dark', null);
      await H.sleep(160);
      const shotMD = path.join(outDir, SCREENSHOT_NAMES[3]);
      await capture(cdp, shotMD);
      screenshots.push(shotMD);
    }
    // ══════════ 8. L-90 SSE 三态（hold/fail 零抖动）══════════
    await setViewport(cdp, 1280, 800, false, 1);
    fx.state.holdSse = true;
    await freshPage(cdp, `${base}#/space/demo`);
    await waitSpace(cdp, 'sse connecting', { waitSse: false });
    const sseConn = await evalJs(cdp, "document.querySelector('.group-panel').dataset.sseState");
    add(assertions, 'B43-SSE-connecting', sseConn === 'connecting', `state=${sseConn}`);
    for (const r of fx.state.held.splice(0)) { try { r.destroy(); } catch { /* ignore */ } }
    fx.state.holdSse = false;
    fx.state.failSse = true;
    await freshPage(cdp, `${base}#/space/demo`);
    await waitSpace(cdp, 'sse disconnected', { waitSse: false });
    try {
      await H.waitFor(async () => evalJs(cdp,
        "document.querySelector('.group-panel').dataset.sseState === 'disconnected'"),
      8000, 'SSE disconnected');
    } catch { /* 由断言证红 */ }
    const sseDisc = await evalJs(cdp, "document.querySelector('.group-panel').dataset.sseState");
    add(assertions, 'B43-SSE-disconnected', sseDisc === 'disconnected', `state=${sseDisc}`);
    fx.state.failSse = false;
    await freshPage(cdp, `${base}#/space/demo`);
    await waitSpace(cdp, 'sse connected');
    const sseOk = await evalJs(cdp, "document.querySelector('.group-panel').dataset.sseState");
    add(assertions, 'B43-SSE-connected', sseOk === 'connected', `state=${sseOk}`);
    // ══════════ 9. L-89 多页暗色计算色（画布/卡片/按钮/遮罩）══════════
    await setTheme(cdp, 'dark', null);
    const pages = [
      ['overview', '#/overview', '.stat-grid'],
      ['routes', '#/routes/demo', '.route-card'],
      ['dashboard', '#/dashboard', '.chart-card'],
      ['tasklog', '#/logs', '.filters'],
      ['manage', '#/manage', '.manage-list'],
      ['update', '#/update', '.update-grid'],
      ['settings', '#/settings', '.theme-options'],
    ];
    const wantBody = rgbStr(tkD['--bg']);
    const wantCard = rgbStr(tkD['--bg-elevated']);
    const wantScrim = normColor(tkD['--scrim']);
    const wantScrimStrong = normColor(tkD['--scrim-strong']);
    const mpBad = [];
    for (const [name, hash, sel] of pages) {
      await evalJs(cdp, `(() => { location.hash = ${JSON.stringify(hash)}; return true; })()`);
      await H.waitFor(async () => evalJs(cdp,
        `Boolean(document.querySelector(${JSON.stringify(sel)}))`), 10000, `${name} 页面渲染`);
      await H.sleep(160);
      const info = await evalJs(cdp, `(() => {
        const bg = (el) => el ? getComputedStyle(el).backgroundColor : null;
        return {
          body: bg(document.body),
          cards: [...document.querySelectorAll('.card')].map((e) => bg(e)),
          btns: [...document.querySelectorAll('.btn:not(.btn--primary):not(.btn--danger)')]
            .map((e) => bg(e)).filter((v) => v && v !== 'rgba(0, 0, 0, 0)'),
          modal: bg(document.querySelector('.modal-root')),
          backdrop: bg(document.querySelector('.backdrop')),
          bgVar: getComputedStyle(document.documentElement).getPropertyValue('--bg').trim().toLowerCase(),
          elevVar: getComputedStyle(document.documentElement).getPropertyValue('--bg-elevated').trim().toLowerCase(),
        };
      })()`);
      if (info.body !== wantBody) mpBad.push(`${name}:body=${info.body}`);
      if (info.bgVar !== tkD['--bg'] || info.elevVar !== tkD['--bg-elevated']) {
        mpBad.push(`${name}:vars=${info.bgVar}/${info.elevVar}`);
      }
      for (const c of info.cards) if (c !== wantCard) mpBad.push(`${name}:card=${c}`);
      for (const b of info.btns) if (b !== wantCard) mpBad.push(`${name}:btn=${b}`);
      if (normColor(info.modal) !== wantScrimStrong) mpBad.push(`${name}:modal=${info.modal}`);
      if (normColor(info.backdrop) !== wantScrim) mpBad.push(`${name}:backdrop=${info.backdrop}`);
    }
    add(assertions, 'B43-L89-multipage-colors', mpBad.length === 0,
      mpBad.length ? mpBad.slice(0, 12).join(' | ') : '7 页 body/card/btn/scrim 计算色与暗色 token 一致');
    });
  } finally {
    for (const r of fx.state.held.splice(0)) { try { r.destroy(); } catch { /* ignore */ } }
    try { started.close(); } catch { /* ignore */ }
  }
  return { assertions, screenshots };
}
async function main() {
  const args = parseArgs(process.argv.slice(2));
  const result = {
    probe: PROBE, mode: args.mode, mutation: args.mutate, ok: false, exit: 1,
    tree: null, browser: null, assertions: [], screenshots: [],
    mutationRed: false, redIds: [], expectedRed: null,
  };
  let prep = null;
  const finish = (code, error) => {
    result.exit = code;
    result.ok = code === 0 && result.assertions.every((a) => a.ok);
    if (error) result.error = String(error);
    if (args.error) result.error = args.error;
    process.stdout.write(`__B43_REDESIGN_RESULT__=${JSON.stringify(result)}\n`);
    if (prep && prep.tempRoot) {
      try { fs.rmSync(prep.tempRoot, { recursive: true, force: true }); } catch { /* ignore */ }
    }
    process.exit(code);
  };
  if (args.help) {
    process.stdout.write('用法: b43_webui_redesign_probe.cjs --post [--out dir] [tree] |'
      + ` --batch [--out dir] [tree] | --mutate ${MUTATIONS.join('|')} [tree]\n`);
    process.exit(0);
  }
  if (args.error) return finish(3, args.error);
  const tree = H.resolveTree(args.dir || undefined);
  if (!tree) return finish(3, `被测树无效：${args.dir || '（未找到 code/webui/index.html）'}`);
  result.tree = tree;
  const browser = H.findBrowser();
  if (!browser) return finish(3, '浏览器不可用：未找到 Edge/Chrome（可用 WEBUI_BROWSER 覆盖）');
  result.browser = browser;
  if (typeof WebSocket !== 'function') return finish(3, `Node ${process.version} 无全局 WebSocket（需 Node >= 22）`);
  let serveRoot = H.layoutOf(tree).webui;
  if (args.mode === 'mutate') {
    prep = prepareMutation(tree, args.mutate);
    if (!prep.ok) return finish(1, prep.error);
    serveRoot = prep.serveRoot;
  }
  const expectedOf = (variant) => (variant === 'no-collapse'
    ? 'B43-V1-2-desktop-default-collapsed' : 'B43-V1-2-expand-heads-align');
  let pool = null;
  let fatal = null;
  try {
    const outDir = args.outDir || null;
    if (outDir) fs.mkdirSync(outDir, { recursive: true });
    pool = await openBrowserPool(browser);
    if (args.mode === 'batch') {
      const legs = {};
      const postA = [];
      const postRun = await runPost(pool, serveRoot, outDir, postA, { screenshot: true });
      const postOk = postA.every((a) => a.ok);
      legs.post = { assertions: postA, screenshots: postRun.screenshots, ok: postOk, exit: postOk ? 0 : 1 };
      for (const variant of MUTATIONS) {
        const mp = prepareMutation(tree, variant);
        if (!mp.ok) {
          legs[variant] = { error: mp.error, assertions: [], mutationRed: false, redIds: [], expectedRed: expectedOf(variant), ok: false, exit: 1 };
          continue;
        }
        try {
          const ma = [];
          await runPost(pool, mp.serveRoot, outDir, ma, { screenshot: false });
          const expected = expectedOf(variant);
          const redIds = ma.filter((a) => !a.ok).map((a) => a.id);
          const mutationRed = redIds.includes(expected);
          legs[variant] = { mutation: variant, assertions: ma, expectedRed: expected,
            redIds, mutationRed, ok: mutationRed, exit: 1 };
        } finally {
          if (mp.tempRoot) fs.rmSync(mp.tempRoot, { recursive: true, force: true });
        }
      }
      result.legs = legs;
      result.assertions = legs.post.assertions;
      result.screenshots = legs.post.screenshots;
      result.ok = postOk && MUTATIONS.every((v) => legs[v].mutationRed);
      result.exit = result.ok ? 0 : 1;
    } else {
      const run = await runPost(pool, serveRoot, outDir, result.assertions, {
        screenshot: args.mode !== 'mutate',
      });
      result.screenshots.push(...run.screenshots);
      if (args.mode === 'mutate') {
        result.expectedRed = expectedOf(args.mutate);
        result.redIds = result.assertions.filter((a) => !a.ok).map((a) => a.id);
        result.mutationRed = result.redIds.includes(result.expectedRed);
      }
    }
  } catch (err) {
    const env = err && err.env;
    fatal = { code: env ? 3 : 1,
      msg: `${env ? '环境不可用' : '探针执行错误'}：${err && err.message ? err.message : err}` };
    if (args.mode !== 'batch') add(result.assertions, 'B43-probe-exception', false, String(err && err.message || err));
  } finally {
    if (pool) await pool.close();
  }
  if (fatal) return finish(fatal.code, fatal.msg);
  if (args.mode === 'batch') {
    process.stderr.write(`[b43-redesign] batch post=${result.legs.post.assertions.length} `
      + `mutations=${MUTATIONS.map((v) => `${v}:${result.legs[v].mutationRed}`).join(',')}\n`);
    return finish(result.ok ? 0 : 1);
  }
  if (args.mode === 'mutate') {
    process.stderr.write(`[b43-redesign] mutate=${args.mutate} assertions=${result.assertions.length}`
      + ` red=${result.mutationRed} redIds=${result.redIds.join(',') || 'none'}\n`);
    return finish(1);
  }
  const failed = result.assertions.filter((a) => !a.ok);
  process.stderr.write(`[b43-redesign] post assertions=${result.assertions.length}`
    + ` failed=${failed.map((a) => a.id).join(',') || 'none'}\n`);
  return finish(failed.length ? 1 : 0);
}
main().catch((err) => {
  process.stdout.write(`__B43_REDESIGN_RESULT__=${JSON.stringify({
    probe: PROBE, ok: false, exit: 1, error: String(err && err.message ? err.message : err),
  })}\n`);
  process.exit(1);
});
