#!/usr/bin/env node
/**
 * b42_mobile_ux_probe.cjs —— 批42 T1 WebUI 移动端交互精修 CDP 探针（V-1-1..V-1-3 / V-2-1）。
 * 覆盖：真实 TouchEmulation（hover:none）操作条展开/单选/子元素忽略/选区与位移防误触/
 * 空白收起/重绘保态/筛选清态；桌面 hover/focus/pin；1440/390/360/360@1.3x 几何；
 * 分通道记忆与载荷；390px 隐藏空间按钮与长名席位徽标。
 * 变异：hover-always ⇒ B42-V1-1-default-hidden 必红；chan-reset ⇒ B42-V1-3-memory 必红。
 * 用法：node b42_mobile_ux_probe.cjs --post [--out dir] [tree]
 *       node b42_mobile_ux_probe.cjs --mutate hover-always|chan-reset [tree]
 * 末行固定：__B42_UX_RESULT__={json}；exit 0 全绿 / 1 断言红或变异证红档 / 3 环境不可用。
 */
'use strict';
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const H = require('./b28_cdp_harness.cjs');
const { openBrowserPool } = require('./b28_cdp_session.cjs');
const PROBE = 'b42_mobile_ux_probe';
const LONG_SEAT_ID = 'gemini-web-cloud-archive-seat-with-a-very-long-name-extra-long';
const HIDDEN = ['Ghost', 'OralExam'];
const MUTATIONS = ['hover-always', 'chan-reset'];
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
function add(list, id, ok, detail) { list.push({ id, ok: Boolean(ok), detail: String(detail) }); }
function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }
function sendJson(res, status, obj) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}
function makeFixture() {
  const state = { nsCalls: [] };
  const seat = (id, wt) => ({ id, name: id, ns: 'demo', kind: 'ai', worktree: wt, online: true, liveness: 'fresh', heartbeat_age_s: 5 });
  const handle = (req, res, p, url) => {
    if (p === '/api/namespaces') {
      const inc = (url.searchParams.get('include_hidden') || '0').toLowerCase();
      state.nsCalls.push(inc);
      const body = { namespaces: [
        { ns: 'demo', seats_online: 3, seats_total: 3, unread: 0, is_public: false },
        { ns: 'public', seats_online: 0, seats_total: 2, unread: 0, is_public: true },
      ] };
      if (inc === '1' || inc === 'true') body.hidden = HIDDEN.slice();
      sendJson(res, 200, body);
      return true;
    }
    if (p === '/api/health') {
      sendJson(res, 200, { ok: true, mqtt: 'connected',
        last_update: new Date().toISOString(), auth: { enabled: false, source: 'none' } });
      return true;
    }
    if (p === '/api/admin/mcp/overview') {
      sendJson(res, 200, { ok: true, auth: { enabled: false, source: 'none' },
        tokens_corrupt: false, pending: { cap: 16, ttl_s: 900, items: [] }, tokens: [] });
      return true;
    }
    if (p === '/api/ns/demo/seats') {
      sendJson(res, 200, { seats: [seat(LONG_SEAT_ID, 'wt-long'),
        seat('zcode-main', 'wt-main'), seat('zcode-task', 'wt-task')] });
      return true;
    }
    return false;
  };
  return { handle, state };
}
async function capture(cdp, file) {
  const r = await cdp.send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false });
  fs.writeFileSync(file, Buffer.from(r.data, 'base64'));
}
function prepareMutation(tree, variant) {
  const src = H.layoutOf(tree).webui;
  const tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), `b42-ux-mut-${variant}-`));
  const dst = path.join(tempRoot, 'webui');
  try {
    fs.cpSync(src, dst, { recursive: true });
    if (variant === 'hover-always') {
      const p = path.join(dst, 'css', 'group.css');
      const before = fs.readFileSync(p, 'utf8');
      fs.writeFileSync(p, `${before}\n@media (hover: none) {\n  .group-msg__actions {\n`
        + '    opacity: 1;\n    pointer-events: auto;\n  }\n}\n', 'utf8');
      return { ok: true, serveRoot: dst, tempRoot };
    }
    const p = path.join(dst, 'js', 'pages', 'space_composer.js');
    const before = fs.readFileSync(p, 'utf8');
    const anchor = 'const s = chanState[channel];';
    if (!before.includes(anchor)) {
      H.removeDir(tempRoot);
      return { ok: false, error: 'chan-reset 变异前置失败：未找到 chanState 读取锚点' };
    }
    fs.writeFileSync(p, before.split(anchor).join(
      "const s = { wakeOff: false, trackOn: channel === 'dm' };"), 'utf8');
    return { ok: true, serveRoot: dst, tempRoot };
  } catch (err) {
    H.removeDir(tempRoot);
    return { ok: false, error: `变异副本准备失败：${err.message || err}` };
  }
}
async function runPost(pool, serveRoot, outDir, assertions, opts = {}) {
  const { screenshot = true } = opts;
  const fx = makeFixture();
  const started = await H.startServer(serveRoot, { handle: fx.handle });
  const screenshots = [];
  let navSeq = 0;
  try {
    const port = started.port;
    const base = `http://127.0.0.1:${port}/index.html`;
    await pool.runLeg(`${base}?b42=0#/space/demo`, {
      width: 390, height: 844, mobile: true,
    }, async (cdp) => {
    const ctx = H.makeCtx(cdp);
    const ev = ctx.evalJs;
    const nav = async (route, waitExpr, label) => {
      navSeq += 1; await cdp.send('Page.navigate', { url: `${base}?b42=${navSeq}#/${route}` });
      await H.waitFor(() => ev(waitExpr), 15000, label); await sleep(350);
    };
    const wait = (expr, timeout, label) => H.waitFor(() => ev(expr), timeout, label);
    const rowState = (id) => ev(`(() => {
      const r = document.querySelector('.group-msg[data-msg-id="${id}"]');
      const a = r && r.querySelector('.group-msg__actions');
      if (!r || !a) return null;
      const cs = getComputedStyle(a);
      return {
        open: r.classList.contains('is-actions-open'),
        opacity: cs.opacity,
        pe: cs.pointerEvents,
        count: document.querySelectorAll('.group-msg.is-actions-open').length,
      };
    })()`);
    const measureComposer = () => ev(`(() => {
      const top = document.querySelector('.group-composer__top');
      const chan = document.querySelector('.composer-chan');
      const tools = document.querySelector('.group-composer__tools');
      const box = document.querySelector('.group-composer__box');
      const ta = document.querySelector('.group-composer__input');
      const send = document.querySelector('.group-composer__send');
      if (!top || !chan || !tools || !box || !ta || !send) return null;
      const cr = chan.getBoundingClientRect();
      const tr = tools.getBoundingClientRect();
      const topR = top.getBoundingClientRect();
      const crBox = { l: cr.left, t: cr.top, r: cr.right, b: cr.bottom };
      const rs = [...tools.querySelectorAll('button')]
        .filter((b) => !b.hidden && b.getBoundingClientRect().width > 0)
        .map((b) => {
          const r = b.getBoundingClientRect();
          return { l: r.left, t: r.top, r: r.right, b: r.bottom };
        });
      const centers = [crBox, ...rs].map((r) => (r.t + r.b) / 2);
      const cy = Math.max(...centers) - Math.min(...centers);
      const pair = (a, b) => {
        const ix = Math.max(0, Math.min(a.r, b.r) - Math.max(a.l, b.l));
        const iy = Math.max(0, Math.min(a.b, b.b) - Math.max(a.t, b.t));
        return ix * iy;
      };
      let overlap = 0;
      for (let i = 0; i < rs.length; i += 1) {
        overlap = Math.max(overlap, pair(crBox, rs[i]));
        for (let j = i + 1; j < rs.length; j += 1) overlap = Math.max(overlap, pair(rs[i], rs[j]));
      }
      return {
        topHasChan: top.contains(chan),
        topHasTools: top.contains(tools),
        toolsInBox: box.contains(tools),
        taInBox: box.contains(ta),
        sendInBox: box.contains(send),
        sendInTop: top.contains(send),
        cy: Math.round(cy * 100) / 100,
        overlap: Math.round(overlap * 100) / 100,
        rightGap: Math.round((topR.right - tr.right) * 100) / 100,
        taWidth: Math.round(ta.getBoundingClientRect().width * 100) / 100,
        docOverflow: document.documentElement.scrollWidth - document.documentElement.clientWidth,
      };
    })()`);
    const geomOk = (m) => Boolean(m) && m.topHasChan && m.topHasTools && !m.toolsInBox
      && m.taInBox && m.sendInBox && !m.sendInTop && m.cy <= 4 && m.overlap === 0
      && Math.abs(m.rightGap) <= 2 && m.docOverflow <= 1;
    await ctx.setViewport(390, 844, true, { touch: true });
    await cdp.send('Page.reload');
    await wait("document.querySelectorAll('.group-msg').length >= 40"
      + " && Boolean(document.querySelector('.group-composer__top'))", 15000, '390 单流首屏');
    await sleep(350);
    const preObj = await ev(`({ hoverNone: matchMedia('(hover: none)').matches,
      pointerCoarse: matchMedia('(pointer: coarse)').matches })`);
    add(assertions, 'B42-hover-none-precond',
      preObj.hoverNone === true && preObj.pointerCoarse === true,
      `hover:none=${preObj.hoverNone} pointer:coarse=${preObj.pointerCoarse}`);
    const defaultHidden = await ev(`(() => {
      const rows = [...document.querySelectorAll('.group-msg')].slice(0, 6);
      const bad = [];
      for (const r of rows) {
        const a = r.querySelector('.group-msg__actions');
        if (!a) { bad.push('missing-actions'); continue; }
        const cs = getComputedStyle(a);
        if (cs.opacity !== '0' || cs.pointerEvents !== 'none') {
          bad.push(cs.opacity + '/' + cs.pointerEvents);
        }
      }
      return { bad, openCount: document.querySelectorAll('.group-msg.is-actions-open').length };
    })()`);
    add(assertions, 'B42-V1-1-default-hidden',
      defaultHidden.bad.length === 0 && defaultHidden.openCount === 0,
      `bad=${JSON.stringify(defaultHidden.bad)} openCount=${defaultHidden.openCount}`);
    const rowIds = await ev(`Array.from(document.querySelectorAll('.group-msg'))
      .filter((r) => r.dataset.channel === 'group' && r.dataset.msgId)
      .slice(0, 2).map((r) => r.dataset.msgId)`);
    const [idA, idB] = rowIds;
    const clickBody = (id) => ctx.click(
      `document.querySelector('.group-msg[data-msg-id="${id}"] .group-msg__body')`);
    await clickBody(idA);
    const sA1 = await rowState(idA);
    add(assertions, 'B42-V1-1-tap-open',
      Boolean(sA1) && sA1.open && sA1.opacity === '1' && sA1.pe === 'auto' && sA1.count === 1,
      `A=${JSON.stringify(sA1)}`);
    await clickBody(idB);
    const sA2 = await rowState(idA);
    const sB2 = await rowState(idB);
    add(assertions, 'B42-V1-1-single-select',
      Boolean(sA2 && sB2) && !sA2.open && sB2.open && sB2.opacity === '1' && sB2.count === 1,
      `A=${JSON.stringify(sA2)} B=${JSON.stringify(sB2)}`);
    // 注入含链接/代码块与超长正文的两条消息（SSE 真实路径）
    const linkId = 'b42uxlink00000000000000000000001';
    const longId = 'b42uxlong00000000000000000000002';
    const nowIso = new Date().toISOString();
    started.broadcast('group_message', {
      ns: 'demo',
      msg: { msg_id: linkId, ns: 'demo', room: 'default', from: 'zcode-main',
        body: '[链接](https://example.com/b42)\n\n```js\nconst a = 1;\n```',
        ts: nowIso, received_at: nowIso },
    });
    started.broadcast('group_message', {
      ns: 'demo',
      msg: { msg_id: longId, ns: 'demo', room: 'default', from: 'zcode-task',
        body: Array.from({ length: 14 }, (_, i) => `第${i + 1}行长文样本`).join('\n'),
        ts: nowIso, received_at: nowIso },
    });
    await wait(`!!document.querySelector('.group-msg[data-msg-id="${linkId}"]')`
      + ` && !!document.querySelector('.group-msg[data-msg-id="${longId}"]')`, 6000, 'SSE 注入样本');
    // 子元素忽略：操作条内按钮 / 代码复制 / 链接 / 展开全文
    await clickBody(linkId);
    const childBefore = await rowState(linkId);
    await ctx.click(`document.querySelector('.group-msg[data-msg-id="${linkId}"] .md-code__copy')`);
    const afterCode = await rowState(linkId);
    await ev(`(() => {
      const r = document.querySelector('.group-msg[data-msg-id="${linkId}"]');
      const a = r && r.querySelector('a.md-link');
      if (!a) return false;
      window.__b42LinkClick = false;
      a.addEventListener('click', (e) => { window.__b42LinkClick = true; e.preventDefault(); },
        { once: true });
      a.click();
      return true;
    })()`);
    await sleep(200);
    const afterLink = await rowState(linkId);
    const linkClicked = await ev('Boolean(window.__b42LinkClick)');
    await ctx.click(`document.querySelector('.group-msg[data-msg-id="${linkId}"] .group-msg__action')`);
    const afterAction = await rowState(linkId);
    await clickBody(longId);
    const longBefore = await rowState(longId);
    await ctx.click(`document.querySelector('.group-msg[data-msg-id="${longId}"] .group-msg__expand')`);
    const longAfter = await ev(`(() => {
      const r = document.querySelector('.group-msg[data-msg-id="${longId}"]');
      return {
        open: r.classList.contains('is-actions-open'),
        collapsed: r.querySelector('.group-msg__body').classList.contains('is-collapsed'),
        btn: (r.querySelector('.group-msg__expand') || {}).textContent || '',
      };
    })()`);
    add(assertions, 'B42-V1-1-child-ignored',
      Boolean(childBefore && afterCode && afterLink && afterAction && longBefore)
      && childBefore.open && afterCode.open && afterLink.open && afterAction.open
      && linkClicked === true && longBefore.open
      && longAfter.open && longAfter.collapsed === false && longAfter.btn === '收起'
      && afterAction.count === 1 && longAfter.open === true,
      `code=${afterCode && afterCode.open} link=${afterLink && afterLink.open}/${linkClicked}`
      + ` action=${afterAction && afterAction.open} long=${longBefore && longBefore.open}`
      + `→${longAfter.open}/${longAfter.collapsed}/${longAfter.btn}`);
    // 选区防误触：A 展开时在 B 选中文本再点 B，应保持 A 展开
    await clickBody(idA);
    await ev(`(() => {
      const r = document.querySelector('.group-msg[data-msg-id="${idB}"] .group-msg__body');
      const range = document.createRange();
      range.selectNodeContents(r);
      const sel = window.getSelection();
      sel.removeAllRanges();
      sel.addRange(range);
      return String(sel).length;
    })()`);
    await clickBody(idB);
    const selA = await rowState(idA);
    const selB = await rowState(idB);
    await ev('window.getSelection().removeAllRanges()');
    add(assertions, 'B42-V1-1-selection-ignored',
      Boolean(selA && selB) && selA.open && !selB.open && selA.count === 1,
      `A=${JSON.stringify(selA)} B=${JSON.stringify(selB)}`);
    // 位移 >12px 防误触：A 展开时 pointerdown→位移 20px click B，应保持 A 展开
    await ev(`(() => {
      const b = document.querySelector('.group-msg[data-msg-id="${idB}"] .group-msg__body');
      b.dispatchEvent(new PointerEvent('pointerdown', { bubbles: true, clientX: 10, clientY: 10 }));
      b.dispatchEvent(new MouseEvent('click', { bubbles: true, clientX: 30, clientY: 10 }));
      return true;
    })()`);
    await sleep(150);
    const dragA = await rowState(idA);
    const dragB = await rowState(idB);
    add(assertions, 'B42-V1-1-drag-ignored',
      Boolean(dragA && dragB) && dragA.open && !dragB.open && dragA.count === 1,
      `A=${JSON.stringify(dragA)} B=${JSON.stringify(dragB)}`);
    // 批42 S1 P3-1：Chromium touch-adjust 边缘吸附 dx≈7~8px 不算拖拽（阈值 6px 会吞边缘点击）。
    await ev(`(() => {
      const b = document.querySelector('.group-msg[data-msg-id="${idB}"] .group-msg__body');
      b.dispatchEvent(new PointerEvent('pointerdown', { bubbles: true, clientX: 100, clientY: 100 }));
      b.dispatchEvent(new MouseEvent('click', { bubbles: true, clientX: 108, clientY: 102 }));
      return true;
    })()`);
    await sleep(150);
    const adjustA = await rowState(idA);
    const adjustB = await rowState(idB);
    add(assertions, 'B42-V1-1-touch-adjust-tolerated',
      Boolean(adjustA && adjustB) && !adjustA.open && adjustB.open && adjustB.count === 1,
      `dx=8/dy=2 应照常展开：A=${JSON.stringify(adjustA)} B=${JSON.stringify(adjustB)}`);
    // 批42 S1 P3-2：pointercancel 清起点，后续大位移 click（键盘 Enter 合成 0/0）不得误判拖拽。
    await ev(`(() => {
      const b = document.querySelector('.group-msg[data-msg-id="${idA}"] .group-msg__body');
      b.dispatchEvent(new PointerEvent('pointerdown', { bubbles: true, clientX: 300, clientY: 300 }));
      b.dispatchEvent(new PointerEvent('pointercancel', { bubbles: true }));
      b.dispatchEvent(new MouseEvent('click', { bubbles: true, clientX: 0, clientY: 0 }));
      return true;
    })()`);
    await sleep(150);
    const cancelA = await rowState(idA);
    const cancelB = await rowState(idB);
    add(assertions, 'B42-V1-1-pointercancel-clears',
      Boolean(cancelA && cancelB) && cancelA.open && !cancelB.open && cancelA.count === 1,
      `cancel 后 click 应正常展开 A：A=${JSON.stringify(cancelA)} B=${JSON.stringify(cancelB)}`);
    await clickBody(idA);
    await sleep(150);
    // 再点本行收起
    await clickBody(idB);
    const openB = await rowState(idB);
    await clickBody(idB);
    const closeB = await rowState(idB);
    add(assertions, 'B42-V1-1-tap-close',
      Boolean(openB && closeB) && openB.open && !closeB.open && closeB.count === 0,
      `open=${openB && openB.open} close=${JSON.stringify(closeB)}`);
    // 点日期 / 流面板底部真实触摸空白收起（批43 T3：真 Touch + elementFromPoint 自证）
    await clickBody(idA);
    await ctx.click("document.querySelector('.group-date')");
    const afterDate = await rowState(idA);
    await clickBody(idA);
    const blankPt = await ev(`(() => {
      const sc = document.querySelector('.group-panel__scroll');
      if (!sc) return null;
      sc.scrollTop = sc.scrollHeight;
      const r = sc.getBoundingClientRect();
      for (const [x, y] of [[r.left + r.width / 2, r.bottom - 1],
        [r.left + r.width / 2, r.bottom - 3], [r.left + 1, r.bottom - 1],
        [r.right - 1, r.bottom - 1]]) {
        const el = document.elementFromPoint(x, y);
        if (!el || !sc.contains(el)) continue;
        if (el.closest('.group-msg') || el.closest('.group-date')) continue;
        return { x: Math.round(x), y: Math.round(y), cls: String(el.className || el.tagName) };
      }
      return null;
    })()`);
    add(assertions, 'B42-V1-1-blank-precond', Boolean(blankPt),
      `blankPt=${JSON.stringify(blankPt)}（须在 .group-panel__scroll 空白且不在消息行/日期内）`);
    if (blankPt) {
      await cdp.send('Input.dispatchTouchEvent', {
        type: 'touchStart', touchPoints: [{ x: blankPt.x, y: blankPt.y }],
      });
      await cdp.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] });
      await sleep(200);
    }
    const afterBlank = await rowState(idA);
    add(assertions, 'B42-V1-1-blank-close',
      Boolean(afterDate && afterBlank) && !afterDate.open && !afterBlank.open
      && afterBlank.count === 0,
      `date=${JSON.stringify(afterDate)} blank=${JSON.stringify(afterBlank)} pt=${JSON.stringify(blankPt)}`);
    // 流外区域（发信栏）收起
    await clickBody(idA);
    await ctx.click("document.querySelector('.group-composer__input')");
    const afterOutside = await rowState(idA);
    add(assertions, 'B42-V1-1-outside-close',
      Boolean(afterOutside) && !afterOutside.open && afterOutside.count === 0,
      `outside=${JSON.stringify(afterOutside)}`);
    // render 重绘保留展开态；筛选移除清状态
    await clickBody(idA);
    const renderId = 'b42uxrender0000000000000000000003';
    started.broadcast('group_message', {
      ns: 'demo',
      msg: { msg_id: renderId, ns: 'demo', room: 'default', from: 'zcode-coord',
        body: '批42 重绘保态样本', ts: new Date().toISOString(), received_at: new Date().toISOString() },
    });
    await wait(`!!document.querySelector('.group-msg[data-msg-id="${renderId}"]')`,
      6000, '重绘样本');
    const afterRender = await rowState(idA);
    add(assertions, 'B42-V1-1-render-keep',
      Boolean(afterRender) && afterRender.open && afterRender.count === 1,
      `render=${JSON.stringify(afterRender)}`);
    await ctx.click(`document.querySelector('.stream-filter[data-filter="dm"]')`);
    await sleep(300);
    const afterFilter = await ev(`({
      count: document.querySelectorAll('.group-msg.is-actions-open').length,
      hasA: Boolean(document.querySelector('.group-msg[data-msg-id="${idA}"]')),
    })`);
    add(assertions, 'B42-V1-1-filter-clear',
      afterFilter.count === 0 && afterFilter.hasA === false,
      `filter=${JSON.stringify(afterFilter)}`);
    await ctx.click(`document.querySelector('.stream-filter[data-filter="all"]')`);
    await sleep(300);
    if (screenshot && outDir) {
      const shot = path.join(outDir, 'b42-space-390x844.png');
      await capture(cdp, shot);
      screenshots.push(shot);
    }
    await sleep(200);
    const m390 = await measureComposer();
    add(assertions, 'B42-V1-2-geom-390',
      geomOk(m390) && m390.taWidth >= 240,
      `m=${JSON.stringify(m390)}`);
    await ctx.click("document.querySelector('.composer-chan__btn[aria-pressed=\"false\"]')");
    await sleep(250);
    const dmAt = await ev(`(() => {
      const b = document.querySelector('.group-composer__at');
      if (!b) return null;
      const r = b.getBoundingClientRect();
      return { hidden: b.hidden, disabled: b.disabled, width: r.width,
        chan: (document.querySelector('.composer-chan__btn[aria-pressed="true"]') || {}).textContent || '' };
    })()`);
    add(assertions, 'B42-V1-2-dm-at-zero',
      Boolean(dmAt) && dmAt.hidden === true && dmAt.disabled === true && dmAt.width === 0,
      `dmAt=${JSON.stringify(dmAt)}`);
    await ctx.click("Array.from(document.querySelectorAll('.composer-chan__btn')).find((b) => b.textContent.trim() === '群聊')");
    await sleep(250);
    await ctx.setViewport(360, 780, true, { touch: true });
    await sleep(350);
    const m360 = await measureComposer();
    add(assertions, 'B42-V1-2-geom-360', geomOk(m360), `m=${JSON.stringify(m360)}`);
    await ev(`(() => {
      document.getElementById('b42-font-scale')?.remove();
      const st = document.createElement('style');
      st.id = 'b42-font-scale';
      st.textContent = ':root{--fs-xs:14.3px;--fs-sm:15.6px;--fs-base:18.2px;--fs-lg:20.8px;}'
        + '.group-composer__at{font-size:18.2px;}.group-composer__send{font-size:16.9px;}';
      document.head.appendChild(st);
      return true;
    })()`);
    await sleep(350);
    const m360x = await measureComposer();
    add(assertions, 'B42-V1-2-geom-360-1p3x', geomOk(m360x), `m=${JSON.stringify(m360x)}`);
    await ev("document.getElementById('b42-font-scale')?.remove()");
    await ctx.setViewport(390, 844, true, { touch: true });
    await nav('space/demo', "document.querySelectorAll('.group-msg').length >= 40"
      + " && Boolean(document.querySelector('.group-composer__toggle'))", 'V-1-3 新页');
    const toggles = () => ev(`(() => {
      const find = (t) => Array.from(document.querySelectorAll('.group-composer__toggle'))
        .find((b) => b.textContent.trim() === t);
      const w = find('静默');
      const tr = find('追回票');
      const ch = document.querySelector('.composer-chan__btn[aria-pressed="true"]');
      return {
        wake: w ? w.getAttribute('aria-pressed') : null,
        track: tr ? tr.getAttribute('aria-pressed') : null,
        chan: ch ? ch.textContent.trim() : null,
      };
    })()`);
    const clickToggle = (label) => ctx.click(`Array.from(document.querySelectorAll('.group-composer__toggle')).find((b) => b.textContent.trim() === '${label}')`);
    const clickChan = (label) => ctx.click(`Array.from(document.querySelectorAll('.composer-chan__btn')).find((b) => b.textContent.trim() === '${label}')`);
    const t0 = await toggles();
    await clickToggle('静默');
    await clickToggle('追回票');
    const tGroup = await toggles();
    await clickChan('私聊');
    await sleep(250);
    const tDm0 = await toggles();
    add(assertions, 'B42-V1-3-initial',
      t0.chan === '群聊' && t0.wake === 'false' && t0.track === 'false'
      && tGroup.wake === 'true' && tGroup.track === 'true'
      && tDm0.chan === '私聊' && tDm0.wake === 'false' && tDm0.track === 'true',
      `t0=${JSON.stringify(t0)} group=${JSON.stringify(tGroup)} dm0=${JSON.stringify(tDm0)}`);
    await clickToggle('追回票');
    await clickToggle('静默');
    const tDm1 = await toggles();
    await clickChan('群聊');
    await sleep(250);
    const tGroupBack = await toggles();
    await clickChan('私聊');
    await sleep(250);
    const tDmBack = await toggles();
    add(assertions, 'B42-V1-3-memory',
      tDm1.wake === 'true' && tDm1.track === 'false'
      && tGroupBack.chan === '群聊' && tGroupBack.wake === 'true' && tGroupBack.track === 'true'
      && tDmBack.chan === '私聊' && tDmBack.wake === 'true' && tDmBack.track === 'false',
      `dm1=${JSON.stringify(tDm1)} groupBack=${JSON.stringify(tGroupBack)} dmBack=${JSON.stringify(tDmBack)}`);
    const setText = (sel, val) => ev(`(() => {
      const t = document.querySelector(${JSON.stringify(sel)});
      if (!t) return false;
      t.value = ${JSON.stringify(val)}; t.dispatchEvent(new Event('input', { bubbles: true })); return true;
    })()`);
    // 群聊载荷：group 记忆 {wakeOff:true, trackOn:true}
    await clickChan('群聊');
    await sleep(250);
    await setText('.group-composer__input', '批42 群聊载荷');
    let before = started.posted.length;
    await ctx.click("document.querySelector('.group-composer__send')");
    const gPost = await H.waitFor(() => started.posted.slice(before)
      .find((x) => x.path === '/api/group/send'), 5000, 'group send posted');
    add(assertions, 'B42-V1-3-payload-group',
      Boolean(gPost) && gPost.body.wake === false && gPost.body.track === true,
      `body=${JSON.stringify(gPost && gPost.body)}`);
    // 私聊载荷：dm 记忆 {wakeOff:true, trackOn:false}
    await clickChan('私聊');
    await sleep(250);
    await setText('.composer-to', 'zcode-main');
    await setText('.group-composer__input', '批42 私聊载荷');
    before = started.posted.length;
    await ctx.click("document.querySelector('.group-composer__send')");
    const dPost = await H.waitFor(() => started.posted.slice(before)
      .find((x) => x.path === '/api/send'), 5000, 'dm send posted');
    add(assertions, 'B42-V1-3-payload-dm',
      Boolean(dPost) && dPost.body.wake === false && dPost.body.track === false
      && dPost.body.to === 'zcode-main',
      `body=${JSON.stringify(dPost && dPost.body)}`);
    await nav('manage', "Boolean(document.querySelector('.manage-hidden__toggle'))",
      '管理页隐藏空间');
    await ctx.click("document.querySelector('.manage-hidden__toggle')");
    await wait("document.querySelectorAll('.manage-hidden [data-hidden-ns]').length === 2",
      5000, '隐藏空间行');
    await sleep(250);
    const hiddenRows = await ev(`(() => {
      const rows = [...document.querySelectorAll('.manage-hidden [data-hidden-ns]')];
      return rows.map((row) => {
        const btns = [...row.querySelectorAll('.btn')]
          .filter((b) => b.getBoundingClientRect().width > 0);
        const rs = btns.map((b) => b.getBoundingClientRect());
        let overlap = 999;
        if (rs.length === 2) {
          const ix = Math.max(0, Math.min(rs[0].right, rs[1].right)
            - Math.max(rs[0].left, rs[1].left));
          const iy = Math.max(0, Math.min(rs[0].bottom, rs[1].bottom)
            - Math.max(rs[0].top, rs[1].top));
          overlap = Math.round(ix * iy * 100) / 100;
        }
        return {
          n: btns.length,
          topDiff: rs.length === 2 ? Math.abs(rs[0].top - rs[1].top) : 999,
          overlap,
          rowOverflow: row.scrollWidth - row.clientWidth,
          docOverflow: document.documentElement.scrollWidth - document.documentElement.clientWidth,
        };
      });
    })()`);
    add(assertions, 'B42-V2-1-hidden-buttons',
      hiddenRows.length === 2 && hiddenRows.every((r) => r.n === 2 && r.topDiff <= 1
        && r.overlap === 0 && r.rowOverflow <= 1 && r.docOverflow <= 1),
      `rows=${JSON.stringify(hiddenRows)}`);
    await nav('space/demo', "document.querySelectorAll('.seat').length >= 1",
      'Space 席位栏');
    await ctx.click("document.querySelector('.seats-toggle')");
    await wait("Boolean(document.querySelector('.seats.is-open'))", 4000, '席位抽屉展开');
    await sleep(300);
    const seatState = await ev(`(() => {
      const row = document.querySelector('.seat[data-seat-id="${LONG_SEAT_ID}"]');
      if (!row) return null;
      const idEl = row.querySelector('.seat__id');
      const nameEl = idEl && (idEl.querySelector('.seat__name') || idEl.querySelector('.mono'));
      const badges = idEl ? [...idEl.querySelectorAll('.badge')] : [];
      const list = document.querySelector('.seats__list');
      const csMono = nameEl ? getComputedStyle(nameEl) : null;
      return {
        idText: nameEl ? nameEl.textContent : '',
        badges: badges.map((b) => {
          const cs = getComputedStyle(b);
          return { text: b.textContent, display: cs.display, shrink: cs.flexShrink,
            sw: b.scrollWidth, cw: b.clientWidth };
        }),
        mono: csMono ? { overflow: csMono.overflow, textOverflow: csMono.textOverflow,
          minWidth: csMono.minWidth, sw: nameEl.scrollWidth, cw: nameEl.clientWidth } : null,
        docOverflow: document.documentElement.scrollWidth - document.documentElement.clientWidth,
        seatsOverflow: list ? list.scrollWidth - list.clientWidth : 0,
      };
    })()`);
    const visibleBadges = seatState ? seatState.badges.filter((b) => b.display !== 'none') : [];
    add(assertions, 'B42-V2-1-seat-badge',
      Boolean(seatState) && seatState.idText === LONG_SEAT_ID
      && seatState.badges.length >= 1
      && seatState.badges.every((b) => b.shrink === '0')
      && visibleBadges.length >= 1
      && visibleBadges.every((b) => b.sw <= b.cw + 1)
      && seatState.mono && seatState.mono.overflow === 'hidden'
      && seatState.mono.textOverflow === 'ellipsis' && seatState.mono.minWidth === '0px'
      && seatState.mono.sw > seatState.mono.cw
      && seatState.docOverflow <= 1 && seatState.seatsOverflow <= 1,
      `seat=${JSON.stringify(seatState)}`);
    await ctx.setViewport(1440, 900, false, { touch: false });
    const dp = await ev(`({ hoverHover: matchMedia('(hover: hover)').matches,
      hoverNone: matchMedia('(hover: none)').matches })`);
    add(assertions, 'B42-desktop-hover-precond',
      dp.hoverHover === true && dp.hoverNone === false,
      `hover:hover=${dp.hoverHover} hover:none=${dp.hoverNone}`);
    await nav('space/demo', "document.querySelectorAll('.group-msg').length >= 40",
      '桌面单流');
    const m1440 = await measureComposer();
    add(assertions, 'B42-V1-2-geom-1440', geomOk(m1440), `m=${JSON.stringify(m1440)}`);
    const deskIds = await ev(`Array.from(document.querySelectorAll('.group-msg'))
      .filter((r) => r.dataset.channel === 'group' && r.dataset.msgId)
      .slice(0, 2).map((r) => r.dataset.msgId)`);
    const [dA, dB] = deskIds;
    await ev(`(() => {
      const r = document.querySelector('.group-msg[data-msg-id="${dA}"]');
      r.scrollIntoView({ block: 'center' });
      return true;
    })()`);
    await sleep(200);
    const dRect = await ev(`(() => {
      const r = document.querySelector('.group-msg[data-msg-id="${dA}"] .group-msg__body');
      const b = r.getBoundingClientRect();
      return { x: b.left + b.width / 2, y: b.top + b.height / 2 };
    })()`);
    await cdp.send('Input.dispatchMouseEvent', { type: 'mouseMoved', x: dRect.x, y: dRect.y });
    await sleep(350);
    const hoverOn = await rowState(dA);
    await cdp.send('Input.dispatchMouseEvent', { type: 'mouseMoved', x: 5, y: 5 });
    await sleep(350);
    const hoverOff = await rowState(dA);
    add(assertions, 'B42-V1-1-desktop-hover',
      Boolean(hoverOn && hoverOff) && hoverOn.opacity === '1' && hoverOn.pe === 'auto'
      && hoverOff.opacity === '0' && hoverOff.pe === 'none',
      `on=${JSON.stringify(hoverOn)} off=${JSON.stringify(hoverOff)}`);
    await ev(`(() => {
      const r = document.querySelector('.group-msg[data-msg-id="${dB}"]');
      const btn = r && r.querySelector('.group-msg__action');
      if (btn) btn.focus();
      return Boolean(btn);
    })()`);
    await sleep(250);
    const focusOn = await rowState(dB);
    await ev(`(() => {
      const r = document.querySelector('.group-msg[data-msg-id="${dB}"]');
      const btn = r && r.querySelector('.group-msg__action');
      if (btn) btn.blur();
      return true;
    })()`);
    await sleep(250);
    const focusOff = await rowState(dB);
    add(assertions, 'B42-V1-1-desktop-focus',
      Boolean(focusOn && focusOff) && focusOn.opacity === '1' && focusOn.pe === 'auto'
      && focusOff.opacity === '0' && focusOff.pe === 'none',
      `on=${JSON.stringify(focusOn)} off=${JSON.stringify(focusOff)}`);
    await clickBody(dA);
    const pinOn = await rowState(dA);
    await ctx.click("document.querySelector('.group-panel__list')");
    const pinOff = await rowState(dA);
    add(assertions, 'B42-V1-1-desktop-click-pin',
      Boolean(pinOn && pinOff) && pinOn.open && !pinOff.open && pinOff.count === 0,
      `on=${JSON.stringify(pinOn)} off=${JSON.stringify(pinOff)}`);
    });
  } finally {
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
    if (prep && prep.tempRoot) { H.removeDir(prep.tempRoot); prep.tempRoot = null; }
    result.exit = code;
    result.ok = code === 0 && result.assertions.every((a) => a.ok);
    if (error) result.error = String(error);
    if (args.error) result.error = args.error;
    process.stdout.write(`__B42_UX_RESULT__=${JSON.stringify(result)}\n`);
    process.exit(code);
  };
  if (args.help) {
    process.stdout.write('用法: b42_mobile_ux_probe.cjs --post [--out dir] [tree] |'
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
  const expectedOf = (variant) => (variant === 'hover-always'
    ? 'B42-V1-1-default-hidden' : 'B42-V1-3-memory');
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
          if (mp.tempRoot) H.removeDir(mp.tempRoot);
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
    if (args.mode !== 'batch') add(result.assertions, 'B42-probe-exception', false, String(err && err.message || err));
  } finally {
    if (pool) await pool.close();
    if (prep && prep.tempRoot) { H.removeDir(prep.tempRoot); prep.tempRoot = null; }
  }
  if (fatal) return finish(fatal.code, fatal.msg);
  if (args.mode === 'batch') {
    process.stderr.write(`[b42-ux] batch post=${result.legs.post.assertions.length} `
      + `mutations=${MUTATIONS.map((v) => `${v}:${result.legs[v].mutationRed}`).join(',')}\n`);
    return finish(result.ok ? 0 : 1);
  }
  if (args.mode === 'mutate') {
    process.stderr.write(`[b42-ux] mutate=${args.mutate} assertions=${result.assertions.length}`
      + ` red=${result.mutationRed} redIds=${result.redIds.join(',') || 'none'}\n`);
    return finish(1);
  }
  const failed = result.assertions.filter((a) => !a.ok);
  process.stderr.write(`[b42-ux] post assertions=${result.assertions.length}`
    + ` failed=${failed.map((a) => a.id).join(',') || 'none'}\n`);
  return finish(failed.length ? 1 : 0);
}
main().catch((err) => {
  process.stdout.write(`__B42_UX_RESULT__=${JSON.stringify({
    probe: PROBE, ok: false, exit: 1, error: String(err && err.message ? err.message : err),
  })}\n`);
  process.exit(1);
});
