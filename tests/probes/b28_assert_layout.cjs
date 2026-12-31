#!/usr/bin/env node
/**
 * b28 断言模块：Space 头部几何 / 唯一底栏 / @ 浮层 / loadMore 补偿（批34 4a 五拆）。
 * 串行执行，共享同一页面态；本模块不含浏览器生命周期。
 */
'use strict';

const { add, waitFor, sleep } = require('./b28_cdp_harness.cjs');

async function runLayout(ctx, assertions) {
  const { evalJs, setViewport, key, click } = ctx;

  // v1.0.1：就绪判据改为「单流筛选条 + 唯一底栏」（旧视图切换/写邮件已删除）
  await waitFor(async () => evalJs(`(() => {
    const fb = document.querySelector('.stream-filterbar');
    const comp = document.querySelector('.group-composer');
    return !document.hidden && !!fb && !!comp;
  })()`), 15000, 'Space 页就绪（v1.0.1 单流：筛选条 + 唯一底栏）');

  const headerMetrics = () => evalJs(`(() => {
    const head = document.querySelector('.group-panel__head');
    const fb = document.querySelector('.stream-filterbar');
    const chan = document.querySelector('.composer-chan');
    if (!head || !fb || !chan) return null;
    const hr = head.getBoundingClientRect();
    const fr = fb.getBoundingClientRect();
    const cr = chan.getBoundingClientRect();
    return {
      headLeft: hr.left, fbLeft: fr.left,
      fbH: fr.height, chanH: cr.height,
      overflow: document.documentElement.scrollWidth - window.innerWidth,
    };
  })()`);

  for (const [tag, w, h, mobile] of [['1440', 1440, 900, false], ['390', 390, 844, true]]) {
    await setViewport(w, h, mobile);
    await sleep(400);
    const m = await headerMetrics();
    if (!m) throw new Error(`headerMetrics null @${tag}`);
    add(assertions, `HDR-${tag}-left`, Math.abs(m.fbLeft - m.headLeft) <= 24,
      `filterbarLeft=${m.fbLeft} headLeft=${m.headLeft}（筛选条应在头部左侧，允许内边距）`);
    add(assertions, `HDR-${tag}-height`, m.fbH > 0 && m.fbH <= 40 && m.chanH > 0 && m.chanH <= 40,
      `filterbar=${m.fbH} chanSwitch=${m.chanH}（两者均应为紧凑控件 ≤40px）`);
    add(assertions, `HDR-${tag}-overflow`, m.overflow <= 1,
      `scrollWidth-innerWidth=${m.overflow}（零横向溢出）`);
  }

  await setViewport(1440, 900, false);
  // v1.0.1：单流首屏即渲染（无切换前置），直接等消息行出现
  await waitFor(async () => evalJs(`document.querySelectorAll('.group-msg').length >= 40`), 12000, '单流消息渲染');
  await sleep(300);
  // 探针量测关闭平滑滚动，避免 scrollTop 赋值与动画叠加造成假漂移。
  await evalJs(`(() => {
    const sc = document.querySelector('.group-panel__scroll');
    if (sc) sc.style.scrollBehavior = 'auto';
  })()`);

  // v1.0.1：底栏是「主区唯一固定发信栏」，在流面板**下方**（不再叠在面板内）。
  // 判据随之等价迁移：底栏底边贴主区（.space__main）底边 ≤2px。
  const composerMetrics = () => evalJs(`(() => {
    const main = document.querySelector('.space__main');
    const comp = document.querySelector('.group-composer');
    const ta = document.querySelector('.group-composer__input');
    const sc = document.querySelector('.group-panel__scroll');
    if (!main || !comp || !ta || !sc) return null;
    return {
      panelBottom: main.getBoundingClientRect().bottom,
      compBottom: comp.getBoundingClientRect().bottom,
      compTop: comp.getBoundingClientRect().top,
      resize: getComputedStyle(ta).resize,
      chips: Boolean(document.querySelector('.group-composer__chips')),
      at: Boolean(document.querySelector('.group-composer__at')),
      rows: document.querySelectorAll('.group-msg').length,
    };
  })()`);

  const c0 = await composerMetrics();
  add(assertions, 'GROUP-composer-fixed', Math.abs(c0.compBottom - c0.panelBottom) <= 2,
    `compBottom=${c0.compBottom} panelBottom=${c0.panelBottom}（底栏贴底 ≤2px）`);
  add(assertions, 'GROUP-resize-none', c0.resize === 'none', `textarea resize=${c0.resize}`);
  add(assertions, 'GROUP-no-chip-wall', c0.chips === false && c0.at === true,
    `chips=${c0.chips} atBtn=${c0.at}`);

  await evalJs(`(() => { const sc = document.querySelector('.group-panel__scroll'); sc.scrollTop = 0; return sc.scrollTop; })()`);
  await sleep(200);
  const c1 = await composerMetrics();
  await evalJs(`(() => { const sc = document.querySelector('.group-panel__scroll'); sc.scrollTop = sc.scrollHeight; return sc.scrollTop; })()`);
  await sleep(200);
  const c2 = await composerMetrics();
  add(assertions, 'GROUP-composer-stationary', Math.abs(c1.compBottom - c2.compBottom) <= 1,
    `scroll 前后 compBottom ${c1.compBottom} -> ${c2.compBottom}（位移 ≤1px）`);

  // @ 浮层：点 @ 钮 → 键盘 ↓ + Enter 选中插入
  await evalJs(`(() => { const sc = document.querySelector('.group-panel__scroll'); sc.scrollTop = sc.scrollHeight; })()`);
  await click(`document.querySelector('.group-composer__at')`);
  const menuOpen = await waitFor(async () => evalJs(`(() => {
    const m = document.querySelector('.group-composer__menu');
    return m && !m.hidden && m.querySelectorAll('.group-mention-item').length >= 2;
  })()`), 3000, '@ 浮层展开');
  add(assertions, 'MENTION-menu-open', menuOpen === true, '点 @ 钮后浮层展开且候选 ≥2');
  await key('ArrowDown', 'ArrowDown', 40);
  await key('Enter', 'Enter', 13);
  const mentionValue = await evalJs(`document.querySelector('.group-composer__input').value`);
  add(assertions, 'MENTION-keyboard-insert', /^@[A-Za-z0-9._-]+ $/.test(String(mentionValue || '')),
    `textarea=${JSON.stringify(mentionValue)}（应为 @id + 空格）`);

  // loadMore 滚动补偿：记录锚点消息 top，点「加载更早」后同 id 消息 top 漂移 ≤2px
  await evalJs(`(() => { const sc = document.querySelector('.group-panel__scroll'); sc.scrollTop = 0; })()`);
  await sleep(200);
  const c3 = await composerMetrics();
  const anchor = await evalJs(`(() => {
    const first = document.querySelector('.group-msg');
    if (!first) return null;
    return { id: first.dataset.msgId, top: first.getBoundingClientRect().top, n: document.querySelectorAll('.group-msg').length };
  })()`);
  add(assertions, 'GROUP-loadmore-anchor-visible', Boolean(anchor && anchor.id),
    `anchor=${JSON.stringify(anchor)}`);
  if (anchor && anchor.id) {
    await click(`document.querySelector('.group-panel__more .btn')`);
    await waitFor(async () => evalJs(`document.querySelectorAll('.group-msg').length > ${anchor.n}`), 5000, 'loadMore 新页');
    await sleep(500);
    const after = await evalJs(`(() => {
      const n = document.querySelector('.group-msg[data-msg-id="${String(anchor.id).replace(/"/g, '')}"]');
      return n ? { top: n.getBoundingClientRect().top } : null;
    })()`);
    const drift = after ? Math.abs(after.top - anchor.top) : 999;
    add(assertions, 'GROUP-loadmore-compensation', drift <= 2,
      `anchor ${anchor.id} top ${anchor.top} -> ${after ? after.top : 'missing'}（漂移 ${drift}px ≤2px）`);
    const c4 = await composerMetrics();
    add(assertions, 'GROUP-composer-stationary-after-load', Math.abs(c4.compBottom - c3.compBottom) <= 1,
      `loadMore 前后 compBottom ${c3.compBottom} -> ${c4.compBottom}`);
  }
}

module.exports = { runLayout };
