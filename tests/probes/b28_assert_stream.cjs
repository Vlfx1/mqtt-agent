#!/usr/bin/env node
/**
 * b28 断言模块：统一 IM 单流工作台（批34 4a 五拆）。
 * 覆盖首屏混排/三态筛选/唯一底栏/wake×track 四象限 + 批34 4c/4f/4g 新增真行为断言。
 * 串行执行，共享同一页面态；本模块不含浏览器生命周期。
 */
'use strict';

const { add, waitFor, sleep } = require('./b28_cdp_harness.cjs');

async function runStream(ctx, assertions, server, opts = {}) {
  const { evalJs, click, key } = ctx;

  // ── v1.0.1：统一 IM 单流工作台真行为断言（人裁拍板形态②）────────────
  // 全部走「真点击 + 真 DOM / 真 request body」，禁源码串作弊。
  //   ① 首屏即见混排统一流（群聊 + 私聊同时在场）
  //   ② 输入框上方零 `.dm-sessions` 胶囊墙（人裁明确要求彻底删掉）
  //   ③ 三态筛选 全部/群聊/私信 真过滤
  //   ④ 唯一底栏 群聊⇄私聊 切换（私聊才出现收件人框）
  //   ⑤ wake × track 四象限真实 payload
  const streamState = () => evalJs(`(() => {
    const rows = Array.from(document.querySelectorAll('.group-msg'));
    const chans = rows.map((r) => r.dataset.channel);
    return {
      total: rows.length,
      group: chans.filter((c) => c === 'group').length,
      dm: chans.filter((c) => c === 'dm').length,
      hasSessions: !!document.querySelector('.dm-sessions'),
      hasFilterbar: !!document.querySelector('.stream-filterbar'),
      filters: Array.from(document.querySelectorAll('.stream-filter')).map((b) => b.textContent.trim()),
      hasComposer: !!document.querySelector('.group-composer'),
      hasChanSwitch: !!document.querySelector('.composer-chan'),
      hasToRow: (() => { const r = document.querySelector('.composer-to-row'); return !!(r && !r.hidden); })(),
    };
  })()`);

  // ① 首屏混排：群聊与私聊同时在场（mock 两表都喂了数据）
  const st0 = await streamState();
  add(assertions, 'STREAM-first-screen-mixed',
    st0.total >= 40 && st0.group >= 1 && st0.dm >= 1,
    `首屏共 ${st0.total} 行（群聊 ${st0.group} / 私聊 ${st0.dm}）——两表须同流混排`);

  // ② 输入框上方零席位胶囊墙
  add(assertions, 'STREAM-no-seat-capsule-wall',
    st0.hasSessions === false,
    `.dm-sessions 存在=${st0.hasSessions}（人裁要求彻底删除，必须为 false）`);

  // ── 批34 4f（V-4-6）：sync-result / ack: 三路过滤 ──────────────────
  // 首屏：mock 私信表注入 sync-result、inbox+ack: 两条回执 + 一条正常正文。
  const rSync = 'e'.repeat(30) + '01';
  const rAck = 'f'.repeat(30) + '01';
  const rNormal = '9'.repeat(30) + '01';
  const presence = await evalJs(`(() => {
    const has = (id) => !!document.querySelector('.group-msg[data-msg-id="' + id + '"]');
    return { sync: has('${rSync}'), ack: has('${rAck}'), normal: has('${rNormal}') };
  })()`);
  add(assertions, 'V-4-6-first-screen',
    !presence.sync && !presence.ack && presence.normal,
    `首屏 sync-result=${presence.sync} ack:=${presence.ack} 正常=${presence.normal}`
    + `（回执两条必须滤掉，正常正文必须保留）`);

  // SSE：sync-result 与正常正文各推一条，验证实时路同一判据。
  const sseSync = 'e'.repeat(30) + '02';
  const sseNormal = '9'.repeat(30) + '02';
  if (server && typeof server.broadcast === 'function') {
    server.broadcast('message', {
      ns: 'demo',
      msg: { msg_id: sseSync, ns: 'demo', via: 'sync-result',
        body: 'ack:' + 'a'.repeat(32), from: 'zcode-main', to: 'human-user',
        ts: new Date().toISOString() },
    });
    server.broadcast('message', {
      ns: 'demo',
      msg: { msg_id: sseNormal, ns: 'demo', via: 'inbox',
        body: 'V-4-6 SSE 正常正文', from: 'zcode-main', to: 'human-user',
        ts: new Date().toISOString() },
    });
  }
  await waitFor(async () => evalJs(
    `!!document.querySelector('.group-msg[data-msg-id="${sseNormal}"]')`), 5000, 'V-4-6 SSE 正常消息');
  const ssePresence = await evalJs(`(() => {
    const has = (id) => !!document.querySelector('.group-msg[data-msg-id="' + id + '"]');
    return { sync: has('${sseSync}'), normal: has('${sseNormal}') };
  })()`);
  add(assertions, 'V-4-6-sse',
    !ssePresence.sync && ssePresence.normal,
    `SSE sync-result=${ssePresence.sync} 正常=${ssePresence.normal}（实时路不得漏过滤）`);

  // ── 批35 3d（V-3-3）：`ack:` 判据收窄真行为 ─────────────────────────
  // 旧 `startsWith('ack:')` 会把「ack: 收到，马上处理」这类普通正文误吞；
  // 新判据只认 `ack:<8+hex>`。两条都走真实 SSE 路径，禁源码串断言。
  const sseAckText = 'a'.repeat(30) + '03';
  const sseAckHex = 'b'.repeat(30) + '03';
  if (server && typeof server.broadcast === 'function') {
    server.broadcast('message', {
      ns: 'demo',
      msg: { msg_id: sseAckText, ns: 'demo', via: 'inbox',
        body: 'ack: 收到，马上处理', from: 'zcode-main', to: 'human-user',
        ts: new Date().toISOString() },
    });
    server.broadcast('message', {
      ns: 'demo',
      msg: { msg_id: sseAckHex, ns: 'demo', via: 'inbox',
        body: 'ack:' + 'c'.repeat(32), from: 'zcode-main', to: 'human-user',
        ts: new Date().toISOString() },
    });
  }
  await waitFor(async () => evalJs(
    `!!document.querySelector('.group-msg[data-msg-id="${sseAckText}"]')`), 5000,
  'V-3-3 ack: 普通正文显示');
  const ackPresence = await evalJs(`(() => {
    const has = (id) => !!document.querySelector('.group-msg[data-msg-id="' + id + '"]');
    return { text: has('${sseAckText}'), hex: has('${sseAckHex}') };
  })()`);
  add(assertions, 'V-3-3-ack-not-receipt',
    ackPresence.text && !ackPresence.hex,
    `普通「ack: 收到，马上处理」=${ackPresence.text} / 真 ack:<hex>=${ackPresence.hex}`
    + '（普通正文必须显示，真回执必须过滤）');

  // ── 批36 T3（V-2-4(2d)）：大写+尾空白回执必须过滤 ────────────────
  // 生产回执可能来自异构发送端：`ACK:` 大写 + 尾部空格。`isReceipt` 的
  // `/i` 与 `.trim()` 缺任一都会把真回执漏进正文流。
  // 注意：不得用 `d`×30+NN——mock 私信种子占用了该前缀（01..12），会撞 id。
  const sseAckUpperTrim = '0a1b2c3d4e5f60718293a4b5c6d7e8f9';
  if (server && typeof server.broadcast === 'function') {
    server.broadcast('message', {
      ns: 'demo',
      msg: { msg_id: sseAckUpperTrim, ns: 'demo', via: 'inbox',
        body: 'ACK:' + 'd'.repeat(32) + '  ', from: 'zcode-main', to: 'human-user',
        ts: new Date().toISOString() },
    });
  }
  await sleep(1200);
  const upperTrimVisible = await evalJs(
    `!!document.querySelector('.group-msg[data-msg-id="${sseAckUpperTrim}"]')`);
  add(assertions, 'V-2-4-receipt-upper-trim',
    upperTrimVisible === false,
    `大写+尾空白 ACK:<32hex>+两空格 可见=${upperTrimVisible}（必须为 false）`);

  // ③ 三态筛选存在且默认「全部」
  const allPressed = await evalJs(`(() => {
    const b = document.querySelector('.stream-filter[data-filter="all"]');
    return b ? b.getAttribute('aria-pressed') : null;
  })()`);
  add(assertions, 'STREAM-filter-triplet',
    st0.hasFilterbar && st0.filters.length === 3
    && st0.filters.includes('全部') && st0.filters.includes('群聊') && st0.filters.includes('私信')
    && allPressed === 'true',
    `筛选条=${st0.hasFilterbar} 项=${JSON.stringify(st0.filters)} 默认全部 pressed=${allPressed}`);

  // ③b 点「群聊」→ 只剩群聊行；点「私信」→ 只剩私聊行
  await click(`document.querySelector('.stream-filter[data-filter="group"]')`);
  await sleep(400);
  const stG = await streamState();
  add(assertions, 'STREAM-filter-group-only',
    stG.dm === 0 && stG.group >= 1,
    `筛选群聊后：群聊 ${stG.group} / 私聊 ${stG.dm}（私聊应为 0）`);

  await click(`document.querySelector('.stream-filter[data-filter="dm"]')`);
  await sleep(400);
  const stD = await streamState();
  add(assertions, 'STREAM-filter-dm-only',
    stD.group === 0 && stD.dm >= 1,
    `筛选私信后：群聊 ${stD.group} / 私聊 ${stD.dm}（群聊应为 0）`);

  await click(`document.querySelector('.stream-filter[data-filter="all"]')`);
  await sleep(400);

  // ④ 唯一底栏：默认群聊态（无收件人框），切私聊后出现收件人框
  const chanPressed = () => evalJs(`(() => {
    const g = document.querySelector('.composer-chan__btn[aria-pressed="true"]');
    return g ? g.textContent.trim() : null;
  })()`);
  const chan0 = await chanPressed();
  add(assertions, 'STREAM-composer-group-default',
    st0.hasComposer && st0.hasChanSwitch && chan0 === '群聊' && st0.hasToRow === false,
    `底栏=${st0.hasComposer} 通道切换=${st0.hasChanSwitch} 当前=${chan0} 收件人行=${st0.hasToRow}`);

  await click(`Array.from(document.querySelectorAll('.composer-chan__btn')).find((b) => b.textContent.trim() === '私聊')`);
  await sleep(300);
  const stDm = await streamState();
  const chan1 = await chanPressed();
  add(assertions, 'STREAM-composer-dm-shows-to',
    chan1 === '私聊' && stDm.hasToRow === true,
    `切私聊后：通道=${chan1} 收件人行=${stDm.hasToRow}（私聊态才出现收件人框）`);

  // ⑤ wake × track 四象限：先切回群聊态（④ 结束时停在私聊）
  await click(`Array.from(document.querySelectorAll('.composer-chan__btn')).find((b) => b.textContent.trim() === '群聊')`);
  await sleep(250);
  const composerToggle = (label) => `Array.from(document.querySelectorAll('.group-composer__toggle')).find((b) => b.textContent.trim() === '${label}')`;
  const togglePressed = (label) => evalJs(`(() => {
    const b = Array.from(document.querySelectorAll('.group-composer__toggle')).find((x) => x.textContent.trim() === '${label}');
    return b ? b.getAttribute('aria-pressed') : null;
  })()`);
  const setText = (sel, val) => evalJs(`(() => {
    const t = document.querySelector(${JSON.stringify(sel)});
    if (t) { t.value = ${JSON.stringify(val)}; t.dispatchEvent(new Event('input', { bubbles: true })); }
    return true;
  })()`);
  const sendAndCapture = async (path) => {
    const before = (server && server.posted ? server.posted.length : 0);
    await click(`document.querySelector('.group-composer__send')`);
    await sleep(700);
    return (server && server.posted ? server.posted.slice(before) : [])
      .filter((x) => x.path === path).pop();
  };

  // ⑤a 群聊 + 静默 → wake:false
  await click(composerToggle('静默'));
  await sleep(150);
  const gWakePressed = await togglePressed('静默');
  await setText('.group-composer__input', '@all 群静默测试');
  const gSilent = await sendAndCapture('/api/group/send');
  add(assertions, 'STREAM-group-silent-wake',
    gWakePressed === 'true' && !!gSilent && gSilent.body.wake === false,
    `群静默 pressed=${gWakePressed} payload wake=${gSilent && gSilent.body.wake}`);
  await click(composerToggle('静默'));
  await sleep(150);

  // ⑤b 群聊 + 追回票 → track:true
  await click(composerToggle('追回票'));
  await sleep(150);
  const gTrackPressed = await togglePressed('追回票');
  await setText('.group-composer__input', '群追回票测试');
  const gTrack = await sendAndCapture('/api/group/send');
  add(assertions, 'STREAM-group-track',
    gTrackPressed === 'true' && !!gTrack && gTrack.body.track === true,
    `群追回票 pressed=${gTrackPressed} payload track=${gTrack && gTrack.body.track}`);
  await click(composerToggle('追回票'));
  await sleep(150);

  // ⑤c 私聊 + 默认追回票（切到私聊时初始即 true）→ track:true
  // 必须先切到私聊通道（⑤a/⑤b 在群聊态完成）
  await click(`Array.from(document.querySelectorAll('.composer-chan__btn')).find((b) => b.textContent.trim() === '私聊')`);
  await sleep(300);
  const dmTrackPressed0 = await togglePressed('追回票');
  await setText('.composer-to', 'zcode-main,zcode-task');
  await setText('.group-composer__input', '私聊多目标测试');
  const beforeDm = (server && server.posted ? server.posted.length : 0);
  await click(`document.querySelector('.group-composer__send')`);
  await sleep(1000);
  const dmPosts = (server && server.posted ? server.posted.slice(beforeDm) : [])
    .filter((x) => x.path === '/api/send');
  const tos = dmPosts.map((x) => x.body.to);
  add(assertions, 'STREAM-dm-multi-target-track-on',
    dmPosts.length === 2 && tos.includes('zcode-main') && tos.includes('zcode-task')
    && dmPosts.every((x) => x.body.track === true) && dmTrackPressed0 === 'true',
    `私聊多目标 ${dmPosts.length} 次 to=${JSON.stringify(tos)} track=${JSON.stringify(dmPosts.map((x) => x.body.track))} 默认pressed=${dmTrackPressed0}`);

  // ⑤d 私聊 + 点掉追回票 → track:false
  await click(composerToggle('追回票'));
  await sleep(150);
  const dmTrackPressed1 = await togglePressed('追回票');
  await setText('.composer-to', 'zcode-main');
  await setText('.group-composer__input', '私聊免回测试');
  const dmNoTrack = await sendAndCapture('/api/send');
  add(assertions, 'STREAM-dm-track-off',
    dmTrackPressed1 === 'false' && !!dmNoTrack && dmNoTrack.body.track === false,
    `私聊免回 pressed=${dmTrackPressed1} payload track=${dmNoTrack && dmNoTrack.body.track}`);

  // ⑤e 私聊 + 静默 → wake:false
  await click(composerToggle('静默'));
  await sleep(150);
  await setText('.composer-to', 'zcode-main');
  await setText('.group-composer__input', '私聊静默测试');
  const dmSilent = await sendAndCapture('/api/send');
  add(assertions, 'STREAM-dm-silent-wake',
    !!dmSilent && dmSilent.body.wake === false,
    `私聊静默 payload wake=${dmSilent && dmSilent.body.wake}`);
  await click(composerToggle('静默'));
  await sleep(150);

  // ── 批34 4c（V-4-3）：私聊多目标部分失败 toast ──────────────────────
  // 仍在私聊态；mock 对 zcode-task 回 500，前 1 个目标成功。
  if (server && server.failTargets) server.failTargets.add('zcode-task');
  await setText('.composer-to', 'zcode-main,zcode-task,zcode-coord');
  await setText('.group-composer__input', 'V-4-3 部分失败测试');
  await click(`document.querySelector('.group-composer__send')`);
  await sleep(1400);
  const lastToast = await evalJs(`(() => {
    const r = document.getElementById('toast-root');
    return r && r.lastElementChild ? r.lastElementChild.textContent : '';
  })()`);
  const keepInput = await evalJs(`document.querySelector('.group-composer__input').value`);
  add(assertions, 'V-4-3-partial-failure',
    /已发\s*1\/3/.test(String(lastToast)) && String(lastToast).includes('失败：zcode-task')
    && keepInput === 'V-4-3 部分失败测试',
    `toast=${JSON.stringify(lastToast)} input保留=${JSON.stringify(keepInput)}`
    + `（期望「已发 1/3，失败：zcode-task（…）」且不清空输入）`);
  // 批35 3e（V-3-4）：收件人框收敛为「失败目标 + 未尝试目标」，剔除已成功的
  // zcode-main，防直接再点发送时对已成功席位重复发信。
  const trimmedTo = await evalJs(`document.querySelector('.composer-to').value`);
  add(assertions, 'V-3-4-partial-input-trim',
    trimmedTo === 'zcode-task, zcode-coord',
    `部分失败后收件人框=${JSON.stringify(trimmedTo)}（期望 b,c；已成功 a 必须剔除）`);
  if (server && server.failTargets) server.failTargets.clear();
  await setText('.group-composer__input', '');

  // ── 批34 4g（V-4-7）：私聊藏 @ 按钮 / 禁用提及浮层 ──────────────────
  const dmAt = await evalJs(`(() => {
    const b = document.querySelector('.group-composer__at');
    if (!b) return null;
    const r = b.getBoundingClientRect();
    return { hidden: b.hidden, disabled: b.disabled, width: r.width, height: r.height };
  })()`);
  add(assertions, 'V-4-7-dm-hidden',
    !!dmAt && dmAt.hidden === true && dmAt.disabled === true && dmAt.width === 0,
    `私聊 @ 按钮=${JSON.stringify(dmAt)}（hidden/disabled 且占位宽 0）`);
  await setText('.group-composer__input', '@');
  await sleep(400);
  const dmMenuHidden = await evalJs(`(() => {
    const m = document.querySelector('.group-composer__menu');
    return m ? m.hidden : null;
  })()`);
  add(assertions, 'V-4-7-dm-no-mention',
    dmMenuHidden === true,
    `私聊键入 @ 后提及浮层 hidden=${dmMenuHidden}（必须不弹）`);
  await setText('.group-composer__input', '');
  await click(`Array.from(document.querySelectorAll('.composer-chan__btn')).find((b) => b.textContent.trim() === '群聊')`);
  await sleep(300);
  const groupAt = await evalJs(`(() => {
    const b = document.querySelector('.group-composer__at');
    if (!b) return null;
    const r = b.getBoundingClientRect();
    return { hidden: b.hidden, disabled: b.disabled, width: r.width };
  })()`);
  await click(`document.querySelector('.group-composer__at')`);
  const groupMenuOpen = await waitFor(async () => evalJs(`(() => {
    const m = document.querySelector('.group-composer__menu');
    return m && !m.hidden && m.querySelectorAll('.group-mention-item').length >= 2;
  })()`), 3000, '4g 群聊 @ 恢复');
  add(assertions, 'V-4-7-group-restored',
    !!groupAt && groupAt.hidden === false && groupAt.disabled === false
    && groupAt.width > 0 && groupMenuOpen === true,
    `切回群聊 @ 按钮=${JSON.stringify(groupAt)} 浮层展开=${groupMenuOpen}（必须恢复）`);
  await key('Escape', 'Escape', 27);
  await sleep(150);

  // ── 批35 3f（V-3-5）：引用后手改收件人 ⇒ 立即脱离 reply_to ──────────
  // 点一条私聊行的「引用」→ composer 自动切私聊并预填对方 id；随后手改
  // toInput（派发 input）⇒ 引用条必须收起、提交载荷不得再带 reply_to
  // （否则后端 reply_to 优先分支会把信按原信 from_ns 路由回去）。
  await click(`(() => {
    const rows = Array.from(document.querySelectorAll('.group-msg[data-channel="dm"]'));
    for (const r of rows) {
      const b = Array.from(r.querySelectorAll('.group-msg__action'))
        .find((x) => x.textContent.trim() === '引用');
      if (b) return b;
    }
    return null;
  })()`);
  const replyState = await waitFor(async () => evalJs(`(() => {
    const bar = document.querySelector('.group-composer__reply');
    const ch = document.querySelector('.composer-chan__btn[aria-pressed="true"]');
    const to = document.querySelector('.composer-to');
    if (!bar || bar.hidden || !ch || ch.textContent.trim() !== '私聊'
        || !to || !to.value) return null;
    return { to: to.value };
  })()`), 4000, '3f 引用进入私聊');
  await setText('.composer-to', 'zcode-coord');
  const detached = await evalJs(`(() => {
    const bar = document.querySelector('.group-composer__reply');
    return { hidden: !!(bar && bar.hidden) };
  })()`);
  await setText('.group-composer__input', 'V-3-5 改址脱离回复');
  const sent3f = await sendAndCapture('/api/send');
  add(assertions, 'V-3-5-detach-on-recipient-edit',
    !!replyState && detached.hidden === true
    && !!sent3f && sent3f.body.to === 'zcode-coord'
    && !('reply_to' in sent3f.body),
    `引用预填=${JSON.stringify(replyState && replyState.to)} 改址后引用条hidden=${detached.hidden}`
    + ` 提交=${JSON.stringify(sent3f && sent3f.body)}（reply_to 必须缺席）`);

  // ── 批36 T3（V-2-4(2d)）：引用态 + 多目标部分失败 ⇒ replyBar 不被误清 ──
  // 先点私聊行「引用」进入引用态；再**直接设** toInput.value（不派发 input，
  // 避免触发 3f 的 clearReply）并触发 mock 部分失败；replyTo/replyBar 必须保留。
  await click(`(() => {
    const rows = Array.from(document.querySelectorAll('.group-msg[data-channel="dm"]'));
    for (const r of rows) {
      const b = Array.from(r.querySelectorAll('.group-msg__action'))
        .find((x) => x.textContent.trim() === '引用');
      if (b) return b;
    }
    return null;
  })()`);
  const replyBeforePartial = await waitFor(async () => evalJs(`(() => {
    const bar = document.querySelector('.group-composer__reply');
    const txt = document.querySelector('.group-composer__reply-text');
    const ch = document.querySelector('.composer-chan__btn[aria-pressed="true"]');
    if (!bar || bar.hidden || !txt || !ch || ch.textContent.trim() !== '私聊') return null;
    return { text: txt.textContent, to: document.querySelector('.composer-to').value };
  })()`), 4000, 'V-2-4 引用态就绪');
  if (server && server.failTargets) server.failTargets.add('zcode-task');
  await evalJs(`document.querySelector('.composer-to').value = 'zcode-main,zcode-task,zcode-coord'; true`);
  await setText('.group-composer__input', 'V-2-4 引用态部分失败');
  await click(`document.querySelector('.group-composer__send')`);
  await sleep(1400);
  const replyAfterPartial = await evalJs(`(() => {
    const bar = document.querySelector('.group-composer__reply');
    const txt = document.querySelector('.group-composer__reply-text');
    return { hidden: !!(bar && bar.hidden), text: txt ? txt.textContent : '' };
  })()`);
  const replyToast = await evalJs(`(() => {
    const r = document.getElementById('toast-root');
    return r && r.lastElementChild ? r.lastElementChild.textContent : '';
  })()`);
  add(assertions, 'V-2-4-replybar-partial',
    !!replyBeforePartial && replyAfterPartial.hidden === false
    && String(replyAfterPartial.text).includes('#')
    && /已发\s*1\/3/.test(String(replyToast)),
    `引用态=${JSON.stringify(replyBeforePartial)} 部分失败后 hidden=${replyAfterPartial.hidden}`
    + ` text=${JSON.stringify(replyAfterPartial.text)} toast=${JSON.stringify(replyToast)}`);
  if (server && server.failTargets) server.failTargets.clear();
  await setText('.group-composer__input', '');
  // 收件人 input 事件清理引用态（3f 语义），避免污染后续
  await setText('.composer-to', 'zcode-coord');

  // 行为变异红锚：旧 startsWith + 去 /i/trim 两条负控。
  await runReceiptMutationSelfCheck(assertions, opts);
}

async function runReceiptMutationSelfCheck(assertions, opts = {}) {
  // 自包含变异负控（不改入口/harness）：复制 webui 树 → patch space_stream.js
  // 的 isReceipt → 同一行为断言必须按预期翻红。
  const needle = "|| /^ack:[0-9a-f]{8,}$/i.test(String(m.body || '').trim());";
  // 负控 A（批35 3d 保留）：退回旧 `startsWith('ack:')` ⇒ 普通「ack: 收到」被误吞。
  await _runReceiptMutationRun(assertions, 'V-3-3-mutation-red',
    (src) => src.replace(needle, "|| String(m.body || '').startsWith('ack:');"),
    [{ mid: 'c'.repeat(30) + '99', body: 'ack: 收到，马上处理',
      expectVisible: false, label: '旧 startsWith 误吞普通正文' }], opts);
  // 负控 B（批36 T3）：去掉 `/i` 与 `.trim()` ⇒ 大写/尾空白真回执漏入正文流；
  // 两条样本分别隔离 `/i` 与 `.trim()`，另带小写真回执对照证明变异是定向的。
  await _runReceiptMutationRun(assertions, 'V-2-4-receipt-mutation-red',
    (src) => src.replace(needle,
      "|| /^ack:[0-9a-f]{8,}$/.test(String(m.body || ''));"),
    [
      { mid: 'd'.repeat(30) + '99', body: 'ACK:' + 'd'.repeat(32),
        expectVisible: true, label: '去 /i 后大写漏入' },
      { mid: 'e'.repeat(30) + '99', body: 'ack:' + 'e'.repeat(32) + '  ',
        expectVisible: true, label: '去 .trim() 后尾空白漏入' },
      { mid: 'f'.repeat(30) + '99', body: 'ack:' + 'f'.repeat(32),
        expectVisible: false, label: '小写真回执仍过滤' },
    ], opts);
}

async function _runReceiptMutationRun(assertions, id, patchFn, probes, opts = {}) {
  const fs = require('node:fs');
  const path = require('node:path');
  const harness = require('./b28_cdp_harness.cjs');
  let handle = null;
  let started = null;
  let tmp = null;
  try {
    const dirArg = process.argv.slice(2).find((a) => !a.startsWith('-')) || null;
    const tree = opts.tree || harness.resolveTree(dirArg || undefined);
    if (!tree) {
      add(assertions, id, false, '变异负控：无法定位被测树');
      return;
    }
    const webui = harness.layoutOf(tree).webui;
    tmp = fs.mkdtempSync(path.join(harness.edgeTempRoot(), 'b36-t3-mut-receipt-'));
    const dst = path.join(tmp, 'webui');
    fs.cpSync(webui, dst, { recursive: true });
    const jsPath = path.join(dst, 'js', 'pages', 'space_stream.js');
    const src = fs.readFileSync(jsPath, 'utf8');
    const patched = patchFn(src);
    if (!patched || patched === src) {
      add(assertions, id, false,
        '变异负控前置失败：space_stream.js 未命中 ack:<8+hex> 判据');
      return;
    }
    fs.writeFileSync(jsPath, patched, 'utf8');
    const browser = harness.findBrowser();
    if (!browser) {
      add(assertions, id, false, '变异负控：浏览器不可用');
      return;
    }
    const runLeg = async (cdp) => {
      const mctx = harness.makeCtx(cdp);
      await harness.waitFor(async () => mctx.evalJs(
        `document.querySelectorAll('.group-msg').length >= 10`), 10000, '变异树首屏');
      await harness.sleep(700);
      for (const p of probes) {
        started.broadcast('message', {
          ns: 'demo',
          msg: { msg_id: p.mid, ns: 'demo', via: 'inbox',
            body: p.body, from: 'zcode-main', to: 'human-user',
            ts: new Date().toISOString() },
        });
      }
      await harness.sleep(1200);
      const bad = [];
      for (const p of probes) {
        const visible = await mctx.evalJs(
          `!!document.querySelector('.group-msg[data-msg-id="${p.mid}"]')`);
        if (visible !== p.expectVisible) {
          bad.push(`${p.label}: visible=${visible} 期望 ${p.expectVisible}`);
        }
      }
      add(assertions, id, bad.length === 0,
        `变异负控（${probes.map((p) => p.label).join(' / ')}）`
        + (bad.length ? `失败：${bad.join('；')}` : '按预期翻红'));
    };
    started = await harness.startServer(dst);
    const url = `http://127.0.0.1:${started.port}/index.html#/space/demo`;
    if (opts.pool) {
      await opts.pool.runLeg(url, { width: 1440, height: 900, mobile: false }, runLeg);
    } else {
      handle = await harness.launchBrowser(browser, url);
      await runLeg(handle.cdp);
    }
  } catch (err) {
    add(assertions, id, false, `变异负控异常：${err && err.message || err}`);
  } finally {
    if (handle) await harness.stopBrowser(handle);
    if (started) { try { started.close(); } catch { /* ignore */ } }
    if (tmp) harness.removeDir(tmp);
  }
}

module.exports = { runStream };
