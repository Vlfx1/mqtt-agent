#!/usr/bin/env node
/**
 * b48_webui_seat_ui_probe.cjs —— WebUI 席位运维/交互/三页基线 CDP 探针（批68 V-5-1/V-5-2 适配）。
 * 覆盖管理页三卡对齐 / Space 新建·编辑弹窗（无 id·worktree·capabilities）/ 5 中文 dt 与广播是·否 / 行内 seat.name 无悬停徽标。
 * 末行：__B48_SEAT_UI_RESULT__={json}；exit 0 全绿 / 1 断言红 / 3 环境不可用。
 */
'use strict';

const fs = require('node:fs');
const path = require('node:path');
const H = require('./b28_cdp_harness.cjs');
const { makeFixture } = require('./b48_probe_fixture.cjs');
const { openBrowserPool } = require('./b28_cdp_session.cjs');

const PROBE = 'b48_webui_seat_ui_probe';
const OLD_LABELS = ['复制地址', '复制 card', '刷新详情', '删 card', '删除归档'];

function add(list, id, ok, detail) {
  list.push({ id, ok: Boolean(ok), detail: String(detail) });
}

function evalJs(cdp, expression) {
  return cdp.send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true })
    .then((r) => {
      if (r.exceptionDetails) {
        const d = r.exceptionDetails.exception && r.exceptionDetails.exception.description;
        throw new Error(`页面 JS 异常：${d || r.exceptionDetails.text || ''}`);
      }
      return r.result ? r.result.value : undefined;
    });
}

async function click(cdp, selector) {
  await evalJs(cdp, `(() => { const e=document.querySelector(${JSON.stringify(selector)}); if (!e) throw new Error('missing ${selector}'); e.click(); return true; })()`);
  await H.sleep(160);
}

async function fresh(cdp, url) {
  await cdp.send('Page.navigate', { url: 'about:blank' });
  await H.sleep(60);
  await cdp.send('Page.navigate', { url });
}

async function setViewport(cdp, width, height, mobile) {
  await cdp.send('Emulation.setDeviceMetricsOverride', {
    width, height, deviceScaleFactor: 1, mobile,
  });
  await H.sleep(200);
}

async function readBodyText(cdp, sel) {
  return evalJs(cdp, `(document.querySelector(${JSON.stringify(sel)})?.textContent||'')`);
}

async function run(pool, serveRoot, out) {
  const fx = makeFixture();
  const started = await H.startServer(serveRoot, { handle: fx.handle });
  const assertions = out.assertions;
  try {
    const base = `http://127.0.0.1:${started.port}/index.html`;
    await pool.runLeg(`${base}#/manage`, { width: 1280, height: 800, mobile: false }, async (cdp) => {

    // ══════════ V-1-1 管理页 3 卡 + 三页对齐 ══════════
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('.manage-list .manage-row'))"), 10000, 'manage rows');
    const order = await evalJs(cdp, `(() => {
      const cards=[...document.querySelectorAll('.page-inner > .card')];
      return {
        cards: cards.map((c)=>({id:c.id||'', title:(c.querySelector('.section__title')||{}).textContent||''})),
        seatAdmin: Boolean(document.querySelector('#seat-admin')),
        bodyText: document.body.textContent || '',
      };
    })()`);
    add(assertions, 'B48-V1-1-card-order',
      order.cards.length === 3 && order.cards[0].title.includes('空间列表')
        && order.cards[1].id === 'mcp-enroll' && order.cards[2].title.includes('安全')
        && !order.seatAdmin,
      `cards=${JSON.stringify(order.cards)} seatAdmin=${order.seatAdmin}`);
    add(assertions, 'B48-V1-1-no-mcp-register-copy',
      !order.bodyText.includes('MCP 登记') && !order.bodyText.includes('MCP 撤销')
        && !order.bodyText.includes('撤销登记'),
      '管理页残留旧术语');
    add(assertions, 'B48-V1-1-create-in-card',
      await evalJs(cdp, "Boolean(document.querySelector('.page-inner > .card [data-action=\"create\"]')) && !document.querySelector('.page-head [data-action=\"create\"]')"),
      'create button in first card');

    const pageMetrics = async (hash, waitSel) => {
      await fresh(cdp, `${base}#${hash}`);
      await H.waitFor(async () => evalJs(cdp, `Boolean(document.querySelector(${JSON.stringify(waitSel)}))`), 10000, `${hash} ${waitSel}`);
      await H.sleep(240);
      return evalJs(cdp, `(() => {
        const page=document.querySelector('#page');
        const cards=[...document.querySelectorAll('.page-inner > .card')];
        const r=cards[0] ? cards[0].getBoundingClientRect() : null;
        return {
          top: r ? r.top : null, left: r ? r.left : null, width: r ? r.width : null,
          count: cards.length,
          gap: cards.length > 1 ? cards[1].getBoundingClientRect().top - cards[0].getBoundingClientRect().bottom : null,
          banner: Boolean(document.querySelector('.auth-banner')),
          createInCard: Boolean(document.querySelector('.page-inner > .card [data-action="create"]')),
          headHasCreate: Boolean(document.querySelector('.page-head [data-action="create"]')),
          gutter: page ? getComputedStyle(page).scrollbarGutter : '',
          scrollH: page ? page.scrollHeight : 0, clientH: page ? page.clientHeight : 0,
        };
      })()`);
    };
    const mg = await pageMetrics('/manage', '.manage-list .manage-row');
    const up = await pageMetrics('/update', '.update-grid');
    const stg = await pageMetrics('/settings', '.theme-options');
    add(assertions, 'B48-V1-1-manage-overflow',
      mg.scrollH > mg.clientH && mg.gutter.includes('stable')
        && up.gutter.includes('stable') && stg.gutter.includes('stable'),
      `mg=${mg.scrollH}/${mg.clientH} gutter=${JSON.stringify([mg.gutter, up.gutter, stg.gutter])}`);
    const tops = [mg.top, up.top, stg.top].filter((x) => typeof x === 'number');
    const lefts = [mg.left, up.left, stg.left].filter((x) => typeof x === 'number');
    const widths = [mg.width, up.width, stg.width].filter((x) => typeof x === 'number');
    const diff = (arr) => (arr.length === 3 ? Math.max(...arr) - Math.min(...arr) : 999);
    add(assertions, 'B48-V1-4-first-card-aligned',
      tops.length === 3 && lefts.length === 3 && widths.length === 3
        && diff(tops) <= 2 && diff(lefts) <= 2 && diff(widths) <= 2
        && !mg.banner && !up.banner && !stg.banner,
      `tops=${JSON.stringify(tops)} lefts=${JSON.stringify(lefts)} widths=${JSON.stringify(widths)}`);
    add(assertions, 'B48-V1-4-update-card-gap',
      typeof up.gap === 'number' && up.gap > 0 && typeof stg.gap === 'number' && stg.gap > 0,
      `updateGap=${up.gap} settingsGap=${stg.gap}`);
    add(assertions, 'B48-V1-4-create-in-card',
      mg.createInCard && !mg.headHasCreate, `mg=${JSON.stringify(mg)}`);

    // 390 移动视口零横向溢出（管理/运维/设置/Space）
    await setViewport(cdp, 390, 844, true);
    const overflow = {};
    for (const [name, hash, sel] of [['manage', '/manage', '.manage-list .manage-row'],
      ['update', '/update', '.update-grid'], ['settings', '/settings', '.theme-options'],
      ['space', '/space/demo', '.group-panel']]) {
      await fresh(cdp, `${base}#${hash}`);
      await H.waitFor(async () => evalJs(cdp, `Boolean(document.querySelector(${JSON.stringify(sel)}))`), 10000, `${name} mobile`);
      await H.sleep(220);
      overflow[name] = await evalJs(cdp, "document.documentElement.scrollWidth - window.innerWidth");
    }
    add(assertions, 'B48-V1-4-mobile-no-overflow',
      overflow.manage <= 1 && overflow.update <= 1 && overflow.settings <= 1 && overflow.space <= 1,
      `overflow=${JSON.stringify(overflow)}`);

    // ══════════ V-1-2 / V-1-3 Space 席位详情与筛选联动 ══════════
    await setViewport(cdp, 1280, 800, false);
    await fresh(cdp, `${base}#/space/demo`);
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('.group-panel')) && Boolean(document.querySelector('.seat[data-seat-id=\"online-seat\"] .seat__row'))"), 12000, 'space seats');
    await evalJs(cdp, "(() => { const t=document.querySelector('.seats-toggle'); if (t) t.click(); return true; })()");
    await H.sleep(260);
    const spaceLayout = await evalJs(cdp, `(() => {
      const page=document.querySelector('#page');
      const sp=document.querySelector('.space');
      const seats=document.querySelector('.seats');
      return { gutter: page ? getComputedStyle(page).scrollbarGutter : '',
        pageW: page ? page.clientWidth : 0,
        spaceW: sp ? sp.getBoundingClientRect().width : 0,
        seatsW: seats ? seats.getBoundingClientRect().width : 0 };
    })()`);
    add(assertions, 'B48-V1-1-space-no-gutter',
      !spaceLayout.gutter.includes('stable') && spaceLayout.seatsW > 180
        && Math.abs(spaceLayout.spaceW - spaceLayout.pageW) <= 2,
      `space=${JSON.stringify(spaceLayout)}`);

    // Space 头部＋新建（固定当前 ns，只留「允许跨空间广播」）
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('.seats__head [data-action=\"create-seat\"]'))"), 5000, 'seat add button');
    await click(cdp, '.seats__head [data-action="create-seat"]');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('[data-seat-modal=\"create\"]'))"), 5000, 'create modal');
    const createModal = await evalJs(cdp, `(() => {
      const m=document.querySelector('[data-seat-modal="create"]'); const ns=m.querySelector('[data-field="ns"]'); const has=(f)=>Boolean(m.querySelector('[data-field="'+f+'"]'));
      return { text:m.textContent, ns:ns ? ns.value : '', nsDisabled:Boolean(ns && ns.disabled), hasBcast:has('mcp-broadcast') || has('broadcast'), hasId:has('id'), hasWt:has('worktree'), hasCaps:has('capabilities') };
    })()`);
    add(assertions, 'B48-V1-2-create-modal',
      createModal.ns === 'demo' && createModal.nsDisabled && createModal.hasBcast && !createModal.hasId && !createModal.hasWt && !createModal.hasCaps
        && createModal.text.includes('允许跨空间广播') && !createModal.text.includes('MCP 登记') && !createModal.text.includes('撤销'),
      `modal=${JSON.stringify(createModal)}`);
    await evalJs(cdp, `(() => {
      const q=(s)=>document.querySelector(s); const b=(f)=>document.querySelector('[data-seat-modal="create"] [data-field="'+f+'"]');
      q('[data-seat-modal="create"] [data-field="name"]').value='新席'; b('description').value='新建说明';
      (b('mcp-broadcast')||b('broadcast')).checked=true; return true;
    })()`);
    await click(cdp, '[data-action="seat-create-submit"]');
    await H.waitFor(async () => evalJs(cdp, "Boolean([...document.querySelectorAll('.seat')].find((e)=>((e.querySelector('.seat__name')||{}).textContent||'').includes('新席')))"), 6000, 'new seat row');
    const createCall = fx.st.calls.find((c) => c.method === 'POST' && c.path === '/api/seats');
    add(assertions, 'B48-V1-1-create-request',
      Boolean(createCall) && createCall.headers['x-webui'] === '1' && createCall.body.ns === 'demo' && createCall.body.name === '新席'
        && createCall.body.description === '新建说明' && (createCall.body.broadcast === true || createCall.body.mcp_broadcast === true)
        && !('id' in createCall.body) && !('worktree' in createCall.body) && !('capabilities' in createCall.body),
      `call=${JSON.stringify(createCall && { body: createCall.body, x: createCall.headers['x-webui'] })}`);

    const openDetail = async (id) => {
      await click(cdp, `.seat[data-seat-id="${id}"] .seat__row`);
      await H.waitFor(async () => evalJs(cdp, `Boolean(document.querySelector('.seat[data-seat-id="${id}"] .seat__detail'))`), 5000, `${id} detail`);
      return evalJs(cdp, `(() => {
        const el=document.querySelector('.seat[data-seat-id="${id}"]');
        const d=el.querySelector('.seat__detail');
        const row=el.querySelector('.seat__id');
        const btns=[...d.querySelectorAll('.seat__detail-actions button')];
        const chip=document.querySelector('.stream-seatchip');
        const dt=[...d.querySelectorAll('dt')].find((x)=>x.textContent.trim()==='跨空间广播');
        return {
          texts: btns.map((b)=>b.textContent),
          disabled: btns.filter((b)=>b.disabled).map((b)=>b.textContent),
          actions: btns.map((b)=>b.getAttribute('data-action')||''),
          chipHidden: Boolean(chip && chip.hidden),
          chipText: chip ? chip.textContent : '',
          detailText: d.textContent || '',
          rowText: row ? row.textContent : '',
          metaText: (el.querySelector('.seat__meta')||{}).textContent || '',
          dts: [...d.querySelectorAll('dt')].map((x)=>x.textContent.trim()),
          bcast: dt && dt.nextElementSibling ? dt.nextElementSibling.textContent.trim() : '',
          badgeMinor: document.querySelectorAll('.seat__badge--minor').length,
          hasSend: Boolean(el.querySelector('.seat__send')),
          hasOld: ${JSON.stringify(OLD_LABELS)}.some((x)=>d.textContent.includes(x)),
          bodyOld: ${JSON.stringify(OLD_LABELS)}.some((x)=>(document.body.textContent||'').includes(x)),
        };
      })()`);
    };

    const onInfo = await openDetail('online-seat');
    add(assertions, 'B48-V1-2-online-buttons',
      onInfo.texts.length === 5 && onInfo.texts.every((x) => x.length <= 2) && onInfo.actions.includes('edit-seat') && onInfo.actions.includes('archive-seat') && onInfo.actions.includes('delete-card')
        && onInfo.disabled.includes('归档') && onInfo.disabled.includes('删除') && !onInfo.disabled.includes('编辑') && onInfo.hasSend
        && onInfo.rowText.includes('在线席') && onInfo.bcast === '是' && onInfo.badgeMinor === 0 && onInfo.dts.length === 5 && ['名称','说明','类型','状态','跨空间广播'].every((x)=>onInfo.dts.includes(x))
        && !onInfo.detailText.includes('可跨 ns 收发') && !/wt-|inst-/.test(onInfo.metaText) && !onInfo.hasOld && !onInfo.bodyOld,
      `info=${JSON.stringify(onInfo)}`);
    add(assertions, 'B48-V1-3-expand-sets-filter',
      !onInfo.chipHidden && onInfo.chipText.includes('在线席')
        && !onInfo.chipText.includes('online-seat'),
      `chip=${JSON.stringify({ h: onInfo.chipHidden, t: onInfo.chipText })}`);

    // 在线席编辑：白名单 + warning（不出现 machine/version）
    await click(cdp, '.seat[data-seat-id="online-seat"] .seat__detail [data-action="edit-seat"]');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('[data-seat-modal=\"edit\"]'))"), 5000, 'edit modal');
    const editModal = await evalJs(cdp, `(() => {
      const m=document.querySelector('[data-seat-modal="edit"]'); const has=(f)=>Boolean(m.querySelector('[data-field="'+f+'"]'));
      const cb=m.querySelector('[data-field="mcp-broadcast"]')||m.querySelector('[data-field="broadcast"]');
      return { text:m.textContent, bcast:Boolean(cb), checked:Boolean(cb?.checked), hasWt:has('worktree'), hasCaps:has('capabilities') }; })()`);
    add(assertions, 'B48-V1-2-edit-modal',
      editModal.bcast && editModal.checked && editModal.text.includes('允许跨空间广播') && !editModal.hasWt && !editModal.hasCaps
        && !editModal.text.includes('MCP 登记') && !editModal.text.includes('撤销'),
      `modal=${JSON.stringify(editModal)}`);
    await evalJs(cdp, "(() => { document.querySelector('[data-seat-modal=\"edit\"] [data-field=\"name\"]').value='主裁改'; return true; })()");
    await click(cdp, '[data-action="seat-edit-submit"]');
    await H.waitFor(async () => fx.st.calls.some((c) => c.path === '/api/seats/online-seat/edit'), 5000, 'edit call');
    await H.sleep(260);
    const editCall = fx.st.calls.find((c) => c.path === '/api/seats/online-seat/edit');
    const toastTxt = await readBodyText(cdp, '#toast-root');
    add(assertions, 'B48-V1-1-edit-whitelist-warning',
      Boolean(editCall) && editCall.headers['x-webui'] === '1' && editCall.body.name === '主裁改' && editCall.body.mcp_broadcast === true
        && !('machine' in editCall.body) && !('version' in editCall.body) && !('worktree' in editCall.body) && !('capabilities' in editCall.body) && toastTxt.includes('online_seat_heartbeat_overwrite'),
      `call=${JSON.stringify(editCall && editCall.body)} toast=${toastTxt.slice(-120)}`);

    // 收起清筛选
    await click(cdp, '.seat[data-seat-id="online-seat"] .seat__row');
    await H.waitFor(async () => evalJs(cdp, `!document.querySelector('.seat[data-seat-id="online-seat"] .seat__detail')`), 5000, 'collapse online');
    const collapsed = await evalJs(cdp, "(() => { const c=document.querySelector('.stream-seatchip'); return {hidden:Boolean(c&&c.hidden), text:c?c.textContent:''}; })()");
    add(assertions, 'B48-V1-3-collapse-clears-filter',
      collapsed.hidden && !collapsed.text.includes('online-seat'), `chip=${JSON.stringify(collapsed)}`);

    // 保留活跃席：仅复制/刷新
    await click(cdp, '.seat[data-seat-id="webui-gateway"] .seat__row');
    await H.waitFor(async () => evalJs(cdp, `Boolean(document.querySelector('.seat[data-seat-id="webui-gateway"] .seat__detail'))`), 5000, 'reserved active detail');
    const resAct = await evalJs(cdp, `(() => {
      const d=document.querySelector('.seat[data-seat-id="webui-gateway"] .seat__detail');
      return {texts:[...d.querySelectorAll('.seat__detail-actions button')].map((b)=>b.textContent),
        actions:[...d.querySelectorAll('.seat__detail-actions button')].map((b)=>b.getAttribute('data-action')||'')};
    })()`);
    add(assertions, 'B48-V1-2-reserved-active-readonly',
      resAct.texts.length === 2 && resAct.texts.join(',') === '复制,刷新'
        && !resAct.actions.includes('edit-seat') && !resAct.actions.includes('archive-seat')
        && !resAct.actions.includes('delete-card'),
      `resAct=${JSON.stringify(resAct)}`);
    await click(cdp, '.seat[data-seat-id="webui-gateway"] .seat__row');

    // 离线席：mcp 行 broadcast=false 压过 card broadcast=true（双源统一）+ 编辑开广播
    const offInfo = await openDetail('offline-seat');
    add(assertions, 'B48-V1-2-offline-buttons',
      offInfo.texts.length === 5 && offInfo.disabled.length === 0 && offInfo.actions.includes('edit-seat') && offInfo.actions.includes('archive-seat') && offInfo.actions.includes('delete-card')
        && offInfo.rowText.includes('离线席') && offInfo.bcast === '否' && offInfo.badgeMinor === 0 && !offInfo.detailText.includes('可跨 ns 收发') && offInfo.dts.length === 5 && !offInfo.hasOld,
      `off=${JSON.stringify(offInfo)}`);
    add(assertions, 'B48-V1-3-switch-filter',
      !offInfo.chipHidden && offInfo.chipText.includes('离线席')
        && !offInfo.chipText.includes('offline-seat'),
      `chip=${JSON.stringify({ h: offInfo.chipHidden, t: offInfo.chipText })}`);
    await click(cdp, '.seat[data-seat-id="offline-seat"] .seat__detail [data-action="edit-seat"]');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('[data-seat-modal=\"edit\"]'))"), 5000, 'offline edit modal');
    const offModal = await evalJs(cdp, `(() => ({ checked:Boolean(document.querySelector('[data-seat-modal="edit"] [data-field="mcp-broadcast"]')?.checked) }))()`);
    await evalJs(cdp, `(() => {
      const m=document.querySelector('[data-seat-modal="edit"]');
      m.querySelector('[data-field="name"]').value='离线改名';
      m.querySelector('[data-field="mcp-broadcast"]').checked=true;
      return true;
    })()`);
    await click(cdp, '[data-action="seat-edit-submit"]');
    await H.waitFor(async () => fx.st.calls.some((c) => c.path === '/api/seats/offline-seat/edit'), 5000, 'offline edit call');
    await H.sleep(280);
    const offEdit = fx.st.calls.find((c) => c.path === '/api/seats/offline-seat/edit');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('.seat[data-seat-id=\"offline-seat\"] .seat__detail'))"), 5000, 'offline detail after edit');
    const offAfter = await evalJs(cdp, `(() => {
      const row=document.querySelector('.seat[data-seat-id="offline-seat"] .seat__id');
      const d=document.querySelector('.seat[data-seat-id="offline-seat"] .seat__detail');
      const dt=[...d.querySelectorAll('dt')].find((x)=>x.textContent.trim()==='跨空间广播');
      return { row:row ? row.textContent : '', detail:d ? d.textContent : '', bcast:dt && dt.nextElementSibling ? dt.nextElementSibling.textContent.trim() : '' };
    })()`);
    add(assertions, 'B48-V1-2-edit-broadcast-toggle',
      Boolean(offEdit) && offEdit.body.mcp_broadcast === true && offEdit.body.name === '离线改名' && offModal.checked === false && offAfter.row.includes('离线改名') && offAfter.bcast === '是'
        && !offAfter.detail.includes('可跨 ns 收发') && !/wt-|inst-/.test(offAfter.row),
      `modal=${JSON.stringify(offModal)} call=${JSON.stringify(offEdit && offEdit.body)} after=${JSON.stringify(offAfter)}`);

    // legacy card-only（无 mcp 行 + card.space_attrs.broadcast=true）：关闭广播必须落行 false
    const legacyInfo = await openDetail('legacy-seat');
    await click(cdp, '.seat[data-seat-id="legacy-seat"] .seat__detail [data-action="edit-seat"]');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('[data-seat-modal=\"edit\"]'))"), 5000, 'legacy edit modal');
    const legacyModal = await evalJs(cdp, `(() => ({ checked:Boolean(document.querySelector('[data-seat-modal="edit"] [data-field="mcp-broadcast"]')?.checked) }))()`);
    await evalJs(cdp, "document.querySelector('[data-seat-modal=\"edit\"] [data-field=\"mcp-broadcast\"]').checked = false; true");
    await click(cdp, '[data-action="seat-edit-submit"]');
    await H.waitFor(async () => fx.st.calls.some((c) => c.path === '/api/seats/legacy-seat/edit'), 5000, 'legacy edit call');
    await H.sleep(280);
    const legacyEdit = fx.st.calls.find((c) => c.path === '/api/seats/legacy-seat/edit');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('.seat[data-seat-id=\"legacy-seat\"] .seat__detail'))"), 5000, 'legacy detail after off');
    const legacyAfter = await evalJs(cdp, `(() => {
      const row=document.querySelector('.seat[data-seat-id="legacy-seat"] .seat__id');
      const d=document.querySelector('.seat[data-seat-id="legacy-seat"] .seat__detail');
      const dt=[...d.querySelectorAll('dt')].find((x)=>x.textContent.trim()==='跨空间广播');
      return { row:row ? row.textContent : '', detail:d ? d.textContent : '', bcast:dt && dt.nextElementSibling ? dt.nextElementSibling.textContent.trim() : '' };
    })()`);
    await click(cdp, '.seat[data-seat-id="legacy-seat"] .seat__detail [data-action="edit-seat"]');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('[data-seat-modal=\"edit\"]'))"), 5000, 'legacy reopen modal');
    const legacyReopen = await evalJs(cdp, `(() => ({ checked:Boolean(document.querySelector('[data-seat-modal="edit"] [data-field="mcp-broadcast"]')?.checked) }))()`);
    await click(cdp, '#modal-root .modal__close');
    await H.sleep(120);
    add(assertions, 'B48-V1-2-legacy-card-off',
      legacyInfo.rowText.includes('旧广播席') && legacyInfo.bcast === '是' && legacyModal.checked === true
        && Boolean(legacyEdit) && legacyEdit.body.mcp_broadcast === false && legacyAfter.row.includes('旧广播席') && legacyAfter.bcast === '否'
        && !legacyAfter.detail.includes('可跨 ns 收发') && legacyReopen.checked === false,
      `info=${JSON.stringify({ row: legacyInfo.rowText, checked: legacyModal.checked })}`
        + ` after=${JSON.stringify(legacyAfter)} reopen=${JSON.stringify(legacyReopen)}`);

    // XSS 字面量（Space 详情渲染）
    const xssInfo = await openDetail('xss-seat');
    const xssState = await evalJs(cdp, `(() => {
      const d=document.querySelector('.seat[data-seat-id="xss-seat"] .seat__detail');
      return { imgs:document.querySelectorAll('.seat__detail img').length,
        win:Boolean(window.__xss), text:d ? d.textContent : '' };
    })()`);
    add(assertions, 'B48-V1-1-xss-literal',
      xssState.imgs === 0 && xssState.win === false
        && xssState.text.includes('<b>literal</b>') && xssState.text.includes('<img src=x'),
      `xss=${JSON.stringify({ imgs:xssState.imgs, win:xssState.win })}`);
    await click(cdp, '.seat[data-seat-id="xss-seat"] .seat__row');

    await click(cdp, '.seats__close');
    await H.sleep(240);
    await evalJs(cdp, "(() => { const t=document.querySelector('.seats-toggle'); if (t) t.click(); return true; })()");
    await H.sleep(240);
    const closedState = await evalJs(cdp, `(() => {
      const c=document.querySelector('.stream-seatchip');
      return {hidden:Boolean(c&&c.hidden), text:c?c.textContent:'',
        detail:Boolean(document.querySelector('.seat__detail'))};
    })()`);
    add(assertions, 'B48-V1-3-close-panel-clears',
      closedState.hidden && !closedState.text.includes('offline-seat') && !closedState.detail,
      `state=${JSON.stringify(closedState)}`);

    // 归档保留席：仅复制/刷新
    await click(cdp, '.seats__archived-toggle');
    await H.waitFor(async () => evalJs(cdp, "document.querySelectorAll('.seat--archived').length === 2"), 5000, 'archived rows');
    await click(cdp, '.seat--archived[data-seat-id="human-user"] .seat__row');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('.seat--archived[data-seat-id=\"human-user\"] .seat__detail'))"), 5000, 'reserved archived detail');
    const resArch = await evalJs(cdp, `(() => {
      const d=document.querySelector('.seat--archived[data-seat-id="human-user"] .seat__detail');
      return {texts:[...d.querySelectorAll('.seat__detail-actions button')].map((b)=>b.textContent),
        actions:[...d.querySelectorAll('.seat__detail-actions button')].map((b)=>b.getAttribute('data-action')||'')};
    })()`);
    add(assertions, 'B48-V1-2-archived-reserved-no-actions',
      resArch.texts.length === 2 && resArch.texts.join(',') === '复制,刷新'
        && !resArch.actions.includes('restore-seat') && !resArch.actions.includes('delete-archived-seat'),
      `resArch=${JSON.stringify(resArch)}`);
    await click(cdp, '.seat--archived[data-seat-id="old-seat"] .seat__row');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('.seat--archived[data-seat-id=\"old-seat\"] .seat__detail'))"), 5000, 'normal archived detail');
    const normArch = await evalJs(cdp, `(() => {
      const d=document.querySelector('.seat--archived[data-seat-id="old-seat"] .seat__detail');
      return {texts:[...d.querySelectorAll('.seat__detail-actions button')].map((b)=>b.textContent),
        actions:[...d.querySelectorAll('.seat__detail-actions button')].map((b)=>b.getAttribute('data-action')||'')};
    })()`);
    add(assertions, 'B48-V1-2-archived-buttons',
      normArch.actions.includes('restore-seat') && normArch.actions.includes('delete-archived-seat')
        && normArch.texts.includes('复位') && normArch.texts.includes('删除')
        && !normArch.actions.includes('edit-seat'),
      `normArch=${JSON.stringify(normArch)}`);
    add(assertions, 'B48-V1-2-edit-archived-disabled',
      !normArch.actions.includes('edit-seat'), 'archived edit absent');

    // P3-1：桌面展开席位栏时 Esc 收起并清筛选；P3-2：视口切换自动关栏清筛选
    await click(cdp, '.seat[data-seat-id="online-seat"] .seat__row');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('.seat[data-seat-id=\"online-seat\"] .seat__detail'))"), 5000, 'desktop esc detail');
    await cdp.send('Input.dispatchKeyEvent', { type: 'keyDown', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 });
    await cdp.send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 });
    await H.sleep(240);
    const dEsc = await evalJs(cdp, "(() => { const c=document.querySelector('.stream-seatchip'); return {collapsed:document.querySelector('.space__body').classList.contains('is-seats-collapsed'), hidden:Boolean(c&&c.hidden), detail:Boolean(document.querySelector('.seat__detail'))}; })()");
    add(assertions, 'B48-V1-3-desktop-esc-closes',
      dEsc.collapsed && dEsc.hidden && !dEsc.detail, `desktopEsc=${JSON.stringify(dEsc)}`);
    await click(cdp, '.seats-toggle');
    await H.sleep(220);
    await openDetail('offline-seat');
    await setViewport(cdp, 390, 844, true);
    await H.sleep(320);
    const vpState = await evalJs(cdp, "(() => { const c=document.querySelector('.stream-seatchip'); const s=document.querySelector('.seats'); return {open:Boolean(s&&s.classList.contains('is-open')), hidden:Boolean(c&&c.hidden), detail:Boolean(document.querySelector('.seat__detail'))}; })()");
    add(assertions, 'B48-V1-3-viewport-reset',
      !vpState.open && vpState.hidden && !vpState.detail, `vp=${JSON.stringify(vpState)}`);

    // Esc / 遮罩关闭（移动抽屉）
    await fresh(cdp, `${base}#/space/demo`);
    await fresh(cdp, `${base}#/space/demo`);
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('.group-panel')) && Boolean(document.querySelector('.seat[data-seat-id=\"online-seat\"] .seat__row'))"), 12000, 'space mobile');
    await click(cdp, '.seats-toggle');
    await openDetail('online-seat');
    await cdp.send('Input.dispatchKeyEvent', { type: 'keyDown', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 });
    await cdp.send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 });
    await H.sleep(240);
    const escState = await evalJs(cdp, "(() => { const c=document.querySelector('.stream-seatchip'); return {open:document.querySelector('.seats').classList.contains('is-open'), hidden:Boolean(c&&c.hidden), detail:Boolean(document.querySelector('.seat__detail'))}; })()");
    add(assertions, 'B48-V1-3-esc-clears', !escState.open && escState.hidden && !escState.detail, `esc=${JSON.stringify(escState)}`);
    await click(cdp, '.seats-toggle');
    await openDetail('online-seat');
    await click(cdp, '.seats-backdrop');
    await H.sleep(220);
    const bdState = await evalJs(cdp, "(() => { const c=document.querySelector('.stream-seatchip'); return {open:document.querySelector('.seats').classList.contains('is-open'), hidden:Boolean(c&&c.hidden), detail:Boolean(document.querySelector('.seat__detail'))}; })()");
    add(assertions, 'B48-V1-3-backdrop-clears', !bdState.open && bdState.hidden && !bdState.detail, `bd=${JSON.stringify(bdState)}`);

    // ══════════ 批50 V-2-1 + 批51 V-3-1：35% 前置置底 / 同值不强拉 / 带筛选直接关栏 ══════════
    await setViewport(cdp, 1280, 800, false);
    await fresh(cdp, `${base}#/space/demo`);
    await H.waitFor(async () => evalJs(cdp, "document.querySelectorAll('.group-msg').length >= 20 && Boolean(document.querySelector('.seat[data-seat-id=\"online-seat\"] .seat__row'))"), 12000, 'space scroll');
    await H.sleep(280);
    const scState = () => evalJs(cdp, `(() => {
      const sc=document.querySelector('.group-panel__scroll'); const c=document.querySelector('.stream-seatchip');
      return { d: sc ? sc.scrollHeight - sc.scrollTop - sc.clientHeight : 999,
        top: sc ? sc.scrollTop : -1, sh: sc ? sc.scrollHeight : 0, ch: sc ? sc.clientHeight : 0,
        chip: Boolean(c && !c.hidden), n: document.querySelectorAll('.group-msg').length };
    })()`);
    const scroll35 = async () => {
      await evalJs(cdp, "(() => { const sc=document.querySelector('.group-panel__scroll'); sc.scrollTop=Math.round((sc.scrollHeight-sc.clientHeight)*0.35); return sc.scrollTop; })()");
      await H.sleep(120);
      return scState();
    };
    const s0 = await scState();
    add(assertions, 'B48-V2-1-initial-bottom', s0.n >= 20 && s0.sh > s0.ch + 50 && Math.abs(s0.d) <= 2, `initial=${JSON.stringify(s0)}`);
    await click(cdp, '.seats-toggle');
    await H.sleep(220);
    const pG = await scroll35();
    await click(cdp, '.stream-filter[data-filter="group"]');
    const sg = await scState();
    add(assertions, 'B48-V2-1-filter-group-bottom', pG.d > 40 && sg.n === 24 && Math.abs(sg.d) <= 2, `pre=${pG.d} group=${JSON.stringify(sg)}`);
    const pD = await scroll35();
    await click(cdp, '.stream-filter[data-filter="dm"]');
    const sd = await scState();
    add(assertions, 'B48-V2-1-filter-dm-bottom', pD.d > 40 && sd.n === 24 && Math.abs(sd.d) <= 2, `pre=${pD.d} dm=${JSON.stringify(sd)}`);
    const pA = await scroll35();
    await click(cdp, '.stream-filter[data-filter="all"]');
    const sa = await scState();
    add(assertions, 'B48-V2-1-filter-all-bottom', pA.d > 40 && sa.n >= 40 && Math.abs(sa.d) <= 2, `pre=${pA.d} all=${JSON.stringify(sa)}`);
    const pS = await scroll35();
    await click(cdp, '.seat[data-seat-id="online-seat"] .seat__row');
    const ssf = await scState();
    add(assertions, 'B48-V2-1-seat-filter-bottom', pS.d > 40 && ssf.chip && ssf.n > 0 && ssf.n < 48 && Math.abs(ssf.d) <= 2, `pre=${pS.d} seat=${JSON.stringify(ssf)}`);
    const pO = await scroll35();
    await click(cdp, '.seat[data-seat-id="online-seat"] .seat__row');
    const sso = await scState();
    add(assertions, 'B48-V2-1-seat-toggle-off-bottom', pO.d > 40 && !sso.chip && sso.n >= 40 && Math.abs(sso.d) <= 2, `pre=${pO.d} off=${JSON.stringify(sso)}`);
    await click(cdp, '.seat[data-seat-id="online-seat"] .seat__row');
    const pC = await scroll35();
    await click(cdp, '.stream-seatchip__clear');
    const ssc = await scState();
    add(assertions, 'B48-V2-1-chip-clear-bottom', pC.d > 40 && !ssc.chip && ssc.n >= 40 && Math.abs(ssc.d) <= 2, `pre=${pC.d} chip=${JSON.stringify(ssc)}`);
    await click(cdp, '.seat[data-seat-id="online-seat"] .seat__row');
    await click(cdp, '.seat[data-seat-id="online-seat"] .seat__row');
    const pX = await scroll35();
    await click(cdp, '.seats__close');
    const scl = await scState();
    add(assertions, 'B48-V2-1-close-panel-bottom', pX.d > 40 && pX.chip && !scl.chip && scl.n >= 40 && Math.abs(scl.d) <= 2, `pre=${pX.d} close=${JSON.stringify(scl)}`);
    await evalJs(cdp, "(() => { const sc=document.querySelector('.group-panel__scroll'); sc.scrollTop=Math.round((sc.scrollHeight-sc.clientHeight)*0.35); return sc.scrollTop; })()");
    await H.sleep(120);
    const y0 = await scState();
    await click(cdp, '.stream-filter[data-filter="all"]');
    const y1 = await scState();
    add(assertions, 'B48-V2-1-same-filter-noyank', y0.d > 80 && Math.abs(y1.top - y0.top) <= 2, `before=${JSON.stringify(y0)} after=${JSON.stringify(y1)}`);
    await click(cdp, '.seats-toggle');
    await H.sleep(200);
    await evalJs(cdp, "(() => { const sc=document.querySelector('.group-panel__scroll'); sc.scrollTop=Math.round((sc.scrollHeight-sc.clientHeight)*0.35); return sc.scrollTop; })()");
    await H.sleep(120);
    const n0 = await scState();
    await click(cdp, '.seats-toggle');
    const n1 = await scState();
    add(assertions, 'B48-V2-1-close-nofilter-noyank', n0.d > 80 && !n0.chip && Math.abs(n1.top - n0.top) <= 2, `before=${JSON.stringify(n0)} after=${JSON.stringify(n1)}`);

    // ══════════ 批51 V-3-4（D-4=A）：归档/删除/SSE 删除清芯片 + 归档查看不误伤 ══════════
    const selState = () => evalJs(cdp, "(() => { const c=document.querySelector('.stream-seatchip'); return { chip:Boolean(c&&!c.hidden), detail:Boolean(document.querySelector('.seat__detail')) }; })()");
    const seatGets = () => fx.st.calls.filter((c) => c.method === 'GET' && c.path === '/api/ns/demo/seats').length;
    await click(cdp, '.seats-toggle');
    await H.sleep(220);
    await openDetail('offline-seat');
    await click(cdp, '.seat[data-seat-id="offline-seat"] .seat__detail [data-action="archive-seat"]');
    await H.waitFor(async () => fx.st.calls.some((c) => c.path === '/api/seats/offline-seat/archive')
      && !(await selState()).chip && !(await selState()).detail, 6000, 'archive clears chip');
    const arc = await selState();
    add(assertions, 'B48-V3-4-archive-clears-chip', !arc.chip && !arc.detail
      && !fx.st.spaceSeats.some((s) => s.id === 'offline-seat'), `arc=${JSON.stringify(arc)}`);
    await openDetail('legacy-seat');
    await click(cdp, '.seat[data-seat-id="legacy-seat"] .seat__detail [data-action="delete-card"]');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('[data-action=\"confirm-delete-card\"]'))"), 5000, 'delete confirm');
    fx.st.delaySeatsMs = 900;
    await click(cdp, '[data-action="confirm-delete-card"]');
    await H.waitFor(async () => fx.st.calls.some((c) => c.method === 'DELETE' && c.path === '/api/cards/legacy-seat')
      && fx.st.seatsInFlight > 0, 6000, 'delete clears chip before delayed seats reply');
    const del = await selState();
    add(assertions, 'B48-V3-4-delete-clears-chip', !del.chip && !del.detail
      && fx.st.seatsInFlight > 0 && !fx.st.spaceSeats.some((s) => s.id === 'legacy-seat'), `del=${JSON.stringify(del)} inflight=${fx.st.seatsInFlight}`);
    await H.waitFor(async () => fx.st.seatsInFlight === 0, 6000, 'delayed seats reply done');
    await openDetail('xss-seat');
    fx.st.spaceSeats = fx.st.spaceSeats.filter((s) => s.id !== 'xss-seat');
    fx.st.broadcast('seat', { ns: 'demo', kind: 'ai', id: 'xss-seat' });
    await H.waitFor(async () => !(await selState()).chip && !(await selState()).detail, 6000, 'sse delete clears chip');
    const sseDel = await selState();
    add(assertions, 'B48-V3-4-sse-delete-clears-chip', !sseDel.chip && !sseDel.detail
      && !fx.st.spaceSeats.some((s) => s.id === 'xss-seat'), `sse=${JSON.stringify(sseDel)}`);
    await click(cdp, '.seats__archived-toggle');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('.seat--archived[data-seat-id=\"old-seat\"] .seat__row'))"), 5000, 'archived rows v34');
    await click(cdp, '.seat--archived[data-seat-id="old-seat"] .seat__row');
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('.seat--archived[data-seat-id=\"old-seat\"] .seat__detail'))"), 5000, 'archived detail v34');
    const g0 = seatGets();
    fx.st.broadcast('seat', { ns: 'demo', kind: 'ai', id: 'old-seat' });
    await H.waitFor(async () => seatGets() > g0
      && Boolean(await evalJs(cdp, "document.querySelector('.seat--archived[data-seat-id=\"old-seat\"] .seat__detail')")), 6000, 'archived refresh keeps detail');
    const archKeep = await evalJs(cdp, "(() => ({ detail:Boolean(document.querySelector('.seat--archived[data-seat-id=\"old-seat\"] .seat__detail')), row:Boolean(document.querySelector('.seat--archived[data-seat-id=\"old-seat\"]')) }))()");
    add(assertions, 'B48-V3-4-archived-view-keep', archKeep.detail && archKeep.row && !(await selState()).chip, `keep=${JSON.stringify(archKeep)}`);
    });
  } finally {
    try { started.close(); } catch { /* ignore */ }
  }
}

function parseArgs(argv) {
  const out = { mode: 'post', manifest: null, dir: null, error: null };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--post') { out.mode = 'post'; continue; }
    if (a === '--batch') {
      out.mode = 'batch';
      out.manifest = argv[i + 1] || null;
      i += 1;
      if (!out.manifest) out.error = '--batch 缺少 manifest 路径';
      continue;
    }
    if (a.startsWith('-')) { out.error = `未知参数：${a}`; continue; }
    if (out.dir) { out.error = `多余参数：${a}`; continue; }
    out.dir = a;
  }
  return out;
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const dir = args.dir || path.join(__dirname, '..', '..');
  const result = { probe: PROBE, ok: false, exit: 1, assertions: [], screenshots: [] };
  const finish = (code, error) => {
    result.exit = code;
    result.ok = code === 0 && result.assertions.every((a) => a.ok);
    if (error) result.error = String(error);
    if (args.error) result.error = args.error;
    process.stdout.write(`__B48_SEAT_UI_RESULT__=${JSON.stringify(result)}
`);
    process.exit(code);
  };
  if (args.error) return finish(3, args.error);
  const tree = H.resolveTree(dir);
  if (!tree) return finish(3, `被测树无效：${dir}`);
  const browser = H.findBrowser();
  if (!browser) return finish(3, '浏览器不可用：未找到 Edge/Chrome');
  if (typeof WebSocket !== 'function') return finish(3, `Node ${process.version} 无 WebSocket`);
  let manifest = null;
  if (args.mode === 'batch') {
    try { manifest = JSON.parse(fs.readFileSync(args.manifest, 'utf8')); } catch (err) {
      return finish(1, `manifest 读取失败：${err.message || err}`);
    }
    if (!Array.isArray(manifest.legs) || !manifest.legs.length) return finish(1, 'manifest legs 为空');
  }
  let pool = null;
  let code = 0;
  let error = null;
  try {
    pool = await openBrowserPool(browser);
    if (args.mode === 'batch') {
      const legs = manifest.legs;
      result.legs = {};
      for (const leg of legs) {
        const lt = H.resolveTree(leg.tree);
        if (!lt) throw new H.EnvError(`被测树无效：${leg.tree}`);
        const out = { assertions: [], screenshots: [] };
        await run(pool, H.layoutOf(lt).webui, out);
        const failed = out.assertions.filter((a) => !a.ok);
        const redIds = failed.map((a) => a.id);
        const expected = Array.isArray(leg.expectedRed) ? leg.expectedRed : [];
        const legRes = {
          assertions: out.assertions, screenshots: out.screenshots,
          ok: failed.length === 0, exit: failed.length ? 1 : 0,
        };
        if (expected.length) {
          legRes.expectedRed = expected;
          legRes.redIds = redIds;
          legRes.mutationRed = expected.every((x) => redIds.includes(x));
          legRes.ok = false;
          legRes.exit = 1;
        }
        result.legs[leg.name] = legRes;
        if (leg.name === 'post') {
          result.assertions = out.assertions;
          result.screenshots = out.screenshots;
        }
      }
      const post = result.legs.post;
      const muts = Object.entries(result.legs).filter(([name]) => name !== 'post');
      const postOk = Boolean(post && post.ok);
      const mutOk = muts.every(([, v]) => v.mutationRed === true);
      code = postOk && mutOk ? 0 : 1;
      if (code !== 0) {
        const bad = [];
        if (!postOk) bad.push('post');
        for (const [name, v] of muts) if (!v.mutationRed) bad.push(`${name}:${(v.redIds || []).join('|')}`);
        error = `batch 失败：${bad.join(',')}`;
      }
    } else {
      await run(pool, H.layoutOf(tree).webui, result);
      const failed = result.assertions.filter((a) => !a.ok);
      if (failed.length) {
        process.stderr.write(`[b48-seat-ui] failed=${failed.map((a) => a.id).join(',')}
`);
        code = 1;
      }
    }
  } catch (err) {
    code = err && err.env ? 3 : 1;
    error = `${err && err.env ? '环境不可用' : '探针执行错误'}：${err && err.message ? err.message : err}`;
  } finally {
    if (pool) await pool.close();
  }
  finish(code, error);
}

main().catch((err) => {
  process.stdout.write(`__B48_SEAT_UI_RESULT__=${JSON.stringify({
    probe: PROBE, ok: false, exit: 1, assertions: [],
    error: String(err && err.message ? err.message : err),
  })}
`);
  process.exit(1);
});
