// pages/overview.js —— 概览：总线健康 + 统计卡 + 最近事件（NewAPI 统计卡范式）

import { api } from '../api.js';
import { CACHE_KEYS, swrCache } from '../cache.js';
import { el, clear, emptyState, errorMessage, fmtDateTime, fmtTime, formatCount, debounce } from '../ui.js';
import { KIND_CLASS, summarizeEvent, detailText } from '../events.js';

function statCard(label, value, meta, tone = '') {
  return el('div', { class: `card stat${tone ? ` stat--${tone}` : ''}` },
    el('div', { class: 'stat__label' },
      el('span', { class: `stat__dot${tone ? ` stat__dot--${tone}` : ''}` }),
      el('span', { text: label })),
    el('div', { class: 'stat__value', text: value }),
    meta ? el('div', { class: 'stat__meta', text: meta }) : null,
  );
}

// v0.3.8 A-1：与任务日志页统一——摘要走共享 summarizeEvent，
// 原始 JSON 保留在 title 里（与任务日志页同口径，排查面不丢）。
// 修复前此处是 JSON.stringify 直出且挂 mono class（等宽 JSON，不可读）。
function eventRow(ev) {
  const kind = String(ev.kind || '');
  const detail = detailText(ev.detail);
  const summary = summarizeEvent(kind, ev.detail);
  return el('tr', {},
    el('td', { class: 'col-time', text: fmtDateTime(ev.at) }),
    el('td', { class: 'col-kind' }, el('span', { class: `badge ${KIND_CLASS[kind] || 'badge--ghost'}`, text: kind || '—' })),
    el('td', { class: 'col-ns', text: ev.ns || '—' }),
    el('td', { attrs: { title: detail }, text: summary || '—' }),
  );
}

export function mount(container, ctx) {
  let destroyed = false;
  let events = [];
  let data = null;
  let fetchedAt = null;
  let loadSeq = 0;
  const scheduleReload = debounce(() => { load(true); }, 800);

  const root = el('div', { class: 'page-inner' });
  container.appendChild(root);

  const renderLoading = () => {
    clear(root);
    root.appendChild(el('div', { class: 'hint', text: '加载中…' }));
  };

  const renderError = (err) => {
    clear(root);
    root.appendChild(el('div', { class: 'form-error', text: `读取概览失败：${errorMessage(err)}` }));
    root.appendChild(el('div', { class: 'row' },
      el('button', { class: 'btn btn--primary', type: 'button', text: '重试', onClick: () => load() }),
    ));
  };

  const renderData = () => {
    if (destroyed) return;
    clear(root);
    root.appendChild(el('div', { class: 'page-head' },
      el('span', { class: 'hint', text: `总线健康与最近事件${fetchedAt ? ` · 更新于 ${fmtTime(fetchedAt)}` : ''}` }),
    ));

    const health = data?.health || {};
    const mqttOk = health.mqtt === 'connected' || data?.ok === true;
    const seats = data?.seats || {};
    const nsCount = Number.isFinite(Number(data?.namespaces))
      ? Number(data.namespaces)
      : (Array.isArray(ctx.state.namespaces) ? ctx.state.namespaces.length : null);

    const grid = el('div', { class: 'stat-grid' });
    grid.appendChild(statCard('总线连接', mqttOk ? '已连接' : '断开',
      health.last_update ? `最后更新 ${fmtDateTime(health.last_update)}` : '',
      mqttOk ? 'ok' : 'danger'));
    /* caption: 本机身份库 ∪ retained card（R2 仅保留注释，UI 不渲染） */
    grid.appendChild(statCard('Space', nsCount === null ? '—' : formatCount(nsCount), ''));
    /* caption: 通用口径=全部席位同权（批14 D-10；R2 副题不渲染） */
    grid.appendChild(statCard('席位在线', `${formatCount(seats.online ?? '—')} / ${formatCount(seats.total ?? '—')}`, ''));
    /* caption: 跨 HumanUser 池 sum（R2 仅注释，UI 不渲染） */
    grid.appendChild(statCard('待回执', formatCount(data?.pending ?? '—'), ''));
    /* caption: 归档库统计（R2 仅注释，UI 不渲染） */
    grid.appendChild(statCard('24h 消息', formatCount(data?.messages_24h ?? '—'), ''));
    /* caption: human-user 收件箱（R2 仅注释；标签「（人类）」同步删除） */
    grid.appendChild(statCard('未读', formatCount(data?.unread ?? '—'), ''));
    root.appendChild(grid);

    const section = el('section', { class: 'section' },
      el('h3', { class: 'section__title', text: '最近事件' }),
    );
    const wrap = el('div', { class: 'table-wrap' });
    const table = el('table', { class: 'table' },
      el('thead', {}, el('tr', {},
        el('th', { text: '时间' }),
        el('th', { text: '类型' }),
        el('th', { text: 'Space' }),
        el('th', { text: '摘要' }),
      )),
    );
    const tbody = el('tbody');
    if (!events.length) {
      tbody.appendChild(el('tr', {}, el('td', { attrs: { colspan: '4' } },
        emptyState({ title: '暂无事件', hint: '总线上的收发/回执/上下线事件会出现在这里' }))));
    } else {
      for (const ev of events.slice(0, 10)) tbody.appendChild(eventRow(ev));
    }
    table.appendChild(tbody);
    wrap.appendChild(table);
    section.appendChild(wrap);
    root.appendChild(section);
  };

  const load = async (silent = false) => {
    let quiet = silent;
    const key = CACHE_KEYS.overview;
    if (!quiet) {
      const cached = swrCache.peek(key);
      if (cached) {
        data = cached.overview || {};
        events = Array.isArray(cached.events) ? cached.events : [];
        fetchedAt = cached.fetchedAt ? new Date(cached.fetchedAt) : null;
        if (Array.isArray(cached.namespaces)) ctx.state.namespaces = cached.namespaces;
        renderData();
        quiet = true;
        if (swrCache.consumePrefetch(key)) return;
      } else {
        renderLoading();
      }
    }
    const seq = ++loadSeq;
    try {
      const res = await swrCache.runDedup(key, async () => {
        const [overview, namespaces] = await Promise.all([
          api.getOverview(),
          api.getNamespaces().catch(() => null),
        ]);
        const nextData = overview || {};
        // R3：sample 是后端在线率数据源，前端概览不展示
        const nextEvents = (Array.isArray(nextData.events) ? nextData.events : [])
          .filter((ev) => String(ev?.kind || '') !== 'sample');
        const nsList = namespaces && Array.isArray(namespaces.namespaces) ? namespaces.namespaces : null;
        return { overview: nextData, events: nextEvents, namespaces: nsList, fetchedAt: new Date().toISOString() };
      }, { shouldCommit: () => !destroyed && seq === loadSeq });
      if (destroyed || seq !== loadSeq || !res.committed) return;
      const snap = res.value;
      data = snap.overview || {};
      fetchedAt = snap.fetchedAt ? new Date(snap.fetchedAt) : null;
      events = Array.isArray(snap.events) ? snap.events : [];
      if (Array.isArray(snap.namespaces)) ctx.state.namespaces = snap.namespaces;
      ctx.markDataFresh();
      renderData();
    } catch (err) {
      if (!destroyed && seq === loadSeq && !quiet) renderError(err);
    }
  };

  load();

  return {
    destroy() {
      destroyed = true;
    },
    refresh() {
      load(true);
    },
    onSseSeat() {
      if (!destroyed) scheduleReload();
    },
    onSseRead() {
      if (!destroyed) scheduleReload();
    },
    onSseLog(ev) {
      if (destroyed || !ev) return;
      // R3：sample 不进概览最近事件
      if (String(ev.kind || '') === 'sample') return;
      events.unshift(ev);
      if (events.length > 10) events.length = 10;
      if (data) renderData();
    },
  };
}
