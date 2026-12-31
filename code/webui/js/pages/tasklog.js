// pages/tasklog.js —— 任务日志：总线审计事件流（筛选 + 页码翻页/跳页 + SSE 实时追加）
// B8 R-4（D-4 anchor+offset 混合）契约：
//   GET /api/events?anchor=&offset=&limit=&kind=&ns=&exclude=sample
//     → {events,next_before,has_more,anchor_used,total}
//   · anchor = 页边界基准 id（会话首载由后端取当前 max id，返回键 anchor_used）——
//     钉住后历史切片稳定不漂；
//   · offset = 从 anchor 往回跳过条数（页码 = offset/PAGE_SIZE+1，PAGE_SIZE 见下）；total = 同 WHERE COUNT；
//   · exclude=sample 在 SQL 侧排除（后端保留 sample；不带参的审计直查路径不动）。
// 兼容降级：后端未返回 total/anchor_used（旧实现）时退化为「上一页/下一页 + has_more」。

import { api } from '../api.js';
import { CACHE_KEYS, swrCache } from '../cache.js';
import { el, clear, emptyState, errorMessage, fmtDateTime, truncate } from '../ui.js';
import { KIND_CLASS, summarizeEvent, detailText } from '../events.js';

// 批14 R-5（T3）/ 批47 R-3：筛选面含 admin + manage kind（含席位归档三事件）。
const KINDS = ['send', 'receive', 'ack', 'pending_timeout', 'reconcile', 'online', 'offline',
  'admin', 'space_create', 'space_revive', 'space_hide', 'space_purge', 'card_delete',
  'seat_archived', 'seat_archive', 'seat_restore', 'seat_archive_delete'];
// 批18 R-5（T3）：页大小改为 20 条/页（人裁「一页显示20条」）；所有派生点只消费本常量，
// 后端 /api/events limit cap=200 不动；b8 契约格为后端 API 测试（limit 口径独立），不随改。
const PAGE_SIZE = 20;

// R3：sample 后端保留（在线率数据源），前端列表/筛选都不出现。
// B8 R-4：请求已带 exclude=sample（SQL 侧排除），这里保留为显示层防御。
function isVisibleEvent(ev) {
  return String(ev?.kind || '') !== 'sample';
}

// #10：按 kind 生成语义化摘要（原始 JSON 保留在 title 里供排查）
// v0.3.8 A-1：summarizeEvent / detailText 已抽到 js/events.js（与概览页共用）。
function eventRow(ev) {
  const kind = String(ev.kind || '');
  const detail = detailText(ev.detail);
  const summary = summarizeEvent(kind, ev.detail);
  return el('tr', { attrs: { 'data-event-id': String(ev.id ?? '') } },
    el('td', { class: 'col-time', text: fmtDateTime(ev.at) }),
    el('td', { class: 'col-kind' },
      el('span', { class: `badge ${KIND_CLASS[kind] || 'badge--ghost'}`, text: kind || '—' })),
    el('td', { class: 'col-ns', text: ev.ns || '—' }),
    el('td', { attrs: { title: detail }, text: truncate(summary, 240) }),
  );
}

export function mount(container, ctx) {
  let destroyed = false;
  let events = [];
  let fallbackMode = false;
  let loading = false;
  let filters = { kind: '', ns: '' };
  // B8 R-4：分页状态
  let page = 1;                 // 1-based
  let total = 0;                // 同 WHERE 总条数（后端 total；旧后端缺省=已加载数）
  let anchor = null;            // 会话首载 newest id（固定快照）
  let pendingNew = 0;           // page>1 时收到的 SSE 新事件数（提示条）
  let loadSeq = 0;
  let pendingReload = false;    // 加载中切筛选：旧响应作废，finally 按最新筛选补拉

  const root = el('div', { class: 'page-inner' });
  container.appendChild(root);

  const pages = () => Math.max(1, Math.ceil(Math.max(0, total) / PAGE_SIZE));

  const renderShell = () => {
    clear(root);
    root.appendChild(el('div', { class: 'page-head' },
      el('span', { class: 'hint', text: '总线审计流' }),
    ));

    const nsOptions = el('select', { attrs: { 'aria-label': '按 Space 过滤' } },
      el('option', { value: '', text: '全部 Space' }),
      ...(Array.isArray(ctx.state.namespaces) ? ctx.state.namespaces : []).map((n) =>
        el('option', { value: n.ns, text: n.ns })),
    );
    nsOptions.value = filters.ns;
    nsOptions.addEventListener('change', () => {
      filters.ns = nsOptions.value;
      load(true);
    });

    const kindSelect = el('select', { attrs: { 'aria-label': '按类型过滤' } },
      el('option', { value: '', text: '全部类型' }),
      ...KINDS.map((k) => el('option', { value: k, text: k })),
    );
    kindSelect.value = filters.kind;
    kindSelect.addEventListener('change', () => {
      filters.kind = kindSelect.value;
      load(true);
    });

    root.appendChild(el('div', { class: 'filters' },
      el('label', { text: 'Space' }), nsOptions,
      el('label', { text: '类型' }), kindSelect,
      el('button', { class: 'btn btn--sm', type: 'button', text: '刷新', onClick: () => load(true) }),
      fallbackMode ? el('span', { class: 'hint', text: '事件列表端点未就绪：仅显示最近事件 + 实时流' }) : null,
    ));

    // B8 R-4：page>1 收到 SSE 新事件 → 只出提示条，不自动翻页；点击回第 1 页。
    if (pendingNew > 0 && page > 1 && !fallbackMode) {
      root.appendChild(el('div', {
        class: 'hint',
        style: { cursor: 'pointer', margin: '4px 0 8px' },
        attrs: { 'data-role': 'new-events-banner' },
        text: `有 ${pendingNew} 条新事件，点击查看最新`,
        onClick: () => load(true),
      }));
    }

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
    if (loading && !events.length) {
      tbody.appendChild(el('tr', {}, el('td', { attrs: { colspan: '4' } },
        el('div', { class: 'empty' }, el('div', { class: 'empty__hint', text: '加载中…' })))));
    } else if (!events.length) {
      tbody.appendChild(el('tr', {}, el('td', { attrs: { colspan: '4' } },
        emptyState({ title: '暂无事件', hint: '总线活动会实时出现在这里' }))));
    } else {
      for (const ev of events) tbody.appendChild(eventRow(ev));
    }
    table.appendChild(tbody);
    wrap.appendChild(table);
    root.appendChild(wrap);

    // B8 R-4：页码控件 + 跳页输入（触底 sentinel 已移除）。
    if (!fallbackMode) {
      const pageCount = pages();
      const jump = el('input', {
        type: 'number', min: '1', max: String(pageCount), value: String(page),
        class: 'input', style: { width: '72px' },
        attrs: { 'aria-label': '跳转页码', 'data-role': 'jump-input' },
      });
      const doJump = () => {
        if (loading) { jump.value = String(page); return; }   // 加载中不改状态（防旧响应错页）
        const n = Math.trunc(Number(jump.value));
        if (!Number.isFinite(n) || n < 1) { jump.value = String(page); return; }
        const target = Math.min(n, pages());
        if (target === page) return;
        page = target;
        load(false);
      };
      jump.addEventListener('keydown', (e) => { if (e.key === 'Enter') doJump(); });
      root.appendChild(el('div', {
        class: 'row',
        style: { justifyContent: 'center', alignItems: 'center', marginTop: '12px', gap: '8px' },
        attrs: { 'data-role': 'pagination' },
      },
        el('span', { class: 'hint', attrs: { 'data-role': 'page-total' }, text: `共 ${total} 条` }),
        el('button', {
          class: 'btn btn--sm', type: 'button', text: '首页',
          disabled: loading || page <= 1,
          attrs: { 'data-role': 'first-btn' },
          onClick: () => { if (page !== 1) { page = 1; load(false); } },
        }),
        el('button', {
          class: 'btn btn--sm', type: 'button', text: '上一页',
          disabled: loading || page <= 1,
          attrs: { 'data-role': 'prev-btn' },
          onClick: () => { if (page > 1) { page -= 1; load(false); } },
        }),
        el('span', {
          class: 'hint', attrs: { 'data-role': 'page-indicator' },
          text: `第 ${page} / ${pageCount} 页`,
        }),
        el('button', {
          class: 'btn btn--sm', type: 'button', text: '下一页',
          disabled: loading || page >= pageCount,
          attrs: { 'data-role': 'next-btn' },
          onClick: () => { if (page < pageCount) { page += 1; load(false); } },
        }),
        el('button', {
          class: 'btn btn--sm', type: 'button', text: '末页',
          disabled: loading || page >= pageCount,
          attrs: { 'data-role': 'last-btn' },
          onClick: () => { if (page !== pageCount) { page = pageCount; load(false); } },
        }),
        el('label', { class: 'hint', text: '跳至' }), jump,
        el('button', {
          class: 'btn btn--sm', type: 'button', text: '跳转',
          disabled: loading,
          attrs: { 'data-role': 'jump-btn' },
          onClick: doJump,
        }),
      ));
    }
  };

  const load = async (reset = true, silent = false) => {
    if (destroyed) return;
    if (loading) {
      pendingReload = true;
      loadSeq += 1;
      return;
    }
    pendingReload = false;
    let quiet = silent;
    if (reset) {
      page = 1;
      anchor = null;
      total = 0;
      pendingNew = 0;
    }
    const reqPage = page;
    const reqFilters = { kind: filters.kind, ns: filters.ns };
    const key = CACHE_KEYS.tasklog({ kind: reqFilters.kind, ns: reqFilters.ns, page: reqPage });
    if (!quiet) {
      const cached = swrCache.peek(key);
      if (cached && Array.isArray(cached.events)) {
        events = cached.events;
        total = Number.isFinite(Number(cached.total)) ? Number(cached.total) : events.length;
        anchor = cached.anchor ?? null;
        fallbackMode = Boolean(cached.fallbackMode);
        renderShell();
        quiet = true;
        if (swrCache.consumePrefetch(key)) return;
      }
    }
    if (!quiet) {
      loading = true;
      if (reset) {
        events = [];
        fallbackMode = false;
      }
      renderShell();
    }
    const seq = ++loadSeq;
    const reqAnchor = reset ? null : anchor;
    const reqOffset = (reqPage - 1) * PAGE_SIZE;
    let renderAfter = false;
    try {
      const res = await swrCache.runDedup(key, async () => {
        const data = await api.getEvents({
          ...(reqAnchor !== null ? { anchor: reqAnchor } : {}),
          offset: reqOffset,
          limit: PAGE_SIZE,
          kind: reqFilters.kind || undefined,
          ns: reqFilters.ns || undefined,
          exclude: 'sample',
        });
        if (data === null) {
          // 端点未就绪：回退到 overview 最近事件（10 条）
          const overview = await api.getOverview().catch(() => null);
          const list = Array.isArray(overview?.events) ? overview.events : [];
          const nextEvents = list.filter(isVisibleEvent);
          return { events: nextEvents, total: nextEvents.length, anchor: null, fallbackMode: true };
        }
        const nextEvents = (Array.isArray(data.events) ? data.events : []).filter(isVisibleEvent);
        // 新契约：anchor 钉住快照（T1 返回键=anchor_used；旧前端兼容 anchor）；
        // total 为同 WHERE 计数；旧后端缺省时退化。
        const anchorUsed = data.anchor_used !== undefined ? data.anchor_used : data.anchor;
        const nextAnchor = anchorUsed !== undefined && anchorUsed !== null ? anchorUsed : reqAnchor;
        let nextTotal;
        if (Number.isFinite(Number(data.total))) {
          nextTotal = Number(data.total);
        } else {
          nextTotal = reqOffset + nextEvents.length + (data.has_more ? 1 : 0);
        }
        return { events: nextEvents, total: nextTotal, anchor: nextAnchor, fallbackMode: false };
      }, { shouldCommit: () => !destroyed && seq === loadSeq });
      if (destroyed || seq !== loadSeq || !res.committed) return;
      const snap = res.value;
      events = snap.events;
      total = snap.total;
      anchor = snap.anchor;
      fallbackMode = Boolean(snap.fallbackMode);
      if (!fallbackMode) ctx.markDataFresh();
      renderAfter = true;
    } catch (err) {
      if (destroyed || seq !== loadSeq) return;
      if (quiet) return;
      events = [];
      clear(root);
      root.appendChild(el('div', { class: 'form-error', text: `读取事件失败：${errorMessage(err)}` }));
      root.appendChild(el('div', { class: 'row' },
        el('button', { class: 'btn btn--primary', type: 'button', text: '重试', onClick: () => load(true) }),
      ));
      loading = false;
      return;
    } finally {
      if (seq === loadSeq) {
        const wasLoading = loading;
        loading = false;
        if (!destroyed && (renderAfter || wasLoading)) renderShell();
      } else if (pendingReload && !destroyed) {
        loading = false;
        pendingReload = false;
        load(true);
      }
    }
  };

  load(true);

  return {
    destroy() {
      destroyed = true;
    },
    refresh() {
      load(true);
    },
    onSseLog(ev) {
      if (destroyed || !ev) return;
      if (!isVisibleEvent(ev)) return;
      if (filters.kind && String(ev.kind) !== filters.kind) return;
      if (filters.ns && String(ev.ns) !== filters.ns) return;
      if (page > 1) {
        // page>1：只累计提示条，不自动翻页（V-4-1 ⑤）。
        pendingNew += 1;
        renderShell();
        return;
      }
      // page==1：顶部插入（实时流沿革；交付信报裁定）。
      events.unshift(ev);
      if (events.length > PAGE_SIZE) events.length = PAGE_SIZE;
      if (Number.isFinite(total)) total += 1;
      // P1（子代理复核）：anchor 必须随顶部插入前移——否则被截断挤出的最旧
      // 一条落在 anchor-PAGE_SIZE..anchor 区间之外，下一页永远取不到（V-4-1③ 丢事件）。
      const eid = Number(ev.id);
      if (Number.isFinite(eid) && (anchor === null || eid > anchor)) anchor = eid;
      renderShell();
    },
  };
}
