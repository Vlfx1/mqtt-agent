// pages/space.js —— Space 页装配（v1.0.1：统一 IM 单流工作台，人裁拍板形态②）
//
// 结构（严格对照人裁 2026-12-10 拍板）：
//   · **唯一主区** = `space_stream.js` 混排单流（群聊 + 私聊同流，底部最新）；
//   · **唯一底栏** = `space_composer.js`（群聊⇄私聊紧凑切换 + wake×track）；
//   · 右侧既有「席位」栏保留：点席位 ⇒ 过滤消息流（零新增侧栏、零席位胶囊墙）；
//   · 批43 R-1：三态筛选 + 席位过滤芯片 + 「席位」开关统一进 `.group-panel__head` 单行；
//   · **已删除**：旧邮件卡片时间线渲染、右上角旧撰写按钮、输入框上方 `.dm-sessions` 胶囊墙。
//
// 兼容保留（矩阵守卫硬要求）：`space_render.js` / `space_threads.js` / `compose.js`
//   文件仍在位（GUARD_WEBUI_ASSETS 5 文件）。批 35 `D-3=B` 已把 space_render.js
//   旧邮件时间线物理删除，本页只消费其右侧席位栏；`ctx.openCompose` 通道保留
//   供 compose.js 的二次确认门锚点使用。

import { api } from '../api.js';
import { swrCache, CACHE_KEYS } from '../cache.js';
import { el } from '../ui.js';
import { normalizeSeat } from './space_threads.js';
import { createRenderers } from './space_render.js';
import { openCreateSeatModal, openEditSeatModal } from './space_seat_modal.js';
import { mountStream } from './space_stream.js';
import { createComposer } from './space_composer.js';

export function mount(container, ctx, ns) {
  const route = (ctx && ctx.state && ctx.state.route) || {};
  const room = route.room || 'default';
  const roomScoped = Boolean(route.room || route.instance);
  const instanceId = route.instance || null;
  const getLocalInstanceId = () => (ctx && ctx.state && ctx.state.localInstanceId) || 'local';
  const spaceDisplayName = () => {
    const list = Array.isArray(ctx?.state?.namespaces) ? ctx.state.namespaces : [];
    const hit = list.find((n) => String(n?.space_id || n?.ns || '') === String(ns));
    return String(hit?.name || ns || '');
  };
  const matchesSpace = (data) => {
    if (!data) return false;
    const refs = [data.ns, data.space_id].filter((x) => typeof x === 'string' && x);
    return refs.length ? refs.includes(String(ns)) : false;
  };
  const seatKey = () => CACHE_KEYS.spaceSeats(ns, undefined,
    instanceId || getLocalInstanceId());
  let destroyed = false;
  let seats = [];
  let archived = [];
  let rawSeats = [];
  let seatStats = null;
  let seatsOpen = false;
  let archivedOpen = false;
  let expandedSeat = null;
  let expandedArchived = false;
  let lastSeatsSig = null;
  let readTimer = null;
  let readPending = false;
  let readInFlight = false;
  // 席位栏渲染器所需的最小状态面（批35 D-3=B：邮件时间线已物理删除，
  // S 只保留席位栏 + destroy 相关访问器）
  const S = {
    get seats() { return seats; }, set seats(v) { seats = v; },
    get archived() { return archived; }, set archived(v) { archived = v; },
    get destroyed() { return destroyed; },
    get rawSeats() { return rawSeats; }, set rawSeats(v) { rawSeats = v; },
    get seatStats() { return seatStats; }, set seatStats(v) { seatStats = v; },
    get expandedSeat() { return expandedSeat; }, set expandedSeat(v) { expandedSeat = v; },
    get expandedArchived() { return expandedArchived; }, set expandedArchived(v) { expandedArchived = Boolean(v); },
    get seatsOpen() { return seatsOpen; }, set seatsOpen(v) { seatsOpen = v; },
    get archivedOpen() { return archivedOpen; }, set archivedOpen(v) { archivedOpen = v; },
    get lastSeatsSig() { return lastSeatsSig; }, set lastSeatsSig(v) { lastSeatsSig = v; },
  };

  // ---------- DOM ----------
  const root = el('div', { class: 'space' });
  const seatsToggle = el('button', {
    class: 'btn seats-toggle', type: 'button', text: '席位',
    attrs: { 'aria-controls': 'seats', 'aria-expanded': 'false' },
    onClick: () => toggleSeats(),
  });

  // 主区：统一单流宿主（首屏即挂载，不隐藏、不依赖切换）
  const streamHost = el('div', { class: 'group-panel-host stream-host' });

  const seatsList = el('div', { class: 'seats__list', id: 'seats-list' });
  const seatsHead = el('div', { class: 'seats__head' },
    el('span', { text: '席位' }),
    el('span', { class: 'muted', id: 'seat-count', text: '' }),
    el('button', {
      class: 'btn btn--ghost btn--sm seats__add', type: 'button', text: '＋',
      attrs: { 'aria-label': '新建席位', title: '在当前空间新建席位', 'data-action': 'create-seat' },
      onClick: () => openCreate(),
    }),
    el('button', {
      class: 'btn btn--ghost btn--sm seats__close', type: 'button', text: '✕',
      attrs: { 'aria-label': '关闭席位栏' },
      onClick: () => toggleSeats(false),
    }),
  );
  const seatsEl = el('aside', { class: 'seats', id: 'seats' }, seatsHead, seatsList);
  const seatsBackdrop = el('div', { class: 'backdrop seats-backdrop', hidden: true });
  seatsBackdrop.addEventListener('click', () => toggleSeats(false));

  // 唯一发信栏（底部常驻，跨整个主区）
  const composer = createComposer({
    ns,
    room,
    getSeats: () => rawSeats,       // @ 提及浮层候选（人裁：@ 交互保留）
    onSent: () => { scheduleMarkRead(0); },
  });

  const main = el('div', { class: 'space__main' }, streamHost, composer.root);
  const body = el('div', { class: 'space__body' }, main, seatsEl);
  root.appendChild(body);
  root.appendChild(seatsBackdrop);
  container.appendChild(root);

  // 席位栏渲染器（批35 D-3=B：旧邮件时间线已删，只注入席位栏四节点）
  const rendererCb = { loadAll, openSeatEdit };
  const R = createRenderers(S, {
    seatsList, seatsEl, seatsToggle, seatsBackdrop, bodyEl: body,
  }, ctx, rendererCb, { ns });
  const { renderSeats, toggleSeats, deriveRawSeats, readSeatStats } = R;

  // ---------- 统一单流 ----------
  // 批43 R-1：三态筛选 + 席位过滤芯片 + 席位开关统一收进 44px .group-panel__head。
  const stream = mountStream(streamHost, {
    ns,
    room,
    roomScoped,
    instanceId,
    getLocalInstanceId,
    getSeats: () => rawSeats,
    onReply: (row) => composer.setReply(row),
    headAction: seatsToggle,
    autoLoad: false,                  // 批39 V-2-3：首屏唯一 owner = 下方 loadAll()
  });

  // 批48 T1：展开/收起席位 card 与关闭席位栏时由渲染器回调清/切筛选
  // （晚绑定避免 createRenderers 早于 mountStream）。
  rendererCb.onSeatFilterChange = (id) => {
    if (!destroyed) stream.setSeatFilter(id);
  };
  rendererCb.getSeatFilter = () => stream.getSeatFilter();
  rendererCb.reconcileSeatSelection = () => reconcileSeatSelection();

  // ---------- 已读 ----------
  async function doMarkRead() {
    if (destroyed || readInFlight) return;
    readInFlight = true;
    try {
      const res = await api.markRead(ns);
      if (destroyed) return;
      if (Number(res?.marked) > 0) {
        ctx.markDataFresh();
        ctx.refreshNamespaces().catch(() => {});
      }
    } catch {
      // 端点未就绪/CSRF/网络错误：静默，不阻断读信
    } finally {
      readInFlight = false;
      if (readPending && !destroyed && document.visibilityState === 'visible') {
        scheduleMarkRead();
      }
    }
  }

  function scheduleMarkRead(delay = 300) {
    if (destroyed) return;
    readPending = true;
    if (document.visibilityState && document.visibilityState !== 'visible') return;
    if (readTimer) clearTimeout(readTimer);
    readTimer = window.setTimeout(() => {
      readTimer = null;
      if (!readPending) return;
      readPending = false;
      doMarkRead();
    }, delay);
  }

  const onVisibilityChange = () => {
    if (destroyed) return;
    if (document.visibilityState === 'visible' && readPending) scheduleMarkRead(0);
  };
  document.addEventListener('visibilitychange', onVisibilityChange);

  // ---------- 数据 ----------
  // 批51 T1（D-4=A）：仅对 fresh 回包做两表皆无兜底；主动展开已归档席不误伤。
  function reconcileSeatSelection() {
    if (destroyed || !stream) return;
    const activeIds = new Set(seats.map((s) => String(s.id)));
    const archivedIds = new Set(archived.map((s) => String(s.id)));
    const sf = stream.getSeatFilter();
    if (sf && !activeIds.has(String(sf)) && !archivedIds.has(String(sf))) {
      stream.setSeatFilter(null);
    }
    if (expandedSeat != null) {
      const id = String(expandedSeat);
      if (expandedArchived) {
        if (!archivedIds.has(id)) {
          expandedSeat = null;
          expandedArchived = false;
        }
      } else if (!activeIds.has(id)) {
        expandedSeat = null;
      }
    }
  }

  function applySeatsData(seatData, { fresh = false } = {}) {
    if (seatData) {
      seats = (Array.isArray(seatData?.seats) ? seatData.seats : []).map(normalizeSeat);
      archived = (Array.isArray(seatData?.archived) ? seatData.archived : []).map(normalizeSeat);
      rawSeats = deriveRawSeats(seats);
      seatStats = readSeatStats(seatData);
      if (fresh) reconcileSeatSelection();
      renderSeats(true);
      if (typeof stream.syncSeatChip === 'function') stream.syncSeatChip();
    }
  }

  async function loadSeats() {
    const key = seatKey();
    if (swrCache.consumePrefetch(key)) return;
    try {
      // 批40 R-2b：仅 Space 页取已归档席位；默认请求形状对 routes/compose 零变化。
      const res = await swrCache.runDedup(key,
        () => api.getSeats(ns, { includeArchived: true }),
        { shouldCommit: () => !destroyed });
      if (destroyed || !res.committed) return;
      applySeatsData(res.value, { fresh: true });
      ctx.markDataFresh();
    } catch {
      // 席位栏读取失败不影响消息流
    }
  }

  function loadAll() {
    loadSeats();
    stream.refresh();
    scheduleMarkRead();
  }

  function openCreate() {
    if (destroyed) return;
    openCreateSeatModal({
      ns, spaceName: spaceDisplayName(),
      onDone: () => { if (!destroyed) loadAll(); },
    });
  }

  function openSeatEdit(seat) {
    if (destroyed || !seat) return;
    openEditSeatModal({
      ns, spaceName: spaceDisplayName(), seat,
      onDone: () => { if (!destroyed) loadAll(); },
    });
  }

  // 兼容：旧 ctx.openCompose 通道（compose.js 二次确认门锚点仍引用）
  const onComposeSending = () => {};
  const onComposeSent = () => { stream.refresh(); };
  const onComposeFailed = () => {};
  ctx.onComposeSending = onComposeSending;
  ctx.onComposeSent = onComposeSent;
  ctx.onComposeFailed = onComposeFailed;

  // ---------- 启动（首屏即加载，命中内存快照 0ms 秒绘） ----------
  const cachedSeats = swrCache.peek(seatKey());
  if (cachedSeats) applySeatsData(cachedSeats);
  loadAll();

  return {
    destroy() {
      destroyed = true;
      R.dispose();
      stream.destroy();
      composer.destroy();
      document.removeEventListener('visibilitychange', onVisibilityChange);
      if (readTimer) { clearTimeout(readTimer); readTimer = null; }
      if (ctx.onComposeSending === onComposeSending) ctx.onComposeSending = null;
      if (ctx.onComposeSent === onComposeSent) ctx.onComposeSent = null;
      if (ctx.onComposeFailed === onComposeFailed) ctx.onComposeFailed = null;
    },
    refresh() {
      loadAll();
    },
    onFederationStatus() {
      if (destroyed) return;
      const cached = swrCache.peek(seatKey());
      if (cached) applySeatsData(cached, { fresh: true });
      stream.refreshLocalInstance();
      loadSeats();
    },
    // 批51 T1：全局 SSE 由 app.js 单连接分发，统一流转发（不再自建 EventSource）。
    onSseGroupMessage(data) {
      if (destroyed || !data) return;
      stream.onSseGroupMessage(data);
    },
    onSseMessage(data) {
      if (destroyed || !data || !matchesSpace(data)) return;
      const msg = data.msg;
      if (!msg) return;
      const isResult = msg.via === 'result' || msg.direction === 'result';
      if (!isResult) scheduleMarkRead();
      stream.onSseMessage(data);
    },
    onSseSeat(data) {
      if (destroyed || !data || !matchesSpace(data)) return;
      if (!['ai', 'human', 'gateway'].includes(data.kind)) return;
      loadSeats();
    },
    onSseSpaceRename() {
      if (destroyed) return;
      loadAll();
    },
    onSseSeatRename(data) {
      if (destroyed) return;
      if (data && (data.space_id || data.ns) && !matchesSpace(data)) return;
      loadSeats();
      stream.refresh();
    },
    onSsePending(data) {
      if (destroyed || !data) return;
      stream.onSsePending(data);
    },
    onSseStatus(status) {
      if (destroyed) return;
      stream.onSseStatus(status);
    },
  };
}
