// pages/space_stream.js —— Space 页统一 IM 单流工作台（v1.0.1 / 人裁拍板形态②）
//
// 产品设计（严格对照人裁 2026-12-10 拍板，不再折中）：
//   · **唯一主区**：群聊 + 私聊**同一条流**混排，按时间升序（底部最新，现代 IM 体验）；
//   · **首屏即加载**：并行拉 `group/messages` + `messages`，绝不「点切换才出现」；
//   · **全局 SSE**：由 app.js 单连接分发 group_message（群）、message（私信）、pending（回执态）；
//   · **零席位胶囊墙**：输入框上方绝不列任何席位名单（人裁原话「又丑又冗余」）；
//   · **三态筛选**：全部 / 群聊 / 私信（顶栏极简胶囊）；
//   · **复用右侧席位栏**：点某席位 ⇒ 按涉及该席位（from/to/mentions）过滤，顶栏挂可清除芯片；
//   · 全部消息共用 `im_stream.js` 同一套头像行（V-2-2 对称 / 长文折叠 / rAF 节流）。
//
// 安全：全 textContent / createTextNode，零 HTML 字符串注入。

import { api } from '../api.js';
import { swrCache, CACHE_KEYS } from '../cache.js';
import { el, clear, emptyState, errorMessage, toast } from '../ui.js';
import {
  parseRowTime, isSelf, hasMention,
  createMessageRow, createDateNode, createShortRowMeasurer, dayKeyOf,
  msgCompositeKey,
} from './im_stream.js';

const GROUP_GAP_MS = 5 * 60 * 1000;   // 连续同人 5 分钟内归组
const PAGE_LIMIT = 50;

/** 时间排序键：优先 received_at（本地收信时刻），回退 ts。 */
function sortKey(row) {
  const t = Date.parse(row?.received_at || row?.ts || '') || 0;
  return t;
}

/** 私聊行归一：加 `_channel='dm'` 与稳定排序 id（群/私混排需同一比较口径）。 */
function normalizeDm(row) {
  return {
    ...row,
    msg_id: row.msg_id || row.id,
    sender_name: row.sender_name ?? row.from_name ?? row.name ?? null,
    to_name: row.to_name ?? row.recipient_name ?? null,
    _channel: 'dm',
  };
}

// 批34 4f（V-4-6）：传输回执统一判据——单数 result 落 via='sync-result'；
// 归档/SSE 数据面都只有 via+body（无 kind 字段），故三路共用本函数。
// 批35 3d（V-3-3）：body 判据收窄为 `ack:<8+hex>`——旧 `startsWith('ack:')`
// 会把正文恰好以「ack: 收到…」开头的普通私信误吞。生产回执实测 50/50 为
// `ack:`+32 位小写 hex（长度 36、零尾空白），正则按大小写不敏感 + trim 兜底
// 异构发送端；`direction==='result'` 保留为旧夹具兼容分支（归档/SSE 无此字段）。
function isReceipt(m) {
  return m.via === 'result' || m.via === 'sync-result'
    || m.direction === 'result'
    || /^ack:[0-9a-f]{8,}$/i.test(String(m.body || '').trim());
}

function normalizeGroup(row) {
  return {
    ...row,
    msg_id: row.msg_id || row.id,
    sender_name: row.sender_name ?? row.from_name ?? row.name ?? null,
    to_name: row.to_name ?? row.recipient_name ?? null,
    _channel: 'group',
  };
}

function payloadFingerprint(gList, dList) {
  let h = 2166136261;
  const add = (v) => {
    const s = String(v ?? '');
    for (let i = 0; i < s.length; i += 1) {
      h ^= s.charCodeAt(i);
      h = Math.imul(h, 16777619);
    }
  };
  add(gList.length); add(dList.length);
  for (const m of gList) {
    add('g'); add(m.seq); add(m.msg_id || m.id); add(m.origin_instance);
    add(m.ts || m.received_at); add(m.from); add(m.from_ns); add(m.sender_name);
    add(m.name); add(m.body);
    add(m.mention_all ? 1 : 0); add((m.mentions || []).join(','));
  }
  for (const m of dList) {
    add('d'); add(m.msg_id || m.id); add(m.origin_instance);
    add(m.ts || m.received_at); add(m.from); add(m.to); add(m.sender_name); add(m.to_name);
    add(m.body); add(m.read ? 1 : 0);
  }
  return (h >>> 0).toString(16);
}

/**
 * 挂载统一 IM 单流工作台。
 * @param {HTMLElement} host 主区宿主（space.js 的 `.group-panel-host`）
 * @param {{ns:string, onPickSeat:Function, onReply:Function,
 *          autoLoad?:boolean, getSeats?:()=>Array}} opts
 *          autoLoad=false 时由宿主（space.js loadAll）负责首屏加载
 */
export function mountStream(host, opts) {
  const { ns, onReply, headAction, autoLoad = true,
          room = 'default', roomScoped = true, instanceId = null,
          localInstanceId = 'local', getLocalInstanceId = null, getSeats = null } = opts || {};
  const eventMatchesNs = (data) => {
    if (!data) return false;
    const refs = [data.ns, data.space_id].filter((x) => typeof x === 'string' && x);
    return refs.includes(String(ns));
  };
  const seatLabel = (id) => {
    const seats = typeof getSeats === 'function' ? getSeats() : [];
    const hit = (Array.isArray(seats) ? seats : []).find((s) => String(s && s.id) === String(id));
    const name = hit && hit.name !== undefined && hit.name !== null ? String(hit.name).trim() : '';
    return name || String(id || '');
  };
  let destroyed = false;
  let rows = [];                    // 混排后的统一行（升序）
  let byId = new Map();
  let filter = 'all';               // all | group | dm
  let seatFilter = null;            // 席位过滤（from/to/mentions 命中）
  let sseState = 'connecting';
  let loading = false;
  let pendingRefresh = false;       // loading 期间的并发 refresh：finally 补拉一次
  let commitRetries = 0;            // M-19：SWR commit 失效时的有界补拉计数
  const pendingState = new Map();   // M-41：复合键 (origin,msg_id) -> state
  let initialLoaded = false;        // 首轮 load 是否已有结局（含空态/错误态）
  let groupBefore = null;
  let groupCursor = null;
  let dmBefore = null;
  let groupHasMore = false;
  let dmHasMore = false;
  let openActionsId = null;         // 触屏操作条同流单选展开态（批42 R-1）
  let actionsDownPos = null;        // pointerdown 起点（位移 >6px 视为拖选/滑动）
  let renderedFingerprint = '';     // 已渲染首屏 payload 指纹（相同则跳过 reset 重建）

  const currentLocalInstanceId = () => {
    let v = localInstanceId;
    if (typeof getLocalInstanceId === 'function') {
      try { v = getLocalInstanceId(); } catch { v = localInstanceId; }
    } else if (typeof localInstanceId === 'function') {
      try { v = localInstanceId(); } catch { v = 'local'; }
    }
    return String(v || 'local');
  };
  const viewInstanceId = () => String(instanceId || '@all');
  const messageKey = () => CACHE_KEYS.spaceMessages(ns, room, viewInstanceId());
  const rowKey = (row) => msgCompositeKey(row, currentLocalInstanceId());
  const cachedMsgs = swrCache.peek(messageKey());

  // ---------- 头部（筛选胶囊 + 席位过滤芯片） ----------
  const filterBtns = ['all', 'group', 'dm'].map((key) => {
    const label = key === 'all' ? '全部' : (key === 'group' ? '群聊' : '私信');
    return el('button', {
      class: 'btn stream-filter', type: 'button', text: label,
      dataset: { filter: key },
      attrs: { 'aria-pressed': String(key === 'all') },
      onClick: () => setFilter(key),
    });
  });
  const filterBar = el('div', {
    class: 'stream-filterbar', attrs: { role: 'group', 'aria-label': '消息筛选' },
  }, ...filterBtns);

  const seatChipText = el('span', { class: 'stream-seatchip__text', text: '' });
  const seatChipClear = el('button', {
    class: 'stream-seatchip__clear', type: 'button', text: '✕',
    attrs: { 'aria-label': '清除席位筛选' },
    onClick: () => setSeatFilter(null),
  });
  const seatChip = el('div', { class: 'stream-seatchip', hidden: true },
    seatChipText, seatChipClear);
  function syncSeatChip() {
    if (!seatFilter) {
      seatChip.hidden = true;
      seatChipText.textContent = '';
      return;
    }
    seatChipText.textContent = `筛选：${seatLabel(seatFilter)}`;
    seatChip.hidden = false;
  }

  // 批43 R-1（D-2=A）：卡片头单行 = 三态筛选 + 席位芯片 + 席位开关；状态仅由
  // `.group-panel[data-sse-state]` 暴露，常态不渲染「实时」文案节点。
  const head = el('div', { class: 'group-panel__head' },
    filterBar, seatChip, el('span', { class: 'stream-head__spacer' }), headAction);

  // ---------- 消息流 ----------
  const loadMoreBtn = el('button', {
    class: 'btn btn--sm', type: 'button', text: '加载更早',
    onClick: () => loadMore(),
  });
  const loadMoreWrap = el('div', { class: 'group-panel__more', hidden: true }, loadMoreBtn);
  // 批38 R-2（D-4=A）：首轮数据回包前隐藏流区（visibility 不参与布局），
  // 轻量「加载中…」占位避免慢网空白；空态/错误态在首轮结局后立即显形。
  const loadingEl = el('div', { class: 'group-panel__loading', text: '加载中…' });
  const listEl = el('div', {
    class: 'group-panel__list',
    attrs: { role: 'log', 'aria-live': 'polite' },
  });
  listEl.style.visibility = cachedMsgs ? '' : 'hidden';
  const scroll = el('div', { class: 'group-panel__scroll' },
    loadingEl, loadMoreWrap, listEl);
  const measurer = createShortRowMeasurer(listEl, scroll);

  const root = el('section', {
    class: 'group-panel stream-panel',
    dataset: { sseState },
    attrs: { 'aria-label': '消息' },
  }, head, scroll);
  host.appendChild(root);

  // ---------- 筛选 ----------
  function setFilter(key) {
    if (filter === key) return;
    filter = key;
    for (const b of filterBtns) {
      b.setAttribute('aria-pressed', String(b.dataset.filter === key));
      b.classList.toggle('is-active', b.dataset.filter === key);
    }
    render();
    stickToBottom();
  }

  function setSeatFilter(id) {
    const next = id || null;
    if (next === seatFilter) return;
    seatFilter = next;
    syncSeatChip();
    render();
    stickToBottom();
  }

  /** 行是否通过当前筛选（三态 + 席位维度）。 */
  function passes(row) {
    if (filter !== 'all' && row._channel !== filter) return false;
    if (!seatFilter) return true;
    const from = String(row.from || '');
    const to = String(row.to || '');
    if (from === seatFilter || to === seatFilter) return true;
    const mentions = Array.isArray(row.mentions) ? row.mentions : [];
    return mentions.includes(seatFilter);
  }

  // ---------- 触屏操作条单击展开（批42 R-1 / V-1-1） ----------
  const ACTIONS_IGNORE = 'a, button, .md-code__copy, .md-code__bar, .group-msg__expand, .group-msg__actions, .md-table-wrap';

  function applyOpenActions() {
    let found = false;
    for (const node of listEl.querySelectorAll('.group-msg')) {
      const on = Boolean(openActionsId) && node.dataset.msgId === openActionsId;
      if (on) found = true;
      node.classList.toggle('is-actions-open', on);
    }
    if (openActionsId && !found) openActionsId = null;
  }

  function setOpenActions(id) {
    openActionsId = id || null;
    applyOpenActions();
  }

  function onListPointerDown(ev) {
    actionsDownPos = { x: ev.clientX, y: ev.clientY };
  }

  // 批42 S1 P3-2：拖拽被系统取消（滚动接管/手势打断）也要清起点，
  // 否则残留旧坐标会让后续键盘 Enter 合成的 click 被误判成「位移过大」。
  function onListPointerCancel() {
    actionsDownPos = null;
  }

  function onListClick(ev) {
    const target = ev.target;
    const down = actionsDownPos;
    actionsDownPos = null;
    if (target && typeof target.closest === 'function' && target.closest(ACTIONS_IGNORE)) return;
    const sel = typeof window.getSelection === 'function' ? String(window.getSelection() || '') : '';
    if (sel) return;
    // 批42 S1 P3-1：阈值 12px（原 6px）——Chromium touch-adjust 会把列表边缘的
    // tap 吸附成 dx=7~8px 的「位移」，6px 会把最左右约 5px 的点击整片吞掉。
    if (down && (Math.abs(ev.clientX - down.x) > 12 || Math.abs(ev.clientY - down.y) > 12)) return;
    const row = target && typeof target.closest === 'function' ? target.closest('.group-msg') : null;
    if (!row) { setOpenActions(null); return; }
    const id = String(row.dataset.msgId || '');
    if (!id) return;
    setOpenActions(openActionsId === id ? null : id);
  }

  function onDocClick(ev) {
    if (!openActionsId) return;
    const t = ev.target;
    if (t && typeof listEl.contains === 'function' && listEl.contains(t)) return;
    setOpenActions(null);
  }

  listEl.addEventListener('pointerdown', onListPointerDown);
  listEl.addEventListener('pointercancel', onListPointerCancel);
  listEl.addEventListener('click', onListClick);
  document.addEventListener('click', onDocClick);

  // ---------- 合并与排序 ----------
  function mergeRows(incoming, { reset = false } = {}) {
    if (reset) {
      rows = [];
      byId = new Map();
    }
    let added = false;
    for (const raw of incoming) {
      const row = raw._channel ? raw : (raw.chat === 'group'
        ? normalizeGroup(raw) : normalizeDm(raw));
      const key = rowKey(row);
      if (!key) continue;
      if (!row._state && pendingState.has(key)) row._state = pendingState.get(key);
      if (byId.has(key)) {
        const idx = rows.findIndex((r) => rowKey(r) === key);
        if (idx >= 0) rows[idx] = { ...rows[idx], ...row };
        continue;
      }
      byId.set(key, row);
      rows.push(row);
      added = true;
    }
    // 统一升序（底部最新）：received_at 优先，tie 用复合键稳定
    rows.sort((a, b) => {
      const d = sortKey(a) - sortKey(b);
      if (d !== 0) return d;
      return rowKey(a).localeCompare(rowKey(b));
    });
    return added;
  }

  // ---------- 渲染 ----------
  function render() {
    if (destroyed) return;
    clear(listEl);
    const visible = rows.filter(passes);
    if (!visible.length) {
      listEl.appendChild(emptyState({
        title: rows.length ? '当前筛选无消息' : '暂无消息',
        hint: rows.length ? '换一个筛选或点席位芯片清除过滤' : '群聊与私信都会出现在这里',
      }));
    } else {
      let lastDay = '';
      let prev = null;
      for (const row of visible) {
        const day = dayKeyOf(row);
        if (day && day !== lastDay) {
          listEl.appendChild(createDateNode(day));
          lastDay = day;
          prev = null;
        }
        const t = parseRowTime(row);
        const pt = prev ? parseRowTime(prev) : null;
        // 归组判定必须同时考虑「通道」与「私聊收件人」：否则同发件人从群聊
        // 切到私聊（或私聊换收件人）时会被误判为同组而省略头行，看起来像
        // 连发的同一通道消息（v1.0.1 看图验收实抓 P1）。
        const headRow = !prev
          || String(prev.from || '') !== String(row.from || '')
          || String(prev.origin_instance || '') !== String(row.origin_instance || '')
          || prev._channel !== row._channel
          || (row._channel === 'dm' && String(prev.to || '') !== String(row.to || ''))
          || (t && pt && t.getTime() - pt.getTime() > GROUP_GAP_MS);
        listEl.appendChild(createMessageRow(row, {
          ns,
          headRow,
          self: isSelf(row),
          mention: hasMention(row),
          channel: row._channel === 'dm' ? 'dm' : 'group',
          onReply,
          localInstanceId: currentLocalInstanceId(),
        }));
        prev = row;
      }
    }
    applyOpenActions();
    measurer.schedule();
    setSseState(sseState);
  }

  function setSseState(state) {
    sseState = state;
    root.dataset.sseState = state;
  }

  function stickToBottom() {
    scroll.scrollTop = scroll.scrollHeight;
  }

  function nearBottom() {
    return scroll.scrollHeight - scroll.scrollTop - scroll.clientHeight < 80;
  }

  /**
   * 首轮 load 有结局（成功/空/失败）后同帧显形；后续 load 不再隐藏。
   * 批40 R-3 S3：「加载更早」显隐只归 syncLoadMore 单出口，reveal 不再翻显。
   */
  function reveal() {
    listEl.style.visibility = '';
    loadingEl.hidden = true;
    initialLoaded = true;
  }

  /** 「加载更早」显隐单一出口：wrap 与 btn 必须同步，否则首轮错误后重试成功仍隐藏。 */
  function syncLoadMore(hasMore) {
    loadMoreWrap.hidden = !hasMore;
    loadMoreBtn.hidden = !hasMore;
  }

  // ---------- 数据（首屏并行双拉 + 纯内存 SWR 秒绘） ----------
  // 置底分层（批38 R-2 / D-4=A）：首轮必置底；重连/外部 refresh 仅贴底才置底，
  // 绝不强拉正在上滑读史的用户。`stick` 可显式覆盖（本地发信等场景）。
  function applyMessagesPayload(groupData, dmData, wantStick) {
    const gList = Array.isArray(groupData?.messages) ? groupData.messages : [];
    const dList = Array.isArray(dmData?.messages) ? dmData.messages : [];
    // 私信侧过滤传输回执（回执状态另由 pending/SSE 呈现，不混进正文流）
    const dmFiltered = dList.filter((m) => !isReceipt(m));
    groupCursor = groupData?.next_cursor ?? null;
    groupBefore = groupData?.next_before ?? (gList.length ? gList[0].seq : null);
    dmBefore = dmData?.next_before ?? (dmFiltered.length ? dmFiltered[0].msg_id : null);
    groupHasMore = Boolean(groupData?.has_more)
      && Boolean(groupData?.next_cursor ?? groupData?.next_before);
    dmHasMore = Boolean(dmData?.has_more) && Boolean(dmBefore);
    syncLoadMore(groupHasMore || dmHasMore);
    const fp = payloadFingerprint(gList, dmFiltered);
    if (initialLoaded && fp === renderedFingerprint) {
      if (wantStick) stickToBottom();
      return;
    }
    mergeRows([
      ...gList.map(normalizeGroup),
      ...dmFiltered.map(normalizeDm),
    ], { reset: true });
    renderedFingerprint = fp;
    render();
    if (wantStick) stickToBottom();
    if (!initialLoaded) reveal();
  }

  async function load({ stick } = {}) {
    if (destroyed) return;
    if (loading) {                    // 并发 refresh 不丢：finally 补拉一次
      pendingRefresh = true;
      return;
    }
    const key = messageKey();
    if (swrCache.consumePrefetch(key)) return; // 预取鲜窗已渲染，单次点击零重复 GET
    loading = true;
    const wantStick = stick === undefined
      ? (!initialLoaded || nearBottom())
      : Boolean(stick);
    try {
      const res = await swrCache.runDedup(key, async () => {
        const [groupData, dmData] = await Promise.all([
          api.getGroupMessages(ns, {
            room, origin_instance: instanceId || undefined, limit: PAGE_LIMIT,
          }),
          api.getMessages(ns, {
            origin_instance: instanceId || undefined, limit: PAGE_LIMIT,
          }),
        ]);
        return { groupData, dmData };
      }, { shouldCommit: () => !destroyed });
      if (destroyed) return;
      if (!res.committed) {
        if (commitRetries < 3) {
          commitRetries += 1;
          pendingRefresh = true;
        } else if (!initialLoaded) {
          applyMessagesPayload(res.value.groupData, res.value.dmData, wantStick);
        }
        return;
      }
      commitRetries = 0;
      applyMessagesPayload(res.value.groupData, res.value.dmData, wantStick);
    } catch (err) {
      if (destroyed) return;
      if (!initialLoaded) {
        clear(listEl);
        listEl.appendChild(emptyState({ title: '读取消息失败', hint: errorMessage(err) }));
        toast(`读取消息失败：${errorMessage(err)}`, { kind: 'error' });
        stickToBottom();
        syncLoadMore(false);
        // 入参仅为保留既有 b38 error-reveal 红锚（reveal 已不消费 more）。
        if (!initialLoaded) reveal({ more: false });
      } else {
        toast(`读取消息失败：${errorMessage(err)}`, { kind: 'error' });
      }
    } finally {
      loading = false;
      if (pendingRefresh && !destroyed) {
        pendingRefresh = false;
        load();                       // 补拉：再入时 loading=false，不会自激
      }
    }
  }

  async function loadMore() {
    if (destroyed) return;
    // 混排分页：群优先 cursor（兼容 before/next_before），私信 msg_id。
    try {
      const gOpts = { room, origin_instance: instanceId || undefined, limit: PAGE_LIMIT };
      if (groupCursor) gOpts.cursor = groupCursor;
      else if (groupBefore) gOpts.before = groupBefore;
      const [groupData, dmData] = await Promise.all([
        api.getGroupMessages(ns, gOpts),
        api.getMessages(ns, {
          before: dmBefore || undefined,
          origin_instance: instanceId || undefined,
          limit: PAGE_LIMIT,
        }),
      ]);
      if (destroyed) return;
      const gList = Array.isArray(groupData?.messages) ? groupData.messages : [];
      const dList = Array.isArray(dmData?.messages) ? dmData.messages : [];
      const dmFiltered = dList.filter((m) => !isReceipt(m));
      groupCursor = groupData?.next_cursor ?? null;
      groupBefore = groupData?.next_before ?? (gList.length ? gList[0].seq : null);
      dmBefore = dmData?.next_before ?? dmBefore;
      groupHasMore = Boolean(groupData?.has_more)
        && Boolean(groupData?.next_cursor ?? groupData?.next_before);
      dmHasMore = Boolean(dmData?.has_more) && Boolean(dmBefore);
      syncLoadMore(groupHasMore || dmHasMore);
      const oldHeight = scroll.scrollHeight;
      const oldTop = scroll.scrollTop;
      const added = mergeRows([
        ...gList.map(normalizeGroup),
        ...dmFiltered.map(normalizeDm),
      ]);
      if (added) {
        render();
        measurer.measure();
        scroll.scrollTop = oldTop + Math.max(0, scroll.scrollHeight - oldHeight);
      }
    } catch (err) {
      toast(`加载更早失败：${errorMessage(err)}`, { kind: 'error' });
    }
  }

  // ---------- SSE 注入（批51 T1：全局 SseClient 单连接，本模块零 EventSource） ----------
  function onSseGroupMessage(data) {
    if (destroyed || !eventMatchesNs(data)) return;
    const raw = data.msg;
    if (!raw || !(raw.msg_id || raw.id)) return;
    const msgRoom = String(data.room || raw.room || 'default');
    if (roomScoped && msgRoom !== String(room || 'default')) return;
    const msgOrigin = String(raw.origin_instance || data.origin_instance
      || currentLocalInstanceId());
    if (instanceId && msgOrigin !== String(instanceId)) return;
    const msg = normalizeGroup({
      ...raw,
      msg_id: raw.msg_id || raw.id,
      room: msgRoom,
      origin_instance: raw.origin_instance || data.origin_instance,
    });
    const key = rowKey(msg);
    if (!key || byId.has(key)) return;
    const stick = nearBottom();
    mergeRows([msg]);
    render();
    if (stick) stickToBottom();
  }

  function onSseMessage(data) {
    if (destroyed || !eventMatchesNs(data)) return;
    const raw = data.msg;
    if (!raw || !(raw.msg_id || raw.id)) return;
    if (isReceipt(raw)) return;
    const msgOrigin = String(raw.origin_instance || data.origin_instance
      || currentLocalInstanceId());
    if (instanceId && msgOrigin !== String(instanceId)) return;
    const msg = normalizeDm({
      ...raw,
      msg_id: raw.msg_id || raw.id,
      origin_instance: raw.origin_instance || data.origin_instance,
    });
    const key = rowKey(msg);
    if (!key || byId.has(key)) return;
    const stick = nearBottom();
    mergeRows([msg]);
    render();
    if (stick) stickToBottom();
  }

  function onSsePending(data) {
    if (destroyed || !eventMatchesNs(data) || !data.msg_id || !data.state) return;
    const origin = String(data.origin_instance || currentLocalInstanceId());
    if (instanceId && origin !== String(instanceId)) return;
    const key = msgCompositeKey({
      origin_instance: origin,
      msg_id: data.msg_id,
    }, currentLocalInstanceId());
    if (!pendingState.has(key) && pendingState.size >= 200) {
      pendingState.delete(pendingState.keys().next().value);
    }
    pendingState.set(key, data.state);
    const idx = rows.findIndex((r) => rowKey(r) === key);
    if (idx < 0) return;
    rows[idx] = { ...rows[idx], _state: data.state };
    render();
  }

  function onSseStatus(state) {
    if (destroyed) return;
    setSseState(state);
  }

  function refreshLocalInstance() {
    if (destroyed) return;
    const next = new Map();
    for (const row of rows) {
      const key = rowKey(row);
      if (key) next.set(key, row);
    }
    byId = next;
    render();
  }

  // ---------- 对外 ----------
  if (cachedMsgs) {
    applyMessagesPayload(cachedMsgs.groupData, cachedMsgs.dmData, true);
  } else {
    render();
  }
  if (autoLoad) load();               // 缺省自加载；space.js 传 false 时由其 loadAll() 独拉首屏

  return {
    destroy() {
      destroyed = true;
      openActionsId = null;
      actionsDownPos = null;
      document.removeEventListener('click', onDocClick);
      listEl.removeEventListener('pointerdown', onListPointerDown);
      listEl.removeEventListener('pointercancel', onListPointerCancel);
      listEl.removeEventListener('click', onListClick);
      measurer.disconnect();
    },
    onSseGroupMessage,
    onSseMessage,
    onSsePending,
    onSseStatus,
    refreshLocalInstance,
    refresh(opts) {
      if (destroyed) return;
      load(opts);                     // 外部 refresh 默认仅 nearBottom() 置底
    },
    setSeatFilter,
    syncSeatChip,
    setFilter,
    getSeatFilter() { return seatFilter; },
    /** 供 composer 发信后乐观插入（乐观行由 SSE/pending 收敛）。 */
    insertLocal(row) {
      if (destroyed || !row || !row.msg_id) return;
      const stick = nearBottom();
      const base = { ...row,
        origin_instance: row.origin_instance || currentLocalInstanceId() };
      const normalized = base._channel ? base : normalizeDm(base);
      mergeRows([normalized]);
      render();
      if (stick) stickToBottom();
    },
  };
}
