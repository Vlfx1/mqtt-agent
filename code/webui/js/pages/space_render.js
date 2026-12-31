// pages/space_render.js —— Space 渲染器工厂（批35 D-3=B：旧邮件时间线物理删除，仅留席位栏）
//
// 批 33 统一 IM 单流后，本文件原来的 renderLatest/renderChips/renderMessages
// 邮件时间线已不可达（space.js 只摘取右侧席位栏四函数）；批 35 按 D-3=B 物理
// 删除该死簇与对应死 import，只保留活的右侧席位栏渲染与 seat SSE 轻量重取。
import { api, extractError } from '../api.js';
import {
  el, clear, emptyState, errorMessage, toast, openModal, copyText,
  fmtAge, fmtTime, statusNode, kindBadge, livenessMeta, livenessRank,
} from '../ui.js';
import { normalizeSeat } from './space_threads.js';

// 批68 T2（D-5=A）：后端统一输出纯布尔 broadcast；缺失时兼容旧 mcp_agents/card 双源。
export function effectiveBroadcast(seat) {
  if (seat && typeof seat.broadcast === 'boolean') return seat.broadcast;
  return seat && seat.mcp_registered === true
    ? seat.mcp_broadcast === true
    : seat?.card?.space_attrs?.broadcast === true;
}

function seatDisplayName(seat) {
  const name = seat && seat.name;
  return name !== undefined && name !== null && String(name) !== ''
    ? String(name)
    : String((seat && seat.id) || '');
}

function seatKindText(kind) {
  if (kind === 'human') return '人类';
  if (kind === 'gateway') return '网关';
  return 'AI';
}

export function createRenderers(S, dom, ctx, cb, env = {}) {
  const { seatsList, seatsEl, seatsToggle, seatsBackdrop } = dom;
  const { bodyEl } = dom;
  // 批13 R-7：拆分后闭包变量改由 space.js 注入（ns 只读；destroyed/seats 等
  // 经 S 访问器；seat SSE 的轻量重取仍在工厂内）。
  const { ns } = env;
  const DESKTOP_MQ = window.matchMedia('(min-width: 901px)');
  const SEATS_PREF_KEY = 'webui.seats.open';
  let desktopSeatsOpen = false;

  // ---------- 席位栏 ----------

  function seatSignature(list, archivedList) {
    const sig = (arr) => (arr || []).map((s) => [
      s.id, s.name, s.kind, s.liveness, s.status, s.instance_id,
      s.online, s.ghost, s.residual, s.archived_at || null, s.card || null,
      s.description, s.broadcast, s.mcp_registered, s.mcp_broadcast,
    ]);
    return JSON.stringify({ active: sig(list), archived: sig(archivedList) });
  }

  function updateSeatCounts() {
    const aiSeats = S.seats.filter((s) => (s.kind || 'ai') === 'ai');
    // 批14 R-6（人裁 2026-11-21 轮4 D-10「席位通用处理」）：seats_online/
    // seats_total 即通用口径（全部 card 席位同权，residual 墓碑除外）；
    // 批10 R-1 all 字段双轨已退役。前端现算回退按 online && !ghost——
    // public 现算含两池席（与后端同口径）；普通 ns 无池身份行，aiSeats
    // 与全席同值。
    let online, total;
    if (S.seatStats && Number.isFinite(S.seatStats.online) && Number.isFinite(S.seatStats.total)) {
      online = S.seatStats.online; total = S.seatStats.total;
    } else {
      // 批32 T2（D-2=A）：回退口径与后端 `_seat_is_live` 对齐——仅 fresh 且非幽灵；
      // stale/legacy/unknown/offline 一律不算在线（LWT 丢失时心跳是最终兜底）。
      const isPublic = Boolean(S.seatStats && S.seatStats.isPublic);
      const poolSeats = isPublic ? S.seats : aiSeats;
      total = poolSeats.length;
      online = poolSeats.filter((s) => s.liveness === 'fresh' && !s.ghost).length;
    }
    const countEl = document.getElementById('seat-count');
    if (countEl) {
      // 批43 R-1：席位栏头已含「席位」标题，计数不再重复前缀。
      countEl.textContent = `${online}/${total} · 共 ${S.seats.length}`;
      countEl.setAttribute('title', '在线=心跳新鲜且非幽灵（通用口径，全部席位同权）');
    }
    if (seatsToggle) {
      seatsToggle.textContent = `席位 ${online}/${total}`;
      seatsToggle.setAttribute('aria-label', `席位栏（在线 ${online}/${total}）`);
    }
  }

  // #15：仅心跳变化时只更新文本，不重建席位 DOM（避免展开态/连续点击抖动）
  function updateSeatHeartbeats() {
    updateSeatCounts();
    for (const seat of S.seats) {
      const wrap = seatsList.querySelector(`.seat[data-seat-id="${CSS.escape(String(seat.id))}"]`);
      if (!wrap) continue;
      const hb = wrap.querySelector('.seat__hb');
      if (hb) hb.textContent = `· 心跳 ${fmtAge(seat.heartbeat_age_s)}`;
      const hbDetail = wrap.querySelector('.seat__hb-detail');
      if (hbDetail) hbDetail.textContent = seat.heartbeat_age_s !== undefined ? `${fmtAge(seat.heartbeat_age_s)} 前` : '—';
    }
  }

  function renderSeats(force = false) {
    const sig = seatSignature(S.seats, S.archived);
    if (!force && sig === S.lastSeatsSig && seatsList.childNodes.length) {
      updateSeatHeartbeats();
      return;
    }
    S.lastSeatsSig = sig;
    updateSeatCounts();
    clear(seatsList);

    if (!S.seats.length) {
      const hasArchived = Array.isArray(S.archived) && S.archived.length > 0;
      seatsList.appendChild(emptyState({
        title: hasArchived ? '暂无活跃席位' : '该 Space 暂无席位',
        hint: `${ns === 'public' ? 'webui-gateway' : 'webui-gateway@public'} 网关身份未上线（human-user 云端代持）；挂上收信进程后会出现在这里`,
      }));
      if (hasArchived) seatsList.appendChild(renderArchivedSeats());
      return;
    }

    const sorted = S.seats.slice().sort((a, b) => {
      const r = livenessRank(a.liveness) - livenessRank(b.liveness);
      if (r !== 0) return r;
      return seatDisplayName(a).toLowerCase().localeCompare(seatDisplayName(b).toLowerCase());
    });

    const localInstanceId = String((ctx && ctx.state && ctx.state.localInstanceId) || '');
    const isRemoteSeat = (seat) => {
      const inst = String(seat.instance_id || '');
      if (!inst || inst === 'local' || !localInstanceId) return false;
      return inst !== localInstanceId;
    };

    for (const seat of sorted) {
      const wrap = el('div', { class: 'seat', dataset: { seatId: String(seat.id) } });
      const row = el('button', {
        class: 'seat__row',
        type: 'button',
        attrs: { 'aria-expanded': String(S.expandedSeat === seat.id) },
        onClick: () => toggleSeatDetail(seat.id, false),
      });
      row.appendChild(statusNode(seat.liveness));

      // v0.3.8 批2（A-5 三口径收敛）：ghost 席位亮标——retained 说在线但本机
      // PID 判死（同 namespace 前提由后端 pid_ns 门保证）。不标=正常；
      // 标了 ⇒ 用户知道「显示在场但已死」，与头部计数不数它自洽。
      const ghostBadge = seat.ghost
        ? el('span', { class: 'badge badge--warn', attrs: { title: '显示在线但本机进程已退出（心跳未续）' }, text: '幽灵' })
        : null;
      // ⚠️ v0.4.0 A-8 A 段（主裁裁定「残留行低调显示」）：A 段合并后
      //   `webui-gateway` 这个身份已不存在，库里那行是**历史残留**
      //   （后端用 residual=True 标记）⇒ 标一个「历史」徽标，低调但可见
      //   （不隐藏：它证明「曾经有过这个身份」；不聚合：它不再代表活的面板进程）。
      const residualBadge = seat.residual === true
        ? el('span', {
          class: 'badge badge--ghost',
          attrs: { title: '该身份来自旧库留存记录，不再代表活跃进程' },
          text: '历史',
        })
        : null;

      const displayName = seatDisplayName(seat);
      const metaChildren = [
        el('span', { class: 'seat__state', text: livenessMeta(seat.liveness).label }),
      ];
      if (isRemoteSeat(seat)) {
        metaChildren.push(el('span', {
          class: 'badge badge--neutral seat__remote',
          attrs: { title: `远端实例 ${seat.instance_id}` },
          text: `远端实例 ${seat.instance_id}`,
        }));
      }
      if (seat.heartbeat_age_s !== undefined && seat.heartbeat_age_s !== null) {
        metaChildren.push(el('span', { class: 'seat__hb', text: `· 心跳 ${fmtAge(seat.heartbeat_age_s)}` }));
      }

      const main = el('div', { class: 'seat__main' },
        el('div', { class: 'seat__id' },
          // 批68：主标题显示最新 name（缺失回退不可变 id）。
          el('span', { class: 'seat__name', text: displayName }),
          kindBadge(seat.kind || 'ai'),
          ghostBadge,
          residualBadge,
        ),
        el('div', { class: 'seat__meta' }, ...metaChildren),
      );
      row.appendChild(main);

      const side = el('div', { class: 'seat__side' });
      side.appendChild(el('button', {
        class: 'btn btn--sm seat__send', type: 'button', text: '发信',
        attrs: { 'aria-label': `给 ${displayName} 发信` },
        onClick: (ev) => {
          ev.stopPropagation();
          // 批9 W10-3：无聚合 ⇒ 直接对原始席位 id 发信。
          ctx.openCompose({ ns, to: seat.id, seats: S.rawSeats });
        },
      }));
      row.appendChild(side);
      wrap.appendChild(row);

      if (S.expandedSeat === seat.id) {
        wrap.appendChild(renderSeatDetail(seat));
      }
      seatsList.appendChild(wrap);
    }

    if (Array.isArray(S.archived) && S.archived.length) {
      seatsList.appendChild(renderArchivedSeats());
    }
  }

  // 批40 R-2b：已归档席位折叠区（只读；本批不做归档席位永久删除）。
  function renderArchivedSeats() {
    const rows = S.archived.slice().sort((a, b) => {
      const d = String(b.archived_at || '').localeCompare(String(a.archived_at || ''));
      return d !== 0 ? d : String(a.id).localeCompare(String(b.id));
    });
    const wrap = el('div', {
      class: 'seats__archived', dataset: { archivedCount: String(rows.length) },
    });
    wrap.appendChild(el('div', { class: 'seats__archived-head' },
      el('button', {
        class: 'btn btn--sm seats__archived-toggle', type: 'button',
        attrs: { 'aria-expanded': String(S.archivedOpen), 'data-action': 'toggle-archived' },
        text: `已归档席位 (${rows.length})`,
        onClick: () => { S.archivedOpen = !S.archivedOpen; renderSeats(true); },
      })));
    if (!S.archivedOpen) return wrap;
    const list = el('div', { class: 'seats__archived-list' });
    for (const seat of rows) {
      const item = el('div', {
        class: 'seat seat--archived', dataset: { seatId: String(seat.id) },
      });
      const row = el('button', {
        class: 'seat__row', type: 'button',
        attrs: { 'aria-expanded': String(S.expandedSeat === seat.id) },
        onClick: () => toggleSeatDetail(seat.id, true),
      });
      row.appendChild(statusNode('offline'));
      row.appendChild(el('div', { class: 'seat__main' },
        el('div', { class: 'seat__id' },
          el('span', { class: 'seat__name', text: seatDisplayName(seat) }),
          kindBadge(seat.kind || 'ai'),
          el('span', {
            class: 'badge badge--warn',
            attrs: { title: '超过失联阈值后自动软归档（历史消息仍保留）' },
            text: '已归档',
          })),
        el('div', { class: 'seat__meta' },
          seat.archived_at
            ? el('span', { class: 'seat__archived-at', text: `· 归档 ${fmtTime(new Date(seat.archived_at))}` })
            : null)));
      item.appendChild(row);
      if (S.expandedSeat === seat.id) item.appendChild(renderSeatDetail(seat, true));
      list.appendChild(item);
    }
    wrap.appendChild(list);
    return wrap;
  }

  function seatActionError(err) {
    const s = err && err.status;
    const info = extractError(err && err.payload);
    const c = info.legacyCode || info.code;
    if (s === 401) return '需要登录：请注入 admin token';
    if (c === 'reserved_seat') return '保留席位受保护';
    if (s === 403) return 'CSRF/跨源拒绝：请刷新页面后重试';
    if (c === 'seat_online') return '席位在线：请先停止该席位待其离线后再操作';
    if (c === 'seat_not_archived') return '该席位尚未归档';
    if (c === 'seat_not_found') return '席位不存在，请刷新';
    return info.message || errorMessage(err);
  }

  function renderSeatDetail(seat, readonly = false) {
    const detail = el('div', { class: 'seat__detail' });
    const card = seat.card || null;
    const displayName = seat.name || card?.name || seat.id || '';
    const description = seat.description || card?.description || '';
    const hasHeartbeat = seat.heartbeat_age_s !== undefined && seat.heartbeat_age_s !== null;
    const dl = el('dl', { class: 'kv' });

    const appendRow = (label, value, ddClass = '') => {
      dl.appendChild(el('dt', { text: label }));
      const dd = el('dd', { class: ddClass, text: String(value ?? '—') });
      dl.appendChild(dd);
      return dd;
    };
    appendRow('名称', displayName);
    appendRow('说明', description || '—');
    appendRow('类型', seatKindText(seat.kind || 'ai'));
    dl.appendChild(el('dt', { text: '状态' }));
    dl.appendChild(el('dd', {},
      el('span', { text: livenessMeta(seat.liveness).label }),
      el('span', { text: ' · 心跳 ' }),
      el('span', {
        class: 'seat__hb-detail',
        text: hasHeartbeat ? `${fmtAge(seat.heartbeat_age_s)} 前` : '—',
      })));
    appendRow('跨空间广播', effectiveBroadcast(seat) ? '是' : '否');
    detail.appendChild(dl);

    const archived = Boolean(readonly || seat.archived_at);
    const reserved = seat.id === 'webui-gateway' || seat.id === 'human-user';
    const online = Boolean(seat.online) && !seat.ghost && seat.liveness === 'fresh';
    const onlineHint = '席位在线，请先离线后再操作';

    if (!card) {
      detail.appendChild(el('div', { class: 'hint', style: { marginTop: '6px' }, text: '无 card（从未上线或已过 TTL）——可点「刷新」重试。' }));
    }
    if (archived && !reserved) {
      detail.appendChild(el('div', {
        class: 'hint seats__archived-hint',
        text: '已归档席位：可复位重新纳入活跃列表，或删除（仅清理 card/status 与席位记录，全部历史消息保留）。',
      }));
    }

    const actions = el('div', { class: 'seat__detail-actions' });
    actions.appendChild(el('button', {
      class: 'btn btn--sm', type: 'button', text: '复制',
      title: '复制名片 JSON',
      onClick: async () => {
        const ok = await copyText(JSON.stringify(card || {}, null, 2));
        toast(ok ? '已复制名片 JSON' : '复制失败', { kind: ok ? 'info' : 'error' });
      },
    }));
    actions.appendChild(el('button', {
      class: 'btn btn--sm', type: 'button', text: '刷新',
      onClick: () => loadSeatDetail(seat.id),
    }));

    if (!archived && !reserved && seat.residual !== true) {
      actions.appendChild(el('button', {
        class: 'btn btn--sm', type: 'button', text: '编辑',
        attrs: { 'data-action': 'edit-seat', title: '编辑名片与跨空间广播开关' },
        onClick: (ev) => {
          if (ev && ev.stopPropagation) ev.stopPropagation();
          if (cb && typeof cb.openSeatEdit === 'function') cb.openSeatEdit(seat);
        },
      }));
      const archiveAttrs = {
        'data-action': 'archive-seat',
        title: online ? onlineHint : '归档该离线席位（历史消息保留）',
        ...(online ? { disabled: 'disabled' } : {}),
      };
      actions.appendChild(el('button', {
        class: 'btn btn--sm', type: 'button', text: '归档',
        attrs: archiveAttrs,
        onClick: async (ev) => {
          if (online) return;
          if (ev && ev.stopPropagation) ev.stopPropagation();
          try {
            await api.archiveSeat(ns, seat.id);
            toast(`已归档 ${displayName}`);
            clearSeatSelectionFor(seat.id);
            cb.loadAll();
          } catch (err) {
            toast(`归档失败：${seatActionError(err)}`, { kind: 'error' });
          }
        },
      }));
      const deleteAttrs = {
        'data-action': 'delete-card',
        title: online ? onlineHint : '删除席位卡（清 retained card/status 与 seats 行）',
        ...(online ? { disabled: 'disabled' } : {}),
      };
      actions.appendChild(el('button', {
        class: 'btn btn--sm btn--danger', type: 'button', text: '删除',
        attrs: deleteAttrs,
        onClick: () => {
          if (online) return;
          const body = el('div', { class: 'confirm-box' }, [
            el('div', { class: 'confirm-box__row' }, [
              el('div', { class: 'confirm-box__label', text: '删除席位' }),
              el('div', {
                class: 'confirm-box__body',
                text: `将清空「${displayName}@${ns}」的 retained card/status 并删除 seats 记录；`
                  + '全部历史消息保留。此操作不可逆。',
              }),
            ]),
          ]);
          const doDelete = async () => {
            try {
              await api.deleteCard(ns, seat.id);
              toast(`已删除 ${displayName} 的席位记录（历史消息保留）`);
              m.close();
              clearSeatSelectionFor(seat.id);
              cb.loadAll();
            } catch (err) {
              toast(`删除失败：${seatActionError(err)}`, { kind: 'error' });
            }
          };
          const m = openModal({
            title: `删除席位 · ${displayName}`,
            body,
            footer: [
              el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => m.close() }),
              el('button', {
                class: 'btn btn--danger', type: 'button', text: '确认删除',
                attrs: { 'data-action': 'confirm-delete-card' }, onClick: doDelete,
              }),
            ],
          });
        },
      }));
    }
    if (archived && !reserved) {
      actions.appendChild(el('button', {
        class: 'btn btn--sm', type: 'button', text: '复位',
        attrs: { 'data-action': 'restore-seat', title: '复位该已归档席位' },
        onClick: async (ev) => {
          if (ev && ev.stopPropagation) ev.stopPropagation();
          try {
            await api.restoreSeat(ns, seat.id);
            toast(`已复位 ${displayName}`);
            cb.loadAll();
          } catch (err) {
            toast(`复位失败：${seatActionError(err)}`, { kind: 'error' });
          }
        },
      }));
      actions.appendChild(el('button', {
        class: 'btn btn--sm btn--danger', type: 'button', text: '删除',
        attrs: { 'data-action': 'delete-archived-seat', title: '删除该已归档席位（历史消息保留）' },
        onClick: (ev) => {
          if (ev && ev.stopPropagation) ev.stopPropagation();
          const body = el('div', { class: 'confirm-box' }, [
            el('div', { class: 'confirm-box__row' }, [
              el('div', { class: 'confirm-box__label', text: '删除已归档席位' }),
              el('div', {
                class: 'confirm-box__body',
                text: `将清理「${displayName}@${ns}」的 retained card/status 与 seats 表记录；`
                  + '全部历史消息（messages/group_messages）都会保留。此操作不可逆。',
              }),
            ]),
          ]);
          const doDelete = async () => {
            try {
              await api.deleteArchivedSeat(ns, seat.id);
              toast(`已删除 ${displayName} 的归档记录（历史消息保留）`);
              m.close();
              clearSeatSelectionFor(seat.id);
              cb.loadAll();
            } catch (err) {
              toast(`删除失败：${seatActionError(err)}`, { kind: 'error' });
            }
          };
          const m = openModal({
            title: `删除席位 · ${displayName}`,
            body,
            footer: [
              el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => m.close() }),
              el('button', {
                class: 'btn btn--danger', type: 'button', text: '确认删除',
                attrs: { 'data-action': 'confirm-delete-archived-seat' }, onClick: doDelete,
              }),
            ],
          });
        },
      }));
    }
    detail.appendChild(actions);
    return detail;
  }

  function mergeSeatDetail(seat, data, archived = false) {
    const next = { ...seat };
    if (data?.card) next.card = data.card;
    for (const key of ['name', 'description', 'space_id', 'broadcast']) {
      if (data && data[key] !== undefined && data[key] !== null) next[key] = data[key];
    }
    if (typeof data?.mcp_registered === 'boolean') next.mcp_registered = data.mcp_registered;
    if (typeof data?.mcp_broadcast === 'boolean') next.mcp_broadcast = data.mcp_broadcast;
    const lv = data?.liveness;
    if (typeof lv === 'string') {
      next.liveness = lv;
    } else if (lv && typeof lv === 'object') {
      if (typeof lv.liveness === 'string') next.liveness = lv.liveness;
      for (const key of ['liveness_detail', 'ghost', 'online', 'heartbeat_age_s',
        'holder', 'machine', 'machine_local', 'instance_id']) {
        if (lv[key] !== undefined) next[key] = lv[key];
      }
    }
    if (typeof data?.status === 'string') next.status = data.status;
    else if (!archived && lv && typeof lv === 'object' && typeof lv.online === 'boolean') {
      next.status = lv.online ? 'online' : 'offline';
    }
    if (archived) {
      next.status = 'offline';
      next.liveness = 'offline';
    }
    return normalizeSeat(next);
  }

  async function loadSeatDetail(id) {
    try {
      // 批9 W10-3：无聚合 ⇒ 直接用原始 id 查详情。
      const data = await api.getSeat(ns, id);
      const j = S.seats.findIndex((s) => s.id === id);
      if (j >= 0) {
        S.seats[j] = mergeSeatDetail(S.seats[j], data);
      } else {
        // 批40 R-2b：已归档折叠区详情同样回填（card 可能仍是旧 payload）。
        const k = S.archived.findIndex((s) => s.id === id);
        if (k >= 0) {
          S.archived[k] = mergeSeatDetail(S.archived[k], data, true);
        }
      }
      renderSeats(true);
    } catch (err) {
      toast(`读取席位详情失败：${errorMessage(err)}`, { kind: 'error' });
    }
  }

  function notifySeatFilter(id) {
    if (cb && typeof cb.onSeatFilterChange === 'function') {
      try { cb.onSeatFilterChange(id); } catch { /* 回调失败不影响渲染 */ }
    }
  }

  // 批51 T1（D-4=A）：本地归档/删除成功即清匹配的展开态与活跃筛选芯片。
  function clearSeatSelectionFor(id) {
    let changed = false;
    if (S.expandedSeat === id) {
      S.expandedSeat = null;
      S.expandedArchived = false;
      changed = true;
    }
    if (cb && typeof cb.getSeatFilter === 'function' && cb.getSeatFilter() === id) {
      notifySeatFilter(null);
      changed = true;
    }
    if (changed && !S.destroyed) renderSeats(true);
  }

  function resetSeatSelection() {
    S.expandedArchived = false;
    if (S.expandedSeat !== null && S.expandedSeat !== undefined) {
      S.expandedSeat = null;
      if (!S.destroyed) renderSeats(true);
    }
    notifySeatFilter(null);
  }

  function toggleSeatDetail(id, readonly = false) {
    const next = S.expandedSeat === id ? null : id;
    S.expandedSeat = next;
    S.expandedArchived = next === id ? Boolean(readonly) : false;
    renderSeats(true);
    if (!readonly) notifySeatFilter(next === id ? id : null);
    if (next === id) {
      const seat = S.seats.find((s) => s.id === id) || S.archived.find((s) => s.id === id);
      if (seat && !seat.card) loadSeatDetail(id);
    }
  }

  function isDesktopSeats() {
    return DESKTOP_MQ.matches;
  }

  function readSeatsPref() {
    try {
      return localStorage.getItem(SEATS_PREF_KEY) === '1';
    } catch {
      return false;
    }
  }

  function writeSeatsPref(open) {
    try {
      localStorage.setItem(SEATS_PREF_KEY, open ? '1' : '0');
    } catch {
      // 存储被禁：仅本次会话生效
    }
  }

  function syncSeatsToggle() {
    if (!seatsToggle) return;
    const expanded = isDesktopSeats() ? desktopSeatsOpen : Boolean(S.seatsOpen);
    seatsToggle.setAttribute('aria-expanded', String(expanded));
    seatsToggle.setAttribute('aria-controls', 'seats');
  }

  // 批43 R-1（D-1=B）：桌面 ≥901px 默认收起（单列满宽），偏好存 webui.seats.open；
  // 桌面展开态绝不触碰 .seats-backdrop / 移动端 .is-open，避免全屏遮罩。
  function applyDesktopSeats(open, persist = false) {
    desktopSeatsOpen = Boolean(open);
    if (bodyEl) bodyEl.classList.toggle('is-seats-collapsed', !desktopSeatsOpen);
    if (persist) writeSeatsPref(desktopSeatsOpen);
    S.seatsOpen = false;
    seatsEl.classList.remove('is-open');
    seatsBackdrop.hidden = true;
    syncSeatsToggle();
  }

  function applyMobileSeatsClosed() {
    S.seatsOpen = false;
    seatsEl.classList.remove('is-open');
    seatsBackdrop.hidden = true;
    syncSeatsToggle();
  }

  function seatsPanelOpen() {
    return isDesktopSeats() ? Boolean(desktopSeatsOpen) : Boolean(S.seatsOpen);
  }

  function applySeatsLayout(resetOnClose = false) {
    if (isDesktopSeats()) applyDesktopSeats(readSeatsPref());
    else applyMobileSeatsClosed();
    if (resetOnClose) resetSeatSelection();
  }

  function toggleSeats(open) {
    let nextOpen;
    if (isDesktopSeats()) {
      nextOpen = typeof open === 'boolean' ? open : !desktopSeatsOpen;
      applyDesktopSeats(nextOpen, true);
    } else {
      S.seatsOpen = typeof open === 'boolean' ? open : !S.seatsOpen;
      nextOpen = S.seatsOpen;
      seatsEl.classList.toggle('is-open', S.seatsOpen);
      seatsBackdrop.hidden = !S.seatsOpen;
      syncSeatsToggle();
    }
    if (!nextOpen) resetSeatSelection();
  }

  const onSeatsMq = () => { applySeatsLayout(true); };
  if (typeof DESKTOP_MQ.addEventListener === 'function') {
    DESKTOP_MQ.addEventListener('change', onSeatsMq);
  }

  // #7：Esc 关闭 <900 席位抽屉并回焦触发按钮（弹层打开时让位于弹层）
  const onDocKey = (ev) => {
    if (ev.key !== 'Escape' || ev.defaultPrevented) return;
    if (!seatsPanelOpen()) return;
    if (document.querySelector('.modal')) return;
    ev.preventDefault();
    toggleSeats(false);
    if (seatsToggle && typeof seatsToggle.focus === 'function') seatsToggle.focus();
  };
  document.addEventListener('keydown', onDocKey);

  // task 的 seat SSE 是 card/status 记录（kind=card|status，无 liveness 预计算），
  // 收到后轻量重取一次 seats 视图（300ms 去抖），避免在前端重复判活逻辑。
  let seatsRefreshTimer = null;
  let disposed = false;  // 批13 P2-1：dispose 后禁止再建定时器（不依赖 S.destroyed 时序）
  function scheduleSeatsRefresh() {
    if (seatsRefreshTimer || disposed || S.destroyed) return;
    seatsRefreshTimer = window.setTimeout(async () => {
      seatsRefreshTimer = null;
      try {
        const data = await api.getSeats(ns, { includeArchived: true });
        if (S.destroyed) return;
        S.seats = (Array.isArray(data?.seats) ? data.seats : []).map(normalizeSeat);
        S.archived = (Array.isArray(data?.archived) ? data.archived : []).map(normalizeSeat);
        S.rawSeats = deriveRawSeats(S.seats);
        S.seatStats = readSeatStats(data);
        if (cb && typeof cb.reconcileSeatSelection === 'function') {
          try { cb.reconcileSeatSelection(); } catch { /* 兜底失败不挡渲染 */ }
        }
        renderSeats();
      } catch {
        // 断连/瞬时错误：保留旧视图，全局 stale banner 已提示
      }
    }, 300);
  }

  // ---------- 数据 ----------

  /**
   * 批9 W10-3：无聚合 ⇒ rawSeats 就是 seats 原始行（保留函数名供 compose 候选）。
   */
  function deriveRawSeats(rows) {
    return Array.isArray(rows) ? rows.slice() : [];
  }

  /**
   * 批14 R-6（D-10 通用口径）：席位统计归一——seats_online/seats_total 即
   * 通用口径（批10 R-1 all 字段双轨退役）；皆无 ⇒ null
   * （updateSeatCounts 回退前端现算）。
   */
  function readSeatStats(data) {
    if (!data || typeof data !== 'object') return null;
    const hasCounts = Number.isFinite(data.seats_online)
      && Number.isFinite(data.seats_total);
    if (!hasCounts) return null;
    return {
      online: Number(data.seats_online) || 0,
      total: Number(data.seats_total) || 0,
      isPublic: Boolean(data.is_public),
    };
  }

  // 批13 R-7：本模块持有的全局监听/定时器由本模块释放（space.js destroy 调用）。
  function dispose() {
    disposed = true;
    document.removeEventListener('keydown', onDocKey);
    if (typeof DESKTOP_MQ.removeEventListener === 'function') {
      DESKTOP_MQ.removeEventListener('change', onSeatsMq);
    }
    if (seatsRefreshTimer) {
      clearTimeout(seatsRefreshTimer);
      seatsRefreshTimer = null;
    }
  }

  applySeatsLayout();

  return {
    renderSeats, renderSeatDetail, loadSeatDetail, toggleSeatDetail,
    toggleSeats, scheduleSeatsRefresh, deriveRawSeats, readSeatStats,
    updateSeatCounts, updateSeatHeartbeats, dispose,
  };
}
