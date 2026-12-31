// compose.js —— 写邮件 / 回复弹窗（批28 T1：自 app.js 拆出，≤800 行）
import { api, extractError } from './api.js';
import { el, clear, openModal, toast, errorMessage, firstLine, kindBadge } from './ui.js';
import { fromLabel } from './pages/space_threads.js';
import { state, ctx } from './runtime.js';

// ---------- compose modal ----------

// 批10 R-2（D-8）：发信身份从 /api/health.pool 取（b9=webui-gateway@public；
// legacy=human-user@<view ns>）。health 未加载时回落旧文案，不空屏。
// 批13 R-1：按「跨 ns id@ns、同 ns 裸 id（无空格）」输出，与机端/人端无关。
function senderIdentityLabel(ns) {
  const pool = Array.isArray(state.health?.pool) ? state.health.pool : [];
  const gateway = pool.find((p) => p && p.id === 'webui-gateway');
  if (gateway) {
    const gns = gateway.ns || 'public';
    return ns && gns !== ns ? `${gateway.id}@${gns}` : gateway.id;
  }
  const local = pool.find((p) => p && p.id === 'human-user' && p.ns === ns)
    || pool.find((p) => p && p.id === 'human-user');
  const lns = local ? (local.ns || ns) : ns;
  return local && ns && lns !== ns ? `${local.id}@${lns}` : 'human-user';
}

// 批15 R-2（D-16）：收件人自由寻址——首 @ 切分不变量（id 词表无 @；
// namespace 允许 @ 与 /）。前端只做格式预检，权威解析在后端
// （webui_delivery._parse_explicit_target：同词表校验 + 首 @ 切分）。
// 批68：同时接受映射表 name 字符集（中英文/数字/-_，≤64）。
const RECIPIENT_ID_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;
const RECIPIENT_NAME_RE = /^[\u3400-\u9fffA-Za-z0-9][\u3400-\u9fffA-Za-z0-9_-]{0,63}$/;

function parseRecipient(raw) {
  const s = String(raw || '').trim();
  if (!s) return { error: '请选择收件人，或输入名称 / 名称@namespace' };
  const at = s.indexOf('@');
  const id = at < 0 ? s : s.slice(0, at);
  const nsPart = at < 0 ? null : s.slice(at + 1);
  if (!RECIPIENT_ID_RE.test(id) && !RECIPIENT_NAME_RE.test(id)) {
    return { error: '收件人格式不对：中英文/数字/-_（≤64 字符），可附 @namespace' };
  }
  if (nsPart !== null) {
    const bad = !nsPart || /[+#\s]/.test(nsPart)
      || nsPart.startsWith('/') || nsPart.endsWith('/') || nsPart.includes('//')
      || nsPart.split('/').some((seg) => seg === '.' || seg === '..');
    if (bad) return { error: 'namespace 格式不对：不含空格、+、#，也不能有连续或首尾 /' };
  }
  return { id, ns: nsPart };
}

// 批15 R-2：后端错误码四分（400 bad-format / 409 no-card / 409 ambiguous /
// ns 非法=400）→ 可读文案；未知错误沿用通用 errorMessage。
// 批16 R-5（T3）：追加第五分 ns-unknown（显式 id@ns 的 Space 不存在/未同步）——
// 文案在前端本地拼（不读后端 detail 字段），与后端码值解耦：文案改版不动作后端。
function sendErrorText(err) {
  const st = err && err.status;
  const info = extractError(err && err.payload);
  const code = info.legacyCode || info.code;
  if (st === 400 && code === 'bad-format') {
    return '收件人格式不对：应为名称或名称@namespace（中英文/数字/-_，≤64 字符）';
  }
  if (code === 'no-card') {
    return '收件人不存在：目标 Space 内没有该席位的 card';
  }
  if (code === 'ambiguous' || code === 'ambiguous_target') {
    return '该 id 在多个 Space 存在，请用 id@namespace 指定';
  }
  // 批16 R-5：hedge 文案（「不存在或尚未同步」覆盖 60s rescan 窗①）——
  // 后端判据读周期快照，新建 Space 未收时也会落此分支，故不做硬断言。
  if (code === 'ns-unknown') {
    return '未在已知 Space 中找到该 namespace（不存在或尚未同步，请稍后重试）';
  }
  if (code === 'broker-disconnected' || code === 'broker_disconnected') {
    return '总线未连接，请稍后重试';
  }
  return info.message || errorMessage(err);
}

async function openCompose({ ns, to = '', replyTo = '', replyMessage = null, seats = null } = {}) {
  if (!ns) return;
  // 批68：显示名优先 seat.name（缺失回退 id）；仅展示，wire 仍用不可变 id。
  const seatLabel = (seat) => {
    if (!seat) return '';
    const name = seat.name;
    return name !== undefined && name !== null && String(name) !== ''
      ? String(name)
      : String(seat.id || '');
  };

  let seatList = Array.isArray(seats) ? seats.slice() : null;
  if (!seatList) {
    try {
      // ⚠️ v0.4.0 A-8 B 段：收件人候选**必须用未聚合的原始行**——
      //   聚合行是合成 id（human-user+webui-gateway），总线上没有这个 card，
      //   选中后端会判 409 no-card（webui_server.py:786）。
      //   ⇒ 展示面（space 右栏 / routes 节点）用 getSeats（已聚合），
      //     候选面用 getRawSeats（原始两行）。
      const data = await api.getRawSeats(ns);
      seatList = Array.isArray(data?.seats) ? data.seats : [];
    } catch (err) {
      toast(`读取席位失败：${errorMessage(err)}`, { kind: 'error' });
      return;
    }
  }
  seatList.sort((a, b) => seatLabel(a).toLowerCase().localeCompare(seatLabel(b).toLowerCase()));

  const seatById = new Map(seatList.map((s) => [s.id, s]));
  const seatByName = new Map(seatList.map((s) => [seatLabel(s), s]));
  const findSeat = (ref) => seatById.get(ref) || seatByName.get(String(ref ?? '')) || null;
  // 批10 R-2（D-6/D-7）：跨 ns 回复预填——发件人不在本 Space 候选时构造
  // 伪席位（id=裸 from，ns=from_ns）。候选 seatList **不注入**伪席位，下拉
  // 仍只列本 Space；wire 层发 to=裸 id + reply_to，后端按 reply_to 反查
  // 原信 from_ns 路由（不发复合串）。
  const replyFromName = replyMessage
    ? (replyMessage.sender_name || replyMessage.from_name || replyMessage.name || '')
    : '';
  const crossNsTarget = (replyMessage && to && replyMessage.from_ns
    && replyMessage.from_ns !== ns && !findSeat(to))
    ? { id: to, name: replyFromName || to, ns: replyMessage.from_ns, cross_ns: true }
    : null;
  let selected = crossNsTarget || (to ? findSeat(to) || null : null);
  // 批10 D-16/D-17-P3-3：目标 ns 显示口径统一为「伪席位 ns > 原信 from_ns >
  // 当前 view ns」。reply_to 清空后（改选本 Space 席位）不再引用 from_ns。
  const targetNsOf = (seat) => (seat && seat.ns)
    || (replyTo && replyMessage && replyMessage.from_ns)
    || ns;
  const replyWasCross = Boolean(crossNsTarget);
  let bodyValue = '';
  let sending = false;
  let confirmKeyHandler = null;

  const errorBox = el('div', { class: 'form-error', hidden: true });
  const setError = (msg) => {
    if (!msg) {
      errorBox.hidden = true;
      errorBox.textContent = '';
    } else {
      errorBox.hidden = false;
      errorBox.textContent = msg;
    }
  };

  const modal = openModal({
    title: replyTo ? '回复邮件' : '写邮件',
    body: el('div'),
    footer: el('div'),
    wide: false,
  });
  const { body: bodyEl, footer: footEl } = modal;

  const renderEdit = () => {
    clear(bodyEl);
    clear(footEl);

    const listId = `recipient-list-${Math.random().toString(16).slice(2, 8)}`;
    const selectedTargetNs = selected ? targetNsOf(selected) : null;
    const recipientInput = el('input', {
      class: 'input',
      type: 'text',
      value: selected
        ? (selectedTargetNs !== ns
          ? `${seatLabel(selected)}@${selectedTargetNs}` : seatLabel(selected))
        : '',
      placeholder: '搜索本 Space 席位，或输入名称@namespace',
      autocomplete: 'off',
      attrs: {
        'aria-label': '收件人',
        role: 'combobox',
        'aria-autocomplete': 'list',
        'aria-expanded': 'false',
        'aria-controls': listId,
      },
    });
    const list = el('ul', {
      class: 'combobox__list',
      hidden: true,
      attrs: { role: 'listbox', id: listId, 'aria-label': '收件人候选' },
    });
    let activeIndex = -1;
    let currentMatches = [];
    let blurTimer = null;
    let quoteTargetEl = null;
    let hintEl = null;
    let detachedReply = false;

    const hideList = () => {
      list.hidden = true;
      recipientInput.setAttribute('aria-expanded', 'false');
      recipientInput.removeAttribute('aria-activedescendant');
    };

    const updateHint = () => {
      if (!hintEl) return;
      const cross = Boolean(selected && selected.cross_ns);
      hintEl.textContent = detachedReply
        ? '已改选本 Space 席位，将按新信发出（不再关联原信）。'
        : (cross
          ? '已自动填入跨 Space 回复对象；也可输入 名称@namespace 直发任意 Space。'
          : '可直接搜索本 Space 席位，或输入 名称@namespace 直发任意 Space（裸名称唯一时自动定位）。');
    };

    const updateQuoteTarget = () => {
      if (quoteTargetEl) {
        const target = selected
          ? `${seatLabel(selected)}@${targetNsOf(selected)}`
          : '未选择';
        quoteTargetEl.textContent = `回复目标：${target}`;
      }
      updateHint();
    };

    const setActive = (index) => {
      if (!currentMatches.length) { activeIndex = -1; return; }
      activeIndex = Math.max(0, Math.min(currentMatches.length - 1, index));
      const items = Array.from(list.querySelectorAll('.combobox__item'));
      items.forEach((item, i) => item.classList.toggle('is-active', i === activeIndex));
      const item = items[activeIndex];
      if (item && item.id) recipientInput.setAttribute('aria-activedescendant', item.id);
      if (item && typeof item.scrollIntoView === 'function') item.scrollIntoView({ block: 'nearest' });
    };

    const selectSeat = (seat) => {
      if (blurTimer) { clearTimeout(blurTimer); blurTimer = null; }
      // 批10 D-16（A 案①）：回复跨 ns 来信时改选本 Space 席位 ⇒ 清空
      // reply_to，按新信发出（避免 to=本地 id + 原信 reply_to 被反查跨 ns
      // 路由造成 409 黑盒）。候选不禁选；hint 明示语义切换。
      if (replyTo && replyWasCross) {
        replyTo = '';
        detachedReply = true;
      }
      selected = seat;
      recipientInput.value = seatLabel(seat);
      activeIndex = -1;
      hideList();
      updateQuoteTarget();
    };

    const renderList = () => {
      const raw = recipientInput.value.trim();
      // 跨 ns 预填显示 `<label>@<from_ns>`：聚焦/点击时按空查询展示本 Space
      // 全部候选（不做子串过滤，否则该显示串永远匹配不到本地 id）。
      const crossDisplay = Boolean(selected && selected.cross_ns
        && (raw === `${seatLabel(selected)}@${selected.ns}`
          || raw === `${selected.id}@${selected.ns}`));
      const q = crossDisplay ? '' : raw.toLowerCase();
      // 批15 R-2：输入 id@ns 时按 id 段过滤候选（否则复合串永远匹配不到）。
      const needle = q.includes('@') ? q.split('@')[0] : q;
      currentMatches = seatList
        .filter((s) => !needle
          || seatLabel(s).toLowerCase().includes(needle)
          || String(s.id).toLowerCase().includes(needle))
        .slice(0, 30);
      clear(list);
      activeIndex = -1;
      if (!currentMatches.length) {
        list.appendChild(el('li', { class: 'combobox__empty', attrs: { role: 'presentation' }, text: '没有匹配的席位——可输入名称@namespace 直发' }));
      } else {
        currentMatches.forEach((s, idx) => {
          const item = el('li', {
            class: `combobox__item${selected && selected.id === s.id ? ' is-active' : ''}`,
            attrs: {
              role: 'option',
              id: `${listId}-${idx}`,
              'aria-selected': String(Boolean(selected && selected.id === s.id)),
              'aria-posinset': String(idx + 1),
              'aria-setsize': String(currentMatches.length),
            },
            onClick: () => selectSeat(s),
            onMouseenter: () => setActive(idx),
          },
          el('span', { class: 'mono', text: seatLabel(s) }),
          kindBadge(s.kind || 'ai'),
          s.worktree ? el('span', { class: 'muted', text: s.worktree }) : null,
          );
          list.appendChild(item);
        });
      }
      list.hidden = false;
      recipientInput.setAttribute('aria-expanded', 'true');
      updateQuoteTarget();
    };

    recipientInput.addEventListener('input', () => {
      selected = null;
      renderList();
    });
    recipientInput.addEventListener('focus', () => {
      if (blurTimer) { clearTimeout(blurTimer); blurTimer = null; }
      renderList();
    });
    // #18：选中/收起后输入框仍持有焦点，点击也要重新唤出候选
    recipientInput.addEventListener('click', () => {
      if (blurTimer) { clearTimeout(blurTimer); blurTimer = null; }
      if (list.hidden) renderList();
    });
    recipientInput.addEventListener('blur', () => {
      if (blurTimer) clearTimeout(blurTimer);
      blurTimer = window.setTimeout(() => { blurTimer = null; hideList(); }, 120);
    });
    recipientInput.addEventListener('keydown', (ev) => {
      if (ev.key === 'Escape') { hideList(); return; }
      if (ev.key === 'ArrowDown' || ev.key === 'ArrowUp') {
        ev.preventDefault();
        if (list.hidden) renderList();
        if (!currentMatches.length) return;
        const dir = ev.key === 'ArrowDown' ? 1 : -1;
        const next = activeIndex < 0
          ? (dir > 0 ? 0 : currentMatches.length - 1)
          : (activeIndex + dir + currentMatches.length) % currentMatches.length;
        setActive(next);
        return;
      }
      if (ev.key === 'Enter') {
        if (!list.hidden && activeIndex >= 0) {
          ev.preventDefault();
          selectSeat(currentMatches[activeIndex]);
          return;
        }
        // 批15 R-2：候选无 active 项时按输入自由寻址（id / id@namespace）。
        if (recipientInput.value.trim()) {
          ev.preventDefault();
          goConfirm();
        }
      }
    });

    const bodyInput = el('textarea', {
      class: 'textarea',
      placeholder: '正文（纯文本；Enter 换行，Ctrl+Enter 下一步）',
      value: bodyValue,
      attrs: { 'aria-label': '正文' },
    });
    bodyInput.addEventListener('input', () => { bodyValue = bodyInput.value; });

    const quote = replyMessage
      ? el('div', { class: 'msg__quote msg__quote--target' },
        el('div', { class: 'msg__quote-line', text: `引用 ${fromLabel(replyMessage, ns)}：${firstLine(replyMessage.body, 70)}` }),
        el('div', { class: 'msg__quote-target muted', text: '' }))
      : (replyTo ? el('div', { class: 'msg__quote', text: `回复消息 ${String(replyTo).slice(0, 8)}` }) : null);
    if (quote) quoteTargetEl = quote.querySelector('.msg__quote-target');

    hintEl = el('div', { class: 'form-field__hint', text: '' });
    bodyEl.appendChild(el('div', { class: 'form-field' },
      el('label', { class: 'form-field__label', text: '收件人' }),
      el('div', { class: 'combobox' }, recipientInput, list),
      hintEl,
    ));
    if (quote) {
      bodyEl.appendChild(el('div', { class: 'form-field' },
        el('label', { class: 'form-field__label', text: '引用' }), quote));
    }
    bodyEl.appendChild(el('div', { class: 'form-field' },
      el('label', { class: 'form-field__label', text: '正文' }), bodyInput));
    bodyEl.appendChild(errorBox);
    setError('');
    updateQuoteTarget();

    const nextBtn = el('button', {
      class: 'btn btn--primary',
      type: 'button',
      text: '下一步',
      onClick: () => goConfirm(),
    });
    footEl.appendChild(el('button', {
      class: 'btn btn--ghost', type: 'button', text: '取消', onClick: () => modal.close(),
    }));
    footEl.appendChild(nextBtn);

    bodyInput.addEventListener('keydown', (ev) => {
      if (ev.key === 'Enter' && (ev.ctrlKey || ev.metaKey)) {
        ev.preventDefault();
        // #1：阻止同一事件继续冒泡到确认步监听器（否则会直接发送、跳过二次确认）
        ev.stopPropagation();
        goConfirm();
      }
    });

    const goConfirm = () => {
      setError('');
      // 批10 R-2：跨 ns 伪席位（selected.cross_ns）在此放行；批15 R-2：
      // 未选中候选但输入框有值时按自由寻址解析（id / id@namespace）。
      const raw = recipientInput.value.trim();
      let target = selected;
      if (!target && raw) {
        const parsed = parseRecipient(raw);
        if (parsed.error) {
          setError(parsed.error);
          recipientInput.focus();
          return;
        }
        target = parsed.ns === null
          ? { id: parsed.id, free: true }
          : { id: parsed.id, ns: parsed.ns,
              cross_ns: parsed.ns !== ns, free: true };
        // 改址即脱离原回复（否则后端 reply_to 优先会把信送回原发件人）。
        if (replyTo) {
          replyTo = '';
          detachedReply = true;
        }
        selected = target;
      }
      if (!target) {
        setError('请选择收件人，或输入名称 / 名称@namespace');
        recipientInput.focus();
        return;
      }
      if (!bodyInput.value.trim()) {
        setError('正文不能为空');
        bodyInput.focus();
        return;
      }
      bodyValue = bodyInput.value;
      renderConfirm(target);
    };

    window.setTimeout(() => { bodyInput.focus(); }, 0);
  };

  const renderConfirm = (seat) => {
    clear(bodyEl);
    clear(footEl);

    const bodyPreview = bodyValue.length > 240 ? bodyValue.slice(0, 240) + '…' : bodyValue;
    // 批10 D-17-P3-3：与回复目标/输入框同源——伪席位 ns > 原信 from_ns >
    // 当前 view ns；D-16 清空 reply_to 后不再引用 from_ns。
    const targetNs = targetNsOf(seat);
    const senderLabel = senderIdentityLabel(ns);
    const targetLabel = targetNs !== ns
      ? `${seatLabel(seat)}@${targetNs}` : seatLabel(seat);
    const card = el('div', { class: 'confirm-box' },
      el('div', { class: 'confirm-box__row' },
        el('span', { class: 'confirm-box__label', text: '收件人' }),
        el('span', { class: 'confirm-box__value', text: targetLabel })),
      seat.worktree ? el('div', { class: 'confirm-box__row' },
        el('span', { class: 'confirm-box__label', text: '工作副本' }),
        el('span', { class: 'confirm-box__value', text: seat.worktree })) : null,
      el('div', { class: 'confirm-box__row' },
        el('span', { class: 'confirm-box__label', text: '身份' }),
        el('span', { class: 'confirm-box__value' },
          // D-17-P3-2：伪席位徽标中性「跨 Space」（不拉新端点，kind 失真不修）
          seat.cross_ns
            ? el('span', { class: 'badge badge--ghost', text: '跨 Space' })
            : kindBadge(seat.kind || 'ai'),
          ' ', seatLabel(seat) || (seat.cross_ns ? seat.id : ''))),
      el('div', { class: 'confirm-box__row' },
        el('span', { class: 'confirm-box__label', text: '发信身份' }),
        el('span', { class: 'confirm-box__value mono', text: senderLabel })),
      replyTo ? el('div', { class: 'confirm-box__row' },
        el('span', { class: 'confirm-box__label', text: '回复' }),
        el('span', { class: 'confirm-box__value mono', text: String(replyTo).slice(0, 8) })) : null,
      el('div', { class: 'confirm-box__body', text: bodyPreview }),
    );

    // D-17-P3-1：hint 随 senderIdentityLabel 动态（legacy=human-user@ns，
    // b9=webui-gateway@public），不再写死「网关身份」。
    bodyEl.appendChild(el('div', { class: 'hint',
      text: `请确认收件人与正文。发送后将进入 ${senderLabel} 的待回执记账。` }));
    bodyEl.appendChild(el('div', { class: 'divider' }));
    bodyEl.appendChild(card);
    bodyEl.appendChild(errorBox);
    setError('');

    const backBtn = el('button', {
      class: 'btn btn--ghost', type: 'button', text: '返回修改',
      onClick: () => renderEdit(),
    });
    const sendBtn = el('button', {
      class: 'btn btn--primary', type: 'button', text: '确认发送',
      onClick: () => doSend(sendBtn),
    });
    footEl.appendChild(backBtn);
    footEl.appendChild(sendBtn);

    if (confirmKeyHandler) bodyEl.removeEventListener('keydown', confirmKeyHandler);
    confirmKeyHandler = (ev) => {
      if (ev.key === 'Enter' && (ev.ctrlKey || ev.metaKey)) {
        ev.preventDefault();
        doSend(sendBtn);
      }
    };
    bodyEl.addEventListener('keydown', confirmKeyHandler);
    window.setTimeout(() => { sendBtn.focus(); }, 0);
  };

  const doSend = async (btn) => {
    if (sending) return;
    if (!selected) return;
    sending = true;
    btn.disabled = true;
    btn.textContent = '发送中…';
    setError('');
    const localId = `local-${Date.now()}-${Math.random().toString(16).slice(2, 8)}`;
    // 批15 R-2：显式自由寻址（id@namespace）把复合串发给后端（跳唯一性猜步）；
    // 既有 cross_ns 回复伪席位仍发裸 id + reply_to（批10 契约不变）。
    const wireTo = (selected.free && selected.ns)
      ? `${selected.id}@${selected.ns}`
      : selected.id;
    if (typeof ctx.onComposeSending === 'function') {
      ctx.onComposeSending({ ns, to: selected.id, body: bodyValue, reply_to: replyTo || null, localId });
    }
    try {
      const result = await api.sendMessage({
        ns,
        to: wireTo,
        body: bodyValue,
        reply_to: replyTo || undefined,
      });
      const msgId = result && result.msg_id;
      toast(`已发送 ${msgId ? String(msgId).slice(0, 8) : ''}`);
      modal.close();
      if (typeof ctx.onComposeSent === 'function') {
        ctx.onComposeSent({ ns, msgId, to: selected.id, body: bodyValue, reply_to: replyTo || null, localId });
      }
    } catch (err) {
      if (typeof ctx.onComposeFailed === 'function') ctx.onComposeFailed({ ns, localId });
      setError(`发送失败：${sendErrorText(err)}`);
      btn.disabled = false;
      btn.textContent = '确认发送';
      sending = false;
    }
  };

  renderEdit();
}

export { openCompose };
