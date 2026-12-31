// pages/space_composer.js —— Space 页唯一固定发信栏（v1.0.1 / 形态②）
//
// 产品设计（人裁 2026-12-10 拍板）：
//   · **底部唯一**发信栏，左侧紧凑切换 `群聊` ⇄ `私聊`（不占整行大横幅）；
//   · 群聊态：无收件人框，直接打字；工具区 `静默`、`追回票`（默认关）、`发送`；
//   · 私聊态：仅多一行紧凑 `收件人` 输入（多目标逗号分隔）；`追回票` 默认开（is-active）；
//   · 点流内「引用」⇒ 设 reply_to 并自动切到对应通道（私聊还预填对方 id）；
//   · 透传 wake × track 到 `/api/send` 与 `/api/group/send`；零 HTML 字符串注入。

import { api } from '../api.js';
import { el, toast } from '../ui.js';
import { parseRecipients, sendErrorText } from './space_dm.js';
import { isSelf } from './im_stream.js';

const MAX_INPUT_H = 132;

/**
 * 创建唯一发信栏。
 * @param {{ns:string, onSent:Function}} opts
 * @returns {{root:HTMLElement, setReply:Function, clearReply:Function,
 *            focusPeer:Function, setChannel:Function, getChannel:Function,
 *            destroy:Function}}
 */
export function createComposer({ ns, room = 'default', onSent, getSeats } = {}) {
  let channel = 'group';        // group | dm
  const chanState = {
    group: { wakeOff: false, trackOn: false },
    dm: { wakeOff: false, trackOn: true },
  };
  let replyTo = null;
  let sending = false;

  // ---------- 通道切换（紧凑） ----------
  const chanGroupBtn = el('button', {
    class: 'composer-chan__btn is-active', type: 'button', text: '群聊',
    attrs: { 'aria-pressed': 'true' },
    onClick: () => setChannel('group'),
  });
  const chanDmBtn = el('button', {
    class: 'composer-chan__btn', type: 'button', text: '私聊',
    attrs: { 'aria-pressed': 'false' },
    onClick: () => setChannel('dm'),
  });
  const chanSwitch = el('div', {
    class: 'composer-chan', attrs: { role: 'group', 'aria-label': '发信通道' },
  }, chanGroupBtn, chanDmBtn);

  // ---------- 引用条 ----------
  const replyText = el('span', { class: 'group-composer__reply-text', text: '' });
  const replyClose = el('button', {
    class: 'group-composer__reply-close', type: 'button', text: '✕',
    attrs: { 'aria-label': '取消引用' },
    onClick: () => clearReply(),
  });
  const replyBar = el('div', { class: 'group-composer__reply', hidden: true },
    replyText, replyClose);

  // ---------- 收件人（仅私聊态） ----------
  const toInput = el('input', {
    class: 'composer-to',
    attrs: {
      type: 'text',
      placeholder: '收件人 id，多目标逗号分隔',
      'aria-label': '收件人',
    },
  });
  const toRow = el('div', { class: 'composer-to-row', hidden: true }, toInput);

  // 批35 3f（V-3-5）：用户手改收件人 ⇒ 立即脱离原回复（清 reply_to）——
  // 否则后端 `_resolve_target_ns` 的 reply_to 优先分支会把信按原信 from_ns
  // 路由回原发件人（轻则 409 no-card，重则误投他 ns 同名席）。
  // setReply 程序内直接赋 value，不触发原生 input 事件，不会误清刚设的引用条。
  toInput.addEventListener('input', () => {
    if (replyTo) clearReply();
  });

  // ---------- 输入与工具 ----------
  const textarea = el('textarea', {
    class: 'group-composer__input',
    attrs: {
      rows: '1',
      placeholder: '发消息，@ 可提及…',
      'aria-label': '消息输入框',
    },
  });
  const atBtn = el('button', {
    class: 'group-composer__at', type: 'button', text: '@',
    attrs: { 'aria-label': '插入 @' },
    onClick: () => insertAt(),
  });
  const wakeBtn = el('button', {
    class: 'group-composer__toggle', type: 'button', text: '静默',
    attrs: { 'aria-pressed': 'false', title: '静默发送：不唤醒收端（wake=false）' },
    onClick: () => setWake(!chanState[channel].wakeOff),
  });
  const trackBtn = el('button', {
    class: 'group-composer__toggle', type: 'button', text: '追回票',
    attrs: { 'aria-pressed': 'false', title: '追回票：首封回信即核销（track=true）' },
    onClick: () => setTrack(!chanState[channel].trackOn),
  });
  const sendBtn = el('button', {
    class: 'group-composer__send', type: 'button', text: '发送',
    onClick: () => submit(),
  });
  const tools = el('div', { class: 'group-composer__tools' }, atBtn, wakeBtn, trackBtn);
  const topRow = el('div', { class: 'group-composer__top' }, chanSwitch, tools);
  const box = el('div', { class: 'group-composer__box' }, textarea, sendBtn);

  // ---------- @ 提及浮层（v1.0.0 既有交互，v1.0.1 保留） ----------
  const menuEl = el('div', {
    class: 'group-composer__menu', id: 'group-mention-menu', hidden: true,
    attrs: { role: 'listbox', 'aria-label': '提及席位' },
  });
  let mentionOpen = false;
  let mentionItems = [];
  let mentionIndex = -1;
  let mentionStart = -1;

  function seatEntries() {
    const seats = (typeof getSeats === 'function' ? getSeats() : []) || [];
    const out = [];
    const seen = new Set();
    for (const s of seats) {
      const id = String(s && s.id ? s.id : '');
      if (!id || seen.has(id)) continue;
      seen.add(id);
      const name = String(s && s.name ? s.name : '').trim();
      out.push({ id, name: name || id });
    }
    out.sort((a, b) => a.name.localeCompare(b.name) || a.id.localeCompare(b.id));
    return out;
  }

  function buildMentionItems(prefix) {
    const q = String(prefix || '').toLowerCase();
    const items = seatEntries()
      .filter(({ id, name }) => name.toLowerCase().startsWith(q) || id.toLowerCase().startsWith(q))
      .map(({ id, name }) => ({ id, label: name, all: false }));
    if ('all'.startsWith(q)) items.push({ id: 'all', label: 'all', all: true });
    return items;
  }

  function renderMentionMenu() {
    while (menuEl.firstChild) menuEl.removeChild(menuEl.firstChild);
    if (!mentionItems.length) {
      menuEl.hidden = true;
      textarea.setAttribute('aria-expanded', 'false');
      mentionOpen = false;
      return;
    }
    mentionItems.forEach((item, idx) => {
      const btn = el('button', {
        class: `group-mention-item${item.all ? ' group-mention-item--all' : ''}`
          + `${idx === mentionIndex ? ' is-active' : ''}`,
        type: 'button',
        attrs: { role: 'option', 'aria-selected': String(idx === mentionIndex) },
        onClick: () => selectMention(item.label || item.id),
      },
      el('span', { class: 'mono', text: `@${item.label || item.id}` }),
      el('span', {
        class: 'group-mention-item__meta',
        text: item.all ? '全体席位' : '',
      }));
      menuEl.appendChild(btn);
    });
    menuEl.hidden = false;
    textarea.setAttribute('aria-expanded', 'true');
  }

  function openMention(start, prefix) {
    mentionStart = start;
    mentionItems = buildMentionItems(prefix);
    mentionIndex = mentionItems.length ? 0 : -1;
    mentionOpen = mentionItems.length > 0;
    renderMentionMenu();
  }

  function closeMention() {
    mentionOpen = false;
    mentionItems = [];
    mentionIndex = -1;
    menuEl.hidden = true;
    textarea.setAttribute('aria-expanded', 'false');
  }

  function selectMention(label) {
    if (!mentionOpen) return;
    const caret = textarea.selectionStart ?? textarea.value.length;
    const value = textarea.value;
    const token = `@${label} `;
    textarea.value = value.slice(0, mentionStart) + token + value.slice(caret);
    const pos = mentionStart + token.length;
    textarea.setSelectionRange(pos, pos);
    closeMention();
    autosize();
    textarea.focus();
  }

  function detectMention() {
    // 批34 4g（V-4-7）：私聊态无群提及语义，键入/点击 @ 一律不弹浮层。
    if (channel === 'dm') { closeMention(); return; }
    const caret = textarea.selectionStart ?? textarea.value.length;
    const before = textarea.value.slice(0, caret);
    const m = before.match(/@([\u3400-\u9fffA-Za-z0-9._-]{0,63})$/);
    if (!m) { closeMention(); return; }
    const at = caret - m[0].length;
    if (at > 0 && /[A-Za-z0-9\u3400-\u9fff._%+-]/.test(textarea.value[at - 1])) {
      closeMention();
      return;
    }
    openMention(at, m[1]);
  }

  const root = el('div', { class: 'group-composer composer' },
    replyBar, topRow, toRow, menuEl, box);

  // ---------- 状态切换 ----------
  function setChannel(next) {
    channel = next === 'dm' ? 'dm' : 'group';
    const isDm = channel === 'dm';
    chanGroupBtn.classList.toggle('is-active', !isDm);
    chanGroupBtn.setAttribute('aria-pressed', String(!isDm));
    chanDmBtn.classList.toggle('is-active', isDm);
    chanDmBtn.setAttribute('aria-pressed', String(isDm));
    toRow.hidden = !isDm;
    // 批34 4g（V-4-7）：私聊态隐藏并禁用 @ 按钮（CSS [hidden] 兜底占位宽 0）。
    atBtn.hidden = isDm;
    atBtn.disabled = isDm;
    const s = chanState[channel];
    setWake(s.wakeOff);
    setTrack(s.trackOn);
    textarea.setAttribute(
      'placeholder',
      isDm ? '发私信…' : '发消息，@ 可提及…');
    closeMention();
    if (isDm) toInput.focus();
    else textarea.focus();
  }

  function setWake(v) {
    const s = chanState[channel];
    s.wakeOff = Boolean(v);
    wakeBtn.setAttribute('aria-pressed', String(s.wakeOff));
    wakeBtn.classList.toggle('is-active', s.wakeOff);
  }

  function setTrack(v) {
    const s = chanState[channel];
    s.trackOn = Boolean(v);
    trackBtn.setAttribute('aria-pressed', String(s.trackOn));
    trackBtn.classList.toggle('is-active', s.trackOn);
  }

  function setReply(row) {
    const mid = String(row?.msg_id || '');
    if (!mid) return;
    replyTo = mid;
    const isDm = row._channel === 'dm';
    replyText.textContent = `引用 #${mid.slice(0, 8)} · ${isDm ? '私聊' : '群聊'}`;
    replyBar.hidden = false;
    // 自动切到对应通道；私聊还预填对方 id
    setChannel(isDm ? 'dm' : 'group');
    if (isDm) {
      const peer = isSelf(row) ? String(row.to || '') : String(row.from || '');
      if (peer) toInput.value = peer;
    }
  }

  function clearReply() {
    replyTo = null;
    replyBar.hidden = true;
    replyText.textContent = '';
  }

  function insertAt() {
    if (mentionOpen) { closeMention(); return; }
    const caret = textarea.selectionStart ?? textarea.value.length;
    textarea.value = textarea.value.slice(0, caret) + '@' + textarea.value.slice(caret);
    const pos = caret + 1;
    textarea.setSelectionRange(pos, pos);
    textarea.focus();
    autosize();
    openMention(caret, '');
  }

  function autosize() {
    textarea.style.height = 'auto';
    const h = Math.min(MAX_INPUT_H, Math.max(38, textarea.scrollHeight));
    textarea.style.height = `${h}px`;
    textarea.style.overflowY = textarea.scrollHeight > MAX_INPUT_H ? 'auto' : 'hidden';
  }
  textarea.addEventListener('input', () => { autosize(); detectMention(); });
  textarea.addEventListener('click', () => detectMention());
  textarea.addEventListener('keydown', (ev) => {
    if (ev.key === 'Enter' && (ev.ctrlKey || ev.metaKey)) {
      ev.preventDefault();
      ev.stopPropagation();
      submit();
      return;
    }
    if (!mentionOpen) return;
    if (ev.key === 'ArrowDown' || ev.key === 'ArrowUp') {
      ev.preventDefault();
      if (!mentionItems.length) return;
      const dir = ev.key === 'ArrowDown' ? 1 : -1;
      mentionIndex = (mentionIndex + dir + mentionItems.length) % mentionItems.length;
      renderMentionMenu();
      return;
    }
    if (ev.key === 'Enter' || ev.key === 'Tab') {
      if (mentionIndex >= 0) {
        ev.preventDefault();
        const item = mentionItems[mentionIndex];
        selectMention(item.label || item.id);
      }
      return;
    }
    if (ev.key === 'Escape') { ev.preventDefault(); closeMention(); }
  });

  async function submit() {
    if (sending) return;
    const body = String(textarea.value || '').trim();
    if (!body) { toast('正文不能为空', { kind: 'error' }); return; }
    const st = chanState[channel];

    if (channel === 'group') {
      sending = true;
      sendBtn.disabled = true;
      sendBtn.textContent = '发送中…';
      try {
        const res = await api.sendGroupMessage({
          ns, room, body,
          reply_to: replyTo || undefined,
          wake: st.wakeOff ? false : undefined,
          track: st.trackOn ? true : undefined,
        });
        textarea.value = '';
        clearReply();
        autosize();
        if (typeof onSent === 'function') onSent({ channel: 'group', res });
      } catch (err) {
        toast(`发言失败：${sendErrorText(err)}`, { kind: 'error' });
      } finally {
        sending = false;
        sendBtn.disabled = false;
        sendBtn.textContent = '发送';
      }
      return;
    }

    // 私聊：多目标复用单发内核循环
    const parsed = parseRecipients(toInput.value);
    if (parsed.error) { toast(parsed.error, { kind: 'error' }); return; }
    sending = true;
    sendBtn.disabled = true;
    sendBtn.textContent = '发送中…';
    const sent = [];
    const sentTargets = [];
    let currentTarget = '';
    try {
      for (const target of parsed.targets) {
        currentTarget = target;
        const res = await api.sendMessage({
          ns, to: target, body,
          reply_to: replyTo || undefined,
          wake: st.wakeOff ? false : undefined,
          track: st.trackOn ? true : false,
        });
        if (res && res.msg_id) sent.push(res.msg_id);
        // 批35 3e（V-3-4）：只要未抛异常即计为已送达（不以 msg_id 有无为准），
        // 防服务端 200 但缺 msg_id 时把真成功目标放回待发集合造成重发。
        sentTargets.push(target);
      }
      textarea.value = '';
      clearReply();
      autosize();
      if (typeof onSent === 'function') {
        onSent({ channel: 'dm', msgIds: sent, targets: parsed.targets });
      }
      toast(parsed.targets.length > 1
        ? `已发送至 ${parsed.targets.length} 个目标` : '已发送', { kind: 'info' });
    } catch (err) {
      // 批34 4c（V-4-3）+ 批35 3e（V-3-4）：部分成功必须报「已发 k/N，失败：target」、
      // 不清空正文，并把收件人框收敛为「失败目标 + 未尝试目标」——剔除已成功目标，
      // 防人工直接再点发送时对已成功席位重复发信；replyTo 保留供重试。
      if (sentTargets.length > 0) {
        if (typeof onSent === 'function') {
          onSent({ channel: 'dm', msgIds: sent, targets: sentTargets });
        }
        toast(`已发 ${sentTargets.length}/${parsed.targets.length}，`
          + `失败：${currentTarget}（${sendErrorText(err)}）`, { kind: 'error' });
        toInput.value = parsed.targets
          .filter((t) => !sentTargets.includes(t)).join(', ');
      } else {
        toast(`发送失败：${sendErrorText(err)}`, { kind: 'error' });
      }
    } finally {
      sending = false;
      sendBtn.disabled = false;
      sendBtn.textContent = '发送';
    }
  }

  return {
    root,
    setReply,
    clearReply,
    focusPeer(peer) {
      setChannel('dm');
      if (peer) toInput.value = String(peer);
      textarea.focus();
    },
    setChannel,
    getChannel() { return channel; },
    destroy() { /* 无外部订阅 */ },
  };
}
