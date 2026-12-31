// pages/space_seat_modal.js —— 批68 T2：Space 内就地新建/编辑席位极简弹窗。
// 新建只收「名称」「说明」+ 广播开关（不可变 id 由后端分配）；
// 编辑改名统一随 editSeat 提交 name（后端走 rename 事务）；说明与广播同走 editSeat。
import { api, extractError } from '../api.js';
import { el, openModal, toast, errorMessage } from '../ui.js';
import { state } from '../runtime.js';
import { effectiveBroadcast } from './space_render.js';

function authDisabled() {
  const auth = state && state.health && state.health.auth;
  return Boolean(auth && auth.enabled === false);
}

function explainSeatError(e, action = '') {
  const s = e && e.status;
  const info = extractError(e && e.payload);
  const c = info.legacyCode || info.code;
  const detail = (info.details && typeof info.details.detail === 'string') ? info.details.detail : '';
  if (s === 401) {
    if (authDisabled() && c === 'admin_auth_required') {
      return '需启用管理凭据（Admin Token）方可改名';
    }
    return '需要登录：请先完成管理凭据注入（弹窗后自动重载）';
  }
  if (c === 'reserved_seat' || c === 'human-user-protected') {
    return '保留席位受保护（webui-gateway / human-user 不可创建/编辑）';
  }
  if (s === 403) return 'CSRF/跨源拒绝：请刷新页面后重试（403）';
  if (c === 'space_not_found') return '空间不存在或不在可见面板（404 space_not_found）';
  if (c === 'seat_not_found') return '席位不存在，请刷新列表（404 seat_not_found）';
  if (c === 'seat_exists') return '席位 ID 已存在（含已归档或仅登记席位）';
  if (s === 409 || c === 'conflict' || c === 'name_conflict' || c === 'name_taken'
      || c === 'semantic_conflict') {
    return '名称冲突：同空间已存在同名席位，或名称与现有不可变 ID 冲突（409）';
  }
  if (/invalid[-_]?name/i.test(c)) return '名称不合法：中英文/数字/-_，1..64 字符';
  if (c === 'seat_archived') return '已归档席位不可编辑：请先在 Space 页复位';
  if (c === 'seat_online') return '席位在线：请先停止该席位待其离线后再操作';
  if (c === 'broker_disconnected' || c === 'broker-disconnected') return 'broker 未连接：未写入任何数据（503）';
  if (c === 'publish_failed' || c === 'publish-failed') return '名片 retained 发布失败：未写入任何数据（503）';
  if (s === 500) return '写入失败：已回滚 card 与广播登记（500）';
  if (s === 400 || s === 422) {
    if (/name/i.test(detail) || /name/i.test(c)) return '名称不合法：中英文/数字/-_，1..64 字符';
    return detail ? `参数不合法：${detail}` : `参数不合法（${s}${c ? ` ${c}` : ''}）`;
  }
  if (s === 503) return '服务暂不可用（503）';
  return info.message || errorMessage(e) || `${action}失败`;
}

function inputField(field, label, value, maxLen, placeholder = label) {
  const node = el('input', {
    class: 'confirm-box__value', type: 'text', dataset: { field },
    attrs: { 'aria-label': label, maxlength: String(maxLen), placeholder },
    style: 'width:100%',
  });
  node.value = String(value || '');
  return node;
}

function broadcastCheckbox(checked) {
  const cb = el('input', {
    type: 'checkbox', dataset: { field: 'mcp-broadcast' },
    attrs: { 'aria-label': '允许跨空间广播' },
  });
  cb.checked = Boolean(checked);
  return cb;
}

export function openCreateSeatModal({ ns, spaceName, onDone } = {}) {
  let busy = false;
  const nsIn = inputField('ns', '当前空间', spaceName || ns, 128);
  nsIn.disabled = true;
  const nameIn = inputField('name', '名称（必填，≤64）', '', 64, '席位名称（支持中文/大小写/数字/-_）');
  const descIn = inputField('description', '说明（可选，≤512）', '', 512, '说明');
  const bcastCb = broadcastCheckbox(false);
  const errBox = el('div', { class: 'form-error', hidden: true, attrs: { role: 'alert' } });
  const showErr = (text) => { errBox.hidden = false; errBox.textContent = text; };
  const submit = el('button', {
    class: 'btn btn--primary', type: 'button', text: '创建席位',
    attrs: { 'data-action': 'seat-create-submit' },
    onClick: async () => {
      if (busy) return;
      const name = String(nameIn.value || '').trim();
      if (!name) { showErr('请填写席位名称'); return; }
      busy = true;
      errBox.hidden = true;
      try {
        const payload = {
          ns,
          name,
          description: String(descIn.value || '').trim(),
          mcp_allow: true,
          mcp_broadcast: Boolean(bcastCb.checked),
        };
        const data = await api.createSeat(payload);
        busy = false;
        toast('创建席位成功');
        modal.close();
        if (typeof onDone === 'function') onDone(data);
      } catch (e) {
        busy = false;
        const text = explainSeatError(e, '创建席位');
        showErr(text);
        toast(text, { kind: 'error' });
      }
    },
  });
  const modal = openModal({
    title: `新建席位 · ${spaceName || ns}`, wide: true,
    body: el('div', { class: 'confirm-box' },
      el('p', { class: 'hint', text: '名称支持中文、大小写、数字、- 与 _（≤64）；系统自动分配不可变 ID。' }),
      nsIn, nameIn, descIn,
      el('label', { class: 'hint' }, bcastCb, ' 允许跨空间广播'),
      errBox),
    footer: [
      el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => modal.close() }),
      submit,
    ],
  });
  if (modal.root && modal.root.dataset) modal.root.dataset.seatModal = 'create';
  setTimeout(() => nameIn.focus(), 30);
}

export function openEditSeatModal({ ns, spaceName, seat, onDone } = {}) {
  if (!seat || !seat.id) return;
  let busy = false;
  const c = seat.card || {};
  const originalName = String(seat.name || c.name || seat.id || '');
  const nameIn = inputField('name', '名称（必填，≤64）', originalName, 64, '席位名称');
  const descIn = inputField('description', '说明（可选，≤512）',
    seat.description || c.description || '', 512, '说明');
  const bcastCb = broadcastCheckbox(effectiveBroadcast(seat));
  const errBox = el('div', { class: 'form-error', hidden: true, attrs: { role: 'alert' } });
  const showErr = (text) => { errBox.hidden = false; errBox.textContent = text; };
  const submit = el('button', {
    class: 'btn btn--primary', type: 'button', text: '保存',
    attrs: { 'data-action': 'seat-edit-submit' },
    onClick: async () => {
      if (busy) return;
      const nextName = String(nameIn.value || '').trim();
      if (!nextName) { showErr('请填写席位名称'); return; }
      busy = true;
      errBox.hidden = true;
      try {
        const payload = {
          description: String(descIn.value || '').trim(),
          mcp_broadcast: Boolean(bcastCb.checked),
        };
        if (nextName !== originalName) payload.name = nextName;
        const data = await api.editSeat(ns, seat.id, payload);
        busy = false;
        toast('保存席位成功');
        if (data && data.warning === 'online_seat_heartbeat_overwrite') {
          toast('提示：在线席位的心跳可能覆盖名片（online_seat_heartbeat_overwrite）', { kind: 'info' });
        }
        modal.close();
        if (typeof onDone === 'function') onDone(data);
      } catch (e) {
        busy = false;
        const text = explainSeatError(e, '保存席位');
        showErr(text);
        toast(text, { kind: 'error' });
      }
    },
  });
  const modal = openModal({
    title: `编辑席位 · ${originalName} @ ${spaceName || ns}`, wide: true,
    body: el('div', { class: 'confirm-box' },
      el('p', { class: 'hint', text: '可修改名称、说明与跨空间广播；运行态字段保持原样。' }),
      nameIn, descIn,
      el('label', { class: 'hint' }, bcastCb, ' 允许跨空间广播'),
      errBox),
    footer: [
      el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => modal.close() }),
      submit,
    ],
  });
  if (modal.root && modal.root.dataset) modal.root.dataset.seatModal = 'edit';
  setTimeout(() => nameIn.focus(), 30);
}
