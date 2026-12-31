// pages/manage_mcp.js —— 批39 R-1：Remote MCP 机器准入卡（#/manage 常驻实例）
//
// 契约 A（spec §三）：GET /api/admin/mcp/overview 快照 + 5 个写端点。
// 写操作直接消费响应 snapshot，不发二次 GET；一次性明文只在弹窗闭包里存活。
// 安全：全 textContent；不拼 HTML 字符串；401/403 文案分离并带 data-error-kind。

import { api, extractError } from '../api.js';
import { CACHE_KEYS, swrCache } from '../cache.js';
import { el, clear, openModal, toast, copyText, errorMessage } from '../ui.js';

const MACHINE_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;

function kindOf(e) {
  const s = e && e.status;
  if (s === 401) return '401';
  if (s === 403) return '403';
  if (s === 404) return '404';
  if (s === 409) return '409';
  if (s === 422) return '422';
  if (s === 503) return '503';
  return 'network';
}

function explain(e, action) {
  const s = e && e.status;
  const info = extractError(e && e.payload);
  const c = info.legacyCode || info.code;
  if (s === 401) return '需要登录：请先完成管理凭据注入（弹窗后自动重载）';
  if (s === 403) return 'CSRF/跨源拒绝：请刷新页面后重试';
  if (c === 'pending-gone') return '该待准入项已过期或已被处理，请刷新列表';
  if (c === 'machine-unknown' || c === 'not-found') return '机器不存在，请刷新列表';
  if (c === 'machine-exists') return '同名机器已存在（大小写不敏感）；如需换钥请用「轮换」';
  if (c === 'tokens-corrupt') return '凭据表损坏：请人工修复后重试（未覆盖原文件）';
  if (c === 'bad-machine') return '机器名不合法：需 [A-Za-z0-9][A-Za-z0-9._-]{0,63}';
  if (c === 'tokens-locked') return '凭据表被占用，请稍后重试（未改名）';
  if (c === 'write-failed') return '写入失败：请刷新后重试（未覆盖原文件）';
  if (s === 404) return '目标资源不存在（404）';
  if (s === 500) return info.message || '写入失败：请刷新后重试（未覆盖原文件）';
  return errorMessage(e) || `${action}失败`;
}

function endpoint() {
  return window.location.origin + api.basePath() + 'mcp';
}

function clientSnippets(machine, token) {
  const url = endpoint();
  const headers = { Authorization: `Bearer ${token}`, 'X-MCP-Machine': machine };
  return [
    ['AGY', JSON.stringify({ mcpServers: { bus: { url, headers } } }, null, 2)],
    ['ZCode', JSON.stringify({ mcp: { servers: { 'mqtt-agent': { type: 'http', url, headers } } } }, null, 2)],
    ['AstrBot', JSON.stringify({
      mcpServers: { 'mqtt-agent': { active: true, transport: 'streamable_http', url, headers } },
    }, null, 2)],
  ];
}

/** 常驻卡片；manage.js 只负责挂载与生命周期。 */
export function mountMcpCard({ getAuth } = {}) {
  let destroyed = false;
  let loading = true;
  let busy = false;
  let err = null;
  let snap = null;
  let loadSeq = 0;
  const root = el('div', { class: 'card manage-mcp', id: 'mcp-enroll' });
  const body = el('div', { class: 'card__body' });
  root.appendChild(body);

  const authOff = () => (snap && snap.auth)
    ? snap.auth.enabled === false
    : Boolean((typeof getAuth === 'function' ? getAuth() : null)?.enabled === false);
  const writeLocked = () => busy || Boolean(snap && snap.tokens_corrupt);
  const attrs = (extra) => ({ ...(extra || {}), ...(writeLocked() ? { disabled: 'disabled' } : {}) });

  async function load({ quiet = false } = {}) {
    if (destroyed) return;
    const key = CACHE_KEYS.manageMcp;
    if (swrCache.consumePrefetch(key)) {
      loading = false;
      return;
    }
    const seq = ++loadSeq;
    if (!quiet) { loading = true; err = null; render(); }
    let renderAfter = false;
    try {
      const res = await swrCache.runDedup(key, async () => {
        const data = await api.getMcpOverview();
        return { snap: data };
      }, { shouldCommit: () => !destroyed && seq === loadSeq });
      if (destroyed || seq !== loadSeq || !res.committed) return;
      snap = res.value.snap;
      err = null;
      renderAfter = true;
    } catch (e) {
      if (destroyed || seq !== loadSeq) return;
      if (quiet && snap) return;
      err = { kind: kindOf(e), text: explain(e, '加载') };
      renderAfter = true;
    } finally {
      if (seq === loadSeq) {
        const wasLoading = loading;
        loading = false;
        if (!destroyed && (renderAfter || wasLoading)) render();
      }
    }
  }

  async function run(fn, action, opts = {}) {
    if (destroyed || busy) return null;
    busy = true;
    err = null;
    loadSeq += 1;
    loading = false;
    render();
    try {
      const data = await fn();
      loadSeq += 1;
      if (destroyed) return data;
      // 只留契约 A 的 snapshot 白名单字段：签发/轮换响应含一次性 token，
      // 绝不整包存进常驻 snap（关窗后闭包仍持有明文 = 清零承诺失效）。
      if (data && typeof data === 'object') {
        snap = {
          ok: data.ok,
          auth: data.auth,
          tokens_corrupt: data.tokens_corrupt,
          pending: data.pending,
          tokens: data.tokens,
        };
      }
      err = null; toast(`${action}成功`);
      return data;
    } catch (e) {
      err = { kind: kindOf(e), text: explain(e, action) };
      // 弹窗类操作可内联展示错误（rename 的 409/422/404/503），不重复 toast。
      if (typeof opts.onError === 'function') {
        try { opts.onError(err); } catch { /* 内联渲染失败不阻断 */ }
      } else {
        toast(err.text, { kind: 'error' });
      }
      return null;
    } finally {
      busy = false;
      if (!destroyed) render();
    }
  }

  function button(text, action, extra, onClick) {
    const o = extra || {};
    const a = attrs({ 'data-action': action });
    if (o.pendingId) a['data-pending-id'] = o.pendingId;
    if (o.machine) a['data-machine'] = o.machine;
    return el('button', {
      class: o.danger ? 'btn btn--sm btn--danger' : 'btn btn--sm', type: 'button', text, attrs: a, onClick,
    });
  }

  function confirmAnd(title, machine, what, onOk) {
    const lines = [`${what}：${machine}`];
    if (authOff()) {
      lines.push('当前面板鉴权为 off，管理操作仅由 mTLS/网络边界保护；确认后将立即授予或撤销该机器的 MCP 访问权。');
    }
    const modal = openModal({
      title,
      body: el('div', { class: 'confirm-box', dataset: { mcpConfirm: '1' } },
        el('div', { class: 'confirm-box__row' },
          el('div', { class: 'confirm-box__label', text: title }),
          el('div', { class: 'confirm-box__body', text: lines.join(' ') }))),
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => modal.close() }),
        el('button', {
          class: 'btn btn--primary', type: 'button', text: '确认',
          onClick: () => { modal.close(); onOk(); },
        }),
      ],
    });
  }

  function secretModal(data, title) {
    let secret = String((data && data.token) || '');
    if (!secret) return;
    const machine = String(data.machine || '');
    const input = el('input', {
      class: 'confirm-box__value mono', type: 'text', style: 'width:100%',
      attrs: { readonly: 'readonly', 'aria-label': '一次性明文 token' },
    });
    input.value = secret;
    const pres = [];
    const box = el('div', { class: 'manage-mcp__snippets', dataset: { mcpSecret: '1' } });
    for (const [label, text] of clientSnippets(machine, secret)) {
      const pre = el('pre', { class: 'manage-mcp__json mono', attrs: { 'aria-label': `${label} 配置片段` } });
      pre.textContent = text; pres.push(pre);
      box.appendChild(el('div', { class: 'manage-mcp__snippet' },
        el('div', { class: 'manage-mcp__snippet-head' },
          el('span', { class: 'badge badge--neutral', text: label }),
          el('button', {
            class: 'btn btn--sm', type: 'button', text: '复制',
            attrs: { 'data-action': 'mcp-copy-snippet', 'data-client': label },
            onClick: () => copyText(text).then((ok) => toast(ok ? `${label} 已复制` : '复制失败，请手动选择',
              { kind: ok ? 'info' : 'error' })),
          })),
        pre));
    }
    const modalBody = el('div', { class: 'confirm-box manage-mcp__secret' },
      el('div', { class: 'confirm-box__row' },
        el('div', { class: 'confirm-box__label', text: '一次性凭据' }),
        el('div', {
          class: 'confirm-box__body',
          text: '明文只显示这一次，关闭即清零、不可再查看。请立即复制并写入客户端本机凭据；不要写进 URL、仓库或聊天记录。',
        })),
      el('div', { class: 'manage-mcp__tokenline' }, input,
        el('button', {
          class: 'btn btn--sm btn--primary', type: 'button', text: '复制 token',
          attrs: { 'data-action': 'mcp-copy-token' },
          onClick: () => copyText(secret).then((ok) => toast(ok ? 'token 已复制' : '复制失败，请手动选择',
            { kind: ok ? 'info' : 'error' })),
        })),
      el('p', { class: 'hint', text: `机器：${machine} · endpoint：${endpoint()}` }),
      box);
    let modal = null;
    modal = openModal({
      title, body: modalBody, wide: true,
      footer: [el('button', { class: 'btn btn--primary', type: 'button', text: '我已保存，关闭', onClick: () => modal.close() })],
      onClose: () => {
        secret = null; input.value = '';
        for (const pre of pres) pre.textContent = '';
      },
    });
  }

  function pendingRow(it) {
    const machine = String(it.machine || '');
    const badges = it.recently_revoked
      ? [el('span', { class: 'badge badge--warn manage-mcp__revoked', text: '最近已吊销' })] : [];
    const meta = el('span', { class: 'hint manage-mcp__meta' },
      el('span', { class: 'mono', text: String(it.token_id || '') }),
      el('span', { text: ` · ${String(it.remote || '?')}` }),
      el('span', { text: ` · 首见 ${String(it.first_seen_at || '')}` }),
      el('span', { text: ` · 到期 ${String(it.expires_at || '')}` }),
      el('span', { text: ` · 尝试 ${Number(it.attempts) || 0}` }));
    return el('div', { class: 'manage-mcp__row', dataset: { pendingId: String(it.pending_id || '') } },
      el('div', { class: 'manage-mcp__main' },
        el('span', { class: 'manage-mcp__name mono', attrs: { title: machine }, text: machine }), ...badges, meta),
      el('div', { class: 'manage-mcp__actions' },
        button('批准', 'mcp-approve', { pendingId: String(it.pending_id || '') }, () => confirmAnd(
          '批准机器准入', machine, '批准后该机器无需改配置，重连/刷新或下次请求即可 200',
          () => run(() => api.approveMcpPending(it.pending_id), '批准'))),
        button('拒绝', 'mcp-reject', { pendingId: String(it.pending_id || ''), danger: true }, () => confirmAnd(
          '拒绝机器准入', machine, '拒绝后该机器仍为 401',
          () => run(() => api.rejectMcpPending(it.pending_id), '拒绝')))));
  }

  function tokenRow(t) {
    const machine = String(t.machine || '');
    return el('div', { class: 'manage-mcp__row', dataset: { machine } },
      el('div', { class: 'manage-mcp__main' },
        el('span', { class: 'manage-mcp__name mono', attrs: { title: machine }, text: machine }),
        el('span', { class: 'hint manage-mcp__meta' },
          el('span', { class: 'mono', text: String(t.token_id || '') }),
          el('span', { text: ` · 签发 ${String(t.created_at || '')}` }))),
      el('div', { class: 'manage-mcp__actions' },
        button('重命名', 'rename', { machine }, () => openRename(machine)),
        button('轮换', 'mcp-rotate', { machine }, () => confirmAnd(
          '轮换机器 token', machine, '轮换后旧 token 下一请求即失效', async () => {
            const data = await run(() => api.rotateMcpToken(machine), '轮换');
            if (data) secretModal(data, '轮换结果');
          })),
        button('吊销', 'mcp-revoke', { machine, danger: true }, () => confirmAnd(
          '吊销机器 token', machine, '吊销后该机器下一请求即 401',
          () => run(() => api.revokeMcpToken(machine), '吊销')))));
  }

  function openRename(machine) {
    const input = el('input', {
      class: 'confirm-box__value mono', type: 'text', style: 'width:100%',
      attrs: { 'aria-label': '新机器名' },
    });
    input.value = machine;
    const errBox = el('div', {
      class: 'form-error', style: { display: 'none' },
      attrs: { role: 'alert' }, dataset: { errorKind: '' },
    });
    const modal = openModal({
      title: `重命名机器 ${machine}`,
      body: el('div', { class: 'confirm-box' },
        el('div', { class: 'confirm-box__row' },
          el('div', { class: 'confirm-box__label', text: '重命名' }),
          el('div', {
            class: 'confirm-box__body',
            text: '仅改机器显示名：token_id、密钥哈希与创建时间均不变，客户端无需改配置。',
          })),
        input, errBox),
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => modal.close() }),
        el('button', {
          class: 'btn btn--primary', type: 'button', text: '保存新名', attrs: attrs(),
          onClick: async () => {
            const next = String(input.value || '').trim();
            if (!MACHINE_RE.test(next)) {
              errBox.dataset.errorKind = '422';
              errBox.textContent = '机器名不合法：需 [A-Za-z0-9][A-Za-z0-9._-]{0,63}';
              errBox.style.display = '';
              return;
            }
            if (next === machine) {
              errBox.dataset.errorKind = 'noop';
              errBox.textContent = '机器名未变化，无需重命名';
              errBox.style.display = '';
              return;
            }
            const data = await run(() => api.renameMcpMachine(machine, next), '重命名', {
              onError: (e) => {
                errBox.dataset.errorKind = e.kind;
                errBox.textContent = e.text;
                errBox.style.display = '';
              },
            });
            if (data) modal.close();
          },
        }),
      ],
    });
    setTimeout(() => { input.focus(); input.select(); }, 30);
  }

  function openIssue() {
    const input = el('input', {
      class: 'confirm-box__value', type: 'text', style: 'width:100%',
      placeholder: 'machine 名（[A-Za-z0-9][A-Za-z0-9._-]{0,63}）',
    });
    const errBox = el('div', { class: 'form-error', style: { display: 'none' }, attrs: { role: 'alert' } });
    const modal = openModal({
      title: '签发新机器 token',
      body: el('div', { class: 'confirm-box' },
        el('div', { class: 'confirm-box__row' },
          el('div', { class: 'confirm-box__label', text: '新机器' }),
          el('div', { class: 'confirm-box__body', text: '输入机器名后签发 64-hex token；明文只在下一步显示一次。' })),
        input, errBox),
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => modal.close() }),
        el('button', {
          class: 'btn btn--primary', type: 'button', text: '签发', attrs: attrs(),
          onClick: async () => {
            const machine = String(input.value || '').trim();
            if (!MACHINE_RE.test(machine)) {
              errBox.textContent = '机器名不合法：需 [A-Za-z0-9][A-Za-z0-9._-]{0,63}';
              errBox.style.display = '';
              return;
            }
            const data = await run(() => api.issueMcpToken(machine), '签发');
            if (data) { modal.close(); secretModal(data, '签发结果'); }
          },
        }),
      ],
    });
    setTimeout(() => input.focus(), 30);
  }

  function render() {
    if (destroyed) return;
    clear(body);
    const pending = (snap && snap.pending && Array.isArray(snap.pending.items)) ? snap.pending.items : [];
    const tokens = (snap && Array.isArray(snap.tokens)) ? snap.tokens : [];
    body.appendChild(el('div', { class: 'manage-mcp__head' },
      el('div', { class: 'section__title', text: 'Remote MCP · 机器准入' }),
      el('span', { class: 'badge badge--accent', attrs: { 'data-mcp-pending-count': '1' }, text: `待准入 ${pending.length}` }),
      authOff() ? el('span', { class: 'badge badge--warn', attrs: { 'data-mcp-auth-off': '1' }, text: '鉴权 off · 仅 mTLS 保护' }) : null,
      el('span', { class: 'manage-head__spacer' }),
      el('button', {
        class: 'btn btn--sm', type: 'button', text: '刷新',
        attrs: { 'data-action': 'mcp-refresh', ...(busy ? { disabled: 'disabled' } : {}) },
        onClick: () => load(),
      }),
      el('button', {
        class: 'btn btn--sm btn--primary', type: 'button', text: '＋签发新机器',
        attrs: attrs({ 'data-action': 'mcp-issue' }), onClick: openIssue,
      })));

    if (loading) { body.appendChild(el('div', { class: 'hint', text: '加载中…' })); return; }
    if (snap && snap.tokens_corrupt) {
      body.appendChild(el('div', { class: 'auth-banner manage-mcp__corrupt', attrs: { role: 'alert', 'data-mcp-corrupt': '1' } },
        el('span', { class: 'auth-banner__title', text: '凭据表损坏（tokens_corrupt）' }),
        el('span', { text: '管理写操作已禁用；请人工修复或替换 mcp-tokens.json 后点「刷新」重试，系统不会覆盖原文件。' })));
    }
    if (err) {
      body.appendChild(el('div', {
        class: 'form-error manage-mcp__err', attrs: { role: 'alert' },
        dataset: { errorKind: err.kind }, text: err.text,
      }));
    }
    body.appendChild(el('div', { class: 'manage-mcp__subtitle', text: '待准入队列' }));
    body.appendChild(pending.length
      ? el('div', { class: 'manage-mcp__list' }, ...pending.map(pendingRow))
      : el('div', { class: 'hint', text: '当前无待准入机器。新机器首连后会自动出现在这里。' }));
    body.appendChild(el('div', { class: 'manage-mcp__subtitle', text: '已准入机器' }));
    body.appendChild(tokens.length
      ? el('div', { class: 'manage-mcp__list' }, ...tokens.map(tokenRow))
      : el('div', { class: 'hint', text: '尚无已准入机器；可等待首连后批准，或直接「签发新机器」。' }));
  }

  const cached = swrCache.peek(CACHE_KEYS.manageMcp);
  if (cached && cached.snap) {
    snap = cached.snap;
    loading = false;
  }
  render();
  load({ quiet: Boolean(cached && cached.snap) });
  return { el: root, refresh() { return load(); }, destroy() { destroyed = true; } };
}
