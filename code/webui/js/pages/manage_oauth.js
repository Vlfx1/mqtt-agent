// pages/manage_oauth.js —— 批56 T2：云端 MCP OAuth 2.1 接入卡（#/manage 常驻区块）
//
// 契约 C（spec §三）：GET /api/admin/oauth/overview 快照 + 4 个写端点；写响应
// 内嵌 overview，前端单次请求重绘。安全：全 textContent；一次性 client_secret
// 只在弹窗闭包内存活、关窗清零、绝不落 Web Storage。旧后端 404 时整卡隐藏，
// 管理页既有三卡（空间列表 / Remote MCP / 安全）数量与顺序零变化。

import { api, extractError } from '../api.js';
import { el, clear, openModal, toast, copyText, errorMessage } from '../ui.js';

const MACHINE_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const RESERVED_MACHINES = new Set(['webui-gateway', 'human-user']);
const kindOf = (e) => String((e && e.status) || 'network');

function explain(e, action) {
  const s = e && e.status;
  const info = extractError(e && e.payload);
  const c = info.legacyCode || info.code;
  if (s === 401) return '需要登录：请先完成管理凭据注入（弹窗后自动重载）';
  if (s === 403) return 'CSRF/跨源拒绝：请刷新页面后重试';
  if (c === 'invalid-origin') {
    return '公开基址不合法：仅 https://host[:port]（本机可用回环 http），不得含路径/尾斜杠/查询';
  }
  if (c === 'invalid-redirect-uri') {
    return '回调 URI 不合法：禁根路径/通配符、非回环 http、.. 与编码穿越；前缀条目须以 / 结尾';
  }
  if (c === 'bad-machine') {
    return 'machine 标识不合法：需 [A-Za-z0-9][A-Za-z0-9._-]{0,63}';
  }
  if (c === 'corrupt') {
    return 'mcp-oauth.json 损坏：请人工修复后重试（系统不覆盖原文件）';
  }
  if (s === 404) return 'Client 不存在或已删除，请刷新列表';
  return errorMessage(e) || `${action}失败`;
}

// ---------- 公开基址 / 回调 URI 校验（契约 B 的客户端同口径） ----------

function validateOrigin(raw) {
  if (!raw) return '';
  if (/\s/.test(raw)) return '含空白字符';
  if (/\/$/.test(raw)) return '不得以 / 结尾（只写 scheme://host[:port]）';
  let u;
  try { u = new URL(raw); } catch { return '不是合法 URL'; }
  if (u.username || u.password) return '不允许 userinfo';
  if (u.search || u.hash) return '不允许 query/fragment';
  if (u.pathname !== '/') return '不得包含路径';
  const loop = u.hostname === '127.0.0.1' || u.hostname === 'localhost' || u.hostname === '[::1]';
  if (u.protocol !== 'https:' && !(u.protocol === 'http:' && loop)) return '生产仅 https；本机联调可用回环 http';
  return '';
}

function validateRedirect(raw) {
  if (raw.length > 2048) return '过长（>2048）';
  if (/\s/.test(raw)) return '含空白字符';
  if (raw.includes('\\')) return '含反斜杠';
  if (raw.includes('*')) return '不允许通配符 *';
  if (/%(2f|5c|2e)/i.test(raw)) return '不允许编码穿越（%2f/%5c/%2e）';
  if (raw.includes('?')) return '不允许 query';
  if (raw.includes('#')) return '不允许 fragment';
  // 原始串先查 . / .. 段：new URL() 会把 /a/../b 归一化成 /b，归一化后再查会漏。
  const rawPath = raw.replace(/^[A-Za-z][A-Za-z0-9+.-]*:\/\/[^/?#]*/, '');
  for (const seg of rawPath.split('/')) {
    if (seg === '.' || seg === '..') return '不允许 . / .. 路径段';
  }
  let u;
  try { u = new URL(raw); } catch { return '不是合法 URL'; }
  if (u.username || u.password) return '不允许 userinfo（@）';
  if (u.search) return '不允许 query';
  if (u.hash) return '不允许 fragment';
  if (u.protocol !== 'https:' && u.protocol !== 'http:') return '仅允许 http(s)';
  const host = u.hostname.toLowerCase();
  const loop = host === '127.0.0.1' || host === '[::1]';
  if (u.protocol === 'http:' && !loop) return '非回环地址必须 https';
  if (host === 'localhost') return '回环仅认 127.0.0.1 / [::1]';
  const path = u.pathname || '';
  if (!path || path === '/') return '必须包含非根路径';
  for (const seg of path.split('/')) {
    if (seg === '.' || seg === '..') return '不允许 . / .. 路径段';
  }
  return '';
}

function isPrefixUri(raw) {
  try {
    const u = new URL(raw);
    return u.protocol === 'https:' && u.pathname.length > 1 && u.pathname.endsWith('/');
  } catch { return false; }
}

function parseRedirects(text) {
  const list = String(text || '').split(/\r?\n/).map((s) => s.trim()).filter(Boolean);
  if (!list.length) return { error: '至少登记 1 条回调 URI' };
  for (const raw of list) {
    const bad = validateRedirect(raw);
    if (bad) return { error: `${raw} —— ${bad}` };
  }
  return { list };
}

function fmtWhen(v) {
  const n = Number(v);
  const d = Number.isFinite(n) && n > 0 ? new Date(n * 1000) : new Date(String(v || ''));
  return Number.isNaN(d.getTime()) ? '—' : d.toLocaleString('zh-CN', { hour12: false });
}

export function mountOauthCard() {
  let destroyed = false;
  let busy = false;
  let snap = null;
  let err = null;
  let loadSeq = 0;
  let secretModalActive = null;
  const corrupt = () => Boolean(snap && snap.corrupt);
  const root = el('div', { class: 'manage-oauth', hidden: true });
  const body = el('div', { class: 'card__body' });
  root.appendChild(body);

  function show() { root.className = 'card manage-oauth'; root.hidden = false; }
  function hide() { snap = null; err = null; root.className = 'manage-oauth'; root.hidden = true; clear(body); }

  async function load() {
    if (destroyed) return;
    const seq = ++loadSeq;
    try {
      const data = await api.getOauthOverview();
      if (destroyed || seq !== loadSeq) return;
      if (!data || data.ok !== true || !data.config) { hide(); return; }
      snap = data;
      err = null;
      show();
      render();
    } catch (e) {
      if (destroyed || seq !== loadSeq) return;
      if (e && (e.status === 404 || e.status === 401)) { hide(); return; }
      err = { kind: kindOf(e), text: explain(e, '加载') }; show(); render();
    }
  }

  async function run(fn, action, opts = {}) {
    if (destroyed || busy) return null;
    busy = true;
    err = null;
    render();
    try {
      const data = await fn();
      if (destroyed) return data;
      if (data && data.ok === true && data.overview) {
        snap = data.overview;
        err = null;
        show();
      }
      toast(`${action}成功`);
      return data;
    } catch (e) {
      err = { kind: kindOf(e), text: explain(e, action) };
      if (typeof opts.onError === 'function') opts.onError(err);
      else toast(err.text, { kind: 'error' });
      return null;
    } finally {
      busy = false;
      if (!destroyed) render();
    }
  }

  function actionButton(text, action, extra, onClick) {
    const o = extra || {};
    const lock = busy || (corrupt() && action !== 'oauth-refresh');
    const a = { 'data-action': action, ...(lock ? { disabled: 'disabled' } : {}) };
    if (o.clientId) a['data-client-id'] = o.clientId;
    return el('button', {
      class: o.danger ? 'btn btn--sm btn--danger' : 'btn btn--sm',
      type: 'button', text, attrs: a, onClick,
    });
  }

  function secretModal(data) {
    let secret = String((data && data.client_secret) || '');
    if (!secret) return;
    const cid = String((data && data.client_id) || '');
    const secretInput = el('input', {
      class: 'confirm-box__value mono', type: 'text', style: 'width:100%',
      attrs: { readonly: 'readonly', 'aria-label': '一次性 client_secret' },
    });
    secretInput.value = secret;
    const modalBody = el('div', { class: 'confirm-box manage-mcp__secret' },
      el('div', { class: 'confirm-box__row' },
        el('div', { class: 'confirm-box__label', text: '一次性凭据' }),
        el('div', {
          class: 'confirm-box__body',
          text: 'client_secret 只显示这一次，关闭即从内存清零、不可再查看。'
            + '请立即填入 Gemini App 的自托管 OAuth 配置；不要写进 URL、仓库或聊天记录。',
        })),
      el('p', { class: 'hint', text: `Client ID：${cid}` }),
      el('div', { class: 'manage-mcp__tokenline' }, secretInput,
        el('button', {
          class: 'btn btn--sm btn--primary', type: 'button', text: '复制 secret',
          attrs: { 'data-action': 'oauth-copy-secret' },
          onClick: () => copyText(secret).then((ok) => toast(
            ok ? 'client_secret 已复制' : '复制失败，请手动选择',
            { kind: ok ? 'info' : 'error' })),
        })),
      el('p', { class: 'hint', text: '回调 URI 须已在本 Client 白名单内；授权端点校验白名单与 PKCE 后直接 302 签发短命授权码。' }));
    let modal = null;
    modal = openModal({
      title: 'OAuth Client 已创建',
      body: modalBody,
      wide: true,
      footer: [el('button', {
        class: 'btn btn--primary', type: 'button', text: '我已保存，关闭',
        onClick: () => modal.close(),
      })],
      onClose: () => { secret = null; secretInput.value = ''; secretModalActive = null; },
    });
    secretModalActive = () => modal.close();
  }

  function openCreate() {
    const name = el('input', {
      class: 'confirm-box__value', type: 'text', style: 'width:100%',
      placeholder: '名称（如 Gemini App）',
    });
    const machine = el('input', {
      class: 'confirm-box__value mono', type: 'text', style: 'width:100%',
      placeholder: 'machine 标识（[A-Za-z0-9][A-Za-z0-9._-]{0,63}）',
    });
    const uris = el('textarea', {
      class: 'confirm-box__value mono', style: 'width:100%',
      attrs: { rows: '4', 'aria-label': 'redirect_uris（一行一条）' },
      placeholder: 'https://oauth-redirect.googleusercontent.com/r/',
    });
    const errBox = el('div', { class: 'form-error', style: { display: 'none' }, attrs: { role: 'alert' } });
    const fail = (text) => { errBox.textContent = text; errBox.style.display = ''; };
    const submit = async () => {
      const n = String(name.value || '').trim();
      const m = String(machine.value || '').trim();
      if (!n) { fail('请填写 Client 名称'); return; }
      if (!MACHINE_RE.test(m)) { fail('machine 标识不合法：需 [A-Za-z0-9][A-Za-z0-9._-]{0,63}'); return; }
      if (RESERVED_MACHINES.has(m.toLowerCase())) { fail('machine 不得使用保留席位名（webui-gateway / human-user）'); return; }
      const parsed = parseRedirects(uris.value);
      if (parsed.error) { fail(`回调 URI 不合法：${parsed.error}`); return; }
      errBox.style.display = 'none';
      const data = await run(() => api.createOauthClient(n, m, parsed.list), '创建', {
        onError: (e) => fail(e.text),
      });
      if (data) { modal.close(); secretModal(data); }
    };
    const modal = openModal({
      title: '创建静态 OAuth Client',
      body: el('div', { class: 'confirm-box' },
        el('div', { class: 'confirm-box__row' },
          el('div', { class: 'confirm-box__label', text: '静态预配' }),
          el('div', {
            class: 'confirm-box__body',
            text: '登记名称、machine 标识与回调 URI；创建后 client_secret 只显示一次。'
              + '前缀条目（以 / 结尾）会信任同前缀全部路径，请批复前目检。',
          })),
        name, machine, el('p', { class: 'hint', text: '回调 URI（一行一条；前缀白名单以 / 结尾）' }), uris, errBox),
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => modal.close() }),
        el('button', { class: 'btn btn--primary', type: 'button', text: '创建', onClick: submit }),
      ],
    });
    setTimeout(() => name.focus(), 30);
  }

  function openEditUris(c) {
    const clientId = String(c.client_id || '');
    const uris = el('textarea', {
      class: 'confirm-box__value mono', style: 'width:100%',
      attrs: { rows: '4', 'aria-label': 'redirect_uris（一行一条）' },
    });
    uris.value = (Array.isArray(c.redirect_uris) ? c.redirect_uris : []).join('\n');
    const errBox = el('div', { class: 'form-error', style: { display: 'none' }, attrs: { role: 'alert' } });
    const fail = (text) => { errBox.textContent = text; errBox.style.display = ''; };
    const submit = async () => {
      const parsed = parseRedirects(uris.value);
      if (parsed.error) { fail(`回调 URI 不合法：${parsed.error}`); return; }
      errBox.style.display = 'none';
      const data = await run(() => api.updateOauthClientRedirects(clientId, parsed.list),
        '更新', { onError: (e) => fail(e.text) });
      if (data) modal.close();
    };
    const modal = openModal({
      title: `编辑回调 URI（${clientId}）`,
      body: el('div', { class: 'confirm-box' },
        el('p', { class: 'hint', text: '全量覆盖：一行一条；前缀白名单（以 / 结尾）会信任同前缀全部路径。' }),
        uris, errBox),
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => modal.close() }),
        el('button', { class: 'btn btn--primary', type: 'button', text: '保存', onClick: submit }),
      ],
    });
    setTimeout(() => uris.focus(), 30);
  }

  function confirmDelete(c) {
    const clientId = String(c.client_id || '');
    const modal = openModal({
      title: '删除 OAuth Client',
      body: el('div', { class: 'confirm-box' },
        el('div', { class: 'confirm-box__row' },
          el('div', { class: 'confirm-box__label', text: '不可恢复' }),
          el('div', {
            class: 'confirm-box__body',
            text: `删除此 Client 并立即吊销其名下全部令牌（不可恢复）：${clientId}；`
              + 'Gemini App 需重新创建 Client 后再授权。',
          }))),
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => modal.close() }),
        el('button', {
          class: 'btn btn--danger', type: 'button', text: '确认删除',
          onClick: () => run(() => api.revokeOauthClient(clientId), '删除').then((d) => {
            if (d) modal.close();
          }),
        }),
      ],
    });
  }

  function clientRow(c) {
    const clientId = String(c.client_id || '');
    const uris = Array.isArray(c.redirect_uris) ? c.redirect_uris : [];
    const uriLines = uris.map((u) => el('div', { class: 'manage-mcp__meta' },
      el('span', { class: 'mono', attrs: { title: u }, text: u }),
      isPrefixUri(u) ? el('span', { class: 'badge badge--warn', text: '前缀白名单' }) : null));
    return el('div', { class: 'manage-mcp__row', dataset: { clientId } },
      el('div', { class: 'manage-mcp__main' },
        el('span', { class: 'manage-mcp__name mono', attrs: { title: clientId }, text: clientId }),
        el('span', { class: 'hint manage-mcp__meta' },
          el('span', { text: `${String(c.name || '')} · ${String(c.machine || '')}` }),
          el('span', { text: ` · 生效 token ${Number(c.active_tokens) || 0}` }),
          el('span', { text: ` · 创建 ${fmtWhen(c.created_at)}` })),
        ...uriLines),
      el('div', { class: 'manage-mcp__actions' },
        actionButton('编辑回调 URI', 'oauth-edit-uris', { clientId }, () => openEditUris(c)),
        actionButton('删除', 'oauth-delete', { clientId, danger: true }, () => confirmDelete(c))));
  }

  function render() {
    if (destroyed || !root.className.includes('card')) return;
    clear(body);
    const cfg = (snap && snap.config) || {};
    const clients = (snap && Array.isArray(snap.clients)) ? snap.clients : [];
    const envOv = String(cfg.env_override || '');
    const active = cfg.active === true;
    const originInput = el('input', {
      class: 'confirm-box__value mono', type: 'text', style: 'width:100%',
      placeholder: 'https://<公开域名>[:port]',
      attrs: { 'aria-label': 'OAuth 公开基址', 'data-field': 'oauth-public-origin' },
    });
    originInput.value = String(cfg.public_origin || '');
    originInput.disabled = busy || corrupt();
    const toggle = (want) => {
      if (!want && envOv) {
        toast('环境变量覆盖优先：面板「关闭」不会停用 OAuth；如需停用请移除 MCP_OAUTH_PUBLIC_ORIGIN 并重启', { kind: 'error' });
        return;
      }
      const raw = want ? String(originInput.value || '').trim() : String(cfg.public_origin || '');
      const bad = validateOrigin(raw);
      if (bad) { toast(`公开基址不合法：${bad}`, { kind: 'error' }); return; }
      if (want && !raw && !envOv) { toast('开启前请先填写公开基址（或配置环境变量覆盖）', { kind: 'error' }); return; }
      run(() => api.saveOauthConfig(want, raw), want ? '开启' : '关闭');
    };
    const saveOrigin = () => {
      const raw = String(originInput.value || '').trim();
      const bad = validateOrigin(raw);
      if (bad) { toast(`公开基址不合法：${bad}`, { kind: 'error' }); return; }
      run(() => api.saveOauthConfig(cfg.enabled === true, raw), '保存');
    };

    body.appendChild(el('div', { class: 'manage-mcp__head' },
      el('div', { class: 'section__title', text: 'OAuth 2.1 接入（Gemini App 等）' }),
      active
        ? el('span', { class: 'badge badge--ok', attrs: { 'data-oauth-active': '1' }, text: '已启用' })
        : el('span', { class: 'badge badge--warn', attrs: { 'data-oauth-active': '0' }, text: '未启用' }),
      envOv ? el('span', { class: 'badge badge--warn', attrs: { 'data-oauth-env': '1' }, text: '环境变量覆盖' }) : null,
      el('span', { class: 'manage-head__spacer' }),
      actionButton('刷新', 'oauth-refresh', {}, () => load()),
      actionButton('＋创建 Client', 'oauth-create', {}, openCreate)));

    body.appendChild(el('p', {
      class: 'hint',
      text: '静态预配模式：管理员在此创建 Client，把 Client ID/Secret 填入 Gemini App；'
        + '授权端点校验白名单与 PKCE 后直接 302 签发短命授权码，令牌端点强校 Client Secret + PKCE。'
        + '既有 64 位静态机器 Token 双轨不变。',
    }));

    body.appendChild(el('dl', { class: 'kv' },
      el('dt', { text: '公开基址' }), el('dd', { text: String(cfg.public_origin || '未配置') }),
      el('dt', { text: '环境覆盖' }), el('dd', { text: envOv || '无（以面板为准）' }),
      el('dt', { text: '当前生效' }), el('dd', {
        text: active
          ? (envOv ? '生效中（由环境变量覆盖；面板「关闭」不会停用）' : '生效中（发现/授权端点对外可用）')
          : '未生效（OAuth 路由 404；静态 Token 不受影响）',
      }),
      el('dt', { text: 'issuer' }), el('dd', { class: 'mono', text: String(cfg.issuer || '—') }),
      el('dt', { text: 'resource' }), el('dd', { class: 'mono', text: String(cfg.resource || '—') }),
      el('dt', { text: 'resource_metadata' }), el('dd', { class: 'mono', text: String(cfg.resource_metadata_url || '—') })));

    body.appendChild(el('p', { class: 'hint', text: '公开基址（生产 https，不含路径/尾斜杠；env 覆盖优先于本面板）' }));
    body.appendChild(el('div', { class: 'manage-mcp__tokenline' }, originInput,
      actionButton('保存基址', 'oauth-save-origin', {}, saveOrigin),
      active
        ? actionButton('关闭 OAuth', 'oauth-disable', {}, () => toggle(false))
        : actionButton('开启 OAuth', 'oauth-enable', {}, () => toggle(true))));

    if (err) {
      body.appendChild(el('div', {
        class: 'form-error manage-mcp__err', attrs: { role: 'alert' },
        dataset: { errorKind: err.kind }, text: err.text,
      }));
    }
    if (snap && snap.corrupt) {
      body.appendChild(el('div', {
        class: 'form-error', attrs: { role: 'alert' },
        text: 'mcp-oauth.json 损坏：写操作已禁用；请人工修复后点「刷新」。静态机器 Token 不受影响。',
      }));
    }

    body.appendChild(el('div', { class: 'manage-mcp__subtitle', text: '静态 OAuth Client' }));
    body.appendChild(clients.length
      ? el('div', { class: 'manage-mcp__list' }, ...clients.map(clientRow))
      : el('div', {
        class: 'hint',
        text: '尚无 Client。点右上「＋创建 Client」生成 client_id / 一次性 client_secret。',
      }));
  }

  load();
  return {
    el: root,
    refresh() { return load(); },
    destroy() {
      destroyed = true;
      // 一次性 secret 弹窗若仍开着：强制关闭并触发 onClose 清零（内存不留明文）
      if (secretModalActive) secretModalActive();
      clear(body);
    },
  };
}
