// pages/manage.js —— 空间管理（#/manage）
//
// v0.4.0 线2 A-6b 前端（契约 v1：exp 61540552 / 主裁 098a2c9b）
//   ① POST /api/spaces {"name"}            ⇒ 201 新建 / 200 墓碑复活 / 409 exists / 422 invalid-name
//   ② DELETE /api/spaces/{name}            ⇒ 默认 hide（可逆，写 hidden-ns.json 墓碑）；
//                                            purge 需 body {"confirm":"<ns>"} 逐字匹配（不可逆）
//   ③ GET /api/spaces/{name}/purge-preview ⇒ 预检计数 messages/events/seats/pool_db_rows
//   ④ DELETE /api/cards/{id}?ns=<ns>       ⇒ 删单卡（space 页席位详情用，见 space.js）
//
// 通用：写请求带 X-WebUI: 1；401 走全局无感注入（api.js 广播），403 文案必须与 401
// **分开**（401=需要登录，403=CSRF/跨源拒绝）—— A-6a 语义，勿合并提示。

import { api, extractError } from '../api.js';
import { CACHE_KEYS, swrCache } from '../cache.js';
import { el, clear, openModal, toast, errorMessage } from '../ui.js';
import { state } from '../runtime.js';
import { mountMcpCard } from './manage_mcp.js';
import { mountOauthCard } from './manage_oauth.js';
import { mountHiddenSpaces } from './manage_hidden.js';

// 错误文案：优先细码（extractError 兼容新旧信封），回落 HTTP 状态
function explainError(err, { action = '', authDisabled = false } = {}) {
  const status = err && err.status;
  const info = extractError(err && err.payload);
  const code = info.legacyCode || info.code;
  if (status === 401) {
    if (authDisabled && code === 'admin_auth_required') {
      return '需启用管理凭据（Admin Token）方可改名';
    }
    return '需要登录：请注入 admin token（弹窗注入后自动重载）';
  }
  if (status === 403) return 'CSRF/跨源拒绝：请刷新页面后重试';
  if (status === 409) {
    return action === '改名'
      ? '名称已被占用，或与现有不可变 ID 冲突（409）'
      : '同名空间已存在（409 exists）';
  }
  if (code && /confirm/i.test(code)) return '确认串不匹配：请逐字输入确认串';
  if (code && /invalid[-_]?name/i.test(code)) return '名称不合法（中英文/数字/-_，1..64 字符）';
  if (status === 422) return info.message || '参数非法（422）';
  if (status === 400) {
    if (/name/i.test(code) || /name/i.test(info.message || '')) {
      return '名称不合法（中英文/数字/-_，1..64 字符）';
    }
    return info.message || '参数非法（400）';
  }
  if (status === 404) return '目标空间不存在（404 not-found）';
  if (status === 500 && code === 'pool-failed') return '池身份注册/加载失败（500 pool-failed）';
  return errorMessage(err) || `${action}失败`;
}

function spaceIdOf(n) {
  return String((n && (n.space_id || n.ns)) || '');
}

function spaceLabelOf(n) {
  return String((n && (n.name || n.ns || n.space_id)) || '');
}

// v0.5.0 S-C：鉴权开关错误映射（契约 exp b66f02ae）
function explainAuthError(err) {
  const status = err && err.status;
  const info = extractError(err && err.payload);
  const code = info.legacyCode || info.code;
  if (status === 401) return '需要管理凭据：请先完成登录注入（401 unauthorized）';
  if (status === 403) return 'CSRF/跨源拒绝：请刷新页面后重试（403）';
  if (status === 404) return '后端未提供鉴权开关（需 v0.5.0 后端）';
  if (status === 409) return '鉴权状态冲突，请刷新后重试（409）';
  if (code === 'password-too-short') return '密码至少 12 字符（password-too-short）';
  if (code === 'password-too-long') return '密码过长（上限 1024 字符）（password-too-long）';
  if (code === 'password-required') return '需要输入管理密码（password-required）';
  if (status === 422) return '参数非法（422）';
  if (status === 400) return info.message || '请求不合法（400：enabled 需为布尔值 / body 非法）';
  if (status === 500 && (code === 'write-failed' || code === 'internal_error')) return '持久化写入失败（500）';
  return errorMessage(err) || '鉴权操作失败';
}

export function mount(container, ctx) {
  let destroyed = false;
  const root = el('div', { class: 'page-inner' });
  container.appendChild(root);

  let spaces = [];
  let loading = true;
  let loadErr = null;
  let creating = false;
  // v0.5.0 S-C：鉴权开关状态（health.auth；null=未知/旧后端 ⇒ 显示「不支持」不误判 off）
  let auth = null;
  let authErr = null;
  let authBusy = false;
  let spacesSeq = 0;
  let authSeq = 0;
  const authDisabledNow = () => Boolean((auth && auth.enabled === false)
    || (state && state.health && state.health.auth && state.health.auth.enabled === false));
  const explain = (err, opts = {}) => explainError(err, {
    ...(typeof opts === 'string' ? { action: opts } : opts),
    authDisabled: authDisabledNow(),
  });
  // 批39 R-1：MCP 机器准入卡常驻实例（render 只重挂节点，不重建状态）。
  const mcp = mountMcpCard({ getAuth: () => auth });
  // 批56 R-2：OAuth 2.1 接入卡（旧后端无该 API 时整卡隐藏，不占 .card 位）。
  const oauth = mountOauthCard();
  // 批40 R-2c：已隐藏空间折叠区（load() 注入 hidden 名单；恢复/彻底删除内聚）。
  const hiddenSec = mountHiddenSpaces({
    openPurge: (name) => openPurge(name), onChanged: refreshAll, explain,
  });

  // ---------- 数据 ----------
  async function load(silent = false) {
    const key = CACHE_KEYS.namespaces(true);
    if (swrCache.consumePrefetch(key)) {
      loading = false;
      return;
    }
    let quiet = silent;
    if (!quiet) {
      loading = true;
      loadErr = null;
      if (!destroyed) render();
    }
    const seq = ++spacesSeq;
    let renderAfter = false;
    try {
      const res = await swrCache.runDedup(key, async () => {
        const data = await api.getNamespaces({ includeHidden: true });
        return {
          namespaces: Array.isArray(data && data.namespaces) ? data.namespaces : [],
          hidden: data && Array.isArray(data.hidden) ? data.hidden : [],
        };
      }, { shouldCommit: () => !destroyed && seq === spacesSeq });
      if (destroyed || seq !== spacesSeq || !res.committed) return;
      const snap = res.value;
      spaces = snap.namespaces;
      hiddenSec.setNames(snap.hidden);
      loadErr = null;
      renderAfter = true;
    } catch (err) {
      if (destroyed || seq !== spacesSeq) return;
      if (quiet) return;
      loadErr = err;
      spaces = [];
      hiddenSec.setNames([]);
      renderAfter = true;
    } finally {
      if (seq === spacesSeq) {
        const wasLoading = loading;
        loading = false;
        if (!destroyed && (renderAfter || wasLoading)) render();
      }
    }
  }

  async function refreshAll() {
    await Promise.all([load(), loadAuth(), mcp.refresh(), oauth.refresh()]);
    // 侧栏同步（probe 上下文可能没有该 hook，防御性调用）
    if (ctx && typeof ctx.refreshNamespaces === 'function') {
      try { await ctx.refreshNamespaces(); } catch { /* 侧栏失败不挡本页 */ }
    }
  }

  async function loadAuth(silent = false) {
    const key = CACHE_KEYS.manageHealth;
    if (swrCache.consumePrefetch(key)) {
      authErr = null;
      return;
    }
    const seq = ++authSeq;
    try {
      const res = await swrCache.runDedup(key, async () => {
        const health = await api.getHealth();
        return { auth: (health && health.auth) || null };
      }, { shouldCommit: () => !destroyed && seq === authSeq });
      if (destroyed || seq !== authSeq || !res.committed) return;
      auth = res.value.auth;
      authErr = null;
    } catch (err) {
      if (destroyed || seq !== authSeq) return;
      if (silent) return;
      auth = null;
      authErr = err;
    }
    if (!destroyed) render();
  }

  // ---------- 新建 ----------
  function openCreate() {
    const input = el('input', {
      class: 'confirm-box__value',
      type: 'text',
      placeholder: 'Space 名称（支持中文/大小写/数字/-_）',
      dataset: { field: 'space-name' },
      attrs: { maxlength: '64' },
      style: 'width:100%',
    });
    const errBox = el('div', { class: 'form-error', style: { display: 'none' } });
    const submit = async () => {
      const name = String(input.value || '').trim();
      if (!name) {
        errBox.textContent = '请输入 Space 名称';
        errBox.style.display = '';
        return;
      }
      if (creating) return;
      creating = true;
      try {
        const data = await api.createSpace(name);
        const revived = Boolean(data && data.revived);
        toast(revived ? `已恢复空间 ${name}` : `已创建空间 ${name}`);
        m.close();
        await refreshAll();
      } catch (err) {
        // 主裁验收口径：409/422 按 error code toast（401 走全局无感注入，403 独立文案）
        toast(explain(err, { action: '新建' }), { kind: 'error' });
      } finally {
        creating = false;
      }
    };
    const body = el('div', { class: 'confirm-box', dataset: { spaceModal: 'create' } }, [
      el('div', { class: 'confirm-box__row' }, [
        el('div', { class: 'confirm-box__label', text: '新建空间' }),
        el('div', {
          class: 'confirm-box__body',
          text: '创建 Space（名称支持中英文、大小写、数字、- 与 _，≤64；系统自动分配不可变 ID）。'
            + ' 若同名空间此前被隐藏，本次会「墓碑复活」并恢复全部数据。',
        }),
      ]),
      input,
      errBox,
    ]);
    const m = openModal({
      title: '新建空间',
      body,
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => m.close() }),
        el('button', {
          class: 'btn btn--primary', type: 'button', text: '新建',
          attrs: { 'data-action': 'space-create-submit' }, onClick: submit,
        }),
      ],
    });
    setTimeout(() => input.focus(), 30);
  }

  // ---------- 改名（Admin 鉴权保护；body 传不可变 space_id） ----------
  function openRename(spaceId, label = spaceId) {
    let busy = false;
    const input = el('input', {
      class: 'confirm-box__value',
      type: 'text',
      placeholder: '新的 Space 名称',
      dataset: { field: 'space-name' },
      attrs: { maxlength: '64' },
      style: 'width:100%',
    });
    input.value = String(label || '');
    const errBox = el('div', { class: 'form-error', style: { display: 'none' } });
    const submit = async () => {
      if (busy) return;
      const next = String(input.value || '').trim();
      if (!next) {
        errBox.textContent = '请输入新的 Space 名称';
        errBox.style.display = '';
        return;
      }
      if (next === label) { m.close(); return; }
      busy = true;
      errBox.style.display = 'none';
      try {
        await api.renameSpace(spaceId, next);
        toast(`已重命名空间为 ${next}`);
        m.close();
        await refreshAll();
      } catch (err) {
        errBox.textContent = explain(err, { action: '改名' });
        errBox.style.display = '';
      } finally {
        busy = false;
      }
    };
    const body = el('div', { class: 'confirm-box', dataset: { spaceModal: 'rename' } }, [
      el('div', { class: 'confirm-box__row' }, [
        el('div', { class: 'confirm-box__label', text: '重命名空间' }),
        el('div', {
          class: 'confirm-box__body',
          text: `修改「${label}」的展示名称（内部不可变 ID 不变，历史消息与路由保持可用）。`
            + ' 名称支持中英文、大小写、数字、- 与 _（≤64），同实例内唯一。',
        }),
      ]),
      input,
      errBox,
    ]);
    const m = openModal({
      title: `重命名空间 · ${label}`,
      body,
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => m.close() }),
        el('button', {
          class: 'btn btn--primary', type: 'button', text: '保存',
          attrs: { 'data-action': 'space-rename-submit' }, onClick: submit,
        }),
      ],
    });
    setTimeout(() => input.focus(), 30);
  }

  // ---------- 隐藏（可逆） ----------
  function openHide(spaceId, label = spaceId) {
    const body = el('div', { class: 'confirm-box' }, [
      el('div', { class: 'confirm-box__row' }, [
        el('div', { class: 'confirm-box__label', text: '隐藏空间' }),
        el('div', {
          class: 'confirm-box__body',
          text: `将把「${label}」从面板与侧栏列表中隐藏（写入墓碑 hidden-ns.json）。`
            + ' 数据（消息/事件/席位/池库）全部保留，可用同名新建恢复。',
        }),
      ]),
    ]);
    const doHide = async () => {
      try {
        await api.deleteSpace(spaceId);
        toast(`已隐藏空间 ${label}（可逆，可用同名新建恢复）`);
        m.close();
        await refreshAll();
      } catch (err) {
        toast(explain(err, { action: '隐藏' }), { kind: 'error' });
      }
    };
    const m = openModal({
      title: `隐藏空间 ${label}`,
      body,
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => m.close() }),
        el('button', { class: 'btn btn--primary', type: 'button', text: '隐藏（可逆）', onClick: doHide }),
      ],
    });
  }

  // ---------- 彻底删除（purge：预检 → 逐字确认 → 删除） ----------
  function openPurge(spaceId, label = spaceId) {
    const previewBox = el('div', { class: 'manage-preview' },
      el('div', { class: 'hint', text: '预检中…' }));
    const errBox = el('div', { class: 'form-error', style: { display: 'none' } });
    const input = el('input', {
      class: 'confirm-box__value',
      type: 'text',
      placeholder: `输入 ${spaceId} 逐字确认`,
      style: 'width:100%',
    });
    const delBtn = el('button', {
      class: 'btn btn--danger', type: 'button', text: '彻底删除（不可逆）',
      attrs: { disabled: 'disabled' },
    });
    const syncGate = () => {
      const matched = String(input.value || '') === spaceId;
      if (matched) delBtn.removeAttribute('disabled');
      else delBtn.setAttribute('disabled', 'disabled');
      return matched;
    };
    input.addEventListener('input', syncGate);

    const doPurge = async () => {
      if (!syncGate()) {
        errBox.textContent = `确认串不匹配：请逐字输入「${spaceId}」`;
        errBox.style.display = '';
        return;
      }
      try {
        const data = await api.deleteSpace(spaceId, { confirm: String(input.value) });
        const deleted = data && data.deleted;
        const detail = deleted && typeof deleted === 'object'
          ? (deleted.pool_db_exists === false
            ? `（消息 ${deleted.messages ?? 0} / 事件 ${deleted.events ?? 0} / 席位 ${deleted.seats ?? 0} / 无池库）`
            : `（消息 ${deleted.messages ?? 0} / 事件 ${deleted.events ?? 0} / 席位 ${deleted.seats ?? 0} / 池库 ${deleted.pool_db_rows ?? 0}）`)
          : '';
        toast(`已彻底删除空间 ${label}${detail}`);
        m.close();
        await refreshAll();
      } catch (err) {
        errBox.textContent = explain(err, { action: '彻底删除' });
        errBox.style.display = '';
      }
    };
    delBtn.addEventListener('click', doPurge);

    const body = el('div', { class: 'confirm-box' }, [
      el('div', { class: 'confirm-box__row' }, [
        el('div', { class: 'confirm-box__label', text: '彻底删除' }),
        el('div', {
          class: 'confirm-box__body',
          text: `危险区：将永久删除「${label}」的消息/事件/席位/池库数据，`
            + '不可恢复（与「隐藏」不同）。先看预检计数，再逐字输入确认串解锁删除。',
        }),
      ]),
      previewBox,
      el('div', { class: 'hint', text: `第 2 步：输入 ${spaceId} 解锁删除按钮` }),
      input,
      errBox,
    ]);
    const m = openModal({
      title: `彻底删除 ${label}`,
      body,
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => m.close() }),
        delBtn,
      ],
    });
    // 第 1 步：预检（打开即拉取计数）
    // ⚠️ 契约 v1（exp 710ef173）：计数在 **counts 子对象**内，不是顶层平铺。
    api.purgePreview(spaceId).then((data) => {
      if (destroyed) return;
      const c = (data && data.counts) || data || {};
      const poolExists = c.pool_db_exists !== false;
      clear(previewBox);
      const dl = el('dl', { class: 'kv' });
      const pairs = [
        ['messages', '消息'],
        ['events', '事件'],
        ['seats', '席位'],
        ['pool_db_rows', '池库行'],
      ];
      for (const [key, label] of pairs) {
        dl.appendChild(el('dt', { text: label }));
        dl.appendChild(el('dd', {
          text: key === 'pool_db_rows' && !poolExists ? '无池库' : String(c[key] ?? 0),
        }));
      }
      previewBox.appendChild(dl);
      previewBox.appendChild(el('div', {
        class: 'hint',
        text: '以上计数为 purge 将删除的规模（预检只读，不删任何数据）。',
      }));
    }).catch((err) => {
      if (destroyed) return;
      clear(previewBox);
      previewBox.appendChild(el('div', {
        class: 'form-error',
        text: `预检失败：${explain(err, { action: '预检' })}`,
      }));
    });
    setTimeout(() => input.focus(), 30);
  }

  // ---------- 鉴权开关（v0.5.0 S-C；契约 exp b66f02ae） ----------
  function authSourceMeta(a) {
    const src = a && a.source;
    if (src === 'panel') return { label: '面板设置', badge: 'badge--accent' };
    if (src === 'env') return { label: '环境变量 WEBUI_AUTH', badge: 'badge--neutral' };
    if (src === 'default') return { label: '默认值', badge: 'badge--ghost' };
    if (src === 'invalid') return { label: '配置异常（fail-closed）', badge: 'badge--warn' };
    return { label: '未知来源', badge: 'badge--ghost' };
  }

  function authOffBanner() {
    if (!auth || auth.enabled !== false) return null;
    return el('div', {
      class: 'auth-banner',
      attrs: { role: 'status', 'data-auth-banner': '1' },
    },
      el('span', { class: 'auth-banner__title', text: '当前未启用面板鉴权（off）' }),
      el('span', {
        text: '任何能访问本面板的人都可以管理空间；安全边界仅由 mTLS/网络层承担。'
          + '可在下方「安全」区开启。CSRF（跨源校验）仍保留。',
      }),
    );
  }

  function securityCard() {
    const supported = Boolean(auth);
    const enabled = supported && auth.enabled === true;
    const src = authSourceMeta(auth);
    const disabledAttr = supported ? {} : { disabled: 'disabled' };
    const statusBadge = !supported
      ? el('span', { class: 'badge badge--ghost', text: '未知（后端不支持）' })
      : el('span', {
        class: `badge ${enabled ? 'badge--ok' : 'badge--warn'}`,
        text: enabled ? '已启用' : '未启用',
      });
    const credential = supported
      ? (auth.has_token === true ? '已设置' : (auth.has_token === false ? '未设置' : '未知'))
      : '未知';
    const btnEnable = el('button', {
      class: `segmented__btn${supported && !enabled ? ' is-active' : ''}`,
      type: 'button',
      text: '开启',
      attrs: {
        'data-action': 'auth-enable',
        'aria-pressed': String(supported && !enabled),
        ...disabledAttr,
      },
      onClick: () => openEnableAuth(),
    });
    const btnDisable = el('button', {
      class: `segmented__btn${enabled ? ' is-active' : ''}`,
      type: 'button',
      text: '关闭',
      attrs: {
        'data-action': 'auth-disable',
        'aria-pressed': String(enabled),
        ...disabledAttr,
      },
      onClick: () => openDisableAuth(),
    });
    const resetBtn = supported && auth.source === 'panel'
      ? el('button', {
        class: 'btn btn--sm', type: 'button', text: '恢复跟随 env',
        attrs: { 'data-action': 'auth-reset', ...disabledAttr },
        onClick: () => openResetAuth(),
      })
      : null;
    return el('div', {
      class: 'card manage-security',
      dataset: {
        authEnabled: supported ? String(enabled) : 'unknown',
        authSource: supported ? String(auth.source || '') : 'unknown',
      },
    },
      el('div', { class: 'card__body' },
        el('div', { class: 'section__title', text: '安全' }),
        el('p', { class: 'hint', text: '面板鉴权开关。关闭后访问边界仅由 mTLS/网络层承担；CSRF 仍保留。' }),
        el('dl', { class: 'kv' },
          el('dt', { text: '鉴权状态' }), el('dd', {}, statusBadge),
          el('dt', { text: '生效来源' }), el('dd', {},
            el('span', { class: `badge ${src.badge}`, text: src.label }),
            el('span', { class: 'hint', text: ' 优先级：面板设置 > 环境变量 > 默认值' })),
          el('dt', { text: '凭据' }), el('dd', { text: credential }),
        ),
        authErr
          ? el('div', { class: 'form-error', text: `鉴权状态读取失败：${explainAuthError(authErr)}` })
          : null,
        el('div', { class: 'manage-security__actions' },
          el('div', { class: 'segmented', attrs: { role: 'group', 'aria-label': '面板鉴权开关' } },
            btnDisable, btnEnable),
          resetBtn,
        ),
      ),
    );
  }

  function openEnableAuth() {
    const pwd = el('input', {
      class: 'confirm-box__value', type: 'password', placeholder: '管理密码（≥12 字符）',
      style: 'width:100%', attrs: { autocomplete: 'new-password' },
    });
    const pwd2 = el('input', {
      class: 'confirm-box__value', type: 'password', placeholder: '再次输入管理密码',
      style: 'width:100%', attrs: { autocomplete: 'new-password' },
    });
    const errBox = el('div', { class: 'form-error', style: { display: 'none' } });
    const submit = el('button', {
      class: 'btn btn--primary', type: 'button', text: '开启鉴权',
      attrs: { disabled: 'disabled' },
    });
    const syncGate = () => {
      const lenOk = String(pwd.value || '').length >= 12;
      const same = String(pwd.value || '') === String(pwd2.value || '');
      if (lenOk && same) submit.removeAttribute('disabled');
      else submit.setAttribute('disabled', 'disabled');
      return lenOk && same;
    };
    pwd.addEventListener('input', syncGate);
    pwd2.addEventListener('input', syncGate);
    const doEnable = async () => {
      if (!syncGate() || authBusy) return;
      authBusy = true;
      submit.setAttribute('disabled', 'disabled');
      errBox.style.display = 'none';
      try {
        await api.enableAuth(String(pwd.value));
        toast('已开启面板鉴权');
        pwd.value = '';
        pwd2.value = '';
        m.close();
        await refreshAll();
      } catch (err) {
        errBox.textContent = explainAuthError(err);
        errBox.style.display = '';
      } finally {
        authBusy = false;
        syncGate();
      }
    };
    submit.addEventListener('click', doEnable);
    const hasOld = auth && auth.has_token === true;
    const body = el('div', { class: 'confirm-box' }, [
      el('div', { class: 'confirm-box__row' }, [
        el('div', { class: 'confirm-box__label', text: '开启面板鉴权' }),
        el('div', {
          class: 'confirm-box__body',
          text: '设置管理密码（至少 12 字符）。提交后浏览器将记住登录态（30 天）；'
            + '密码不回显、不写日志。'
            + (hasOld ? ' 检测到既有 token，输入新密码将轮换旧凭据。' : ''),
        }),
      ]),
      pwd, pwd2, errBox,
    ]);
    const m = openModal({
      title: '开启鉴权',
      body,
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => m.close() }),
        submit,
      ],
    });
    setTimeout(() => pwd.focus(), 30);
  }

  function openDisableAuth() {
    const body = el('div', { class: 'confirm-box' }, [
      el('div', { class: 'confirm-box__row' }, [
        el('div', { class: 'confirm-box__label', text: '关闭面板鉴权' }),
        el('div', {
          class: 'confirm-box__body',
          text: '关闭后任何能访问本面板的人都可以管理空间；安全边界仅由 mTLS/网络层承担。'
            + 'CSRF（跨源校验）仍保留，凭据文件保留盘上（可再次开启复用）。',
        }),
      ]),
    ]);
    const doDisable = async () => {
      if (authBusy) return;
      authBusy = true;
      try {
        await api.disableAuth();
        toast('已关闭面板鉴权（边界=mTLS）');
        m.close();
        await refreshAll();
      } catch (err) {
        toast(explainAuthError(err), { kind: 'error' });
      } finally {
        authBusy = false;
      }
    };
    const m = openModal({
      title: '关闭鉴权',
      body,
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => m.close() }),
        el('button', { class: 'btn btn--danger', type: 'button', text: '关闭鉴权', onClick: doDisable }),
      ],
    });
  }

  function openResetAuth() {
    const body = el('div', { class: 'confirm-box' }, [
      el('div', { class: 'confirm-box__row' }, [
        el('div', { class: 'confirm-box__label', text: '恢复跟随环境变量' }),
        el('div', {
          class: 'confirm-box__body',
          text: '清除面板持久值（auth-mode.json），回落到「环境变量 WEBUI_AUTH > 默认值」的下一层。'
            + '若 env=1 且盘上无合法凭据，系统会要求先设置管理密码。',
        }),
      ]),
    ]);
    const doReset = async () => {
      if (authBusy) return;
      authBusy = true;
      try {
        await api.resetAuthMode();
        toast('已清除面板覆盖，恢复跟随 env/默认值');
        m.close();
        await refreshAll();
      } catch (err) {
        toast(explainAuthError(err), { kind: 'error' });
      } finally {
        authBusy = false;
      }
    };
    const m = openModal({
      title: '恢复跟随 env',
      body,
      footer: [
        el('button', { class: 'btn', type: 'button', text: '取消', onClick: () => m.close() }),
        el('button', { class: 'btn btn--primary', type: 'button', text: '清除面板覆盖', onClick: doReset }),
      ],
    });
  }

  // ---------- 渲染 ----------
  function rowFor(n) {
    const spaceId = spaceIdOf(n);
    const name = spaceLabelOf(n);
    // 批14 R-6（D-10 通用口径）：seats_online/seats_total 即通用口径
    // （批10 R-1 all 字段双轨退役）。
    const online = Number(n.seats_online);
    const total = Number(n.seats_total);
    const badges = [];
    if (Number.isFinite(online) && Number.isFinite(total) && total > 0) {
      badges.push(el('span', {
        class: `badge ${online > 0 ? 'badge--ok' : 'badge--ghost'}`,
        attrs: { title: '在线=心跳新鲜且非幽灵（通用口径）' },
        text: `${online}/${total}`,
      }));
    }
    const unread = Number(n.unread);
    if (Number.isFinite(unread) && unread > 0) {
      badges.push(el('span', { class: 'badge badge--accent', text: `未读 ${unread}` }));
    }
    return el('div', { class: 'manage-row', dataset: { ns: spaceId, spaceId } },
      el('span', { class: 'manage-row__name', attrs: { title: name }, text: name }),
      ...badges,
      el('span', { class: 'manage-row__spacer' }),
      el('button', {
        class: 'btn btn--sm', type: 'button', text: '改名',
        attrs: { 'data-action': 'rename', 'data-ns': spaceId },
        onClick: () => openRename(spaceId, name),
      }),
      el('button', {
        class: 'btn btn--sm', type: 'button', text: '隐藏（可逆）',
        attrs: { 'data-action': 'hide', 'data-ns': spaceId },
        onClick: () => openHide(spaceId, name),
      }),
      el('button', {
        class: 'btn btn--sm btn--danger', type: 'button', text: '彻底删除…',
        attrs: { 'data-action': 'purge', 'data-ns': spaceId },
        onClick: () => openPurge(spaceId, name),
      }),
    );
  }

  function render() {
    if (destroyed) return;
    root.replaceChildren();
    root.appendChild(el('div', { class: 'page-head' },
      el('span', { class: 'hint', text: '空间管理' }),
    ));

    const banner = authOffBanner();
    if (banner) root.appendChild(banner);

    root.appendChild(el('div', { class: 'card' },
      el('div', { class: 'card__body' },
        el('div', { class: 'card__head-row' },
          el('div', { class: 'section__title', text: '空间列表' }),
          el('span', { class: 'manage-head__spacer' }),
          el('button', {
            class: 'btn btn--primary btn--sm', type: 'button', text: '＋新建空间',
            attrs: { 'data-action': 'create' },
            onClick: openCreate,
          }),
        ),
        el('p', { class: 'hint', text: '「彻底删除」不可逆，需逐字确认；「隐藏」仅移出面板，数据保留。' }),
        loading
          ? el('div', { class: 'hint', text: '加载中…' })
          : (loadErr
            ? el('div', { class: 'form-error', text: `列表加载失败：${explain(loadErr, { action: '加载' })}` })
            : (spaces.length
              ? el('div', { class: 'manage-list' }, ...spaces.map(rowFor))
              : el('div', { class: 'hint', text: '暂无空间（点卡片头部「新建空间」创建第一个）。' }))),
        hiddenSec.el,
      ),
    ));

    root.appendChild(mcp.el);
    root.appendChild(securityCard());
    // 批56：OAuth 卡固定置底——b39 探针强断言 #mcp-enroll 后紧邻「安全」卡，顺序不可变。
    root.appendChild(oauth.el);
  }

  const cachedNs = swrCache.peek(CACHE_KEYS.namespaces(true));
  if (cachedNs) {
    spaces = Array.isArray(cachedNs.namespaces) ? cachedNs.namespaces : [];
    hiddenSec.setNames(Array.isArray(cachedNs.hidden) ? cachedNs.hidden : []);
    loading = false;
  }
  const cachedAuth = swrCache.peek(CACHE_KEYS.manageHealth);
  if (cachedAuth) auth = cachedAuth.auth || null;
  render();
  load(Boolean(cachedNs));
  loadAuth(Boolean(cachedAuth));

  return {
    destroy() {
      destroyed = true;
      mcp.destroy();
      oauth.destroy();
      hiddenSec.destroy();
    },
    refresh() { return refreshAll(); },
  };
}
