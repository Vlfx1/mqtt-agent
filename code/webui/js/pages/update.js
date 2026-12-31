// pages/update.js —— 运维区：容器更新检查 + 手动更新（#/update）
//
// v0.5.0 批5 S-D（拆槽单 §二 S-D；需求单 §二 2.1-2.3/§七裁定2/§十终裁）
//   契约（webui→边车代理，api.js 四方法）：
//   ① GET  api/admin/update/status             ⇒ {state,busy,versions,rollback_candidates,…}
//   ② POST api/admin/update/rebuild {tag,confirm} ⇒ 202 受理 / 409 busy /
//      422 bad-tag|confirm-mismatch / 502 updater-unreachable
//   ③ POST api/admin/update/rollback {image}    ⇒ 202 / 422 image-not-allowed / 502
//   ④ POST api/admin/update/cleanup {image}     ⇒ 200 removed / 404 missing / 502
//
// 纪律：
//   · 版本号**逐字确认**门（§2.3）：输入必须与 tag 完全相等才放行——与 A-6b purge
//     同哲学：前端 disabled 只是体验层，后端权威门不可信前端；
//   · 进度=轮询状态机（更新会重启 webui 自身，SSE 必断——§78 裁定轮询）；
//   · B8 R-5：人裁 2026-11-15 改判 §224——升级成功且 health 过后按保留策略自动
//     清理至 N 个 rollback 快照（N 面板可配，缺省 3，合法域 1~10）；手动逐个
//     清理入口保留；失败不清；版本镜像本批零删除动作；
//   · 502 不静默（显示「更新服务不可用」+重试钮）；busy=409 文案与 401/403 分开。

import { api, extractError } from '../api.js';
import { el, openModal, toast, errorMessage } from '../ui.js';

const POLL_ACTIVE_MS = 3000;   // rebuilding/rolling_back 中的进度轮询
const POLL_IDLE_MS = 30000;    // 空闲时的版本检查轮询
const ACTIVE_STATES = new Set(['rebuilding', 'rolling_back']);

const STATE_LABEL = {
  idle: '空闲',
  rebuilding: '正在重建…',
  rolling_back: '正在回滚…',
  succeeded: '成功',
  failed_rolled_back: '失败（已自动回滚）',
  failed: '失败',
  failed_red: '严重：回滚后仍不健康——需人工介入',
};

function explainError(err, { action = '' } = {}) {
  const status = err && err.status;
  const info = extractError(err && err.payload);
  const code = info.legacyCode || info.code;
  if (status === 401) return '需要管理凭据（管理密码 / admin token）：请注入后重试';
  if (status === 403) return 'CSRF/跨源拒绝：请刷新页面后重试';
  if (status === 409 || status === 429 || code === 'busy') return '更新正在执行，请稍候。';
  if (code === 'confirm-mismatch') return '确认串与版本号不一致：请逐字输入目标版本号';
  if (code === 'bad-tag') return '版本号不合法（仅接受 vX.Y.Z）';
  if (code === 'image-not-allowed') return '回滚镜像名不合法（仅接受 rollback-<ts>）';
  if (code === 'keep-out-of-range' || code === 'bad-keep'
    || String(code || '').includes('keep_n')) {
    return '保留个数须为 1~10 的整数';
  }
  if (status === 502 || code === 'updater-unreachable') return '更新服务不可用（更新执行组件未运行或连接失败）';
  if (status === 404 || code === 'rollback_image_missing') return '目标回滚镜像不存在（可能已被清理）';
  return info.message || errorMessage(err) || `${action}失败`;
}

export function mount(container, ctx) {
  let destroyed = false;
  const root = el('div', { class: 'page-inner' });
  container.appendChild(root);

  let status = null;          // 最近一次 /status 载荷
  let statusErr = null;       // 502/网络错
  let pollTimer = null;
  let keepN = 3;              // B8 R-5：保留个数 N（GET /retention；缺省 3）

  // ---------- 数据 ----------
  async function loadRetention() {
    try {
      const r = await api.getUpdateRetention();
      const n = Number(r && (r.keep_n ?? r.retention_keep ?? r.keep));
      if (Number.isFinite(n) && n >= 1) keepN = n;
    } catch {
      // 边车不可达（502）/网络错：保留缺省 3 并照常渲染；保存动作仍走同一
      // 端点的 admin+CSRF+权威校验门（失败会显式 toast）。
    }
  }

  async function poll() {
    try {
      const s = await api.getUpdateStatus();
      if (destroyed) return;
      status = s;
      statusErr = null;
    } catch (err) {
      if (destroyed) return;
      statusErr = err;
    }
    await loadRetention();
    if (destroyed) return;
    render();
    schedule();
  }

  function schedule() {
    clearTimeout(pollTimer);
    if (destroyed) return;
    // P2-1（coord 互审备修）：busy=True 也按 active 档轮询——受理 202 后边车
    // 状态机可能尚未落 rebuilding，只看 state 会按 idle 30s 迟滞首帧进度。
    const active = status && (ACTIVE_STATES.has(status.state) || status.busy);
    pollTimer = setTimeout(poll, active ? POLL_ACTIVE_MS : POLL_IDLE_MS);
  }

  // ---------- 动作 ----------
  function openRebuild(tag) {
    const input = el('input', {
      class: 'input', type: 'text', attrs: { placeholder: tag, autocomplete: 'off' },
    });
    const submit = el('button', {
      class: 'btn btn--danger btn--sm', type: 'button', text: '确认更新',
      attrs: { disabled: true },
    });
    const modal = openModal({
      title: `更新到 ${tag}`,
      body: el('div', {},
        el('p', { class: 'hint', text: '更新将重建并重启 broker+webui 双容器（秒级中断，QoS1 信件排队不丢）。' }),
        el('p', { class: 'hint', text: `危险区：请逐字输入目标版本号「${tag}」以确认。` }),
        input,
      ),
      footer: [submit],
    });
    // 双层门（沿槽H P3-3 教训：disabled 属性 + 早退都要有）
    const syncGate = () => {
      const matched = String(input.value || '') === tag;
      if (matched) submit.removeAttribute('disabled');
      else submit.setAttribute('disabled', 'true');
      return matched;
    };
    input.addEventListener('input', syncGate);
    submit.addEventListener('click', async () => {
      if (!syncGate()) return;   // 早退层：不发 POST
      submit.setAttribute('disabled', 'true');
      try {
        await api.updateRebuild(tag, input.value);
        toast(`更新已受理：${tag}`);
        modal.close();
        poll();
      } catch (err) {
        submit.removeAttribute('disabled');
        toast(explainError(err, { action: '更新' }), { kind: 'error' });
      }
    });
  }

  function openRollback(image) {
    const modal = openModal({
      title: `回滚到 ${image}`,
      body: el('p', { class: 'hint', text: '镜像 tag 回切，秒级完成；数据不随回滚。' }),
      footer: [
        el('button', {
          class: 'btn btn--sm', type: 'button', text: '取消',
          onClick: () => modal.close(),
        }),
        el('button', {
          class: 'btn btn--danger btn--sm', type: 'button', text: '确认回滚',
          onClick: async (ev) => {
            ev.target.setAttribute('disabled', 'true');
            try {
              await api.updateRollback(image);
              toast(`回滚已受理：${image}`);
              modal.close();
              poll();
            } catch (err) {
              ev.target.removeAttribute('disabled');
              toast(explainError(err, { action: '回滚' }), { kind: 'error' });
            }
          },
        }),
      ],
    });
  }

  function openCleanup(image) {
    const modal = openModal({
      title: `清理 ${image}`,
      body: el('p', { class: 'hint', text: '显式删除该回滚镜像；自动清理按保留策略执行。' }),
      footer: [
        el('button', { class: 'btn btn--sm', type: 'button', text: '取消', onClick: () => modal.close() }),
        el('button', {
          class: 'btn btn--danger btn--sm', type: 'button', text: '确认清理',
          onClick: async (ev) => {
            ev.target.setAttribute('disabled', 'true');
            try {
              await api.updateCleanup(image);
              toast(`已清理：${image}`);
              modal.close();
              poll();
            } catch (err) {
              ev.target.removeAttribute('disabled');
              toast(explainError(err, { action: '清理' }), { kind: 'error' });
            }
          },
        }),
      ],
    });
  }

  // ---------- 渲染 ----------
  function versionCard() {
    const v = (status && status.versions) || {};
    const cur = v.current || '—';
    const latest = v.latest == null ? '无法获取' : v.latest;
    const upToDate = Boolean(v.up_to_date);
    // 批24 R-3b（D-4）：删除旧边车时代的第三栏（该字段在 host 形态恒 None，
    // 待升级态会渲染「无法获取」假故障感）。仅保留「当前版本」「最新可用」
    // 两栏；`latest == null` 的真实降级文案必须保留（取不到 remote-latest.txt
    // 时才显示「无法获取」）。
    const canUpdate = !upToDate && v.latest && !statusErr;
    const busy = Boolean(status && status.busy) || ACTIVE_STATES.has(status && status.state);
    return el('div', { class: 'card' },
      el('div', { class: 'card__body' },
        el('div', { class: 'section__title', text: '容器更新' }),
        el('div', { class: 'update-grid' },
          el('div', {}, el('span', { class: 'hint', text: '当前版本' }), el('div', { class: 'update-ver', text: cur })),
          el('div', {}, el('span', { class: 'hint', text: '最新可用' }), el('div', { class: 'update-ver', text: latest })),
        ),
        busy
          ? el('div', { class: 'hint', text: '更新执行中，按钮已禁用。' })
          : el('button', {
            class: 'btn btn--primary btn--sm', type: 'button',
            text: upToDate ? '已是最新' : `立即更新 → ${v.latest || ''}`,
            attrs: { disabled: canUpdate ? null : 'true' },
            onClick: () => canUpdate && openRebuild(v.latest),
          }),
      ),
    );
  }

  function progressCard() {
    if (!status || (!ACTIVE_STATES.has(status.state) && !status.result)) return null;
    const st = status.state;
    const cls = st === 'failed_red' ? 'form-error' : 'update-progress';
    const events = (status.events || []).slice(-6);
    // 批17 T2（R-2 ①'）：host update.sh 共存自检告警（status.note，如
    // "coexist-detected: updater-container;updater-volume-files"）。
    // 只加一行提示，不阻塞卡片其它内容渲染（P-3 告警不拒绝语义的面板侧）。
    const coexistNote = status.note;
    // 批22 T3（R-1b，D-B）：自愈三态结论（status.verdict，如 'pass' /
    // 'self-healed' / 'refuse:tag-unreachable'）。与共存告警并存不互斥——
    // 一次 rebuild 既可能 self-healed 又可能带残留告警。
    // ⚠️ 无 verdict 的写入点（idle/accepted）host 不写该键 ⇒ undefined，不渲染。
    const verdict = status.verdict;
    return el('div', { class: 'card' },
      el('div', { class: 'card__body' },
        el('div', { class: 'section__title', text: '进度' }),
        el('div', { class: cls, text: `${STATE_LABEL[st] || st}${status.target ? `（目标 ${status.target}）` : ''}` }),
        verdict
          ? el('div', {
            class: String(verdict).startsWith('refuse:') ? 'form-error' : 'hint',
            attrs: { 'data-role': 'update-verdict' },
            text: `自检结论：${verdict}`,
          })
          : null,
        coexistNote
          ? el('div', {
            class: 'form-error',
            attrs: { 'data-role': 'coexist-note' },
            text: `共存告警：${coexistNote}`,
          })
          : null,
        events.length
          ? el('ul', { class: 'update-events' },
            ...events.map((e) => el('li', { class: 'hint', text: `${e.event}/${e.action || '—'}${e.ok === false ? ' ✗' : e.ok === true ? ' ✓' : ''}` })))
          : null,
      ),
    );
  }

  // B8 R-5：保留个数 N 的当前值（GET /api/admin/update/retention 的 keep_n；
  // 边车不可达/坏值回落缺省 3）。
  function keepOf() {
    return Number.isFinite(Number(keepN)) && Number(keepN) >= 1 ? Number(keepN) : 3;
  }

  // B8 R-5：镜像保留策略卡（N 输入 + 超限提示；面板可配缺省 3，域 1~10）。
  function retentionCard() {
    const keep = keepOf();
    const cands = (status && status.rollback_candidates) || [];
    const over = cands.length > keep;
    const input = el('input', {
      class: 'input', type: 'number', min: '1', max: '10', value: String(keep),
      style: { width: '88px' },
      attrs: { 'aria-label': 'rollback 快照保留个数', 'data-role': 'keep-input' },
    });
    const save = el('button', {
      class: 'btn btn--primary btn--sm', type: 'button', text: '保存',
      attrs: { 'data-role': 'keep-save' },
      onClick: async () => {
        const n = Math.trunc(Number(input.value));
        if (!Number.isFinite(n) || n < 1 || n > 10) {
          toast('保留个数须为 1~10 的整数', { kind: 'error' });
          return;
        }
        save.setAttribute('disabled', 'true');
        try {
          await api.updateKeep(n);
          keepN = n;
          toast(`保留个数已更新为 ${n}`);
          poll();
        } catch (err) {
          save.removeAttribute('disabled');
          toast(explainError(err, { action: '保存保留个数' }), { kind: 'error' });
        }
      },
    });
    return el('div', { class: 'card' },
      el('div', { class: 'card__body' },
        el('div', { class: 'section__title', text: '镜像保留策略' }),
        el('p', { class: 'hint', text: '升级成功且健康检查通过后，自动清理旧镜像快照，保留最新 N 个（缺省 3，范围 1~10）。失败不清；当前版本镜像不自动删除。' }),
        over
          ? el('p', {
            class: 'form-error',
            attrs: { 'data-role': 'keep-over-limit' },
            text: `当前 ${cands.length} 个 rollback 快照，超过保留上限 ${keep}——下次升级成功后将自动清理至 ${keep} 个。`,
          })
          : null,
        el('div', { class: 'row', style: { alignItems: 'center', gap: '8px' } },
          el('label', { class: 'hint', text: '保留个数 N' }), input, save,
          el('span', { class: 'hint', text: `当前 ${keep} 个（现存 ${cands.length} 个快照）` }),
        ),
      ),
    );
  }

  function rollbackCard() {
    const cands = (status && status.rollback_candidates) || [];
    if (!cands.length) return null;
    return el('div', { class: 'card' },
      el('div', { class: 'card__body' },
        el('div', { class: 'section__title', text: '回滚与清理' }),
        el('p', { class: 'hint', text: '旧镜像快照可回滚；升级成功后按保留策略自动清理至 N 个（缺省 3）。' }),
        el('div', { class: 'manage-list' },
          ...cands.map((c) => el('div', { class: 'manage-row' },
            el('span', { class: 'update-ver', text: c.image }),
            el('span', { class: 'hint', text: `${c.created || ''} · ${c.size || ''}` }),
            el('span', { class: 'manage-row__spacer' }),
            el('button', {
              class: 'btn btn--sm', type: 'button', text: '回滚到此',
              onClick: () => openRollback(c.tag),
            }),
            el('button', {
              class: 'btn btn--danger btn--sm', type: 'button', text: '清理',
              onClick: () => openCleanup(c.tag),
            }),
          ))),
      ),
    );
  }

  function render() {
    if (destroyed) return;
    root.replaceChildren();
    root.appendChild(el('div', { class: 'page-head' },
      el('span', { class: 'hint', text: '面板内检查更新与手动更新。' }),
    ));
    if (statusErr) {
      root.appendChild(el('div', { class: 'card' },
        el('div', { class: 'card__body' },
          el('div', { class: 'form-error', text: `更新服务不可用：${explainError(statusErr)}` }),
          el('button', { class: 'btn btn--sm', type: 'button', text: '重试', onClick: poll }),
        ),
      ));
    } else if (!status) {
      root.appendChild(el('div', { class: 'card' }, el('div', { class: 'card__body' },
        el('div', { class: 'hint', text: '加载中…' }))));
    } else {
      root.appendChild(versionCard());
      const p = progressCard();
      if (p) root.appendChild(p);
      const rb = rollbackCard();
      if (rb) root.appendChild(rb);
      root.appendChild(retentionCard());
    }
  }

  render();
  poll();

  return {
    destroy() { destroyed = true; clearTimeout(pollTimer); },
    refresh() { return poll(); },
  };
}
