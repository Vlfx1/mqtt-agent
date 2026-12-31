/**
 * 批14 T3（R-5/V-5）事件摘要语义化验收探针——node 直跑（.cjs）。
 *
 * 判据（spec §四 T3 / §六 V-5）：
 *   ① 7 admin action × result 变体 + 6 manage kind + 缺字段兜底——
 *      summarizeEvent 摘要必须「非 JSON + 逐字段精确匹配」（含人裁样例：
 *      container_update/rebuild/ok 须呈现 action_name 与 from_ver→to_ver）；
 *   ② title 保留原文 / 落库不变 = 既有 eventRow 行为不动（本探针只测共享层）；
 *   ③ mutation-red 由矩阵格 b14-events-summary 承担：改坏 KIND_LABEL /
 *      admin 模板后同一探针必须 rc1（锚点在本文件头部注释声明）。
 *
 * 用法：
 *   node b14_events_summary_probe.cjs --module <events.js 路径>
 * 输出：单行 __B14_R5__=<json>（ok/total/failed/results）；全绿 rc0 / 任一失败 rc1。
 * 变异锚点（矩阵格用）：`space_create: '创建 Space'`、`容器更新${name`。
 */
const fs = require('fs');
const path = require('path');
const { pathToFileURL } = require('node:url');

const args = process.argv.slice(2);
const getArg = (n) => {
  const i = args.indexOf(n);
  return i >= 0 ? args[i + 1] : null;
};
const modulePath = getArg('--module');

function out(ok, results) {
  const failed = results.filter((r) => !r.ok);
  console.log('__B14_R5__=' + JSON.stringify({
    ok, total: results.length, failed: failed.length,
    failedNames: failed.map((r) => r.name),
  }));
  process.exit(ok ? 0 : 1);
}

(async () => {
  const results = [];
  const check = (name, got, want) => {
    const s = String(got);
    // 非 JSON 守卫：摘要不得以 { 开头（原始 JSON 兜底即翻红）
    const notJson = !/^\s*\{/.test(s);
    results.push({ name, ok: (got === want) && notJson, got: s, want });
  };

  if (!modulePath || !fs.existsSync(modulePath)) {
    results.push({ name: 'module-load', ok: false, got: String(modulePath), want: '存在的 events.js 路径' });
    out(false, results);
    return;
  }
  const mod = await import(pathToFileURL(path.resolve(modulePath)).href);
  if (typeof mod.summarizeEvent !== 'function') {
    results.push({ name: 'export-summarizeEvent', ok: false, got: typeof mod.summarizeEvent, want: 'function' });
    out(false, results);
    return;
  }
  const se = mod.summarizeEvent;

  // ── admin 7 action × result 变体（写口双源字段面：_audit_admin + _cli_audit）──
  const R5 = [
    ['admin/login-ok', 'admin',
      { action: 'login', remote: '127.0.0.1', path: '/api/admin/login', result: 'ok' },
      '登录 · from 127.0.0.1 · ok'],
    ['admin/login-cli（CLI 路照显）', 'admin',
      { action: 'login', remote: 'cli', path: '/api/admin/login', result: 'ok' },
      '登录 · from cli · ok'],
    ['admin/logout-ok', 'admin',
      { action: 'logout', remote: '127.0.0.1', path: '/api/admin/logout', result: 'ok' },
      '登出 · from 127.0.0.1 · ok'],
    ['admin/token-rotate', 'admin',
      { action: 'token_rotate', remote: '127.0.0.1', path: '/api/admin/rotate', result: 'ok',
        via: 'http', old_token_id: 'abcd1234', new_token_id: 'ef567890' },
      'token 轮换（http） · from 127.0.0.1 · 新 ef567890 · ok'],
    ['admin/retention-bad-keep-n', 'admin',
      { action: 'update_retention_set', remote: '127.0.0.1', path: '/api/admin/update', result: 'bad-keep-n' },
      '更新保留策略 · bad-keep-n'],
    ['admin/retention-unreachable', 'admin',
      { action: 'update_retention_set', remote: '127.0.0.1', path: '/api/admin/update',
        result: 'updater-unreachable', keep_n: 3 },
      '更新保留策略 keep_n=3 · updater-unreachable'],
    ['admin/retention-ok', 'admin',
      { action: 'update_retention_set', remote: '127.0.0.1', path: '/api/admin/update',
        result: 'ok', keep_n: 5 },
      '更新保留策略 keep_n=5 · ok'],
    ['admin/container-bad-tag', 'admin',
      { action: 'container_update', remote: '127.0.0.1', path: '/api/admin/update/rebuild',
        result: 'bad-tag', to_ver: 'v9.9.9' },
      '容器更新 —→v9.9.9 · bad-tag'],
    ['admin/container-confirm-mismatch', 'admin',
      { action: 'container_update', remote: '127.0.0.1', path: '/api/admin/update/rebuild',
        result: 'confirm-mismatch', to_ver: 'v0.6.3' },
      '容器更新 —→v0.6.3 · confirm-mismatch'],
    ['admin/container-bad-image', 'admin',
      { action: 'container_update', remote: '127.0.0.1', path: '/api/admin/update/rollback',
        result: 'bad-image', action_name: 'rollback', image: 'rollback-20261121-174' },
      '容器更新 rollback image=rollback-20261121-174 · bad-image'],
    ['admin/container-unreachable', 'admin',
      { action: 'container_update', remote: '127.0.0.1', path: '/api/admin/update/rebuild',
        result: 'updater-unreachable', action_name: 'rebuild' },
      '容器更新 rebuild · updater-unreachable'],
    ['admin/container-ok-rebuild（人裁样例）', 'admin',
      { action: 'container_update', remote: '127.0.0.1', path: '/api/admin/update/rebuild',
        result: 'ok', token_id: 'e2b2624f', action_name: 'rebuild',
        to_ver: 'v0.6.3', from_ver: 'v0.6.2' },
      '容器更新 rebuild v0.6.2→v0.6.3 · ok'],
    ['admin/auth-mode-panel', 'admin',
      { action: 'auth_mode_change', remote: '127.0.0.1', path: '/api/admin/auth-mode',
        result: 'ok', from: 'on', to: 'off' },
      '鉴权模式变更 on→off · ok'],
    ['admin/auth-mode-cli（_cli_audit 双写口）', 'admin',
      { action: 'auth_mode_change', remote: 'cli', path: 'C:/data/auth_mode.json',
        result: 'ok', from: 'off', to: 'on', source: 'panel' },
      '鉴权模式变更 off→on · ok · panel'],
    ['admin/auth-denied', 'admin',
      { action: 'auth_denied', remote: '127.0.0.1', path: '/api/seats',
        result: 'denied', reason: 'login-bad-token' },
      '鉴权拒绝 · login-bad-token'],
  ];

  // ── 6 manage kind（KIND_LABEL 模板；D-13 校准文案 + 批42 seat_archived）──
  const MANAGE = [
    ['manage/space-create', 'space_create', {}, '创建 Space'],
    ['manage/space-revive', 'space_revive', { result: 'ok' }, '复活 Space · ok'],
    ['manage/space-hide', 'space_hide', {}, '隐藏 Space'],
    ['manage/space-purge', 'space_purge', {}, '清理 Space'],
    ['manage/card-delete', 'card_delete', {}, '删除席位卡'],
    ['manage/seat-archived', 'seat_archived', { seat_id: 'zcode-exp' }, '席位软归档'],
  ];

  // ── 缺字段兜底（绝不回落 JSON）──
  const EDGE = [
    ['edge/admin-empty-detail', 'admin', {}, '— · —'],
    ['edge/admin-null-detail', 'admin', null, '—'],
    ['edge/container-result-only', 'admin', { action: 'container_update', result: '502' }, '容器更新 · 502'],
    ['edge/unknown-kind-fallback', 'sample', { online_ai: 0, total_ai: 0 }, 'sample'],
  ];

  for (const [name, kind, detail, want] of [...R5, ...MANAGE, ...EDGE]) {
    check(name, se(kind, detail), want);
  }

  out(results.every((r) => r.ok), results);
})().catch((e) => {
  console.error('✗ 探针异常：' + (e && e.message || e));
  console.log('__B14_R5__=' + JSON.stringify({ ok: false, total: 0, failed: 1, failedNames: ['probe-exception'] }));
  process.exit(1);
});
