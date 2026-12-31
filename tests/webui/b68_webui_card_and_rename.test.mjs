// 批68 T3 · WebUI 席位卡极简（5 中文 <dt> / 广播「是/否」/ 零悬停徽标与挤压串）与改名交互、XSS、路由容错验收。
// 零浏览器依赖：node:test + 真实 ui.js / space_render.js / space_seat_modal.js / api.js 动态 import + 共享内存 DOM 桩（dom_harness）。
import test, { after } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { pathToFileURL } from 'node:url';
import {
  JS_DIR, REPO_ROOT, WEBUI_DIR, baseSeat, createFakeDom, makeState, readText,
  textOf, waitFor, walk,
} from './dom_harness.mjs';

const WEBUI = WEBUI_DIR;
const JS = JS_DIR;
const urlOf = (rel) => pathToFileURL(path.join(JS, rel)).href;
const dom = createFakeDom();
after(() => dom.restore());
const ALL_NODES = dom.allNodes;
const makeNode = (tag = 'div', text = '') => dom.makeNode(tag, text);

function makeRenderers(seatList, extraState = {}) {
  const S = makeState(seatList, extraState);
  const rendererDom = {
    seatsList: makeNode('div'), seatsEl: makeNode('aside'),
    seatsToggle: makeNode('button'), seatsBackdrop: makeNode('div'),
  };
  return { S, dom: rendererDom };
}

function renderDetailOf(R, S, rendererDom, seat) {
  if (typeof R.renderSeatDetail === 'function') return R.renderSeatDetail(seat);
  S.expandedSeat = seat.id;
  R.renderSeats(true);
  const found = walk(rendererDom.seatsList).filter((n) => n._classes.has('seat__detail'));
  return found[found.length - 1] || null;
}

test('V-5-1: 席位行显 seat.name，零 seat__badge--minor，seat__meta 无旧挤压字段且保留发信按钮', async () => {
  const { createRenderers } = await import(urlOf('pages/space_render.js'));
  const seats = [baseSeat(), baseSeat({
    id: 'ag_0000ffff', name: '第二席中文名', broadcast: false, liveness: 'stale',
    worktree: 'another-wt-bad',
  })];
  const { S, dom: rendererDom } = makeRenderers(seats);
  const R = createRenderers(S, rendererDom, { openCompose() {} }, { loadAll() {} }, { ns: 'sp_89abcdef' });
  try {
    R.renderSeats(true);
    const all = walk(rendererDom.seatsList);
    assert.ok(!all.some((n) => n._classes.has('seat__badge--minor')), 'DOM 残留 seat__badge--minor');
    const titles = all.filter((n) => n._classes.has('seat__id')).map(textOf);
    assert.ok(titles.some((t) => t.includes('展示席名Rev')), `行标题未显 seat.name：${titles}`);
    assert.ok(!titles.some((t) => t.includes('should-not-appear-wt')), '行内泄出 worktree');
    const metas = all.filter((n) => n._classes.has('seat__meta'));
    assert.ok(metas.length >= 1, '未渲染 seat__meta');
    for (const m of metas) {
      const txt = textOf(m);
      for (const bad of ['should-not-appear-wt', 'inst-local-1', 'node-local', 'cloud-wake', 'master · inst-']) {
        assert.ok(!txt.includes(bad), `seat__meta 残留挤压串 ${bad}：${txt}`);
      }
    }
    const sendBtns = all.filter((n) => n._classes.has('seat__send'));
    assert.ok(sendBtns.length === seats.length, `seat__send 发信按钮丢失：${sendBtns.length}`);

    // 归档席位零 worktree
    S.archived = [baseSeat({ id: 'ag_arch0001', name: '归档席名', worktree: 'arch-wt-secret', archived_at: '2026-12-01T00:00:00+08:00' })];
    S.archivedOpen = true;
    R.renderSeats(true);
    const archWraps = walk(rendererDom.seatsList).filter((n) => n._classes.has('seat--archived'));
    assert.ok(archWraps.length === 1, '归档席位未渲染');
    assert.ok(!textOf(archWraps[0]).includes('arch-wt-secret'), `归档席残留 worktree：${textOf(archWraps[0])}`);
  } finally {
    R.dispose();
  }

  const css = readText(path.join(WEBUI, 'css/panels.css'));
  assert.ok(!css.includes('.seat__badge--minor'), 'panels.css 仍含 .seat__badge--minor 规则');
});

test('V-5-2: 详情精确 5 个全中文 <dt>（名称/说明/类型/状态/跨空间广播），广播是/否，零旧长文案与英文键', async () => {
  const { createRenderers } = await import(urlOf('pages/space_render.js'));
  for (const [bcast, wantText] of [[true, '是'], [false, '否']]) {
    const seat = baseSeat({ broadcast: bcast, kind: 'ai', liveness: 'fresh' });
    const { S, dom: rendererDom } = makeRenderers([seat]);
    const R = createRenderers(S, rendererDom, { openCompose() {} }, { loadAll() {} }, { ns: 'sp_89abcdef' });
    try {
      const detail = renderDetailOf(R, S, rendererDom, seat);
      assert.ok(detail, '详情节点未渲染');
      const dts = walk(detail).filter((n) => n._tag === 'dt').map((n) => textOf(n).trim());
      assert.deepEqual(dts, ['名称', '说明', '类型', '状态', '跨空间广播'], `<dt> 非精确 5 中文标签：${dts}`);
      const dds = walk(detail).filter((n) => n._tag === 'dd').map((n) => textOf(n).trim());
      assert.equal(dds.length, 5, `<dd> 数量非 5：${dds.length}`);
      assert.ok(dds[0].includes('展示席名Rev'), `名称项未显最新 name：${dds[0]}`);
      assert.ok(dds[2].includes('AI'), `类型项未中文化/AI：${dds[2]}`);
      assert.equal(dds[4].replace(/\s+/g, ''), wantText, `跨空间广播非「是/否」：${dds[4]}`);
      assert.ok(dds[3].length > 0 && !/^\d+$/.test(dds[3]), `状态项为空或纯数字：${dds[3]}`);
      const full = textOf(detail);
      assert.ok(!full.includes('可跨 ns 收发'), `详情残留旧长文案：${full}`);
      for (const k of ['worktree', 'capabilities', 'mqtt_agent_version', 'version', 'instance_id', 'node_name', 'connection_mode', 'holder']) {
        assert.ok(!dts.includes(k), `详情残留英文 <dt>：${k}`);
      }
    } finally {
      R.dispose();
    }
  }
  // 类型三分支文案映射（人类 / 网关）
  const { S, dom: rendererDom } = makeRenderers([baseSeat()]);
  const R = createRenderers(S, rendererDom, { openCompose() {} }, { loadAll() {} }, { ns: 'public' });
  try {
    const d1 = renderDetailOf(R, S, rendererDom, baseSeat({ kind: 'human' }));
    const d2 = renderDetailOf(R, S, rendererDom, baseSeat({ kind: 'gateway' }));
    const t1 = walk(d1).filter((n) => n._tag === 'dd').map(textOf)[2];
    const t2 = walk(d2).filter((n) => n._tag === 'dd').map(textOf)[2];
    assert.ok(t1.includes('人类') && t2.includes('网关'), `类型中文映射错：${t1} / ${t2}`);
  } finally {
    R.dispose();
  }
});

test('V-5-2 静态：code/webui/ 生产 JS/HTML 零「可跨 ns 收发」，前端 JS innerHTML 计数零新增', () => {
  const listFiles = (dir, exts) => {
    const out = [];
    for (const ent of fs.readdirSync(dir, { withFileTypes: true })) {
      const p = path.join(dir, ent.name);
      if (ent.isDirectory()) out.push(...listFiles(p, exts));
      else if (exts.includes(path.extname(ent.name))) out.push(p);
    }
    return out;
  };
  const prodFiles = listFiles(WEBUI, ['.js', '.html', '.css']);
  for (const p of prodFiles) {
    const t = readText(p);
    assert.ok(!t.includes('可跨 ns 收发'), `${path.relative(REPO_ROOT, p)} 残留「可跨 ns 收发」`);
  }
  const expected = { 'routes_canvas.js': 1, 'routes_drawer.js': 1, 'ui.js': 2 };
  for (const p of listFiles(JS, ['.js'])) {
    const name = path.basename(p);
    const cnt = readText(p).split('innerHTML').length - 1;
    assert.equal(cnt, expected[name] || 0, `${name} innerHTML 计数异常：${cnt}`);
  }
});

test('V-5-3 XSS：恶意 name/description 在席位行与详情中只生成文本节点、零 IMG/SCRIPT 元素、零 innerHTML 写入', async () => {
  const { createRenderers } = await import(urlOf('pages/space_render.js'));
  const evil = '<img src=x onerror="globalThis.__b68xss=1">';
  const evilScript = '<script>globalThis.__b68xss=2</script>';
  const seat = baseSeat({ name: evil, description: evilScript, broadcast: true });
  const { S, dom: rendererDom } = makeRenderers([seat]);
  const R = createRenderers(S, rendererDom, { openCompose() {} }, { loadAll() {} }, { ns: 'sp_89abcdef' });
  try {
    R.renderSeats(true);
    const detail = renderDetailOf(R, S, rendererDom, seat);
    const nodes = [...walk(rendererDom.seatsList), ...walk(detail)];
    assert.ok(!nodes.some((n) => n._tag === 'img' || n._tag === 'script'), 'XSS 生成了 img/script 元素节点');
    assert.ok(!nodes.some((n) => n._usedInnerHTML), 'XSS 路径使用了 innerHTML 赋值');
    assert.ok(nodes.some((n) => textOf(n).includes(evil)), '恶意 name 未作为纯文本呈现');
    assert.ok(nodes.some((n) => textOf(n).includes(evilScript)), '恶意 description 未作为纯文本呈现');
    for (const n of nodes) {
      assert.equal(n.attrs.onerror, undefined, '出现 onerror 事件属性');
      assert.equal(n.attrs.onclick, undefined, '出现 onclick 属性');
    }
    assert.equal(globalThis.__b68xss, undefined, 'XSS 脚本被执行');
  } finally {
    R.dispose();
  }
});

test('V-5-3: api.renameSpace / api.renameSeat 走 POST body 不可变 ID 端点；弹窗无旧字段且改名触发 rename 闭环', async () => {
  const apiMod = await import(urlOf('api.js'));
  const apiObj = apiMod.api || apiMod.default;
  const renameSpace = (apiObj && apiObj.renameSpace) || apiMod.renameSpace;
  const renameSeat = (apiObj && apiObj.renameSeat) || apiMod.renameSeat;
  assert.equal(typeof renameSpace, 'function', 'api 缺 renameSpace(spaceId, name)');
  assert.equal(typeof renameSeat, 'function', 'api 缺 renameSeat(spaceId, seatId, name)');

  const calls = [];
  const mockFetch = async (url, opts = {}) => {
    calls.push({ url: String(url), method: opts.method || 'GET', body: opts.body });
    const payload = { ok: true, space_id: 'sp_0123abcd', seat_id: 'ag_0123abcd', name: '新名', old_name: '旧名' };
    return {
      ok: true, status: 200, headers: { get: () => null },
      async text() { return JSON.stringify(payload); },
      async json() { return payload; },
    };
  };
  const prevFetch = globalThis.fetch;
  globalThis.fetch = mockFetch;
  try {
    await renameSpace('sp_0123abcd', '研发空间新名');
    await renameSeat('sp_0123abcd', 'ag_0123abcd', '新席位Rev');
    const sCall = calls.find((c) => c.method === 'POST' && c.url.includes('/api/spaces/rename'));
    const tCall = calls.find((c) => c.method === 'POST' && c.url.includes('/api/seats/rename'));
    assert.ok(sCall, `renameSpace 未 POST /api/spaces/rename：${calls.map((c) => c.url)}`);
    assert.ok(tCall, `renameSeat 未 POST /api/seats/rename：${calls.map((c) => c.url)}`);
    const sb = JSON.parse(sCall.body), tb = JSON.parse(tCall.body);
    assert.equal(sb.space_id, 'sp_0123abcd');
    assert.equal(sb.name, '研发空间新名');
    assert.equal(tb.space_id, 'sp_0123abcd');
    assert.equal(tb.seat_id, 'ag_0123abcd');
    assert.equal(tb.name, '新席位Rev');

    // 新建弹窗：不手填 id、无 worktree/capabilities；提交传 name 不传 worktree/id
    const modalMod = await import(urlOf('pages/space_seat_modal.js'));
    calls.length = 0;
    modalMod.openCreateSeatModal({ ns: 'sp_0123abcd', onDone() {} });
    const createRoots = ALL_NODES.filter((n) => n.dataset && n.dataset.seatModal === 'create');
    assert.ok(createRoots.length >= 1, '新建弹窗未渲染');
    const createRoot = createRoots[createRoots.length - 1];
    const fields = walk(createRoot).filter((n) => n._tag === 'input' && n.dataset.field).map((n) => n.dataset.field);
    for (const bad of ['worktree', 'capabilities', 'id']) {
      assert.ok(!fields.includes(bad), `新建弹窗残留字段 ${bad}：${fields}`);
    }
    assert.ok(fields.includes('name'), `新建弹窗缺 name 输入：${fields}`);
    const nameIn = walk(createRoot).find((n) => n._tag === 'input' && n.dataset.field === 'name');
    nameIn.value = '新建中文席A';
    const submit1 = walk(createRoot).find((n) => n._tag === 'button' && n._classes.has('btn--primary'));
    assert.ok(submit1, '新建弹窗无提交按钮');
    const isCreateSeatCall = (c) => c.method === 'POST' && /\/api\/seats(\?|$)/.test(
      new URL(c.url, 'http://x').pathname + (c.url.includes('?') ? '?' + c.url.split('?')[1] : ''));
    submit1.click();
    await waitFor(() => calls.some(isCreateSeatCall), 'create seat POST', 1500);
    const createApi = calls.find(isCreateSeatCall);
    assert.ok(createApi, `新建弹窗未调用创建 API：${calls.map((c) => c.url)}`);
    const cbody = JSON.parse(createApi.body || '{}');
    assert.equal(cbody.name, '新建中文席A');
    assert.ok(!('worktree' in cbody), `新建请求体仍带 worktree：${JSON.stringify(cbody)}`);
    assert.ok(!cbody.id, `新建请求体仍手填 id：${JSON.stringify(cbody)}`);

    // 编辑弹窗：无 worktree/capabilities，改 name 走 rename 闭环（直接或 edit 后调 rename）
    calls.length = 0;
    modalMod.openEditSeatModal({ ns: 'sp_0123abcd', seat: baseSeat({ space_id: 'sp_0123abcd' }), onDone() {} });
    const editRoots = ALL_NODES.filter((n) => n.dataset && n.dataset.seatModal === 'edit');
    assert.ok(editRoots.length >= 1, '编辑弹窗未渲染');
    const editRoot = editRoots[editRoots.length - 1];
    const efields = walk(editRoot).filter((n) => n._tag === 'input' && n.dataset.field).map((n) => n.dataset.field);
    assert.ok(!efields.includes('worktree') && !efields.includes('capabilities'), `编辑弹窗残留旧字段：${efields}`);
    const ename = walk(editRoot).find((n) => n._tag === 'input' && n.dataset.field === 'name');
    ename.value = '改名后Seat新名';
    const submit2 = walk(editRoot).find((n) => n._tag === 'button' && n._classes.has('btn--primary'));
    submit2.click();
    const isRenameOrEdit = (c) => {
      if (c.method !== 'POST') return false;
      if (!c.url.includes('/api/seats/rename') && !c.url.includes('/edit')) return false;
      try { return JSON.parse(c.body || '{}').name === '改名后Seat新名'; } catch { return false; }
    };
    await waitFor(() => calls.some(isRenameOrEdit), 'edit seat rename/edit POST', 1500);
    const urls = calls.map((c) => `${c.method} ${c.url} ${c.body || ''}`);
    const renameCalled = calls.some((c) => c.method === 'POST' && c.url.includes('/api/seats/rename')
      && JSON.parse(c.body || '{}').name === '改名后Seat新名');
    const editWithName = calls.some((c) => c.method === 'POST' && c.url.includes('/edit')
      && JSON.parse(c.body || '{}').name === '改名后Seat新名');
    assert.ok(renameCalled || editWithName, `编辑改名未走 rename/edit 闭环：${urls.join(' | ')}`);
  } finally {
    globalThis.fetch = prevFetch;
  }
});

test('V-5-3: 路由解析兼容旧 #/space/<中文 name> 与 space_id、畸形 % 不抛 URIError 不白屏', () => {
  const appSrc = readText(path.join(JS, 'app.js'));
  const startIdx = appSrc.indexOf('function validNs(');
  const endIdx = appSrc.indexOf('function navigate(');
  assert.ok(startIdx >= 0 && endIdx > startIdx, 'app.js 路由函数块边界未找到');
  const blockSrc = appSrc.slice(appSrc.lastIndexOf('const INSTANCE_ID_RE', startIdx), endIdx);

  function parseWithHash(hash) {
    const sandbox = {
      window: { location: { hash } },
      TextEncoder, URLSearchParams, decodeURIComponent,
    };
    vm.createContext(sandbox);
    vm.runInContext(`${blockSrc}\n;globalThis.__route = parseHash();`, sandbox);
    return sandbox.__route;
  }

  const legacyChinese = parseWithHash(`#/space/${encodeURIComponent('研发空间甲')}`);
  assert.equal(legacyChinese.page, 'space');
  assert.notEqual(legacyChinese.invalid, true, `合法中文 space URL 被判 invalid：${JSON.stringify(legacyChinese)}`);

  const uidRoute = parseWithHash('#/space/sp_0123abcd');
  assert.equal(uidRoute.page, 'space');
  const refVal = String(uidRoute.space_id ?? uidRoute.ns ?? '');
  assert.ok(refVal.includes('sp_0123abcd'), `space_id 路由未保留引用键：${JSON.stringify(uidRoute)}`);

  for (const badHash of ['#/space/bad%ZZref', '#/space/%E4%B8', '#/space/100%', '#/space/%F0%9F']) {
    const r = parseWithHash(badHash); // 若 URIError 逃逸此处直接抛红（白屏同源故障）
    assert.ok(r && typeof r.page === 'string' && r.page.length > 0, `畸形 % 路由未返回合法 page：${badHash}`);
  }
});

function sliceBetween(src, startMark, endMark) {
  const a = src.indexOf(startMark);
  const b = src.indexOf(endMark, a + startMark.length);
  assert.ok(a >= 0 && b > a, `app.js 切片边界缺失：${startMark} .. ${endMark}`);
  return src.slice(a, b);
}

function makeAppSliceRunner(stateObj, apiObj, cacheObj, swrCacheObj, CACHE_KEYSObj) {
  const appSrc = readText(path.join(JS, 'app.js'));
  const partResolve = sliceBetween(appSrc, 'function normCi(', 'function isKnownSpaceRef(');
  const partLocalRename = sliceBetween(appSrc, 'function eventSpaceId(', '// ---------- v0.4.0 A-6a');
  const partLabelTitle = sliceBetween(appSrc, 'function spaceLabelOf(', 'function parseHash()');
  const partSetTitle = sliceBetween(appSrc, 'function setTitle(', 'function renderRoute()');
  const partRefreshNs = sliceBetween(appSrc, 'async function refreshNamespaces(', 'async function refreshHealth(');
  const partHandlers = sliceBetween(appSrc, '    space_rename: (data) => {', '    seat: (data) => {');
  const docObj = { title: '' };
  const titleEl = { textContent: '' };
  const invalidated = [];
  const swrProxy = Object.assign(Object.create(swrCacheObj), {
    invalidate: (k) => { invalidated.push(String(k)); return swrCacheObj.invalidate(k); },
  });
  const sandbox = {
    console, TextEncoder, URLSearchParams, decodeURIComponent, Date, Promise, setTimeout, clearTimeout,
    state: stateObj, ctx: { markDataFresh() {} }, api: apiObj,
    sidebar: { setNamespaces() {}, setActive() {} },
    swrCache: swrProxy, CACHE_KEYS: CACHE_KEYSObj,
    els: { title: titleEl }, document: docObj, PAGE_TITLES: {}, window: globalThis.window,
    showStale() {}, toast() {}, renderRoute() {},
  };
  vm.createContext(sandbox);
  const code = `${partResolve}\n${partLocalRename}\n${partLabelTitle}\n${partSetTitle}\n${partRefreshNs}\n`
    + `const handlers = {\n${partHandlers}\n};\n`
    + `globalThis.__out = { resolveSpaceId, findSpaceByRef, handlers, refreshNamespaces };`;
  vm.runInContext(code, sandbox);
  return { out: sandbox.__out, doc: docObj, titleEl, invalidated };
}

test('V-5-3: 有 state.namespaces 时 space_id 精确优先于冲突 name_ci 解析', () => {
  const nsA = { space_id: 'sp_0123abcd', id: 'sp_0123abcd', ns: 'sp_0123abcd', name: '研发空间甲', name_ci: '研发空间甲' };
  const nsB = { space_id: 'sp_99990000', id: 'sp_99990000', ns: 'sp_99990000', name: 'SP_0123ABCD', name_ci: 'sp_0123abcd' };
  const stateObj = { namespaces: [nsB, nsA] }; // nsB 故意排前且 name_ci 撞 nsA 的 space_id
  const { out } = makeAppSliceRunner(stateObj, {}, {}, {}, {});
  const hit = out.findSpaceByRef('sp_0123abcd');
  assert.ok(hit === nsA || (hit && hit.space_id === 'sp_0123abcd' && hit.name === '研发空间甲'),
    `space_id 未优先于排前冲突 name_ci：${JSON.stringify(hit)}`);
  assert.equal(out.resolveSpaceId('sp_0123abcd'), 'sp_0123abcd');
  // 对照防恒等假绿：纯 name_ci 命中能正确解析到不可变 space_id；按 space_id 找另一项亦精确
  assert.equal(out.resolveSpaceId('研发空间甲'), 'sp_0123abcd');
  assert.equal(out.findSpaceByRef('研发空间甲').space_id, 'sp_0123abcd');
  assert.equal(out.findSpaceByRef('sp_99990000').name, 'SP_0123ABCD');
});

test('V-5-3: 模拟 space_rename/seat_rename SSE 后当前页即时刷新且无 404（严格 space_id 后端）', async () => {
  const fixedSP = 'sp_0123abcd';
  const seatId = 'ag_0123abcd';
  let curSpaceName = '初始空间名A';
  let curSeatName = '初始席名A';
  const reqs = [];
  const notFoundUrls = [];
  const mkResp = (status, body) => ({
    ok: status >= 200 && status < 300, status,
    headers: { get: (k) => (String(k).toLowerCase() === 'content-type' ? 'application/json' : null) },
    async text() { return JSON.stringify(body); },
    async json() { return body; },
  });
  const mockFetch = async (url, opts = {}) => {
    const p = new URL(String(url), 'http://127.0.0.1:8080').pathname;
    reqs.push(`${opts.method || 'GET'} ${p}`);
    if (p.endsWith('/api/namespaces')) {
      return mkResp(200, { namespaces: [{ space_id: fixedSP, ns: fixedSP, name: curSpaceName, seats_online: 1, seats_total: 1, is_public: false, unread: 0, mirror_unread: 0 }] });
    }
    const m = p.match(/\/api\/ns\/([^/]+)\/(.+)$/);
    if (m && decodeURIComponent(m[1]) === fixedSP) {
      const sub = m[2].split('?')[0];
      if (sub === 'seats') {
        return mkResp(200, { seats: [{ id: seatId, space_id: fixedSP, name: curSeatName, kind: 'ai', broadcast: true, liveness: 'fresh', online: true }], archived: [] });
      }
      if (sub === 'messages' || sub === 'group/messages') {
        return mkResp(200, { messages: [], has_more: false });
      }
      if (sub === 'read' || sub.startsWith('read')) {
        return mkResp(200, { ok: true });
      }
    }
    notFoundUrls.push(p); // 凡拿展示名/错误名当 ns 拼路径，mock 后端真实返 404
    return mkResp(404, { ok: false, error: { code: 'not_found', message: '404 space not found' } });
  };

  const stateObj = {
    route: { page: 'space', ns: fixedSP, room: 'default' }, localInstanceId: 'local',
    namespaces: [{ space_id: fixedSP, ns: fixedSP, name: curSpaceName }], lastDataAt: null, lastError: null,
  };
  const ctx = { state: stateObj, markDataFresh() {}, openCompose() {} };
  const { api } = await import(urlOf('api.js'));
  const cacheMod = await import(urlOf('cache.js'));
  const spaceMod = await import(urlOf('pages/space.js'));
  const runner = makeAppSliceRunner(stateObj, api, cacheMod.swrCache, cacheMod.swrCache, cacheMod.CACHE_KEYS);
  void runner;
  const container = makeNode('div');
  const prevFetch = globalThis.fetch;
  globalThis.fetch = mockFetch;
  let page;
  try {
    page = spaceMod.mount(container, ctx, fixedSP);
    stateObj.page = page;
    await waitFor(() => textOf(container).includes(curSeatName)
      && container.querySelector('.group-panel__loading')
      && container.querySelector('.group-panel__loading').hidden === true,
    'initial space page load settled', 1500);
    assert.deepEqual(notFoundUrls, [], `初始加载出现 404：${notFoundUrls}`);

    // 1) space_rename SSE：Space 改名生效后由 app.js 真实 handler 分发刷新
    const spBefore = reqs.length;
    const nsGetBefore = reqs.filter((r) => r.includes('/api/namespaces')).length;
    const seatsGetBeforeRename = reqs.filter((r) => r.includes('/seats')).length;
    curSpaceName = '新空间名B';
    runner.out.handlers.space_rename({ space_id: fixedSP, space_name: '新空间名B' });
    await waitFor(() => reqs.filter((r) => r.includes('/api/namespaces')).length > nsGetBefore
      && reqs.filter((r) => r.includes('/seats')).length > seatsGetBeforeRename
      && (runner.doc.title.includes('新空间名B') || runner.titleEl.textContent.includes('新空间名B')),
    'space_rename triggers namespaces/page/title refresh', 1500);
    const nsGetAfter = reqs.filter((r) => r.includes('/api/namespaces')).length;
    assert.ok(reqs.length > spBefore && nsGetAfter > nsGetBefore,
      `space_rename 后未即时触发 namespaces/当前页刷新：before=${spBefore} after=${reqs.length}`);
    assert.deepEqual(notFoundUrls, [], `space_rename 后出现 404：${notFoundUrls}`);
    assert.equal(stateObj.route.ns, fixedSP, 'space_rename 后 route.ns 被展示名污染');
    assert.equal(stateObj.namespaces[0].name, '新空间名B', 'state.namespaces 展示名未收敛为新名');
    assert.ok(runner.doc.title.includes('新空间名B') || runner.titleEl.textContent.includes('新空间名B'),
      `页面标题未刷新为新 Space 名：doc=${runner.doc.title} el=${runner.titleEl.textContent}`);

    // 2) seat_rename SSE：席位改名生效后当前页刷新席位栏且渲染最新 name、0 404
    const seatsGetBefore = reqs.filter((r) => r.includes('/seats')).length;
    curSeatName = '席位新名C';
    runner.out.handlers.seat_rename({ space_id: fixedSP, seat_id: seatId, seat_name: curSeatName });
    await waitFor(() => reqs.filter((r) => r.includes('/seats')).length > seatsGetBefore,
      'seat_rename refreshes seats', 1500);
    await waitFor(() => textOf(container).includes(curSeatName),
      'seat_rename renders new seat name', 1500);
    const seatsGetAfter = reqs.filter((r) => r.includes('/seats')).length;
    assert.ok(seatsGetAfter > seatsGetBefore,
      `seat_rename 后当前页未即时刷新 seats：before=${seatsGetBefore} after=${seatsGetAfter}`);
    assert.deepEqual(notFoundUrls, [], `seat_rename 后出现 404：${notFoundUrls}`);
    assert.equal(stateObj.route.ns, fixedSP);
    assert.ok(textOf(container).includes(curSeatName),
      `当前页刷新后 DOM 未呈现新席位名 ${curSeatName}：${textOf(container).slice(0, 200)}`);
  } finally {
    if (page && typeof page.destroy === 'function') page.destroy();
    globalThis.fetch = prevFetch;
  }
});
