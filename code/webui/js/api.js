// api.js —— fetch 封装：相对路径 + ns 编码 + 统一错误
// 零依赖；所有路径相对于当前页面（支持子域名根 / 反代前缀）。

import { CACHE_KEYS, swrCache, bumpAuthEpoch } from './cache.js';
import { createAdminApi } from './api_admin.js';

function afterWrite(promise, ...prefixes) {
  return promise.then((res) => {
    for (const p of prefixes) {
      if (typeof p === 'function') p();
      else swrCache.invalidate(p);
    }
    return res;
  });
}

/** 按目标命名空间精准失效（跨 auth_epoch/instance/room 维度；兼容 legacy 裸键）。 */
function invalidateSpaceName(name) {
  const enc = encodeURIComponent(String(name ?? ''));
  const msgPrefix = CACHE_KEYS.spaceMessagesPrefix;
  const seatPrefix = CACHE_KEYS.spaceSeatsPrefix;
  swrCache.invalidate(CACHE_KEYS.spaceMessagesLegacy(name));
  swrCache.invalidate(CACHE_KEYS.spaceSeatsLegacy(name));
  swrCache.invalidateWhere((k) => {
    const key = String(k);
    const prefix = key.startsWith(msgPrefix) ? msgPrefix
      : (key.startsWith(seatPrefix) ? seatPrefix : '');
    if (!prefix) return false;
    const parts = key.slice(prefix.length).split(':');
    return parts.length >= 3 && parts[2] === enc;
  });
}

/**
 * 计算 API 基路径：保证以 / 结尾。
 * 例：/ → /；/webui → /webui/；/webui/index.html → /webui/
 */
export function basePath() {
  const p = window.location.pathname || '/';
  if (p.endsWith('/')) return p;
  if (p.endsWith('.html')) return p.slice(0, p.lastIndexOf('/') + 1);
  return p + '/';
}

export function apiUrl(path) {
  return basePath() + String(path).replace(/^\/+/, '');
}

export class ApiError extends Error {
  constructor(status, message, payload) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.payload = payload;
    this.code = '';
    this.hint = '';
    this.retryAfter = null;
  }
}

// 批62 R-1（契约 C.3）：统一解包 v2 `{ok:false, error:{code,message,retryable,hint[,details]}}`，
// 同时向下兼容 OAuth/Wake 平铺字符串 `error`；返回值各字段恒为原始类型（绝不返回对象给 message）。
export function extractError(payload) {
  const p = (payload && typeof payload === 'object') ? payload : {};
  const e = p.error;
  if (e && typeof e === 'object') {
    const details = (e.details && typeof e.details === 'object') ? e.details : null;
    const code = typeof e.code === 'string' ? e.code : '';
    const legacyCode = (details && typeof details.legacy_error === 'string' && details.legacy_error)
      ? details.legacy_error : code;
    const message = typeof e.message === 'string' ? e.message : '';
    const hint = typeof e.hint === 'string' ? e.hint : '';
    return { code, legacyCode, message, hint, retryable: Boolean(e.retryable), details };
  }
  if (typeof e === 'string' && e) {
    const msg = (typeof p.message === 'string' && p.message) ? p.message : e;
    return { code: e, legacyCode: e, message: msg, hint: '', retryable: false, details: null };
  }
  const msg = typeof p.message === 'string' ? p.message : '';
  return { code: '', legacyCode: '', message: msg, hint: '', retryable: false, details: null };
}

async function request(path, { method = 'GET', body, headers, signal } = {}) {
  const opts = {
    method,
    credentials: 'same-origin',
    headers: { Accept: 'application/json', ...(headers || {}) },
    signal,
  };
  if (body !== undefined) {
    opts.headers['Content-Type'] = 'application/json';
    opts.body = JSON.stringify(body);
  }
  let resp;
  try {
    resp = await fetch(apiUrl(path), opts);
  } catch (err) {
    if (err && err.name === 'AbortError') throw err;
    throw new ApiError(0, '连不上 gateway（网络错误）', null);
  }
  const text = await resp.text();
  let payload = null;
  if (text) {
    try { payload = JSON.parse(text); } catch { payload = null; }
  }
  if (!resp.ok) {
    const info = extractError(payload);
    const baseMsg = info.message || info.code || `HTTP ${resp.status}`;
    const msg = (info.hint && !baseMsg.includes(info.hint))
      ? `${baseMsg}（${info.hint}）` : baseMsg;
    const err = new ApiError(resp.status, msg, payload);
    err.code = info.code;
    err.hint = info.hint;
    if (resp.headers && typeof resp.headers.get === 'function') {
      const ra = Number(resp.headers.get('Retry-After'));
      if (resp.status === 429 && Number.isFinite(ra) && ra > 0) err.retryAfter = ra;
    }
    // v0.4.0：401 统一广播——由 app.js 弹一次性注入框（无感约束）。
    // 这里只广播不处理，避免 api.js 依赖 UI 层。
    if (resp.status === 401) {
      bumpAuthEpoch();
      if (typeof window !== 'undefined') {
        window.dispatchEvent(new CustomEvent('mqtt-admin-unauthorized',
                                             { detail: { path } }));
      }
    }
    throw err;
  }
  return payload;
}

/** 可选端点：404 时返回 null（用于 spec 尚未提供的 metrics/events 列表） */
async function optional(path, signal) {
  try {
    return await request(path, { signal });
  } catch (err) {
    if (err instanceof ApiError && (err.status === 404 || err.status === 501)) return null;
    throw err;
  }
}


// ---------- 形状适配层 ----------
// spec 补丁1（e2bbe60）的准契约 = exp 0745f85e 的形状；task 当前实现（webui_server.py）
// 有若干字段差异。这里做双向归一：两种形状都能喂给页面，避免联调时二次改前端。
// 差异清单见交付信（判据⑧上报）。

function normalizeNs(n) {
  if (!n || typeof n !== 'object') return n;
  // 批14 R-6（席位通用处理）：seats_online/seats_total 即通用口径
  // （全部 card 席位同权，residual 墓碑除外）；旧字段兜底已退役。
  // 批68：后端新增不可变 space_id/name；旧形状（仅 ns）兜底。
  const spaceId = String(n.space_id || n.ns || '');
  const name = String(n.name || n.ns || n.space_id || '');
  return {
    ...n,
    space_id: spaceId,
    ns: String(n.ns || spaceId),
    name,
    name_ci: typeof n.name_ci === 'string' && n.name_ci
      ? n.name_ci : name.toLowerCase(),
    seats_online: Number(n.seats_online) || 0,
    seats_total: Number(n.seats_total) || 0,
    is_public: Boolean(n.is_public),
    unread: Number(n.unread) || 0,
  };
}

function normalizeOverview(raw) {
  if (!raw || typeof raw !== 'object') return raw;
  // 现行 spec 形状：namespaces 是计数、seats 在顶层；旧列表过渡形状已退役，
  // 两种形状一律原样透传（不再重建过渡字段）。
  if (!Array.isArray(raw.namespaces)) return raw;
  return raw;
}

function normalizeSeat(seat) {
  if (!seat || typeof seat !== 'object') return seat;
  let age = seat.heartbeat_age_s;
  if (age === undefined && typeof seat.liveness_detail === 'string') {
    const m = seat.liveness_detail.match(/([0-9]+(?:\.[0-9]+)?)\s*(s|m|h|d)/);
    if (m) {
      const v = Number(m[1]);
      age = m[2] === 's' ? v : m[2] === 'm' ? v * 60 : m[2] === 'h' ? v * 3600 : v * 86400;
    }
  }
  const name = seat.name !== undefined && seat.name !== null
    ? seat.name
    : (seat.seat_name !== undefined && seat.seat_name !== null ? seat.seat_name : undefined);
  return {
    ...seat,
    id: seat.id || seat.seat_id,
    space_id: seat.space_id || seat.ns,
    ...(name !== undefined ? { name } : {}),
    ...(typeof seat.broadcast === 'boolean' ? { broadcast: seat.broadcast } : {}),
    status: seat.status !== undefined ? seat.status : (seat.online ? 'online' : 'offline'),
    liveness: seat.liveness || (seat.online ? 'fresh' : 'offline'),
    heartbeat_age_s: age,
    card: seat.card || null,
  };
}

// ── 批9 W10-3（2026-11-19 终裁）：**池身份聚合机制已删除** ───────────
// 本批后除 public 外不再有任何 human-user/webui-gateway 身份；public 域内两席
// （human-user 云端代持 + webui-gateway 网关）是**两个独立身份**，面板按后端
// 原始行逐行直排（kind=human/gateway 徽标各显），不做任何合成/聚合。
// 旧 space 的 A-8 残留行由后端 residual=True 标记，前端以「历史」徽标单行低调
// 显示（不聚合、不隐藏）。

function normalizeMsg(msg, ns) {
  if (!msg || typeof msg !== 'object') return msg;
  const senderName = msg.sender_name ?? msg.from_name ?? msg.name ?? null;
  return {
    ...msg,
    msg_id: msg.msg_id || msg.id,
    ns: msg.ns || ns,
    from: msg.from ?? msg.from_id,
    to: msg.to ?? msg.to_id,
    sender_name: senderName,
    to_name: msg.to_name ?? msg.recipient_name ?? null,
    body: msg.body,
    reply_to: msg.reply_to ?? null,
    ts: msg.ts,
    received_at: msg.received_at || msg.ts || new Date().toISOString(),
    via: msg.via || msg.direction || 'inbox',
    direction: msg.direction || msg.via || 'inbox',
  };
}

/** 批26 R-3（T3）群聊行归一：与私信 normalizeMsg 分离，绝不混字段语义。 */
function normalizeGroupMsg(msg, ns) {
  if (!msg || typeof msg !== 'object') return msg;
  const mentions = Array.isArray(msg.mentions) ? msg.mentions : [];
  const senderName = msg.sender_name ?? msg.from_name ?? msg.name ?? null;
  return {
    ...msg,
    msg_id: msg.msg_id || msg.id,
    seq: Number(msg.seq) || 0,
    ns: msg.ns || ns,
    room: msg.room || 'default',
    from: msg.from ?? msg.from_id ?? '?',
    from_ns: msg.from_ns ?? null,
    sender_name: senderName,
    to_name: msg.to_name ?? msg.recipient_name ?? null,
    body: String(msg.body ?? ''),
    reply_to: msg.reply_to ?? null,
    mentions,
    mention_all: Boolean(msg.mention_all),
    ts: msg.ts || '',
    received_at: msg.received_at || msg.ts || '',
  };
}

function listOf(data, key) {  // 兼容 {key:[...]} 与裸数组 [...] 两种返回（coord 互审建议-1，防御性）
  if (Array.isArray(data && data[key])) return data[key];
  if (Array.isArray(data)) return data;
  return [];
}

function normalizeMetrics(raw) {
  if (!raw || typeof raw !== 'object') return raw;
  const rate = {};
  for (const [ns, val] of Object.entries(raw.online_rate || {})) {
    if (Array.isArray(val)) {
      rate[ns] = val.length ? Number(val[val.length - 1].rate) || 0 : 0;
    } else {
      rate[ns] = Number(val) || 0;
    }
  }
  return { ...raw, online_rate: rate };
}

export const api = {
  basePath,
  apiUrl,
  extractError,

  async getOverview(signal) {
    return normalizeOverview(await request('api/overview', { signal }));
  },

  /**
   * 空间列表。默认请求与旧版逐字节一致；includeHidden 仅供 #/manage 取
   * 「已隐藏空间」折叠区（侧栏/概览永不传，隐藏空间不泄漏）。
   * 兼容：历史调用方可能把 AbortSignal 直接当第二参传入。
   */
  async getNamespaces(opts = {}) {
    const o = (opts && typeof opts === 'object' && !('aborted' in opts)
      && typeof opts.addEventListener !== 'function') ? opts : { signal: opts };
    const q = o.includeHidden ? '?include_hidden=1' : '';
    const data = await request(`api/namespaces${q}`, { signal: o.signal });
    return {
      ...(data && !Array.isArray(data) ? data : {}),
      namespaces: listOf(data, 'namespaces').map(normalizeNs),
    };
  },

  /**
   * 单空间席位。默认请求与旧版逐字节一致；includeArchived 仅供 Space 右栏
   * 折叠区（其余消费方不传，已归档席位不混入活跃列表/计数）。
   */
  async getSeats(ns, opts = {}) {
    const o = (opts && typeof opts === 'object' && !('aborted' in opts)
      && typeof opts.addEventListener !== 'function') ? opts : { signal: opts };
    const q = o.includeArchived ? '?include_archived=1' : '';
    const data = await request(`api/ns/${encodeURIComponent(ns)}/seats${q}`, { signal: o.signal });
    return {
      ...(data && !Array.isArray(data) ? data : {}),
      // 批9 W10-3：不做聚合——后端原始行（public 双席=human-user/webui-gateway
      // 两个独立身份）逐行直排。
      seats: listOf(data, 'seats').map(normalizeSeat),
      archived: listOf(data, 'archived').map(normalizeSeat),
    };
  },

  /**
   * 未聚合席位列表（历史命名保留）。
   *
   * 批9 W10-3 后前端已无聚合 ⇒ 与 getSeats 等价；保留方法名供既有调用点
   * （app.js compose 候选）零改动。
   */
  async getRawSeats(ns, signal) {
    const data = await request(`api/ns/${encodeURIComponent(ns)}/seats`, { signal });
    return {
      ...(data && !Array.isArray(data) ? data : {}),
      seats: listOf(data, 'seats').map(normalizeSeat),
    };
  },

  async getSeat(ns, id, signal) {
    const raw = await request(`api/ns/${encodeURIComponent(ns)}/seats/${encodeURIComponent(id)}`, { signal });
    // 现行 spec 恒 {card,status,liveness}；裸 card 仅历史形状兜底
    if (raw && typeof raw === 'object' && (raw.card || raw.status || raw.liveness)) return raw;
    return { card: raw, status: null, liveness: null };
  },

  async getMessages(ns, { before, limit = 50, origin_instance, signal } = {}) {
    const q = new URLSearchParams();
    if (before) q.set('before', before);
    if (limit) q.set('limit', String(limit));
    if (origin_instance) q.set('origin_instance', String(origin_instance));
    const suffix = q.toString() ? `?${q}` : '';
    const data = await request(`api/ns/${encodeURIComponent(ns)}/messages${suffix}`, { signal });
    return {
      ...(data && !Array.isArray(data) ? data : {}),
      messages: listOf(data, 'messages').map((m) => normalizeMsg(m, ns)),
    };
  },

  /** 批53 T1：路由星图轻元数据（无 body；404/501 返回 null 供优雅降级）。 */
  async getRouteGraph(ns, days = 30, limit = 600, signal) {
    const q = new URLSearchParams({ days: String(days), limit: String(limit) });
    const data = await optional(`api/ns/${encodeURIComponent(ns)}/routes/graph?${q}`, signal);
    if (!data || typeof data !== 'object' || Array.isArray(data) || !Object.keys(data).length) return null;
    return {
      ...data,
      seat_stats: data.seat_stats && typeof data.seat_stats === 'object' ? data.seat_stats : {},
      items: Array.isArray(data.items) ? data.items : [],
    };
  },

  /** 批53 T1：按 msg_id 懒加载单条完整正文（404 由抽屉展示错误态）。 */
  getMessage(ns, msgId, signal) {
    return request(`api/ns/${encodeURIComponent(ns)}/messages/${encodeURIComponent(String(msgId ?? ''))}`, { signal });
  },

  sendMessage({ ns, to, body, reply_to, wake, track }, signal) {
    // sender 由服务端硬编码为 human-user；前端不传 sender（D11④）
    // 批33 T4：透传 Target × Wake × Track（T2 后端已支持；非默认才落键）。
    return afterWrite(request('api/send', {
      method: 'POST',
      body: {
        ns, to, body,
        ...(reply_to ? { reply_to } : {}),
        ...(wake === false ? { wake: false } : {}),
        ...(track === false ? { track: false } : {}),
        ...(track === true ? { track: true } : {}),
      },
      headers: { 'X-WebUI': '1' },
      signal,
    }), CACHE_KEYS.spaceMessagesPrefix, CACHE_KEYS.overview, 'dashboard:', 'tasklog:');
  },

  // 批26 R-3（T3）：群聊只读分页（独立表/独立口径，绝不复用私信 messages）。
  async getGroupMessages(ns, { room = 'default', before, cursor, origin_instance,
                               limit = 50, signal } = {}) {
    const q = new URLSearchParams();
    if (room) q.set('room', room);
    if (cursor !== undefined && cursor !== null && cursor !== '') {
      q.set('cursor', String(cursor));
    } else if (before !== undefined && before !== null && before !== '') {
      q.set('before', String(before));
    }
    if (origin_instance) q.set('origin_instance', String(origin_instance));
    if (limit) q.set('limit', String(limit));
    const suffix = q.toString() ? `?${q}` : '';
    const data = await request(
      `api/ns/${encodeURIComponent(ns)}/group/messages${suffix}`, { signal });
    return {
      ...(data && !Array.isArray(data) ? data : {}),
      messages: listOf(data, 'messages').map((m) => normalizeGroupMsg(m, ns)),
    };
  },

  /**
   * 批26 R-3（T3）：面板进群发言。
   * 发件人由服务端硬编码 webui-gateway@public；前端绝不传 sender（400 sender-not-allowed）。
   */
  sendGroupMessage({ ns, room = 'default', body, mentions, reply_to, wake, track }, signal) {
    return afterWrite(request('api/group/send', {
      method: 'POST',
      body: {
        ns,
        room,
        body,
        ...(Array.isArray(mentions) && mentions.length ? { mentions } : {}),
        ...(reply_to ? { reply_to } : {}),
        // 批33 T4：透传 Target × Wake × Track（群默认 wake=true / track=false）。
        ...(wake === false ? { wake: false } : {}),
        ...(track === true ? { track: true } : {}),
      },
      headers: { 'X-WebUI': '1' },
      signal,
    }), CACHE_KEYS.spaceMessagesPrefix, CACHE_KEYS.overview, 'dashboard:', 'tasklog:');
  },

  // v0.2.1 R7：浏览即读。只标 human-user 池库；D5 的席位已读位不动。
  // 契约：POST body {} → {marked:int}；403 CSRF 照旧。
  async markRead(ns, signal) {
    const res = await request(`api/ns/${encodeURIComponent(ns)}/read`, {
      method: 'POST',
      body: {},
      headers: { 'X-WebUI': '1' },
      signal,
    });
    // 仅未读真发生变化时清概览/空间列表；绝不清 space:messages 快照。
    if (Number(res?.marked) > 0) {
      swrCache.invalidate(CACHE_KEYS.overview);
      swrCache.invalidate('namespaces');
    }
    return res;
  },

  async getHealth(signal) {
    const raw = await request('api/health', { signal });
    // 现行 spec 形状原样返回（含 200 {ok:false}）；旧 connected/archive 形状已退役。
    if (raw && (raw.mqtt || raw.ok !== undefined)) return raw;
    return raw;
  },

  getFederationStatus(signal) {
    return request('api/v2/federation/status', { signal });
  },

  // v0.2.1 R4：window=1d|7d|30d，granularity=hour|day；24h 为历史别名。
  // 响应新增 granularity/window_echo（task 后端契约），此处原样透传。
  async getMetrics(window = '1d', granularity, signal) {
    const q = new URLSearchParams({ window: String(window) });
    if (granularity) q.set('granularity', String(granularity));
    const raw = await optional(`api/metrics?${q.toString()}`, signal);
    return normalizeMetrics(raw);
  },

  // B8 R-4（D-4）：分页契约——anchor（快照 newest id）+ offset + total，
  // exclude=sample 由后端 SQL 侧排除；不带新参数的旧调用行为不变。
  getEvents({ before, limit = 50, kind, ns, anchor, offset, exclude, signal } = {}) {
    const q = new URLSearchParams();
    if (before) q.set('before', String(before));
    if (limit) q.set('limit', String(limit));
    if (kind) q.set('kind', kind);
    if (ns) q.set('ns', ns);
    if (anchor !== undefined && anchor !== null && anchor !== '') q.set('anchor', String(anchor));
    if (offset !== undefined && offset !== null && Number(offset) > 0) q.set('offset', String(offset));
    if (exclude) q.set('exclude', String(exclude));
    const suffix = q.toString() ? `?${q}` : '';
    return optional(`api/events${suffix}`, signal);
  },

  // ---------- v0.4.0：admin token ----------
  // 一次性注入：POST /api/admin/login（Bearer）⇒ 服务端 Set-Cookie（HttpOnly）。
  // 之后所有请求（含 EventSource）由浏览器自动携带 cookie，无需再传 token。
  adminLogin(token) {
    bumpAuthEpoch();
    return request('api/admin/login', {
      method: 'POST',
      body: {},
      headers: { Authorization: `Bearer ${token}` },
    });
  },

  adminLogout() {
    bumpAuthEpoch();
    return request('api/admin/logout', {
      method: 'POST',
      body: {},
      headers: { 'X-WebUI': '1' },
    });
  },

  adminRotate() {
    bumpAuthEpoch();
    return request('api/admin/rotate', {
      method: 'POST',
      body: {},
      headers: { 'X-WebUI': '1' },
    });
  },

  // ---------- v0.5.0 S-C：鉴权开关（契约 exp b66f02ae） ----------
  // GET /api/health → auth:{enabled, source:"panel"|"env"|"default"|"invalid", has_token}
  // POST /api/admin/auth-mode（写请求带 X-WebUI；off 态免认证但 CSRF 不豁免）
  //   off→on：{enabled:true, password:"<≥12>"}，成功 Set-Cookie（无需再 adminLogin）
  //   on→off：{enabled:false}，需已认证
  //   reset ：{reset:true}，删除 auth-mode.json 回落 env/default
  enableAuth(password) {
    bumpAuthEpoch();
    return request('api/admin/auth-mode', {
      method: 'POST',
      body: { enabled: true, password: String(password) },
      headers: { 'X-WebUI': '1' },
    });
  },

  disableAuth() {
    bumpAuthEpoch();
    return request('api/admin/auth-mode', {
      method: 'POST',
      body: { enabled: false },
      headers: { 'X-WebUI': '1' },
    });
  },

  // S-C 死参数清理：密码只走「开鉴权」路径（enableAuthMode 带 password）；
  // reset 语义后端不消费 password，形参无调用方传值，故不再拼 body.password。
  resetAuthMode() {
    bumpAuthEpoch();
    const body = { reset: true };
    return request('api/admin/auth-mode', {
      method: 'POST',
      body,
      headers: { 'X-WebUI': '1' },
    });
  },

  // ---------- v0.4.0 / 批68：空间与席位管理写接口（已拆 api_admin.js） ----------
  // 写请求统一带 X-WebUI: 1（CSRF 同源标头）；401 由 request() 广播注入框。
  ...createAdminApi({ request, afterWrite, CACHE_KEYS, invalidateSpaceName }),

  // ---------- v0.5.0 批5 S-D：更新件（webui→updater 代理，契约=拆槽单 S-A/S-D） ----------
  // 状态：{state,action,target,updated_at,events,result,busy,versions,rollback_candidates}
  // 502 updater-unreachable=更新服务未起/不可达（前端显式「更新服务不可用」，不静默）。
  getUpdateStatus() {
    return request('api/admin/update/status', { method: 'GET' });
  },

  /** 触发重建：tag 白名单 + confirm 逐字相等（后端权威门，422 confirm-mismatch）。 */
  updateRebuild(tag, confirm) {
    return afterWrite(request('api/admin/update/rebuild', {
      method: 'POST',
      body: { tag: String(tag), confirm: String(confirm) },
      headers: { 'X-WebUI': '1' },
    }), CACHE_KEYS.overview);
  },

  /** 回滚：image 必须 rollback-<ts>（受限枚举；后端 422 image-not-allowed）。 */
  updateRollback(image) {
    return afterWrite(request('api/admin/update/rollback', {
      method: 'POST',
      body: { image: String(image) },
      headers: { 'X-WebUI': '1' },
    }), CACHE_KEYS.overview);
  },

  /** 清理：仅现存 rollback-<ts> 显式单删（手动入口保留；自动清理按保留策略）。 */
  updateCleanup(image) {
    return afterWrite(request('api/admin/update/cleanup', {
      method: 'POST',
      body: { image: String(image) },
      headers: { 'X-WebUI': '1' },
    }), CACHE_KEYS.overview);
  },

  // B8 R-5（2026-11-15 批复 Q-1=A）：镜像保留个数 N 面板可配，缺省 3，合法域 1~10。
  // T1 契约：webui 代理端点 /api/admin/update/retention（admin token+CSRF 双门），
  // 字段 keep_n；GET 只读、POST 修改。越界由后端 422 权威拒绝。
  getUpdateRetention() {
    return request('api/admin/update/retention', { method: 'GET' });
  },

  updateKeep(n) {
    return afterWrite(request('api/admin/update/retention', {
      method: 'POST',
      body: { keep_n: Number(n) },
      headers: { 'X-WebUI': '1' },
    }), CACHE_KEYS.overview);
  },

  // ---------- 批39 R-1 / 契约 A：Remote MCP 机器自助准入管理 ----------
  // 所有写请求带 X-WebUI:1（CSRF）；写操作响应直接内嵌最新 snapshot，前端不再补 GET。
  /** 快照：auth / tokens_corrupt / pending{cap,ttl_s,items} / tokens[]。 */
  getMcpOverview() {
    return request('api/admin/mcp/overview', { method: 'GET' });
  },

  /** 批准待准入（pending_id 为 16-hex，绝不复用 8-hex token_id）。 */
  approveMcpPending(pendingId) {
    return afterWrite(request(`api/admin/mcp/pending/${encodeURIComponent(String(pendingId))}/approve`, {
      method: 'POST',
      body: {},
      headers: { 'X-WebUI': '1' },
    }), CACHE_KEYS.manageMcp);
  },

  rejectMcpPending(pendingId) {
    return afterWrite(request(`api/admin/mcp/pending/${encodeURIComponent(String(pendingId))}/reject`, {
      method: 'POST',
      body: {},
      headers: { 'X-WebUI': '1' },
    }), CACHE_KEYS.manageMcp);
  },

  /** 一次性签发：响应含明文 token（no-store），前端关窗即清零。 */
  issueMcpToken(machine) {
    return afterWrite(request('api/admin/mcp/tokens', {
      method: 'POST',
      body: { machine: String(machine) },
      headers: { 'X-WebUI': '1' },
    }), CACHE_KEYS.manageMcp);
  },

  rotateMcpToken(machine) {
    return afterWrite(request(`api/admin/mcp/tokens/${encodeURIComponent(String(machine))}/rotate`, {
      method: 'POST',
      body: {},
      headers: { 'X-WebUI': '1' },
    }), CACHE_KEYS.manageMcp);
  },

  /**
   * 已准入机器重命名：仅改 machine 显示名，token_id/sha256/created_at 不变；
   * 响应内嵌最新 snapshot（不含明文 token），前端单次 POST 即重绘。
   */
  renameMcpMachine(machine, newMachine) {
    return afterWrite(request('api/admin/mcp/rename', {
      method: 'POST',
      body: { machine: String(machine), new_machine: String(newMachine) },
      headers: { 'X-WebUI': '1' },
    }), CACHE_KEYS.manageMcp);
  },

  revokeMcpToken(machine) {
    return afterWrite(request(`api/admin/mcp/tokens/${encodeURIComponent(String(machine))}`, {
      method: 'DELETE',
      headers: { 'X-WebUI': '1' },
    }), CACHE_KEYS.manageMcp);
  },

  // ---------- 批56 R-2 / 契约 C：云端 MCP OAuth 2.1 静态 Client 管理 ----------
  // 独立前缀 /api/admin/oauth/*，全受管理员鉴权；写请求全带 X-WebUI:1（CSRF）。
  // 写响应内嵌 overview（与 GET 同形），前端单次请求即重绘，不补二次 GET。
  getOauthOverview() {
    return request('api/admin/oauth/overview', { method: 'GET' });
  },

  saveOauthConfig(enabled, publicOrigin) {
    return request('api/admin/oauth/config', {
      method: 'POST',
      body: { enabled: Boolean(enabled), public_origin: String(publicOrigin || '') },
      headers: { 'X-WebUI': '1' },
    });
  },

  createOauthClient(name, machine, redirectUris) {
    return request('api/admin/oauth/clients', {
      method: 'POST',
      body: {
        name: String(name),
        machine: String(machine),
        redirect_uris: redirectUris.map(String),
      },
      headers: { 'X-WebUI': '1' },
    });
  },

  updateOauthClientRedirects(clientId, redirectUris) {
    return request(`api/admin/oauth/clients/${encodeURIComponent(String(clientId))}/redirect-uris`, {
      method: 'POST',
      body: { redirect_uris: redirectUris.map(String) },
      headers: { 'X-WebUI': '1' },
    });
  },

  revokeOauthClient(clientId) {
    return request(`api/admin/oauth/clients/${encodeURIComponent(String(clientId))}`, {
      method: 'DELETE',
      headers: { 'X-WebUI': '1' },
    });
  },
};

export default api;
