// api_admin.js —— 批68 T2：空间/席位管理写接口（自 api.js 拆出守行数红线）
// 所有写请求带 X-WebUI:1（CSRF 同源标头）；401 由 api.js request() 广播注入框。
// 批68：Space/Seat 改名走映射表接口；缓存以不可变 space_id 为维度并整体失效。

function buildCreateSeatBody(payload) {
  const p = (payload && typeof payload === 'object') ? payload : {};
  const body = {
    ns: String(p.ns ?? ''),
    name: String(p.name ?? ''),
  };
  if (p.description !== undefined) body.description = String(p.description);
  if (p.mcp_allow !== undefined) body.mcp_allow = Boolean(p.mcp_allow);
  if (p.mcp_broadcast !== undefined) body.mcp_broadcast = Boolean(p.mcp_broadcast);
  // 兼容旧调用方（新 UI 不手填 id/worktree/capabilities）
  if (p.id !== undefined && p.id !== null && String(p.id) !== '') body.id = String(p.id);
  if (p.worktree !== undefined && String(p.worktree) !== '') body.worktree = String(p.worktree);
  if (Array.isArray(p.capabilities) && p.capabilities.length) {
    body.capabilities = p.capabilities.map(String);
  }
  return body;
}

export function createAdminApi({ request, afterWrite, CACHE_KEYS, invalidateSpaceName }) {
  const renameInvalidations = [
    'namespaces', CACHE_KEYS.overview, CACHE_KEYS.spaceSeatsPrefix,
    CACHE_KEYS.spaceMessagesPrefix, 'routes:', 'manage:', 'dashboard:', 'tasklog:',
  ];
  return {
    /** 新建空间：只传 name，不可变 space_id 由后端分配（201/200/409/422）。 */
    createSpace(name) {
      return afterWrite(request('api/spaces', {
        method: 'POST',
        body: { name: String(name) },
        headers: { 'X-WebUI': '1' },
      }), 'namespaces', CACHE_KEYS.overview, 'manage:', 'routes:',
      () => invalidateSpaceName(name));
    },

    /**
     * 删除空间：默认 hide（可逆）；purge 需 `?mode=purge` + body {"confirm":"<ref>"}。
     */
    deleteSpace(name, { confirm } = {}) {
      const purge = confirm !== undefined;
      const q = purge ? '?mode=purge' : '';
      return afterWrite(request(`api/spaces/${encodeURIComponent(String(name))}${q}`, {
        method: 'DELETE',
        ...(purge ? { body: { confirm: String(confirm) } } : {}),
        headers: { 'X-WebUI': '1' },
      }), 'namespaces', CACHE_KEYS.overview, 'manage:', 'routes:',
      CACHE_KEYS.spaceMessagesPrefix, CACHE_KEYS.spaceSeatsPrefix);
    },

    /** purge 预检：返回将删计数（messages / events / seats / pool_db_rows）。 */
    purgePreview(name) {
      return request(`api/spaces/${encodeURIComponent(String(name))}/purge-preview`, {
        method: 'GET',
      });
    },

    /** 批68：Space 改名（body 传不可变 space_id，避免多段 ID 路径拆分）。 */
    renameSpace(spaceId, name) {
      const sid = String(spaceId ?? '');
      const next = String(name ?? '');
      return afterWrite(request('api/spaces/rename', {
        method: 'POST',
        body: { space_id: sid, name: next },
        headers: { 'X-WebUI': '1' },
      }), ...renameInvalidations, () => {
        invalidateSpaceName(sid);
        invalidateSpaceName(next);
      });
    },

    /** 删单个 card：无 body（契约：hide 与删 card 均不带 body）。 */
    deleteCard(ns, id) {
      return afterWrite(request(`api/cards/${encodeURIComponent(String(id))}?ns=${encodeURIComponent(String(ns))}`, {
        method: 'DELETE',
        headers: { 'X-WebUI': '1' },
      }), CACHE_KEYS.spaceSeatsPrefix, 'routes:', CACHE_KEYS.overview);
    },

    /** 批47 R-3：归档离线非保留席（无 body；401/403 由调用方映射）。 */
    archiveSeat(ns, id) {
      return afterWrite(request(`api/seats/${encodeURIComponent(String(id))}/archive?ns=${encodeURIComponent(String(ns))}`, {
        method: 'POST',
        headers: { 'X-WebUI': '1' },
      }), CACHE_KEYS.spaceSeatsPrefix, CACHE_KEYS.overview, 'namespaces', 'routes:');
    },

    /** 批47 R-3：复位已归档席。 */
    restoreSeat(ns, id) {
      return afterWrite(request(`api/seats/${encodeURIComponent(String(id))}/restore?ns=${encodeURIComponent(String(ns))}`, {
        method: 'POST',
        headers: { 'X-WebUI': '1' },
      }), CACHE_KEYS.spaceSeatsPrefix, CACHE_KEYS.overview, 'namespaces', 'routes:');
    },

    /** 批47 R-3：删除已归档席（仅 seats/retained；历史消息保留）。 */
    deleteArchivedSeat(ns, id) {
      return afterWrite(request(`api/seats/${encodeURIComponent(String(id))}/archive?ns=${encodeURIComponent(String(ns))}`, {
        method: 'DELETE',
        headers: { 'X-WebUI': '1' },
      }), CACHE_KEYS.spaceSeatsPrefix, CACHE_KEYS.overview, 'namespaces', 'routes:');
    },

    /** POST /api/seats：新建席位（新契约传 ns/name/description/mcp_allow/mcp_broadcast）。 */
    createSeat(payload) {
      return afterWrite(request('api/seats', {
        method: 'POST',
        body: buildCreateSeatBody(payload),
        headers: { 'X-WebUI': '1' },
      }), CACHE_KEYS.spaceSeatsPrefix, CACHE_KEYS.overview, 'namespaces', 'routes:', 'manage:mcp');
    },

    /** POST /api/seats/<id>/edit?ns=：名片白名单 merge（可同步跨空间广播开关）。 */
    editSeat(ns, id, payload) {
      return afterWrite(request(`api/seats/${encodeURIComponent(String(id))}/edit?ns=${encodeURIComponent(String(ns))}`, {
        method: 'POST',
        body: { ...payload },
        headers: { 'X-WebUI': '1' },
      }), CACHE_KEYS.spaceSeatsPrefix, CACHE_KEYS.overview, 'manage:mcp');
    },

    /** 批68：席位改名（body 传不可变 space_id/seat_id + 新 name）。 */
    renameSeat(spaceId, seatId, name) {
      return afterWrite(request('api/seats/rename', {
        method: 'POST',
        body: {
          space_id: String(spaceId ?? ''),
          seat_id: String(seatId ?? ''),
          name: String(name ?? ''),
        },
        headers: { 'X-WebUI': '1' },
      }), ...renameInvalidations);
    },
  };
}
