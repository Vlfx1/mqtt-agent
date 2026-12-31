"""批56 T1：OAuth 2.1 Client 管理面（spec §三 契约 C）。

读端点走 `webui_http._api` 的统一鉴权闸；写端点由 `webui_api` 在 `_require_auth`
之后经中心 CSRF 路由门统一校验再分发；`client_secret` 仅创建响应返回一次明文，
磁盘只存加盐哈希；表损坏拒绝覆盖（500 corrupt），绝不静默重置。
"""
from __future__ import annotations

from urllib.parse import unquote

from webui_mcp_auth import McpAuthError, _validate_machine
from webui_mcp_oauth_core import (canonical, normalize_redirect_pattern,
                                  resolve_origin, validate_public_origin)
from webui_mcp_oauth_store import (OAuthError, client_create, client_revoke,
                                   client_update_redirects, clients_list,
                                   config_set)

_PREFIX = "/api/admin/oauth"
_RESERVED_MACHINES = frozenset({"webui-gateway", "human-user"})


def build_overview(gw) -> dict:
    """契约 C 公共 overview：config + clients（零 secret/哈希泄露）。"""
    state = resolve_origin(gw.data)
    canon = canonical(state["effective_origin"],
                      getattr(gw.args, "base", "") or "") if state["active"] else {}
    clients, clients_corrupt = clients_list(gw.data)
    return {
        "ok": True,
        "corrupt": bool(state["corrupt"] or clients_corrupt),
        "config": {
            "enabled": state["enabled"],
            "public_origin": state["public_origin"],
            "env_override": state["env_override"],
            "effective_origin": state["effective_origin"],
            "active": state["active"],
            "issuer": canon.get("issuer", ""),
            "resource": canon.get("resource", ""),
            "resource_metadata_url": canon.get("resource_metadata_url", ""),
        },
        "clients": clients,
    }


def handle_get(gw, path: str) -> tuple[int, dict]:
    if path == f"{_PREFIX}/overview":
        return 200, build_overview(gw)
    return 404, {"error": "not-found"}


def _machine_ok(value) -> str | None:
    try:
        name = _validate_machine(str(value or ""))
    except McpAuthError:
        return None
    return None if name.lower() in _RESERVED_MACHINES else name


def _redirects_ok(value) -> list | None:
    if not isinstance(value, list) or not value:
        return None
    out = []
    for item in value:
        norm = normalize_redirect_pattern(item)
        if norm is None:
            return None
        out.append(norm)
    return out


def _audit(gw, action: str, remote: str, **extra) -> None:
    try:
        gw._audit_admin(action, remote, _PREFIX, **extra)
    except Exception:                        # noqa: BLE001 — 审计失败不影响主流程
        pass


def _reply(handler, code: int, body: dict) -> None:
    handler._drain_body()
    handler._json(code, body)


def _read_obj(handler):
    obj, err = handler._read_json_checked()
    if err:
        return None, err
    if not isinstance(obj, dict):
        return None, (400, "bad-json")
    return obj, None


def handle_post(handler, gw, path: str) -> None:
    # CSRF 已由 do_POST 中心 CSRF 路由门统一校验（本函数仅在中心门通过后调用）。
    rseg = [unquote(s) for s in path.split("/") if s]
    remote = handler._remote()
    if rseg == ["api", "admin", "oauth", "config"]:
        obj, err = _read_obj(handler)
        if err:
            return _reply(handler, err[0], {"error": err[1]})
        if not isinstance(obj.get("enabled"), bool) \
                or not isinstance(obj.get("public_origin"), str):
            return _reply(handler, 400, {"error": "bad-json"})
        origin = obj["public_origin"].strip()
        if (obj["enabled"] or origin) and validate_public_origin(origin) is None:
            return _reply(handler, 422, {"error": "invalid-origin"})
        try:
            config_set(gw.data, obj["enabled"], origin)
        except OAuthError as exc:
            status = 500 if exc.code == "corrupt" else 503
            return _reply(handler, status, {"error": exc.code})
        _audit(gw, "oauth_config", remote, enabled=obj["enabled"],
               public_origin=origin or None)
        return _reply(handler, 200, {"ok": True, "overview": build_overview(gw)})
    if rseg == ["api", "admin", "oauth", "clients"]:
        obj, err = _read_obj(handler)
        if err:
            return _reply(handler, err[0], {"error": err[1]})
        name = obj.get("name")
        machine = _machine_ok(obj.get("machine"))
        redirects = _redirects_ok(obj.get("redirect_uris"))
        if not isinstance(name, str) or not name.strip():
            return _reply(handler, 422, {"error": "bad-name"})
        if machine is None:
            return _reply(handler, 422, {"error": "bad-machine"})
        if redirects is None:
            return _reply(handler, 422, {"error": "invalid-redirect-uri"})
        try:
            rec, secret = client_create(gw.data, name.strip(), machine, redirects)
        except OAuthError as exc:
            return _reply(handler, 500, {"error": exc.code})
        _audit(gw, "oauth_client_create", remote, client_id=rec["client_id"],
               machine=machine)
        return _reply(handler, 201, {"ok": True, "client_id": rec["client_id"],
                                     "client_secret": secret,
                                     "overview": build_overview(gw)})
    if (len(rseg) == 6 and rseg[:4] == ["api", "admin", "oauth", "clients"]
            and rseg[5] == "redirect-uris"):
        obj, err = _read_obj(handler)
        if err:
            return _reply(handler, err[0], {"error": err[1]})
        redirects = _redirects_ok(obj.get("redirect_uris"))
        if redirects is None:
            return _reply(handler, 422, {"error": "invalid-redirect-uri"})
        try:
            client_update_redirects(gw.data, rseg[4], redirects)
        except OAuthError as exc:
            status = 404 if exc.code == "not-found" else 500
            return _reply(handler, status, {"error": exc.code})
        _audit(gw, "oauth_client_redirects", remote, client_id=rseg[4])
        return _reply(handler, 200, {"ok": True, "overview": build_overview(gw)})
    handler._drain_body()
    return handler._json(404, {"error": "not-found"})


def handle_delete(handler, gw, path: str) -> tuple[int, dict]:
    rseg = [unquote(s) for s in path.split("/") if s]
    if len(rseg) != 5 or rseg[:4] != ["api", "admin", "oauth", "clients"]:
        return 404, {"error": "not-found"}
    try:
        n = client_revoke(gw.data, rseg[4])
    except OAuthError as exc:              # corrupt/full/locked ⇒ 500（绝不静默重置）
        return 500, {"error": exc.code}
    if n is None:                          # 不存在（或已被删除）⇒ 404
        return 404, {"error": "not-found"}
    _audit(gw, "oauth_client_revoke", remote=handler._remote(),
           client_id=rseg[4], revoked_tokens=n)
    return 200, {"ok": True, "revoked_tokens": n,
                 "overview": build_overview(gw)}
