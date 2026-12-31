"""批 60 T2：ApiMixin 的 MCP 机器准入管理面（自 webui_api.py 拆出，守 ≤680L）。

边界：仅依赖 self._json/_drain_body/_read_json_checked/_remote（CSRF 归中心门）与
`webui_mcp_auth`；`ApiMixin(_ApiMcpMixin)` 继承后对外方法面零变，
`do_POST` 路由次序与 `safe_seat_kind`/`safe_publish_seat` re-export 留在 webui_api.py。
"""
from __future__ import annotations

import re
from urllib.parse import unquote

from webui_mcp_auth import (McpAuthError, approve_machine_record, audit_mcp,
                            issue_machine_token, list_machine_tokens,
                            rename_machine_token, revoke_machine_token,
                            rotate_machine_token)


class _ApiMcpMixin:
    """MCP 管理面段（ApiMixin 的 mcp mixin）。"""

    # ---------------------------------------------------------- 批39 T1 MCP 管理面
    @staticmethod
    def _mcp_pair(rec: dict) -> dict:
        return {"machine": rec.get("machine"),
                "token_id": rec.get("token_id")}

    def _mcp_snapshot(self, gw) -> dict:
        """契约 A 公共 snapshot：overview 与各写操作成功响应同形内嵌。"""
        store = getattr(gw, "mcp_enroll", None)
        pending = (store.snapshot() if store is not None
                   else {"cap": 16, "ttl_s": 900, "items": []})
        try:
            data = list_machine_tokens(gw.data)
            corrupt = False
            tokens = [{"machine": r["machine"], "token_id": r["token_id"],
                       "created_at": r["created_at"]} for r in data["tokens"]]
        except McpAuthError:
            corrupt = True
            tokens = []
        status = gw.auth_status()
        return {"ok": True,
                "auth": {"enabled": bool(status.get("enabled")),
                         "source": status.get("source")},
                "tokens_corrupt": corrupt,
                "pending": pending,
                "tokens": tokens}

    def _mcp_audit(self, gw, action: str, path: str, rec: dict,
                   result: str = "ok", **extra) -> None:
        """双写：archive.events(kind=admin) + stdout audit_mcp（零明文）。

        `extra` 原样并入 events（如 rename 的 `old_machine`），不含明文。
        """
        machine = str(rec.get("machine") or "")
        tid = str(rec.get("token_id") or "")
        gw._audit_admin(action, self._remote(), path, result=result,
                        machine=machine, machine_token_id=tid, **extra)
        audit_mcp(machine, tid, "", "mcp_admin", action, remote=self._remote())

    # 批40：六端点共用一套业务码→HTTP 映射（含 rename 的 not-found 与锁超时 503）。
    _MCP_STATUS = {"tokens-corrupt": 500, "machine-exists": 422,
                   "machine-unknown": 404, "not-found": 404,
                   "bad-machine": 400, "tokens-locked": 409}

    def _mcp_error(self, exc: McpAuthError) -> None:
        status = self._MCP_STATUS.get(exc.code)
        if status is not None:
            return self._json(status, {"error": exc.code})
        return self._json(500, {"error": "write-failed"})

    def _handle_mcp_admin_post(self, gw, path: str) -> None:
        # CSRF 已由 do_POST 中心 CSRF 路由门统一校验（fail-closed）。
        seg = [unquote(s) for s in path.split("/") if s]
        if (len(seg) == 6 and seg[:4] == ["api", "admin", "mcp", "pending"]
                and seg[5] in ("approve", "reject")):
            pid = seg[4]
            self._drain_body()
            if not re.fullmatch(r"[0-9a-f]{16}", pid):
                return self._json(404, {"error": "pending-gone"})
            return self._mcp_pending(gw, path, pid, seg[5])
        if seg == ["api", "admin", "mcp", "tokens"]:
            obj, err = self._read_json_checked()
            if err:
                return self._json(err[0], {"error": err[1]})
            if not isinstance(obj, dict):
                return self._json(400, {"error": "bad-json"})
            machine = obj.get("machine")
            if not isinstance(machine, str):
                return self._json(422, {"error": "bad-machine"})
            return self._mcp_issue(gw, path, machine)
        if (len(seg) == 6 and seg[:4] == ["api", "admin", "mcp", "tokens"]
                and seg[5] == "rotate"):
            self._drain_body()
            return self._mcp_rotate(gw, path, seg[4])
        if seg == ["api", "admin", "mcp", "rename"]:
            return self._mcp_rename(gw, path)
        self._drain_body()
        return self._json(404, {"error": "not-found"})

    def _mcp_pending(self, gw, path: str, pid: str, action: str) -> None:
        store = getattr(gw, "mcp_enroll", None)
        if store is None:
            return self._json(404, {"error": "pending-gone"})
        item = (store.pop_for_approve(pid) if action == "approve"
                else store.reject(pid))
        if item is None:
            return self._json(404, {"error": "pending-gone"})
        if action == "reject":
            self._mcp_audit(gw, "mcp_reject", path, item)
            return self._json(200, {"ok": True,
                                    "rejected": self._mcp_pair(item),
                                    **self._mcp_snapshot(gw)})
        try:
            rec = approve_machine_record(gw.data, item)
        except McpAuthError as exc:
            store.restore(item)
            return self._mcp_error(exc)
        except OSError:
            store.restore(item)
            return self._json(500, {"error": "write-failed"})
        self._mcp_audit(gw, "mcp_approve", path, rec)
        return self._json(200, {"ok": True, "approved": self._mcp_pair(rec),
                                **self._mcp_snapshot(gw)})

    def _mcp_issue(self, gw, path: str, machine: str) -> None:
        try:
            rec, token = issue_machine_token(gw.data, machine)
        except McpAuthError as exc:
            return self._mcp_error(exc)
        except OSError:
            return self._json(500, {"error": "write-failed"})
        store = getattr(gw, "mcp_enroll", None)
        if store is not None:
            store.clear_machine(rec["machine"])
        self._mcp_audit(gw, "mcp_issue", path, rec)
        return self._json(201, {"ok": True, "machine": rec["machine"],
                                "token_id": rec["token_id"], "token": token,
                                **self._mcp_snapshot(gw)},
                          extra_headers={"Pragma": "no-cache",
                                         "X-Content-Type-Options": "nosniff"})

    def _mcp_rotate(self, gw, path: str, machine: str) -> None:
        try:
            rec, token = rotate_machine_token(gw.data, machine)
        except McpAuthError as exc:
            return self._mcp_error(exc)
        except OSError:
            return self._json(500, {"error": "write-failed"})
        store = getattr(gw, "mcp_enroll", None)
        if store is not None:
            store.clear_machine(rec["machine"])
        self._mcp_audit(gw, "mcp_rotate", path, rec)
        return self._json(200, {"ok": True, "machine": rec["machine"],
                                "token_id": rec["token_id"], "token": token,
                                **self._mcp_snapshot(gw)},
                          extra_headers={"Pragma": "no-cache",
                                         "X-Content-Type-Options": "nosniff"})

    def _mcp_revoke(self, gw, path: str, machine: str) -> None:
        try:
            rec = revoke_machine_token(gw.data, machine)
        except McpAuthError as exc:
            return self._mcp_error(exc)
        except OSError:
            return self._json(500, {"error": "write-failed"})
        store = getattr(gw, "mcp_enroll", None)
        if store is not None:
            store.mark_revoked(rec["machine"])
        self._mcp_audit(gw, "mcp_revoke", path, rec)
        return self._json(200, {"ok": True, "revoked": self._mcp_pair(rec),
                                **self._mcp_snapshot(gw)})

    def _mcp_rename(self, gw, path: str) -> None:
        """批40 R-2a：已准入机器重命名（锁内就地改名，客户端零感知）。

        仅 `changed=True` 才动入队 store 与审计：跨名 ⇒ 旧名视同刚吊销（旧名
        再自助准入标红）；无论跨名/改大小写 ⇒ 丢弃目标名残留 pending（防抢注）。
        """
        obj, err = self._read_json_checked()
        if err:
            return self._json(err[0], {"error": err[1]})
        if not isinstance(obj, dict):
            return self._json(400, {"error": "bad-json"})
        old, new = obj.get("machine"), obj.get("new_machine")
        if not isinstance(old, str) or not isinstance(new, str):
            return self._json(422, {"error": "bad-machine"})
        prev = old.strip()
        try:
            rec, changed = rename_machine_token(gw.data, prev, new)
        except McpAuthError as exc:
            return self._mcp_error(exc)
        except OSError:
            return self._json(500, {"error": "write-failed"})
        store = getattr(gw, "mcp_enroll", None)
        if changed:
            if rec["machine"].lower() != prev.lower() and store is not None:
                store.mark_revoked(prev)
            if store is not None:
                store.clear_machine(rec["machine"])
            self._mcp_audit(gw, "mcp_rename", path, rec, old_machine=prev)
        return self._json(200, {"ok": True, "renamed": {
            "old_machine": prev, "machine": rec["machine"],
            "token_id": rec["token_id"], "changed": changed},
            **self._mcp_snapshot(gw)})
