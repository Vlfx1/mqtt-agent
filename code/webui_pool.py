"""webui 池/空间面：namespace 辅助 + PoolMember + Gateway PoolMixin。"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import time
import uuid
from datetime import datetime
from pathlib import Path

import paho.mqtt.client as mqtt

import common_config as _common_config
from common_config import (
    Config, identity_path, iter_identities, load_config, machine_id, now_iso,
    slugify_for_path, _validate_namespace, _validate_agent_id,
)
from common_proto import card_topic, dumps, status_topic
from common_store import Store
from bus_ops import _scan_spaces
from bus_ops import pid_alive as _pid_alive
from common_proto import resolve_machine
from node_identity import (
    can_probe_local_pid, infer_connection_mode, infer_machine_local,
    resolve_instance_id,
)
from webui_auth import _token_id
from webui_auth import log


HUMAN_ID = "human-user"

GATEWAY_ID = "webui-gateway"

PUBLIC_NS = "public"

GATEWAY_NAME = "WebUI Gateway（系统服务）"

GATEWAY_DESC = "看板与代持进程：只读归档 + HumanUser 代持收发；非 AI 席位；勿挂 pull（同 client 代持）"

HIDDEN_NS_FILE = "hidden-ns.json"

PURGED_NS_FILE = "purged-ns.json"   # 批40 T2（R-2c）：已彻底删除的 space

class PoolMixin:
    """批12 R-5b 拆分；方法只搬不改。"""
    def enumerate_ns(self) -> set[str]:
        """本机身份库逐 toml 取 namespace 原值 ∪ retained card ∪ 归档/显式创建。"""
        out: set[str] = set()
        for path, _slug, _aid in iter_identities():
            try:
                cfg = load_config(str(path), mkdir=False)
            except Exception:
                continue
            out.add(cfg.namespace)
        try:
            cards, _ = _scan_spaces(self._template, self.args.scan_settle)
            out.update(ns for (ns, _id) in cards)
        except Exception as exc:
            log(f"retained card 枚举失败（仅本机库源）：{exc}")
        out.update(self.archive.known_ns())
        # 批9：显式创建的空 space 也是枚举源（rescan 后不丢）
        with self._hidden_lock:
            out |= self._created_ns
        # v0.4.0 A-6b：墓碑前置过滤（三源都发现不了「已摘除」的 ns）。
        with self._hidden_lock:
            return out - self._hidden_ns
    def _reclaim_stale(self, ns: str, agent_id: str) -> bool:
        """幂等重注册路径：只清「确证死亡」的幽灵 retained；活体/跨机保守不清。"""
        try:
            cards, statuses = _scan_spaces(self._template, self.args.scan_settle)
        except Exception as exc:
            log(f"reclaim 探测失败（{agent_id}@{ns}）：{exc}")
            return False
        key = (ns, agent_id)
        card = cards.get(key)
        if card is None:
            return True                      # card 已消失（如刚过期），可直接重试
        st = statuses.get(key) or {}
        rm = resolve_machine(card, st, local_machine_id=machine_id())
        mid = rm["machine_id"] or rm["machine"]
        holder = str(st.get("holder") or "") or str(card.get("holder") or "")
        if not holder:
            # status 已被 Will 清成 offline 时，从 card 的 endpoints 反解 id 无
            # holder 可查 ⇒ 视为「无活体证据」，交下方 machine 分流判定
            pass
        pid_txt = holder.split("-", 1)[0]
        # v0.3.8 批2（A-5 同判据）：namespace 门——跨 PID namespace 时 _pid_alive
        # 恒 False，旧判据会把**宿主活席**当幽灵清掉（容器内 gateway 误删宿主
        # card 即此源）；不等 ⇒ 落保守分支不清。
        ns_gate = st.get("pid_ns")
        conn = infer_connection_mode(card, st)
        m_local = infer_machine_local(
            card, st, my_machine_id=machine_id(),
            my_instance_id=str(getattr(self, "instance_id", None)
                               or resolve_instance_id(None)), connection_mode=conn)
        if (pid_txt.isdigit() and ns_gate == self._local_pid_ns
                and can_probe_local_pid(conn, m_local)):
            if _pid_alive(int(pid_txt)) is False:
                log(f"reclaim：{agent_id}@{ns} 幽灵 card（holder {holder} 已死）⇒ 清 retained 重试注册")
                self._clear_retained(ns, agent_id)
                return True
            log(f"✗ {agent_id}@{ns} 总线有活 holder（PID {pid_txt}）——"
                "疑似另一 gateway 实例在持本 ns，跳过（不抢锁）")
            return False
        log(f"reclaim 保守跳过：{agent_id}@{ns} card 存在但无法确证死活"
            f"（machine={mid or '无'} holder={holder or '无'}）")
        return False
    def _clear_retained(self, ns: str, agent_id: str) -> None:
        """空 payload 覆盖 retained（独立短连接；沿用网关实例与 1883 凭据）。"""
        from mqtt_conn import make_client
        cfg = _cfg_template(
            ns, self.args.broker_host, self.args.broker_port,
            instance_id=getattr(self, "instance_id", None),
            broker_username=getattr(self, "broker_username", ""),
            broker_password_file=getattr(self, "broker_password_file", ""))
        c = make_client(cfg, client_id=f"webui-reclaim-{uuid.uuid4().hex[:6]}",
                        protocol=mqtt.MQTTv5, reconnect_on_failure=False)
        c.connect(cfg.host, cfg.port, keepalive=5)
        c.loop_start()
        time.sleep(0.3)
        for topic in (card_topic(cfg, agent_id), status_topic(cfg, agent_id)):
            c.publish(topic, b"", qos=1, retain=True).wait_for_publish(timeout=5)
        time.sleep(0.3)
        c.loop_stop()
        c.disconnect()
    def _ensure_identity(self, ns: str, agent_id: str, name: str,
                         desc: str, caps: str) -> Config | None:
        """幂等注册（已有 toml 跳过）+ load_config；失败回收幽灵后再试一次。"""
        path = identity_path(ns, agent_id)
        for attempt in (1, 2):
            if path.exists():
                break
            try:
                from confsel_identity import register_oneshot
                path = register_oneshot(host=self.args.broker_host,
                                        port=self.args.broker_port,
                                        ns=ns, wt="master", agent_id=agent_id,
                                        name=name, description=desc,
                                        capabilities=caps)
                break
            except SystemExit:
                if attempt == 1 and self._reclaim_stale(ns, agent_id):
                    continue
                log(f"register {agent_id}@{ns} 被护栏拒绝且不可 reclaim，跳过该 ns")
                return None
            except Exception as exc:
                log(f"register {agent_id}@{ns} 异常：{exc}")
                return None
        try:
            # mkdir=False：池库在 webui-data 下自管，不在 ~/.mqtt-agent 造目录
            cfg = load_config(str(path), mkdir=False)
            cfg.host = self.args.broker_host
            cfg.port = self.args.broker_port
            iid = getattr(self, "instance_id", "")
            if iid:
                cfg.instance_id = str(iid)
            cfg.broker_username = str(getattr(self, "broker_username", "")
                                      or getattr(cfg, "broker_username", ""))
            cfg.broker_password_file = str(getattr(self, "broker_password_file", "")
                                           or getattr(cfg, "broker_password_file", ""))
            return cfg
        except Exception as exc:
            log(f"load_config {path} 失败：{exc}")
            return None
    def _ensure_agent_broadcast_toml(self, ns: str, agent_id: str) -> None:
        """批9 R-1：网关身份 toml 双置 `[agent] broadcast = true`（clobber 旧键）。"""
        path = identity_path(ns, agent_id)
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            log(f"⚠ broadcast toml 读取失败（{path}）：{exc}")
            return
        # 子代理 P2：不仅查 true——[agent] 段内已有 broadcast=false 时必须替换，
        # 否则插入第二个同名键会让 tomllib 拒载（下次启动池空、面板死）。
        out, in_agent, seen = [], False, False
        for line in text.splitlines():
            stripped = line.strip()
            if stripped.startswith("["):
                in_agent = stripped == "[agent]"
            if in_agent and re.match(r"broadcast\s*=", stripped):
                if not seen:
                    out.append("broadcast = true")
                    seen = True
                continue
            out.append(line)
        if not seen:
            out2, inserted = [], False
            for line in out:
                out2.append(line)
                if not inserted and line.strip() == "[agent]":
                    out2.append("broadcast = true")
                    inserted = True
            if not inserted:
                out2 += ["", "[agent]", "broadcast = true"]
            out = out2
        tmp = path.with_name(path.name + f".tmp{os.getpid()}")
        try:
            tmp.write_text("\n".join(out) + "\n", encoding="utf-8")
            os.replace(tmp, path)
            log(f"池身份 {agent_id}@{ns}：toml 已置 broadcast=true")
        except OSError as exc:
            log(f"⚠ broadcast toml 写入失败（{path}）：{exc}")
    def ensure_pool(self) -> None:
        """只对 public 建池（webui-gateway 单点）；其余 space 不建代持身份。"""
        ns = self.public_ns
        with self._pool_lock:
            if ns in self.pool:
                return
        cfg = self._ensure_identity(ns, GATEWAY_ID, "WebUI Gateway",
                                    "面板网关身份（Public space 单点）", "gateway")
        if cfg is None:
            log(f"✗ Public 单点注册失败（{GATEWAY_ID}@{ns}），池未建立")
            return
        # T1 的 Config 有 broadcast 字段；T1 未合流时给对象挂上同名字段，
        # card_payload 读 getattr 时同样生效（跨槽并行期兼容）。
        cfg.broadcast = True
        self._ensure_agent_broadcast_toml(ns, GATEWAY_ID)
        store = _open_pool_store(self._pool_db_path(ns),
                                 getattr(self, "instance_id", None))
        with self._pool_lock:
            if ns in self.pool:      # 双检（rescan/HTTP 并发）
                return
            self.pool[ns] = PoolMember(ns, cfg, store)
        log(f"池 +{ns}（{GATEWAY_ID} 单点就位）")
        if self.connected.is_set():
            self.subscribe_ns(ns)
            self._announce_member(ns)
    def _audit_manage(self, kind: str, ns: str | None, remote: str, path: str,
                      result: str = "ok", **extra) -> None:
        """管理面审计（只落 token_id，永不含 token 明文）。"""
        detail = {"remote": remote, "path": path, "result": result}
        cur = self._admin_token_current()
        if cur:
            detail["token_id"] = _token_id(cur)
        detail.update({k: v for k, v in extra.items() if v is not None})
        try:
            self._log_event(kind, ns, detail)
        except Exception as exc:                  # noqa: BLE001
            log(f"⚠ {kind} 审计写入失败（不影响主流程）：{type(exc).__name__}: {exc}")
    def _suppress_seat_upsert(self, ns: str, seat_id: str, ttl_s: float = 5.0) -> None:
        """批47 R-3：短期 tombstone，屏蔽归档/删除后旧 retained/revoke 回灌。"""
        with self._seat_tombs_lock:
            self._seat_tombs[(ns, seat_id)] = (
                time.monotonic() + max(0.0, float(ttl_s)), time.time())
    def _clear_seat_suppress(self, ns: str, seat_id: str) -> None:
        with self._seat_tombs_lock:
            self._seat_tombs.pop((ns, seat_id), None)
    def _seat_suppress_blocks(self, ns: str, seat_id: str, kind: str,
                              payload: dict) -> bool:
        """tombstone 期内仅放行 ts 晚于建立时刻的新发 online status。"""
        now = time.monotonic()
        with self._seat_tombs_lock:
            rec = self._seat_tombs.get((ns, seat_id))
            if rec is None:
                return False
            if now >= rec[0]:
                self._seat_tombs.pop((ns, seat_id), None)
                return False
        if kind == "status" and payload.get("status") == "online":
            raw = str(payload.get("timestamp") or payload.get("ts") or "").strip()
            try:
                if raw and datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp() > rec[1]:
                    with self._seat_tombs_lock:
                        self._seat_tombs.pop((ns, seat_id), None)
                    return False
            except (TypeError, ValueError):
                pass
        return True
    def _drop_pool_member(self, ns: str) -> bool:
        """移除池成员：退订该 ns 全部 pattern + 关闭池库；不碰总线 retained。"""
        with self._pool_lock:
            m = self.pool.pop(ns, None)
        if m is None:
            return False
        if self.connected.is_set():
            for p in self.sub_patterns(ns):
                with self._subs_lock:
                    self._subscribed.discard(p)
                try:
                    self._client.unsubscribe(p)
                except Exception as exc:          # noqa: BLE001
                    log(f"退订 {p} 失败（忽略）：{exc}")
        try:
            m.store.db.close()
        except Exception as exc:                  # noqa: BLE001
            log(f"池库关闭失败（{ns}）：{exc}")
        log(f"池 -{ns}（space 摘除：已退订 + 池库关闭）")
        return True
    def _pool_db_path(self, ns: str) -> Path:
        pool_dir = self.data / "humanuser"
        resolver = getattr(_common_config, "resolve_pool_db_path", None)
        if callable(resolver):
            return resolver(pool_dir, ns)
        return pool_dir / f"{slugify_for_path(ns)}.db"
    def _pool_db_rows(self, ns: str) -> tuple[bool, int]:
        """池库存在性 + messages 行数（只读打开；库被本进程占用也可读）。"""
        path = self._pool_db_path(ns)
        if not path.exists():
            return False, 0
        try:
            con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=3)
            try:
                return True, con.execute(
                    "SELECT COUNT(*) FROM messages").fetchone()[0]
            finally:
                con.close()
        except sqlite3.Error as exc:
            log(f"池库计数失败（{ns}）：{exc}")
            return True, -1
    def _space_known(self, ns: str) -> bool:
        with self._pool_lock:
            if ns in self.pool:
                return True
        if ns in self._known_ns:
            return True
        with self._hidden_lock:
            if ns in self._hidden_ns:
                return True
        return ns in self.enumerate_ns()
    def _space_known_snapshot(self, ns: str) -> bool:
        """非扫描快照判定（purge-preview 专用）：绝不触发 broker retained 扫描。"""
        with self._pool_lock:
            if ns in self.pool:
                return True
        if ns in self._known_ns:
            return True
        with self._hidden_lock:
            if ns in self._hidden_ns or ns in self._created_ns:
                return True
        try:
            if ns in self.archive.known_ns():
                return True
        except Exception:
            pass
        return False
    def space_create(self, name: str) -> tuple[int, dict]:
        """增 space：schema v3 下按 `name` 分配短 UID `sp_<8hex>` 写入映射表；无表时回落旧路径。"""
        raw_name = str(name or "").strip()
        arch = getattr(self, "archive", None)
        use_nm = False
        if arch is not None and callable(getattr(arch, "has_name_map_tables", None)):
            try: use_nm = bool(arch.has_name_map_tables())
            except Exception: use_nm = False
        if use_nm:
            import webui_name_map as _nm
            hit = None
            resolver = getattr(arch, "resolve_space", None)
            if callable(resolver):
                try:
                    hit = resolver(raw_name, prefer_id=True)
                except Exception:
                    hit = None
            if isinstance(hit, dict) and str(hit.get("space_id") or ""):
                sid0 = str(hit["space_id"])
                with self._hidden_lock:
                    revived = sid0 in self._hidden_ns
                    if revived:
                        self._hidden_ns.discard(sid0)
                        self._purged_ns.discard(sid0)
                        _save_hidden_ns(self.data, self._hidden_ns)
                        _save_purged_ns(self.data, self._purged_ns)
                        self._created_ns.add(sid0)
                        _save_created_ns(self.data, self._created_ns)
                if revived:
                    self._known_ns.add(sid0)
                    self._ns_sorted = sorted(self._known_ns, key=len, reverse=True)
                    self.sync_observations({sid0})
                    return 200, {"ok": True, "ns": sid0, "space_id": sid0,
                                 "name": str(hit.get("name") or sid0),
                                 "seats": [], "revived": True}
            try:
                sp = arch.create_space(raw_name)
            except _nm.NameMapError as exc:
                if exc.code == "conflict":
                    return 409, {"error": "semantic_conflict", "detail": exc.message,
                                 "details": {"reason": "name_conflict"}}
                if exc.code == "reserved_name":
                    return 403, {"error": "reserved_name", "detail": exc.message}
                return 422, {"error": "invalid-name", "detail": exc.message}
            sid = sp["space_id"]
            self._known_ns.add(sid)
            with self._hidden_lock:
                self._hidden_ns.discard(sid)
                self._purged_ns.discard(sid)
                self._created_ns.add(sid)
                _save_created_ns(self.data, self._created_ns)
            self._ns_sorted = sorted(self._known_ns, key=len, reverse=True)
            self.sync_observations({sid})
            return 201, {"ok": True, "ns": sid, "space_id": sid, "name": sp["name"],
                         "seats": [], "revived": False}
        name = str(name or "")
        try:
            _validate_namespace(name)
        except ValueError as exc:
            return 422, {"error": "invalid-name", "detail": str(exc)}
        if name.startswith("$"):
            return 422, {"error": "invalid-name",
                         "detail": f"namespace 不许以 $ 开头（broker 系统主题保留）：{name!r}"}
        # Public 是保留名——slug 碰撞（public! / Public / 尾随空格）会与
        # humanuser/public.db 撞同一路径（子代理 P1），一律拒绝。
        if _same_ns(name, self.public_ns):
            return 422, {"error": "reserved-name",
                         "detail": f"{name!r} 与 Public（{self.public_ns}）slug 碰撞"}
        with self._hidden_lock:
            revived = name in self._hidden_ns
            if revived:
                self._hidden_ns.discard(name)
                _save_hidden_ns(self.data, self._hidden_ns)
            # 批40 T2（R-2c）：复活即摘「已彻底删除」标（purge 后同名重建属新 space）
            if name in self._purged_ns:
                self._purged_ns.discard(name)
                _save_purged_ns(self.data, self._purged_ns)
        if not revived:
            with self._pool_lock:
                in_pool = name in self.pool
            if in_pool or name in self.enumerate_ns():
                return 409, {"error": "exists", "ns": name,
                             "hint": "该 space 已在面板/总线上（若为残留身份，请先 "
                                     "DELETE /api/spaces/{name} 摘除或 purge 清理后再建）"}
        # space_create **不建池**——建 space 只进面板视图（观测集）；
        # pool 仅 public（身份/发信面）。
        self._known_ns.add(name)
        with self._hidden_lock:
            self._created_ns.add(name)
            _save_created_ns(self.data, self._created_ns)
        self._ns_sorted = sorted(self._known_ns, key=len, reverse=True)
        self.sync_observations({name})
        return (200 if revived else 201), {
            "ok": True, "ns": name, "seats": [],
            "revived": revived}
    def space_hide(self, name: str) -> tuple[int, dict]:
        """删 space 默认档：墓碑 + 退订观测集 + 池库关闭（总线 retained 不动）。"""
        if _same_ns(name, self.public_ns):
            return 422, {"error": "public-ns-protected", "ns": name}
        if not self._space_known(name):
            return 404, {"error": "not-found", "ns": name}
        with self._hidden_lock:
            self._hidden_ns.add(name)
            self._created_ns.discard(name)
            _save_hidden_ns(self.data, self._hidden_ns)
            _save_created_ns(self.data, self._created_ns)
            # 批40 T2（R-2c）：曾被 purge 后同名重建再 hide ⇒ 仍是可恢复的隐藏 space
            if name in self._purged_ns:
                self._purged_ns.discard(name)
                _save_purged_ns(self.data, self._purged_ns)
        self._drop_pool_member(name)
        self.unsubscribe_ns(name)
        self._known_ns.discard(name)
        self._ns_sorted = sorted(self._known_ns, key=len, reverse=True)
        return 200, {"ok": True, "ns": name, "mode": "hide", "reversible": True}
    def space_purge_preview(self, name: str) -> tuple[int, dict]:
        """purge 预检计数（不可逆档前端确认框的数据源；非扫描快照）。"""
        if _same_ns(name, self.public_ns):
            return 422, {"error": "public-ns-protected", "ns": name}
        if not self._space_known_snapshot(name):
            return 404, {"error": "not-found", "ns": name}
        counts = self.archive.counts_ns(name)
        db_exists, db_rows = self._pool_db_rows(name)
        with self._hidden_lock:
            hidden = name in self._hidden_ns
        return 200, {"ns": name, "hidden": hidden,
                     "counts": {**counts,
                                "pool_db_exists": db_exists,
                                "pool_db_rows": db_rows}}
    def space_purge(self, name: str, confirm: str) -> tuple[int, dict]:
        """删 space 不可逆档：预检计数 → prune 归档 + 删池库 + 墓碑。"""
        if _same_ns(name, self.public_ns):
            return 422, {"error": "public-ns-protected", "ns": name}
        if str(confirm or "") != name:
            return 422, {"error": "confirm-mismatch", "expect": name}
        if not self._space_known(name):
            return 404, {"error": "not-found", "ns": name}
        deleted = self.archive.counts_ns(name)
        db_exists, db_rows = self._pool_db_rows(name)
        deleted.update({"pool_db_exists": db_exists, "pool_db_rows": db_rows})
        # 先落墓碑，防 60s rescan 在摘池/prune 窗口把 ns 带回池。
        with self._hidden_lock:
            self._hidden_ns.add(name)
            self._created_ns.discard(name)
            _save_hidden_ns(self.data, self._hidden_ns)
            _save_created_ns(self.data, self._created_ns)
        self._drop_pool_member(name)
        self.unsubscribe_ns(name)
        self.archive.prune_ns(name)
        _delete_name_map_rows(self.archive, name)
        base = self._pool_db_path(name)
        for suffix in ("", "-wal", "-shm"):
            try:
                Path(str(base) + suffix).unlink()
            except FileNotFoundError:
                pass
            except OSError as exc:
                log(f"池库文件删除失败（{base}{suffix}）：{exc}")
        self._known_ns.discard(name)
        self._ns_sorted = sorted(self._known_ns, key=len, reverse=True)
        # purge 成功 ⇒ 记入 purged-ns.json，hidden 墓碑原样保留。
        with self._hidden_lock:
            self._purged_ns.add(name)
            _save_purged_ns(self.data, self._purged_ns)
        return 200, {"ok": True, "ns": name, "mode": "purge",
                     "deleted": deleted}
    def hidden_names(self) -> list[str]:
        """批40 T2（R-2c）：折叠区清单=隐藏且未彻底删除的 space（不含 Public）。"""
        with self._hidden_lock:
            return sorted(self._hidden_ns - self._purged_ns - {self.public_ns})
    def card_delete(self, ns: str, agent_id: str) -> tuple[int, dict]:
        """删 card：空 payload 覆盖 retained card+status + 连带删 seats/映射表行（幂等）。"""
        try:
            _validate_namespace(ns)
        except ValueError as exc:
            return 422, {"error": "invalid-ns", "detail": str(exc)}
        agent_id = str(agent_id or "")
        if not agent_id:
            return 422, {"error": "invalid-id",
                         "detail": "card id 不许为空"}
        try:
            _validate_agent_id(agent_id)          # 防 `/` `+` `#` 污染 retained 主题
        except ValueError as exc:
            return 422, {"error": "invalid-id", "detail": str(exc)}
        # 批48 T1（D-1=A）：保留席 + 在线门必须在任何 broker/DB 副作用之前。
        if agent_id == GATEWAY_ID:
            return 403, {"error": "reserved_seat"}
        if _same_ns(ns, self.public_ns) and agent_id == HUMAN_ID:
            return 422, {"error": "human-user-protected",
                         "detail": "human-user card/status 由云端代持侧维护"}
        if agent_id == HUMAN_ID:
            return 403, {"error": "reserved_seat"}
        from webui_delivery import _seat_is_live
        if _seat_is_live(self.seat_view(ns, agent_id)):
            return 409, {"error": "seat_online",
                         "hint": "请先停止该席位待其离线后再删除"}
        try:
            self._clear_retained(ns, agent_id)
        except Exception as exc:                  # noqa: BLE001
            return 500, {"error": f"clear-failed: {exc}"}
        seats_removed = self.archive.delete_seats(ns, agent_id)
        _delete_name_map_rows(self.archive, ns, agent_id)
        return 200, {"ok": True, "ns": ns, "id": agent_id,
                     "seats_removed": seats_removed,
                     "note": "已彻底移除（seats 已清）"}
    def seat_archive(self, ns: str, seat_id: str) -> tuple[int, dict]:
        """批47 R-3：手动归档（仅离线非保留席；幂等）。"""
        from webui_delivery import _seat_is_live
        try:
            ns = _validate_namespace(ns)
            seat_id = _validate_agent_id(str(seat_id or ""))
        except ValueError as exc:
            return 400, {"error": "invalid-args", "detail": str(exc)}
        if seat_id in (GATEWAY_ID, HUMAN_ID):
            return 403, {"error": "reserved_seat"}
        meta = self.archive.seat_meta(ns, seat_id)
        if not meta["exists"]:
            return 404, {"error": "seat_not_found"}
        if meta["archived"]:
            return 200, {"ok": True, "archived": True, "already_archived": True}
        if _seat_is_live(self.seat_view(ns, seat_id)):
            return 409, {"error": "seat_online",
                         "hint": "请先停止该席位待其离线后再归档"}
        self._suppress_seat_upsert(ns, seat_id, ttl_s=5.0)
        wake = getattr(self, "wake", None)
        if wake is not None and hasattr(wake, "revoke_seat"):
            wake.revoke_seat(ns, seat_id, reason="seat_archived", publish_offline=False)
        at = now_iso()
        if not self.archive.archive_seat(ns, seat_id, meta["updated_at"], at):
            self._clear_seat_suppress(ns, seat_id)
            return 409, {"error": "seat_online"}
        return 200, {"ok": True, "archived": True, "archived_at": at}
    def seat_restore(self, ns: str, seat_id: str) -> tuple[int, dict]:
        """批47 R-3：复位已归档席（同事务刷 updated_at 防 prune 回卷）。"""
        try:
            ns = _validate_namespace(ns)
            seat_id = _validate_agent_id(str(seat_id or ""))
        except ValueError as exc:
            return 400, {"error": "invalid-args", "detail": str(exc)}
        if seat_id in (GATEWAY_ID, HUMAN_ID):
            return 403, {"error": "reserved_seat"}
        meta = self.archive.seat_meta(ns, seat_id)
        if not meta["exists"]:
            return 404, {"error": "seat_not_found"}
        if not meta["archived"]:
            return 200, {"ok": True, "restored": True, "already_active": True}
        if self.archive.restore_seat(ns, seat_id) <= 0:
            meta2 = self.archive.seat_meta(ns, seat_id)
            if not meta2["exists"]:
                return 404, {"error": "seat_not_found"}
            if not meta2["archived"]:
                return 200, {"ok": True, "restored": True, "already_active": True}
        self._clear_seat_suppress(ns, seat_id)
        return 200, {"ok": True, "restored": True}
    def seat_archive_delete(self, ns: str, seat_id: str) -> tuple[int, dict]:
        """批47 R-3：删除已归档席（先 tombstone/revoke/清 retained，再删 seats）。"""
        try:
            ns = _validate_namespace(ns)
            seat_id = _validate_agent_id(str(seat_id or ""))
        except ValueError as exc:
            return 400, {"error": "invalid-args", "detail": str(exc)}
        if seat_id in (GATEWAY_ID, HUMAN_ID):
            return 403, {"error": "reserved_seat"}
        meta = self.archive.seat_meta(ns, seat_id)
        if not meta["exists"]:
            return 404, {"error": "seat_not_found"}
        if not meta["archived"]:
            return 409, {"error": "seat_not_archived",
                         "hint": "请先归档该离线席位再删除归档"}
        self._suppress_seat_upsert(ns, seat_id, ttl_s=10.0)
        wake = getattr(self, "wake", None)
        if wake is not None and hasattr(wake, "revoke_seat"):
            wake.revoke_seat(ns, seat_id, reason="seat_deleted", publish_offline=False)
        try:
            self._clear_retained(ns, seat_id)
        except Exception:                           # noqa: BLE001
            return 503, {"error": "clear_retained_failed"}
        removed = self.archive.delete_archived_seat(ns, seat_id)
        if removed <= 0:
            meta2 = self.archive.seat_meta(ns, seat_id)
            if not meta2["exists"]:
                return 404, {"error": "seat_not_found"}
            if not meta2["archived"]:
                return 409, {"error": "seat_not_archived"}
        _delete_name_map_rows(self.archive, ns, seat_id)
        return 200, {"ok": True, "deleted": True, "seats_removed": removed}


def _hidden_ns_path(data_dir: Path) -> Path:
    return data_dir / HIDDEN_NS_FILE

def _load_hidden_ns(data_dir: Path) -> set[str]:
    """载入墓碑集合（显示摘除的 ns）。文件缺失/损坏 ⇒ 空集 + 告警，不阻断启动。

    ⚠️ 损坏时不静默删文件：留档给人工核对（墓碑丢失会让隐藏的 ns 在
    60s rescan 后复活——这是预审 P0 的原始事故形态）。
    """
    path = _hidden_ns_path(data_dir)
    if not path.exists():
        return set()
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        log(f"⚠ {path} 无法解析（按空集继续，隐藏列表可能复活）：{exc}")
        return set()
    items = raw.get("hidden") if isinstance(raw, dict) else raw
    if not isinstance(items, list):
        log(f"⚠ {path} 形状非法（期望 list 或 {{\"hidden\": [...]}}），按空集继续")
        return set()
    return {str(x) for x in items if str(x)}

def _save_hidden_ns(data_dir: Path, hidden: set[str]) -> None:
    """原子写墓碑集合（tmp + os.replace；面板 QPS 低，无需锁外合并）。"""
    path = _hidden_ns_path(data_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp{os.getpid()}")
    tmp.write_text(dumps({"hidden": sorted(hidden)}), encoding="utf-8")
    os.replace(tmp, path)


def _purged_ns_path(data_dir: Path) -> Path:
    return data_dir / PURGED_NS_FILE


def _load_purged_ns(data_dir: Path) -> set[str]:
    """批40 T2（R-2c）：载入「已彻底删除」space 集合。口径沿 _load_hidden_ns：
    文件缺失/损坏 ⇒ 空集 + 告警、不删文件、不阻断启动（最坏情况=折叠区多列出
    一个已删 space，再点一次彻底删除即收敛）。"""
    path = _purged_ns_path(data_dir)
    if not path.exists():
        return set()
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        items = raw.get("purged") if isinstance(raw, dict) else raw
        if not isinstance(items, list):
            raise ValueError("期望 list 或 {\"purged\": [...]}")
        return {str(x) for x in items if str(x)}
    except (OSError, ValueError, AttributeError) as exc:
        log(f"⚠ {path} 无法解析（按空集继续，已删 space 可能重现在折叠区）：{exc}")
        return set()


def _save_purged_ns(data_dir: Path, purged: set[str]) -> None:
    """原子写（tmp + os.replace），口径同 _save_hidden_ns。"""
    path = _purged_ns_path(data_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp{os.getpid()}")
    tmp.write_text(dumps({"purged": sorted(purged)}), encoding="utf-8")
    os.replace(tmp, path)


def _created_ns_path(data_dir: Path) -> Path:
    return data_dir / "spaces-created.json"

def _load_created_ns(data_dir: Path) -> set[str]:
    path = _created_ns_path(data_dir)
    if not path.exists():
        return set()
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return {str(x) for x in (raw.get("created") or []) if str(x)}
    except (OSError, ValueError, AttributeError) as exc:
        log(f"⚠ {path} 无法解析（按空集继续）：{exc}")
        return set()

def _save_created_ns(data_dir: Path, created: set[str]) -> None:
    path = _created_ns_path(data_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp{os.getpid()}")
    tmp.write_text(dumps({"created": sorted(created)}), encoding="utf-8")
    os.replace(tmp, path)

def _ns_slug(name) -> str:
    """路径级 ns 键（与 slugify_for_path 同源，统一小写防 Windows 大小写碰撞）。"""
    return slugify_for_path(str(name or "")).lower()

def _same_ns(a, b) -> bool:
    return _ns_slug(a) == _ns_slug(b)

def _delete_name_map_rows(archive, space_id: str, seat_id: str | None = None) -> None:
    """best-effort 删映射表行（持 archive._lock；无表/无 db 的旧桩跳过）。"""
    db, lock = getattr(archive, "db", None), getattr(archive, "_lock", None)
    if db is None or lock is None:
        return
    try:
        import webui_name_map as _nm
        inst = _nm.normalize_owner_instance(getattr(archive, "instance_id", None))
        with lock:
            if not _nm.has_name_map_tables(db):
                return
            if seat_id is None:
                db.execute("DELETE FROM agents WHERE instance_id=? AND space_id=?", (inst, space_id))
                db.execute("DELETE FROM spaces WHERE instance_id=? AND space_id=?", (inst, space_id))
            else:
                db.execute("DELETE FROM agents WHERE instance_id=? AND space_id=? AND seat_id=?",
                           (inst, space_id, seat_id))
            db.commit()
    except Exception as exc:                  # noqa: BLE001
        log(f"映射表清理失败（{space_id}）：{exc}")


def _open_pool_store(path: Path, instance_id: str | None = None) -> Store:
    """跨槽兼容：新 Store 支持 instance_id，旧 Store(path) 无该关键字时回落。"""
    if instance_id:
        try:
            return Store(path, instance_id=instance_id)
        except TypeError as exc:
            if "instance_id" not in str(exc):
                raise
    return Store(path)


class PoolMember:
    """Public space 单点：webui-gateway 身份（cfg + Store）。"""

    def __init__(self, ns: str, agent_cfg: Config, store: Store):
        self.ns = ns
        self.agent_cfg = agent_cfg
        self.store = store

def _cfg_template(ns: str, host: str, port: int, *, instance_id=None,
                  broker_username: str = "",
                  broker_password_file: str = "") -> Config:
    """给 _liveness_tier / _scan_spaces / 主题构造用的最小 cfg（含实例与 1883 凭据）。"""
    c = Config()
    c.namespace = ns
    c.host = host
    c.port = port
    if instance_id is not None and str(instance_id) != "":
        c.instance_id = str(instance_id)
    c.broker_username = str(broker_username or "")
    c.broker_password_file = str(broker_password_file or "")
    if c.broker_password_file:
        p = Path(c.broker_password_file).expanduser()
        c.config_base_dir = p.parent if p.is_absolute() else Path.cwd()
    return c
