"""webui 网关核心：GatewayCore（生命周期/订阅/rescan/run）。"""
from __future__ import annotations

import hashlib
import os
import sys
import threading
import time
import uuid
from pathlib import Path

import paho.mqtt.client as mqtt
from paho.mqtt.properties import Properties
from paho.mqtt.packettypes import PacketTypes

from common_config import now_iso, _validate_namespace
from common_proto import (
    card_topic, cards_wildcard, dumps, groups_wildcard, inbox_topic,
    inbox_wildcard, pid_namespace, presence_refresh, results_topic,
    results_wildcard, status_payload, status_props, status_topic,
    status_wildcard, task_result_wildcard,
)
from webui_delivery import in_backup_window
from webui_auth import (
                       ADMIN_TOKEN_FILE, DEFAULT_TRUSTED_PROXIES,
                       LoginLimiter, V2RateLimiter, _auth_env_mode, _auth_mode_path, log
)
from webui_archive import Archive
from instance_store import ensure_instance_id
from webui_mcp_enroll import McpEnrollStore
from webui_mcp_oauth_core import OAuthRateBucket
from webui_sse import SSEHub
from webui_wake import WakeHub
from webui_pool import (GATEWAY_ID, PUBLIC_NS, PoolMember, _cfg_template,
                        _load_created_ns, _load_hidden_ns, _load_purged_ns)

# 批26 R-3（T3）：群聊通配订阅单一真源（T1 已合流，垫片清零）。
from bus_receiver import attach_manual_ack

# 批40 T2（R-2b）：席位软归档——首扫前留给 retained 重放的稳定窗 / 此后扫描周期。
SEAT_ARCHIVE_SETTLE_S = 5.0
SEAT_ARCHIVE_INTERVAL_S = 3600.0


class GatewayCore:
    """批12 R-5b 拆分；方法只搬不改。"""
    def __init__(self, args):
        self.args = args
        self.data = Path(args.data)
        self.instance_id = ensure_instance_id(self.data)
        self.broker_username = str(getattr(args, "broker_username", "") or "").strip()
        self.broker_password_file = str(getattr(args, "broker_password_file", "") or "").strip()
        self._broker_password = self._load_broker_password()
        # v0.5.0 批5 S-D：updater 边车 unix socket（P0-b：webui 零新增宿主挂载，
        # 经共享 named volume 连边车；路径可配，缺省关断=代理不启用）
        self.updater_sock = getattr(args, "updater_sock", "") or ""
        self.archive = Archive(self.data / "archive.db", instance_id=self.instance_id)
        self.hub = SSEHub()
        # 批47 R-3：短期席位 tombstone（(ns,id) -> (monotonic 截止, wall_epoch)）。
        self._seat_tombs, self._seat_tombs_lock = {}, threading.Lock()
        self.wake = WakeHub(
            self,
            heartbeat=float(getattr(args, "wake_heartbeat", 30.0) or 30.0),
            ttl=float(getattr(args, "wake_ttl", 120.0) or 120.0),
            ping=float(getattr(args, "wake_ping", 15.0) or 15.0))
        self.holder = f"{os.getpid()}-{uuid.uuid4().hex[:8]}"
        # 批38 T1（D-6b=A）：client_id 按 data_dir 稳定派生——同目录重启恒定，
        # 不同 --data 双实例天然不碰撞；配合 clean_start=False 补收在途信。
        self.client_id = (f"webui-gateway-"
                          f"{hashlib.sha256(str(self.data.resolve()).encode()).hexdigest()[:12]}")
        # 批38 T1：云端 MCP 冷启动水位窗口（T2 经 getattr 安全读）。
        self.mcp_coldstart_window = float(
            getattr(args, "mcp_coldstart_window", 3600.0) or 0.0)
        # 批39 T1（D-1=A）：机器自助准入纯内存队列——进程内单实例，绝不落盘。
        self.mcp_enroll = McpEnrollStore()
        # v0.3.8 批2（A-5 稳健档）：本进程 PID namespace 指纹缓存——ghost 判定的
        # namespace 门用它对 status 载荷的 pid_ns 做相等比较（Linux 容器内=inode
        # 号；非 Linux=None，双 None 相等 ⇒ 保留 Windows 现行 PID 判死行为）。
        self._local_pid_ns = pid_namespace()
        # v0.5.0 S-B：鉴权开关。auth-mode.json 持久 marker（marker>env>default），
        # 启动期严格校验（损坏/非法 ⇒ ValueError 由 main 转启动失败）；运行期
        # 每请求读 marker（auth_status）⇒ 面板/CLI 写盘下一请求即生效。
        self.admin_token_path = self.data / ADMIN_TOKEN_FILE
        self.auth_mode_path = _auth_mode_path(self.data)
        self._auth_env_enabled = _auth_env_mode()   # 非法值 ⇒ ValueError
        self._auth_boot_enabled, self._auth_boot_source = self._init_auth_mode()
        self._admin_token = self._init_admin_token()
        self._auth_denied_at: dict[str, float] = {}   # remote -> 上次 denied 时刻
        self._auth_denied_lock = threading.Lock()
        # v0.4.0 A-6b：space 墓碑。**必须在 rescan/ensure_pool 之前载入**——
        # 隐藏的 ns 每次 rescan 都会被 enumerate_ns 的三源（身份库/retained/
        # 归档）重新发现，不前置过滤 ⇒ 60s 后复活（预审 P0 的原始事故形态）。
        self._hidden_ns: set[str] = _load_hidden_ns(self.data)
        self._hidden_lock = threading.Lock()
        # 批40 T2（R-2c）：已彻底删除的 space 集合——折叠区清单 = hidden − purged。
        self._purged_ns: set[str] = _load_purged_ns(self.data)
        # 批40 T2（P-3）：席位软归档首扫就绪时刻（monotonic）；None=未就绪。
        # retained 重放会把 seats.updated_at 刷成 now ⇒ 首扫必须排在连接后首次
        # rescan + 稳定窗之后，否则停机超阈值的在线席位会被整批误归档。
        self._seat_archive_due: float | None = None
        # 批9：显式创建的空 space（无 card/身份/归档）需持久化，否则下次 rescan 丢失
        self._created_ns: set[str] = _load_created_ns(self.data)
        self.started_at = now_iso()
        self.last_update = self.started_at   # V8 断连提示口径：最后归档时刻
        self.pool: dict[str, PoolMember] = {}
        self._pool_lock = threading.Lock()
        self.connected = threading.Event()
        self._stop = threading.Event()
        self._ack_sup = None
        self._known_ns: set[str] = set()
        self._ns_sorted: list[str] = []
        self._template = _cfg_template(
            "probe", args.broker_host, args.broker_port,
            instance_id=self.instance_id,
            broker_username=self.broker_username,
            broker_password_file=self.broker_password_file)
        self._subscribed: set[str] = set()      # 已订阅 pattern（跨重连幂等）
        self._subs_lock = threading.Lock()      # 回调线程写 / HTTP 线程读
        # 批9 R-1/P1-J：观测集与身份池解耦——订阅面=所有已发现 space，
        # pool 仅 public（身份/发信面）。hide/purge 显式退订观测集。
        self._observed_ns: set[str] = set()
        # 批12 M1b：A-8 逐 ns 池形态已删除；产品唯一形态=Public 单点
        # （webui-gateway）；`--public-ns` 可改 Public 名。
        self.public_ns = str(getattr(args, "public_ns", "") or PUBLIC_NS)
        try:
            _validate_namespace(self.public_ns)
        except ValueError as exc:
            raise ValueError(f"--public-ns 非法：{exc}") from exc
        if "+" in self.public_ns or "#" in self.public_ns \
                or any(ch.isspace() for ch in self.public_ns):
            raise ValueError(f"--public-ns 非法（禁通配符/空白）：{self.public_ns!r}")
        # 批9 R-3：login 失败桶（KDF 前置）。锁窗判定与失败记账纯逻辑可注入时钟。
        self.login_limiter = LoginLimiter()
        self.v2_limiter = V2RateLimiter()
        # 批56 T1：OAuth 全局限速桶（v1.14.1：授权端点静默直签 + 删除式吊销，
        # 不再需要管理员确认页失败桶与 nonce 密钥预热）。
        self.oauth_rate = OAuthRateBucket(policy_key="oauth_authorize")
        self.oauth_token_rate = OAuthRateBucket(policy_key="oauth_token")
        # 批9 R-3：受信代理集。缺省=loopback；显式空串=不可信任何代理（测试态）。
        _tp = getattr(args, "trusted_proxy", None)
        self.trusted_proxies = DEFAULT_TRUSTED_PROXIES if _tp is None else tuple(
            p.strip() for p in str(_tp).split(",") if p.strip())
    def _load_broker_password(self) -> str | None:
        """与 `mqtt_conn.read_password` 同语义读取 1883 凭据文件；绝不回显密码。"""
        if not self.broker_password_file:
            return None
        if not self.broker_username:
            raise ValueError("--broker-password-file 需要 --broker-username")
        from mqtt_conn import read_password
        cfg = _cfg_template("probe", "", 0,
                            broker_password_file=self.broker_password_file)
        return read_password(cfg)
    def sub_patterns(self, ns: str) -> list[str]:
        """订阅清单由 v2 6 段通配构造器生成（含本网关实例与 1883 凭据模板）。"""
        t = _cfg_template(
            ns, self.args.broker_host, self.args.broker_port,
            instance_id=self.instance_id,
            broker_username=self.broker_username,
            broker_password_file=self.broker_password_file)
        return [
            inbox_wildcard(t),
            results_wildcard(t),
            task_result_wildcard(t),
            cards_wildcard(t),
            status_wildcard(t),
            groups_wildcard(t),
        ]
    def subscribe_ns(self, ns: str) -> None:
        c = self._client
        try:
            patterns = self.sub_patterns(ns)
        except Exception as exc:  # noqa: BLE001 — 非法存量 ns 跳过，绝不炸连接循环
            log(f"跳过非法 namespace 订阅 {ns!r}：{type(exc).__name__}: {exc}")
            return
        for p in patterns:
            with self._subs_lock:
                if p in self._subscribed:
                    continue
                self._subscribed.add(p)
            c.subscribe(p, qos=1)
    def _resubscribe_all(self) -> None:
        """批12 M1b：重连订阅面=观测集（池不再提供逐 ns 订阅面）。"""
        with self._subs_lock:
            self._subscribed.clear()
            nss = sorted(self._observed_ns) if self._observed_ns else \
                sorted(self._known_ns | {self.public_ns})
        for ns in nss:
            self.subscribe_ns(ns)
    def sync_observations(self, ns_set: set[str]) -> None:
        """批9 P1-J：把 ns_set 并入观测集；连接态下补订阅新增 ns。
    
        hide/purge 的退订是显式动作（unsubscribe_ns）——rescan 只增不减，
        避免「临时枚举失败」造成面板抖动退订。此处仍需过滤墓碑（防 rescan
        读到的旧 ns_set 在 hide 后把已退订 ns 重新加回——子代理 P2）。
        """
        with self._hidden_lock:
            ns_set = set(ns_set) - self._hidden_ns
        with self._subs_lock:
            added = set(ns_set) - self._observed_ns
            self._observed_ns |= set(ns_set)
        if added and self.connected.is_set():
            for ns in sorted(added):
                self.subscribe_ns(ns)
            log(f"观测集 +{len(added)} ns（{', '.join(sorted(added))}）")
    def unsubscribe_ns(self, ns: str) -> None:
        """批9 P1-J/P-8：显式退订某 ns 的全部 pattern（hide/purge 用）。"""
        with self._subs_lock:
            self._observed_ns.discard(ns)
            try:
                patterns = self.sub_patterns(ns)
            except Exception as exc:  # noqa: BLE001 — 非法存量 ns 跳过，绝不中断撤权
                log(f"跳过非法 namespace 退订 {ns!r}：{type(exc).__name__}: {exc}")
                patterns = []
            for p in patterns:
                self._subscribed.discard(p)
        if not self.connected.is_set():
            return
        for p in patterns:
            try:
                self._client.unsubscribe(p)
            except Exception as exc:  # noqa: BLE001
                log(f"退订 {p} 失败（忽略）：{exc}")
    def _announce_member(self, ns: str) -> None:
        m = self.pool.get(ns)
        if not m:
            return
        # 批9 R-1：宣告身份=webui-gateway（human-user 永不在此发布）。
        presence_refresh(self._client, m.agent_cfg, holder=self.holder)
    def _apply_broker_auth(self, client) -> None:
        user = str(getattr(self, "broker_username", "") or "").strip()
        if user:
            client.username_pw_set(user, getattr(self, "_broker_password", None))
        elif str(getattr(self, "broker_password_file", "") or "").strip():
            raise ValueError("配置了 --broker-password-file 但缺少 --broker-username")
    def connect(self) -> int:
        self._client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                                   client_id=self.client_id, protocol=mqtt.MQTTv5)
        self._apply_broker_auth(self._client)
        self._client.on_connect = self._on_connect
        self._client.on_disconnect = self._on_disconnect
        # Will（2026-11-04 污染事故后补，上报 b6199d86 必改项）：崩溃/kill -9 时
        # broker 代发 offline，防幽灵 online 滞留 24h TTL。
        # ⚠️ MQTT5 的 Will 是 **per-connection** 的（协议约束，非实现偷懒）——
        #   单连接只能挂一个主题的 Will。批12 M1b 起固定挂
        #   webui-gateway@public（human-user 的 presence 归云端代持侧）。
        will_props = Properties(PacketTypes.WILLMESSAGE)
        will_props.WillDelayInterval = 15
        will_props.MessageExpiryInterval = 24 * 3600
        will_props.PayloadFormatIndicator = 1
        will_props.ContentType = "application/json"
        primary = self.pool.get(self.public_ns)
        if primary is None and self.pool:
            primary = self.pool[sorted(self.pool)[0]]
        if primary is not None:
            will_cfg = primary.agent_cfg
        else:
            will_cfg = _cfg_template(
                self.public_ns, self.args.broker_host, self.args.broker_port,
                instance_id=self.instance_id,
                broker_username=self.broker_username,
                broker_password_file=self.broker_password_file)
            will_cfg.agent_id = GATEWAY_ID
        self._client.will_set(
            status_topic(will_cfg),
            dumps(status_payload(will_cfg, online=False, holder=self.holder)),
            qos=1, retain=True, properties=will_props)
        props = Properties(PacketTypes.CONNECT)
        props.SessionExpiryInterval = int(7 * 86400)
        self._conn_props = props
        self._ack_sup = attach_manual_ack(
            self._client, self._on_message,
            connect_fn=self._reconnect_persistent, on_log=log)
        # 批38 T1（D-6b=A）：clean_start=False + 稳定 client_id ⇒ 重启续会话，
        # broker 缓存的 QoS1 在途信补收；配合 7d SessionExpiryInterval。
        try:
            self._client.connect(self.args.broker_host, self.args.broker_port,
                                 keepalive=30, clean_start=False, properties=props)
        except OSError as exc:
            print(f"✗ 连不上 broker：{self.args.broker_host}:{self.args.broker_port}"
                  f"（{type(exc).__name__}）", file=sys.stderr)
            return 3
        self._client.loop_start()
        if not self.connected.wait(timeout=10):
            print("✗ 10s 内未收到 CONNACK（broker 假死？）", file=sys.stderr)
            return 3
        return 0
    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        if str(reason_code) not in ("Success", "0"):
            log(f"连接被拒：{reason_code}")
            return
        self.connected.set()
        self._resubscribe_all()          # paho 重连不恢复订阅（同 pull 教训）
        with self._pool_lock:
            for ns in self.pool:
                self._announce_member(ns)
        log(f"gateway 已连接 {self.args.broker_host}:{self.args.broker_port}"
            f"（client-id {self.client_id}）")
    def _on_disconnect(self, client, userdata, flags, reason_code, properties=None):
        if str(reason_code) not in ("Normal disconnection", "Success", "0"):
            log(f"连接断开（{reason_code}），等待 paho 自动重连")
        self.connected.clear()
    def _reconnect_persistent(self) -> bool:
        self.connected.clear()
        self._apply_broker_auth(self._client)
        self._client.connect(self.args.broker_host, self.args.broker_port,
                             keepalive=30, clean_start=False, properties=self._conn_props)
        self._client.loop_start()
        return self.connected.wait(timeout=6.0)
    def scan_pending(self) -> None:
        """600s 自报是定时器驱动非事件驱动（task D11 要点②，V11d）。"""
        warn = self.args.pending_warn
        with self._pool_lock:
            members = list(self.pool.values())
        for m in members:
            rows = m.store.get_unconfirmed_pending(warn)
            if not rows:
                continue
            m.store.mark_pending_warned([r[0] for r in rows])
            for mid, rec, _snip, _sat, _elapsed in rows:
                info = None
                info_fn = getattr(self, "_pending_info", None)
                if callable(info_fn):
                    try:
                        info = info_fn(mid)
                    except Exception:       # noqa: BLE001 — 兼容旧 fake/坏归档
                        info = None
                if isinstance(info, (tuple, list)) and len(info) >= 2:
                    pns = str(info[0] or getattr(self, "public_ns", ""))
                    origin = str(info[1] or "")
                else:
                    ns_fn = getattr(self, "_pending_ns", None)
                    pns = str(ns_fn(mid)) if callable(ns_fn) else str(
                        getattr(self, "public_ns", ""))
                    origin = ""
                local = str(getattr(self, "instance_id", None) or "local")
                self._log_event("pending_timeout", pns,
                                {"msg_id": mid, "recipient": rec})
                self.hub.publish("pending", {
                    "ns": pns, "msg_id": mid, "state": "timeout",
                    "instance_id": local,
                    "origin_instance": origin or local})
    def heartbeat(self) -> None:
        if not self.connected.is_set():
            return
        with self._pool_lock:
            for ns in list(self.pool):
                self._announce_member(ns)
    def arm_seat_archive(self, delay: float = SEAT_ARCHIVE_SETTLE_S) -> None:
        """批40 T2：打开席位软归档首扫就绪闸（run() 在连接后首次 rescan 后调用）。"""
        self._seat_archive_due = time.monotonic() + max(0.0, float(delay))
    def rescan(self) -> None:
        ns_set = self.enumerate_ns()
        # Public 由启动 seed 自举——即使 broker/身份库暂时都没发现它。
        ns_set.add(self.public_ns)
        self._known_ns = ns_set
        self._ns_sorted = sorted(ns_set, key=len, reverse=True)
        # 订阅面=观测集；pool 仅 public。
        self.sync_observations(ns_set)
        self.ensure_pool()
    def graceful_offline(self) -> None:
        if self._ack_sup is not None:
            self._ack_sup.stop()
        if self.connected.is_set():
            with self._pool_lock:
                members = list(self.pool.values())
            for m in members:
                # 批9 R-1：优雅下线只发 webui-gateway status（human-user 的
                # presence 归云端代持侧，网关永不触碰）。
                for cfg in (m.agent_cfg,):
                    self._client.publish(
                        status_topic(cfg),
                        dumps(status_payload(cfg, online=False,
                                             holder=self.holder)),
                        qos=1, retain=True, properties=status_props(cfg))
            time.sleep(0.3)
        wake = getattr(self, "wake", None)
        if wake is not None:
            wake.shutdown()
        try:
            self._client.loop_stop()
            self._client.disconnect()
        except Exception:
            pass
    def run(self) -> int:
        # 先建池再连接：Will 需要池内身份构造 payload（connect() 内读池）。
        # register_oneshot 自带临时 client 查总线，不依赖 gateway 连接。
        self.rescan()
        rc = self.connect()
        if rc:
            return rc
        sample_every = max(1.0, float(getattr(self.args, "sample_every", 300.0) or 300.0))
        next_rescan = time.monotonic() + self.args.rescan
        next_hb = time.monotonic() + self.args.heartbeat
        # 冷启动首拍（短延迟让 retained card settle，免干等 300s 才有首条 online_rate）。
        next_sample = time.monotonic() + min(sample_every, 2.0)
        next_pending = time.monotonic() + 10.0
        # R4 钩子 b：None=从未跑过 ⇒ 启动即补跳一次（「每日定时+重启补跳」，
        # 短生命周期容器不靠常驻时间推进凑到期）；此后按 prune_every 推进。
        next_prune: float | None = None
        while not self._stop.is_set():
            self._stop.wait(0.5)
            now = time.monotonic()
            try:
                self.wake.tick()
            except Exception as exc:
                log(f"wake.tick 异常（继续运行）：{exc}")
            if now >= next_rescan:
                next_rescan = now + self.args.rescan
                try:
                    self.rescan()
                    if self._seat_archive_due is None:   # 连接后首次 rescan 已过
                        self.arm_seat_archive()
                except Exception as exc:
                    log(f"rescan 异常（继续运行）：{exc}")
            if now >= next_hb:
                next_hb = now + self.args.heartbeat
                try:
                    self.heartbeat()
                except Exception as exc:
                    log(f"heartbeat 异常（继续运行）：{exc}")
            if getattr(self, "_sample_needed", False) or now >= next_sample:
                self._sample_needed = False
                next_sample = now + sample_every
                try:
                    self.sample()
                except Exception as exc:
                    log(f"sample 异常（继续运行）：{exc}")
            if now >= next_pending:
                next_pending = now + self.args.pending_scan
                try:
                    self.scan_pending()
                except Exception as exc:
                    log(f"scan_pending 异常（继续运行）：{exc}")
            if next_prune is None or now >= next_prune:
                # 批60 T2：每日 03:00–03:20 备份窗避让（短周期测试不受影响）
                if self.args.prune_every >= 3600.0 and in_backup_window():
                    next_prune = now + 60.0
                else:
                    try:
                        self.prune_daily()
                    except Exception as exc:
                        retry_s = min(300.0, max(1.0, float(self.args.prune_every)))
                        next_prune = now + retry_s
                        log(f"prune_daily 异常（{retry_s:g}s 后重试，继续运行）：{exc}")
                    else:
                        next_prune = now + self.args.prune_every
            if self._seat_archive_due is not None and now >= self._seat_archive_due:
                self._seat_archive_due = now + SEAT_ARCHIVE_INTERVAL_S
                try:
                    self.archive_stale_seats()
                except Exception as exc:
                    log(f"archive_stale_seats 异常（继续运行）：{exc}")
        self.graceful_offline()
        return 0
    def stop(self, *_a) -> None:
        self._stop.set()
