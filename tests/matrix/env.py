"""Env（隔离 home/broker/子进程）与 SeedMqtt（内置 MQTT v3.1.1 retained 种子）。"""
from __future__ import annotations

import sys
from pathlib import Path
import datetime
import gc
import json
import os
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
import matrix.core as _core
from matrix.core import SCRATCH_NS, UTF8_ENV, WAIT, _arm_legacy_age_latch, _enc_len, _enriched_path, _real_home, _rmtree_collect
from matrix.paths import APP_DIR, HERE



class SeedMqtt:
    """最小 MQTT v3.1.1 客户端：只做 retained 发布（种子/清种）。stdlib-only。"""

    def __init__(self, host: str, port: int, client_id: str):
        self.sock = socket.create_connection((host, port), timeout=5)
        self.sock.settimeout(5)
        cid = client_id.encode()
        vh = b"\x00\x04MQTT\x04\x02\x00\x00" + len(cid).to_bytes(2, "big") + cid
        self.sock.sendall(b"\x10" + _enc_len(len(vh)) + vh)
        ack = self._read_exact(4)
        if ack[0] != 0x20 or ack[3] != 0:
            raise RuntimeError(f"CONNACK 异常：{ack.hex()}")

    def _read_exact(self, n: int) -> bytes:
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise RuntimeError("连接被对端关闭")
            buf += chunk
        return buf

    def publish_retained(self, topic: str, payload: bytes) -> None:
        t = topic.encode()
        body = len(t).to_bytes(2, "big") + t + payload   # qos0：无 packet id
        self.sock.sendall(bytes([0x31]) + _enc_len(len(body)) + body)

    def publish(self, topic: str, payload: bytes) -> None:
        """非保留普通 publish（QoS0，首字节 0x30）。"""
        t = topic.encode()
        body = len(t).to_bytes(2, "big") + t + payload
        self.sock.sendall(bytes([0x30]) + _enc_len(len(body)) + body)

    def subscribe(self, topics: list[str]) -> None:
        """批9：QoS0 订阅一组 topic（读 retained/实时消息用）。"""
        body = (1).to_bytes(2, "big")
        for t in topics:
            tb = t.encode()
            body += len(tb).to_bytes(2, "big") + tb + b"\x00"
        self.sock.sendall(bytes([0x82]) + _enc_len(len(body)) + body)
        b0, _ = self._read_packet()
        if b0 != 0x90:
            raise RuntimeError(f"SUBACK 异常：0x{b0:02x}")

    def read_messages(self, timeout: float = 2.0,
                      stop_after: int | None = None) -> list[tuple[str, bytes]]:
        """批9：收一组 PUBLISH（QoS0），返回 [(topic, payload)]。

        批40 R-1：`stop_after=N` ⇒ 收满 N 条即返回；缺省 None 仍等满窗——
        「窗内不得再出现消息」类负向断言依赖满窗语义，故不改缺省。
        """
        out: list[tuple[str, bytes]] = []
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.sock.settimeout(max(0.05, deadline - time.monotonic()))
            try:
                b0, remain = self._read_packet()
            except (OSError, RuntimeError):
                break
            if b0 & 0xF0 == 0x30:
                tl = int.from_bytes(remain[:2], "big")
                out.append((remain[2:2 + tl].decode("utf-8", "replace"),
                            remain[2 + tl:]))
                if stop_after is not None and len(out) >= stop_after:
                    break
        return out

    def read_retained(self, topics: list[str], timeout: float = 2.0) -> dict:
        """批9：订阅并读取 retained 快照（presence 字节级不变断言用）。"""
        self.subscribe(topics)
        return dict(self.read_messages(timeout))

    def _read_packet(self) -> tuple[int, bytes]:
        """读一个完整 MQTT 报文：首字节 + 剩余长度变长整数 + 主体。"""
        b0 = self._read_exact(1)[0]
        mult = 1
        rl = 0
        while True:
            d = self._read_exact(1)[0]
            rl += (d & 0x7F) * mult
            mult *= 128
            if not d & 0x80:
                break
        return b0, (self._read_exact(rl) if rl else b"")

    def subscribe_and_echo(self, topic: str, payload: bytes,
                           timeout: float = 5.0) -> bool:
        """订阅唯一 topic 后向它 publish，读回那条 PUBLISH 才算通过。

        小修⑤（v0.3.4）深度验证用：「端口能连上」只证明**有人在听**；
        回声证明**这个 broker 活着且在转发我们的消息**（bind 探测之后
        端口被抢的竞态窗口的最后防线）。QoS0 订阅 + QoS0 发布，
        broker 环回给同一连接。
        """
        self.sock.settimeout(timeout)
        t = topic.encode()
        # SUBSCRIBE（0x82）：packet id + topic filter + 请求 QoS0
        body = (1).to_bytes(2, "big") + len(t).to_bytes(2, "big") + t + b"\x00"
        self.sock.sendall(bytes([0x82]) + _enc_len(len(body)) + body)
        b0, _remain = self._read_packet()
        if b0 != 0x90:                      # 应为 SUBACK
            raise RuntimeError(f"SUBACK 异常：0x{b0:02x}")
        self.publish(topic, payload)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.sock.settimeout(max(0.1, deadline - time.monotonic()))
            try:
                b0, remain = self._read_packet()
            except (OSError, RuntimeError):
                break
            if b0 & 0xF0 == 0x30:           # PUBLISH
                tl = int.from_bytes(remain[:2], "big")
                if remain[2:2 + tl] == t and remain[2 + tl:] == payload:
                    return True
        return False

    def close(self) -> None:
        try:
            self.sock.sendall(b"\xe0\x00")
        except OSError:
            pass
        self.sock.close()




# ---------------------------------------------------------------- 运行环境

class Env:
    """scratch broker + 被测侧工作台 + 清理登记簿。"""

    def __init__(self, port: int, python: str):
        self.port = port
        self.python = python
        self._env_before_init = dict(os.environ)
        self._cleaned = False
        self._prev_test_instance_id = _core._TEST_INSTANCE_ID
        self._prev_legacy_home = _core._LEGACY_HOME
        self._prev_env = {k: os.environ.get(k) for k in ("TEMP", "TMP", "TMPDIR")}
        self._prev_tempdir = tempfile.tempdir
        self._env_before_enter: dict[str, str] | None = None
        # v0.3.7 T-3a（遗留 §九-2）：前缀带跑者标识——端口即跑者 + 日期窗排查。
        # 本批实证：8 个 %TEMP% 残留无一可认领（撞名 2 席互踩）⇒ 目录名→端口→
        # 跑者三步定位（认领口径入收口单，T-3b）。
        _today = datetime.date.today().strftime("%Y%m%d")
        self.tmp = Path(tempfile.mkdtemp(prefix=f"selftest-matrix-p{port}-{_today}-"))
        # 批69 T2：本 Env 生命周期内进程级 tempfile 落点收敛到 self.tmp（cleanup 还原）。
        for _k in ("TEMP", "TMP", "TMPDIR"):
            os.environ[_k] = str(self.tmp)
        tempfile.tempdir = None
        self.home_root = self.tmp / "home"               # ⭐ 隔离 home（C8 裁定必选）
        # ── B3-② 前置改造：legacy 夹具落点也进隔离区 ──────────────────────
        # 为什么要隔离：legacy 落点（bundle 内的 agents/）**在仓库树内**，
        # c1 等用例把夹具写进去 ⇒ `git status` 出现 `?? agents/` ⇒ 仓库树变脏
        # ⇒ 另一个并发实例在**启动时**就被脏树守卫拦下（rc=99）。
        # ⇒ 端口池化做完，双实例并发仍会因这一条失败（spec B3-② 前置）。
        #
        # 怎么隔离：产品侧的 legacy 枚举（confsel._bundle_agents_dirs /
        # agentc._known_bundle_agents_dirs）**读 Path.home()** 下的
        # `~/.zcode/skills/*/scripts/agents`。把子进程的 HOME/USERPROFILE
        # 指到隔离区 ⇒ 枚举源随之搬进隔离区，**不需要改产品代码**
        # （矩阵在 selftest_matrix.py 域内，产品在 agentc/confsel 域内）。
        # 实测：Path.home() 在 HOME/USERPROFILE 覆盖下跟随（Windows 亦然）。
        # ⚠️ 隔离 home **必须与 home_root 平级**（不可放在 home_root 之下）：
        #   migrate 的 env 守卫判的是「legacy 源是否在 MQTT_AGENT_HOME 之下」
        #   （confsel.py:727-731：源在 env_home 之下 ⇒ 允许迁移；否则拒绝）。
        #   若把隔离 legacy 放在 home_root 之下 ⇒ 源「在 env_home 之下」⇒
        #   守卫**合法地放行** ⇒ 事故回归锁 case_migrate_guard_refusal
        #   （断言隔离下 migrate 必须被拒）失效——本批实测踩到。
        #   ⇒ 两个 home 必须**互相独立**（都在 env.tmp 下，但互不为祖先）。
        self.iso_home = self.tmp / "fakehome"
        self.iso_legacy = self.iso_home / ".zcode" / "skills" / "mqtt-agent" / "scripts" / "agents"
        self.iso_legacy.mkdir(parents=True, exist_ok=True)
        self.subenv = dict(UTF8_ENV, MQTT_AGENT_HOME=str(self.home_root),
                           MQTT_AGENT_INSTANCE_ID="local",
                           HOME=str(self.iso_home), USERPROFILE=str(self.iso_home),
                           TEMP=str(self.tmp), TMP=str(self.tmp), TMPDIR=str(self.tmp),
                           MQTT_MATRIX_TMP=str(self.tmp),
                           PATH=_enriched_path(UTF8_ENV.get("PATH")))
        self.instance_id = "local"
        _core._TEST_INSTANCE_ID = str(
            self.subenv.get("MQTT_AGENT_INSTANCE_ID") or "local")
        self.subenv = {k: v for k, v in self.subenv.items()
                       if not k.startswith("ANTIGRAVITY_")}  # 批51 T2：剥离全部宿主 ANTIGRAVITY_* 防污染
        if os.environ.get("MATRIX_CDP_GATE_DIR", "").strip():
            self.subenv["MATRIX_CDP_GATE_DIR"] = os.environ["MATRIX_CDP_GATE_DIR"].strip()
        # 批69 T2：worker/嵌套矩阵所需端口窗与 Node 槽位变量从当前进程环境透传。
        for _k in ("MATRIX_PORT_WINDOW", "MATRIX_NESTED_BASE", "MATRIX_BASE_PORT",
                   "MATRIX_NODE_SLOT_DIR", "MATRIX_NODE_SLOTS"):
            _v = os.environ.get(_k)
            if _v is not None and str(_v).strip():
                self.subenv[_k] = str(_v)
        # 交接给模块级 legacy 枚举（矩阵侧按子进程口径解析 home，见 _legacy_dirs）
        _core._LEGACY_HOME = self.iso_home
        self.legacy_dir = self.iso_legacy                # legacy 落点（隔离区内）
        self.data_root = self.home_root / "agents"       # 数据目录（隔离区内）
        self.tomls: list[Path] = []                      # 待清理的测试 toml（中心库）
        self.legacy_tomls: list[Path] = []               # 待清理的测试 toml（legacy/夹具）
        self.data_dirs: list[Path] = []                  # 待清理的数据目录
        self.retained: list[str] = []                    # 待清种的 topic
        self.procs: list[subprocess.Popen] = []          # 待杀的子进程（pull/agentd）
        # 批23 T3（P-7）：webui gateway 实例登记簿——b9 开格前全量清场用。
        # 池实例与豁免格直通实例同源登记（_spawn_webui 是唯一入口），
        # 与 env.procs 并存：procs 管「清理时统一收割」，本表管「b9 前按类型清扫」。
        self.webui_procs: list[tuple[subprocess.Popen, int, Path]] = []
        self.pending_files: list = []                    # 待关闭的输出文件句柄
        # v0.3.7 槽① exp P2-1（主裁 260c55a3 裁定采纳）：嵌套 Env（槽审格内
        # env2/env3）的 cleanup 返回值不再丢弃——main 把主清单 holder 挂到
        # 主 Env 的 fails_sink，嵌套 Env 共享同一 sink，清理失败累积进主清单。
        self.fails_sink: list | None = None
        self.broker: subprocess.Popen | None = None
        self.mosq_log: Path = self.tmp / "mosquitto.log"
        # P1（exp 67131610）：隔离 home 共享宿主 machine-id——同一物理机上
        # 的席位与 gateway 应同机判读。隔离 home 若无此文件会被
        # common.machine_id() 惰性生成新 uuid，导致 V4「同机幽灵判定」
        # 全部落到跨机分支、ghost 语义测不到真实判据。必须在任何
        # register/机器指纹落盘之前复制（位置即语义）。
        # ⚠️ B3-②：这里必须读**真实** home 的 machine-id，不能读被隔离的
        # HOME/USERPROFILE（那会指向 self.iso_home，拿不到宿主的指纹）。
        try:
            host_mid = _real_home() / ".mqtt-agent" / "machine-id"
            if host_mid.is_file():
                self.home_root.mkdir(parents=True, exist_ok=True)
                shutil.copy2(host_mid, self.home_root / "machine-id")
        except OSError:
            pass  # 复制失败则退回惰性生成（用例仍可跑，仅 ghost 判读降级）

    def central(self, ns: str, aid: str) -> Path:
        """隔离中心库落点（与 common.identity_path 同构；ns 限 slug 安全测试值）。"""
        return self.home_root / "identities" / ns / f"{aid}.toml"

    # -- broker --

    def start_broker(self) -> None:
        exe = shutil.which("mosquitto") or next(
            (p for p in (r"C:\Program Files\mosquitto\mosquitto.exe",
                         "/usr/sbin/mosquitto", "/usr/local/sbin/mosquitto")
             if Path(p).exists()), None)
        if not exe:
            raise RuntimeError("找不到 mosquitto 可执行文件")
        # 小修⑤（v0.3.4，主裁 362e3646 采 coord 提案，两层都做）：
        # 旧实现的「起来了没」探测 = socket.create_connection 成功即返回——
        # 端口被**别人的 broker** 占着时探测同样立刻成功 ⇒ 矩阵全程跑在残留
        # broker 上（其旧 retained card 让 b1-zero-card 假绿/假红；判据页
        # 方法论第 1 条「无声失效」家族）。两层护栏：
        #   ① 起前 bind 探测端口空闲——占用即显式失败（**不改端口**：改端口
        #      会让「指定端口复跑」口径失真，主裁明令）；
        #   ② 起后深度验证：pid 存活 + 订阅唯一 topic 收到回声——「能连上」
        #      只证明有人在听，回声证明**这个 broker 活着且在转发**（覆盖
        #      ①通过后、起 broker 前端口被抢的竞态窗口）。
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            probe.bind(("127.0.0.1", self.port))
        except OSError as exc:
            raise RuntimeError(
                f"scratch 端口 {self.port} 已被占用（bind 失败：{exc}）——"
                "矩阵拒绝在他人 broker 上跑（无声失效护栏，小修⑤）；"
                "请释放该端口或换 --port 显式指定空闲端口") from exc
        finally:
            probe.close()
        # ⭐ Windows 补强（task A/B 实测 2026-11-08）：mosquitto 监听带
        # SO_REUSEADDR——**他人 mosquitto 占口时，bind 探测与自家 spawn 都会
        # 「成功」**（Windows 语义：已有 SO_REUSEADDR 监听口可被再绑，双监听
        # 分流 accept）⇒ bind 探测抓不到「残留 broker」这个真实缺陷形态，
        # 回声探测也照过（占位者本身就是可用 broker）。必须再加一层：
        # **起前 connect 探测**——端口上已有人应答 ⇒ 显式失败（不改端口）。
        try:
            s = socket.create_connection(("127.0.0.1", self.port), timeout=0.8)
            s.close()
        except OSError:
            pass                            # 无人应答 = 空闲，放行
        else:
            raise RuntimeError(
                f"scratch 端口 {self.port} 已有服务应答（connect 探测成功）——"
                "矩阵拒绝在残留/他人 broker 上跑（无声失效护栏，小修⑤；"
                "Windows 下 mosquitto 占口 bind 探测不可靠，此层才是主判据）；"
                "请清掉占口进程或换 --port")
        _arm_legacy_age_latch()
        conf = self.tmp / "scratch.conf"
        conf.write_text(f"listener {self.port}\nallow_anonymous true\n"
                        f"persistence false\n", encoding="utf-8")
        # v0.3.7 T-2a：日志句柄持引用（self.broker_log）——cleanup 里 wait 之后
        # 显式 close；旧形态 open() 匿名传给 Popen，父进程句柄随对象 GC 才关，
        # 且子进程（mosquitto）继承该 OS 句柄直到自身退出——kill+wait 后 OS 释放
        # 仍有暂态窗口（本批实测：残留目录数秒后即可删）。
        self.broker_log = open(self.mosq_log, "wb")
        self.broker = subprocess.Popen(
            [exe, "-c", str(conf), "-v"],
            stdout=self.broker_log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 10
        connected = False
        while time.monotonic() < deadline:
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=1).close()
                connected = True
                break
            except OSError:
                if self.broker.poll() is not None:
                    break
                time.sleep(0.2)
        if not connected:
            raise RuntimeError(f"scratch broker 起不来（日志：{self.mosq_log}）")
        # ② 深度验证：pid 必须还活着 + 订阅回声确认转发的是**我们的** broker
        if self.broker.poll() is not None:
            raise RuntimeError(
                f"scratch broker 进程已退出（pid={self.broker.pid}，"
                f"日志：{self.mosq_log}）——端口上应答的是别的进程")
        echo_topic = f"selftest-probe/{self.tmp.name}"
        marker = f"echo-{uuid.uuid4().hex}"
        ok = False
        # 批40 R-1：满载下 broker 首次转发可能慢于单次 5s 探测窗（b19 满载抖动
        # 的回声面）——同判据换新连接重试 3 次；协议异常（非 MQTT 应答）仍立即拒。
        for _attempt in range(3):
            try:
                m = SeedMqtt("127.0.0.1", self.port, "selftest-probe")
                try:
                    ok = m.subscribe_and_echo(echo_topic, marker.encode(),
                                              timeout=5.0)
                finally:
                    m.close()
            except RuntimeError as exc:
                raise RuntimeError(
                    f"scratch broker 回声验证失败（协议异常：{exc}）——"
                    "应答端口的不是可用 MQTT broker") from exc
            if ok:
                break
            time.sleep(0.3)
        if not ok:
            raise RuntimeError(
                f"scratch broker 回声验证超时（topic={echo_topic} 订阅后 publish "
                "未收到环回）——拒绝在他人 broker 上跑（小修⑤）")

    # -- 种子 --

    def seed(self, ns: str, aid: str, card: dict | None, status: dict | None) -> None:
        m = SeedMqtt("127.0.0.1", self.port, f"seed-{ns}-{aid}")
        try:
            for kind, payload in (("card", card), ("status", status)):
                topic = f"v2/{self.instance_id}/{ns.replace('/', '%2F')}/agents/{aid}/{kind}"
                self.retained.append(topic)
                m.publish_retained(topic, b"" if payload is None
                                   else json.dumps(payload).encode())
        finally:
            m.close()
        time.sleep(0.3)                      # retained 生效小窗

    # -- CLI --

    def cli(self, *args: str, config: Path | None = None,
            timeout: float = WAIT) -> tuple[int, str, str]:
        cmd = [self.python, str(APP_DIR / "agentc.py")]
        if config is not None:
            cmd += ["-c", str(config)]
        cmd += list(args)
        r = subprocess.run(cmd, capture_output=True, text=True,
                           encoding="utf-8", errors="replace", timeout=timeout,
                           cwd=str(HERE), env=self.subenv)
        return r.returncode, r.stdout, r.stderr

    def register(self, aid: str, *, ns: str = SCRATCH_NS,
                 caps: str | None = None) -> tuple[int, str, str]:
        """真 register（护栏全链）。C8 落点=中心库；清理登记随之。"""
        args = ["register", "--id", aid, "--namespace", ns,
                "--worktree", "selftest", "--port", str(self.port)]
        if caps:
            args += ["--capabilities", caps]
        rc, out, err = self.cli(*args)
        toml = self.central(ns, aid)
        if toml.exists():
            self.tomls.append(toml)
            self.data_dirs.append(self.data_root / ns / aid)
        return rc, out, err

    def spawn(self, name: str, *args: str, config: Path) -> subprocess.Popen:
        """后台挂 pull/agentd（正规子进程，退出时统一收割）。"""
        p = subprocess.Popen(
            [self.python, str(APP_DIR / name), "-c", str(config), *args],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            encoding="utf-8", errors="replace", cwd=str(HERE), env=self.subenv)
        self.procs.append(p)
        return p

    def spawn_to_file(self, name: str, *args: str, config: Path,
                      out_path: Path) -> subprocess.Popen:
        """把 pull 输出**重定向到文件**（C-① 裸重定向形态，stdout 非 tty）。

        ⚠️ 这正是 C-① 事故的形态：信被打印、退出正常，但会话看不到输出。
           C-2 之后该形态**不标已读**——本 helper 用来验证这一点。
        """
        fh = open(out_path, "w", encoding="utf-8")
        p = subprocess.Popen(
            [self.python, str(APP_DIR / name), "-c", str(config), *args],
            stdout=fh, stderr=subprocess.STDOUT, text=True,
            encoding="utf-8", errors="replace", cwd=str(HERE), env=self.subenv)
        self.pending_files.append(fh)
        self.procs.append(p)
        return p

    def run_py(self, name: str, *args: str, config: Path,
               timeout: float = 30) -> subprocess.CompletedProcess:
        """前台跑 agentd 等常驻入口（占用探测类用例：起→报→退）。"""
        return subprocess.run(
            [self.python, str(APP_DIR / name), "-c", str(config), *args],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=timeout, cwd=str(HERE), env=self.subenv)

    # -- 上下文 / 子环境 --

    def child_env(self, **overrides) -> dict:
        """返回子进程环境副本（env.subenv + overrides；None=删键）。"""
        out = dict(self.subenv)
        for key, val in overrides.items():
            if val is None:
                out.pop(key, None)
            else:
                out[key] = str(val)
        return out

    def __enter__(self) -> "Env":
        self._env_before_enter = dict(self._env_before_init)
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.cleanup()
        before, self._env_before_enter = self._env_before_enter, None
        if before is not None:
            from matrix.test_isolation import assert_env_clean
            try:
                assert_env_clean(before, "Env.__exit__")
            except AssertionError:
                if exc_type is None:
                    raise
        return False

    # -- 清理 --

    def cleanup(self) -> list[tuple[str, str]]:
        """v0.3.7 T-2a（案 A 承载面）：删失败必报——返回 [(失败路径, 异常摘要)]。

        · data_dirs / tmp 两处 rmtree 换 _rmtree_collect（FileNotFoundError 豁免
          + chmod 自愈 + onexc 收集）；
        · MATRIX_KEEP 时 tmp 是「不删」不是「删失败」（条件 3），不进清单；
        · 返回值只作卫生面告警——不进 failures、不改 EXIT（案 A 本体）。
        """
        if self._cleaned:
            return []
        self._cleaned = True
        fails: list[tuple[str, str]] = []
        try:
            for p in self.procs:
                if p.poll() is None:
                    p.kill()
            for p in self.procs:
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pass
            for fh in self.pending_files:              # 关闭 spawn_to_file 的句柄
                try:
                    fh.close()
                except OSError:
                    pass
            if self.retained:
                try:
                    m = SeedMqtt("127.0.0.1", self.port, "seed-cleanup")
                    for t in self.retained:
                        m.publish_retained(t, b"")
                    m.close()
                except OSError:
                    pass
            # 批40 R-1：回收未显式关闭的 sqlite/文件对象（其析构会关句柄）——
            # Windows 下本进程残留句柄会让下方 rmtree 落进「句柄占用族」而泄漏目录。
            gc.collect()
            for d in self.data_dirs:
                fails.extend(_rmtree_collect(d))
            for t in self.tomls:
                t.unlink(missing_ok=True)
            for t in self.legacy_tomls:
                t.unlink(missing_ok=True)
            for leftover in (self.legacy_dir).glob("*.toml"):
                leftover.unlink(missing_ok=True)     # 测试期间落在 legacy 的夹具一律清
            (self.legacy_dir / "garbage.toml").unlink(missing_ok=True)
            if self.broker and self.broker.poll() is None:
                self.broker.kill()
                self.broker.wait(timeout=5)
            if getattr(self, "broker_log", None):     # v0.3.7 T-2a：wait 后关父侧
                try:                                  # 日志句柄（子进程已退，OS
                    self.broker_log.close()           # 释放仍可能暂态——见 _rmtree
                except OSError:                       # _collect 的重试窗口）
                    pass
                self.broker_log = None
            if not os.environ.get("MATRIX_KEEP"):
                fails.extend(_rmtree_collect(self.tmp))
        finally:
            # 批69 微修：还原步骤放 finally，避免中段异常跳过全局状态还原。
            if self.fails_sink is not None:
                self.fails_sink.extend(fails)
            _core._TEST_INSTANCE_ID = self._prev_test_instance_id
            _core._LEGACY_HOME = self._prev_legacy_home
            try:
                from matrix import webui_support as _ws
                _ws._reset_webui_env(self)
            except Exception:  # noqa: BLE001 — 清理还原不得阻断主流程
                pass
            for _k, _v in self._prev_env.items():
                if _v is None:
                    os.environ.pop(_k, None)
                else:
                    os.environ[_k] = _v
            tempfile.tempdir = self._prev_tempdir
        return fails
